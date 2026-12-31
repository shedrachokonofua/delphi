package fuzzy

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
	"github.com/shedrachokonofua/delphi/internal/metrics"
)

var (
	ErrBadRequest = errors.New("bad fuzzy request")
)

const (
	DefaultThreshold     = 0.35
	DefaultMaxCandidates = 500
	HardMaxCandidates    = 5000
)

// Engine executes index-backed field-scoped fuzzy lexical matching, autocomplete,
// and canonical entity resolution using PostgreSQL pg_trgm GIN + text_pattern_ops B-tree indexes.
type Engine struct {
	Store   *db.Store
	Metrics *metrics.Registry
}

func NewEngine(store *db.Store, reg *metrics.Registry) *Engine {
	return &Engine{Store: store, Metrics: reg}
}

// EntityInput defines one canonical entity and its aliases for a collection field.
type EntityInput struct {
	FieldName    string            `json:"field_name"`
	CanonicalID  string            `json:"canonical_id"`
	DisplayValue string            `json:"display_value,omitempty"`
	Aliases      []string          `json:"aliases"`
	Metadata     map[string]string `json:"metadata,omitempty"`
}

// FilterSpec configures one mandatory field-scoped fuzzy/exact/prefix/substring predicate.
type FilterSpec struct {
	Field         string
	Value         string
	MatchMode     string // auto | exact | prefix | substring | trigram
	Threshold     float64
	CaseFold      *bool
	StripAccents  *bool
	MaxCandidates int
	MetricOp      string // filter | sql (defaults to "filter")
}

// RecordFieldMatch explains why a record matched a field-scoped fuzzy predicate.
type RecordFieldMatch struct {
	Field        string
	MatchedValue string
	CanonicalID  string
	Similarity   float64
	MatchType    string // exact | prefix | substring | trigram | canonical_alias
}

// ResolvedFilter holds the bounded set of records and canonical entities matched by a fuzzy filter.
type ResolvedFilter struct {
	RecordIDs            []int64
	RecordExternalIDs    []string
	MatchByRecord        map[int64]RecordFieldMatch
	MatchByExternalID    map[string]RecordFieldMatch
	ResolvedCanonicalIDs []string
	CandidateCount       int
	Limit                int
	Truncated            bool
	TopSimilarity        float64
	FallbackUsed         string
	TimingMs             int
}

// MatchRequest configures standalone field-scoped autocomplete / fuzzy lookup / entity resolution.
type MatchRequest struct {
	Field           string
	Query           string
	MatchMode       string // auto | exact | prefix | substring | trigram
	Threshold       float64
	CaseFold        *bool
	StripAccents    *bool
	Deduplicate     bool
	MaxCandidates   int
	Limit           int
	Cursor          *string
	MandatoryFilter *filter.Node
	UserFilter      *filter.Node
}

// FieldMatchItem is one resolved alias or deduplicated canonical entity returned by MatchField.
type FieldMatchItem struct {
	Value           string   `json:"value"`
	NormalizedValue string   `json:"normalized_value"`
	CanonicalID     string   `json:"canonical_id,omitempty"`
	DisplayValue    string   `json:"display_value,omitempty"`
	Similarity      float64  `json:"similarity"`
	MatchType       string   `json:"match_type"`
	RecordCount     int      `json:"record_count"`
	Aliases         []string `json:"aliases,omitempty"`
}

// MatchResponse is the response from MatchField with deterministic pagination and telemetry.
type MatchResponse struct {
	Field           string           `json:"field"`
	NormalizedQuery string           `json:"normalized_query"`
	Matches         []FieldMatchItem `json:"matches"`
	NextCursor      *string          `json:"next_cursor,omitempty"`
	TotalCandidates int              `json:"total_candidates"`
	FallbackUsed    string           `json:"fallback_used,omitempty"`
	TimingMs        int              `json:"timing_ms"`
}

// UpsertEntities batch-upserts canonical entities and their normalized aliases into field_entities + field_entity_aliases.
func (e *Engine) UpsertEntities(ctx context.Context, col *db.Collection, items []EntityInput) (int, error) {
	if len(items) == 0 {
		return 0, nil
	}
	tx, err := e.Store.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)

	upserted := 0
	for _, item := range items {
		fieldName := strings.TrimSpace(item.FieldName)
		canonID := strings.TrimSpace(item.CanonicalID)
		if fieldName == "" || canonID == "" {
			return 0, fmt.Errorf("%w: field_name and canonical_id are required", ErrBadRequest)
		}
		def := col.FieldSchema[fieldName]
		opts := OptionsFromFieldDef(def)

		seenNorm := map[string]string{}
		rawAliases := make([]string, 0, len(item.Aliases)+1)
		normAliases := make([]string, 0, len(item.Aliases)+1)
		addAlias := func(raw string) {
			raw = strings.TrimSpace(raw)
			if raw == "" {
				return
			}
			n := Normalize(raw, opts)
			if n == "" {
				return
			}
			if _, ok := seenNorm[n]; ok {
				return
			}
			seenNorm[n] = raw
			rawAliases = append(rawAliases, raw)
			normAliases = append(normAliases, n)
		}
		if item.DisplayValue != "" {
			addAlias(item.DisplayValue)
		}
		for _, a := range item.Aliases {
			addAlias(a)
		}
		display := strings.TrimSpace(item.DisplayValue)
		if display == "" && len(rawAliases) > 0 {
			display = rawAliases[0]
		}
		metaJSON, _ := json.Marshal(item.Metadata)
		if item.Metadata == nil {
			metaJSON = []byte("{}")
		}

		if _, err := tx.Exec(ctx, `
			INSERT INTO field_entities (collection_id, field_name, canonical_id, display_value, aliases, norm_aliases, metadata, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, now())
			ON CONFLICT (collection_id, field_name, canonical_id)
			DO UPDATE SET
				display_value = EXCLUDED.display_value,
				aliases = EXCLUDED.aliases,
				norm_aliases = EXCLUDED.norm_aliases,
				metadata = EXCLUDED.metadata,
				updated_at = now()`,
			col.ID, fieldName, canonID, display, rawAliases, normAliases, metaJSON,
		); err != nil {
			return 0, fmt.Errorf("upsert field_entity %s/%s: %w", fieldName, canonID, err)
		}

		if _, err := tx.Exec(ctx, `
			DELETE FROM field_entity_aliases
			WHERE collection_id = $1 AND field_name = $2 AND canonical_id = $3`,
			col.ID, fieldName, canonID,
		); err != nil {
			return 0, err
		}
		if len(normAliases) > 0 {
			for i, na := range normAliases {
				if _, err := tx.Exec(ctx, `
					INSERT INTO field_entity_aliases (collection_id, field_name, canonical_id, raw_alias, norm_alias)
					VALUES ($1, $2, $3, $4, $5)
					ON CONFLICT (collection_id, field_name, canonical_id, norm_alias)
					DO UPDATE SET raw_alias = EXCLUDED.raw_alias`,
					col.ID, fieldName, canonID, rawAliases[i], na,
				); err != nil {
					return 0, fmt.Errorf("insert field_entity_alias: %w", err)
				}
			}
		}
		upserted++
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return upserted, nil
}

// DeleteEntity removes one canonical entity and its aliases from a collection field.
func (e *Engine) DeleteEntity(ctx context.Context, col *db.Collection, fieldName, canonicalID string) (bool, error) {
	tag, err := e.Store.Pool.Exec(ctx, `
		DELETE FROM field_entities
		WHERE collection_id = $1 AND field_name = $2 AND canonical_id = $3`,
		col.ID, fieldName, canonicalID,
	)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

func resolveFieldParams(col *db.Collection, field, rawMode string, threshold float64, caseFold, stripAccents *bool, maxCand int) (NormalizeOptions, string, float64, int, db.FieldDef, error) {
	field = strings.TrimSpace(field)
	if field == "" {
		return NormalizeOptions{}, "", 0, 0, db.FieldDef{}, fmt.Errorf("%w: field name is required", ErrBadRequest)
	}
	def, declared := col.FieldSchema[field]
	if !declared && field != "title" && field != "actor_label" && field != "tags" {
		return NormalizeOptions{}, "", 0, 0, db.FieldDef{}, fmt.Errorf("%w: undeclared field %q", ErrBadRequest, field)
	}

	opts := OptionsFromFieldDef(def)
	if caseFold != nil {
		opts.CaseFold = *caseFold
	}
	if stripAccents != nil {
		opts.StripAccents = *stripAccents
	}

	mode := strings.ToLower(strings.TrimSpace(rawMode))
	if mode == "" {
		mode = "auto"
	}
	switch mode {
	case "auto", "exact", "prefix", "substring", "trigram":
	default:
		return NormalizeOptions{}, "", 0, 0, db.FieldDef{}, fmt.Errorf("%w: unsupported match_mode %q", ErrBadRequest, rawMode)
	}

	effThresh := threshold
	if effThresh <= 0 {
		if def.Fuzzy != nil && def.Fuzzy.DefaultThreshold > 0 {
			effThresh = def.Fuzzy.DefaultThreshold
		} else {
			effThresh = DefaultThreshold
		}
	}
	if effThresh < 0.05 {
		effThresh = 0.05
	}
	if effThresh > 1.0 {
		effThresh = 1.0
	}

	effMax := maxCand
	if effMax <= 0 {
		if def.Fuzzy != nil && def.Fuzzy.MaxCandidates > 0 {
			effMax = def.Fuzzy.MaxCandidates
		} else {
			effMax = DefaultMaxCandidates
		}
	}
	if effMax > HardMaxCandidates {
		effMax = HardMaxCandidates
	}
	return opts, mode, effThresh, effMax, def, nil
}

// buildMatchSQL returns the index-backed WHERE predicate, similarity/match_type SQL expressions,
// and exact positional args (zero unused parameters across exact/prefix/substring/trigram/auto modes).
func buildMatchSQL(colExpr, mode string, startArg int, normQ, prefixLike, subLike string, thresh float64) (whereSQL, scoreSQL, typeSQL, threshParam string, args []any, nextArg int) {
	n := startArg
	add := func(v any) string {
		args = append(args, v)
		p := fmt.Sprintf("$%d", n)
		n++
		return p
	}
	pQ := add(normQ)
	pThresh := add(thresh)

	switch mode {
	case "exact":
		return fmt.Sprintf("%s = %s", colExpr, pQ),
			`1.0::double precision`,
			`'exact'::text`,
			pThresh, args, n
	case "prefix":
		pPre := add(prefixLike)
		return fmt.Sprintf("%s LIKE %s ESCAPE '\\'", colExpr, pPre),
			fmt.Sprintf("CASE WHEN %s = %s THEN 1.0 ELSE 0.95 END::double precision", colExpr, pQ),
			fmt.Sprintf("CASE WHEN %s = %s THEN 'exact' ELSE 'prefix' END::text", colExpr, pQ),
			pThresh, args, n
	case "substring":
		pPre := add(prefixLike)
		pSub := add(subLike)
		return fmt.Sprintf("%s LIKE %s ESCAPE '\\'", colExpr, pSub),
			fmt.Sprintf("CASE WHEN %s = %s THEN 1.0 WHEN %s LIKE %s ESCAPE '\\' THEN 0.95 ELSE GREATEST(0.80, similarity(%s, %s)) END::double precision", colExpr, pQ, colExpr, pPre, colExpr, pQ),
			fmt.Sprintf("CASE WHEN %s = %s THEN 'exact' WHEN %s LIKE %s ESCAPE '\\' THEN 'prefix' ELSE 'substring' END::text", colExpr, pQ, colExpr, pPre),
			pThresh, args, n
	case "trigram":
		return fmt.Sprintf("(%s %% %s OR %s %%> %s)", colExpr, pQ, colExpr, pQ),
			fmt.Sprintf("GREATEST(similarity(%s, %s), word_similarity(%s, %s))::double precision", colExpr, pQ, pQ, colExpr),
			`'trigram'::text`,
			pThresh, args, n
	default: // "auto": exact & prefix are strict subsets of LIKE '%q%', so 3 GIN-backed OR branches avoid 2 redundant index scans!
		pPre := add(prefixLike)
		pSub := add(subLike)
		return fmt.Sprintf("(%s LIKE %s ESCAPE '\\' OR %s %% %s OR %s %%> %s)", colExpr, pSub, colExpr, pQ, colExpr, pQ),
			fmt.Sprintf(`CASE
				WHEN %s = %s THEN 1.0
				WHEN %s LIKE %s ESCAPE '\' THEN 0.95
				WHEN %s LIKE %s ESCAPE '\' THEN GREATEST(0.85, similarity(%s, %s))
				ELSE GREATEST(similarity(%s, %s), word_similarity(%s, %s))
			END::double precision`, colExpr, pQ, colExpr, pPre, colExpr, pSub, colExpr, pQ, colExpr, pQ, pQ, colExpr),
			fmt.Sprintf(`CASE
				WHEN %s = %s THEN 'exact'
				WHEN %s LIKE %s ESCAPE '\' THEN 'prefix'
				WHEN %s LIKE %s ESCAPE '\' THEN 'substring'
				ELSE 'trigram'
			END::text`, colExpr, pQ, colExpr, pPre, colExpr, pSub),
			pThresh, args, n
	}
}

// ResolveFilter evaluates a mandatory field-scoped fuzzy predicate against PostgreSQL pg_trgm + B-tree indexes,
// resolves matching aliases to canonical entity IDs, expands across all aliases of matched entities, and strictly
// enforces collection authorization (mandatoryFilter) and bounded candidate caps.
func (e *Engine) ResolveFilter(
	ctx context.Context,
	col *db.Collection,
	spec FilterSpec,
	mandatoryFilter *filter.Node,
) (*ResolvedFilter, error) {
	t0 := time.Now()
	metricOp := spec.MetricOp
	if metricOp == "" {
		metricOp = "filter"
	}

	opts, mode, thresh, maxCand, def, err := resolveFieldParams(
		col, spec.Field, spec.MatchMode, spec.Threshold, spec.CaseFold, spec.StripAccents, spec.MaxCandidates,
	)
	if err != nil {
		e.Metrics.ObserveFuzzy(metricOp, "auto", "none", "error", 0, 0, time.Since(t0))
		return nil, err
	}

	normQ := Normalize(spec.Value, opts)
	if normQ == "" {
		res := &ResolvedFilter{
			MatchByRecord:     map[int64]RecordFieldMatch{},
			MatchByExternalID: map[string]RecordFieldMatch{},
			TimingMs:          int(time.Since(t0).Milliseconds()),
		}
		e.Metrics.ObserveFuzzy(metricOp, mode, "empty_query", "empty", 0, 0, time.Since(t0))
		return res, nil
	}

	fallback := ""
	effMode := mode
	if utf8.RuneCountInString(normQ) < 3 && (mode == "auto" || mode == "trigram") {
		effMode = "prefix"
		fallback = "short_query_prefix"
	}

	tx, err := e.Store.ReadOnlyPool().BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		e.Metrics.ObserveFuzzy(metricOp, mode, fallback, "error", 0, 0, time.Since(t0))
		return nil, err
	}
	defer tx.Rollback(ctx)

	// Set transaction-local pg_trgm thresholds so PostgreSQL uses the GIN index for custom thresholds!
	threshStr := strconv.FormatFloat(thresh, 'f', 4, 64)
	if _, err := tx.Exec(ctx, `SELECT set_config('pg_trgm.similarity_threshold', $1, true), set_config('pg_trgm.word_similarity_threshold', $1, true), set_config('random_page_cost', '1.1', true)`, threshStr); err != nil {
		e.Metrics.ObserveFuzzy(metricOp, mode, fallback, "error", 0, 0, time.Since(t0))
		return nil, fmt.Errorf("configure pg_trgm threshold: %w", err)
	}

	prefixLike := escapeLike(normQ) + "%"
	subLike := "%" + escapeLike(normQ) + "%"

	// Step 1: Resolve matching canonical entities from collection-scoped field_entity_aliases (index-backed!).
	aliasWhere, aliasScore, aliasType, aliasThreshP, aliasArgs, nextA := buildMatchSQL("a.norm_alias", effMode, 1, normQ, prefixLike, subLike, thresh)
	pColID := fmt.Sprintf("$%d", nextA)
	pFieldA := fmt.Sprintf("$%d", nextA+1)
	aliasArgs = append(aliasArgs, col.ID, spec.Field)

	canonMatches := map[string]RecordFieldMatch{}
	candCount := 0
	topSim := 0.0
	truncated := false

	aliasSQL := fmt.Sprintf(`
		SELECT a.canonical_id, a.raw_alias, (%s) AS sim, (%s) AS mtype
		FROM field_entity_aliases a
		WHERE a.collection_id = %s
		  AND a.field_name = %s
		  AND (%s)
		  AND (%s) >= %s
		ORDER BY sim DESC, a.canonical_id ASC
		LIMIT %d`,
		aliasScore, aliasType, pColID, pFieldA, aliasWhere, aliasScore, aliasThreshP, maxCand+1,
	)
	aRows, err := tx.Query(ctx, aliasSQL, aliasArgs...)
	if err != nil {
		e.Metrics.ObserveFuzzy(metricOp, mode, fallback, "error", 0, 0, time.Since(t0))
		return nil, fmt.Errorf("query field_entity_aliases: %w", err)
	}
	aliasSeen := 0
	for aRows.Next() {
		var cid, rawVal, mtype string
		var sim float64
		if err := aRows.Scan(&cid, &rawVal, &sim, &mtype); err == nil {
			aliasSeen++
			if aliasSeen > maxCand {
				truncated = true
				break
			}
			candCount++
			if sim > topSim {
				topSim = sim
			}
			if prev, ok := canonMatches[cid]; !ok || sim > prev.Similarity {
				canonMatches[cid] = RecordFieldMatch{
					Field:        spec.Field,
					MatchedValue: rawVal,
					CanonicalID:  cid,
					Similarity:   sim,
					MatchType:    mtype,
				}
			}
		}
	}
	if err := aRows.Err(); err != nil {
		aRows.Close()
		e.Metrics.ObserveFuzzy(metricOp, mode, fallback, "error", 0, 0, time.Since(t0))
		return nil, fmt.Errorf("iterate field_entity_aliases: %w", err)
	}
	aRows.Close()

	// Step 2: Query partitioned record_field_terms_cN (index-backed GIN/B-tree) joined with records_cN enforcing MandatoryFilter!
	matchByRec := map[int64]RecordFieldMatch{}
	matchByExt := map[string]RecordFieldMatch{}
	extByRec := map[int64]string{}

	termWhere, termScore, termType, termThreshP, tArgs, nextT := buildMatchSQL("t.norm_value", effMode, 1, normQ, prefixLike, subLike, thresh)
	pFieldT := fmt.Sprintf("$%d", nextT)
	tArgs = append(tArgs, spec.Field)
	compiled, err := filter.CompilePredicateOnly(col, mandatoryFilter, "r", "r", nextT+1)
	if err != nil {
		e.Metrics.ObserveFuzzy(metricOp, mode, fallback, "error", 0, 0, time.Since(t0))
		return nil, err
	}
	tArgs = append(tArgs, compiled.Args...)

	termSQL := fmt.Sprintf(`
		SELECT t.record_id, r.external_id, t.raw_value, COALESCE(t.canonical_id, ''), (%s) AS sim, (%s) AS mtype
		FROM %s t
		JOIN %s r ON r.id = t.record_id
		WHERE t.field_name = %s
		  AND NOT r.deleted
		  AND (%s)
		  AND (%s)
		  AND (%s) >= %s
		ORDER BY sim DESC, t.record_id ASC
		LIMIT %d`,
		termScore, termType,
		col.FieldTermsTable(), col.RecordsTable(),
		pFieldT, compiled.SQL, termWhere, termScore, termThreshP, maxCand+1,
	)
	tRows, err := tx.Query(ctx, termSQL, tArgs...)
	if err != nil {
		e.Metrics.ObserveFuzzy(metricOp, mode, fallback, "error", 0, 0, time.Since(t0))
		return nil, fmt.Errorf("query record_field_terms: %w", err)
	}
	termSeen := 0
	for tRows.Next() {
		var recID int64
		var extID, rawVal, cid, mtype string
		var sim float64
		if err := tRows.Scan(&recID, &extID, &rawVal, &cid, &sim, &mtype); err == nil {
			termSeen++
			if termSeen > maxCand {
				truncated = true
				break
			}
			candCount++
			if sim > topSim {
				topSim = sim
			}
			extByRec[recID] = extID
			m := RecordFieldMatch{
				Field:        spec.Field,
				MatchedValue: rawVal,
				CanonicalID:  cid,
				Similarity:   sim,
				MatchType:    mtype,
			}
			if prev, ok := matchByRec[recID]; !ok || sim > prev.Similarity {
				matchByRec[recID] = m
				matchByExt[extID] = m
			}
			if cid != "" {
				if prev, ok := canonMatches[cid]; !ok || sim > prev.Similarity {
					canonMatches[cid] = m
				}
			}
		}
	}
	if err := tRows.Err(); err != nil {
		tRows.Close()
		e.Metrics.ObserveFuzzy(metricOp, mode, fallback, "error", 0, 0, time.Since(t0))
		return nil, fmt.Errorf("iterate record_field_terms: %w", err)
	}
	tRows.Close()

	// Step 3: Canonical entity fan-out! Resolve ALL authorized records referencing any matched canonical_id
	// (either via record_field_terms_cN.canonical_id OR via the field's configured CanonicalField column/JSONB!).
	canonIDs := make([]string, 0, len(canonMatches))
	for cid := range canonMatches {
		canonIDs = append(canonIDs, cid)
	}
	sort.Strings(canonIDs)

	if len(canonIDs) > 0 {
		// 3a. Expand via record_field_terms_cN (canonical_id index)
		compiledExp, cerr := filter.CompilePredicateOnly(col, mandatoryFilter, "r", "r", 3)
		if cerr == nil {
			expSQL := fmt.Sprintf(`
				SELECT DISTINCT t.record_id, r.external_id, t.canonical_id
				FROM %s t
				JOIN %s r ON r.id = t.record_id
				WHERE t.field_name = $1
				  AND t.canonical_id = ANY($2::text[])
				  AND NOT r.deleted
				  AND (%s)
				LIMIT %d`,
				col.FieldTermsTable(), col.RecordsTable(), compiledExp.SQL, maxCand*4+1,
			)
			expArgs := append([]any{spec.Field, canonIDs}, compiledExp.Args...)
			if eRows, qerr := tx.Query(ctx, expSQL, expArgs...); qerr != nil {
				e.Metrics.ObserveFuzzy(metricOp, mode, fallback, "error", 0, 0, time.Since(t0))
				return nil, fmt.Errorf("expand canonical field_terms: %w", qerr)
			} else {
				expSeen := 0
				for eRows.Next() {
					var recID int64
					var extID, cid string
					if eRows.Scan(&recID, &extID, &cid) == nil {
						expSeen++
						if expSeen > maxCand*4 {
							truncated = true
							break
						}
						extByRec[recID] = extID
						cm := canonMatches[cid]
						if _, exists := matchByRec[recID]; !exists {
							m := RecordFieldMatch{
								Field:        spec.Field,
								MatchedValue: cm.MatchedValue,
								CanonicalID:  cid,
								Similarity:   cm.Similarity,
								MatchType:    "canonical_alias",
							}
							matchByRec[recID] = m
							matchByExt[extID] = m
						}
					}
				}
				if err := eRows.Err(); err != nil {
					eRows.Close()
					return nil, fmt.Errorf("iterate canonical field_terms: %w", err)
				}
				eRows.Close()
			}
		}

		// 3b. Expand via companion CanonicalField on records_cN (e.g. sender_aliases -> sender_id slot/JSONB)
		if def.Fuzzy != nil && strings.TrimSpace(def.Fuzzy.CanonicalField) != "" {
			cfName := strings.TrimSpace(def.Fuzzy.CanonicalField)
			cfExpr, cfArgs := canonicalFieldExpr(col, cfName, 2)
			startArg := 2 + len(cfArgs)
			compiledCF, cerr := filter.CompilePredicateOnly(col, mandatoryFilter, "r", "r", startArg)
			if cerr == nil {
				cfSQL := fmt.Sprintf(`
					SELECT r.id, r.external_id, (%s) AS cid
					FROM %s r
					WHERE NOT r.deleted
					  AND (%s) = ANY($1::text[])
					  AND (%s)
					LIMIT %d`,
					cfExpr, col.RecordsTable(), cfExpr, compiledCF.SQL, maxCand*4+1,
				)
				allArgs := append([]any{canonIDs}, cfArgs...)
				allArgs = append(allArgs, compiledCF.Args...)
				if cRows, qerr := tx.Query(ctx, cfSQL, allArgs...); qerr != nil {
					return nil, fmt.Errorf("expand canonical field: %w", qerr)
				} else {
					cfSeen := 0
					for cRows.Next() {
						var recID int64
						var extID, cid string
						if cRows.Scan(&recID, &extID, &cid) == nil {
							cfSeen++
							if cfSeen > maxCand*4 {
								truncated = true
								break
							}
							extByRec[recID] = extID
							cm := canonMatches[cid]
							if _, exists := matchByRec[recID]; !exists {
								m := RecordFieldMatch{
									Field:        spec.Field,
									MatchedValue: cm.MatchedValue,
									CanonicalID:  cid,
									Similarity:   cm.Similarity,
									MatchType:    "canonical_alias",
								}
								matchByRec[recID] = m
								matchByExt[extID] = m
							}
						}
					}
					if err := cRows.Err(); err != nil {
						cRows.Close()
						return nil, fmt.Errorf("iterate canonical field: %w", err)
					}
					cRows.Close()
				}
			}
		}
	}

	// Step 4: Legacy single-value column fallback when record_field_terms_cN had 0 rows for built-in title/actor_label
	if len(matchByRec) == 0 && (spec.Field == "title" || spec.Field == "actor_label" || def.Slot == "actor_label") {
		colName := "actor_label"
		if spec.Field == "title" {
			colName = "title"
		}
		lWhere, lScore, lType, lThreshP, lArgs, nextL := buildMatchSQL("lower(r."+colName+")", effMode, 1, normQ, prefixLike, subLike, thresh)
		compiledLeg, cerr := filter.CompilePredicateOnly(col, mandatoryFilter, "r", "r", nextL)
		if cerr == nil {
			lSQL := fmt.Sprintf(`
				SELECT r.id, r.external_id, r.%s, (%s) AS sim, (%s) AS mtype
				FROM %s r
				WHERE NOT r.deleted
				  AND r.%s IS NOT NULL
				  AND (%s)
				  AND (%s)
				  AND (%s) >= %s
				ORDER BY sim DESC, r.id ASC
				LIMIT %d`,
				colName, lScore, lType, col.RecordsTable(), colName, compiledLeg.SQL, lWhere, lScore, lThreshP, maxCand,
			)
			lArgs = append(lArgs, compiledLeg.Args...)
			if lRows, qerr := tx.Query(ctx, lSQL, lArgs...); qerr == nil {
				foundLeg := false
				for lRows.Next() {
					var recID int64
					var extID, rawVal, mtype string
					var sim float64
					if lRows.Scan(&recID, &extID, &rawVal, &sim, &mtype) == nil {
						foundLeg = true
						candCount++
						if sim > topSim {
							topSim = sim
						}
						extByRec[recID] = extID
						m := RecordFieldMatch{
							Field:        spec.Field,
							MatchedValue: rawVal,
							Similarity:   sim,
							MatchType:    mtype,
						}
						matchByRec[recID] = m
						matchByExt[extID] = m
					}
				}
				lRows.Close()
				if foundLeg && fallback == "" {
					fallback = "legacy_column_trgm"
				}
			}
		}
	}

	recIDs := make([]int64, 0, len(matchByRec))
	extIDs := make([]string, 0, len(matchByRec))
	for rid := range matchByRec {
		recIDs = append(recIDs, rid)
	}
	sort.Slice(recIDs, func(i, j int) bool { return recIDs[i] < recIDs[j] })
	for _, rid := range recIDs {
		if ext, ok := extByRec[rid]; ok {
			extIDs = append(extIDs, ext)
		}
	}

	outcome := "hit"
	if len(recIDs) == 0 {
		outcome = "empty"
	}
	dur := time.Since(t0)
	e.Metrics.ObserveFuzzy(metricOp, mode, fallback, outcome, candCount, topSim, dur)

	return &ResolvedFilter{
		RecordIDs:            recIDs,
		RecordExternalIDs:    extIDs,
		MatchByRecord:        matchByRec,
		MatchByExternalID:    matchByExt,
		ResolvedCanonicalIDs: canonIDs,
		CandidateCount:       candCount,
		Limit:                maxCand,
		Truncated:            truncated,
		TopSimilarity:        topSim,
		FallbackUsed:         fallback,
		TimingMs:             int(dur.Milliseconds()),
	}, nil
}

// MatchField runs standalone field-scoped fuzzy matching, autocomplete, canonical entity resolution,
// optional deduplication, and deterministic keyset pagination.
func (e *Engine) MatchField(ctx context.Context, col *db.Collection, req MatchRequest) (*MatchResponse, error) {
	t0 := time.Now()
	opts, mode, thresh, maxCand, _, err := resolveFieldParams(
		col, req.Field, req.MatchMode, req.Threshold, req.CaseFold, req.StripAccents, req.MaxCandidates,
	)
	if err != nil {
		e.Metrics.ObserveFuzzy("match", "auto", "none", "error", 0, 0, time.Since(t0))
		return nil, err
	}

	limit := req.Limit
	if limit <= 0 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}

	normQ := Normalize(req.Query, opts)
	if normQ == "" {
		e.Metrics.ObserveFuzzy("match", mode, "empty_query", "empty", 0, 0, time.Since(t0))
		return &MatchResponse{
			Field:           req.Field,
			NormalizedQuery: "",
			Matches:         []FieldMatchItem{},
			TimingMs:        int(time.Since(t0).Milliseconds()),
		}, nil
	}

	var curScore float64
	var curKey string
	hasCursor := false
	if req.Cursor != nil && strings.TrimSpace(*req.Cursor) != "" {
		raw, derr := base64.RawURLEncoding.DecodeString(strings.TrimSpace(*req.Cursor))
		if derr != nil {
			return nil, fmt.Errorf("%w: invalid cursor", ErrBadRequest)
		}
		var cur struct {
			S float64 `json:"s"`
			K string  `json:"k"`
		}
		if uerr := json.Unmarshal(raw, &cur); uerr != nil {
			return nil, fmt.Errorf("%w: malformed cursor", ErrBadRequest)
		}
		curScore = cur.S
		curKey = cur.K
		hasCursor = true
	}

	fallback := ""
	effMode := mode
	if utf8.RuneCountInString(normQ) < 3 && (mode == "auto" || mode == "trigram") {
		effMode = "prefix"
		fallback = "short_query_prefix"
	}

	tx, err := e.Store.ReadOnlyPool().BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		e.Metrics.ObserveFuzzy("match", mode, fallback, "error", 0, 0, time.Since(t0))
		return nil, err
	}
	defer tx.Rollback(ctx)

	threshStr := strconv.FormatFloat(thresh, 'f', 4, 64)
	if _, err := tx.Exec(ctx, `SELECT set_config('pg_trgm.similarity_threshold', $1, true), set_config('pg_trgm.word_similarity_threshold', $1, true), set_config('random_page_cost', '1.1', true)`, threshStr); err != nil {
		e.Metrics.ObserveFuzzy("match", mode, fallback, "error", 0, 0, time.Since(t0))
		return nil, err
	}

	prefixLike := escapeLike(normQ) + "%"
	subLike := "%" + escapeLike(normQ) + "%"

	type aggItem struct {
		sortKey         string
		value           string
		normalizedValue string
		canonicalID     string
		displayValue    string
		similarity      float64
		matchType       string
		recordIDs       map[int64]struct{}
		aliases         map[string]struct{}
	}
	items := map[string]*aggItem{}
	totalCands := 0
	topSim := 0.0

	addCand := func(rawVal, normVal, canonID, displayVal string, sim float64, mtype string, recID int64, entityAliases []string) {
		totalCands++
		if sim > topSim {
			topSim = sim
		}
		key := normVal
		if req.Deduplicate {
			if canonID != "" {
				key = "canon:" + canonID
			} else {
				key = "norm:" + normVal
			}
		} else if canonID != "" {
			key = "canon:" + canonID + "|norm:" + normVal
		}
		it, ok := items[key]
		if !ok {
			it = &aggItem{
				sortKey:         key,
				value:           rawVal,
				normalizedValue: normVal,
				canonicalID:     canonID,
				displayValue:    displayVal,
				similarity:      sim,
				matchType:       mtype,
				recordIDs:       map[int64]struct{}{},
				aliases:         map[string]struct{}{},
			}
			items[key] = it
		} else if sim > it.similarity {
			it.similarity = sim
			it.value = rawVal
			it.normalizedValue = normVal
			it.matchType = mtype
		}
		if displayVal != "" && it.displayValue == "" {
			it.displayValue = displayVal
		}
		if recID > 0 {
			it.recordIDs[recID] = struct{}{}
		}
		if rawVal != "" {
			it.aliases[rawVal] = struct{}{}
		}
		for _, al := range entityAliases {
			if al != "" {
				it.aliases[al] = struct{}{}
			}
		}
	}

	// 1. Query record_field_terms_cN joined with records_cN enforcing MandatoryFilter + UserFilter
	tWhere, tScore, tType, tThreshP, tArgs, nextT := buildMatchSQL("t.norm_value", effMode, 1, normQ, prefixLike, subLike, thresh)
	pFieldT := fmt.Sprintf("$%d", nextT)
	tArgs = append(tArgs, req.Field)
	compiled, err := filter.CompileScoped(col, req.MandatoryFilter, req.UserFilter, nil, "", nil, "r", "r", nextT+1)
	if err != nil {
		e.Metrics.ObserveFuzzy("match", mode, fallback, "error", 0, 0, time.Since(t0))
		return nil, err
	}
	tArgs = append(tArgs, compiled.Args...)

	termSQL := fmt.Sprintf(`
		SELECT t.record_id, t.raw_value, t.norm_value, COALESCE(t.canonical_id, ''), (%s) AS sim, (%s) AS mtype
		FROM %s t
		JOIN %s r ON r.id = t.record_id
		WHERE t.field_name = %s
		  AND NOT r.deleted
		  AND (%s)
		  AND (%s)
		  AND (%s) >= %s
		ORDER BY sim DESC, t.norm_value ASC
		LIMIT %d`,
		tScore, tType, col.FieldTermsTable(), col.RecordsTable(), pFieldT, compiled.SQL, tWhere, tScore, tThreshP, maxCand,
	)
	rows, qerr := tx.Query(ctx, termSQL, tArgs...)
	if qerr != nil {
		e.Metrics.ObserveFuzzy("match", mode, fallback, "error", 0, 0, time.Since(t0))
		return nil, fmt.Errorf("match field terms: %w", qerr)
	}
	for rows.Next() {
		var recID int64
		var rawVal, normVal, cid, mtype string
		var sim float64
		if rows.Scan(&recID, &rawVal, &normVal, &cid, &sim, &mtype) == nil {
			addCand(rawVal, normVal, cid, "", sim, mtype, recID, nil)
		}
	}
	rows.Close()

	// 2. Query collection entity alias dictionary (when caller has unscoped read access, OR intersect with visible records)
	aWhere, aScore, aType, aThreshP, aArgs, nextA := buildMatchSQL("a.norm_alias", effMode, 1, normQ, prefixLike, subLike, thresh)
	pColA := fmt.Sprintf("$%d", nextA)
	pFieldA := fmt.Sprintf("$%d", nextA+1)
	aArgs = append(aArgs, col.ID, req.Field)
	aliasSQL := fmt.Sprintf(`
		SELECT a.canonical_id, fe.display_value, fe.aliases, a.raw_alias, a.norm_alias, (%s) AS sim, (%s) AS mtype
		FROM field_entity_aliases a
		JOIN field_entities fe ON fe.collection_id = a.collection_id AND fe.field_name = a.field_name AND fe.canonical_id = a.canonical_id
		WHERE a.collection_id = %s
		  AND a.field_name = %s
		  AND (%s)
		  AND (%s) >= %s
		ORDER BY sim DESC, a.canonical_id ASC
		LIMIT %d`,
		aScore, aType, pColA, pFieldA, aWhere, aScore, aThreshP, maxCand,
	)
	aRows, qerr := tx.Query(ctx, aliasSQL, aArgs...)
	if qerr != nil {
		e.Metrics.ObserveFuzzy("match", mode, fallback, "error", 0, 0, time.Since(t0))
		return nil, fmt.Errorf("match field entities: %w", qerr)
	}
	{
		type entRow struct {
			cid, display, raw, norm, mtype string
			aliases                        []string
			sim                            float64
		}
		var entRows []entRow
		candCanon := map[string]bool{}
		for aRows.Next() {
			var er entRow
			if aRows.Scan(&er.cid, &er.display, &er.aliases, &er.raw, &er.norm, &er.sim, &er.mtype) == nil {
				entRows = append(entRows, er)
				candCanon[er.cid] = true
			}
		}
		if err := aRows.Err(); err != nil {
			aRows.Close()
			e.Metrics.ObserveFuzzy("match", mode, fallback, "error", 0, 0, time.Since(t0))
			return nil, fmt.Errorf("iterate field_entity_aliases: %w", err)
		}
		aRows.Close()

		// Enforce row-level MandatoryFilter when scoped: only include entity dictionary entries that match visible records!
		allowedCanon := map[string]bool{}
		if req.MandatoryFilter == nil && req.UserFilter == nil {
			allowedCanon = candCanon
		} else if len(candCanon) > 0 {
			cidList := make([]string, 0, len(candCanon))
			for cid := range candCanon {
				cidList = append(cidList, cid)
			}
			cScope, cerr := filter.CompileScoped(col, req.MandatoryFilter, req.UserFilter, nil, "", nil, "r", "r", 3)
			if cerr == nil {
				chkSQL := fmt.Sprintf(`
					SELECT DISTINCT t.canonical_id
					FROM %s t
					JOIN %s r ON r.id = t.record_id
					WHERE t.field_name = $1 AND t.canonical_id = ANY($2::text[]) AND NOT r.deleted AND (%s)`,
					col.FieldTermsTable(), col.RecordsTable(), cScope.SQL,
				)
				chkArgs := append([]any{req.Field, cidList}, cScope.Args...)
				if cRows, err := tx.Query(ctx, chkSQL, chkArgs...); err == nil {
					for cRows.Next() {
						var cid string
						if cRows.Scan(&cid) == nil {
							allowedCanon[cid] = true
						}
					}
					cRows.Close()
				}
			}
		}
		for _, er := range entRows {
			if allowedCanon[er.cid] {
				addCand(er.raw, er.norm, er.cid, er.display, er.sim, er.mtype, 0, er.aliases)
			}
		}
	}

	// Deterministic sort: (rounded similarity DESC, sortKey ASC)
	sorted := make([]*aggItem, 0, len(items))
	for _, it := range items {
		it.similarity = math.Round(it.similarity*1e6) / 1e6
		if hasCursor {
			if it.similarity > curScore || (it.similarity == curScore && it.sortKey <= curKey) {
				continue
			}
		}
		sorted = append(sorted, it)
	}
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].similarity != sorted[j].similarity {
			return sorted[i].similarity > sorted[j].similarity
		}
		return sorted[i].sortKey < sorted[j].sortKey
	})

	var nextCursor *string
	if len(sorted) > limit {
		last := sorted[limit-1]
		sorted = sorted[:limit]
		raw, _ := json.Marshal(map[string]any{"s": last.similarity, "k": last.sortKey})
		enc := base64.RawURLEncoding.EncodeToString(raw)
		nextCursor = &enc
	}

	out := make([]FieldMatchItem, 0, len(sorted))
	for _, it := range sorted {
		aliases := make([]string, 0, len(it.aliases))
		for al := range it.aliases {
			aliases = append(aliases, al)
		}
		sort.Strings(aliases)
		out = append(out, FieldMatchItem{
			Value:           it.value,
			NormalizedValue: it.normalizedValue,
			CanonicalID:     it.canonicalID,
			DisplayValue:    it.displayValue,
			Similarity:      it.similarity,
			MatchType:       it.matchType,
			RecordCount:     len(it.recordIDs),
			Aliases:         aliases,
		})
	}

	outcome := "hit"
	if len(out) == 0 {
		outcome = "empty"
	}
	dur := time.Since(t0)
	e.Metrics.ObserveFuzzy("match", mode, fallback, outcome, totalCands, topSim, dur)

	return &MatchResponse{
		Field:           req.Field,
		NormalizedQuery: normQ,
		Matches:         out,
		NextCursor:      nextCursor,
		TotalCandidates: totalCands,
		FallbackUsed:    fallback,
		TimingMs:        int(dur.Milliseconds()),
	}, nil
}

func canonicalFieldExpr(col *db.Collection, cfName string, argIdx int) (string, []any) {
	if def, ok := col.FieldSchema[cfName]; ok && def.Slot != "" {
		return "r." + def.Slot + "::text", nil
	}
	return fmt.Sprintf("(r.fields ->> $%d)", argIdx), []any{cfName}
}
