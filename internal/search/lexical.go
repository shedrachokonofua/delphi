package search

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"strings"
	"time"
	"unicode"

	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
)

// NearClause represents a proximity constraint: termA NEAR/maxDist termB.
type NearClause struct {
	Left    string
	Right   string
	MaxDist int
}

// LexicalOps holds parsed phrase, proximity, and normalized query tokens.
type LexicalOps struct {
	Phrases    []string
	Near       []NearClause
	CleanQuery string
	Terms      []string
}

var (
	quotedPhraseRe = regexp.MustCompile(`"([^"]+)"`)
	nearOpRe       = regexp.MustCompile(`(?i)\b([a-z0-9_.-]+)\s+NEAR(?:/(\d+))?\s+([a-z0-9_.-]+)\b`)
)

// ParseLexicalOperators extracts exact "phrases" and `a NEAR/n b` proximity clauses from a query,
// returning a clean query string safe for BM25 + semantic search alongside exact verification ops.
func ParseLexicalOperators(raw string) LexicalOps {
	ops := LexicalOps{}
	rest := raw

	for _, m := range quotedPhraseRe.FindAllStringSubmatch(raw, -1) {
		p := strings.TrimSpace(m[1])
		if p != "" {
			ops.Phrases = append(ops.Phrases, strings.ToLower(p))
		}
	}
	rest = quotedPhraseRe.ReplaceAllString(rest, " $1 ")

	for _, m := range nearOpRe.FindAllStringSubmatch(rest, -1) {
		dist := 5
		if m[2] != "" {
			n := 0
			for _, ch := range m[2] {
				n = n*10 + int(ch-'0')
			}
			if n > 0 && n <= 50 {
				dist = n
			}
		}
		ops.Near = append(ops.Near, NearClause{
			Left:    strings.ToLower(m[1]),
			Right:   strings.ToLower(m[3]),
			MaxDist: dist,
		})
	}
	rest = nearOpRe.ReplaceAllString(rest, " $1 $3 ")

	clean := strings.Join(strings.Fields(rest), " ")
	ops.CleanQuery = clean
	ops.Terms = TokenizeIdentifiers(clean)
	return ops
}

// TokenizeIdentifiers splits identifiers like CamelCase, snake_case, and kebab-case
// while keeping the original compound token so both exact symbol and component searches hit.
func TokenizeIdentifiers(s string) []string {
	rawFields := strings.Fields(s)
	seen := map[string]bool{}
	out := make([]string, 0, len(rawFields)*2)
	add := func(tok string) {
		tok = strings.ToLower(strings.Trim(tok, `"'()[]{}.,;:!?`))
		if tok == "" || seen[tok] {
			return
		}
		seen[tok] = true
		out = append(out, tok)
	}
	for _, f := range rawFields {
		add(f)
		// Split snake_case, kebab-case, dotted paths
		for _, part := range strings.FieldsFunc(f, func(r rune) bool {
			return r == '_' || r == '-' || r == '.' || r == '/' || r == ':'
		}) {
			add(part)
			// Split CamelCase / PascalCase boundaries
			for _, sub := range splitCamelCase(part) {
				add(sub)
			}
		}
	}
	return out
}

func splitCamelCase(s string) []string {
	runes := []rune(s)
	if len(runes) < 2 {
		return nil
	}
	var out []string
	start := 0
	for i := 1; i < len(runes); i++ {
		prev := runes[i-1]
		curr := runes[i]
		var next rune
		if i+1 < len(runes) {
			next = runes[i+1]
		}
		boundary := (unicode.IsLower(prev) && unicode.IsUpper(curr)) ||
			(unicode.IsUpper(prev) && unicode.IsUpper(curr) && next != 0 && unicode.IsLower(next)) ||
			(unicode.IsLetter(prev) && unicode.IsDigit(curr)) ||
			(unicode.IsDigit(prev) && unicode.IsLetter(curr))
		if boundary {
			out = append(out, string(runes[start:i]))
			start = i
		}
	}
	if start > 0 && start < len(runes) {
		out = append(out, string(runes[start:]))
	}
	return out
}

// ExpandIdentifierQuery appends split sub-tokens when the query contains CamelCase or snake_case symbols
// so BM25 matches both exact identifiers and their constituent words.
func ExpandIdentifierQuery(q string) string {
	toks := TokenizeIdentifiers(q)
	if len(toks) == 0 {
		return q
	}
	origLower := strings.ToLower(q)
	var extra []string
	for _, t := range toks {
		if len(t) >= 2 && !strings.Contains(origLower, t) {
			extra = append(extra, t)
		}
	}
	// Also append split components when q has underscores/camelCase even if substring-contained
	if strings.ContainsAny(q, "_-") || hasCamelBoundary(q) {
		for _, t := range toks {
			if len(t) >= 2 && t != origLower {
				extra = append(extra, t)
			}
		}
	}
	if len(extra) == 0 {
		return q
	}
	seen := map[string]bool{}
	var uniq []string
	for _, e := range extra {
		if !seen[e] {
			seen[e] = true
			uniq = append(uniq, e)
		}
	}
	return q + " " + strings.Join(uniq, " ")
}

func hasCamelBoundary(s string) bool {
	return len(splitCamelCase(s)) > 0
}

// ExpandSynonyms expands a query using a collection's synonym/acronym map (capped at 2 extra variants).
func ExpandSynonyms(q string, syns map[string][]string) []string {
	if len(syns) == 0 || strings.TrimSpace(q) == "" {
		return nil
	}
	normSyns := make(map[string][]string, len(syns))
	for k, vals := range syns {
		kl := strings.ToLower(strings.TrimSpace(k))
		if kl == "" || len(vals) == 0 {
			continue
		}
		normSyns[kl] = vals
	}
	words := strings.Fields(q)
	var variants []string
	for idx, w := range words {
		wl := strings.ToLower(strings.Trim(w, `"'()[]{}.,;:!?`))
		alts, ok := normSyns[wl]
		if !ok {
			continue
		}
		for _, alt := range alts {
			alt = strings.TrimSpace(alt)
			if alt == "" || strings.EqualFold(alt, wl) {
				continue
			}
			cp := append([]string(nil), words...)
			cp[idx] = alt
			variants = append(variants, strings.Join(cp, " "))
			if len(variants) >= 2 {
				return variants
			}
		}
	}
	return variants
}

// MatchesLexicalOps checks exact phrase and NEAR/n proximity constraints against title + text.
func MatchesLexicalOps(title, text string, ops LexicalOps) bool {
	haystack := strings.ToLower(title + " " + text)
	for _, ph := range ops.Phrases {
		if !strings.Contains(haystack, ph) {
			return false
		}
	}
	if len(ops.Near) > 0 {
		words := splitWordsLower(haystack)
		for _, nc := range ops.Near {
			if !matchesNear(words, nc.Left, nc.Right, nc.MaxDist) {
				return false
			}
		}
	}
	return true
}

func splitWordsLower(s string) []string {
	return strings.FieldsFunc(strings.ToLower(s), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_'
	})
}

func matchesNear(words []string, left, right string, maxDist int) bool {
	var posL, posR []int
	for i, w := range words {
		if w == left || strings.HasPrefix(w, left) {
			posL = append(posL, i)
		}
		if w == right || strings.HasPrefix(w, right) {
			posR = append(posR, i)
		}
	}
	for _, a := range posL {
		for _, b := range posR {
			d := a - b
			if d < 0 {
				d = -d
			}
			if d > 0 && d <= maxDist {
				return true
			}
		}
	}
	return false
}

// TitleAndLexicalBoost computes a deterministic field-weighted lexical boost (title > exact phrase > term coverage).
func TitleAndLexicalBoost(title, text string, ops LexicalOps) (titleCoverage, bodyCoverage float64, exactPhrase bool, boost float64) {
	if len(ops.Terms) == 0 {
		return 0, 0, false, 0
	}
	tLower := strings.ToLower(title)
	bLower := strings.ToLower(text)
	tHits := 0
	bHits := 0
	for _, term := range ops.Terms {
		if len(term) < 2 {
			continue
		}
		if strings.Contains(tLower, term) {
			tHits++
		}
		if strings.Contains(bLower, term) || strings.Contains(tLower, term) {
			bHits++
		}
	}
	denom := float64(len(ops.Terms))
	titleCoverage = float64(tHits) / denom
	bodyCoverage = float64(bHits) / denom

	if len(ops.Phrases) > 0 {
		allMatch := true
		for _, ph := range ops.Phrases {
			if !strings.Contains(tLower+" "+bLower, ph) {
				allMatch = false
				break
			}
		}
		exactPhrase = allMatch
	} else if len(ops.CleanQuery) >= 3 && strings.Contains(tLower+" "+bLower, strings.ToLower(ops.CleanQuery)) {
		exactPhrase = true
	}

	// Field-weighted additive boost (small relative to RRF scale ~0.016 so it breaks ties cleanly)
	if titleCoverage > 0 {
		boost += 0.008 * titleCoverage
	}
	if exactPhrase {
		boost += 0.005
	}
	return titleCoverage, bodyCoverage, exactPhrase, boost
}

// runTypoAndPrefixLeg runs a fast pg_trgm / prefix fallback or autocomplete search over record titles & passages
// strictly scoped by MandatoryFilter + user filter.
func (e *Engine) runTypoAndPrefixLeg(
	ctx context.Context,
	col *db.Collection,
	query string,
	prefixMode bool,
	modalities []string,
	allowedRecIDs []int64,
	candLimit int,
	mandatoryFilter *filter.Node,
	rootFilter *filter.Node,
	refinements map[string][]string,
	asOf *time.Time,
	cands map[string]*candItem,
) ([]string, error) {
	q := strings.TrimSpace(query)
	if len(q) < 2 {
		return nil, nil
	}
	compiled, err := filter.CompileScoped(col, mandatoryFilter, rootFilter, refinements, "", asOf, "r", "r", 3)
	if err != nil {
		return nil, err
	}
	likePat := "%" + strings.ReplaceAll(strings.ReplaceAll(q, "%", `\%`), "_", `\_`) + "%"
	if prefixMode {
		likePat = strings.ReplaceAll(strings.ReplaceAll(q, "%", `\%`), "_", `\_`) + "%"
	}
	args := append([]any{q, likePat}, compiled.Args...)
	modWhere := ""
	if len(modalities) > 0 {
		p := fmt.Sprintf("$%d", len(args)+1)
		args = append(args, modalities)
		modWhere += fmt.Sprintf(" AND r.media_modalities && %s::text[]", p)
	}
	if len(allowedRecIDs) > 0 {
		p := fmt.Sprintf("$%d", len(args)+1)
		args = append(args, allowedRecIDs)
		modWhere += fmt.Sprintf(" AND r.id = ANY(%s::bigint[])", p)
	}

	// Leverages records_cN_title_trgm_idx (GIN gin_trgm_ops) for sub-5ms typo & prefix lookup.
	pasExpr := "0::bigint"
	if col.HasPassages() {
		pasExpr = fmt.Sprintf("COALESCE((SELECT p.id FROM %s p WHERE p.set_id = r.current_set_id ORDER BY p.chunk_index ASC LIMIT 1), 0)", col.PassagesTable())
	}
	sqlStr := fmt.Sprintf(`
		SELECT r.id, %s,
		       r.external_id, r.version, COALESCE(r.group_key,''), r.occurred_at,
		       GREATEST(
		         COALESCE(similarity(r.title, $1), 0),
		         CASE WHEN r.title ILIKE $2 THEN 0.85 ELSE 0 END,
		         CASE WHEN r.actor_label ILIKE $2 THEN 0.75 ELSE 0 END
		       ) AS trgm_score
		FROM %s r
		WHERE NOT r.deleted
		  AND (%s)%s
		  AND (
		    r.title %% $1
		    OR r.title ILIKE $2
		    OR r.actor_label ILIKE $2
		  )
		ORDER BY trgm_score DESC, r.id DESC
		LIMIT %d`,
		pasExpr, col.RecordsTable(), compiled.SQL, modWhere, candLimit,
	)

	rows, err := e.Store.Pool.Query(ctx, sqlStr, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var ids []string
	rank := 0
	for rows.Next() {
		var recID, pasID, ver int64
		var extID, grpVal string
		var occ *time.Time
		var score float64
		if err := rows.Scan(&recID, &pasID, &extID, &ver, &grpVal, &occ, &score); err != nil {
			return nil, err
		}
		if score <= 0 || math.IsNaN(score) {
			continue
		}
		rank++
		key := fmt.Sprintf("p:%d", pasID)
		if pasID == 0 {
			key = fmt.Sprintf("r:%d", recID)
		}
		c, ok := cands[key]
		if !ok {
			c = &candItem{
				key: key, recordID: recID, passageID: pasID, externalID: extID,
				version: ver, groupVal: grpVal, occurredAt: occ,
			}
			cands[key] = c
		}
		if !c.hasLex {
			c.hasLex = true
			c.lexRank = rank
			c.lexBM25 = score
		}
		ids = append(ids, key)
	}
	return ids, rows.Err()
}
