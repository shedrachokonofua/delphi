package sqlquery

import (
	"fmt"
	"sort"
	"strings"

	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
)

// AuthorizedCollection pairs a collection with the caller's resolved mandatory authz scope.
type AuthorizedCollection struct {
	Collection      *db.Collection
	MandatoryFilter *filter.Node
	ScopeHash       string
}

// VirtualColumn describes one exposed column of a logical virtual table.
type VirtualColumn struct {
	Name        string `json:"name"`
	Type        string `json:"type"`
	Description string `json:"description,omitempty"`

	// Internal projection mapping for base CTE compilation
	slotExpr      string // e.g. "r.external_id" or "r.slot_k1"
	jsonFieldKey  string // non-empty when projected from r.fields ->> $param
	jsonFieldType string // keyword | keyword[] | bool | int64 | timestamptz | trgm_text
}

// VirtualTable describes one logical table exposed to analytical SQL queries.
type VirtualTable struct {
	Name         string
	Aliases      []string
	CTEName      string
	IsLinks      bool
	IsMedia      bool
	IsFieldTerms bool
	Collection   *AuthorizedCollection // nil for links / cross-collection media/field_terms
	Columns      []VirtualColumn
	ColumnMap    map[string]VirtualColumn // lowercase column name -> VirtualColumn
	TimeCols     map[string]bool          // lowercase column names of type timestamptz
}

// SchemaTableInfo is the JSON-friendly description of a virtual table.
type SchemaTableInfo struct {
	Name    string          `json:"name"`
	Aliases []string        `json:"aliases,omitempty"`
	Columns []VirtualColumn `json:"columns"`
}

// SchemaInfo describes the virtual tables, columns, and example queries available to a caller.
type SchemaInfo struct {
	Collection string            `json:"collection,omitempty"`
	Tables     []SchemaTableInfo `json:"tables"`
	Examples   []string          `json:"examples"`
}

// Catalog holds the virtual tables authorized for a single SQL request.
type Catalog struct {
	SingleCollection bool
	PrimaryCol       *AuthorizedCollection
	ReadableCols     []AuthorizedCollection
	OrderedTables    []*VirtualTable
	TablesByLookup   map[string]*VirtualTable // lowercase exact name or alias -> table
	ColsByLookup     map[string]*AuthorizedCollection
}

// BuildSingleCollectionCatalog builds the virtual schema (`records` and `links`) for a single collection.
// readableCols should contain all collections the caller has read permission on (used to authorize `links` targets).
func BuildSingleCollectionCatalog(col AuthorizedCollection, readableCols []AuthorizedCollection) *Catalog {
	cat := &Catalog{
		SingleCollection: true,
		PrimaryCol:       &col,
		ReadableCols:     ensureContainsCol(readableCols, col),
		TablesByLookup:   map[string]*VirtualTable{},
		ColsByLookup:     map[string]*AuthorizedCollection{},
	}

	recTable := buildRecordsVirtualTable("records", nil, internalPrefix+"records", &col)
	linksTable := buildSingleLinksVirtualTable(internalPrefix + "links")
	mediaTable := buildSingleMediaVirtualTable(internalPrefix+"media", &col)
	ftTable := buildSingleFieldTermsVirtualTable(internalPrefix+"field_terms", &col)

	cat.OrderedTables = []*VirtualTable{recTable, linksTable, mediaTable, ftTable}
	cat.TablesByLookup["records"] = recTable
	cat.TablesByLookup["links"] = linksTable
	cat.TablesByLookup["media"] = mediaTable
	cat.TablesByLookup["field_terms"] = ftTable
	cat.ColsByLookup[strings.ToLower(col.Collection.Name)] = &col
	cat.ColsByLookup["records"] = &col
	return cat
}

// BuildCrossCollectionCatalog builds the cross-collection virtual schema exposing each readable
// collection plus an authorized `links` table.
func BuildCrossCollectionCatalog(readableCols []AuthorizedCollection) *Catalog {
	sorted := make([]AuthorizedCollection, len(readableCols))
	copy(sorted, readableCols)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].Collection.Name < sorted[j].Collection.Name
	})

	cat := &Catalog{
		SingleCollection: false,
		ReadableCols:     sorted,
		TablesByLookup:   map[string]*VirtualTable{},
		ColsByLookup:     map[string]*AuthorizedCollection{},
	}

	// Precompute exact names and normalized alias counts to ensure aliases are registered ONLY when unambiguous.
	exactLower := map[string]bool{"links": true, "media": true, "field_terms": true}
	normCounts := map[string]int{}
	for _, rc := range sorted {
		lower := strings.ToLower(rc.Collection.Name)
		exactLower[lower] = true
		norm := normalizeCollectionAlias(lower)
		if norm != lower {
			normCounts[norm]++
		}
	}

	for i := range sorted {
		rc := &sorted[i]
		name := rc.Collection.Name
		lower := strings.ToLower(name)
		norm := normalizeCollectionAlias(lower)
		var aliases []string
		if norm != lower && !exactLower[norm] && normCounts[norm] == 1 {
			aliases = []string{norm}
		}
		cteName := fmt.Sprintf("%scol_%d", internalPrefix, i)
		vt := buildRecordsVirtualTable(name, aliases, cteName, rc)
		cat.OrderedTables = append(cat.OrderedTables, vt)
		cat.TablesByLookup[lower] = vt
		cat.ColsByLookup[lower] = rc
		for _, a := range aliases {
			cat.TablesByLookup[a] = vt
			cat.ColsByLookup[a] = rc
		}
	}

	linksTable := buildCrossLinksVirtualTable(internalPrefix + "links")
	mediaTable := buildCrossMediaVirtualTable(internalPrefix + "media")
	ftTable := buildCrossFieldTermsVirtualTable(internalPrefix + "field_terms")
	cat.OrderedTables = append(cat.OrderedTables, linksTable, mediaTable, ftTable)
	cat.TablesByLookup["links"] = linksTable
	cat.TablesByLookup["media"] = mediaTable
	cat.TablesByLookup["field_terms"] = ftTable
	return cat
}

// Schema returns a caller-friendly description of exposed virtual tables, columns, and example SQL queries.
func (c *Catalog) Schema() SchemaInfo {
	info := SchemaInfo{
		Tables: make([]SchemaTableInfo, 0, len(c.OrderedTables)),
	}
	if c.SingleCollection && c.PrimaryCol != nil {
		info.Collection = c.PrimaryCol.Collection.Name
	}
	for _, vt := range c.OrderedTables {
		cols := make([]VirtualColumn, len(vt.Columns))
		copy(cols, vt.Columns)
		info.Tables = append(info.Tables, SchemaTableInfo{
			Name:    vt.Name,
			Aliases: vt.Aliases,
			Columns: cols,
		})
	}
	if c.SingleCollection {
		info.Examples = []string{
			"SELECT external_id, title, occurred_at, delphi_score('search query') AS score FROM records WHERE delphi_score('search query') > 0 ORDER BY score DESC LIMIT 20",
			"SELECT tags, COUNT(*) AS n FROM records GROUP BY tags ORDER BY n DESC LIMIT 20",
			"SELECT r.external_id, r.title, l.relation, l.target_collection, l.target_external_id FROM records r JOIN links l ON l.source_external_id = r.external_id LIMIT 50",
		}
	} else {
		firstName := `"collection_name"`
		if len(c.ReadableCols) > 0 {
			firstName = quoteIdent(c.ReadableCols[0].Collection.Name)
		}
		info.Examples = []string{
			fmt.Sprintf("SELECT external_id, title, occurred_at FROM %s ORDER BY occurred_at DESC NULLS LAST LIMIT 20", firstName),
			"SELECT source_collection, target_collection, relation, COUNT(*) AS edge_count FROM links GROUP BY 1, 2, 3 ORDER BY edge_count DESC LIMIT 20",
		}
		if len(c.ReadableCols) > 0 {
			cname := c.ReadableCols[0].Collection.Name
			info.Examples = append(info.Examples,
				fmt.Sprintf("SELECT r.external_id, r.title, delphi_score('%s', 'search query') AS score FROM %s r ORDER BY score DESC LIMIT 20", strings.ReplaceAll(cname, "'", "''"), quoteIdent(cname)),
			)
		}
	}
	return info
}

func normalizeCollectionAlias(lower string) string {
	r := strings.NewReplacer(".", "_", "-", "_")
	return r.Replace(lower)
}

func ensureContainsCol(list []AuthorizedCollection, col AuthorizedCollection) []AuthorizedCollection {
	out := make([]AuthorizedCollection, 0, len(list)+1)
	found := false
	for _, rc := range list {
		if rc.Collection.ID == col.Collection.ID {
			out = append(out, col)
			found = true
		} else {
			out = append(out, rc)
		}
	}
	if !found {
		out = append(out, col)
	}
	return out
}

func buildRecordsVirtualTable(name string, aliases []string, cteName string, ac *AuthorizedCollection) *VirtualTable {
	cols := []VirtualColumn{
		{Name: "external_id", Type: "text", Description: "Caller-assigned record identifier", slotExpr: "r.external_id"},
		{Name: "parent_external_id", Type: "text", Description: "Optional parent record identifier", slotExpr: "r.parent_external_id"},
		{Name: "title", Type: "text", Description: "Record title", slotExpr: "r.title"},
		{Name: "body", Type: "text", Description: "Record text body", slotExpr: "r.body"},
		{Name: "tags", Type: "text[]", Description: "Record tags", slotExpr: "r.tags"},
		{Name: "occurred_at", Type: "timestamptz", Description: "Primary event timestamp", slotExpr: "r.occurred_at"},
		{Name: "valid_from", Type: "timestamptz", Description: "Valid-time start", slotExpr: "r.valid_from"},
		{Name: "valid_until", Type: "timestamptz", Description: "Valid-time end", slotExpr: "r.valid_until"},
		{Name: "updated_at", Type: "timestamptz", Description: "Last update timestamp", slotExpr: "r.updated_at"},
		{Name: "group_key", Type: "text", Description: "Grouping key (e.g. conversation_id)", slotExpr: "r.group_key"},
		{Name: "actor_label", Type: "text", Description: "Actor / author display label", slotExpr: "r.actor_label"},
		{Name: "fields", Type: "jsonb", Description: "Raw metadata fields JSON object", slotExpr: "r.fields"},
		{Name: "derived", Type: "jsonb", Description: "Derived auto-tagger classifications JSON object", slotExpr: "r.derived"},
		{Name: "media_modalities", Type: "text[]", Description: "Attached media modalities (image, pdf_page, audio_segment, video_segment)", slotExpr: "r.media_modalities"},
	}

	colMap := make(map[string]VirtualColumn, len(cols)+len(ac.Collection.FieldSchema))
	timeCols := map[string]bool{}
	for _, c := range cols {
		lc := strings.ToLower(c.Name)
		colMap[lc] = c
		if c.Type == "timestamptz" {
			timeCols[lc] = true
		}
	}

	// Append every declared FieldSchema field (sorted deterministically), skipping names already in built-ins.
	fieldNames := make([]string, 0, len(ac.Collection.FieldSchema))
	for fn := range ac.Collection.FieldSchema {
		fieldNames = append(fieldNames, fn)
	}
	sort.Strings(fieldNames)

	for _, fn := range fieldNames {
		lc := strings.ToLower(fn)
		if _, exists := colMap[lc]; exists {
			continue
		}
		if strings.HasPrefix(lc, internalPrefix) {
			continue
		}
		def := ac.Collection.FieldSchema[fn]
		sqlType := fieldDefSQLType(def.Type)
		vc := VirtualColumn{
			Name:        fn,
			Type:        sqlType,
			Description: fmt.Sprintf("Declared schema field (%s)", def.Type),
		}
		if def.Slot != "" && isAllowedPhysicalSlot(def.Slot) {
			vc.slotExpr = "r." + def.Slot
		} else {
			vc.jsonFieldKey = fn
			vc.jsonFieldType = def.Type
		}
		cols = append(cols, vc)
		colMap[lc] = vc
		if sqlType == "timestamptz" {
			timeCols[lc] = true
		}
	}

	return &VirtualTable{
		Name:       name,
		Aliases:    aliases,
		CTEName:    cteName,
		Collection: ac,
		Columns:    cols,
		ColumnMap:  colMap,
		TimeCols:   timeCols,
	}
}

func buildSingleLinksVirtualTable(cteName string) *VirtualTable {
	cols := []VirtualColumn{
		{Name: "source_external_id", Type: "text", Description: "Source record external_id"},
		{Name: "target_collection", Type: "text", Description: "Target collection name"},
		{Name: "target_external_id", Type: "text", Description: "Target record external_id"},
		{Name: "relation", Type: "text", Description: "Link relation label"},
		{Name: "weight", Type: "double precision", Description: "Edge weight"},
	}
	colMap := make(map[string]VirtualColumn, len(cols))
	for _, c := range cols {
		colMap[c.Name] = c
	}
	return &VirtualTable{
		Name:      "links",
		CTEName:   cteName,
		IsLinks:   true,
		Columns:   cols,
		ColumnMap: colMap,
		TimeCols:  map[string]bool{},
	}
}

func buildSingleMediaVirtualTable(cteName string, ac *AuthorizedCollection) *VirtualTable {
	cols := []VirtualColumn{
		{Name: "record_external_id", Type: "text", Description: "Parent record external_id"},
		{Name: "chunk_id", Type: "text", Description: "Media passage chunk identifier"},
		{Name: "modality", Type: "text", Description: "Media modality (image, pdf_page, audio_segment, video_segment)"},
		{Name: "media_uri", Type: "text", Description: "Media object URI"},
		{Name: "media_mime", Type: "text", Description: "Media MIME type"},
		{Name: "media_sha256", Type: "text", Description: "Optional media content SHA-256"},
		{Name: "derived_text", Type: "text", Description: "OCR, caption, or transcript text"},
		{Name: "locator", Type: "jsonb", Description: "Structured page/timestamp/bounding-box locator"},
		{Name: "occurred_at", Type: "timestamptz", Description: "Parent record event timestamp"},
		{Name: "tags", Type: "text[]", Description: "Parent record tags"},
	}
	colMap := make(map[string]VirtualColumn, len(cols))
	for _, c := range cols {
		colMap[c.Name] = c
	}
	return &VirtualTable{
		Name:       "media",
		CTEName:    cteName,
		IsMedia:    true,
		Collection: ac,
		Columns:    cols,
		ColumnMap:  colMap,
		TimeCols:   map[string]bool{"occurred_at": true},
	}
}

func buildCrossMediaVirtualTable(cteName string) *VirtualTable {
	cols := []VirtualColumn{
		{Name: "collection", Type: "text", Description: "Collection name"},
		{Name: "record_external_id", Type: "text", Description: "Parent record external_id"},
		{Name: "chunk_id", Type: "text", Description: "Media passage chunk identifier"},
		{Name: "modality", Type: "text", Description: "Media modality (image, pdf_page, audio_segment, video_segment)"},
		{Name: "media_uri", Type: "text", Description: "Media object URI"},
		{Name: "media_mime", Type: "text", Description: "Media MIME type"},
		{Name: "media_sha256", Type: "text", Description: "Optional media content SHA-256"},
		{Name: "derived_text", Type: "text", Description: "OCR, caption, or transcript text"},
		{Name: "locator", Type: "jsonb", Description: "Structured page/timestamp/bounding-box locator"},
		{Name: "occurred_at", Type: "timestamptz", Description: "Parent record event timestamp"},
		{Name: "tags", Type: "text[]", Description: "Parent record tags"},
	}
	colMap := make(map[string]VirtualColumn, len(cols))
	for _, c := range cols {
		colMap[c.Name] = c
	}
	return &VirtualTable{
		Name:      "media",
		CTEName:   cteName,
		IsMedia:   true,
		Columns:   cols,
		ColumnMap: colMap,
		TimeCols:  map[string]bool{"occurred_at": true},
	}
}

func buildCrossLinksVirtualTable(cteName string) *VirtualTable {
	cols := []VirtualColumn{
		{Name: "source_collection", Type: "text", Description: "Source collection name"},
		{Name: "source_external_id", Type: "text", Description: "Source record external_id"},
		{Name: "target_collection", Type: "text", Description: "Target collection name"},
		{Name: "target_external_id", Type: "text", Description: "Target record external_id"},
		{Name: "relation", Type: "text", Description: "Link relation label"},
		{Name: "weight", Type: "double precision", Description: "Edge weight"},
	}
	colMap := make(map[string]VirtualColumn, len(cols))
	for _, c := range cols {
		colMap[c.Name] = c
	}
	return &VirtualTable{
		Name:      "links",
		CTEName:   cteName,
		IsLinks:   true,
		Columns:   cols,
		ColumnMap: colMap,
		TimeCols:  map[string]bool{},
	}
}

func buildSingleFieldTermsVirtualTable(cteName string, ac *AuthorizedCollection) *VirtualTable {
	cols := []VirtualColumn{
		{Name: "record_external_id", Type: "text", Description: "Parent record external_id"},
		{Name: "field_name", Type: "text", Description: "Indexed metadata field name"},
		{Name: "raw_value", Type: "text", Description: "Original indexed alias or field value"},
		{Name: "norm_value", Type: "text", Description: "Normalized (case/accent-folded) value"},
		{Name: "canonical_id", Type: "text", Description: "Optional canonical entity ID"},
		{Name: "occurred_at", Type: "timestamptz", Description: "Parent record event timestamp"},
	}
	colMap := make(map[string]VirtualColumn, len(cols))
	for _, c := range cols {
		colMap[c.Name] = c
	}
	return &VirtualTable{
		Name:         "field_terms",
		CTEName:      cteName,
		IsFieldTerms: true,
		Collection:   ac,
		Columns:      cols,
		ColumnMap:    colMap,
		TimeCols:     map[string]bool{"occurred_at": true},
	}
}

func buildCrossFieldTermsVirtualTable(cteName string) *VirtualTable {
	cols := []VirtualColumn{
		{Name: "collection", Type: "text", Description: "Collection name"},
		{Name: "record_external_id", Type: "text", Description: "Parent record external_id"},
		{Name: "field_name", Type: "text", Description: "Indexed metadata field name"},
		{Name: "raw_value", Type: "text", Description: "Original indexed alias or field value"},
		{Name: "norm_value", Type: "text", Description: "Normalized (case/accent-folded) value"},
		{Name: "canonical_id", Type: "text", Description: "Optional canonical entity ID"},
		{Name: "occurred_at", Type: "timestamptz", Description: "Parent record event timestamp"},
	}
	colMap := make(map[string]VirtualColumn, len(cols))
	for _, c := range cols {
		colMap[c.Name] = c
	}
	return &VirtualTable{
		Name:         "field_terms",
		CTEName:      cteName,
		IsFieldTerms: true,
		Columns:      cols,
		ColumnMap:    colMap,
		TimeCols:     map[string]bool{"occurred_at": true},
	}
}

func fieldDefSQLType(typ string) string {
	switch typ {
	case "bool":
		return "boolean"
	case "int64":
		return "bigint"
	case "timestamptz":
		return "timestamptz"
	case "keyword[]":
		return "text[]"
	default:
		return "text"
	}
}

func isAllowedPhysicalSlot(slot string) bool {
	switch slot {
	case "group_key", "occurred_at", "actor_label", "tags",
		"slot_k1", "slot_k2", "slot_k3", "slot_k4",
		"slot_b1", "slot_b2", "slot_i1", "slot_i2":
		return true
	default:
		return false
	}
}
