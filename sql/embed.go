package sqlschema

import _ "embed"

//go:embed 0001_init.sql
var InitSQL string

//go:embed 0002_full_platform.sql
var Migration0002SQL string

//go:embed 0003_parallel_writes.sql
var Migration0003SQL string

//go:embed 0004_authz_and_sql.sql
var Migration0004SQL string

//go:embed 0005_five_pillars.sql
var Migration0005SQL string

//go:embed 0006_fuzzy_field_terms.sql
var Migration0006SQL string

//go:embed 0007_pg_delphi.sql
var Migration0007SQL string

//go:embed 0008_improvements.sql
var Migration0008SQL string

//go:embed 0009_context_facets_analytics_reindex.sql
var Migration0009SQL string

//go:embed 0010_filter_tokens.sql
var Migration0010SQL string

//go:embed 0011_vector_filter_tokens.sql
var Migration0011SQL string

//go:embed 0012_record_vectors.sql
var Migration0012SQL string

//go:embed 0013_passage_chunk_id_unique.sql
var Migration0013SQL string

//go:embed 0014_feedback_dimensions.sql
var Migration0014SQL string

//go:embed 0015_change_feed.sql
var Migration0015SQL string

//go:embed 0016_graph_evidence.sql
var Migration0016SQL string

//go:embed 0017_tagger_backfill.sql
var Migration0017SQL string

//go:embed 0018_change_feed_txid.sql
var Migration0018SQL string

//go:embed 0019_final_fixes.sql
var Migration0019SQL string

//go:embed 0020_graph_weight_indexes.sql
var Migration0020SQL string
