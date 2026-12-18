-- Delphi 0006: Field-Scoped Fuzzy Lexical Matching & Canonical Entity Resolution
-- Zero new infrastructure; reuses PostgreSQL pg_trgm GIN + text_pattern_ops B-tree indexes.

CREATE EXTENSION IF NOT EXISTS pg_trgm;

-- 1. Collection-partitioned normalized field terms & multivalued aliases (index-backed pg_trgm + B-tree prefix/exact)
CREATE TABLE IF NOT EXISTS record_field_terms (
  collection_id      INT NOT NULL,
  id                 BIGINT GENERATED ALWAYS AS IDENTITY,
  record_id          BIGINT NOT NULL,
  field_name         TEXT NOT NULL,
  raw_value          TEXT NOT NULL,
  norm_value         TEXT NOT NULL,
  canonical_id       TEXT,
  PRIMARY KEY (collection_id, id)
) PARTITION BY LIST (collection_id);

-- 2. Collection-scoped canonical entity & alias dictionary (completely generic across any field/collection)
CREATE TABLE IF NOT EXISTS field_entities (
  collection_id      INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  field_name         TEXT NOT NULL,
  canonical_id       TEXT NOT NULL,
  display_value      TEXT NOT NULL DEFAULT '',
  aliases            TEXT[] NOT NULL DEFAULT '{}',
  norm_aliases       TEXT[] NOT NULL DEFAULT '{}',
  metadata           JSONB NOT NULL DEFAULT '{}'::jsonb,
  updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (collection_id, field_name, canonical_id)
);

CREATE TABLE IF NOT EXISTS field_entity_aliases (
  collection_id      INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  field_name         TEXT NOT NULL,
  canonical_id       TEXT NOT NULL,
  raw_alias          TEXT NOT NULL,
  norm_alias         TEXT NOT NULL,
  PRIMARY KEY (collection_id, field_name, canonical_id, norm_alias),
  FOREIGN KEY (collection_id, field_name, canonical_id)
    REFERENCES field_entities(collection_id, field_name, canonical_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS field_entity_aliases_trgm_idx
  ON field_entity_aliases USING gin (norm_alias gin_trgm_ops) WITH (fastupdate = off);
CREATE INDEX IF NOT EXISTS field_entity_aliases_prefix_idx
  ON field_entity_aliases (collection_id, field_name, norm_alias text_pattern_ops);
CREATE INDEX IF NOT EXISTS field_entity_aliases_canon_idx
  ON field_entity_aliases (collection_id, field_name, canonical_id);

-- Backfill leaf partitions for any pre-existing collections idempotently
DO $$
DECLARE
  rec RECORD;
BEGIN
  FOR rec IN SELECT id FROM collections LOOP
    IF to_regclass('public.record_field_terms_c' || rec.id) IS NULL THEN
      EXECUTE format('CREATE TABLE record_field_terms_c%s PARTITION OF record_field_terms FOR VALUES IN (%s)', rec.id, rec.id);
      IF to_regclass('public.records_c' || rec.id) IS NOT NULL THEN
        EXECUTE format(
          'ALTER TABLE record_field_terms_c%s ADD CONSTRAINT fk_rft_rec_c%s FOREIGN KEY (collection_id, record_id) REFERENCES records_c%s(collection_id, id) ON DELETE CASCADE',
          rec.id, rec.id, rec.id
        );
      END IF;
      EXECUTE format('CREATE INDEX record_field_terms_c%s_rec_idx ON record_field_terms_c%s (record_id)', rec.id, rec.id);
      EXECUTE format('CREATE INDEX record_field_terms_c%s_trgm_idx ON record_field_terms_c%s USING gin (norm_value gin_trgm_ops) WITH (fastupdate = off)', rec.id, rec.id);
      EXECUTE format('CREATE INDEX record_field_terms_c%s_prefix_idx ON record_field_terms_c%s (field_name, norm_value text_pattern_ops)', rec.id, rec.id);
      EXECUTE format('CREATE INDEX record_field_terms_c%s_canon_idx ON record_field_terms_c%s (field_name, canonical_id) WHERE canonical_id IS NOT NULL', rec.id, rec.id);
    END IF;
  END LOOP;
END $$;
