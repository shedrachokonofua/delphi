-- pg_delphi 0.1.0: one SQL call makes a Postgres table searchable in Delphi.
--
-- Postgres never talks to Delphi directly. Every record, tombstone, collection change and reconcile
-- page is a transactional jetstream.publish() (pg_jetstream: logical WAL message, delivered to NATS
-- JetStream after COMMIT, never on ROLLBACK) on Delphi's existing wire contract:
--
--   delphi.ingest.<collection>.upsert|delete     NATSIngestMessage            (stream DELPHI_INGEST)
--   delphi.control.<collection>.upsert|delete    collection + field_schema    (stream DELPHI_CONTROL)
--   delphi.control.<collection>.reconcile        fenced reconcile open/page/commit
--
-- Design notes live in docs/design.md; every non-obvious choice below points there as [Dn].

\echo Use "CREATE EXTENSION pg_delphi" to load this file. \quit

-- ---------------------------------------------------------------------------------------------
-- Catalog
-- ---------------------------------------------------------------------------------------------

-- [D3] One monotonic version source per database. Starts at the current Unix time in microseconds so
-- versions are always above any timestamp-based versions a previous producer used for the same
-- collection (Orion's outbox uses Date.now()*1000), and so a dump/restore can never step backwards.
CREATE SEQUENCE delphi.version_seq AS bigint;
SELECT pg_catalog.setval('delphi.version_seq',
                         pg_catalog.floor(extract(epoch FROM pg_catalog.clock_timestamp()) * 1000000)::bigint);
SELECT pg_catalog.pg_extension_config_dump('delphi.version_seq', '');
GRANT USAGE ON SEQUENCE delphi.version_seq TO PUBLIC;

-- The mapped form of one source row (output of the generated <table>__delphi_map function).
CREATE TYPE delphi.mapped AS (
    external_id  text,
    in_scope     boolean,   -- "where" filter (true when no filter)
    title        text,
    body         text,
    field_values text[],    -- parallel to syncs.field_names, already rendered to Delphi strings
    tags         text[],
    links        jsonb,     -- [{target_collection, target_external_id, relation[, weight]}], normalized
    parent       text
);

CREATE TABLE delphi.syncs (
    id                    integer      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    relid                 regclass     NOT NULL UNIQUE,
    owner                 name         NOT NULL DEFAULT current_user,
    collection            text         NOT NULL UNIQUE,
    source                text         NOT NULL,           -- Delphi-Source header: <cluster>/<db>/<schema.table>
    options               jsonb        NOT NULL,           -- the delphi.sync() arguments, verbatim
    cfg                   jsonb        NOT NULL,           -- compiled runtime config passed to publishers
    field_names           text[]       NOT NULL,
    field_schema          jsonb        NOT NULL,
    fn_schema             name         NOT NULL,           -- schema holding the generated functions
    fn_prefix             name         NOT NULL,           -- <table>__delphi
    state                 text         NOT NULL CHECK (state IN ('backfill', 'live')),
    backfill_after        jsonb,                           -- primary-key checkpoint (resumable backfill)
    backfill_rows         bigint       NOT NULL DEFAULT 0,
    backfill_started_at   timestamptz,
    backfill_finished_at  timestamptz,
    reconcile_every       interval,
    last_reconcile_at     timestamptz,
    last_reconcile_rows   bigint,
    last_reconcile_session uuid,
    last_error            text,
    last_error_at         timestamptz,
    created_at            timestamptz  NOT NULL DEFAULT now(),
    updated_at            timestamptz  NOT NULL DEFAULT now()
);
COMMENT ON TABLE delphi.syncs IS 'pg_delphi: one row per table synced into a Delphi collection.';
SELECT pg_catalog.pg_extension_config_dump('delphi.syncs', '');

-- [D6] Each owner sees and manages only their own syncs (superusers see all).
ALTER TABLE delphi.syncs ENABLE ROW LEVEL SECURITY;
CREATE POLICY syncs_owner ON delphi.syncs
    USING (pg_catalog.pg_has_role(current_user, owner, 'MEMBER'))
    WITH CHECK (pg_catalog.pg_has_role(current_user, owner, 'MEMBER'));
GRANT SELECT, INSERT, UPDATE, DELETE ON delphi.syncs TO PUBLIC;
GRANT USAGE ON SCHEMA delphi TO PUBLIC;

-- ---------------------------------------------------------------------------------------------
-- Small pure helpers (IMMUTABLE, used by generated mapping code and hashing)
-- ---------------------------------------------------------------------------------------------

-- JSON string literal exactly as JavaScript's JSON.stringify writes it (null for NULL).
CREATE FUNCTION delphi.json_str(t text) RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT COALESCE(pg_catalog.to_json(t)::text, 'null') $$;

-- Compact JSON array of strings, order preserved.
CREATE FUNCTION delphi.json_text_array(a text[]) RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$
    SELECT '[' || COALESCE(pg_catalog.string_agg(delphi.json_str(x), ',' ORDER BY i), '') || ']'
    FROM pg_catalog.unnest(a) WITH ORDINALITY AS u(x, i)
$$;

-- RFC 3339 UTC with microseconds (parsed by Go's time.RFC3339 / RFC3339Nano).
CREATE FUNCTION delphi.rfc3339(ts timestamptz) RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT pg_catalog.to_char(ts AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') $$;

CREATE FUNCTION delphi.bool_text(b boolean) RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE WHEN b THEN 'true' WHEN NOT b THEN 'false' END $$;

-- Trim, drop empties, dedupe, sort bytewise (COLLATE "C") so hashes never depend on input order.
CREATE FUNCTION delphi.norm_tags(a text[]) RETURNS text[]
LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$
    SELECT COALESCE(pg_catalog.array_agg(DISTINCT t COLLATE "C" ORDER BY t COLLATE "C"), '{}')
    FROM (SELECT pg_catalog.btrim(x) AS t FROM pg_catalog.unnest(a) AS x) s
    WHERE t IS NOT NULL AND t <> ''
$$;

-- Link objects for one link spec.
CREATE FUNCTION delphi.link_set(target_collection text, relation text, weight double precision, targets text[])
RETURNS jsonb
LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$
    SELECT COALESCE(pg_catalog.jsonb_agg(
               pg_catalog.jsonb_build_object('target_collection', target_collection,
                                             'target_external_id', t,
                                             'relation', relation)
               || CASE WHEN weight IS NULL THEN '{}'::jsonb ELSE pg_catalog.jsonb_build_object('weight', weight) END),
           '[]'::jsonb)
    FROM (SELECT pg_catalog.btrim(x) AS t FROM pg_catalog.unnest(targets) AS x) s
    WHERE t IS NOT NULL AND t <> ''
$$;

-- Dedupe on (collection, target, relation), drop self-links, sort bytewise.
CREATE FUNCTION delphi.norm_links(links jsonb, self_collection text, self_external_id text) RETURNS jsonb
LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$
    SELECT COALESCE(pg_catalog.jsonb_agg(l ORDER BY c COLLATE "C", t COLLATE "C", r COLLATE "C"), '[]'::jsonb)
    FROM (
        SELECT DISTINCT ON (c COLLATE "C", t COLLATE "C", r COLLATE "C") l, c, t, r
        FROM (
            SELECT e AS l, e->>'target_collection' AS c, e->>'target_external_id' AS t, e->>'relation' AS r
            FROM pg_catalog.jsonb_array_elements(COALESCE(links, '[]'::jsonb)) AS e
        ) x
        WHERE NOT (c = self_collection AND t = self_external_id)
        ORDER BY c COLLATE "C", t COLLATE "C", r COLLATE "C", (l->>'weight')::double precision DESC NULLS LAST
    ) d
$$;

-- Compact JSON of links in fixed key order (hash input).
CREATE FUNCTION delphi.links_json(links jsonb) RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$
    SELECT '[' || COALESCE(pg_catalog.string_agg(
               '{"target_collection":' || delphi.json_str(e->>'target_collection')
            || ',"target_external_id":' || delphi.json_str(e->>'target_external_id')
            || ',"relation":' || delphi.json_str(e->>'relation')
            || CASE WHEN e ? 'weight' THEN ',"weight":' || ((e->>'weight')::double precision)::text ELSE '' END
            || '}', ',' ORDER BY i), '') || ']'
    FROM pg_catalog.jsonb_array_elements(COALESCE(links, '[]'::jsonb)) WITH ORDINALITY AS u(e, i)
$$;

-- Compact JSON object of fields in declared order, NULL values omitted (hash input).
CREATE FUNCTION delphi.fields_json(names text[], vals text[]) RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$
    SELECT '{' || COALESCE(pg_catalog.string_agg(delphi.json_str(n) || ':' || delphi.json_str(v), ',' ORDER BY i), '') || '}'
    FROM unnest(names, vals) WITH ORDINALITY AS u(n, v, i)
    WHERE v IS NOT NULL
$$;

-- Truncate to at most max_bytes of UTF-8 on a character boundary.
CREATE FUNCTION delphi.truncate_utf8(t text, max_bytes integer) RETURNS text
LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE
AS $$
DECLARE
    n integer;
BEGIN
    IF t IS NULL OR pg_catalog.octet_length(t) <= max_bytes THEN
        RETURN t;
    END IF;
    n := LEAST(pg_catalog.length(t), max_bytes);
    LOOP
        t := pg_catalog.left(t, n);
        EXIT WHEN pg_catalog.octet_length(t) <= max_bytes;
        n := n - GREATEST(1, (pg_catalog.octet_length(t) - max_bytes) / 4);
    END LOOP;
    RETURN t;
END
$$;

-- ---------------------------------------------------------------------------------------------
-- Record building and publishing  [D1][D3]
-- ---------------------------------------------------------------------------------------------

-- Build one NATSIngestMessage upsert from a mapped row.
--   content_hash = sha256 of {"title":..,"text":..,"links":[..]}          (changes => re-embed)
--   meta_hash    = sha256 of {"fields":{..},"tags":[..][,"parent":..]}    (changes => embeddings reused)
-- Both are compact JSON in fixed key order: identical to what Orion's outbox hashed, so a cutover does
-- not re-embed unchanged notes.
CREATE FUNCTION delphi.record(cfg jsonb, m delphi.mapped, version bigint) RETURNS jsonb
LANGUAGE plpgsql STABLE
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    names    text[] := ARRAY(SELECT jsonb_array_elements_text(cfg->'field_names'));
    max_text integer := COALESCE((cfg->>'max_text_bytes')::integer, 524288);
    max_msg  integer := COALESCE((cfg->>'max_message_bytes')::integer, 760000);
    body     text := m.body;
    title    text := delphi.truncate_utf8(m.title, 8192);
    links    jsonb := COALESCE(m.links, '[]'::jsonb);
    tags     text[] := COALESCE(m.tags, '{}');
    vals     text[] := m.field_values;
    truncated boolean := false;
    content  text;
    meta     text;
    rec      jsonb;
BEGIN
    IF octet_length(body) > max_text THEN
        body := delphi.truncate_utf8(body, max_text);
        truncated := true;
    END IF;
    LOOP
        IF truncated THEN
            names := names || 'delphi_truncated'::text;
            vals  := vals || 'true'::text;
        END IF;
        content := '{"title":' || delphi.json_str(title)
                || ',"text":' || delphi.json_str(body)
                || ',"links":' || delphi.links_json(links) || '}';
        meta := '{"fields":' || delphi.fields_json(names, vals)
             || ',"tags":' || delphi.json_text_array(tags)
             || CASE WHEN m.parent IS NOT NULL THEN ',"parent":' || delphi.json_str(m.parent) ELSE '' END
             || '}';
        rec := jsonb_build_object(
            'collection',   cfg->>'collection',
            'op',           'upsert',
            'external_id',  m.external_id,
            'version',      version,
            'content_hash', encode(sha256(convert_to(content, 'UTF8')), 'hex'),
            'meta_hash',    encode(sha256(convert_to(meta, 'UTF8')), 'hex'),
            'text',         body,
            'fields',       (SELECT COALESCE(jsonb_object_agg(n, v), '{}'::jsonb)
                               FROM unnest(names, vals) AS u(n, v) WHERE v IS NOT NULL),
            'tags',         to_jsonb(tags));
        IF title IS NOT NULL THEN rec := rec || jsonb_build_object('title', title); END IF;
        IF jsonb_array_length(links) > 0 THEN rec := rec || jsonb_build_object('links', links); END IF;
        IF m.parent IS NOT NULL THEN rec := rec || jsonb_build_object('parent_external_id', m.parent); END IF;
        IF (cfg->>'skip_embedding')::boolean THEN rec := rec || '{"skip_embedding": true}'::jsonb; END IF;

        -- [D10] Stay under pg_jetstream.max_message_bytes (oversize_policy=error would fail the write).
        EXIT WHEN octet_length(rec::text) <= max_msg OR body IS NULL OR body = '';
        IF NOT truncated THEN
            truncated := true;
        ELSE
            names := names[1:array_length(names, 1) - 1];
            vals  := vals[1:array_length(vals, 1) - 1];
        END IF;
        body := delphi.truncate_utf8(body, octet_length(body) / 2);
    END LOOP;
    RETURN rec;
END
$$;

-- All publishes go through here: raw Delphi JSON, exact subject (no pg_jetstream prefix), producer
-- headers. pg_jetstream adds Nats-Msg-Id (<sysid>:<commit_lsn>:<seq>) and traceparent itself. [D6]
CREATE FUNCTION delphi.publish(subject text, payload jsonb, source text) RETURNS void
LANGUAGE plpgsql VOLATILE
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    PERFORM jetstream.publish(
        subject,
        payload,
        headers => jsonb_build_object(
            'Delphi-Source', source,
            'Delphi-Produced-At', delphi.rfc3339(clock_timestamp())),
        raw     => true,
        qualify => false);
END
$$;

CREATE FUNCTION delphi.emit_upsert(cfg jsonb, m delphi.mapped) RETURNS bigint
LANGUAGE plpgsql VOLATILE
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    v bigint := nextval('delphi.version_seq');
BEGIN
    PERFORM delphi.publish('delphi.ingest.' || (cfg->>'collection') || '.upsert',
                           delphi.record(cfg, m, v), cfg->>'source');
    RETURN v;
END
$$;

CREATE FUNCTION delphi.emit_delete(cfg jsonb, external_id text) RETURNS bigint
LANGUAGE plpgsql VOLATILE
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    v bigint := nextval('delphi.version_seq');
BEGIN
    PERFORM delphi.publish('delphi.ingest.' || (cfg->>'collection') || '.delete',
                           jsonb_build_object('collection', cfg->>'collection', 'op', 'delete',
                                              'external_id', external_id, 'version', v),
                           cfg->>'source');
    RETURN v;
END
$$;

-- Row trigger body shared by every generated trigger. [D1][D7]
--   insert / update into the filter  -> upsert
--   update leaving the filter, delete -> tombstone
--   external_id change                -> tombstone old + upsert new
--   update that changes no mapped output (e.g. an unrelated column) -> nothing
CREATE FUNCTION delphi.on_change(cfg jsonb, op text, o delphi.mapped, n delphi.mapped) RETURNS void
LANGUAGE plpgsql VOLATILE
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    o_in boolean := op <> 'INSERT' AND COALESCE(o.in_scope, false) AND o.external_id IS NOT NULL;
    n_in boolean := op <> 'DELETE' AND COALESCE(n.in_scope, false) AND n.external_id IS NOT NULL;
BEGIN
    IF o_in AND (NOT n_in OR o.external_id IS DISTINCT FROM n.external_id) THEN
        PERFORM delphi.emit_delete(cfg, o.external_id);
    END IF;
    IF n_in AND (NOT o_in OR o.external_id IS DISTINCT FROM n.external_id OR o IS DISTINCT FROM n) THEN
        PERFORM delphi.emit_upsert(cfg, n);
    END IF;
END
$$;

-- TRUNCATE => an empty fenced reconcile: Delphi tombstones what it has, behind its mass-delete guard. [D7]
-- TRUNCATE holds ACCESS EXCLUSIVE, so no writer of this table is in flight: no wait is needed.
CREATE FUNCTION delphi.on_truncate(cfg jsonb) RETURNS void
LANGUAGE plpgsql VOLATILE
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    fence bigint := nextval('delphi.version_seq');
    sid   uuid := gen_random_uuid();
    subj  text := 'delphi.control.' || (cfg->>'collection') || '.reconcile';
BEGIN
    PERFORM delphi.publish(subj, jsonb_build_object('collection', cfg->>'collection', 'op', 'reconcile',
        'phase', 'open', 'session_id', sid, 'fence_version', fence, 'max_delete_pct', 20), cfg->>'source');
    PERFORM delphi.publish(subj, jsonb_build_object('collection', cfg->>'collection', 'op', 'reconcile',
        'phase', 'commit', 'session_id', sid, 'expected_count', 0, 'allow_mass_delete', false), cfg->>'source');
    RAISE NOTICE 'pg_delphi: TRUNCATE published an empty reconcile for %; Delphi applies it only within max_delete_pct. To clear the collection: CALL delphi.reconcile(''%'', allow_mass_delete => true)',
        cfg->>'collection', cfg->>'table';
END
$$;

-- ---------------------------------------------------------------------------------------------
-- delphi.sync(): parse options, type-check expressions, generate mapping code, provision, backfill
-- ---------------------------------------------------------------------------------------------

-- "name", "name <delphi_type>", or "name [delphi_type] := expression".
CREATE FUNCTION delphi.parse_assign(spec text, OUT name text, OUT delphi_type text, OUT expr text)
LANGUAGE plpgsql IMMUTABLE
AS $$
DECLARE
    m text[];
BEGIN
    m := regexp_match(spec, '^\s*([A-Za-z_][A-Za-z0-9_]*)(?:\s+(keyword\[\]|keyword|bool|int64|timestamptz|trgm_text\[\]|trgm_text))?\s*:=\s*(.+?)\s*$');
    IF m IS NOT NULL THEN
        name := m[1]; delphi_type := m[2]; expr := m[3];
        RETURN;
    END IF;
    m := regexp_match(spec, '^\s*([A-Za-z_][A-Za-z0-9_]*)\s+(keyword\[\]|keyword|bool|int64|timestamptz|trgm_text\[\]|trgm_text)\s*$');
    IF m IS NOT NULL THEN
        name := m[1]; delphi_type := m[2]; expr := quote_ident(m[1]);
        RETURN;
    END IF;
    m := regexp_match(spec, '^\s*([A-Za-z_][A-Za-z0-9_]*)\s*$');
    IF m IS NOT NULL THEN
        name := m[1]; delphi_type := NULL; expr := quote_ident(m[1]);
        RETURN;
    END IF;
    RAISE EXCEPTION 'pg_delphi: cannot parse % (use a column name, "name <type>", or "name [type] := expression")', quote_literal(spec)
        USING ERRCODE = 'invalid_parameter_value';
END
$$;

-- "expression -> collection [as relation] [weight N]"; the LAST "->" splits (jsonb's -> stays usable).
CREATE FUNCTION delphi.parse_link(spec text, OUT expr text, OUT target_collection text, OUT relation text, OUT weight double precision)
LANGUAGE plpgsql IMMUTABLE
AS $$
DECLARE
    m text[];
BEGIN
    m := regexp_match(spec, '^\s*(.+)->\s*([a-z0-9][a-z0-9._-]*)(?:\s+as\s+([A-Za-z0-9_.:-]+))?(?:\s+weight\s+([0-9]*\.?[0-9]+))?\s*$');
    IF m IS NULL THEN
        RAISE EXCEPTION 'pg_delphi: cannot parse link % (use "expression -> collection [as relation] [weight 0.9]")', quote_literal(spec)
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    expr := btrim(m[1]);
    target_collection := m[2];
    relation := COALESCE(m[3], CASE WHEN expr ~ '^[A-Za-z_][A-Za-z0-9_]*$' THEN expr ELSE 'link' END);
    weight := m[4]::double precision;
END
$$;

CREATE FUNCTION delphi.valid_collection(c text) RETURNS boolean
LANGUAGE sql IMMUTABLE
AS $$ SELECT c ~ '^[a-z0-9][a-z0-9_-]*(\.[a-z0-9][a-z0-9_-]*)*$' AND length(c) <= 63 $$;

-- Delphi field type and rendering template (%s = the expression) for a SQL type.
CREATE FUNCTION delphi.field_type(t regtype, override text, OUT delphi_type text, OUT render text)
LANGUAGE plpgsql STABLE
AS $$
DECLARE
    cat  "char";
    elem oid;
BEGIN
    SELECT typcategory, typelem INTO cat, elem FROM pg_type WHERE oid = t;
    IF t = 'boolean'::regtype THEN
        delphi_type := 'bool'; render := 'delphi.bool_text((%s))';
    ELSIF t IN ('smallint'::regtype, 'integer'::regtype, 'bigint'::regtype) THEN
        delphi_type := 'int64'; render := '((%s))::text';
    ELSIF t = 'timestamptz'::regtype THEN
        delphi_type := 'timestamptz'; render := 'delphi.rfc3339((%s))';
    ELSIF t = 'timestamp'::regtype THEN
        delphi_type := 'timestamptz'; render := 'delphi.rfc3339((%s) AT TIME ZONE ''UTC'')';
    ELSIF t = 'date'::regtype THEN
        delphi_type := 'timestamptz'; render := 'delphi.rfc3339(((%s))::timestamp AT TIME ZONE ''UTC'')';
    ELSIF cat = 'A' THEN
        delphi_type := 'keyword[]'; render := 'delphi.json_text_array(((%s))::text[])';
    ELSE
        delphi_type := 'keyword'; render := '((%s))::text';
    END IF;
    IF override IS NOT NULL THEN
        delphi_type := override;
    END IF;
END
$$;

CREATE FUNCTION delphi.sync_internal(tbl regclass, collection text, opts jsonb) RETURNS jsonb
LANGUAGE plpgsql VOLATILE
AS $fn$
DECLARE
    nsp        name;
    rel        name;
    relkind    "char";
    pk_cols    name[];
    pk_types   text[];
    prior      delphi.syncs;
    other_tbl  regclass;
    fn_prefix  name;
    ext_expr   text;
    title_expr text := COALESCE(opts->>'title', 'NULL');
    text_expr  text := COALESCE(opts->>'text', 'NULL');
    tags_expr  text := opts->>'tags';
    parent_expr text := opts->>'parent';
    where_expr text := opts->>'where';
    probe      text;
    tq         text;   -- schema-qualified, quoted table name for generated code
    probe_cols text[] := '{}';
    types      regtype[];
    fld        record;
    fspec      text;
    f_names    text[] := '{}';
    f_exprs    text[] := '{}';
    f_over     text[] := '{}';
    f_render   text[] := '{}';
    schema_obj jsonb := '{}'::jsonb;
    scope_name text;
    lnk        record;
    l_specs    jsonb := '[]'::jsonb;
    link_parts text[] := '{}';
    tags_part  text;
    i          integer;
    k          integer;
    ft         record;
    cfg        jsonb;
    src        text;
    map_sql    text;
    pk_list    text;
    pk_cmp_t   text;
    pk_cmp_x   text;
    pk_obj     text;
    sync_row   delphi.syncs;
    batches    integer := 0;
    inline_max bigint := COALESCE((opts->>'inline_backfill_max')::bigint, 20000);
    est        double precision;
    do_backfill boolean := COALESCE((opts->>'backfill')::boolean, true);
BEGIN
    SELECT n.nspname, c.relname, c.relkind, c.reltuples
      INTO nsp, rel, relkind, est
      FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = tbl;
    tq := quote_ident(nsp) || '.' || quote_ident(rel);
    IF relkind NOT IN ('r', 'p') THEN
        RAISE EXCEPTION 'pg_delphi: % is not a table', tbl USING ERRCODE = 'wrong_object_type';
    END IF;
    IF NOT pg_has_role(current_user, (SELECT relowner FROM pg_class WHERE oid = tbl), 'MEMBER') THEN
        RAISE EXCEPTION 'pg_delphi: must own % to sync it', tbl USING ERRCODE = 'insufficient_privilege';
    END IF;
    IF collection IS NULL OR NOT delphi.valid_collection(collection) THEN
        RAISE EXCEPTION 'pg_delphi: invalid collection name % (lowercase [a-z0-9_-] tokens separated by single dots, <= 63 chars)', quote_literal(collection)
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    SELECT relid INTO other_tbl FROM delphi.syncs s WHERE s.collection = sync_internal.collection AND s.relid <> tbl;
    IF other_tbl IS NOT NULL THEN
        RAISE EXCEPTION 'pg_delphi: collection % is already synced from %', collection, other_tbl USING ERRCODE = 'unique_violation';
    END IF;
    SELECT * INTO prior FROM delphi.syncs WHERE relid = tbl;

    -- Primary key: drives resumable backfill / reconcile paging and the default external_id. [D4]
    SELECT array_agg(a.attname ORDER BY k.ord), array_agg(format_type(a.atttypid, a.atttypmod) ORDER BY k.ord)
      INTO pk_cols, pk_types
      FROM pg_index ix
      CROSS JOIN LATERAL unnest(ix.indkey) WITH ORDINALITY AS k(attnum, ord)
      JOIN pg_attribute a ON a.attrelid = ix.indrelid AND a.attnum = k.attnum
     WHERE ix.indrelid = tbl AND ix.indisprimary;
    IF pk_cols IS NULL THEN
        RAISE EXCEPTION 'pg_delphi: % needs a primary key', tbl USING ERRCODE = 'invalid_table_definition';
    END IF;
    ext_expr := COALESCE(opts->>'external_id',
        CASE WHEN array_length(pk_cols, 1) = 1 THEN quote_ident(pk_cols[1])
             ELSE 'concat_ws(''/'', ' || (SELECT string_agg(quote_ident(c) || '::text', ', ') FROM unnest(pk_cols) c) || ')' END);

    -- Fields (+ scope, which is a field the Delphi grant's scope_filter keys on). [D6]
    FOR fspec IN SELECT jsonb_array_elements_text(COALESCE(opts->'fields', '[]'::jsonb)) LOOP
        SELECT * INTO fld FROM delphi.parse_assign(fspec);
        IF fld.name = ANY (f_names) THEN
            RAISE EXCEPTION 'pg_delphi: duplicate field %', fld.name USING ERRCODE = 'invalid_parameter_value';
        END IF;
        f_names := f_names || fld.name::text; f_exprs := f_exprs || fld.expr; f_over := f_over || fld.delphi_type;
    END LOOP;
    IF opts->>'scope' IS NOT NULL THEN
        SELECT * INTO fld FROM delphi.parse_assign(opts->>'scope');
        scope_name := fld.name;
        IF NOT scope_name = ANY (f_names) THEN
            f_names := f_names || fld.name::text; f_exprs := f_exprs || fld.expr; f_over := f_over || COALESCE(fld.delphi_type, 'keyword');
        END IF;
    END IF;
    FOR fspec IN SELECT jsonb_array_elements_text(COALESCE(opts->'links', '[]'::jsonb)) LOOP
        SELECT * INTO lnk FROM delphi.parse_link(fspec);
        IF NOT delphi.valid_collection(lnk.target_collection) THEN
            RAISE EXCEPTION 'pg_delphi: invalid link target collection %', lnk.target_collection USING ERRCODE = 'invalid_parameter_value';
        END IF;
        l_specs := l_specs || jsonb_build_object('expr', lnk.expr, 'collection', lnk.target_collection,
                                                 'relation', lnk.relation, 'weight', lnk.weight);
    END LOOP;

    -- [D2] Type-check every expression against the real table once, with a temporary probe view.
    probe_cols := ARRAY['(' || ext_expr || ')', '(' || title_expr || ')', '(' || text_expr || ')',
                        '(' || COALESCE(tags_expr, 'NULL::text[]') || ')', '(' || COALESCE(parent_expr, 'NULL') || ')',
                        '(' || COALESCE(where_expr, 'true') || ')'];
    FOR i IN 1 .. COALESCE(array_length(f_exprs, 1), 0) LOOP
        probe_cols := probe_cols || ('(' || f_exprs[i] || ')');
    END LOOP;
    FOR i IN 0 .. jsonb_array_length(l_specs) - 1 LOOP
        probe_cols := probe_cols || ('(' || (l_specs->i->>'expr') || ')');
    END LOOP;
    probe := 'pg_delphi_probe_' || replace(gen_random_uuid()::text, '-', '');
    BEGIN
        EXECUTE format('CREATE TEMP VIEW %I AS SELECT %s FROM %s AS t', probe,
            (SELECT string_agg(c || ' AS c' || n, ', ' ORDER BY n) FROM unnest(probe_cols) WITH ORDINALITY AS u(c, n)), tq);
    EXCEPTION WHEN OTHERS THEN
        RAISE EXCEPTION 'pg_delphi: invalid mapping expression for %: %', tbl, SQLERRM USING ERRCODE = 'invalid_parameter_value';
    END;
    SELECT array_agg(a.atttypid::regtype ORDER BY a.attnum) INTO types
      FROM pg_attribute a WHERE a.attrelid = ('pg_temp.' || quote_ident(probe))::regclass AND a.attnum > 0;
    EXECUTE format('DROP VIEW pg_temp.%I', probe);

    IF types[6] <> 'boolean'::regtype THEN
        RAISE EXCEPTION 'pg_delphi: "where" must be boolean, got %', types[6] USING ERRCODE = 'datatype_mismatch';
    END IF;
    tags_part := CASE WHEN tags_expr IS NULL THEN '''{}''::text[]'
                      WHEN (SELECT typcategory FROM pg_type WHERE oid = types[4]) = 'A' THEN '((' || tags_expr || '))::text[]'
                      ELSE 'ARRAY[((' || tags_expr || '))::text]' END;

    FOR i IN 1 .. COALESCE(array_length(f_names, 1), 0) LOOP
        SELECT * INTO ft FROM delphi.field_type(types[6 + i], f_over[i]);
        f_render := f_render || format(ft.render, f_exprs[i]);
        schema_obj := schema_obj || jsonb_build_object(f_names[i], jsonb_strip_nulls(jsonb_build_object(
            'type', ft.delphi_type,
            'filterable', true,
            'facetable', CASE WHEN ft.delphi_type IN ('keyword', 'keyword[]', 'bool') THEN true END,
            'sortable', CASE WHEN ft.delphi_type IN ('int64', 'timestamptz') THEN true END)));
    END LOOP;
    k := 6 + COALESCE(array_length(f_names, 1), 0);
    FOR i IN 0 .. jsonb_array_length(l_specs) - 1 LOOP
        link_parts := link_parts || format('delphi.link_set(%L, %L, %s, %s)',
            l_specs->i->>'collection', l_specs->i->>'relation',
            COALESCE(l_specs->i->>'weight', 'NULL'),
            CASE WHEN (SELECT typcategory FROM pg_type WHERE oid = types[k + 1 + i]) = 'A'
                 THEN '((' || (l_specs->i->>'expr') || '))::text[]'
                 ELSE 'ARRAY[((' || (l_specs->i->>'expr') || '))::text]' END);
    END LOOP;

    -- Runtime config baked into the generated trigger as a constant. [D1]
    src := NULLIF(current_setting('cluster_name', true), '');
    IF src IS NULL THEN
        BEGIN
            SELECT system_identifier::text INTO src FROM pg_control_system();
        EXCEPTION WHEN insufficient_privilege THEN
            src := 'postgres';
        END;
    END IF;
    src := src || '/' || current_database() || '/' || nsp || '.' || rel;
    cfg := jsonb_build_object(
        'collection', collection,
        'source', src,
        'table', tq,
        'field_names', to_jsonb(f_names),
        'skip_embedding', COALESCE((opts->>'skip_embedding')::boolean, false),
        'max_text_bytes', COALESCE((opts->>'max_text_bytes')::integer, 524288),
        'max_message_bytes', LEAST(COALESCE((opts->>'max_message_bytes')::integer, 760000),
                                   (COALESCE(NULLIF(current_setting('pg_jetstream.max_message_bytes', true), ''), '900000')::integer * 85) / 100));

    -- Generated code lives next to the table, owned by the caller. [D2]
    fn_prefix := left(rel, 50) || '__delphi';
    PERFORM delphi.drop_generated(nsp, fn_prefix, tbl);

    map_sql := format($m$
        CREATE FUNCTION %1$I.%2$I(r %3$s) RETURNS delphi.mapped
        LANGUAGE sql STABLE SET search_path FROM CURRENT
        AS $body$
            SELECT ROW(
                (%4$s)::text,
                COALESCE((%5$s), false),
                (%6$s)::text,
                (%7$s)::text,
                ARRAY[%8$s]::text[],
                delphi.norm_tags(%9$s),
                delphi.norm_links(%10$s, %11$L, (%4$s)::text),
                (%12$s)::text
            )::delphi.mapped
            FROM (SELECT (r).*) AS t
        $body$$m$,
        nsp, fn_prefix || '_map', tq, ext_expr, COALESCE(where_expr, 'true'), title_expr, text_expr,
        COALESCE((SELECT string_agg(x, ', ' ORDER BY n) FROM unnest(f_render) WITH ORDINALITY AS u(x, n)), ''),
        tags_part,
        CASE WHEN array_length(link_parts, 1) IS NULL THEN '''[]''::jsonb' ELSE array_to_string(link_parts, ' || ') END,
        collection, COALESCE(parent_expr, 'NULL'));
    EXECUTE map_sql;

    -- Row + TRUNCATE triggers. SECURITY DEFINER: writers need no pg_jetstream rights; the table owner
    -- (who must be a jetstream_publisher allowed on delphi.ingest.<collection>) publishes. [D6]
    EXECUTE format($t$
        CREATE FUNCTION %1$I.%2$I() RETURNS trigger
        LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
        AS $body$
        DECLARE
            o delphi.mapped;
            n delphi.mapped;
        BEGIN
            IF TG_OP <> 'INSERT' THEN o := %1$I.%3$I(OLD); END IF;
            IF TG_OP <> 'DELETE' THEN n := %1$I.%3$I(NEW); END IF;
            PERFORM delphi.on_change(%4$L::jsonb, TG_OP, o, n);
            RETURN NULL;
        END
        $body$$t$, nsp, fn_prefix || '_trg', fn_prefix || '_map', cfg);
    EXECUTE format($t$
        CREATE FUNCTION %1$I.%2$I() RETURNS trigger
        LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
        AS $body$ BEGIN PERFORM delphi.on_truncate(%3$L::jsonb); RETURN NULL; END $body$$t$,
        nsp, fn_prefix || '_truncate', cfg);

    -- Paging helpers over the primary key (backfill) and the external_id (reconcile). [D4][D8]
    pk_list  := (SELECT string_agg('delphi_row.' || quote_ident(c), ', ' ORDER BY n) FROM unnest(pk_cols) WITH ORDINALITY AS u(c, n));
    pk_cmp_t := '(' || pk_list || ')';
    pk_cmp_x := (SELECT string_agg('x.' || quote_ident(c), ', ' ORDER BY n) FROM unnest(pk_cols) WITH ORDINALITY AS u(c, n));
    pk_obj   := 'jsonb_build_object(' || (SELECT string_agg(quote_literal(c) || ', delphi_row.' || quote_ident(c), ', ' ORDER BY n) FROM unnest(pk_cols) WITH ORDINALITY AS u(c, n)) || ')';
    EXECUTE format($k$
        CREATE FUNCTION %1$I.%2$I(after jsonb, n integer) RETURNS SETOF jsonb
        LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp
        AS $body$
            SELECT %6$s FROM %3$s AS delphi_row
            WHERE after IS NULL OR %4$s > (SELECT %5$s FROM jsonb_populate_record(NULL::%3$s, after) AS x)
            ORDER BY %7$s LIMIT n
        $body$$k$, nsp, fn_prefix || '_keys', tq, pk_cmp_t, pk_cmp_x, pk_obj, pk_list);
    -- Lock first (FOR SHARE: waits for and then blocks writers of these rows), map in a second
    -- statement (fresh READ COMMITTED snapshot), so the version taken afterwards is newer than any
    -- committed write of these rows and older than any later one. [D4]
    EXECUTE format($f$
        CREATE FUNCTION %1$I.%2$I(pks jsonb[]) RETURNS SETOF delphi.mapped
        LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp
        AS $body$
        BEGIN
            PERFORM 1 FROM %3$s AS delphi_row
             WHERE %4$s IN (SELECT %5$s FROM unnest(pks) AS j, jsonb_populate_record(NULL::%3$s, j) AS x)
             ORDER BY %7$s FOR SHARE OF delphi_row;
            RETURN QUERY
            SELECT (%6$I.%8$I(delphi_row)).* FROM %3$s AS delphi_row
             WHERE %4$s IN (SELECT %5$s FROM unnest(pks) AS j, jsonb_populate_record(NULL::%3$s, j) AS x)
             ORDER BY %7$s;
        END
        $body$$f$, nsp, fn_prefix || '_fetch', tq, pk_cmp_t, pk_cmp_x, nsp, pk_list, fn_prefix || '_map');
    EXECUTE format($s$
        CREATE FUNCTION %1$I.%2$I() RETURNS TABLE (external_id text, pk jsonb)
        LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp
        AS $body$
            SELECT (m).external_id, pk FROM (SELECT %3$I.%4$I(delphi_row) AS m, %5$s AS pk FROM %6$s AS delphi_row) s
            WHERE (m).in_scope AND (m).external_id IS NOT NULL
        $body$$s$, nsp, fn_prefix || '_scan', nsp, fn_prefix || '_map', pk_obj, tq);

    EXECUTE format('CREATE TRIGGER %I AFTER INSERT OR UPDATE OR DELETE ON %s FOR EACH ROW EXECUTE FUNCTION %I.%I()',
                   'delphi_sync', tq, nsp, fn_prefix || '_trg');
    EXECUTE format('CREATE TRIGGER %I AFTER TRUNCATE ON %s FOR EACH STATEMENT EXECUTE FUNCTION %I.%I()',
                   'delphi_sync_truncate', tq, nsp, fn_prefix || '_truncate');

    -- Catalog row. Re-running sync() on a synced table replaces the mapping and re-backfills.
    DELETE FROM delphi.syncs WHERE relid = tbl;
    INSERT INTO delphi.syncs (relid, owner, collection, source, options, cfg, field_names, field_schema,
                              fn_schema, fn_prefix, state, reconcile_every, backfill_started_at, created_at)
    VALUES (tbl, COALESCE(prior.owner, current_user), collection, src, opts, cfg, f_names, schema_obj,
            nsp, fn_prefix, CASE WHEN do_backfill THEN 'backfill' ELSE 'live' END,
            COALESCE((opts->>'reconcile_every')::interval, interval '1 day'),
            CASE WHEN do_backfill THEN now() END, COALESCE(prior.created_at, now()))
    RETURNING * INTO sync_row;

    -- [D5] Collection create/update rides the same transaction.
    PERFORM delphi.publish('delphi.control.' || collection || '.upsert',
        jsonb_strip_nulls(jsonb_build_object('collection', collection, 'op', 'upsert',
                                             'description', COALESCE(opts->>'description', 'pg_delphi: ' || tbl::text),
                                             'field_schema', schema_obj)),
        src);

    -- [D4] Small tables backfill inline (atomic with the trigger: nothing to resume); large ones
    -- are left to CALL delphi.backfill() / delphi.maintain() so batches commit independently.
    IF do_backfill AND est < 0 THEN
        -- Never analyzed: count exactly, but never further than the inline limit.
        EXECUTE format('SELECT count(*) FROM (SELECT 1 FROM %s LIMIT %s) s', tq, inline_max + 1) INTO est;
    END IF;
    IF do_backfill AND est <= inline_max THEN
        LOOP
            EXIT WHEN delphi.backfill_batch(tbl, 500) = 0;
            batches := batches + 1;
        END LOOP;
        SELECT * INTO sync_row FROM delphi.syncs WHERE relid = tbl;
    ELSIF do_backfill THEN
        RAISE NOTICE 'pg_delphi: % has ~% rows; run CALL delphi.backfill(''%'') (or delphi.maintain() via pg_cron) to publish existing rows',
            tbl, est::bigint, tbl;
    END IF;

    RETURN jsonb_build_object(
        'table', tq, 'collection', collection, 'source', src, 'state', sync_row.state,
        'backfill_rows', sync_row.backfill_rows, 'field_schema', schema_obj,
        'functions', fn_prefix || '_{map,trg,truncate,keys,fetch,scan}');
END
$fn$;

-- Public entry point. A thin SQL wrapper so the "text"/"where" parameter names never shadow anything.
CREATE FUNCTION delphi.sync(
    tbl              regclass,
    collection       text,
    title            text     DEFAULT NULL,
    text             text     DEFAULT NULL,
    fields           text[]   DEFAULT '{}',
    links            text[]   DEFAULT '{}',
    parent           text     DEFAULT NULL,
    scope            text     DEFAULT NULL,
    "where"          text     DEFAULT NULL,
    tags             text     DEFAULT NULL,
    external_id      text     DEFAULT NULL,
    description      text     DEFAULT NULL,
    skip_embedding   boolean  DEFAULT false,
    backfill         boolean  DEFAULT true,
    reconcile_every  interval DEFAULT '1 day',
    max_text_bytes   integer  DEFAULT 524288,
    inline_backfill_max bigint DEFAULT 20000
) RETURNS jsonb
LANGUAGE sql VOLATILE
AS $$
    SELECT delphi.sync_internal($1, $2, jsonb_strip_nulls(jsonb_build_object(
        'title', $3, 'text', $4, 'fields', to_jsonb($5), 'links', to_jsonb($6), 'parent', $7, 'scope', $8,
        'where', $9, 'tags', $10, 'external_id', $11, 'description', $12, 'skip_embedding', $13,
        'backfill', $14, 'reconcile_every', $15::text, 'max_text_bytes', $16, 'inline_backfill_max', $17)))
$$;
COMMENT ON FUNCTION delphi.sync(regclass, text, text, text, text[], text[], text, text, text, text, text, text, boolean, boolean, interval, integer, bigint) IS
  'Make a table searchable in Delphi: provisions the collection over NATS, installs change triggers, backfills.';

CREATE FUNCTION delphi.drop_generated(nsp name, fn_prefix name, tbl regclass) RETURNS void
LANGUAGE plpgsql VOLATILE
SET client_min_messages = warning
AS $$
DECLARE
    f text;
BEGIN
    IF tbl IS NOT NULL THEN
        EXECUTE format('DROP TRIGGER IF EXISTS delphi_sync ON %s', tbl::oid::regclass);
        EXECUTE format('DROP TRIGGER IF EXISTS delphi_sync_truncate ON %s', tbl::oid::regclass);
    END IF;
    FOREACH f IN ARRAY ARRAY['_trg', '_truncate', '_fetch', '_scan', '_keys', '_map'] LOOP
        EXECUTE format('DROP FUNCTION IF EXISTS %I.%I CASCADE', nsp, fn_prefix || f);
    END LOOP;
END
$$;

-- ---------------------------------------------------------------------------------------------
-- Backfill [D4]
-- ---------------------------------------------------------------------------------------------

-- Publish one primary-key-ordered batch and advance the checkpoint. Returns rows scanned (0 = done).
CREATE FUNCTION delphi.backfill_batch(tbl regclass, batch_size integer DEFAULT 500) RETURNS integer
LANGUAGE plpgsql VOLATILE
AS $$
DECLARE
    s    delphi.syncs;
    keys jsonb[];
    m    delphi.mapped;
    sent integer := 0;
BEGIN
    SELECT * INTO s FROM delphi.syncs WHERE relid = tbl FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'pg_delphi: % is not synced', tbl USING ERRCODE = 'undefined_object';
    END IF;
    IF s.state <> 'backfill' THEN
        RETURN 0;
    END IF;
    EXECUTE format('SELECT array_agg(k) FROM %I.%I($1, $2) AS k', s.fn_schema, s.fn_prefix || '_keys')
       INTO keys USING s.backfill_after, batch_size;
    IF keys IS NULL THEN
        UPDATE delphi.syncs
           SET state = 'live', backfill_finished_at = now(), last_reconcile_at = COALESCE(last_reconcile_at, now()),
               updated_at = now()
         WHERE relid = tbl;
        RETURN 0;
    END IF;
    FOR m IN EXECUTE format('SELECT * FROM %I.%I($1)', s.fn_schema, s.fn_prefix || '_fetch') USING keys LOOP
        IF m.in_scope AND m.external_id IS NOT NULL THEN
            PERFORM delphi.emit_upsert(s.cfg, m);
            sent := sent + 1;
        END IF;
    END LOOP;
    UPDATE delphi.syncs
       SET backfill_after = keys[array_length(keys, 1)], backfill_rows = backfill_rows + sent, updated_at = now()
     WHERE relid = tbl;
    RETURN array_length(keys, 1);
END
$$;

-- Resumable backfill: one transaction per batch; a crash resumes from the last committed checkpoint.
CREATE PROCEDURE delphi.backfill(tbl regclass, batch_size integer DEFAULT 500)
LANGUAGE plpgsql
AS $$
DECLARE
    sid integer;
    n   integer;
    err text;
BEGIN
    SELECT id INTO sid FROM delphi.syncs WHERE relid = tbl;
    IF sid IS NULL THEN
        RAISE EXCEPTION 'pg_delphi: % is not synced', tbl USING ERRCODE = 'undefined_object';
    END IF;
    IF NOT pg_try_advisory_lock(hashtext('pg_delphi'), sid) THEN
        RAISE NOTICE 'pg_delphi: backfill of % already running in another session', tbl;
        RETURN;
    END IF;
    LOOP
        err := NULL;
        BEGIN
            n := delphi.backfill_batch(tbl, batch_size);
        EXCEPTION WHEN OTHERS THEN
            err := SQLERRM;
        END;
        IF err IS NOT NULL THEN
            ROLLBACK;
            UPDATE delphi.syncs SET last_error = 'backfill: ' || err, last_error_at = now() WHERE relid = tbl;
            COMMIT;
            PERFORM pg_advisory_unlock(hashtext('pg_delphi'), sid);
            RAISE EXCEPTION 'pg_delphi: backfill of % failed: %', tbl, err;
        END IF;
        COMMIT;
        EXIT WHEN n = 0;
    END LOOP;
    PERFORM pg_advisory_unlock(hashtext('pg_delphi'), sid);
END
$$;

-- ---------------------------------------------------------------------------------------------
-- Fenced reconcile [D8]
-- ---------------------------------------------------------------------------------------------

CREATE PROCEDURE delphi.reconcile(
    tbl               regclass,
    force             boolean  DEFAULT false,
    allow_mass_delete boolean  DEFAULT false,
    max_delete_pct    integer  DEFAULT 20,
    page_size         integer  DEFAULT 200,
    wait_timeout      interval DEFAULT '5 minutes')
LANGUAGE plpgsql
AS $$
DECLARE
    s        delphi.syncs;
    fence    bigint;
    snap     pg_snapshot;
    sid      uuid := gen_random_uuid();
    subj     text;
    deadline timestamptz;
    last_ext text := NULL;
    keys     jsonb[];
    exts     text[];
    m        delphi.mapped;
    rec      jsonb;
    page     jsonb := '[]'::jsonb;
    page_bytes integer := 0;
    page_seq integer := 0;
    sent     bigint := 0;
    max_page integer;
    tmp      text := 'pg_delphi_reconcile_keys';
BEGIN
    SELECT * INTO s FROM delphi.syncs WHERE relid = tbl;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'pg_delphi: % is not synced', tbl USING ERRCODE = 'undefined_object';
    END IF;
    IF s.state <> 'live' THEN
        RAISE EXCEPTION 'pg_delphi: % is still backfilling; CALL delphi.backfill(''%'') first', tbl, tbl;
    END IF;
    IF NOT pg_try_advisory_lock(hashtext('pg_delphi'), s.id) THEN
        RAISE NOTICE 'pg_delphi: % is busy (backfill/reconcile running elsewhere)', tbl;
        RETURN;
    END IF;
    subj := 'delphi.control.' || s.collection || '.reconcile';
    max_page := (s.cfg->>'max_message_bytes')::integer;

    -- 1. Fence, then wait out every transaction that was running when it was taken: any of them may
    --    hold a version below the fence that our scan must see.
    fence := nextval('delphi.version_seq');
    snap := pg_current_snapshot();
    COMMIT;
    deadline := clock_timestamp() + wait_timeout;
    WHILE EXISTS (SELECT 1 FROM pg_snapshot_xip(snap) AS x WHERE pg_xact_status(x) = 'in progress') LOOP
        IF clock_timestamp() > deadline THEN
            PERFORM pg_advisory_unlock(hashtext('pg_delphi'), s.id);
            RAISE EXCEPTION 'pg_delphi: reconcile of % gave up waiting % for in-flight transactions', tbl, wait_timeout;
        END IF;
        PERFORM pg_sleep(0.05);
    END LOOP;

    PERFORM delphi.publish(subj, jsonb_build_object('collection', s.collection, 'op', 'reconcile', 'phase', 'open',
        'session_id', sid, 'fence_version', fence, 'max_delete_pct', max_delete_pct, 'force', force), s.source);
    UPDATE delphi.syncs SET last_reconcile_session = sid, updated_at = now() WHERE relid = tbl;
    COMMIT;

    -- 2. Snapshot the key set (taken after the wait), ordered bytewise as Delphi requires.
    EXECUTE format('DROP TABLE IF EXISTS %I', tmp);
    EXECUTE format($q$CREATE TEMP TABLE %I ON COMMIT PRESERVE ROWS AS
                      SELECT DISTINCT ON (external_id COLLATE "C") external_id COLLATE "C" AS external_id, pk
                      FROM %I.%I() ORDER BY external_id COLLATE "C"$q$, tmp, s.fn_schema, s.fn_prefix || '_scan');
    EXECUTE format('CREATE INDEX ON %I (external_id)', tmp);
    COMMIT;

    -- 3. Pages: lock + re-read each chunk, version every record after the lock, publish, commit.
    LOOP
        EXECUTE format('SELECT array_agg(pk ORDER BY external_id), array_agg(external_id ORDER BY external_id)
                          FROM (SELECT pk, external_id FROM %I WHERE $1 IS NULL OR external_id > $1
                                ORDER BY external_id LIMIT $2) c', tmp)
           INTO keys, exts USING last_ext, page_size;
        EXIT WHEN keys IS NULL;
        last_ext := exts[array_length(exts, 1)];
        FOR m IN EXECUTE format('SELECT * FROM %I.%I($1) AS f ORDER BY f.external_id COLLATE "C"', s.fn_schema, s.fn_prefix || '_fetch') USING keys LOOP
            CONTINUE WHEN NOT m.in_scope OR m.external_id IS NULL OR NOT (m.external_id = ANY (exts));
            rec := delphi.record(s.cfg, m, nextval('delphi.version_seq'));
            IF jsonb_array_length(page) > 0 AND page_bytes + octet_length(rec::text) > max_page - 4096 THEN
                page_seq := page_seq + 1;
                PERFORM delphi.publish(subj, jsonb_build_object('collection', s.collection, 'op', 'reconcile',
                    'phase', 'page', 'session_id', sid, 'page_seq', page_seq, 'records', page), s.source);
                page := '[]'::jsonb; page_bytes := 0;
            END IF;
            page := page || jsonb_build_array(rec);
            page_bytes := page_bytes + octet_length(rec::text) + 1;
            sent := sent + 1;
        END LOOP;
        IF jsonb_array_length(page) > 0 THEN
            page_seq := page_seq + 1;
            PERFORM delphi.publish(subj, jsonb_build_object('collection', s.collection, 'op', 'reconcile',
                'phase', 'page', 'session_id', sid, 'page_seq', page_seq, 'records', page), s.source);
            page := '[]'::jsonb; page_bytes := 0;
        END IF;
        COMMIT;
    END LOOP;

    -- 4. Commit: Delphi tombstones listed-nowhere records with version <= fence (guarded).
    PERFORM delphi.publish(subj, jsonb_build_object('collection', s.collection, 'op', 'reconcile', 'phase', 'commit',
        'session_id', sid, 'expected_count', sent, 'allow_mass_delete', allow_mass_delete), s.source);
    UPDATE delphi.syncs
       SET last_reconcile_at = now(), last_reconcile_rows = sent, last_error = NULL, last_error_at = NULL, updated_at = now()
     WHERE relid = tbl;
    EXECUTE format('DROP TABLE IF EXISTS %I', tmp);
    COMMIT;
    PERFORM pg_advisory_unlock(hashtext('pg_delphi'), s.id);
END
$$;

-- Full re-publish + reconcile: every row is re-sent with a new version even when Delphi's hashes match.
CREATE PROCEDURE delphi.resync(tbl regclass, allow_mass_delete boolean DEFAULT false)
LANGUAGE plpgsql
AS $$
BEGIN
    CALL delphi.reconcile(tbl, force => true, allow_mass_delete => allow_mass_delete);
END
$$;

-- ---------------------------------------------------------------------------------------------
-- unsync, maintenance, status
-- ---------------------------------------------------------------------------------------------

CREATE FUNCTION delphi.unsync(tbl regclass, drop_collection boolean DEFAULT false, allow_mass_delete boolean DEFAULT false)
RETURNS boolean
LANGUAGE plpgsql VOLATILE
AS $$
DECLARE
    s delphi.syncs;
BEGIN
    SELECT * INTO s FROM delphi.syncs WHERE relid = tbl;
    IF NOT FOUND THEN
        RETURN false;
    END IF;
    PERFORM delphi.drop_generated(s.fn_schema, s.fn_prefix, tbl);
    DELETE FROM delphi.syncs WHERE relid = tbl;
    IF drop_collection THEN
        -- [D5] Delphi drops it only if this source manages it, confirm matches, and (unless
        -- allow_mass_delete) it holds no live records.
        PERFORM delphi.publish('delphi.control.' || s.collection || '.delete',
            jsonb_build_object('collection', s.collection, 'op', 'delete', 'confirm', s.collection,
                               'allow_mass_delete', allow_mass_delete), s.source);
    END IF;
    RETURN true;
END
$$;

-- Runs pending backfills and due reconciles for every sync the caller owns. Schedule with pg_cron:
--   SELECT delphi.enable_maintenance();      -- every 5 minutes
CREATE PROCEDURE delphi.maintain()
LANGUAGE plpgsql
AS $$
DECLARE
    r record;
BEGIN
    FOR r IN SELECT relid, state FROM delphi.syncs
              WHERE state = 'backfill'
                 OR (reconcile_every IS NOT NULL AND (last_reconcile_at IS NULL OR last_reconcile_at + reconcile_every <= now()))
              ORDER BY id LOOP
        BEGIN
            IF r.state = 'backfill' THEN
                CALL delphi.backfill(r.relid);
            ELSE
                CALL delphi.reconcile(r.relid);
            END IF;
        END;
    END LOOP;
END
$$;

CREATE FUNCTION delphi.enable_maintenance(schedule text DEFAULT '*/5 * * * *') RETURNS bigint
LANGUAGE plpgsql VOLATILE
AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_cron') THEN
        RAISE EXCEPTION 'pg_delphi: pg_cron is not installed in this database; run CALL delphi.maintain() from your own scheduler'
            USING ERRCODE = 'feature_not_supported';
    END IF;
    RETURN cron.schedule_in_database('pg_delphi_maintain_' || current_database(), schedule, 'CALL delphi.maintain()', current_database());
END
$$;

CREATE VIEW delphi.status WITH (security_invoker = true) AS
SELECT s.relid                                        AS "table",
       s.collection,
       s.state,
       s.source,
       GREATEST(c.reltuples, 0)::bigint               AS rows_estimate,
       s.backfill_rows,
       CASE WHEN s.state = 'live' THEN 100.0
            ELSE round(LEAST(100.0, 100.0 * s.backfill_rows / GREATEST(c.reltuples, 1))::numeric, 1)
       END                                            AS backfill_pct,
       s.backfill_started_at,
       s.backfill_finished_at,
       s.last_reconcile_at,
       s.last_reconcile_rows,
       s.last_reconcile_at + s.reconcile_every        AS next_reconcile_at,
       (SELECT last_value FROM delphi.version_seq)    AS last_version,
       js.lag_seconds                                 AS jetstream_lag_seconds,
       js.lag_bytes                                   AS jetstream_lag_bytes,
       js.last_ack_at                                 AS jetstream_last_ack_at,
       js.connected                                   AS jetstream_connected,
       COALESCE(s.last_error, js.last_error)          AS last_error,
       s.last_error_at
  FROM delphi.syncs s
  JOIN pg_class c ON c.oid = s.relid
  LEFT JOIN LATERAL (SELECT * FROM jetstream.status st WHERE st.database = current_database() LIMIT 1) js ON true;
COMMENT ON VIEW delphi.status IS
  'pg_delphi per-sync state. jetstream_* columns are publish lag into NATS (pg_jetstream); Delphi-side apply lag is the delphi_nats_ingest_lag_seconds metric.';
GRANT SELECT ON delphi.status TO PUBLIC;

-- Every function above runs as its caller (SECURITY INVOKER): table ownership, delphi.syncs RLS and
-- pg_jetstream's subject ACL decide what a role may do. Only the generated trigger functions are
-- SECURITY DEFINER, owned by the role that ran delphi.sync() (a member of the table owner). [D6]
