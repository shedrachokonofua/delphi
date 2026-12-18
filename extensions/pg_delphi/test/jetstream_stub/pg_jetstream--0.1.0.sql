\echo Use "CREATE EXTENSION pg_jetstream" to load this file. \quit
-- Test stub of pg_jetstream 0.1.0 (see ~/projects/pg-jetstream sql/pg_jetstream--0.1.0.sql):
-- same publish() signature, header rules (Nats-* reserved), subject ACL (role_subjects, token-boundary
-- prefix), raw/qualify semantics and status view columns. Delivery is an outbox row drained after
-- COMMIT by the Go relay in internal/e2e/jsstub; ROLLBACK discards it, like the real WAL message.
DO $$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'jetstream_publisher') THEN CREATE ROLE jetstream_publisher NOLOGIN; END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'jetstream_admin') THEN CREATE ROLE jetstream_admin NOLOGIN; END IF;
END $$;
GRANT jetstream_publisher TO jetstream_admin;
GRANT USAGE ON SCHEMA jetstream TO jetstream_publisher, jetstream_admin;

CREATE TABLE jetstream.role_subjects (
  role_name name NOT NULL, subject_prefix text NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (role_name, subject_prefix));
GRANT SELECT ON jetstream.role_subjects TO jetstream_publisher;
GRANT INSERT, UPDATE, DELETE ON jetstream.role_subjects TO jetstream_admin;

CREATE TABLE jetstream.stub_outbox (
  id bigserial PRIMARY KEY, subject text NOT NULL, payload text NOT NULL, headers jsonb NOT NULL,
  traceparent text, created_at timestamptz NOT NULL DEFAULT clock_timestamp());

CREATE FUNCTION jetstream.stub_emit(msg jsonb) RETURNS text LANGUAGE sql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp AS $$ SELECT pg_logical_emit_message(true, 'jetstream', msg::text)::text $$;

CREATE FUNCTION jetstream.publish(subject text, payload jsonb, headers jsonb DEFAULT '{}'::jsonb,
                                  raw boolean DEFAULT false, qualify boolean DEFAULT NULL)
RETURNS text LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  subj text := subject;
  k text;
  body text;
BEGIN
  IF COALESCE(qualify, false) THEN
    subj := 'pg.' || current_database() || '.' || subject;
  END IF;
  IF subj !~ '^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*$' THEN
    RAISE EXCEPTION 'invalid subject %', subj USING ERRCODE = '22023';
  END IF;
  -- Same rule as pg_jetstream catalog.rs enforce_subject_acl: superuser / jetstream_admin, or a
  -- token-boundary prefix grant for a role current_user is a member of.
  IF NOT (COALESCE((SELECT rolsuper FROM pg_roles WHERE rolname = current_user), false)
          OR pg_has_role(current_user, 'jetstream_admin', 'USAGE')
          OR EXISTS (SELECT 1 FROM jetstream.role_subjects rs
                      WHERE pg_has_role(current_user, rs.role_name, 'USAGE')
                        AND (subj = rs.subject_prefix OR subj LIKE rs.subject_prefix || '.%'))) THEN
    RAISE EXCEPTION 'permission denied: role % may not publish to subject %', current_user, subj USING ERRCODE = '42501';
  END IF;
  FOR k IN SELECT jsonb_object_keys(COALESCE(headers, '{}'::jsonb)) LOOP
    IF lower(k) LIKE 'nats-%' THEN
      RAISE EXCEPTION 'reserved Nats-* headers cannot be set directly' USING ERRCODE = '22023';
    END IF;
  END LOOP;
  body := CASE WHEN raw THEN payload::text
               ELSE jsonb_build_object('specversion', '1.0', 'type', 'pg_jetstream.publish', 'data', payload)::text END;
  INSERT INTO jetstream.stub_outbox (subject, payload, headers, traceparent)
  VALUES (subj, body, COALESCE(headers, '{}'::jsonb), NULLIF(current_setting('jetstream.traceparent', true), ''));
  -- Same transactional logical message pg_jetstream writes (envelope.rs LogicalMessage::Publish),
  -- so WAL-level checks such as aether-postgres tests/pg_delphi.sh run unchanged against the stub.
  RETURN jetstream.stub_emit(jsonb_build_object(
    'kind', 'publish', 'subject', subject, 'payload', payload, 'headers', COALESCE(headers, '{}'::jsonb),
    'raw', raw, 'qualify', COALESCE(qualify, false),
    'traceparent', NULLIF(current_setting('jetstream.traceparent', true), '')));
END $$;
REVOKE EXECUTE ON FUNCTION jetstream.publish(text, jsonb, jsonb, boolean, boolean) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION jetstream.publish(text, jsonb, jsonb, boolean, boolean) TO jetstream_publisher;

CREATE VIEW jetstream.status AS
SELECT current_database()::text AS database, 'stub'::text AS slot_name, NULL::integer AS worker_pid,
       NULL::pg_lsn AS confirmed_lsn, NULL::pg_lsn AS wal_end_lsn,
       (SELECT count(*) FROM jetstream.stub_outbox)::bigint AS lag_bytes,
       COALESCE(extract(epoch FROM clock_timestamp() - (SELECT min(created_at) FROM jetstream.stub_outbox)), 0)::double precision AS lag_seconds,
       NULL::timestamptz AS last_ack_at, NULL::text AS last_error, true AS connected, false AS paused,
       false AS slot_invalidated, false AS atomic_batch_active, false AS schedules_supported;
GRANT SELECT ON jetstream.status TO jetstream_publisher, jetstream_admin, PUBLIC;
GRANT INSERT ON jetstream.stub_outbox TO jetstream_publisher;
GRANT USAGE ON SEQUENCE jetstream.stub_outbox_id_seq TO jetstream_publisher;
