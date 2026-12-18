-- Ownership, RLS on the catalog, SECURITY DEFINER publishing, and the subject ACL.
CREATE ROLE app_owner LOGIN;
CREATE ROLE app_writer LOGIN;
CREATE ROLE stranger LOGIN;
GRANT jetstream_publisher TO app_owner;
INSERT INTO jetstream.role_subjects VALUES ('app_owner', 'delphi.ingest.app'), ('app_owner', 'delphi.control.app');
GRANT CREATE ON SCHEMA public TO app_owner;

SET ROLE app_owner;
CREATE TABLE secrets (id int PRIMARY KEY, body text);
INSERT INTO secrets VALUES (1, 'one');
SELECT delphi.sync('secrets', 'app.secrets', text => 'body') IS NOT NULL AS synced_by_owner;
GRANT INSERT, UPDATE ON secrets TO app_writer;
RESET ROLE;

-- A writer with no pg_jetstream rights still publishes through the owner's trigger.
SET ROLE app_writer;
INSERT INTO secrets VALUES (2, 'two');
RESET ROLE;
DO $$ BEGIN PERFORM pg_temp.eq(pg_temp.n('delphi.ingest.app.secrets.upsert'), 2::bigint, 'writer publishes via owner'); END $$;

-- Strangers can neither see nor manage the sync, nor sync a table they do not own.
SET ROLE stranger;
DO $$
BEGIN
  PERFORM pg_temp.eq((SELECT count(*) FROM delphi.syncs), 0::bigint, 'RLS hides other owners');
  PERFORM pg_temp.eq((SELECT count(*) FROM delphi.status), 0::bigint, 'status follows RLS');
  BEGIN
    PERFORM delphi.sync('secrets', 'app.stolen', text => 'body');
    RAISE EXCEPTION 'FAIL stranger synced a table it does not own';
  EXCEPTION WHEN insufficient_privilege THEN NULL; END;
  BEGIN
    PERFORM jetstream.publish('delphi.ingest.app.secrets.delete', '{"external_id":"1","version":9e15}', raw => true);
    RAISE EXCEPTION 'FAIL stranger published';
  EXCEPTION WHEN insufficient_privilege THEN NULL; END;
END $$;
RESET ROLE;

-- An owner without a grant for the collection's subjects cannot sync it (publish is refused).
SET ROLE app_owner;
CREATE TABLE other (id int PRIMARY KEY, body text);
DO $$ BEGIN
  PERFORM delphi.sync('other', 'notapp.other', text => 'body');
  RAISE EXCEPTION 'FAIL synced outside the subject grant';
EXCEPTION WHEN insufficient_privilege THEN NULL; END $$;
RESET ROLE;
DO $$ BEGIN PERFORM pg_temp.eq(to_regprocedure('public.other__delphi_trg()') IS NULL, true, 'failed sync left nothing behind'); END $$;
SELECT 'ok 04_security' AS result;
