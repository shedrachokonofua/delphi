-- 0004_authz_and_sql.sql: row-level scope_filter on collection_grants + delegated namespace_grants.

ALTER TABLE collection_grants
  ADD COLUMN IF NOT EXISTS scope_filter JSONB;

CREATE TABLE IF NOT EXISTS namespace_grants (
  prefix             TEXT NOT NULL,
  issuer             TEXT NOT NULL,
  principal_type     TEXT NOT NULL CHECK (principal_type IN ('subject', 'role')),
  principal_value    TEXT NOT NULL,
  permission         TEXT NOT NULL CHECK (permission IN ('read', 'write', 'admin')),
  max_egress_allowed BOOLEAN NOT NULL DEFAULT false,
  scope_filter       JSONB,
  PRIMARY KEY (prefix, issuer, principal_type, principal_value, permission)
);
