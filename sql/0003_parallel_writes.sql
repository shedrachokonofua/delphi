-- 0003_parallel_writes.sql: lock-free monotonic write_seq sequence so concurrent
-- upserts on the same collection do not serialize on a single collections row lock.

CREATE SEQUENCE IF NOT EXISTS delphi_write_seq AS BIGINT START WITH 1 INCREMENT BY 1;

SELECT setval(
  'delphi_write_seq',
  GREATEST(1, COALESCE((SELECT MAX(write_seq) FROM collections), 0)),
  COALESCE((SELECT MAX(write_seq) FROM collections), 0) > 0
);
