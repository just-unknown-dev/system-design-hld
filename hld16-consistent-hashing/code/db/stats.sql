-- HLD16: the database's own count of every query it runs (loaded by `shared_preload_libraries` in compose.yaml),
-- so a run can say how many day views Postgres really answered.
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
