-- Builds the claims list indexes (migration 29) in production without blocking
-- writes. Run it BEFORE deploying the core-api version that carries migration 29:
--
--   psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f scripts/claims-list-indexes-concurrently.sql
--
-- CREATE INDEX CONCURRENTLY can't run inside a transaction: don't wrap this file in
-- BEGIN/COMMIT, and don't run it through core/migrate.py. If a statement fails it
-- leaves an INVALID index: drop it with DROP INDEX CONCURRENTLY <name>; and run the
-- file again.

CREATE INDEX CONCURRENTLY IF NOT EXISTS video_claims_score_idx
ON video_claims (((metadata->>'score')::float));

CREATE INDEX CONCURRENTLY IF NOT EXISTS video_claims_created_at_idx
ON video_claims (created_at DESC);

-- Gives the planner statistics on the score, so it knows when the index pays off
ANALYZE video_claims;

-- Check: this should return no rows (an index left INVALID by a failed build)
SELECT indexrelid::regclass AS invalid_index
FROM pg_index
WHERE NOT indisvalid;
