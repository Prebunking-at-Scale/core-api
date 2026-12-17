-- Indexes for the claims list (GET /api/claims).
--
-- No transaction wrapper, like the other index migrations (14, 23, 25). Production
-- has over 5 million claims (December 2026) and a plain CREATE INDEX blocks writes
-- while it builds, so build them beforehand with
-- scripts/claims-list-indexes-concurrently.sql; this migration then finds them.

-- Score filter. Mostly for high scores, which few claims have.
CREATE INDEX IF NOT EXISTS video_claims_score_idx
ON video_claims (((metadata->>'score')::float));

-- Newest-first sort. Production already has this index, but no migration created it.
CREATE INDEX IF NOT EXISTS video_claims_created_at_idx
ON video_claims (created_at DESC);
