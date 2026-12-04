-- Serve ComputeDecisionStats (and price-only index-only scans) by organization or user and time window.
-- IF NOT EXISTS: large databases build them CONCURRENTLY ahead of deploy, as migrations are transactional.
CREATE INDEX IF NOT EXISTS decision_org_create_time_idx
    ON decision (organization_id, create_time) INCLUDE (user_id, price)
    WHERE delete_time IS NULL;

CREATE INDEX IF NOT EXISTS decision_org_user_create_time_idx
    ON decision (organization_id, user_id, create_time) INCLUDE (price)
    WHERE delete_time IS NULL;
