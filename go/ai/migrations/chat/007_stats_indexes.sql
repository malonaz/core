-- Serve ComputeChatStats by organization or user and time window as index-only scans.
-- IF NOT EXISTS: large databases build them CONCURRENTLY ahead of deploy, as migrations are transactional.
CREATE INDEX IF NOT EXISTS chat_org_create_time_idx
    ON chat (organization_id, create_time) INCLUDE (user_id, price)
    WHERE delete_time IS NULL;

CREATE INDEX IF NOT EXISTS chat_org_user_create_time_idx
    ON chat (organization_id, user_id, create_time) INCLUDE (price)
    WHERE delete_time IS NULL;
