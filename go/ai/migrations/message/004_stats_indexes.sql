-- Serve ComputeMessageStats by organization or user and time window, plus compact
-- partial indexes for index-only STATS_VIEW_PRICE_ONLY spend lookups (skipping
-- zero-price user/system/tool messages).
-- IF NOT EXISTS: large databases build them CONCURRENTLY ahead of deploy, as migrations are transactional.
CREATE INDEX IF NOT EXISTS message_org_create_time_idx
    ON message (organization_id, create_time)
    WHERE delete_time IS NULL;

CREATE INDEX IF NOT EXISTS message_org_user_create_time_idx
    ON message (organization_id, user_id, create_time)
    WHERE delete_time IS NULL;

CREATE INDEX IF NOT EXISTS message_org_price_idx
    ON message (organization_id, create_time) INCLUDE (user_id, price)
    WHERE delete_time IS NULL AND price > 0;

CREATE INDEX IF NOT EXISTS message_org_user_price_idx
    ON message (organization_id, user_id, create_time) INCLUDE (price)
    WHERE delete_time IS NULL AND price > 0;
