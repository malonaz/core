-- Lazy singleton: rows appear on first update.
-- Organization-level spend limits leave user_id NULL; user-level spend limits populate it.
CREATE TABLE spend_limit (
    organization_id TEXT NOT NULL,
    user_id TEXT,
    create_time TIMESTAMP NOT NULL,
    update_time TIMESTAMP NOT NULL,
    etag TEXT NOT NULL,
    cap JSONB,
    CONSTRAINT spend_limit_identity_unique UNIQUE NULLS NOT DISTINCT (organization_id, user_id)
);
