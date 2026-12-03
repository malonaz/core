-- Lazy singletons: rows appear on first update.
CREATE TABLE organization_spend_limit (
    organization_id TEXT NOT NULL PRIMARY KEY,
    create_time TIMESTAMP NOT NULL,
    update_time TIMESTAMP NOT NULL,
    etag TEXT NOT NULL,
    cap JSONB
);

CREATE TABLE user_spend_limit (
    organization_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    create_time TIMESTAMP NOT NULL,
    update_time TIMESTAMP NOT NULL,
    etag TEXT NOT NULL,
    cap JSONB,
    PRIMARY KEY (organization_id, user_id)
);
