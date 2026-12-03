-- Own schema, so the buckets can share a database with other services' tables.
CREATE SCHEMA ratelimit;

-- A bucket is the time it is full again: one permit regained per interval until then, and a bucket
-- past it is the same as none. No index but the key's, so that taking a permit rewrites no index.
CREATE TABLE ratelimit.bucket (
    key TEXT NOT NULL,
    replenish_time TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (key)
);
