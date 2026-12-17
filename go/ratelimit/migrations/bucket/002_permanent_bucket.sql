-- Permanent lifetime counters (never purged): how many permits a key has consumed in total.
CREATE TABLE ratelimit.permanent_bucket (
    key TEXT NOT NULL,
    count BIGINT NOT NULL CHECK (count >= 0),
    PRIMARY KEY (key)
);
