CREATE SCHEMA IF NOT EXISTS authentication;

CREATE TABLE authentication.revocation (
    request_id UUID NOT NULL,
    revocation_id TEXT NOT NULL,
    create_time TIMESTAMP NOT NULL,
    creator TEXT NOT NULL,
    reason TEXT NOT NULL,
    issuer TEXT NOT NULL,
    cutoff_time TIMESTAMP,
    subjects TEXT[] NOT NULL,
    excluded_subjects TEXT[] NOT NULL,
    creation_window JSONB,
    expire_time TIMESTAMP,
    annotations JSONB,
    PRIMARY KEY (revocation_id),
    CONSTRAINT revocation_request_id_unique UNIQUE (request_id)
);

-- What servers read every few seconds: the revocations made since their last read.
CREATE INDEX revocation_create_time_idx ON authentication.revocation (create_time);
