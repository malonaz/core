CREATE TABLE speech_usage_record (
    request_id UUID NOT NULL,
    organization_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    speech_usage_record_id TEXT NOT NULL,
    create_time TIMESTAMP NOT NULL,
    update_time TIMESTAMP NOT NULL,
    delete_time TIMESTAMP,
    etag TEXT NOT NULL,
    labels JSONB,
    speech_type SMALLINT NOT NULL,
    model TEXT NOT NULL,
    model_usage JSONB,
    price DOUBLE PRECISION NOT NULL DEFAULT 0,
    PRIMARY KEY (organization_id, user_id, speech_usage_record_id),
    CONSTRAINT speech_usage_record_request_id_unique UNIQUE (request_id)
);

-- Serve ComputeSpeechStats (and price-only index-only scans) by organization or user and time window.
CREATE INDEX speech_usage_record_org_create_time_idx
    ON speech_usage_record (organization_id, create_time) INCLUDE (user_id, price)
    WHERE delete_time IS NULL;

CREATE INDEX speech_usage_record_org_user_create_time_idx
    ON speech_usage_record (organization_id, user_id, create_time) INCLUDE (price)
    WHERE delete_time IS NULL;
