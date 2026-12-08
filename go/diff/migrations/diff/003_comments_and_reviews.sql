ALTER TABLE diff.diff
    ADD COLUMN review_sequence INT NOT NULL DEFAULT 0;

CREATE TABLE diff.comment (
    request_id UUID NOT NULL,
    organization_id TEXT NOT NULL,
    diff_id TEXT NOT NULL,
    comment_id TEXT NOT NULL,
    create_time TIMESTAMP NOT NULL,
    update_time TIMESTAMP NOT NULL,
    etag TEXT NOT NULL,
    labels JSONB,
    annotations JSONB,
    revision TEXT NOT NULL,
    patch_kind SMALLINT NOT NULL,
    path TEXT NOT NULL,
    side SMALLINT NOT NULL,
    line INT NOT NULL,
    start_line INT NOT NULL,
    parent_comment TEXT NOT NULL,
    review TEXT NOT NULL,
    author TEXT NOT NULL,
    body TEXT NOT NULL,
    state SMALLINT NOT NULL,
    PRIMARY KEY (organization_id, diff_id, comment_id),
    FOREIGN KEY (organization_id, diff_id) REFERENCES diff.diff (organization_id, diff_id) ON DELETE CASCADE,
    CONSTRAINT comment_request_id_unique UNIQUE (request_id)
);

CREATE INDEX comment_diff_create_time_idx ON diff.comment (organization_id, diff_id, create_time);
CREATE INDEX comment_diff_state_idx ON diff.comment (organization_id, diff_id, state) WHERE parent_comment = '';
CREATE INDEX comment_parent_idx ON diff.comment (parent_comment) WHERE parent_comment <> '';

CREATE TABLE diff.review (
    request_id UUID NOT NULL,
    organization_id TEXT NOT NULL,
    diff_id TEXT NOT NULL,
    review_id TEXT NOT NULL,
    create_time TIMESTAMP NOT NULL,
    number INT NOT NULL,
    revision TEXT NOT NULL,
    author TEXT NOT NULL,
    verdict SMALLINT NOT NULL,
    body TEXT NOT NULL,
    PRIMARY KEY (organization_id, diff_id, review_id),
    FOREIGN KEY (organization_id, diff_id) REFERENCES diff.diff (organization_id, diff_id) ON DELETE CASCADE,
    CONSTRAINT review_request_id_unique UNIQUE (request_id),
    CONSTRAINT review_number_unique UNIQUE (organization_id, diff_id, number)
);

CREATE INDEX review_latest_idx ON diff.review (organization_id, diff_id, number DESC);
