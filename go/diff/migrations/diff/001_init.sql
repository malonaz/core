CREATE SCHEMA IF NOT EXISTS diff;

CREATE TABLE diff.diff (
    request_id UUID NOT NULL,
    organization_id TEXT NOT NULL,
    diff_id TEXT NOT NULL,
    create_time TIMESTAMP NOT NULL,
    update_time TIMESTAMP NOT NULL,
    etag TEXT NOT NULL,
    labels JSONB,
    annotations JSONB,
    title TEXT NOT NULL,
    description TEXT NOT NULL,
    repository TEXT NOT NULL,
    branch TEXT NOT NULL,
    base_ref TEXT NOT NULL,
    state SMALLINT NOT NULL,
    creator TEXT NOT NULL,
    external_url TEXT NOT NULL DEFAULT '',
    -- Hidden monotonic sequences (never decremented, matching tracker.initiative.issue_sequence).
    revision_sequence INT NOT NULL DEFAULT 0,
    review_sequence BIGINT NOT NULL DEFAULT 0,
    -- Must match the codegen-emitted DiffSearchDocumentExpression.
    search_document tsvector GENERATED ALWAYS AS (
        setweight(to_tsvector('simple', diff_id), 'A') ||
        setweight(to_tsvector('simple', coalesce(title, '')), 'A') ||
        setweight(to_tsvector('simple', coalesce(branch, '')), 'B') ||
        setweight(to_tsvector('simple', coalesce(repository, '')), 'B') ||
        setweight(to_tsvector('simple', coalesce(description, '')), 'C')
    ) STORED,
    PRIMARY KEY (organization_id, diff_id),
    CONSTRAINT diff_request_id_unique UNIQUE (request_id)
);

CREATE INDEX diff_search_document_idx ON diff.diff USING gin (search_document);
CREATE INDEX diff_org_repo_branch_state_idx ON diff.diff (organization_id, repository, branch, state);
CREATE INDEX diff_org_create_time_idx ON diff.diff (organization_id, create_time DESC);

CREATE TABLE diff.revision (
    request_id UUID NOT NULL,
    organization_id TEXT NOT NULL,
    diff_id TEXT NOT NULL,
    revision_id TEXT NOT NULL,
    create_time TIMESTAMP NOT NULL,
    number INT NOT NULL,
    author TEXT NOT NULL,
    message TEXT NOT NULL,
    base_ref TEXT NOT NULL,
    base_sha TEXT NOT NULL,
    head_ref TEXT NOT NULL,
    head_sha TEXT NOT NULL,
    tree_sha TEXT NOT NULL,
    working_tree_dirty BOOLEAN NOT NULL,
    base_revision TEXT NOT NULL,
    incremental_basis SMALLINT NOT NULL,
    file_count INT NOT NULL,
    additions INT NOT NULL,
    deletions INT NOT NULL,
    patch_size_bytes BIGINT NOT NULL,
    incremental_file_count INT NOT NULL,
    incremental_additions INT NOT NULL,
    incremental_deletions INT NOT NULL,
    incremental_patch_size_bytes BIGINT NOT NULL,
    files JSONB NOT NULL,
    incremental_files JSONB NOT NULL,
    omitted_paths TEXT[] NOT NULL,
    PRIMARY KEY (organization_id, diff_id, revision_id),
    FOREIGN KEY (organization_id, diff_id) REFERENCES diff.diff (organization_id, diff_id) ON DELETE CASCADE,
    CONSTRAINT revision_request_id_unique UNIQUE (request_id),
    CONSTRAINT revision_number_unique UNIQUE (organization_id, diff_id, number)
);

CREATE INDEX revision_latest_idx ON diff.revision (organization_id, diff_id, number DESC);
CREATE INDEX revision_org_head_sha_idx ON diff.revision (organization_id, head_sha) WHERE head_sha <> '';

-- Internal table (not an AIP resource) for zstd-compressed unified diff payloads.
CREATE TABLE diff.revision_patch (
    organization_id TEXT NOT NULL,
    diff_id TEXT NOT NULL,
    revision_id TEXT NOT NULL,
    kind SMALLINT NOT NULL,
    patch_zstd BYTEA NOT NULL,
    PRIMARY KEY (organization_id, diff_id, revision_id, kind),
    FOREIGN KEY (organization_id, diff_id, revision_id)
        REFERENCES diff.revision (organization_id, diff_id, revision_id) ON DELETE CASCADE
);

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
    revision TEXT NOT NULL,
    author TEXT NOT NULL,
    verdict SMALLINT NOT NULL,
    body TEXT NOT NULL,
    PRIMARY KEY (organization_id, diff_id, review_id),
    FOREIGN KEY (organization_id, diff_id) REFERENCES diff.diff (organization_id, diff_id) ON DELETE CASCADE,
    CONSTRAINT review_request_id_unique UNIQUE (request_id)
);

CREATE INDEX review_latest_idx ON diff.review (organization_id, diff_id, create_time DESC);

CREATE TABLE diff.revision_check (
    request_id UUID NOT NULL,
    organization_id TEXT NOT NULL,
    diff_id TEXT NOT NULL,
    revision_id TEXT NOT NULL,
    check_id TEXT NOT NULL,
    create_time TIMESTAMP NOT NULL,
    update_time TIMESTAMP NOT NULL,
    etag TEXT NOT NULL,
    labels JSONB,
    annotations JSONB,
    display_name TEXT NOT NULL,
    state SMALLINT NOT NULL,
    summary TEXT NOT NULL,
    url TEXT NOT NULL,
    log_ref TEXT NOT NULL,
    required BOOLEAN NOT NULL,
    external_id TEXT NOT NULL,
    start_time TIMESTAMP,
    end_time TIMESTAMP,
    PRIMARY KEY (organization_id, diff_id, revision_id, check_id),
    FOREIGN KEY (organization_id, diff_id, revision_id)
        REFERENCES diff.revision (organization_id, diff_id, revision_id) ON DELETE CASCADE,
    CONSTRAINT revision_check_request_id_unique UNIQUE (request_id)
);

CREATE INDEX revision_check_revision_state_idx ON diff.revision_check (organization_id, diff_id, revision_id, state);
