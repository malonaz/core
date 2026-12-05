CREATE SCHEMA IF NOT EXISTS tracker;

CREATE TABLE tracker.project (
    request_id UUID NOT NULL,
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    create_time TIMESTAMP NOT NULL,
    update_time TIMESTAMP NOT NULL,
    etag TEXT NOT NULL,
    labels JSONB,
    annotations JSONB,
    display_name TEXT NOT NULL,
    description TEXT NOT NULL,
    -- The last issue number handed out: never read through the API, and
    -- never decremented, so a deleted issue's number is not reused.
    issue_sequence BIGINT NOT NULL DEFAULT 0,
    -- Must match the codegen-emitted ProjectSearchDocumentExpression.
    search_document tsvector GENERATED ALWAYS AS (
        setweight(to_tsvector('simple', project_id), 'A') ||
        setweight(to_tsvector('simple', coalesce(display_name, '')), 'A')
    ) STORED,
    PRIMARY KEY (organization_id, project_id),
    CONSTRAINT project_request_id_unique UNIQUE (request_id)
);

CREATE INDEX project_search_document_idx ON tracker.project USING gin (search_document);

CREATE TABLE tracker.issue (
    request_id UUID NOT NULL,
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    issue_id TEXT NOT NULL,
    create_time TIMESTAMP NOT NULL,
    update_time TIMESTAMP NOT NULL,
    etag TEXT NOT NULL,
    labels JSONB,
    annotations JSONB,
    title TEXT NOT NULL,
    description TEXT NOT NULL,
    state SMALLINT NOT NULL,
    assignee TEXT NOT NULL,
    creator TEXT NOT NULL,
    parent_issue TEXT NOT NULL,
    depends_on TEXT[] NOT NULL,
    transition_time TIMESTAMP,
    start_time TIMESTAMP,
    close_time TIMESTAMP,
    -- Must match the codegen-emitted IssueSearchDocumentExpression. Not
    -- indexed: a search also matches the project's document, so it reads
    -- every issue under the searched parent.
    search_document tsvector GENERATED ALWAYS AS (
        setweight(to_tsvector('simple', issue_id), 'A') ||
        setweight(to_tsvector('simple', coalesce(title, '')), 'A') ||
        setweight(to_tsvector('simple', coalesce(description, '')), 'C')
    ) STORED,
    PRIMARY KEY (organization_id, project_id, issue_id),
    FOREIGN KEY (organization_id, project_id) REFERENCES tracker.project (organization_id, project_id),
    CONSTRAINT issue_request_id_unique UNIQUE (request_id)
);

-- Project.open_issue_count.
CREATE INDEX issue_state_idx ON tracker.issue (organization_id, project_id, state);
-- Issue.sub_issue_count and closed_sub_issue_count, correlated on the parent's name.
CREATE INDEX issue_parent_issue_idx ON tracker.issue (parent_issue) WHERE parent_issue <> '';
-- Who is doing what: exact assignees and the `.../users/{user}/*` prefix of their agents.
CREATE INDEX issue_assignee_idx ON tracker.issue (organization_id, assignee text_pattern_ops) WHERE assignee <> '';

CREATE TABLE tracker.comment (
    request_id UUID NOT NULL,
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    issue_id TEXT NOT NULL,
    comment_id TEXT NOT NULL,
    create_time TIMESTAMP NOT NULL,
    update_time TIMESTAMP NOT NULL,
    etag TEXT NOT NULL,
    labels JSONB,
    annotations JSONB,
    author TEXT NOT NULL,
    body TEXT NOT NULL,
    PRIMARY KEY (organization_id, project_id, issue_id, comment_id),
    FOREIGN KEY (organization_id, project_id, issue_id) REFERENCES tracker.issue (organization_id, project_id, issue_id),
    CONSTRAINT comment_request_id_unique UNIQUE (request_id)
);

-- The team's feed: every comment of the organization, newest first.
CREATE INDEX comment_feed_idx ON tracker.comment (organization_id, create_time);
