-- Links live under an issue or, with no issue_id, under the initiative, like
-- comments. A uri is linked once per issue or initiative.
CREATE TABLE tracker.link (
    request_id UUID NOT NULL,
    organization_id TEXT NOT NULL,
    initiative_id TEXT NOT NULL,
    issue_id TEXT,
    link_id TEXT NOT NULL,
    create_time TIMESTAMP NOT NULL,
    type SMALLINT NOT NULL,
    uri TEXT NOT NULL,
    title TEXT NOT NULL,
    actor TEXT NOT NULL,
    CONSTRAINT link_identity_unique UNIQUE NULLS NOT DISTINCT (organization_id, initiative_id, issue_id, link_id),
    CONSTRAINT link_uri_unique UNIQUE NULLS NOT DISTINCT (organization_id, initiative_id, issue_id, uri),
    CONSTRAINT link_request_id_unique UNIQUE (request_id),
    FOREIGN KEY (organization_id, initiative_id) REFERENCES tracker.initiative (organization_id, initiative_id),
    FOREIGN KEY (organization_id, initiative_id, issue_id) REFERENCES tracker.issue (organization_id, initiative_id, issue_id)
);

-- Initiative.link_count, correlated on the initiative's links alone
-- (Issue.link_count reads link_identity_unique).
CREATE INDEX link_initiative_idx ON tracker.link (organization_id, initiative_id) WHERE issue_id IS NULL;

-- The feed: every link of the organization, by time.
CREATE INDEX link_feed_idx ON tracker.link (organization_id, create_time);

-- Every issue a uri is linked from, across initiatives.
CREATE INDEX link_uri_idx ON tracker.link (organization_id, uri);
