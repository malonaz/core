-- Project becomes Initiative: a deliverable with a human owner and its own
-- comments. Renames keep the rows; constraint and index names follow.
ALTER TABLE tracker.project RENAME TO initiative;
ALTER TABLE tracker.initiative RENAME COLUMN project_id TO initiative_id;
ALTER TABLE tracker.initiative RENAME COLUMN display_name TO title;
ALTER TABLE tracker.initiative RENAME CONSTRAINT project_pkey TO initiative_pkey;
ALTER TABLE tracker.initiative RENAME CONSTRAINT project_request_id_unique TO initiative_request_id_unique;
ALTER INDEX tracker.project_search_document_idx RENAME TO initiative_search_document_idx;

-- A user, never an agent. Initiatives created before it have none.
ALTER TABLE tracker.initiative ADD COLUMN owner TEXT NOT NULL DEFAULT '';
ALTER TABLE tracker.initiative ALTER COLUMN owner DROP DEFAULT;

ALTER TABLE tracker.issue RENAME COLUMN project_id TO initiative_id;
ALTER TABLE tracker.issue RENAME CONSTRAINT issue_organization_id_project_id_fkey TO issue_organization_id_initiative_id_fkey;
-- IssueKind: issues filed before it are tasks (ISSUE_KIND_TASK = 2).
ALTER TABLE tracker.issue ADD COLUMN kind SMALLINT NOT NULL DEFAULT 2;

ALTER TABLE tracker.transition RENAME COLUMN project_id TO initiative_id;
ALTER TABLE tracker.transition RENAME CONSTRAINT transition_organization_id_project_id_issue_id_fkey TO transition_organization_id_initiative_id_issue_id_fkey;

ALTER TABLE tracker.assignment RENAME COLUMN project_id TO initiative_id;
ALTER TABLE tracker.assignment RENAME CONSTRAINT assignment_organization_id_project_id_issue_id_fkey TO assignment_organization_id_initiative_id_issue_id_fkey;

-- Comments live under an issue or, with no issue_id, under the initiative:
-- the primary key gives way to a NULLS NOT DISTINCT identity.
ALTER TABLE tracker.comment RENAME COLUMN project_id TO initiative_id;
ALTER TABLE tracker.comment RENAME CONSTRAINT comment_organization_id_project_id_issue_id_fkey TO comment_organization_id_initiative_id_issue_id_fkey;
ALTER TABLE tracker.comment DROP CONSTRAINT comment_pkey;
ALTER TABLE tracker.comment ALTER COLUMN issue_id DROP NOT NULL;
ALTER TABLE tracker.comment ADD CONSTRAINT comment_identity_unique UNIQUE NULLS NOT DISTINCT (organization_id, initiative_id, issue_id, comment_id);
ALTER TABLE tracker.comment ADD CONSTRAINT comment_organization_id_initiative_id_fkey FOREIGN KEY (organization_id, initiative_id) REFERENCES tracker.initiative (organization_id, initiative_id);

-- Initiative.comment_count, correlated on the initiative's comments alone.
CREATE INDEX comment_initiative_idx ON tracker.comment (organization_id, initiative_id) WHERE issue_id IS NULL;
