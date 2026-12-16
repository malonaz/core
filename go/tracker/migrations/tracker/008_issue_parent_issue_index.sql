-- Issue.sub_issue_count correlates on a concatenated name the planner cannot prove non-empty, so the partial
-- index went unused and every listed issue scanned the whole table.
DROP INDEX tracker.issue_parent_issue_idx;
CREATE INDEX issue_parent_issue_idx ON tracker.issue (parent_issue);
