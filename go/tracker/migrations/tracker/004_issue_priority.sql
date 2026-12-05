-- Issue.priority: issues filed before it are unprioritized (ISSUE_PRIORITY_UNSPECIFIED = 0).
ALTER TABLE tracker.issue ADD COLUMN priority SMALLINT NOT NULL DEFAULT 0;
