-- Space.triage: existing spaces file their issues straight into TODO.
ALTER TABLE tracker.space ADD COLUMN triage BOOLEAN NOT NULL DEFAULT false;
