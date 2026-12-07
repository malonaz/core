-- The namespace of the job's queue, stamped at creation.
ALTER TABLE scheduler.job ADD COLUMN namespace TEXT NOT NULL DEFAULT '';
