-- The pool of the job's queue, stamped at creation.
ALTER TABLE scheduler.job ADD COLUMN pool TEXT NOT NULL DEFAULT '';
