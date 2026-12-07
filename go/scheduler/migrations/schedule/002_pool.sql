-- The pool every tick's job is created in, stamped at creation.
ALTER TABLE scheduler.schedule ADD COLUMN pool TEXT NOT NULL DEFAULT '';
