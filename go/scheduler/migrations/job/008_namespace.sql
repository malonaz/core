-- The namespace of the job's queue, stamped at creation, and the index listing a
-- namespace's jobs; the default namespace's rows, which no filter narrows, are
-- left out. IF NOT EXISTS: large databases add the column and build the index
-- CONCURRENTLY ahead of deploy, as migrations are transactional.
ALTER TABLE scheduler.job ADD COLUMN IF NOT EXISTS namespace TEXT NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS job_namespace_idx ON scheduler.job (namespace, create_time) WHERE namespace <> '';
