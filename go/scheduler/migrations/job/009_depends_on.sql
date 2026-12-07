-- Job dependencies: a job with depends_on starts WAITING (6) with
-- unmet_dependencies > 0 and moves to PENDING (1) once every dependency reaches
-- a terminal state (3, 4, 5).
ALTER TABLE scheduler.job ADD COLUMN IF NOT EXISTS depends_on TEXT[] NOT NULL DEFAULT '{}';
ALTER TABLE scheduler.job ADD COLUMN IF NOT EXISTS unmet_dependencies INTEGER NOT NULL DEFAULT 0;

CREATE TABLE IF NOT EXISTS scheduler.job_dependency (
    depends_on_job_id TEXT NOT NULL,
    job_id TEXT NOT NULL REFERENCES scheduler.job(job_id) ON DELETE CASCADE,
    PRIMARY KEY (depends_on_job_id, job_id)
);

CREATE INDEX IF NOT EXISTS job_dependency_job_id_idx ON scheduler.job_dependency (job_id);
CREATE INDEX IF NOT EXISTS job_waiting_queue_idx ON scheduler.job (queue) WHERE state = 6;
CREATE INDEX IF NOT EXISTS job_waiting_expire_idx ON scheduler.job (expire_time) WHERE state = 6 AND expire_time IS NOT NULL;
