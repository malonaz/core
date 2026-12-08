-- Job dependencies: a job with blocking_jobs starts WAITING (6) with an edge per
-- non-terminal dependency in scheduler.job_block and moves to PENDING (1)
-- once every edge is removed on terminal transitions (3, 4, 5).
ALTER TABLE scheduler.job ADD COLUMN IF NOT EXISTS blocking_jobs TEXT[] NOT NULL DEFAULT '{}';

CREATE TABLE IF NOT EXISTS scheduler.job_block (
    blocking_job_id TEXT NOT NULL,
    job_id TEXT NOT NULL REFERENCES scheduler.job(job_id) ON DELETE CASCADE,
    PRIMARY KEY (blocking_job_id, job_id)
);

CREATE INDEX IF NOT EXISTS job_block_job_id_idx ON scheduler.job_block (job_id);
CREATE INDEX IF NOT EXISTS job_waiting_queue_idx ON scheduler.job (queue) WHERE state = 6;
CREATE INDEX IF NOT EXISTS job_waiting_expire_idx ON scheduler.job (expire_time) WHERE state = 6 AND expire_time IS NOT NULL;
