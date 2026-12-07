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

CREATE OR REPLACE FUNCTION scheduler.job_unblock_dependents(completed_job_id TEXT) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    WITH resolved AS (
        DELETE FROM scheduler.job_dependency
        WHERE depends_on_job_id = completed_job_id
        RETURNING job_id
    ), ordered AS (
        SELECT job_id FROM scheduler.job
        WHERE job_id IN (SELECT job_id FROM resolved)
        ORDER BY job_id
        FOR UPDATE
    )
    UPDATE scheduler.job
    SET unmet_dependencies = unmet_dependencies - 1,
        state = CASE WHEN unmet_dependencies - 1 = 0 AND state = 6 THEN 1 ELSE state END,
        update_time = CASE WHEN unmet_dependencies - 1 = 0 AND state = 6 THEN now() AT TIME ZONE 'UTC' ELSE update_time END
    FROM ordered
    WHERE scheduler.job.job_id = ordered.job_id;
END
$$;

CREATE OR REPLACE FUNCTION scheduler.job_dependency_on_state_change() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state IN (3, 4, 5) AND OLD.state NOT IN (3, 4, 5) THEN
        PERFORM scheduler.job_unblock_dependents(NEW.job_id);
    END IF;
    IF OLD.state = 6 AND NEW.state IN (3, 4, 5) THEN
        DELETE FROM scheduler.job_dependency WHERE job_id = NEW.job_id;
    END IF;
    RETURN NULL;
END
$$;

CREATE TRIGGER job_dependency_on_state_change
AFTER UPDATE OF state ON scheduler.job
FOR EACH ROW EXECUTE FUNCTION scheduler.job_dependency_on_state_change();

CREATE OR REPLACE FUNCTION scheduler.job_dependency_on_delete() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.state NOT IN (3, 4, 5) THEN
        PERFORM scheduler.job_unblock_dependents(OLD.job_id);
    END IF;
    RETURN NULL;
END
$$;

CREATE TRIGGER job_dependency_on_delete
AFTER DELETE ON scheduler.job
FOR EACH ROW EXECUTE FUNCTION scheduler.job_dependency_on_delete();
