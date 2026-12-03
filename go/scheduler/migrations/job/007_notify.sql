-- Wakes dispatchers and WaitJob calls over LISTEN/NOTIFY; their polls remain
-- the backstop. Payloads are ids only, and a transaction's identical
-- notifications fold into one. States: PENDING (1), RUNNING (2), SUCCEEDED (3),
-- FAILED (4), CANCELLED (5).
CREATE FUNCTION scheduler.job_notify() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    -- Claimable: the job went PENDING or was rescheduled, or it left RUNNING
    -- while its queue has a backlog its slot or unique key may hold back.
    IF NEW.state = 1 AND (TG_OP = 'INSERT' OR OLD.state <> 1 OR OLD.schedule_time IS DISTINCT FROM NEW.schedule_time) THEN
        PERFORM pg_notify('scheduler_job_claimable', NEW.queue);
    ELSIF TG_OP = 'UPDATE' AND OLD.state = 2 AND NEW.state <> 2
        AND EXISTS (SELECT 1 FROM scheduler.job WHERE queue = NEW.queue AND state = 1) THEN
        PERFORM pg_notify('scheduler_job_claimable', NEW.queue);
    END IF;
    IF NEW.state IN (3, 4, 5) AND (TG_OP = 'INSERT' OR OLD.state NOT IN (3, 4, 5)) THEN
        PERFORM pg_notify('scheduler_job_done', NEW.job_id);
    END IF;
    RETURN NULL;
END
$$;

CREATE TRIGGER job_notify AFTER INSERT OR UPDATE OF state, schedule_time ON scheduler.job
FOR EACH ROW EXECUTE FUNCTION scheduler.job_notify();
