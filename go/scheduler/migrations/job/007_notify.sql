-- Wakes dispatchers on PENDING (1) jobs and WaitJob calls on terminal ones
-- (3-5) over LISTEN/NOTIFY; their polls remain the backstop. A transaction's
-- identical notifications fold into one.
CREATE FUNCTION scheduler.job_notify() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state = 1 THEN
        PERFORM pg_notify('scheduler_job_claimable', NEW.queue);
    ELSIF NEW.state IN (3, 4, 5) THEN
        PERFORM pg_notify('scheduler_job_done', NEW.job_id);
    END IF;
    RETURN NULL;
END
$$;

CREATE TRIGGER job_notify AFTER INSERT OR UPDATE OF state ON scheduler.job
FOR EACH ROW EXECUTE FUNCTION scheduler.job_notify();
