-- Wakes dispatchers when a queue's jobs may have become claimable: it resumed,
-- or its policy or endpoint changed. See job/007_notify.sql.
CREATE FUNCTION scheduler.queue_notify() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('scheduler_job_claimable', 'queues/' || NEW.queue_id);
    RETURN NULL;
END
$$;

CREATE TRIGGER queue_notify AFTER UPDATE ON scheduler.queue
FOR EACH ROW WHEN (
    NEW.state = 1 AND (
        OLD.state IS DISTINCT FROM NEW.state
        OR OLD.policy IS DISTINCT FROM NEW.policy
        OR OLD.policy_override IS DISTINCT FROM NEW.policy_override
        OR OLD.endpoint IS DISTINCT FROM NEW.endpoint
    )
)
EXECUTE FUNCTION scheduler.queue_notify();
