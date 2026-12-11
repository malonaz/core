-- Serves ListMessages ordered/filtered by update_time within a chat (reconnects and tail-first pagination).
-- IF NOT EXISTS: large databases build it CONCURRENTLY ahead of deploy, as migrations are transactional.
CREATE INDEX IF NOT EXISTS message_chat_update_time_idx
    ON message (organization_id, user_id, chat_id, update_time)
    WHERE delete_time IS NULL;
