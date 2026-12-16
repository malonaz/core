-- Serves ListMessages ordered by create_time within a chat (GenerateMessage history loads);
-- without chat_id here, Postgres generic plans pick message_org_user_create_time_idx and scan every message of the user.
-- IF NOT EXISTS: large databases build it CONCURRENTLY ahead of deploy, as migrations are transactional.
CREATE INDEX IF NOT EXISTS message_chat_create_time_idx
    ON message (organization_id, user_id, chat_id, create_time)
    WHERE delete_time IS NULL;
