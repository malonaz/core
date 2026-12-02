-- SearchMessages' indexes: one ALTER TABLE, so the table is rewritten once.
-- The halfvec type is pgvector's, created by `postgres-migrator --mode init` (manifest.yaml's extensions).

-- Trusted, so the owner creates it: the keyword index leads with the tenant's columns.
CREATE EXTENSION IF NOT EXISTS btree_gin;

-- IMMUTABLE text of the values a jsonpath selects: search documents over repeated JSONB fields need it
-- (jsonb_path_query is set-returning, unusable in a generated column).
CREATE OR REPLACE FUNCTION core_jsonb_path_text(jsonb, jsonpath) RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT coalesce(string_agg(j #>> '{}', ' '), '') FROM jsonb_path_query($1, $2) AS j $$;

ALTER TABLE message
    -- The keyword arm's search document: MessageSearchDocumentExpression.
    ADD COLUMN search_document tsvector GENERATED ALWAYS AS (
        setweight(to_tsvector('simple', left(core_jsonb_path_text(blocks, 'lax $[*].text'), 100000)), 'A')
    ) STORED,
    -- The semantic arm's, hand-written: an index, not resource state, so absent from the proto.
    -- md5 of the text an embedding embeds (the text blocks' leading 6000 characters), NULL when there is none.
    ADD COLUMN embedding_text_md5 TEXT GENERATED ALWAYS AS (
        md5(nullif(left(core_jsonb_path_text(blocks, 'lax $[*].text'), 6000), ''))
    ) STORED,
    -- The embedding of the text whose md5 is embedding_md5, by embedding_model; NULL when the model refused the text.
    ADD COLUMN embedding halfvec(512),
    ADD COLUMN embedding_model TEXT,
    ADD COLUMN embedding_md5 TEXT;

-- IF NOT EXISTS: large databases build these CONCURRENTLY ahead of deploy, as migrations are transactional.
-- Tenant-scoped: a search intersects the user's postings with the query's, never every tenant's.
CREATE INDEX IF NOT EXISTS message_search_document_idx ON message USING gin (organization_id, user_id, search_document);

-- The indexer's queue: live text the stored embedding does not embed, newest first.
CREATE INDEX IF NOT EXISTS message_embedding_pending_idx ON message (create_time DESC)
    WHERE delete_time IS NULL AND embedding_text_md5 IS NOT NULL AND embedding_text_md5 IS DISTINCT FROM embedding_md5;

-- Rows another embedding model embedded, re-embedded after a model change.
CREATE INDEX IF NOT EXISTS message_embedding_model_idx ON message (embedding_model) WHERE embedding_model IS NOT NULL;
