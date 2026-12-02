-- IMMUTABLE text of the values a jsonpath selects: search documents over repeated JSONB fields need it
-- (jsonb_path_query is set-returning, unusable in a generated column).
CREATE OR REPLACE FUNCTION core_jsonb_path_text(jsonb, jsonpath) RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT coalesce(string_agg(j #>> '{}', ' '), '') FROM jsonb_path_query($1, $2) AS j $$;

-- The search document backing SearchMessages: MessageSearchDocumentExpression.
ALTER TABLE message ADD COLUMN search_document tsvector GENERATED ALWAYS AS (
    setweight(to_tsvector('english', left(core_jsonb_path_text(blocks, 'lax $[*].text'), 100000)), 'A')
) STORED;

-- btree_gin (trusted: the database owner creates it) lets the index lead with the searched user, so a
-- term's postings are read for that user alone, never across every tenant.
CREATE EXTENSION IF NOT EXISTS btree_gin;

-- IF NOT EXISTS: large databases build it CONCURRENTLY ahead of deploy, as migrations are transactional.
CREATE INDEX IF NOT EXISTS message_search_document_idx ON message USING gin (organization_id, user_id, search_document);
