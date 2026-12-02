-- Search document for notes, parsed as English (stemmed, stop words dropped).
-- The expression must match the codegen-emitted NoteSearchDocumentExpression.
ALTER TABLE library.note ADD COLUMN search_document tsvector
    GENERATED ALWAYS AS (
        setweight(to_tsvector('english', coalesce(display_name, '')), 'A') ||
        setweight(to_tsvector('english', coalesce(content, '')), 'B')
    ) STORED;

CREATE INDEX note_search_document_idx ON library.note USING gin (search_document);
