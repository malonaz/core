-- +goose Up
DROP TABLE IF EXISTS diff.revision_patch;

-- +goose Down
CREATE TABLE IF NOT EXISTS diff.revision_patch (
    organization_id TEXT NOT NULL,
    diff_id         TEXT NOT NULL,
    revision_id     TEXT NOT NULL,
    kind            INT  NOT NULL,
    patch_zstd      BYTEA NOT NULL,
    PRIMARY KEY (organization_id, diff_id, revision_id, kind),
    FOREIGN KEY (organization_id, diff_id, revision_id)
        REFERENCES diff.revision (organization_id, diff_id, revision_id)
        ON DELETE CASCADE
);
