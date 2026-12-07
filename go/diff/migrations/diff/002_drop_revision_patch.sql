DROP TABLE IF EXISTS diff.revision_patch;

ALTER TABLE diff.revision
    DROP COLUMN IF EXISTS tree_sha,
    DROP COLUMN IF EXISTS working_tree_dirty,
    DROP COLUMN IF EXISTS patch_size_bytes,
    DROP COLUMN IF EXISTS incremental_patch_size_bytes,
    DROP COLUMN IF EXISTS omitted_paths;
