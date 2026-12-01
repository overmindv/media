-- +goose NO TRANSACTION

-- +goose Up
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_media_deleted_owners_processed
    ON media_deleted_owners (processed_at, deleted_at, user_id);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_media_repair_retired_key
    ON media_repair_findings (object_key) WHERE retired;
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_files_owner_cursor
    ON files (owner_user_id, id);

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS idx_files_owner_cursor;
DROP INDEX CONCURRENTLY IF EXISTS idx_media_repair_retired_key;
DROP INDEX CONCURRENTLY IF EXISTS idx_media_deleted_owners_processed;
