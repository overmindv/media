-- +goose NO TRANSACTION
-- +goose Up
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_files_owner_created_id
    ON files (owner_user_id, created_at DESC, id DESC) WHERE deleted_at IS NULL;

-- IF NOT EXISTS может пропустить индекс, оставшийся INVALID после прерывания.
-- +goose StatementBegin
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_index i
        JOIN pg_class c ON c.oid = i.indexrelid
        JOIN pg_am am ON am.oid = c.relam
        WHERE i.indexrelid = 'idx_files_owner_created_id'::regclass
          AND i.indrelid = 'files'::regclass
          AND i.indisvalid AND i.indisready AND NOT i.indisunique
          AND am.amname = 'btree' AND i.indnkeyatts = 3 AND i.indnatts = 3
          AND i.indexprs IS NULL AND pg_get_expr(i.indpred, i.indrelid) = '(deleted_at IS NULL)'
          AND i.indoption[0] = 0 AND i.indoption[1] = 3 AND i.indoption[2] = 3
          AND (SELECT array_agg(a.attname::text ORDER BY k.ordinality)
               FROM unnest(i.indkey) WITH ORDINALITY k(attnum, ordinality)
               JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum)
              = ARRAY['owner_user_id', 'created_at', 'id']::text[]
          AND NOT EXISTS (SELECT 1 FROM unnest(i.indclass) op(oid)
                          JOIN pg_opclass p ON p.oid = op.oid WHERE NOT p.opcdefault)
    ) THEN
        RAISE EXCEPTION 'idx_files_owner_created_id is not ready or has an unexpected definition';
    END IF;
END $$;
-- +goose StatementEnd

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS idx_files_owner_created_id;
