-- +goose NO TRANSACTION
-- +goose Up
CREATE INDEX CONCURRENTLY IF NOT EXISTS media_deletion_ack_due
    ON media_deleted_owners (ack_next_attempt_at, user_id)
    WHERE processed_at IS NOT NULL AND
        (ack_delivered_state IS NULL OR ack_delivered_state <> ack_target_state);

-- Прерванный CREATE INDEX CONCURRENTLY может оставить нерабочий индекс.
-- +goose StatementBegin
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_index i
        JOIN pg_class c ON c.oid = i.indexrelid
        JOIN pg_am am ON am.oid = c.relam
        WHERE i.indexrelid = 'media_deletion_ack_due'::regclass
          AND i.indrelid = 'media_deleted_owners'::regclass
          AND i.indisvalid AND i.indisready AND NOT i.indisunique
          AND am.amname = 'btree' AND i.indnkeyatts = 2 AND i.indnatts = 2
          AND i.indexprs IS NULL
          AND pg_get_expr(i.indpred, i.indrelid) =
              '((processed_at IS NOT NULL) AND ((ack_delivered_state IS NULL) OR (ack_delivered_state <> ack_target_state)))'
          AND i.indoption[0] = 0 AND i.indoption[1] = 0
          AND (SELECT array_agg(a.attname::text ORDER BY k.ordinality)
               FROM unnest(i.indkey) WITH ORDINALITY k(attnum, ordinality)
               JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum)
              = ARRAY['ack_next_attempt_at', 'user_id']::text[]
    ) THEN
        RAISE EXCEPTION 'media_deletion_ack_due is not ready or has an unexpected definition';
    END IF;
END $$;
-- +goose StatementEnd

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS media_deletion_ack_due;
