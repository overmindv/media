package repository

import (
	"context"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/overmindv/media/internal/domain"
	"github.com/overmindv/media/internal/repair"
)

const variantRepairPrefix = "variants/"

type repairQuerier interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func (r *Postgres) RepairMetadata(ctx context.Context, key string, now time.Time) (repair.Metadata, error) {
	return repairMetadata(ctx, r.pool, key, now)
}

func repairMetadata(ctx context.Context, db repairQuerier, key string, now time.Time) (repair.Metadata, error) {
	items, err := repairMetadataBatch(ctx, db, []string{key}, now)

	return items[key], err
}

func (r *Postgres) RepairMetadataBatch(ctx context.Context, keys []string, now time.Time) (map[string]repair.Metadata, error) {
	return repairMetadataBatch(ctx, r.pool, keys, now)
}

func repairMetadataBatch(ctx context.Context, db repairQuerier, keys []string, now time.Time) (map[string]repair.Metadata, error) {
	if len(keys) > repair.BatchSize {
		return nil, repair.ErrUnsafe
	}
	for _, key := range keys {
		if !repair.ValidKey(key) {
			return nil, repair.ErrUnsafe
		}
	}
	key, sourceKey, blobID := pg.StringColumn("repair_key"), pg.StringColumn("source_key"), pg.StringColumn("source_blob")
	since := pg.TimestampzColumn("source_retired_at")
	keyspace := pg.CTE("repair_keys", key).AS(pg.SELECT(pg.Func("unnest", textArray(keys))))
	source := pg.CTE("repair_sources", sourceKey, blobID, since).AS(
		pg.SELECT(blobs.ObjectKey, blobs.ID, pg.COALESCE(blobs.CleanedAt, blobs.DeletedAt)).FROM(blobs).
			WHERE(inventoryKey(blobs.ObjectKey).EQ(pg.ANY(textArray(keys)))).
			UNION_ALL(pg.SELECT(variants.ObjectKey, variants.BlobID, pg.COALESCE(blobs.CleanedAt, blobs.DeletedAt)).
				FROM(variants.INNER_JOIN(blobs, blobs.ID.EQ(variants.BlobID))).WHERE(inventoryKey(variants.ObjectKey).EQ(pg.ANY(textArray(keys))))))
	held := pg.EXISTS(pg.SELECT(pg.Int32(1)).FROM(files).WHERE(pg.AND(files.BlobID.EQ(blobID),
		pg.OR(files.DeletedAt.IS_NULL(), files.PurgeAfter.IS_NULL(), files.PurgeAfter.GT(pg.TimestampzT(now)), activeBinding(files.ID)))))
	expected := pg.EXISTS(pg.SELECT(pg.Int32(1)).FROM(files).
		WHERE(pg.AND(files.BlobID.EQ(blobID), files.Status.EQ(fileReady), files.DeletedAt.IS_NULL())))
	expired := pg.EXISTS(pg.SELECT(pg.Int32(1)).FROM(files).
		WHERE(pg.AND(files.BlobID.EQ(blobID), files.PurgeAfter.IS_NOT_NULL(), files.PurgeAfter.LT_EQ(pg.TimestampzT(now)))))
	tracked := pg.EXISTS(pg.SELECT(pg.Int32(1)).FROM(jobObjects).WHERE(jobObjects.ObjectKey.EQ(key)))
	stmt := pg.WITH(keyspace, source)(pg.SELECT(key, blobID.IS_NOT_NULL().OR(tracked), held.OR(tracked), expected,
		since.IS_NOT_NULL().OR(pg.NOT(held).AND(expired))).FROM(keyspace.LEFT_JOIN(source, key.EQ(sourceKey))))
	rows, err := query(ctx, db, stmt)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make(map[string]repair.Metadata, len(keys))
	for rows.Next() {
		var value repair.Metadata
		var name string
		if err := rows.Scan(&name, &value.Known, &value.Used, &value.Expected, &value.Retired); err != nil {
			return nil, err
		}
		if _, duplicate := result[name]; duplicate {
			return nil, repair.ErrUnsafe
		}
		result[name] = value
	}

	return result, rows.Err()
}

func (r *Postgres) RepairKeys(ctx context.Context, prefix, after string, limit int) ([]string, error) {
	if limit < 1 || limit > repair.BatchSize || (prefix != originalInventoryPrefix && prefix != variantRepairPrefix && prefix != domain.PublicVariantPrefix) {
		return nil, repair.ErrUnsafe
	}
	from := max(prefix, after)
	upper := prefix[:len(prefix)-1] + "0"
	var stmt pg.Statement
	if prefix == originalInventoryPrefix {
		stmt = pg.SELECT(blobs.ObjectKey).FROM(blobs).WHERE(inventoryBounds(inventoryKey(blobs.ObjectKey), from, upper)).
			ORDER_BY(inventoryKey(blobs.ObjectKey).ASC()).LIMIT(int64(limit))
	} else {
		stmt = pg.SELECT(variants.ObjectKey).FROM(variants).WHERE(inventoryBounds(inventoryKey(variants.ObjectKey), from, upper)).
			ORDER_BY(inventoryKey(variants.ObjectKey).ASC()).LIMIT(int64(limit))
	}
	rows, err := query(ctx, r.pool, stmt)
	if err != nil {
		return nil, err
	}

	return pgx.CollectRows(rows, pgx.RowTo[string])
}
