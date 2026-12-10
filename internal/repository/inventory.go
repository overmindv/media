package repository

import (
	"context"
	"fmt"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/overmindv/media/internal/domain"
	"github.com/overmindv/media/internal/inventory"
)

const (
	originalInventoryPrefix = "originals/"
	uploadInventoryPrefix   = "uploads/"
)

func inventoryKey(column pg.ColumnString) pg.StringExpression {
	return pg.StringExp(pg.CustomExpression(column, pg.Token(`COLLATE "C"`)))
}

func inventoryBounds(key pg.StringExpression, after, upper string) pg.BoolExpression {
	return key.GT(pg.Text(after)).AND(key.LT(pg.Text(upper)))
}

func inventoryDeliveryStatement(prefix, after, upper string, size int) pg.Statement {
	limit := pg.Int(int64(size))
	originalKey := inventoryKey(blobs.ObjectKey)
	page := pg.SELECT(originalKey, blobs.ID, blobs.CreatedAt, blobs.CleanedAt).FROM(blobs).
		WHERE(inventoryBounds(originalKey, after, upper)).ORDER_BY(originalKey.ASC()).FETCH_FIRST(limit).ROWS_ONLY()
	if prefix != originalInventoryPrefix {
		variantKey := inventoryKey(variants.ObjectKey)
		page = pg.SELECT(variantKey, variants.BlobID, variants.CreatedAt, blobs.CleanedAt).
			FROM(variants.INNER_JOIN(blobs, blobs.ID.EQ(variants.BlobID))).
			WHERE(inventoryBounds(variantKey, after, upper)).ORDER_BY(variantKey.ASC()).FETCH_FIRST(limit).ROWS_ONLY()
	}
	key, blobID := pg.StringColumn("key"), pg.StringColumn("blob_id")
	createdAt, cleanedAt := pg.TimestampzColumn("created_at"), pg.TimestampzColumn("cleaned_at")
	canonical := pg.CTE("canonical", key, blobID, createdAt, cleanedAt).AS(page)

	objectKey, stagedKey := inventoryKey(jobObjects.ObjectKey), pg.StringColumn("key")
	staged := pg.CTE("staged", stagedKey).AS(pg.SELECT(objectKey).FROM(jobObjects).
		WHERE(inventoryBounds(objectKey, after, upper)).ORDER_BY(objectKey.ASC()).FETCH_FIRST(limit).ROWS_ONLY())

	ready := pg.EXISTS(pg.SELECT(pg.Int32(1)).FROM(files).
		WHERE(pg.AND(files.BlobID.EQ(blobID), files.DeletedAt.IS_NULL(), files.Status.EQ(fileReady))))
	entryKey, expected, cleaned := pg.StringColumn("key"), pg.TimestampzColumn("expected_since"), pg.TimestampzColumn("cleaned_at")
	candidates := pg.CTE("candidates", entryKey, expected, cleaned).AS(
		pg.SELECT(key, pg.CASE().WHEN(ready).THEN(createdAt), cleanedAt).FROM(canonical).
			UNION_ALL(pg.SELECT(stagedKey, pg.NULL, pg.NULL).FROM(staged)))

	return pg.WITH(canonical, staged, candidates)(pg.SELECT(entryKey, pg.MIN(expected), pg.MAX(cleaned)).
		FROM(candidates).GROUP_BY(entryKey).ORDER_BY(entryKey.ASC()).FETCH_FIRST(limit).ROWS_ONLY())
}

func inventoryUploadStatement(bucket, after, upper string, size int) pg.Statement {
	key := inventoryKey(sessions.ObjectKey)
	objectKey, fileID := pg.StringColumn("key"), pg.StringColumn(fileIDField)
	completed, cleaned := pg.TimestampzColumn("completed_at"), pg.TimestampzColumn("cleaned_at")
	candidates := pg.CTE("candidates", objectKey, fileID, completed, cleaned).AS(
		pg.SELECT(key, sessions.FileID, sessions.CompletedAt, sessions.CleanedAt).FROM(sessions).
			WHERE(sessions.Bucket.EQ(pg.Text(bucket)).AND(inventoryBounds(key, after, upper))).
			ORDER_BY(key.ASC()).FETCH_FIRST(pg.Int(int64(size))).ROWS_ONLY())
	expected := pg.CASE().WHEN(files.Status.IN(fileQuarantined, fileProcessing).AND(files.DeletedAt.IS_NULL())).THEN(completed)

	return pg.WITH(candidates)(pg.SELECT(objectKey, expected, cleaned).
		FROM(candidates.INNER_JOIN(files, files.ID.EQ(fileID))).ORDER_BY(objectKey.ASC()))
}

func InventoryPages(tx pgx.Tx, bucket, prefix string) (inventory.Page, error) {
	switch prefix {
	case originalInventoryPrefix, "variants/", domain.PublicVariantPrefix, uploadInventoryPrefix:
	default:
		return nil, fmt.Errorf("unsupported inventory prefix")
	}
	upper := prefix[:len(prefix)-1] + "0"

	return func(ctx context.Context, after string, size int) ([]inventory.Entry, bool, error) {
		var stmt pg.Statement
		if prefix == uploadInventoryPrefix {
			stmt = inventoryUploadStatement(bucket, after, upper, size)
		} else {
			stmt = inventoryDeliveryStatement(prefix, after, upper, size)
		}
		rows, err := query(ctx, tx, firstCTEMaterialized{stmt})
		if err != nil {
			return nil, false, err
		}
		entries, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (inventory.Entry, error) {
			var entry inventory.Entry
			var expected, cleaned *time.Time
			scanErr := row.Scan(&entry.Key, &expected, &cleaned)
			if expected != nil {
				entry.ExpectedSince = *expected
			}
			if cleaned != nil {
				entry.CleanedAt = *cleaned
			}

			return entry, scanErr
		})

		return entries, len(entries) == size, err
	}, nil
}
