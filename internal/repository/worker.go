package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/overmindv/media/internal/apperror"
	"github.com/overmindv/media/internal/domain"
)

// ScheduleOrphanAvatars переводит непривязанные готовые аватары в отложенный GC.
func (r *Postgres) ScheduleOrphanAvatars(ctx context.Context, orphanAge, retention time.Duration) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("начать orphan cleanup transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	age := pg.CAST(pg.Text(orphanAge.String())).AS_INTERVAL()
	eligible := pg.SELECT(files.ID).FROM(files).
		WHERE(pg.AND(files.Purpose.EQ(avatar), files.Status.EQ(fileReady), files.DeletedAt.IS_NULL(),
			files.UpdatedAt.LT(pg.NOW().SUB(age)), pg.NOT(activeBinding(files.ID)))).
		ORDER_BY(files.UpdatedAt.ASC()).LIMIT(20).FOR(pg.UPDATE().SKIP_LOCKED())
	rows, err := query(ctx, tx, eligible)
	if err != nil {
		return fmt.Errorf("выбрать orphan avatars: %w", err)
	}
	defer rows.Close()
	ids := make([]string, 0)
	for rows.Next() {
		var id string
		if scanErr := rows.Scan(&id); scanErr != nil {
			return fmt.Errorf("прочитать orphan avatar: %w", scanErr)
		}
		ids = append(ids, id)
	}
	if rowsErr := rows.Err(); rowsErr != nil {
		return fmt.Errorf("обойти orphan avatars: %w", rowsErr)
	}
	rows.Close()
	if len(ids) > 0 {
		if lockErr := lockQuotaBatch(ctx, tx, ids); lockErr != nil {
			return lockErr
		}
		// После блокировки файлов следующий запрос увидит недавно добавленные привязки.
		removedID, purgeAfter := pg.StringColumn("id"), pg.TimestampzColumn("purge_after")
		retain := pg.CAST(pg.Text(retention.String())).AS_INTERVAL()
		removed := pg.CTE("removed", removedID, purgeAfter).AS(
			files.UPDATE(files.Status, files.DeletedAt, files.PurgeAfter, files.UpdatedAt).
				SET(fileDeleted, pg.NOW(), pg.NOW().ADD(retain), pg.NOW()).
				WHERE(files.ID.EQ(pg.ANY(uuidArray(ids))).AND(pg.NOT(activeBinding(files.ID)))).
				RETURNING(files.ID, files.PurgeAfter))
		purge := jobs.INSERT(jobs.ID, jobs.FileID, jobs.Kind, jobs.AvailableAt).
			QUERY(pg.SELECT(randomUUID, removedID, purgeJob, purgeAfter).FROM(removed))
		_, err = exec(ctx, tx, pg.WITH(removed)(purge))
		if err != nil {
			return fmt.Errorf("создать orphan purge job: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("зафиксировать orphan cleanup: %w", err)
	}

	return nil
}

func (r *Postgres) MarkProcessing(ctx context.Context, job domain.Job) error {
	if err := r.guardDeletionSync(); err != nil {
		return err
	}

	return pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		if err := lockJob(ctx, tx, job); err != nil {
			return err
		}
		stmt := files.UPDATE(files.Status, files.UpdatedAt).SET(fileProcessing, pg.NOW()).
			WHERE(pg.AND(files.ID.EQ(uuidParam(job.FileID)), files.DeletedAt.IS_NULL(),
				files.Status.IN(fileQuarantined, fileProcessing)))
		tag, err := exec(ctx, tx, stmt)
		if err == nil && tag.RowsAffected() != 1 {
			return ErrScanCancelled
		}

		return err
	})
}

// LinkCleanBlob создаёт или переиспользует чистый blob и связывает его с файлом.
func (r *Postgres) LinkCleanBlob(ctx context.Context, job domain.Job, file domain.File, detectedType, objectKey string, scanVerified bool) (domain.Blob, bool, error) {
	if err := r.guardDeletionSync(); err != nil {
		return domain.Blob{}, false, err
	}
	if file.ID != job.FileID {
		return domain.Blob{}, false, ErrScanCancelled
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return domain.Blob{}, false, fmt.Errorf("начать blob transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if lockErr := lockJob(ctx, tx, job); lockErr != nil {
		return domain.Blob{}, false, lockErr
	}
	if guardErr := guardObjectKey(ctx, tx, objectKey); guardErr != nil {
		return domain.Blob{}, false, guardErr
	}
	var locked int
	processing := pg.AND(files.ID.EQ(uuidParam(job.FileID)), files.Status.EQ(fileProcessing), files.DeletedAt.IS_NULL())
	lock := pg.SELECT(pg.Int32(1)).FROM(files).WHERE(processing).FOR(pg.UPDATE())
	err = queryRow(ctx, tx, lock).Scan(&locked)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Blob{}, false, ErrScanCancelled
	}
	if err != nil {
		return domain.Blob{}, false, err
	}
	blob := domain.Blob{
		ID:                  uuid.NewString(),
		ChecksumSHA256:      file.ChecksumSHA256,
		SizeBytes:           file.SizeBytes,
		Visibility:          file.Visibility,
		DetectedContentType: detectedType,
		ObjectKey:           objectKey,
	}
	activeClean := blobs.DeletedAt.IS_NULL().AND(blobs.ScanStatus.EQ(cleanScan))
	insert := blobs.INSERT(blobs.ID, blobs.ChecksumSha256, blobs.SizeBytes, blobs.Visibility,
		blobs.DetectedContentType, blobs.ObjectKey, blobs.ScanStatus, blobs.ScanVerified).
		VALUES(blob.ID, blob.ChecksumSHA256, blob.SizeBytes, blob.Visibility, blob.DetectedContentType, blob.ObjectKey,
			cleanScan, scanVerified).
		ON_CONFLICT(blobs.ChecksumSha256, blobs.SizeBytes, blobs.Visibility, blobs.ScanVerified).
		WHERE(activeClean).DO_NOTHING()
	command, err := exec(ctx, tx, insert)
	if err != nil {
		return domain.Blob{}, false, fmt.Errorf("вставить clean blob: %w", err)
	}
	deduplicated := command.RowsAffected() == 0
	if deduplicated {
		reused := pg.SELECT(blobs.ID, blobs.ChecksumSha256, blobs.SizeBytes, blobs.Visibility, blobs.DetectedContentType, blobs.ObjectKey).
			FROM(blobs).WHERE(pg.AND(blobs.ChecksumSha256.EQ(pg.Text(file.ChecksumSHA256)), blobs.SizeBytes.EQ(pg.Int64(file.SizeBytes)),
			blobs.Visibility.EQ(pg.Text(string(file.Visibility))), blobs.ScanVerified.EQ(pg.Bool(scanVerified)), activeClean)).
			FOR(pg.UPDATE())
		err = queryRow(ctx, tx, reused).Scan(&blob.ID, &blob.ChecksumSHA256, &blob.SizeBytes, &blob.Visibility, &blob.DetectedContentType, &blob.ObjectKey)
		if err != nil {
			return domain.Blob{}, false, fmt.Errorf("получить deduplicated blob: %w", err)
		}
	}
	link := files.UPDATE(files.BlobID, files.DetectedContentType, files.UpdatedAt).
		SET(uuidParam(blob.ID), pg.Text(detectedType), pg.NOW()).WHERE(processing)
	tag, err := exec(ctx, tx, link)
	if err != nil {
		return domain.Blob{}, false, fmt.Errorf("связать файл с blob: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return domain.Blob{}, false, ErrScanCancelled
	}
	if !deduplicated {
		if err := untrackObject(ctx, tx, job, objectKey); err != nil {
			return domain.Blob{}, false, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.Blob{}, false, fmt.Errorf("зафиксировать blob transaction: %w", err)
	}

	return blob, deduplicated, nil
}

func (r *Postgres) VariantNames(ctx context.Context, blobID, prefix string) (map[string]bool, error) {
	stmt := pg.SELECT(variants.Name).FROM(variants).
		WHERE(pg.AND(variants.BlobID.EQ(uuidParam(blobID)), variants.Format.EQ(webp), startsWith(variants.ObjectKey, prefix)))
	rows, err := query(ctx, r.pool, stmt)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	names := make(map[string]bool)
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		names[name] = true
	}

	return names, rows.Err()
}

// SaveVariants атомарно сохраняет варианты, готовит файл и завершает job.
func (r *Postgres) SaveVariants(ctx context.Context, job domain.Job, variantPrefix string, readyVariants []domain.Variant) error {
	if err := r.guardDeletionSync(); err != nil {
		return err
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("начать variants transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if lockErr := lockJob(ctx, tx, job); lockErr != nil {
		return lockErr
	}
	ready := files.UPDATE(files.Status, files.FailureCode, files.UpdatedAt).SET(fileReady, pg.Text(""), pg.NOW()).
		WHERE(pg.AND(files.ID.EQ(uuidParam(job.FileID)), files.Status.EQ(fileProcessing), files.DeletedAt.IS_NULL()))
	tag, err := exec(ctx, tx, ready)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrScanCancelled
	}
	for _, variant := range readyVariants {
		excluded := variants.EXCLUDED
		stmt := variants.INSERT(variants.ID, variants.BlobID, variants.Name, variants.Format, variants.Width, variants.Height,
			variants.SizeBytes, variants.ChecksumSha256, variants.ObjectKey, variants.CreatedAt).
			VALUES(variant.ID, variant.BlobID, variant.Name, variant.Format, variant.Width, variant.Height,
				variant.SizeBytes, variant.ChecksumSHA256, variant.ObjectKey, variant.CreatedAt).
			ON_CONFLICT(variants.BlobID, variants.Name).
			DO_UPDATE(pg.SET(variants.Width.SET(excluded.Width), variants.Height.SET(excluded.Height),
				variants.Format.SET(excluded.Format), variants.SizeBytes.SET(excluded.SizeBytes),
				variants.ChecksumSha256.SET(excluded.ChecksumSha256), variants.ObjectKey.SET(excluded.ObjectKey)).
				WHERE(pg.NOT(startsWith(variants.ObjectKey, variantPrefix))))
		saved, saveErr := exec(ctx, tx, stmt)
		if saveErr != nil {
			return fmt.Errorf("сохранить variant %s: %w", variant.Name, saveErr)
		}
		if saved.RowsAffected() == 1 {
			if untrackErr := untrackObject(ctx, tx, job, variant.ObjectKey); untrackErr != nil {
				return untrackErr
			}
		}
	}
	if finishErr := finishJob(ctx, tx, job); finishErr != nil {
		return finishErr
	}
	payload, err := json.Marshal(map[string]string{fileIDField: job.FileID})
	if err != nil {
		return fmt.Errorf("сериализовать ready event: %w", err)
	}
	_, err = exec(ctx, tx, fileEvent(job.FileID, "file.ready", pg.Json(payload)))
	if err != nil {
		return fmt.Errorf("создать ready event: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("зафиксировать variants transaction: %w", err)
	}

	return nil
}

// RejectFile фиксирует безопасный failure code и завершает job без публикации внутренних деталей.
func (r *Postgres) RejectFile(ctx context.Context, job domain.Job, failureCode string) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("начать reject transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if lockErr := lockJob(ctx, tx, job); lockErr != nil {
		return lockErr
	}
	reject := files.UPDATE(files.Status, files.FailureCode, files.UpdatedAt).SET(fileRejected, pg.Text(failureCode), pg.NOW()).
		WHERE(pg.AND(files.ID.EQ(uuidParam(job.FileID)), files.DeletedAt.IS_NULL(),
			files.Status.IN(fileQuarantined, fileProcessing)))
	tag, err := exec(ctx, tx, reject)
	if err != nil {
		return fmt.Errorf("отклонить файл: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return ErrScanCancelled
	}
	if finishErr := finishJob(ctx, tx, job); finishErr != nil {
		return finishErr
	}
	payload, err := json.Marshal(map[string]string{fileIDField: job.FileID, "code": failureCode})
	if err != nil {
		return fmt.Errorf("сериализовать rejected event: %w", err)
	}
	_, err = exec(ctx, tx, fileEvent(job.FileID, "file.rejected", pg.Json(payload)))
	if err != nil {
		return fmt.Errorf("создать rejected event: %w", err)
	}

	return tx.Commit(ctx)
}

// RetryJob возвращает временно упавший job в очередь с ограниченным exponential backoff.
func (r *Postgres) RetryJob(ctx context.Context, job domain.Job, processingErr error) error {
	message := processingErr.Error()
	if len(message) > 1000 {
		message = message[:1000]
	}
	delay := time.Duration(1<<min(job.Attempts, 8)) * time.Second
	var retried bool
	fileID, kind, status := pg.StringColumn(fileIDField), pg.StringColumn("kind"), pg.StringColumn("status")
	rejectedID := pg.StringColumn("id")
	nextStatus := pg.CASE().WHEN(jobs.Attempts.GT_EQ(pg.Int32(10)).AND(jobs.Kind.NOT_EQ(uploadCleanup))).
		THEN(jobFailed).ELSE(jobPending)
	updated := pg.CTE("updated", fileID, kind, status).AS(
		jobs.UPDATE(jobs.Status, jobs.AvailableAt, jobs.LastError, jobs.LockedAt, jobs.LeaseToken, jobs.LeaseUntil, jobs.UpdatedAt).
			SET(nextStatus, pg.TimestampzT(time.Now().Add(delay)), pg.Text(message), pg.NULL, pg.NULL, pg.NULL, pg.NOW()).
			WHERE(runningLease(job)).RETURNING(jobs.FileID, jobs.Kind, jobs.Status))
	code := pg.Text(apperror.ProcessingFailed)
	rejected := pg.CTE("rejected", rejectedID).AS(files.UPDATE(files.Status, files.FailureCode, files.UpdatedAt).
		SET(fileRejected, code, pg.NOW()).FROM(updated).
		WHERE(pg.AND(files.ID.EQ(fileID), kind.EQ(scanJob), status.EQ(jobFailed), files.DeletedAt.IS_NULL(),
			files.Status.IN(fileQuarantined, fileProcessing))).RETURNING(files.ID))
	events := pg.CTE("events").AS(rejectedEvent(rejected, rejectedID, code))
	stmt := pg.WITH(updated, rejected, events)(pg.SELECT(pg.EXISTS(pg.SELECT(pg.Int32(1)).FROM(updated))))
	err := queryRow(ctx, r.pool, stmt).Scan(&retried)
	if err != nil {
		return fmt.Errorf("вернуть media job в очередь: %w", err)
	}
	if !retried {
		return ErrLeaseLost
	}

	return nil
}

func (r *Postgres) RetryScanJob(ctx context.Context, job domain.Job) error {
	delay := time.Duration(1<<min(job.Attempts, 8)) * time.Second
	var retried bool
	fileID := pg.StringColumn(fileIDField)
	retry := pg.CTE("retried", fileID).AS(
		jobs.UPDATE(jobs.Status, jobs.AvailableAt, jobs.LastError, jobs.LockedAt, jobs.LeaseToken, jobs.LeaseUntil, jobs.UpdatedAt).
			SET(jobPending, pg.TimestampzT(time.Now().Add(delay)), pg.Text("scan_unavailable"), pg.NULL, pg.NULL, pg.NULL, pg.NOW()).
			WHERE(runningLease(job).AND(jobs.Kind.EQ(scanJob))).RETURNING(jobs.FileID))
	reset := pg.CTE("reset").AS(files.UPDATE(files.Status, files.UpdatedAt).SET(fileQuarantined, pg.NOW()).
		WHERE(files.ID.IN(pg.SELECT(fileID).FROM(retry)).AND(files.Status.EQ(fileProcessing))))
	stmt := pg.WITH(retry, reset)(pg.SELECT(pg.EXISTS(pg.SELECT(pg.Int32(1)).FROM(retry))))
	err := queryRow(ctx, r.pool, stmt).Scan(&retried)
	if err != nil {
		return fmt.Errorf("reschedule scan job: %w", err)
	}
	if !retried {
		return ErrLeaseLost
	}

	return nil
}

func (r *Postgres) ScanBacklog(ctx context.Context) (int64, error) {
	var count int64
	stmt := pg.SELECT(pg.COUNT(pg.STAR)).FROM(jobs).
		WHERE(jobs.Kind.EQ(scanJob).AND(jobs.Status.IN(jobPending, jobRunning)))
	err := queryRow(ctx, r.pool, stmt).Scan(&count)

	return count, err
}

// PreparePurge исключает blob из дедупликации перед выдачей ключей для удаления из S3.
func (r *Postgres) PreparePurge(ctx context.Context, job domain.Job) ([]string, error) {
	var keys []string
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		if err := lockJob(ctx, tx, job); err != nil {
			return err
		}
		var blobID *string
		due := pg.SELECT(files.BlobID).FROM(files).
			WHERE(pg.AND(files.ID.EQ(uuidParam(job.FileID)), files.DeletedAt.IS_NOT_NULL(), files.PurgeAfter.LT_EQ(statementTime))).
			FOR(pg.UPDATE())
		err := queryRow(ctx, tx, due).Scan(&blobID)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil || blobID == nil {
			return err
		}
		id := uuidParam(*blobID)
		var locked int
		lockBlob := pg.SELECT(pg.Int32(1)).FROM(blobs).WHERE(blobs.ID.EQ(id)).FOR(pg.UPDATE())
		if lockErr := queryRow(ctx, tx, lockBlob).Scan(&locked); lockErr != nil {
			return lockErr
		}
		activeUpload := pg.EXISTS(pg.SELECT(pg.Int32(1)).FROM(sessions).
			WHERE(pg.AND(sessions.FileID.EQ(files.ID), sessions.CompletedAt.IS_NULL(), sessions.ExpiresAt.GT(statementTime))))
		held := pg.EXISTS(pg.SELECT(pg.Int32(1)).FROM(files).
			WHERE(files.BlobID.EQ(id).AND(pg.OR(files.DeletedAt.IS_NULL(), files.PurgeAfter.GT(statementTime),
				activeBinding(files.ID), activeUpload))))
		retire := blobs.UPDATE(blobs.DeletedAt, blobs.UpdatedAt).
			SET(pg.COALESCE(blobs.DeletedAt, statementTime), pg.NOW()).WHERE(blobs.ID.EQ(id).AND(pg.NOT(held)))
		tag, err := exec(ctx, tx, retire)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		objects := pg.SELECT(blobs.ObjectKey).FROM(blobs).WHERE(blobs.ID.EQ(id)).
			UNION_ALL(pg.SELECT(variants.ObjectKey).FROM(variants).WHERE(variants.BlobID.EQ(id)))
		rows, err := query(ctx, tx, objects)
		if err != nil {
			return err
		}
		keys, err = pgx.CollectRows(rows, pgx.RowTo[string])

		return err
	})
	if err != nil {
		return nil, fmt.Errorf("prepare media purge: %w", err)
	}

	return keys, nil
}
