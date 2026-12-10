package repository

import (
	"context"
	"errors"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/overmindv/media/internal/apperror"
	"github.com/overmindv/media/internal/domain"
)

const cleanupBatch = 20

func (r *Postgres) ScheduleUploadCleanup(ctx context.Context, cutoff time.Time) error {
	return pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		failedScan := pg.EXISTS(pg.SELECT(pg.Int32(1)).FROM(jobs).
			WHERE(pg.AND(jobs.FileID.EQ(files.ID), jobs.Kind.EQ(scanJob), jobs.Status.EQ(jobFailed))))
		fileEligible := pg.OR(files.Status.IN(filePending, fileReady, fileRejected, fileDeleted),
			files.Status.IN(fileQuarantined, fileProcessing).AND(failedScan))
		eligible := pg.AND(sessions.CleanupQueuedAt.IS_NULL(), uploadCleanupAllowed())
		candidates := pg.SELECT(sessions.FileID).FROM(sessions.INNER_JOIN(files, files.ID.EQ(sessions.FileID))).
			WHERE(pg.AND(eligible, sessions.ExpiresAt.LT_EQ(pg.TimestampzT(cutoff)), fileEligible)).
			ORDER_BY(sessions.ExpiresAt.ASC(), sessions.FileID.ASC()).LIMIT(cleanupBatch).
			FOR(pg.UPDATE().OF(files).SKIP_LOCKED())
		rows, err := query(ctx, tx, candidates)
		if err != nil {
			return err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil || len(ids) == 0 {
			return err
		}
		if lockErr := lockQuotaBatch(ctx, tx, ids); lockErr != nil {
			return lockErr
		}
		expiredFileID := pg.StringColumn(fileIDField)
		expired := pg.CTE("expired", expiredFileID).AS(sessions.UPDATE(sessions.CleanupQueuedAt).SET(statementTime).
			FROM(files).WHERE(pg.AND(sessions.FileID.EQ(files.ID), files.ID.EQ(pg.ANY(uuidArray(ids))), eligible)).
			RETURNING(sessions.FileID))
		rejectedID, rejectedCode := pg.StringColumn("id"), pg.StringColumn("failure_code")
		code := pg.CASE().WHEN(files.Status.EQ(filePending)).THEN(pg.Text(apperror.UploadExpired)).
			ELSE(pg.Text(apperror.ProcessingFailed))
		rejected := pg.CTE("rejected", rejectedID, rejectedCode).AS(
			files.UPDATE(files.Status, files.FailureCode, files.BlobID, files.UpdatedAt).
				SET(fileRejected, code, pg.NULL, pg.NOW()).FROM(expired).
				WHERE(files.ID.EQ(expiredFileID).AND(files.Status.IN(filePending, fileQuarantined, fileProcessing))).
				RETURNING(files.ID, files.FailureCode))
		detached := pg.CTE("detached").AS(files.UPDATE(files.BlobID, files.UpdatedAt).SET(pg.NULL, pg.NOW()).
			FROM(expired).WHERE(pg.AND(files.ID.EQ(expiredFileID), files.Status.EQ(fileRejected), files.BlobID.IS_NOT_NULL())))
		events := pg.CTE("events").AS(rejectedEvent(rejected, rejectedID, rejectedCode))
		cleanup := jobs.INSERT(jobs.ID, jobs.FileID, jobs.Kind).
			QUERY(pg.SELECT(randomUUID, expiredFileID, uploadCleanup).FROM(expired))
		_, err = exec(ctx, tx, pg.WITH(expired, rejected, detached, events)(cleanup))

		return err
	})
}

func (r *Postgres) PrepareUploadCleanup(ctx context.Context, job domain.Job) (domain.UploadSession, error) {
	var session domain.UploadSession
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		if err := lockJob(ctx, tx, job); err != nil {
			return err
		}
		stmt := selectUploadSession().FROM(sessions.INNER_JOIN(files, files.ID.EQ(sessions.FileID))).
			WHERE(pg.AND(sessions.FileID.EQ(uuidParam(job.FileID)), sessions.CleanupQueuedAt.IS_NOT_NULL(),
				sessions.CleanedAt.IS_NULL(), files.Status.IN(fileReady, fileRejected, fileDeleted)))
		var err error
		session, err = scanUploadSession(queryRow(ctx, tx, stmt))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}

		return err
	})

	return session, err
}

func (r *Postgres) CompleteUploadCleanup(ctx context.Context, job domain.Job) error {
	return pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		if err := lockJob(ctx, tx, job); err != nil {
			return err
		}
		complete := sessions.UPDATE(sessions.CleanedAt).SET(pg.COALESCE(sessions.CleanedAt, statementTime)).
			WHERE(sessions.FileID.EQ(uuidParam(job.FileID)).AND(sessions.CleanupQueuedAt.IS_NOT_NULL()))
		if _, err := exec(ctx, tx, complete); err != nil {
			return err
		}

		return finishJob(ctx, tx, job)
	})
}

func uploadCleanupAllowed() pg.BoolExpression {
	active := pg.EXISTS(pg.SELECT(pg.Int32(1)).FROM(jobs).
		WHERE(pg.AND(jobs.FileID.EQ(files.ID), jobs.Kind.EQ(scanJob), jobs.Status.IN(jobPending, jobRunning))))

	return pg.NOT(active).AND(files.Status.EQ(fileReady).OR(pg.NOT(activeBinding(files.ID))))
}

func (r *Postgres) StagedCleanupTargets(ctx context.Context, cutoff time.Time) ([]string, error) {
	var targets []string
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		before := pg.TimestampzT(cutoff)
		source := jobObjects.INNER_JOIN(jobs, jobs.ID.EQ(jobObjects.JobID))
		original := pg.EXISTS(pg.SELECT(pg.Int32(1)).FROM(blobs).WHERE(blobs.ObjectKey.EQ(jobObjects.ObjectKey)))
		variant := pg.EXISTS(pg.SELECT(pg.Int32(1)).FROM(variants).WHERE(variants.ObjectKey.EQ(jobObjects.ObjectKey)))
		eligible := pg.AND(jobObjects.CreatedAt.LT_EQ(before), jobs.UpdatedAt.LT_EQ(before),
			pg.OR(jobs.Status.NOT_EQ(jobRunning), jobs.LeaseToken.NOT_EQ(jobObjects.LeaseToken), jobs.LeaseUntil.LT_EQ(before)),
			pg.NOT(original), pg.NOT(variant))
		locked := pg.SELECT(jobObjects.ObjectKey).FROM(source).WHERE(eligible).
			ORDER_BY(jobObjects.CreatedAt.ASC(), jobObjects.ObjectKey.ASC()).LIMIT(cleanupBatch).
			FOR(pg.UPDATE().OF(jobs).SKIP_LOCKED())
		rows, err := query(ctx, tx, locked)
		if err != nil {
			return err
		}
		keys, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil || len(keys) == 0 {
			return err
		}
		// После блокировки задания повторно проверяем, не закреплён ли ключ.
		recheck := pg.SELECT(jobObjects.ObjectKey).FROM(source).
			WHERE(eligible.AND(jobObjects.ObjectKey.EQ(pg.ANY(textArray(keys)))))
		rows, err = query(ctx, tx, recheck)
		if err != nil {
			return err
		}
		targets, err = pgx.CollectRows(rows, pgx.RowTo[string])

		return err
	})

	return targets, err
}

func (r *Postgres) CompleteStagedCleanup(ctx context.Context, key string) error {
	stmt := jobObjects.DELETE().WHERE(jobObjects.ObjectKey.EQ(pg.Text(key)))
	_, err := exec(ctx, r.pool, stmt)

	return err
}

type BlobCleanup struct {
	ID   string
	Keys []string
}

func (r *Postgres) UnboundCleanupTargets(ctx context.Context, cutoff time.Time) ([]BlobCleanup, error) {
	var targets []BlobCleanup
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		unbound := pg.NOT(pg.EXISTS(pg.SELECT(pg.Int32(1)).FROM(files).WHERE(files.BlobID.EQ(blobs.ID))))
		candidates := pg.SELECT(blobs.ID).FROM(blobs).
			WHERE(pg.AND(blobs.CleanedAt.IS_NULL(), blobs.CreatedAt.LT_EQ(pg.TimestampzT(cutoff)), unbound)).
			ORDER_BY(blobs.CreatedAt.ASC(), blobs.ID.ASC()).LIMIT(cleanupBatch).FOR(pg.UPDATE().OF(blobs).SKIP_LOCKED())
		rows, err := query(ctx, tx, candidates)
		if err != nil {
			return err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil || len(ids) == 0 {
			return err
		}
		retiredID, originalKey := pg.StringColumn("id"), pg.StringColumn("object_key")
		retired := pg.CTE("retired", retiredID, originalKey).AS(blobs.UPDATE(blobs.DeletedAt).
			SET(pg.COALESCE(blobs.DeletedAt, statementTime)).
			WHERE(blobs.ID.EQ(pg.ANY(uuidArray(ids))).AND(unbound)).RETURNING(blobs.ID, blobs.ObjectKey))
		keys := pg.SELECT(originalKey).
			UNION_ALL(pg.SELECT(variants.ObjectKey).FROM(variants).WHERE(variants.BlobID.EQ(retiredID)))
		array := pg.CustomExpression(pg.Token("ARRAY"), pg.Token("("), keys, pg.Token(")"))
		rows, err = query(ctx, tx, pg.WITH(retired)(pg.SELECT(retiredID, array).FROM(retired)))
		if err != nil {
			return err
		}
		targets, err = pgx.CollectRows(rows, pgx.RowToStructByPos[BlobCleanup])

		return err
	})

	return targets, err
}

func (r *Postgres) CompleteUnboundCleanup(ctx context.Context, blobID string) error {
	stmt := blobs.UPDATE(blobs.CleanedAt).SET(statementTime).
		WHERE(blobs.ID.EQ(uuidParam(blobID)).AND(blobs.DeletedAt.IS_NOT_NULL()))
	_, err := exec(ctx, r.pool, stmt)

	return err
}
