package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/overmindv/media/internal/domain"
)

const JobLease = 2 * time.Minute

var ErrLeaseLost = errors.New("media job lease lost")
var ErrScanCancelled = errors.New("media file no longer needs processing")

func claimJobStatement(allowCleanup bool) pg.Statement {
	pendingID, pendingDue := pg.StringColumn("id"), pg.TimestampzColumn("due_at")
	expiredID, expiredDue := pg.StringColumn("id"), pg.TimestampzColumn("due_at")
	candidateID, candidateDue := pg.StringColumn("id"), pg.TimestampzColumn("due_at")
	selectedID := pg.StringColumn("id")
	allowed := pg.Bool(allowCleanup).OR(jobs.Kind.NOT_EQ(uploadCleanup))
	pending := pg.CTE("pending", pendingID, pendingDue).AS(pg.SELECT(jobs.ID, jobs.AvailableAt).FROM(jobs).
		WHERE(pg.AND(jobs.Status.EQ(jobPending), jobs.AvailableAt.LT_EQ(statementTime), allowed)).
		ORDER_BY(jobs.AvailableAt.ASC(), jobs.CreatedAt.ASC()).LIMIT(1).FOR(pg.UPDATE().SKIP_LOCKED()))
	expired := pg.CTE("expired", expiredID, expiredDue).AS(pg.SELECT(jobs.ID, jobs.LeaseUntil).FROM(jobs).
		WHERE(pg.AND(jobs.Status.EQ(jobRunning), jobs.LeaseUntil.LT_EQ(statementTime), allowed)).
		ORDER_BY(jobs.LeaseUntil.ASC(), jobs.ID.ASC()).LIMIT(1).FOR(pg.UPDATE().SKIP_LOCKED()))
	candidates := pg.CTE("candidates", candidateID, candidateDue).AS(pg.SELECT(pendingID, pendingDue).FROM(pending).
		UNION_ALL(pg.SELECT(expiredID, expiredDue).FROM(expired)))
	selected := pg.CTE("candidate", selectedID).AS(pg.SELECT(candidateID).FROM(candidates).
		ORDER_BY(candidateDue.ASC(), candidateID.ASC()).LIMIT(1))
	claim := jobs.UPDATE(jobs.Status, jobs.LockedAt, jobs.UpdatedAt, jobs.Attempts, jobs.LeaseToken, jobs.LeaseUntil).
		SET(jobRunning, statementTime, statementTime, jobs.Attempts.ADD(pg.Int32(1)), randomUUID, leaseDeadline()).
		FROM(selected).WHERE(jobs.ID.EQ(selectedID)).
		RETURNING(jobs.ID, jobs.FileID, jobs.Kind, jobs.Attempts, jobs.LeaseToken)

	return pg.WITH(pending, expired, candidates, selected)(claim)
}

func leaseDeadline() pg.TimestampzExpression {
	interval := pg.IntervalExp(pg.Raw("make_interval(secs => #seconds)", pg.RawArgs{
		secondsIntervalParameter: JobLease.Seconds(),
	}))

	return statementTime.ADD(interval)
}

func runningLease(job domain.Job) pg.BoolExpression {
	return pg.AND(jobs.ID.EQ(uuidParam(job.ID)), jobs.LeaseToken.EQ(uuidParam(job.LeaseToken)),
		jobs.Status.EQ(jobRunning), jobs.LeaseUntil.GT(statementTime))
}

func (r *Postgres) ClaimJob(ctx context.Context, allowCleanup bool) (domain.Job, bool, error) {
	if err := r.guardDeletionSync(); err != nil {
		return domain.Job{}, false, err
	}
	var job domain.Job
	err := queryRow(ctx, r.pool, claimJobStatement(allowCleanup)).
		Scan(&job.ID, &job.FileID, &job.Kind, &job.Attempts, &job.LeaseToken)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Job{}, false, nil
	}
	if err != nil {
		return domain.Job{}, false, fmt.Errorf("claim media job: %w", err)
	}

	return job, true, nil
}

func (r *Postgres) RenewJob(ctx context.Context, job domain.Job) error {
	stmt := jobs.UPDATE(jobs.LeaseUntil).SET(leaseDeadline()).WHERE(runningLease(job))
	tag, err := exec(ctx, r.pool, stmt)
	if err != nil {
		return fmt.Errorf("renew media job: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return ErrLeaseLost
	}

	return nil
}

func lockJob(ctx context.Context, tx pgx.Tx, job domain.Job) error {
	if job.Kind == "scan_and_process" {
		var owner string
		if err := queryRow(ctx, tx, pg.SELECT(files.OwnerUserID).FROM(files).WHERE(files.ID.EQ(uuidParam(job.FileID)))).Scan(&owner); err != nil {
			return err
		}
		if err := guardLiveOwner(ctx, tx, owner); err != nil {
			return err
		}
	}
	var locked int
	stmt := pg.SELECT(pg.Int32(1)).FROM(jobs).
		WHERE(pg.AND(runningLease(job), jobs.FileID.EQ(uuidParam(job.FileID)), jobs.Kind.EQ(pg.Text(job.Kind)))).
		FOR(pg.UPDATE())
	err := queryRow(ctx, tx, stmt).Scan(&locked)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrLeaseLost
	}

	return err
}

func finishJob(ctx context.Context, tx pgx.Tx, job domain.Job) error {
	stmt := jobs.UPDATE(jobs.Status, jobs.UpdatedAt, jobs.LockedAt, jobs.LeaseToken, jobs.LeaseUntil).
		SET(pg.Text("completed"), statementTime, pg.NULL, pg.NULL, pg.NULL).WHERE(runningLease(job))
	tag, err := exec(ctx, tx, stmt)
	if err == nil && tag.RowsAffected() != 1 {
		return ErrLeaseLost
	}

	return err
}

func (r *Postgres) CompleteJob(ctx context.Context, job domain.Job) error {
	return pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		if err := lockJob(ctx, tx, job); err != nil {
			return err
		}

		return finishJob(ctx, tx, job)
	})
}

func (r *Postgres) TrackObject(ctx context.Context, job domain.Job, key string) error {
	return pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		if err := lockJob(ctx, tx, job); err != nil {
			return err
		}
		if err := guardObjectKey(ctx, tx, key); err != nil {
			return err
		}
		stmt := jobObjects.INSERT(jobObjects.ObjectKey, jobObjects.JobID, jobObjects.LeaseToken).
			VALUES(key, job.ID, job.LeaseToken).ON_CONFLICT().DO_NOTHING()
		_, err := exec(ctx, tx, stmt)

		return err
	})
}

func untrackObject(ctx context.Context, tx pgx.Tx, job domain.Job, key string) error {
	_, err := exec(ctx, tx, deleteTrackedObject(job, key))

	return err
}

func (r *Postgres) ForgetStagedObject(ctx context.Context, job domain.Job, key string) error {
	_, err := exec(ctx, r.pool, deleteTrackedObject(job, key))

	return err
}

func deleteTrackedObject(job domain.Job, key string) pg.DeleteStatement {
	return jobObjects.DELETE().WHERE(pg.AND(jobObjects.ObjectKey.EQ(pg.Text(key)),
		jobObjects.JobID.EQ(uuidParam(job.ID)), jobObjects.LeaseToken.EQ(uuidParam(job.LeaseToken))))
}
