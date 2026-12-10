package repository

import (
	"context"
	"fmt"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/overmindv/media/internal/privacy"
)

func acknowledgementDeadline(delay time.Duration) pg.TimestampzExpression {
	interval := pg.IntervalExp(pg.Raw("make_interval(secs => #seconds)", pg.RawArgs{
		secondsIntervalParameter: delay.Seconds(),
	}))

	return statementTime.ADD(interval)
}

func (r *Postgres) ClaimOwnerAcknowledgements(ctx context.Context) ([]privacy.Acknowledgement, error) {
	id := pg.StringColumn("selected_owner")
	selected := pg.CTE("selected", id).AS(pg.SELECT(deletedOwners.UserID).FROM(deletedOwners).
		WHERE(pg.AND(deletedOwners.ProcessedAt.IS_NOT_NULL(),
			deletedOwners.AckDeliveredState.IS_NULL().OR(deletedOwners.AckDeliveredState.NOT_EQ(deletedOwners.AckTargetState)),
			deletedOwners.AckNextAttemptAt.LT_EQ(statementTime),
			deletedOwners.AckLeaseUntil.IS_NULL().OR(deletedOwners.AckLeaseUntil.LT_EQ(statementTime)))).
		ORDER_BY(deletedOwners.AckNextAttemptAt.ASC(), deletedOwners.UserID.ASC()).
		LIMIT(privacy.AcknowledgementBatch).FOR(pg.UPDATE().SKIP_LOCKED()))
	deadline := acknowledgementDeadline(privacy.AcknowledgementLease)
	claim := deletedOwners.UPDATE(deletedOwners.AckLeaseToken, deletedOwners.AckLeaseUntil,
		deletedOwners.AckNextAttemptAt, deletedOwners.AckAttempts).
		SET(randomUUID, deadline, deadline, pg.LEAST(deletedOwners.AckAttempts.ADD(pg.Int32(1)), pg.Int32(16))).
		FROM(selected).WHERE(deletedOwners.UserID.EQ(id)).
		RETURNING(deletedOwners.RequestID, deletedOwners.AckTargetState, deletedOwners.AckLeaseToken, deletedOwners.AckAttempts)
	rows, err := query(ctx, r.pool, pg.WITH(selected)(claim))
	if err != nil {
		return nil, fmt.Errorf("claim deletion acknowledgements: %w", err)
	}

	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (privacy.Acknowledgement, error) {
		var ack privacy.Acknowledgement
		err := row.Scan(&ack.RequestID, &ack.State, &ack.LeaseToken, &ack.Attempts)

		return ack, err
	})
}

func (r *Postgres) FinishOwnerAcknowledgement(ctx context.Context, ack privacy.Acknowledgement, delivered bool) error {
	owned := pg.AND(deletedOwners.RequestID.EQ(uuidParam(ack.RequestID)),
		deletedOwners.AckLeaseToken.EQ(uuidParam(ack.LeaseToken)), deletedOwners.AckTargetState.EQ(pg.Text(ack.State)),
		deletedOwners.AckLeaseUntil.GT(statementTime))
	delay := min(20*time.Second*time.Duration(1<<min(max(ack.Attempts-1, 0), 4)), 5*time.Minute)
	stmt := deletedOwners.UPDATE(deletedOwners.AckLeaseToken, deletedOwners.AckLeaseUntil,
		deletedOwners.AckNextAttemptAt, deletedOwners.AckLastError).
		SET(pg.NULL, pg.NULL, acknowledgementDeadline(delay), pg.Text("privacy_unavailable")).WHERE(owned)
	if delivered {
		stmt = deletedOwners.UPDATE(deletedOwners.AckLeaseToken, deletedOwners.AckLeaseUntil,
			deletedOwners.AckDeliveredState, deletedOwners.AckDeliveredAt, deletedOwners.AckAttempts, deletedOwners.AckLastError).
			SET(pg.NULL, pg.NULL, pg.Text(ack.State), statementTime, pg.Int32(0), pg.Text("")).WHERE(owned)
	}
	tag, err := exec(ctx, r.pool, stmt)
	if err != nil {
		return fmt.Errorf("finish deletion acknowledgement: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return ErrLeaseLost
	}

	return nil
}
