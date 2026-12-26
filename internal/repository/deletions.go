package repository

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"slices"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/overmindv/media/internal/adapter/postgres/generated/table"
	"github.com/overmindv/media/internal/privacy"
)

var deletedOwners = table.MediaDeletedOwners.FromSchema("")
var deletionCheckpoint = table.MediaDeletionCheckpoint.FromSchema("")

func scopedLock(ctx context.Context, tx pgx.Tx, scope string) error {
	var locked any

	return queryRow(ctx, tx, pg.SELECT(pg.Func("pg_advisory_xact_lock", pg.Int64(scopedLockKey(scope))))).Scan(&locked)
}

func scopedLockKey(scope string) int64 {
	sum := sha256.Sum256([]byte(scope))

	return int64(binary.BigEndian.Uint64(sum[:8])) //nolint:gosec // сохраняем все 64 бита хеша для advisory lock
}

func deletionOwnerLocks(owners []string) pg.Statement {
	keys := make([]int64, 0, len(owners))
	for _, owner := range owners {
		keys = append(keys, scopedLockKey("media/owner/"+owner))
	}
	slices.Sort(keys)
	keys = slices.Compact(keys)
	key := pg.IntegerColumn("lock_key")
	locks := pg.CTE("owner_locks", key).AS(pg.SELECT(pg.Func("unnest", pg.Raw("#keys::bigint[]", pg.RawArgs{"#keys": keys}))))
	// ORDER BY относится к ключу, а не к volatile-функции: блокировки берутся в одном порядке.
	return pg.WITH(locks)(pg.SELECT(pg.Func("pg_advisory_xact_lock", key)).FROM(locks).ORDER_BY(key.ASC()))
}

func verifyDeletionEvents(ctx context.Context, tx pgx.Tx, owners []string, events []privacy.Deletion) error {
	rows, err := query(ctx, tx, pg.SELECT(deletedOwners.UserID, deletedOwners.RequestID, deletedOwners.Revision, deletedOwners.DeletedAt).
		FROM(deletedOwners).WHERE(deletedOwners.UserID.EQ(pg.ANY(uuidArray(owners)))))
	if err != nil {
		return err
	}
	defer rows.Close()
	type tombstone struct {
		request   string
		revision  int64
		deletedAt time.Time
	}
	saved := make(map[string]tombstone, len(owners))
	for rows.Next() {
		var owner string
		var value tombstone
		if scanErr := rows.Scan(&owner, &value.request, &value.revision, &value.deletedAt); scanErr != nil {
			return scanErr
		}
		saved[owner] = value
	}
	if readErr := rows.Err(); readErr != nil {
		return readErr
	}
	for _, event := range events {
		value, found := saved[event.AggregateID]
		if !found || value.request != event.EventID || value.revision != event.AggregateVersion || !value.deletedAt.Equal(event.OccurredAt.Truncate(time.Microsecond)) {
			return privacy.ErrUnavailable
		}
	}

	return nil
}

func erasedOwner(owner pg.StringExpression) pg.BoolExpression {
	return pg.EXISTS(pg.SELECT(pg.Int32(1)).FROM(deletedOwners).WHERE(deletedOwners.UserID.EQ(owner)))
}

func guardLiveOwner(ctx context.Context, tx pgx.Tx, owner string) error {
	if err := scopedLock(ctx, tx, "media/owner/"+owner); err != nil {
		return err
	}
	var erased bool
	if err := queryRow(ctx, tx, pg.SELECT(erasedOwner(uuidParam(owner)))).Scan(&erased); err != nil {
		return err
	}
	if erased {
		return ErrScanCancelled
	}

	return nil
}

func (r *Postgres) DeletionPosition(ctx context.Context) (int64, int64, error) {
	var position, watermark int64
	err := queryRow(ctx, r.pool, pg.SELECT(deletionCheckpoint.Position, deletionCheckpoint.Watermark).
		FROM(deletionCheckpoint).WHERE(deletionCheckpoint.ID)).Scan(&position, &watermark)

	return position, watermark, err
}

func (r *Postgres) SaveDeletionPage(ctx context.Context, after int64, page privacy.Page, now time.Time) error {
	if !page.Valid(after, page.Watermark) {
		return privacy.ErrUnavailable
	}
	ready := false
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		var position, watermark int64
		if err := queryRow(ctx, tx, pg.SELECT(deletionCheckpoint.Position, deletionCheckpoint.Watermark).
			FROM(deletionCheckpoint).WHERE(deletionCheckpoint.ID).FOR(pg.UPDATE())).Scan(&position, &watermark); err != nil {
			return err
		}
		duplicate := position > after && watermark == page.Watermark && position >= page.NextAfter
		if (position != after && !duplicate) || page.Watermark < watermark {
			return privacy.ErrUnavailable
		}
		if len(page.Events) > 0 {
			owners := make([]string, 0, len(page.Events))
			for _, event := range page.Events {
				owners = append(owners, event.AggregateID)
			}
			if _, err := exec(ctx, tx, deletionOwnerLocks(owners)); err != nil {
				return err
			}
			if !duplicate {
				insert := deletedOwners.INSERT(deletedOwners.UserID, deletedOwners.RequestID, deletedOwners.Revision, deletedOwners.DeletedAt)
				for _, event := range page.Events {
					insert = insert.VALUES(event.AggregateID, event.EventID, event.AggregateVersion, event.OccurredAt)
				}
				if _, err := exec(ctx, tx, insert.ON_CONFLICT(deletedOwners.UserID).DO_NOTHING()); err != nil {
					return err
				}
			}
			if err := verifyDeletionEvents(ctx, tx, owners, page.Events); err != nil {
				return err
			}
		}
		position = max(position, page.NextAfter)
		ready = position == page.Watermark
		var synced any
		if ready {
			synced = now
		}
		_, err := exec(ctx, tx, deletionCheckpoint.UPDATE(deletionCheckpoint.Position, deletionCheckpoint.Watermark, deletionCheckpoint.SyncedAt).
			SET(position, page.Watermark, synced).WHERE(deletionCheckpoint.ID))

		return err
	})
	if err == nil {
		if ready {
			r.deletionSynced.Store(now.UnixNano())
		} else {
			r.InvalidateDeletionSync()
		}
	}

	return err
}

func (r *Postgres) EraseOwnerBatch(ctx context.Context, now time.Time, retention time.Duration) (int, error) {
	processed := 0
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		var owner, cursor string
		var deletedAt time.Time
		pendingID := pg.StringColumn("pending_owner")
		oldID := pg.StringColumn("old_owner")
		pending := pg.CTE("pending_owner", pendingID).AS(pg.SELECT(deletedOwners.UserID).FROM(deletedOwners).
			WHERE(deletedOwners.ProcessedAt.IS_NULL()).ORDER_BY(deletedOwners.DeletedAt.ASC(), deletedOwners.UserID.ASC()).LIMIT(1))
		old := pg.CTE("old_owner", oldID).AS(pg.SELECT(deletedOwners.UserID).FROM(deletedOwners).
			WHERE(deletedOwners.ProcessedAt.LT(pg.TimestampzT(now.Add(-time.Hour)))).
			ORDER_BY(deletedOwners.ProcessedAt.ASC(), deletedOwners.DeletedAt.ASC(), deletedOwners.UserID.ASC()).LIMIT(1))
		stmt := pg.WITH(pending, old)(pg.SELECT(deletedOwners.UserID, deletedOwners.CursorFileID, deletedOwners.DeletedAt).FROM(deletedOwners).
			WHERE(deletedOwners.UserID.IN(pg.SELECT(pendingID).FROM(pending)).OR(deletedOwners.UserID.IN(pg.SELECT(oldID).FROM(old)))).
			ORDER_BY(deletedOwners.ProcessedAt.ASC().NULLS_FIRST(), deletedOwners.DeletedAt.ASC(), deletedOwners.UserID.ASC()).LIMIT(1))
		if err := queryRow(ctx, tx, stmt).Scan(&owner, &cursor, &deletedAt); errors.Is(err, pgx.ErrNoRows) {
			return nil
		} else if err != nil {
			return err
		}
		// Worker и обработчик удаления берут блокировку владельца раньше файлов и заданий.
		if err := scopedLock(ctx, tx, "media/owner/"+owner); err != nil {
			return err
		}
		locked := pg.SELECT(deletedOwners.CursorFileID, deletedOwners.DeletedAt).FROM(deletedOwners).
			WHERE(pg.AND(deletedOwners.UserID.EQ(uuidParam(owner)),
				deletedOwners.ProcessedAt.IS_NULL().OR(deletedOwners.ProcessedAt.LT(pg.TimestampzT(now.Add(-time.Hour)))))).FOR(pg.UPDATE())
		if err := queryRow(ctx, tx, locked).Scan(&cursor, &deletedAt); errors.Is(err, pgx.ErrNoRows) {
			return nil
		} else if err != nil {
			return err
		}
		rows, err := query(ctx, tx, pg.SELECT(files.ID).FROM(files).WHERE(files.OwnerUserID.EQ(uuidParam(owner)).AND(files.ID.GT(uuidParam(cursor)))).
			ORDER_BY(files.ID.ASC()).LIMIT(20).FOR(pg.UPDATE()))
		if err != nil {
			return err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		for _, id := range ids {
			key := files.ID.EQ(uuidParam(id))
			if _, scrubErr := exec(ctx, tx, files.UPDATE(files.OriginalName, files.UpdatedAt).SET("", now).WHERE(key.AND(files.OriginalName.NOT_EQ(pg.Text(""))))); scrubErr != nil {
				return scrubErr
			}
			var removedAt *time.Time
			if readErr := queryRow(ctx, tx, pg.SELECT(pg.MAX(bindings.DeletedAt)).FROM(bindings).WHERE(bindings.FileID.EQ(uuidParam(id)))).Scan(&removedAt); readErr != nil {
				return readErr
			}
			unlinked := deletedAt
			if removedAt != nil && removedAt.After(unlinked) {
				unlinked = *removedAt
			}
			remove := files.UPDATE(files.Status, files.DeletedAt, files.PurgeAfter, files.UpdatedAt).
				SET(fileDeleted, unlinked, unlinked.Add(retention), now).WHERE(pg.AND(key, files.DeletedAt.IS_NULL(), pg.NOT(activeBinding(files.ID))))
			if _, removeErr := exec(ctx, tx, remove); removeErr != nil {
				return removeErr
			}
			cancel := jobs.UPDATE(jobs.Status, jobs.LeaseToken, jobs.LeaseUntil, jobs.LastError, jobs.UpdatedAt).
				SET("completed", pg.NULL, pg.NULL, "owner_deleted", now).
				WHERE(pg.AND(jobs.FileID.EQ(uuidParam(id)), jobs.Kind.EQ(scanJob), jobs.Status.IN(jobPending, jobRunning)))
			if _, cancelErr := exec(ctx, tx, cancel); cancelErr != nil {
				return cancelErr
			}
			cursor = id
			processed++
		}
		var complete any
		if len(ids) < 20 {
			complete = now
			cursor = "00000000-0000-0000-0000-000000000000"
		}
		_, err = exec(ctx, tx, deletedOwners.UPDATE(deletedOwners.CursorFileID, deletedOwners.ProcessedAt).
			SET(uuidParam(cursor), complete).WHERE(deletedOwners.UserID.EQ(uuidParam(owner))))

		return err
	})

	return processed, err
}
