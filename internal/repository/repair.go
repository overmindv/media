package repository

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/overmindv/media/internal/adapter/postgres/generated/table"
	"github.com/overmindv/media/internal/repair"
)

var repairFindings = table.MediaRepairFindings.FromSchema("")
var repairAudit = table.MediaRepairAudit.FromSchema("")

const (
	repairResultUsed    = "used"
	repairResultRetired = "retired"
)

func guardObjectKey(ctx context.Context, tx pgx.Tx, key string) error {
	if err := scopedLock(ctx, tx, "media/object/"+key); err != nil {
		return err
	}
	var retired bool
	stmt := pg.SELECT(pg.EXISTS(pg.SELECT(pg.Int32(1)).FROM(repairFindings).
		WHERE(repairFindings.ObjectKey.EQ(pg.Text(key)).AND(repairFindings.Retired))))
	if err := queryRow(ctx, tx, stmt).Scan(&retired); err != nil {
		return err
	}
	if retired {
		return ErrScanCancelled
	}

	return nil
}

func findingStatement() pg.SelectStatement {
	return pg.SELECT(repairFindings.ID, repairFindings.Bucket, repairFindings.ObjectKey, repairFindings.Kind,
		repairFindings.Fingerprint, repairFindings.FirstSeenAt, repairFindings.ObjectTime,
		repairFindings.Retired, repairFindings.Done, repairFindings.Result, repairFindings.VersionsJSON).FROM(repairFindings)
}

func scanFinding(row pgx.Row) (repair.Finding, error) {
	var finding repair.Finding
	var versions []byte
	err := row.Scan(&finding.ID, &finding.Bucket, &finding.Key, &finding.Kind, &finding.Fingerprint,
		&finding.FirstSeen, &finding.ObjectTime, &finding.Retired, &finding.Done, &finding.Result, &versions)
	if err == nil {
		err = json.Unmarshal(versions, &finding.Versions)
	}

	return finding, err
}

func (r *Postgres) Finding(ctx context.Context, id string) (repair.Finding, error) {
	return scanFinding(queryRow(ctx, r.pool, findingStatement().WHERE(repairFindings.ID.EQ(uuidParam(id)))))
}

func (r *Postgres) ObserveRepair(ctx context.Context, bucket, key, kind string, snapshot repair.Snapshot, now time.Time) error {
	if !repair.ValidKey(key) || !snapshot.Valid() || len(bucket) == 0 || len(bucket) > 63 ||
		(kind != repair.Missing && kind != repair.Orphan && kind != repair.Reappeared) {
		return repair.ErrUnsafe
	}
	fingerprint, err := snapshot.Fingerprint()
	if err != nil {
		return err
	}
	versions, err := snapshot.JSON()
	if err != nil {
		return err
	}

	return pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		if err := scopedLock(ctx, tx, "media/object/"+key); err != nil {
			return err
		}
		old, err := scanFinding(queryRow(ctx, tx, findingStatement().WHERE(pg.AND(
			repairFindings.Bucket.EQ(pg.Text(bucket)), repairFindings.ObjectKey.EQ(pg.Text(key)))).FOR(pg.UPDATE())))
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		var modified any
		if !snapshot.ModifiedAt().IsZero() {
			modified = snapshot.ModifiedAt()
		}
		encoded := pg.Raw("#versions::jsonb", pg.RawArgs{"#versions": versions})
		if errors.Is(err, pgx.ErrNoRows) {
			id := uuid.NewString()
			insert := repairFindings.INSERT(repairFindings.ID, repairFindings.Bucket, repairFindings.ObjectKey,
				repairFindings.Kind, repairFindings.Fingerprint, repairFindings.FirstSeenAt, repairFindings.ObservedAt,
				repairFindings.ObjectTime, repairFindings.VersionsJSON).
				VALUES(id, bucket, key, kind, fingerprint, now, now, modified, encoded)
			if _, err := exec(ctx, tx, insert); err != nil {
				return err
			}

			return auditRepair(ctx, tx, id, "observed", now)
		}
		first := old.FirstSeen
		changed := old.Fingerprint != fingerprint || old.Kind != kind || old.Done
		if changed {
			first = now
		}
		update := repairFindings.UPDATE(repairFindings.Kind, repairFindings.Fingerprint, repairFindings.FirstSeenAt,
			repairFindings.ObservedAt, repairFindings.ObjectTime, repairFindings.VersionsJSON, repairFindings.Done, repairFindings.Result).
			SET(kind, fingerprint, first, now, modified, encoded, false, "observed").WHERE(repairFindings.ID.EQ(uuidParam(old.ID)))
		if _, err := exec(ctx, tx, update); err != nil {
			return err
		}
		if changed {
			return auditRepair(ctx, tx, old.ID, "changed", now)
		}

		return nil
	})
}

func (r *Postgres) PendingRepairs(ctx context.Context, bucket, prefix string, now time.Time, grace, retention time.Duration, limit int) ([]string, error) {
	if limit < 1 || limit > repair.BatchSize || (prefix != originalInventoryPrefix && prefix != variantRepairPrefix && prefix != "public/verified/variants/") {
		return nil, repair.ErrUnsafe
	}
	age := pg.TimestampzT(now.Add(-grace))
	eligible := pg.AND(pg.NOT(repairFindings.Done), repairFindings.Bucket.EQ(pg.Text(bucket)),
		repairFindings.ObjectKey.GT_EQ(pg.Text(prefix)), repairFindings.ObjectKey.LT(pg.Text(prefix[:len(prefix)-1]+"0")),
		repairFindings.FirstSeenAt.LT_EQ(age), repairFindings.ObjectTime.IS_NULL().OR(repairFindings.ObjectTime.LT_EQ(age)),
		repairFindings.Kind.NOT_EQ(pg.Text(repair.Orphan)).OR(repairFindings.FirstSeenAt.LT_EQ(pg.TimestampzT(now.Add(-retention)))))
	rows, err := query(ctx, r.pool, pg.SELECT(repairFindings.ID).FROM(repairFindings).
		WHERE(eligible).ORDER_BY(repairFindings.FirstSeenAt.ASC(), repairFindings.ID.ASC()).LIMIT(int64(limit)))
	if err != nil {
		return nil, err
	}

	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func (r *Postgres) RepairFailed(ctx context.Context, id string, now time.Time) error {
	return pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		finding, err := scanFinding(queryRow(ctx, tx, findingStatement().WHERE(repairFindings.ID.EQ(uuidParam(id)))))
		if err != nil {
			return err
		}
		if lockErr := scopedLock(ctx, tx, "media/object/"+finding.Key); lockErr != nil {
			return lockErr
		}
		finding, err = scanFinding(queryRow(ctx, tx, findingStatement().WHERE(repairFindings.ID.EQ(uuidParam(id))).FOR(pg.UPDATE())))
		if err != nil || finding.Done {
			return err
		}

		return resultRepair(ctx, tx, finding, "error", false, now)
	})
}

func auditRepair(ctx context.Context, tx pgx.Tx, id, action string, now time.Time) error {
	_, err := exec(ctx, tx, repairAudit.INSERT(repairAudit.ID, repairAudit.FindingID, repairAudit.Action, repairAudit.CreatedAt).
		VALUES(uuid.NewString(), id, action, now))

	return err
}

func resultRepair(ctx context.Context, tx pgx.Tx, finding repair.Finding, action string, done bool, now time.Time) error {
	if finding.Result == action && finding.Done == done {
		return nil
	}
	_, err := exec(ctx, tx, repairFindings.UPDATE(repairFindings.Result, repairFindings.Done).
		SET(action, done).WHERE(repairFindings.ID.EQ(uuidParam(finding.ID))))
	if err != nil {
		return err
	}

	return auditRepair(ctx, tx, finding.ID, action, now)
}

func freshDeletionLedger(ctx context.Context, tx rowQuerier, now time.Time) error {
	var position, watermark int64
	var synced *time.Time
	if err := queryRow(ctx, tx, pg.SELECT(deletionCheckpoint.Position, deletionCheckpoint.Watermark, deletionCheckpoint.SyncedAt).
		FROM(deletionCheckpoint).WHERE(deletionCheckpoint.ID)).Scan(&position, &watermark, &synced); err != nil {
		return err
	}
	if position != watermark || synced == nil || synced.Before(now.Add(-time.Minute)) || synced.After(now.Add(time.Minute)) {
		return repair.ErrUnsafe
	}

	return nil
}

func (r *Postgres) PrepareRepair(ctx context.Context, id string, snapshot repair.Snapshot, now time.Time, grace, retention time.Duration) (string, error) {
	result := "waiting"
	if !snapshot.Valid() || grace < time.Second || retention < time.Second {
		return result, repair.ErrUnsafe
	}
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		if err := freshDeletionLedger(ctx, tx, now); err != nil {
			return err
		}
		finding, err := scanFinding(queryRow(ctx, tx, findingStatement().WHERE(repairFindings.ID.EQ(uuidParam(id)))))
		if err != nil {
			return err
		}
		if lockErr := scopedLock(ctx, tx, "media/object/"+finding.Key); lockErr != nil {
			return lockErr
		}
		finding, err = scanFinding(queryRow(ctx, tx, findingStatement().WHERE(repairFindings.ID.EQ(uuidParam(id))).FOR(pg.UPDATE())))
		if err != nil {
			return err
		}
		if finding.Done {
			result = finding.Result

			return nil
		}
		ids := pg.SELECT(blobs.ID).FROM(blobs).WHERE(inventoryKey(blobs.ObjectKey).EQ(pg.Text(finding.Key))).
			UNION_ALL(pg.SELECT(variants.BlobID).FROM(variants).WHERE(inventoryKey(variants.ObjectKey).EQ(pg.Text(finding.Key))))
		rows, err := query(ctx, tx, pg.SELECT(blobs.ID).FROM(blobs).WHERE(blobs.ID.IN(ids)).FOR(pg.UPDATE()))
		if err != nil {
			return err
		}
		if _, collectErr := pgx.CollectRows(rows, pgx.RowTo[string]); collectErr != nil {
			return collectErr
		}
		metadata, err := repairMetadata(ctx, tx, finding.Key, now)
		if err != nil {
			return err
		}
		if metadata.Used && finding.Kind != repair.Missing {
			result = repairResultUsed

			return resultRepair(ctx, tx, finding, result, true, now)
		}
		if !finding.Retired && repair.Classify(metadata, snapshot) != finding.Kind {
			result = "changed"

			return resultRepair(ctx, tx, finding, result, true, now)
		}
		fingerprint, err := snapshot.Fingerprint()
		if err != nil {
			return err
		}
		if fingerprint != finding.Fingerprint && (!finding.Retired || !snapshot.SubsetOf(finding.Versions)) {
			return repair.ErrChanged
		}
		deadline := finding.FirstSeen.Add(grace)
		if finding.Kind == repair.Orphan {
			deadline = maxTime(deadline, finding.FirstSeen.Add(retention))
		}
		if finding.ObjectTime != nil {
			deadline = maxTime(deadline, finding.ObjectTime.Add(grace))
		}
		if now.Before(deadline) {
			return resultRepair(ctx, tx, finding, result, false, now)
		}
		if finding.Kind == repair.Missing {
			if !snapshot.LogicalMissing() {
				return repair.ErrChanged
			}
			blobIDs := pg.SELECT(blobs.ID).FROM(blobs).WHERE(inventoryKey(blobs.ObjectKey).EQ(pg.Text(finding.Key))).
				UNION_ALL(pg.SELECT(variants.BlobID).FROM(variants).WHERE(inventoryKey(variants.ObjectKey).EQ(pg.Text(finding.Key))))
			block := blobs.UPDATE(blobs.ScanStatus, blobs.ScanVerified, blobs.UpdatedAt).SET("failed", false, now).
				WHERE(blobs.ID.IN(blobIDs))
			if _, err := exec(ctx, tx, block); err != nil {
				return err
			}
			unavailable := files.UPDATE(files.Status, files.FailureCode, files.UpdatedAt).SET(fileQuarantined, "STORAGE_MISSING", now).
				WHERE(pg.AND(files.BlobID.IN(blobIDs), files.Status.EQ(fileReady), files.DeletedAt.IS_NULL()))
			if _, err := exec(ctx, tx, unavailable); err != nil {
				return err
			}
			result = "missing_blocked"

			return resultRepair(ctx, tx, finding, result, true, now)
		}
		if !finding.Retired {
			if _, err := exec(ctx, tx, blobs.UPDATE(blobs.DeletedAt, blobs.UpdatedAt).
				SET(pg.COALESCE(blobs.DeletedAt, pg.TimestampzT(now)), now).
				WHERE(blobs.ID.IN(ids))); err != nil {
				return err
			}
			if _, err := exec(ctx, tx, repairFindings.UPDATE(repairFindings.Retired).SET(true).WHERE(repairFindings.ID.EQ(uuidParam(id)))); err != nil {
				return err
			}
			if err := resultRepair(ctx, tx, finding, repairResultRetired, false, now); err != nil {
				return err
			}
		}
		result = repairResultRetired

		return nil
	})

	return result, err
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}

	return b
}

func (r *Postgres) CompleteRepair(ctx context.Context, id string, now time.Time, operation func(repair.Finding) error) error {
	return pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		if err := freshDeletionLedger(ctx, tx, now); err != nil {
			return err
		}
		finding, err := scanFinding(queryRow(ctx, tx, findingStatement().WHERE(repairFindings.ID.EQ(uuidParam(id)))))
		if err != nil {
			return err
		}
		if lockErr := scopedLock(ctx, tx, "media/object/"+finding.Key); lockErr != nil {
			return lockErr
		}
		finding, err = scanFinding(queryRow(ctx, tx, findingStatement().WHERE(repairFindings.ID.EQ(uuidParam(id))).FOR(pg.UPDATE())))
		if err != nil {
			return err
		}
		if finding.Done {
			return nil
		}
		if !finding.Retired {
			return repair.ErrUnsafe
		}
		metadata, err := repairMetadata(ctx, tx, finding.Key, now)
		if err != nil {
			return err
		}
		if metadata.Used {
			return resultRepair(ctx, tx, finding, "used", true, now)
		}
		if metadata.Known && !metadata.Retired {
			return resultRepair(ctx, tx, finding, "changed", true, now)
		}
		if err := operation(finding); err != nil {
			return err
		}

		return resultRepair(ctx, tx, finding, "erased", true, now)
	})
}
