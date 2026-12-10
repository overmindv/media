//go:build component

package repository

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/overmindv/media/internal/domain"
	"github.com/overmindv/media/internal/privacy"
	"github.com/overmindv/media/internal/repair"
	"github.com/overmindv/media/internal/testutil"
)

func repairLedger(t *testing.T, repo *Postgres, now time.Time) {
	t.Helper()
	if err := repo.SaveDeletionPage(t.Context(), 0, privacy.Page{}, now); err != nil {
		t.Fatal(err)
	}
}

//nolint:paralleltest // Миграции Parker меняют глобальное состояние Goose.
func TestRepairWaitsAndRepeatsKnownResult(t *testing.T) {
	repo := componentRepository(t)
	now := time.Now().UTC()
	old := now.Add(-8 * 24 * time.Hour)
	snapshot := repair.Snapshot{{
		ID:         "version-one",
		ETag:       "fixture",
		ModifiedAt: old,
		Size:       1,
		Latest:     true,
	}}
	if err := repo.ObserveRepair(t.Context(), "media", "originals/orphan", repair.Orphan, snapshot, old); err != nil {
		t.Fatal(err)
	}
	ids, pendingErr := repo.PendingRepairs(t.Context(), "media", "originals/", now, time.Hour, 7*24*time.Hour, 20)
	if pendingErr != nil || len(ids) != 1 {
		t.Fatal("pending repair missing", pendingErr)
	}
	if _, err := repo.PrepareRepair(t.Context(), ids[0], snapshot, now, time.Hour, 7*24*time.Hour); !errors.Is(err, repair.ErrUnsafe) {
		t.Fatal("repair ran without a fresh deletion ledger")
	}
	repairLedger(t, repo, now)
	result, err := repo.PrepareRepair(t.Context(), ids[0], snapshot, now, time.Hour, 7*24*time.Hour)
	if err != nil || result != "retired" {
		t.Fatal("retirement failed", result, err)
	}
	calls := 0
	for range 2 {
		if err := repo.CompleteRepair(t.Context(), ids[0], now, func(repair.Finding) error {
			calls++

			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 1 {
		t.Error("completed mutation was repeated")
	}
	var audit int
	if err := repo.pool.QueryRow(t.Context(), `SELECT count(*) FROM media_repair_audit WHERE finding_id=$1`, ids[0]).Scan(&audit); err != nil || audit != 3 {
		t.Error("unexpected repair audit", audit, err)
	}

	file := completeFixture(t, repo)
	job := claimForFile(t, repo, file.ID, "scan_and_process")
	if err := repo.TrackObject(t.Context(), job, "originals/orphan"); !errors.Is(err, ErrScanCancelled) {
		t.Error("worker reused a retired key", err)
	}
}

//nolint:paralleltest // Миграции Parker меняют глобальное состояние Goose.
func TestDeletedOwnerCannotRestoreOrUploadFiles(t *testing.T) {
	repo := componentRepository(t)
	file, session := uploadFixture()
	event := privacy.Deletion{
		EventID:          uuid.NewString(),
		EventType:        "user.deleted.v1",
		SchemaVersion:    1,
		AggregateID:      file.OwnerUserID,
		AggregateVersion: 1,
		OccurredAt:       time.Now().Add(-30 * 24 * time.Hour),
	}
	event.Payload = privacy.Payload{
		UserID:    event.AggregateID,
		RequestID: event.EventID,
		Tombstone: true,
	}
	if err := repo.SaveDeletionPage(t.Context(), 0, privacy.Page{
		Watermark: 1,
		NextAfter: 1,
		Events:    []privacy.Deletion{event},
	}, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := repo.CreateUpload(t.Context(), file, session, domain.UploadQuota{
		MaxBytes:             1 << 30,
		MaxMultipartSessions: 4,
	}); err == nil {
		t.Error("deleted owner created an upload")
	}
	_, err := repo.pool.Exec(t.Context(), `INSERT INTO files(id,owner_user_id,purpose,visibility,original_name,declared_content_type,size_bytes,checksum_sha256,status)
        VALUES($1,$2,'attachment','private','restored private name','text/plain',1,'fixture','ready')`, file.ID, file.OwnerUserID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.GetFile(t.Context(), file.ID); err == nil {
		t.Error("restored file of deleted owner was returned")
	}
	if listed, err := repo.ListFiles(t.Context(), file.OwnerUserID, "", 20, 0); err != nil || len(listed.Items) != 0 {
		t.Error("deleted owner files remained in the private list", err)
	}
	if _, err := repo.CompleteUpload(t.Context(), file.ID, nil); !errors.Is(err, ErrScanCancelled) {
		t.Error("late upload completion was accepted", err)
	}
	if _, err := repo.GetObjectKey(t.Context(), file.ID, "original"); err == nil {
		t.Error("deleted owner object key remained accessible")
	}
	if _, err := repo.EraseOwnerBatch(t.Context(), time.Now(), 7*24*time.Hour); err != nil {
		t.Fatal(err)
	}
	var name, status string
	var purge time.Time
	if err := repo.pool.QueryRow(t.Context(), `SELECT original_name,status,purge_after FROM files WHERE id=$1`, file.ID).Scan(&name, &status, &purge); err != nil {
		t.Fatal(err)
	}
	if name != "" || status != "deleted" || purge.After(time.Now()) {
		t.Error("restore restarted retention or retained private metadata")
	}
}

//nolint:paralleltest // Миграции Parker меняют глобальное состояние Goose.
func TestRepairLedgerPageRollsBackOnIdentityConflict(t *testing.T) {
	repo := componentRepository(t)
	now := time.Now().UTC()
	events := make([]privacy.Deletion, 2)
	for i := range events {
		events[i] = privacy.Deletion{
			EventID:          uuid.NewString(),
			EventType:        "user.deleted.v1",
			SchemaVersion:    1,
			AggregateID:      uuid.NewString(),
			AggregateVersion: 1,
			OccurredAt:       now,
		}
		events[i].Payload = privacy.Payload{
			UserID:    events[i].AggregateID,
			RequestID: events[i].EventID,
			Tombstone: true,
		}
	}
	if _, err := repo.pool.Exec(t.Context(), `INSERT INTO media_deleted_owners(user_id,request_id,revision,deleted_at) VALUES($1,$2,2,$3)`, events[1].AggregateID, uuid.NewString(), now); err != nil {
		t.Fatal(err)
	}
	if err := repo.SaveDeletionPage(t.Context(), 0, privacy.Page{
		Watermark: 2,
		NextAfter: 2,
		Events:    events,
	}, now); !errors.Is(err, privacy.ErrUnavailable) {
		t.Fatal("conflicting deletion accepted", err)
	}
	position, _, err := repo.DeletionPosition(t.Context())
	if err != nil || position != 0 {
		t.Error("failed ledger page advanced checkpoint", position, err)
	}
	var first int
	if err := repo.pool.QueryRow(t.Context(), `SELECT count(*) FROM media_deleted_owners WHERE user_id=$1`, events[0].AggregateID).Scan(&first); err != nil || first != 0 {
		t.Error("part of failed page persisted", err)
	}
}

//nolint:paralleltest // Миграции Parker меняют глобальное состояние Goose.
func TestRestoredCheckpointIsNotEnoughToOpenPrivateReads(t *testing.T) {
	base := componentRepository(t)
	file := completeFixture(t, base)
	now := time.Now().UTC()
	repairLedger(t, base, now)
	guarded := NewWithDeletionSync(base.pool, false)
	if _, err := guarded.GetFile(t.Context(), file.ID); err == nil {
		t.Error("restored checkpoint bypassed fresh upstream sync")
	}
	if err := guarded.SaveDeletionPage(t.Context(), 0, privacy.Page{}, now); err != nil {
		t.Fatal(err)
	}
	if _, err := guarded.GetFile(t.Context(), file.ID); err != nil {
		t.Fatal("fresh read barrier stayed closed", err)
	}
	guarded.InvalidateDeletionSync()
	if _, err := guarded.GetFile(t.Context(), file.ID); err == nil {
		t.Error("lost ledger did not close private reads")
	}
	if _, err := guarded.ListFiles(t.Context(), file.OwnerUserID, "", 20, 0); err == nil {
		t.Error("lost ledger did not close private listing")
	}
}

//nolint:paralleltest // Миграции Parker меняют глобальное состояние Goose.
func TestDeletionPagesFromConcurrentReplicasDoNotMoveBackwards(t *testing.T) {
	repo := componentRepository(t)
	now := time.Now().UTC().Truncate(time.Microsecond)
	events := make([]privacy.Deletion, 2)
	for i := range events {
		events[i] = privacy.Deletion{
			EventID:          uuid.NewString(),
			EventType:        "user.deleted.v1",
			SchemaVersion:    1,
			AggregateID:      uuid.NewString(),
			AggregateVersion: 1,
			OccurredAt:       now,
		}
		events[i].Payload = privacy.Payload{
			UserID:    events[i].AggregateID,
			RequestID: events[i].EventID,
			Tombstone: true,
		}
	}
	first := privacy.Page{
		Watermark: 2,
		NextAfter: 1,
		Events:    events[:1],
	}
	last := privacy.Page{
		Watermark: 2,
		NextAfter: 2,
		Events:    events[1:],
	}
	for range 2 {
		if err := repo.SaveDeletionPage(t.Context(), 0, first, now); err != nil {
			t.Fatal("replica rejected a known partial page", err)
		}
		if err := repo.DeletionReady(t.Context()); err == nil {
			t.Fatal("partial ledger opened the read barrier")
		}
	}
	if err := repo.SaveDeletionPage(t.Context(), 1, last, now); err != nil {
		t.Fatal(err)
	}
	second := NewWithDeletionSync(repo.pool, false)
	if err := second.SaveDeletionPage(t.Context(), 0, first, now); err != nil {
		t.Fatal("replica rejected a known page of the completed ledger", err)
	}
	if err := second.DeletionReady(t.Context()); err != nil {
		t.Fatal("completed duplicate page closed the read barrier", err)
	}
	position, watermark, err := repo.DeletionPosition(t.Context())
	if err != nil || position != 2 || watermark != 2 {
		t.Fatal("duplicate moved the checkpoint backwards", err)
	}
	if err := repo.SaveDeletionPage(t.Context(), 0, privacy.Page{
		Watermark: 1,
		NextAfter: 1,
		Events:    events[:1],
	}, now); !errors.Is(err, privacy.ErrUnavailable) {
		t.Error("watermark rollback accepted", err)
	}
	first.Events[0].OccurredAt = now.Add(time.Second)
	if err := repo.SaveDeletionPage(t.Context(), 0, first, now); !errors.Is(err, privacy.ErrUnavailable) {
		t.Error("changed deletion time accepted", err)
	}
}

//nolint:paralleltest // Миграции Parker меняют глобальное состояние Goose.
func TestRepairRetentionBoundaryAndLateReference(t *testing.T) {
	repo := componentRepository(t)
	now := time.Now().UTC().Truncate(time.Microsecond)
	snapshot := repair.Snapshot{{
		ID:         "version-one",
		ETag:       "fixture",
		ModifiedAt: now,
		Size:       1,
		Latest:     true,
	}}
	key := "originals/verified/late-reference"
	if err := repo.ObserveRepair(t.Context(), "media", key, repair.Orphan, snapshot, now); err != nil {
		t.Fatal(err)
	}
	before, err := repo.PendingRepairs(t.Context(), "media", "originals/", now.Add(7*24*time.Hour-time.Microsecond), time.Hour, 7*24*time.Hour, 20)
	if err != nil || len(before) != 0 {
		t.Fatal("retention ended early", err)
	}
	deadline := now.Add(7 * 24 * time.Hour)
	ids, err := repo.PendingRepairs(t.Context(), "media", "originals/", deadline, time.Hour, 7*24*time.Hour, 20)
	if err != nil || len(ids) != 1 {
		t.Fatal("retention boundary was skipped", err)
	}
	repairLedger(t, repo, deadline)
	file := completeFixture(t, repo)
	blob := uuid.NewString()
	if _, err := repo.pool.Exec(t.Context(), `INSERT INTO blobs(id,checksum_sha256,size_bytes,visibility,detected_content_type,object_key,scan_status,scan_verified)
        VALUES($1::uuid,$1::text,1,'private','text/plain',$2,'clean',TRUE)`, blob, key); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.pool.Exec(t.Context(), `UPDATE files SET blob_id=$1,purpose='attachment',status='ready' WHERE id=$2`, blob, file.ID); err != nil {
		t.Fatal(err)
	}
	binding := domain.ResourceBinding{
		Scope:      domain.BindingContentRevision,
		ResourceID: uuid.NewString(),
		EntityID:   uuid.NewString(),
		Version:    1,
		BindingFiles: domain.BindingFiles{
			ActorUserID: file.OwnerUserID,
			FileIDs:     []string{file.ID},
		},
	}
	if err := repo.ReplaceResourceBinding(t.Context(), binding); err != nil {
		t.Fatal(err)
	}
	if action, err := repo.PrepareRepair(t.Context(), ids[0], snapshot, deadline, time.Hour, 7*24*time.Hour); err != nil || action != "used" {
		t.Error("late reference was not protected", action, err)
	}
}

func BenchmarkPrivateReadDeletionGuard(b *testing.B) {
	pool := testutil.Postgres(b)
	repo := New(pool, false)
	file, session := uploadFixture()
	if err := repo.CreateUpload(b.Context(), file, session, testutil.UploadQuota()); err != nil {
		b.Fatal(err)
	}
	if _, err := pool.Exec(b.Context(), `INSERT INTO media_deleted_owners(user_id,request_id,revision,deleted_at)
        SELECT md5('owner-'||n)::uuid,md5('request-'||n)::uuid,1,now() FROM generate_series(1,100000) n`); err != nil {
		b.Fatal(err)
	}
	guarded := NewWithDeletionSync(pool, false)
	if err := guarded.SaveDeletionPage(b.Context(), 0, privacy.Page{}, time.Now()); err != nil {
		b.Fatal(err)
	}
	reads := []struct {
		name string
		read func() (domain.File, error)
	}{
		{"before", func() (domain.File, error) {
			return scanFile(queryRow(b.Context(), pool, selectFile().WHERE(files.ID.EQ(uuidParam(file.ID)))))
		}},
		{"tombstone_index", func() (domain.File, error) { return repo.GetFile(b.Context(), file.ID) }},
		{"fresh_ledger", func() (domain.File, error) { return guarded.GetFile(b.Context(), file.ID) }},
	}
	for _, item := range reads {
		b.Run(item.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := item.read(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
