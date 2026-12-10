//go:build component

package repository

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/overmindv/media/internal/domain"
	"github.com/overmindv/media/internal/testutil"
)

const (
	componentImageMIME = "image/png"
	componentScanKind  = "scan_and_process"
)

// Each test owns a schema, including its Goose history, on the supplied test database.
func componentRepository(t *testing.T) *Postgres {
	t.Helper()

	return New(testutil.Postgres(t), false)
}

func uploadFixture() (domain.File, domain.UploadSession) {
	now := time.Now().UTC().Truncate(time.Microsecond)
	file := domain.File{
		ID:                  uuid.NewString(),
		OwnerUserID:         uuid.NewString(),
		Purpose:             domain.PurposeAvatar,
		Visibility:          domain.VisibilityPrivate,
		OriginalName:        "avatar.png",
		DeclaredContentType: "image/png",
		SizeBytes:           1024,
		ChecksumSHA256:      "test-checksum",
		Status:              domain.StatusPendingUpload,
		CreatedAt:           now,
		UpdatedAt:           now,
	}
	session := domain.UploadSession{
		FileID:       file.ID,
		Mode:         domain.UploadModeSingle,
		Bucket:       "media-test",
		ObjectKey:    "uploads/" + file.ID,
		ExpectedSize: file.SizeBytes,
		Checksum:     file.ChecksumSHA256,
		ContentType:  file.DeclaredContentType,
		ExpiresAt:    now.Add(time.Hour),
	}

	return file, session
}

//nolint:paralleltest // Миграции Parker меняют глобальное состояние Goose.
func TestPostgresUploadCompletionIsIdempotent(t *testing.T) {
	repo := componentRepository(t)
	ctx := context.Background()
	file, session := uploadFixture()
	if err := repo.CreateUpload(ctx, file, session, testutil.UploadQuota()); err != nil {
		t.Fatal(err)
	}
	stored, readErr := repo.GetFile(ctx, file.ID)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if stored.ID != file.ID || stored.OwnerUserID != file.OwnerUserID || stored.Status != domain.StatusPendingUpload {
		t.Fatalf("unexpected stored file: %+v", stored)
	}
	size, sizeErr := repo.ActiveSize(ctx, file.OwnerUserID)
	if sizeErr != nil || size != 1024 {
		t.Fatal("active size:", size, sizeErr, "want 1024")
	}
	for range 2 {
		completed, err := repo.CompleteUpload(ctx, file.ID, func(context.Context, domain.UploadSession) (string, error) {
			return componentImageMIME, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if completed.Status != domain.StatusQuarantined || completed.DetectedContentType != componentImageMIME {
			t.Fatalf("unexpected completed file: %+v", completed)
		}
	}
	storedSession, sessionErr := repo.GetUploadSession(ctx, file.ID)
	if sessionErr != nil {
		t.Fatal(sessionErr)
	}
	if storedSession.CompletedAt == nil || storedSession.ObjectKey != session.ObjectKey {
		t.Fatalf("unexpected upload session: %+v", storedSession)
	}
	var events int
	if err := repo.pool.QueryRow(ctx, `SELECT count(*) FROM outbox_events
		WHERE aggregate_id=$1 AND event_type='file.uploaded' AND payload->>'file_id'=$2`, file.ID, file.ID).Scan(&events); err != nil {
		t.Fatal(err)
	}
	if events != 1 {
		t.Fatalf("uploaded events = %d; want 1", events)
	}
	job, found, err := repo.ClaimJob(ctx, false)
	if err != nil || !found {
		t.Fatalf("claim upload job: found=%v, err=%v", found, err)
	}
	if job.FileID != file.ID || job.Kind != componentScanKind || job.Attempts != 1 {
		t.Fatalf("unexpected upload job: %+v", job)
	}
	if _, found, err := repo.ClaimJob(ctx, false); err != nil || found {
		t.Fatalf("duplicate upload job: found=%v, err=%v", found, err)
	}
}

//nolint:paralleltest // Миграции Parker меняют глобальное состояние Goose.
func TestPostgresCreateUploadRollsBackWithoutSession(t *testing.T) {
	repo := componentRepository(t)
	ctx := context.Background()
	file, session := uploadFixture()
	// A session pointing at a missing file must roll back the preceding file insert.
	session.FileID = uuid.NewString()
	if err := repo.CreateUpload(ctx, file, session, testutil.UploadQuota()); err == nil {
		t.Fatal("expected upload session foreign-key violation")
	}
	var files int
	if err := repo.pool.QueryRow(ctx, `SELECT count(*) FROM files WHERE id=$1`, file.ID).Scan(&files); err != nil {
		t.Fatal(err)
	}
	if files != 0 {
		t.Fatalf("files after rollback = %d; want 0", files)
	}
}

//nolint:paralleltest // Миграции Parker меняют глобальное состояние Goose.
func TestPostgresListFilePaginationAndTypes(t *testing.T) {
	repo := componentRepository(t)
	ctx := t.Context()
	file, session := uploadFixture()
	file.ID = strings.ToUpper(file.ID)
	file.OwnerUserID = strings.ToUpper(file.OwnerUserID)
	file.SizeBytes = 1<<33 + 17
	session.FileID, session.ExpectedSize = file.ID, file.SizeBytes
	quota := testutil.UploadQuota()
	quota.MaxBytes = 1 << 36
	if err := repo.CreateUpload(ctx, file, session, quota); err != nil {
		t.Fatal(err)
	}
	page, err := repo.ListFiles(ctx, file.OwnerUserID, "", 1, 0)
	if err != nil || len(page.Items) != 1 {
		t.Fatalf("list files: items=%d: %v", len(page.Items), err)
	}
	got := page.Items[0]
	if got.ID != strings.ToLower(file.ID) || got.SizeBytes != file.SizeBytes || got.DeletedAt != nil {
		t.Fatalf("unexpected file: %+v", got)
	}
	if got.CreatedAt.UnixMicro() != file.CreatedAt.UnixMicro() {
		t.Fatalf("creation timestamp changed: got %s, want %s", got.CreatedAt, file.CreatedAt)
	}
	empty, err := repo.ListFiles(ctx, file.OwnerUserID, "", 0, 0)
	if err != nil || len(empty.Items) != 0 {
		t.Fatalf("zero limit: items=%d: %v", len(empty.Items), err)
	}
	for _, tc := range []struct {
		limit  int
		offset int
		code   string
	}{
		{
			limit:  -1,
			offset: 0,
			code:   "2201W",
		},
		{
			limit:  1,
			offset: -1,
			code:   "2201X",
		},
	} {
		_, err := repo.ListFiles(ctx, file.OwnerUserID, "", tc.limit, tc.offset)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != tc.code {
			t.Errorf("limit %d offset %d: got %v, want SQLSTATE %s", tc.limit, tc.offset, err, tc.code)
		}
	}
}
