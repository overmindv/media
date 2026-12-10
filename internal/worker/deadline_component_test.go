//go:build component

package worker

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/overmindv/media/internal/config"
	"github.com/overmindv/media/internal/domain"
	"github.com/overmindv/media/internal/repository"
	"github.com/overmindv/media/internal/service"
	"github.com/overmindv/media/internal/testutil"
)

const tempDirEnv = "TMPDIR"
const purgeKind = "purge"

type deadlineStore struct {
	scanStore
	put          func(context.Context, string) error
	deleteObject func(context.Context, string, string) error
	getBody      func() io.ReadCloser
}

func (s *deadlineStore) Get(ctx context.Context, bucket, key string) (io.ReadCloser, error) {
	if s.getBody != nil {
		return s.getBody(), nil
	}

	return s.scanStore.Get(ctx, bucket, key)
}

func (s *deadlineStore) Put(ctx context.Context, bucket, key, contentType string, reader io.Reader, size int64) error {
	if s.put != nil {
		if err := s.put(ctx, key); err != nil {
			return err
		}
	}

	return s.scanStore.Put(ctx, bucket, key, contentType, reader, size)
}

func (s *deadlineStore) Delete(ctx context.Context, bucket, key string) error {
	if s.deleteObject != nil {
		if err := s.deleteObject(ctx, bucket, key); err != nil {
			return err
		}
	}

	return s.scanStore.Delete(ctx, bucket, key)
}

func deadlineProcessor(repo *repository.Postgres, objects *deadlineStore, scanner *ClamAV) *Processor {
	return NewProcessor(repo, objects, scanner, config.Config{
		WorkerJobTimeout: time.Second,
		WorkerPoll:       10 * time.Millisecond,
		S3: config.S3{
			MediaBucket:      "media",
			QuarantineBucket: "q",
		},
		DeleteRetention: 7 * 24 * time.Hour,
		UploadTTL:       15 * time.Minute,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func TestWorkerDeadlinePutAndQueueProgress(t *testing.T) {
	t.Setenv(tempDirEnv, t.TempDir())
	pool := testutil.Postgres(t)
	repo := repository.New(pool, false)
	objects := &deadlineStore{
		scanStore: scanStore{
			data: make(map[string]string),
		},
	}
	first := queuePDF(t, repo, objects.data, cleanPDF)
	second := queuePDF(t, repo, objects.data, cleanPDF+"second")
	objects.put = func(ctx context.Context, key string) error {
		if strings.Contains(key, first.ID) {
			<-ctx.Done()

			return ctx.Err()
		}

		return nil
	}
	addr := deadlineScanServer(t, 2)
	processor := deadlineProcessor(repo, objects, NewClamAV(addr, 2*time.Second))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- processor.Run(ctx) }()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		file, err := repo.GetFile(ctx, second.ID)
		if err != nil {
			cancel()
			<-done //nolint:errcheck // Обработка отменена, ждём остановки воркера.
			t.Error(err)

			return
		}
		if file.Status == domain.StatusReady {
			break
		}
		select {
		case <-ctx.Done():
			<-done //nolint:errcheck // Обработка отменена, ждём остановки воркера.
			t.Error("queue did not progress after a blocked Put")

			return
		case <-ticker.C:
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Error(err)
	}
	checkScanState(t, repo, first.ID, domain.StatusProcessing, "")
	checkPendingDeadline(t, pool, first.ID, "scan_and_process")
	checkNoWorkerTemps(t)
}

func TestWorkerDeadlineAfterCommitDoesNotRetry(t *testing.T) {
	t.Setenv(tempDirEnv, t.TempDir())
	pool := testutil.Postgres(t)
	repo := repository.New(pool, false)
	objects := &deadlineStore{
		scanStore: scanStore{
			data: make(map[string]string),
		},
	}
	file := queuePDF(t, repo, objects.data, cleanPDF)
	objects.deleteObject = func(ctx context.Context, bucket, _ string) error {
		if bucket == "q" {
			<-ctx.Done()

			return ctx.Err()
		}

		return nil
	}
	processor := deadlineProcessor(repo, objects, NewClamAV(scanReply(t, cleanPDF, "stream: OK\x00"), 2*time.Second))
	if _, err := processor.runOne(t.Context()); err != nil {
		t.Errorf("committed job was retried after cleanup timeout: %v", err)
	}
	checkScanState(t, repo, file.ID, domain.StatusReady, "")
	var status string
	var attempts int
	if err := pool.QueryRow(t.Context(), "SELECT status,attempts FROM media_jobs WHERE file_id=$1", file.ID).Scan(&status, &attempts); err != nil || status != "completed" || attempts != 1 {
		t.Errorf("completed job changed: %s/%d, %v", status, attempts, err)
	}
	checkNoWorkerTemps(t)
}

func TestWorkerDeadlineClosesSlowRead(t *testing.T) {
	t.Setenv(tempDirEnv, t.TempDir())
	pool := testutil.Postgres(t)
	repo := repository.New(pool, false)
	objects := &deadlineStore{
		scanStore: scanStore{
			data: make(map[string]string),
		},
	}
	file := queuePDF(t, repo, objects.data, cleanPDF)
	body := &blockedBody{
		closed: make(chan struct{}),
	}
	objects.getBody = func() io.ReadCloser { return body }
	processor := deadlineProcessor(repo, objects, nil)
	processor.config.AllowUnscannedLocal = true
	if _, err := processor.runOne(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("slow read did not return deadline: %v", err)
	}
	checkScanState(t, repo, file.ID, domain.StatusQuarantined, "")
	checkPendingDeadline(t, pool, file.ID, "scan_and_process")
	if body.closes.Load() != 1 {
		t.Error("blocked body was not released once")
	}
	checkNoWorkerTemps(t)
}

func TestWorkerShutdownCancelsUpload(t *testing.T) {
	t.Setenv(tempDirEnv, t.TempDir())
	pool := testutil.Postgres(t)
	repo := repository.New(pool, false)
	objects := &deadlineStore{
		scanStore: scanStore{
			data: make(map[string]string),
		},
	}
	file := queuePDF(t, repo, objects.data, cleanPDF)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	objects.put = func(ctx context.Context, _ string) error {
		cancel()
		<-ctx.Done()

		return ctx.Err()
	}
	processor := deadlineProcessor(repo, objects, NewClamAV(scanReply(t, cleanPDF, "stream: OK\x00"), 2*time.Second))
	if _, err := processor.runOne(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("shutdown did not cancel upload: %v", err)
	}
	checkPendingDeadline(t, pool, file.ID, "scan_and_process")
	checkScanState(t, repo, file.ID, domain.StatusProcessing, "")
	checkNoWorkerTemps(t)
}

func TestWorkerDeadlineCannotRetryNewLease(t *testing.T) {
	t.Setenv(tempDirEnv, t.TempDir())
	pool := testutil.Postgres(t)
	repo := repository.New(pool, false)
	objects := &deadlineStore{
		scanStore: scanStore{
			data: make(map[string]string),
		},
	}
	file := queuePDF(t, repo, objects.data, cleanPDF)
	var replacement domain.Job
	objects.put = func(ctx context.Context, _ string) error {
		if _, err := pool.Exec(ctx, "UPDATE media_jobs SET lease_until=NOW()-interval '1 second' WHERE file_id=$1", file.ID); err != nil {
			return err
		}
		var found bool
		var err error
		replacement, found, err = repo.ClaimJob(ctx, false)
		if err != nil || !found {
			return fmt.Errorf("claim replacement lease: %v", err)
		}
		<-ctx.Done()

		return ctx.Err()
	}
	processor := deadlineProcessor(repo, objects, NewClamAV(scanReply(t, cleanPDF, "stream: OK\x00"), 2*time.Second))
	if _, err := processor.runOne(t.Context()); !errors.Is(err, repository.ErrLeaseLost) {
		t.Errorf("old worker did not report lost lease: %v", err)
	}
	var token, status string
	if err := pool.QueryRow(t.Context(), "SELECT lease_token::text,status FROM media_jobs WHERE file_id=$1", file.ID).Scan(&token, &status); err != nil || token != replacement.LeaseToken || status != "running" {
		t.Errorf("old worker changed replacement lease: %v", err)
	}
	checkNoWorkerTemps(t)
}

func TestWorkerDeadlinePurgeAndUploadCleanup(t *testing.T) {
	for _, kind := range []string{purgeKind, "cleanup_upload"} {
		t.Run(kind, func(t *testing.T) {
			t.Setenv(tempDirEnv, t.TempDir())
			pool := testutil.Postgres(t)
			repo := repository.New(pool, false)
			objects := &deadlineStore{
				scanStore: scanStore{
					data: make(map[string]string),
				},
			}
			processor := deadlineProcessor(repo, objects, nil)
			var id string
			if kind == purgeKind {
				file := queuePDF(t, repo, objects.data, cleanPDF)
				id = file.ID
				processor.scanner = NewClamAV(scanReply(t, cleanPDF, "stream: OK\x00"), 2*time.Second)
				if _, err := processor.runOne(t.Context()); err != nil {
					t.Error(err)

					return
				}
				if err := repo.SoftDeleteFile(t.Context(), id, time.Now().Add(-time.Minute)); err != nil {
					t.Error(err)

					return
				}
			} else {
				id = uuid.NewString()
				now := time.Now()
				file := domain.File{
					ID:                  id,
					OwnerUserID:         uuid.NewString(),
					Purpose:             domain.PurposeAttachment,
					Visibility:          domain.VisibilityPrivate,
					OriginalName:        "fixture",
					DeclaredContentType: "application/pdf",
					SizeBytes:           1,
					ChecksumSHA256:      "fixture",
					Status:              domain.StatusPendingUpload,
					CreatedAt:           now.Add(-3 * time.Hour),
					UpdatedAt:           now.Add(-3 * time.Hour),
				}
				session := domain.UploadSession{
					FileID:       id,
					Mode:         domain.UploadModeSingle,
					Bucket:       "q",
					ObjectKey:    "uploads/" + id,
					ExpectedSize: 1,
					Checksum:     "fixture",
					ContentType:  file.DeclaredContentType,
					ExpiresAt:    now.Add(-2 * time.Hour),
				}
				if err := repo.CreateUpload(t.Context(), file, session, testutil.UploadQuota()); err != nil {
					t.Error(err)

					return
				}
				processor.config.EnableUploadCleanup = true
			}
			objects.deleteObject = func(ctx context.Context, _, _ string) error {
				<-ctx.Done()

				return ctx.Err()
			}
			if _, err := processor.runOne(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("%s did not observe job deadline: %v", kind, err)
			}
			checkPendingDeadline(t, pool, id, kind)
		})
	}
}

func checkPendingDeadline(t *testing.T, pool *pgxpool.Pool, id, kind string) {
	t.Helper()
	var pending bool
	if err := pool.QueryRow(t.Context(), "SELECT status='pending' AND available_at>NOW() AND lease_token IS NULL FROM media_jobs WHERE file_id=$1 AND kind=$2", id, kind).Scan(&pending); err != nil || !pending {
		t.Errorf("deadline did not schedule fenced retry: %v", err)
	}
}

func checkNoWorkerTemps(t *testing.T) {
	t.Helper()
	for _, pattern := range []string{"overmindv-media-*", "media-webp-*"} {
		paths, err := filepath.Glob(filepath.Join(os.Getenv(tempDirEnv), pattern))
		if err != nil || len(paths) != 0 {
			t.Errorf("worker temporary files remain: %v", err)
		}
	}
}

func deadlineScanServer(t *testing.T, count int) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Error(err)

		return ""
	}
	done := make(chan error, 1)
	go func() {
		for i := 0; i < count; i++ {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				done <- acceptErr

				return
			}
			_ = conn.SetDeadline(time.Now().Add(30 * time.Second))
			scanErr := readScan(conn, io.Discard)
			if scanErr == nil {
				_, scanErr = io.WriteString(conn, "stream: OK\x00")
			}
			_ = conn.Close()
			if scanErr != nil {
				done <- scanErr

				return
			}
		}
		done <- nil
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		if err := <-done; err != nil && !errors.Is(err, net.ErrClosed) {
			t.Error(err)
		}
	})

	return listener.Addr().String()
}

type archiveStore struct {
	service.ObjectStorage
	size    int64
	written int64
}

func (s *archiveStore) Get(context.Context, string, string) (io.ReadCloser, error) {
	return io.NopCloser(archiveInput(s.size)), nil
}

func (s *archiveStore) Put(ctx context.Context, _, _, _ string, body io.Reader, size int64) error {
	if _, ok := ctx.Deadline(); !ok {
		return errors.New("storage operation has no deadline")
	}
	n, err := io.Copy(io.Discard, body)
	if err != nil || n != size {
		return fmt.Errorf("large snapshot length %d, expected %d: %v", n, size, err)
	}
	s.written += n

	return nil
}

func (*archiveStore) Delete(context.Context, string, string) error { return nil }

type zeroInput struct{}

func (zeroInput) Read(p []byte) (int, error) {
	clear(p)

	return len(p), nil
}

func archiveInput(size int64) io.Reader {
	return io.MultiReader(strings.NewReader("PK\x03\x04"), io.LimitReader(zeroInput{}, size-4))
}

func TestWorkerDeadlineAllowsLargeArchive(t *testing.T) {
	t.Setenv(tempDirEnv, t.TempDir())
	t.Setenv("MEDIA_INTERNAL_TOKEN", "test-token")
	cfg, err := config.Load()
	if err != nil {
		t.Error(err)

		return
	}
	cfg.WorkerJobTimeout = 30 * time.Second
	size := cfg.Limits.ArchiveBytes
	hash := sha256.New()
	if _, err := io.Copy(hash, archiveInput(size)); err != nil {
		t.Error(err)

		return
	}
	pool := testutil.Postgres(t)
	repo := repository.New(pool, false)
	now := time.Now()
	id := uuid.NewString()
	file := domain.File{
		ID:                  id,
		OwnerUserID:         uuid.NewString(),
		Purpose:             domain.PurposeAttachment,
		Visibility:          domain.VisibilityPrivate,
		OriginalName:        "fixture.zip",
		DeclaredContentType: zipContentType,
		SizeBytes:           size,
		ChecksumSHA256:      fmt.Sprintf("%x", hash.Sum(nil)),
		Status:              domain.StatusPendingUpload,
		CreatedAt:           now,
		UpdatedAt:           now,
	}
	session := domain.UploadSession{
		FileID:       id,
		Mode:         domain.UploadModeSingle,
		Bucket:       "q",
		ObjectKey:    id,
		ExpectedSize: size,
		Checksum:     file.ChecksumSHA256,
		ContentType:  zipContentType,
		ExpiresAt:    now.Add(time.Hour),
	}
	if err := repo.CreateUpload(t.Context(), file, session, testutil.UploadQuota()); err != nil {
		t.Error(err)

		return
	}
	if _, err := repo.CompleteUpload(t.Context(), id, func(context.Context, domain.UploadSession) (string, error) { return zipContentType, nil }); err != nil {
		t.Error(err)

		return
	}
	objects := &archiveStore{
		size: size,
	}
	scanner := NewClamAV(deadlineScanServer(t, 1), 30*time.Second)
	processor := NewProcessor(repo, objects, scanner, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if _, err := processor.runOne(t.Context()); err != nil {
		t.Error(err)
	}
	if objects.written != size {
		t.Errorf("large archive truncated: wrote %d, expected %d", objects.written, size)
	}
	checkScanState(t, repo, id, domain.StatusReady, "")
	checkNoWorkerTemps(t)
}
