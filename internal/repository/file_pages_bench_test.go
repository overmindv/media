//go:build component

package repository

import (
	"sort"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/overmindv/media/internal/domain"
	"github.com/overmindv/media/internal/testutil"
)

const filePageBenchmarkRows = 100000

var filePageBenchmarkStart = time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)

func filePageBenchmarkRepository(tb testing.TB) (*Postgres, string) {
	tb.Helper()
	pool := testutil.Postgres(tb)
	owner := uuid.NewString()
	const seed = `INSERT INTO files(id,owner_user_id,purpose,visibility,original_name,declared_content_type,
size_bytes,checksum_sha256,status,created_at,updated_at)
SELECT ('00000000-0000-4000-8000-'||lpad(i::text,12,'0'))::uuid,$3::uuid,
'attachment','private','fixture.dat','application/octet-stream',1,repeat('a',64),
CASE WHEN i%100=0 THEN 'processing' ELSE 'ready' END,
$4::timestamptz+i*interval '1 second',$4::timestamptz+i*interval '1 second'
FROM generate_series($1::int,$2::int) i`
	// Пачки завершают транзакцию, не накапливая длинную HOT-цепочку строки квоты.
	for first := 1; first <= filePageBenchmarkRows; first += 1000 {
		if _, err := pool.Exec(tb.Context(), seed, first, min(first+999, filePageBenchmarkRows), owner, filePageBenchmarkStart); err != nil {
			tb.Fatal(err)
		}
	}
	for _, statement := range []string{"ANALYZE files", "ANALYZE media_user_quota", "ANALYZE media_deleted_owners"} {
		if _, err := pool.Exec(tb.Context(), statement); err != nil {
			tb.Fatal(err)
		}
	}

	return New(pool, false), owner
}

func reportFilePageSamples(b *testing.B, samples []time.Duration) {
	b.Helper()
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	if len(samples) > 0 {
		b.ReportMetric(float64(samples[(len(samples)*50+99)/100-1].Nanoseconds()), "p50-ns")
		b.ReportMetric(float64(samples[(len(samples)*95+99)/100-1].Nanoseconds()), "p95-ns")
		b.ReportMetric(float64(len(samples)), "samples")
	}
}

func BenchmarkFileListOffset(b *testing.B) {
	repo, owner := filePageBenchmarkRepository(b)
	for _, fixture := range []struct {
		name   string
		status string
		offset int
	}{
		{
			name: "first",
		},
		{
			name:   "deep",
			offset: 90000,
		},
		{
			name:   "rare_status_deep",
			status: "processing",
			offset: 900,
		},
	} {
		b.Run(fixture.name, func(b *testing.B) {
			samples := make([]time.Duration, 0, 1024)
			b.ReportAllocs()
			for b.Loop() {
				started := time.Now()
				page, err := repo.ListFiles(b.Context(), owner, fixture.status, 20, fixture.offset)
				elapsed := time.Since(started)
				if err != nil || len(page.Items) != 20 {
					b.Fatal("offset fixture page failed", len(page.Items), err)
				}
				if len(samples) < cap(samples) {
					samples = append(samples, elapsed)
				}
			}
			reportFilePageSamples(b, samples)
		})
	}
}

func BenchmarkFileListCreateUpload(b *testing.B) {
	repo, owner := filePageBenchmarkRepository(b)
	samples := make([]time.Duration, 0, 1024)
	b.ReportAllocs()
	for b.Loop() {
		now := time.Now().UTC()
		id := uuid.NewString()
		file := domain.File{
			ID:                  id,
			OwnerUserID:         owner,
			Purpose:             domain.PurposeAttachment,
			Visibility:          domain.VisibilityPrivate,
			OriginalName:        "fixture.dat",
			DeclaredContentType: "application/octet-stream",
			SizeBytes:           1,
			ChecksumSHA256:      "fixture",
			Status:              domain.StatusPendingUpload,
			CreatedAt:           now,
			UpdatedAt:           now,
		}
		session := domain.UploadSession{
			FileID:       id,
			Mode:         domain.UploadModeSingle,
			Bucket:       "media-quarantine",
			ObjectKey:    "uploads/" + id,
			ExpectedSize: 1,
			Checksum:     file.ChecksumSHA256,
			ContentType:  file.DeclaredContentType,
			ExpiresAt:    now.Add(time.Hour),
		}
		started := time.Now()
		if err := repo.CreateUpload(b.Context(), file, session, testutil.UploadQuota()); err != nil {
			b.Fatal(err)
		}
		if len(samples) < cap(samples) {
			samples = append(samples, time.Since(started))
		}
	}
	reportFilePageSamples(b, samples)
}
