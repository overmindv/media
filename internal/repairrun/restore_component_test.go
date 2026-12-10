//go:build component

package repairrun

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/overmindv/media/internal/config"
	"github.com/overmindv/media/internal/domain"
	"github.com/overmindv/media/internal/privacy"
	"github.com/overmindv/media/internal/repair"
	"github.com/overmindv/media/internal/repository"
	"github.com/overmindv/media/internal/storage"
	"github.com/overmindv/media/internal/testutil"
)

func copyStore(t *testing.T, versioned bool) (*storage.S3, *s3.Client, string) {
	t.Helper()
	endpoint := os.Getenv("REPAIR_TEST_S3_URL")
	if endpoint == "" {
		t.Skip("isolated repair MinIO required")
	}
	access, secret := os.Getenv("REPAIR_TEST_S3_ACCESS_KEY"), os.Getenv("REPAIR_TEST_S3_SECRET_KEY")
	cfg, configErr := awsconfig.LoadDefaultConfig(t.Context(), awsconfig.WithRegion("us-east-1"),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(access, secret, "")))
	if configErr != nil {
		t.Fatal("load fixture storage client")
	}
	sdk := s3.NewFromConfig(cfg, func(options *s3.Options) { options.BaseEndpoint = aws.String(endpoint); options.UsePathStyle = true })
	bucket := "repair-copy-" + uuid.NewString()
	if _, err := sdk.CreateBucket(t.Context(), &s3.CreateBucketInput{
		Bucket: &bucket,
	}); err != nil {
		t.Fatal(err)
	}
	if versioned {
		if _, err := sdk.PutBucketVersioning(t.Context(), &s3.PutBucketVersioningInput{
			Bucket: &bucket,
			VersioningConfiguration: &types.VersioningConfiguration{
				Status: types.BucketVersioningStatusEnabled,
			},
		}); err != nil {
			t.Fatal(err)
		}
	}
	objects, err := storage.NewS3(t.Context(), config.S3{
		Region:         "us-east-1",
		Endpoint:       endpoint,
		PublicEndpoint: endpoint,
		PathStyle:      true,
		MediaBucket:    bucket,
		AccessKey:      access,
		SecretKey:      secret,
	})
	if err != nil {
		t.Fatal(err)
	}

	return objects, sdk, bucket
}

func seedRestoredFile(t *testing.T, pool *pgxpool.Pool, key, owner string, retired bool) string {
	t.Helper()
	blob, file := uuid.NewString(), uuid.NewString()
	var cleaned any
	if retired {
		cleaned = time.Now().Add(-30 * 24 * time.Hour)
	}
	_, err := pool.Exec(t.Context(), `INSERT INTO blobs(id,checksum_sha256,size_bytes,visibility,detected_content_type,object_key,scan_status,scan_verified,deleted_at,cleaned_at)
        VALUES($1,$2,3,'private','text/plain',$3,'clean',TRUE,$4,$4)`, blob, blob, key, cleaned)
	if err != nil {
		t.Fatal(err)
	}
	if !retired {
		_, err = pool.Exec(t.Context(), `INSERT INTO files(id,blob_id,owner_user_id,purpose,visibility,original_name,declared_content_type,size_bytes,checksum_sha256,status)
            VALUES($1,$2,$3,'attachment','private','restored fixture name','text/plain',3,'fixture','ready')`, file, blob, owner)
		if err != nil {
			t.Fatal(err)
		}
	}

	return file
}

//nolint:paralleltest // Миграции Parker меняют глобальное состояние Goose.
func TestRestoredBucketRepairKeepsUsedFilesAndErasesAllOldVersions(t *testing.T) {
	objects, sdk, bucket := copyStore(t, true)
	pool := testutil.Postgres(t)
	repo := repository.New(pool, false)
	ctx := t.Context()
	now := time.Now().UTC().Add(time.Minute)
	owner := uuid.NewString()
	usedKey := "originals/verified/used"
	used := seedRestoredFile(t, pool, usedKey, owner, false)
	personal := seedRestoredFile(t, pool, "originals/personal", owner, false)
	missing := seedRestoredFile(t, pool, "originals/missing", uuid.NewString(), false)
	seedRestoredFile(t, pool, "originals/returned", uuid.NewString(), true)
	ref := domain.PublishedAttachmentRef{
		MaterialID: uuid.NewString(),
		RevisionID: uuid.NewString(),
		FileID:     used,
	}
	if err := repo.ReplaceResourceBinding(ctx, domain.ResourceBinding{
		Scope:      domain.BindingContentRevision,
		ResourceID: ref.MaterialID,
		EntityID:   ref.RevisionID,
		Version:    1,
		BindingFiles: domain.BindingFiles{
			ActorUserID: owner,
			FileIDs:     []string{used},
		},
	}); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{usedKey, "originals/personal", "originals/returned", "originals/orphan"} {
		for range 2 {
			if err := objects.Put(ctx, bucket, key, "text/plain", strings.NewReader("old"), 3); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := sdk.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: &bucket,
		Key:    aws.String("originals/returned"),
	}); err != nil {
		t.Fatal(err)
	}
	usedBefore, snapshotErr := objects.RepairSnapshot(ctx, bucket, usedKey)
	if snapshotErr != nil {
		t.Fatal(snapshotErr)
	}
	event := privacy.Deletion{
		EventID:          uuid.NewString(),
		EventType:        "user.deleted.v1",
		SchemaVersion:    1,
		AggregateID:      owner,
		AggregateVersion: 1,
		OccurredAt:       now.Add(-30 * 24 * time.Hour),
	}
	event.Payload = privacy.Payload{
		UserID:    owner,
		RequestID: event.EventID,
		Tombstone: true,
	}
	token := strings.Repeat("fixture-", 4)
	ledger := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Privacy-Service-Token") != token {
			t.Error("privacy token missing")
		}
		page := privacy.Page{
			Watermark: 1,
			NextAfter: 1,
			Events:    []privacy.Deletion{event},
		}
		if r.URL.Query().Get("after") == "1" {
			page.Events = []privacy.Deletion{}
		}
		if err := json.NewEncoder(w).Encode(page); err != nil {
			t.Error(err)
		}
	}))
	defer ledger.Close()
	client, clientErr := privacy.NewClient(ledger.URL, token, true)
	if clientErr != nil {
		t.Fatal(clientErr)
	}
	if err := privacy.Sync(ctx, client, repo, 20, now); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.GetFile(ctx, personal); err == nil {
		t.Error("restored private file returned before erasure")
	}
	if _, err := repo.EraseOwnerBatch(ctx, now, 7*24*time.Hour); err != nil {
		t.Fatal(err)
	}
	runner := Runner{
		Repository: repo,
		Objects:    objects,
		Bucket:     bucket,
		Now:        func() time.Time { return now },
		Grace:      time.Hour,
		Retention:  7 * 24 * time.Hour,
	}
	observed, err := runner.Observe(ctx, "originals/", "", 20)
	if err != nil || observed.Observed != 4 {
		t.Fatal("restore observations incomplete", observed, err)
	}
	before, err := runner.Apply(ctx, "originals/", 20)
	if err != nil || before.Scanned != 0 {
		t.Fatal("repair skipped retention", before, err)
	}
	now = now.Add(8 * 24 * time.Hour)
	if syncErr := privacy.Sync(ctx, client, repo, 20, now); syncErr != nil {
		t.Fatal(syncErr)
	}
	result, err := runner.Apply(ctx, "originals/", 20)
	if err != nil || result.Erased != 3 || result.Blocked != 1 {
		t.Fatal("restore repair failed", result, err)
	}
	for _, key := range []string{"originals/orphan", "originals/returned", "originals/personal"} {
		remaining, remainingErr := objects.RepairSnapshot(ctx, bucket, key)
		if remainingErr != nil || len(remaining) != 0 {
			t.Error("historical versions retained", key, remainingErr)
		}
	}
	usedAfter, err := objects.RepairSnapshot(ctx, bucket, usedKey)
	if err != nil || !usedAfter.SubsetOf(usedBefore) || len(usedAfter) != len(usedBefore) {
		t.Error("referenced publication changed", err)
	}
	if key, attachmentErr := repo.PublishedAttachmentKey(ctx, ref); attachmentErr != nil || key != usedKey {
		t.Error("publication attachment became unreadable", attachmentErr)
	}
	var status, name string
	if statusErr := pool.QueryRow(ctx, `SELECT status,original_name FROM files WHERE id=$1`, used).Scan(&status, &name); statusErr != nil || status != "ready" || name != "" {
		t.Error("shared attachment was removed or metadata retained", statusErr)
	}
	if statusErr := pool.QueryRow(ctx, `SELECT status FROM files WHERE id=$1`, missing).Scan(&status); statusErr != nil || status != "quarantined" {
		t.Error("missing original was not blocked", statusErr)
	}
	var auditBefore, auditAfter int
	if auditErr := pool.QueryRow(ctx, `SELECT count(*) FROM media_repair_audit`).Scan(&auditBefore); auditErr != nil {
		t.Fatal(auditErr)
	}
	repeated, err := runner.Apply(ctx, "originals/", 20)
	if err != nil || repeated.Scanned != 0 {
		t.Error("completed repairs repeated", repeated, err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM media_repair_audit`).Scan(&auditAfter); err != nil || auditBefore != auditAfter {
		t.Error("duplicate repair changed audit", err)
	}
	t.Log("restored copy: 4 findings, 3 erased keys with all versions, 1 blocked missing original, used publication preserved, repeat changed 0")
}

func TestRepairRefusesUnversionedStorage(t *testing.T) {
	t.Parallel()
	objects, _, bucket := copyStore(t, false)
	if err := objects.VerifyRepairBucket(t.Context(), bucket); !errors.Is(err, repair.ErrUnsafe) {
		t.Error("unversioned storage accepted", err)
	}
}

func TestLegacyNullVersionIsRemovedOnlyAfterVersioningIsEnabled(t *testing.T) {
	t.Parallel()
	objects, sdk, bucket := copyStore(t, false)
	key := "originals/legacy"
	if err := objects.Put(t.Context(), bucket, key, "text/plain", strings.NewReader("old"), 3); err != nil {
		t.Fatal(err)
	}
	before, snapshotErr := objects.RepairSnapshot(t.Context(), bucket, key)
	if snapshotErr != nil || len(before) != 1 || before[0].ID != "null" {
		t.Fatal("legacy fixture has no null version", snapshotErr)
	}
	if err := objects.DeleteRepairVersions(t.Context(), bucket, key, before); !errors.Is(err, repair.ErrUnsafe) {
		t.Fatal("unversioned deletion was not refused", err)
	}
	if _, err := sdk.PutBucketVersioning(t.Context(), &s3.PutBucketVersioningInput{
		Bucket: &bucket,
		VersioningConfiguration: &types.VersioningConfiguration{
			Status: types.BucketVersioningStatusEnabled,
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := objects.Put(t.Context(), bucket, key, "text/plain", strings.NewReader("new"), 3); err != nil {
		t.Fatal(err)
	}
	versions, err := objects.RepairSnapshot(t.Context(), bucket, key)
	if err != nil || len(versions) != 2 {
		t.Fatal("legacy and named versions not listed", err)
	}
	if deleteErr := objects.DeleteRepairVersions(t.Context(), bucket, key, versions); deleteErr != nil {
		t.Fatal(deleteErr)
	}
	remaining, err := objects.RepairSnapshot(t.Context(), bucket, key)
	if err != nil || len(remaining) != 0 {
		t.Error("legacy bytes retained after repair", err)
	}
}

type interruptedStore struct {
	Objects
	fail bool
}

func (s *interruptedStore) DeleteRepairVersions(ctx context.Context, bucket, key string, expected repair.Snapshot) error {
	if s.fail {
		s.fail = false
		if err := s.Objects.DeleteRepairVersions(ctx, bucket, key, expected); err != nil {
			return err
		}

		return errors.New("synthetic lost response after deletion")
	}

	return s.Objects.DeleteRepairVersions(ctx, bucket, key, expected)
}

//nolint:paralleltest // Миграции Parker меняют глобальное состояние Goose.
func TestRepairRetriesLostDeletionResponseWithoutTouchingNewVersion(t *testing.T) {
	objects, _, bucket := copyStore(t, true)
	pool := testutil.Postgres(t)
	repo := repository.New(pool, false)
	now := time.Now().UTC().Add(time.Minute)
	if err := objects.Put(t.Context(), bucket, "originals/retry", "text/plain", strings.NewReader("old"), 3); err != nil {
		t.Fatal(err)
	}
	if err := repo.SaveDeletionPage(t.Context(), 0, privacy.Page{}, now); err != nil {
		t.Fatal(err)
	}
	runner := Runner{
		Repository: repo,
		Objects: &interruptedStore{
			Objects: objects,
			fail:    true,
		},
		Bucket:    bucket,
		Now:       func() time.Time { return now },
		Grace:     time.Second,
		Retention: time.Second,
	}
	if _, err := runner.Observe(t.Context(), "originals/", "", 20); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Second)
	if _, err := runner.Apply(t.Context(), "originals/", 20); err == nil {
		t.Fatal("lost response not reported")
	}
	if err := objects.Put(t.Context(), bucket, "originals/retry", "text/plain", strings.NewReader("new"), 3); err != nil {
		t.Fatal(err)
	}
	if result, err := runner.Apply(t.Context(), "originals/", 20); err != nil || result.Changed != 1 {
		t.Fatal("new version was not deferred", result, err)
	}
	current, err := objects.RepairSnapshot(t.Context(), bucket, "originals/retry")
	if err != nil || len(current) != 1 {
		t.Error("retry erased a new version", err)
	}
}

//nolint:paralleltest // Миграции Parker меняют глобальное состояние Goose.
func TestRepairFinishesAfterLostResponseWithoutRepeatingVersionDeletion(t *testing.T) {
	objects, _, bucket := copyStore(t, true)
	repo := repository.New(testutil.Postgres(t), false)
	now := time.Now().UTC().Add(time.Minute)
	if err := objects.Put(t.Context(), bucket, "originals/retry-known", "text/plain", strings.NewReader("old"), 3); err != nil {
		t.Fatal(err)
	}
	if err := repo.SaveDeletionPage(t.Context(), 0, privacy.Page{}, now); err != nil {
		t.Fatal(err)
	}
	runner := Runner{
		Repository: repo,
		Objects: &interruptedStore{
			Objects: objects,
			fail:    true,
		},
		Bucket:    bucket,
		Now:       func() time.Time { return now },
		Grace:     time.Second,
		Retention: time.Second,
	}
	if _, err := runner.Observe(t.Context(), "originals/", "", 20); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Second)
	if _, err := runner.Apply(t.Context(), "originals/", 20); err == nil {
		t.Fatal("lost response not reported")
	}
	if result, err := runner.Apply(t.Context(), "originals/", 20); err != nil || result.Erased != 1 {
		t.Fatal("retry failed to finish a known deletion", result, err)
	}
	if result, err := runner.Apply(t.Context(), "originals/", 20); err != nil || result.Scanned != 0 {
		t.Error("known result was executed again", result, err)
	}
}
