//go:build component

package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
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
	"github.com/overmindv/media/internal/privacy"
	"github.com/overmindv/media/internal/repairrun"
	"github.com/overmindv/media/internal/testutil"
)

//nolint:paralleltest // Тест меняет env и запускает миграции Parker.
func TestRepairCommandOnIsolatedCopy(t *testing.T) {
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
	bucket := "repair-cli-" + uuid.NewString()
	if _, err := sdk.CreateBucket(t.Context(), &s3.CreateBucketInput{
		Bucket: &bucket,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := sdk.PutBucketVersioning(t.Context(), &s3.PutBucketVersioningInput{
		Bucket: &bucket,
		VersioningConfiguration: &types.VersioningConfiguration{
			Status: types.BucketVersioningStatusEnabled,
		},
	}); err != nil {
		t.Fatal(err)
	}
	key := "originals/cli-orphan"
	if _, err := sdk.PutObject(t.Context(), &s3.PutObjectInput{
		Bucket: &bucket,
		Key:    &key,
		Body:   strings.NewReader("fixture"),
	}); err != nil {
		t.Fatal(err)
	}
	pool := testutil.Postgres(t)
	database, parseErr := url.Parse(os.Getenv("COMPONENT_TEST_DSN"))
	if parseErr != nil || (database.Scheme != "postgres" && database.Scheme != "postgresql") {
		t.Fatal("component fixture requires a PostgreSQL URL")
	}
	query := database.Query()
	query.Set("search_path", pool.Config().ConnConfig.RuntimeParams["search_path"])
	database.RawQuery = query.Encode()
	ledger := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if err := json.NewEncoder(w).Encode(privacy.Page{}); err != nil {
			t.Error(err)
		}
	}))
	defer ledger.Close()
	settings := map[string]string{
		"ENV": "test", "MEDIA_REPAIR_ENABLED": "true", "MEDIA_REPAIR_DATABASE_URL": database.String(),
		"MEDIA_REPAIR_BUCKET": bucket, "MEDIA_REPAIR_S3_ENDPOINT": endpoint, "MEDIA_REPAIR_S3_ACCESS_KEY": access,
		"MEDIA_REPAIR_S3_SECRET_KEY": secret, "MEDIA_REPAIR_USERS_URL": ledger.URL, "MEDIA_REPAIR_USERS_TOKEN": strings.Repeat("fixture-", 4),
	}
	for name, value := range settings {
		t.Setenv(name, value)
	}
	invoke := func(mode string) repairrun.Summary {
		t.Helper()
		var output bytes.Buffer
		if err := run(t.Context(), []string{mode, "--grace=1s", "--retention=1s"}, &output, io.Discard); err != nil {
			t.Fatal(err)
		}
		var result repairrun.Summary
		if err := json.Unmarshal(output.Bytes(), &result); err != nil {
			t.Fatal(err)
		}

		return result
	}
	if result := invoke("--observe"); result.Observed != 1 {
		t.Fatal("command did not persist the observation", result)
	}
	var findings int
	if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM media_repair_findings WHERE bucket=$1`, bucket).Scan(&findings); err != nil || findings != 1 {
		t.Fatal("command wrote outside its restored schema", err)
	}
	time.Sleep(1100 * time.Millisecond)
	if result := invoke("--apply"); result.Erased != 1 {
		t.Fatal("command did not repair the copy", result)
	}
	if result := invoke("--apply"); result.Scanned != 0 {
		t.Error("command repeated a completed repair", result)
	}
	versions, err := sdk.ListObjectVersions(t.Context(), &s3.ListObjectVersionsInput{
		Bucket: &bucket,
		Prefix: &key,
	})
	if err != nil || len(versions.Versions) != 0 || len(versions.DeleteMarkers) != 0 {
		t.Error("command retained historical bytes", err)
	}
}
