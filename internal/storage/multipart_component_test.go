//go:build component

package storage

import (
	"errors"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"
	"github.com/overmindv/media/internal/config"
	"github.com/overmindv/media/internal/domain"
	"github.com/overmindv/media/internal/service"
)

const multipartFixture = "fixture"

func TestMinIOMultipartRecovery(t *testing.T) {
	t.Parallel()
	endpoint := os.Getenv("DELIVERY_TEST_S3_URL")
	if endpoint == "" {
		t.Skip("dedicated MinIO is required")
	}
	ctx := t.Context()
	s, err := NewS3(ctx, config.S3{
		Region:         "us-east-1",
		Endpoint:       endpoint,
		PublicEndpoint: endpoint,
		PathStyle:      true,
		AccessKey:      os.Getenv("DELIVERY_TEST_S3_ACCESS_KEY"),
		SecretKey:      os.Getenv("DELIVERY_TEST_S3_SECRET_KEY"),
	})
	if err != nil {
		t.Fatal(err)
	}
	const bucket = "media-quarantine"
	start := func() (string, string, []domain.CompletedPart) {
		key := "uploads/" + uuid.NewString()
		id, err := s.CreateMultipart(ctx, bucket, key, "application/octet-stream")
		if err != nil {
			t.Fatal(err)
		}
		part, err := s.client.UploadPart(ctx, &s3.UploadPartInput{
			Bucket:     aws.String(bucket),
			Key:        aws.String(key),
			UploadId:   aws.String(id),
			PartNumber: aws.Int32(1),
			Body:       strings.NewReader(multipartFixture),
		})
		if err != nil {
			t.Fatal(err)
		}

		return key, id, []domain.CompletedPart{{
			PartNumber: 1,
			ETag:       aws.ToString(part.ETag),
		}}
	}
	key, id, parts := start()
	if err := s.CompleteMultipart(ctx, bucket, key, id, parts); err != nil {
		t.Fatal(err)
	}
	if err := s.CompleteMultipart(ctx, bucket, key, id, parts); !errors.Is(err, service.ErrMultipartMissing) {
		t.Error("repeat complete should report the consumed multipart ID", err)
	}
	if result, err := s.Head(ctx, bucket, key); err != nil || result.SizeBytes != 7 {
		t.Error("completed object was not recoverable", result.SizeBytes, err)
	}

	key, id, _ = start()
	for range 2 {
		if err := s.AbortMultipart(ctx, bucket, key, id); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.client.ListParts(ctx, &s3.ListPartsInput{
		Bucket:   aws.String(bucket),
		Key:      aws.String(key),
		UploadId: aws.String(id),
	}); !isMissingUpload(err) {
		t.Error("aborted multipart upload still exists", err)
	}
}

func TestMinIOQuotaSignedPart(t *testing.T) {
	t.Parallel()
	endpoint := os.Getenv("DELIVERY_TEST_S3_URL")
	if endpoint == "" {
		t.Skip("dedicated MinIO is required")
	}
	ctx := t.Context()
	s, err := NewS3(ctx, config.S3{
		Region:         "us-east-1",
		Endpoint:       endpoint,
		PublicEndpoint: endpoint,
		PathStyle:      true,
		AccessKey:      os.Getenv("DELIVERY_TEST_S3_ACCESS_KEY"),
		SecretKey:      os.Getenv("DELIVERY_TEST_S3_SECRET_KEY"),
	})
	if err != nil {
		t.Fatal(err)
	}
	const bucket = "media-quarantine"
	key := "uploads/" + uuid.NewString()
	id, err := s.CreateMultipart(ctx, bucket, key, "application/octet-stream")
	if err != nil {
		t.Fatal(err)
	}
	url, err := s.PresignPart(ctx, bucket, key, id, 1, 7, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{
		Timeout: 5 * time.Second,
	}
	for _, data := range []string{"too many bytes", multipartFixture} {
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, url, strings.NewReader(data))
		if err != nil {
			t.Fatal("build test request")
		}
		res, err := client.Do(req)
		if err != nil {
			t.Fatal("send test upload")
		}
		_ = res.Body.Close()
		if data == multipartFixture && res.StatusCode != http.StatusOK {
			t.Error("presigned exact-length part rejected", res.StatusCode)
		}
		if data != multipartFixture && res.StatusCode < 400 {
			t.Error("presigned part accepted a different length", res.StatusCode)
		}
	}
	if err := s.AbortMultipart(ctx, bucket, key, id); err != nil {
		t.Fatal(err)
	}
}
