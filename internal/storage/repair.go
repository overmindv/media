package storage

import (
	"context"
	"slices"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/overmindv/media/internal/repair"
)

func (s *S3) VerifyRepairBucket(ctx context.Context, bucket string) error {
	state, err := s.client.GetBucketVersioning(ctx, &s3.GetBucketVersioningInput{
		Bucket: aws.String(bucket),
	})
	if err != nil || state.Status != types.BucketVersioningStatusEnabled {
		return repair.ErrUnsafe
	}

	return nil
}

func (s *S3) RepairPage(ctx context.Context, bucket, prefix, after string, limit int) (repair.ObjectPage, error) {
	if limit < 1 || limit > repair.BatchSize {
		return repair.ObjectPage{}, repair.ErrUnsafe
	}
	page, err := s.client.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{
		Bucket:    aws.String(bucket),
		Prefix:    aws.String(prefix),
		KeyMarker: aws.String(after),
		MaxKeys:   aws.Int32(1000),
	})
	if err != nil {
		return repair.ObjectPage{}, err
	}
	keys := make(map[string]bool)
	grouped := make(map[string]repair.Snapshot)
	for _, item := range page.Versions {
		if key := aws.ToString(item.Key); key > after {
			keys[key] = true
			grouped[key] = append(grouped[key], repair.Version{
				ID:         aws.ToString(item.VersionId),
				ETag:       aws.ToString(item.ETag),
				ModifiedAt: aws.ToTime(item.LastModified),
				Size:       aws.ToInt64(item.Size),
				Latest:     aws.ToBool(item.IsLatest),
			})
		}
	}
	for _, item := range page.DeleteMarkers {
		if key := aws.ToString(item.Key); key > after {
			keys[key] = true
			grouped[key] = append(grouped[key], repair.Version{
				ID:         aws.ToString(item.VersionId),
				ModifiedAt: aws.ToTime(item.LastModified),
				Latest:     aws.ToBool(item.IsLatest),
				Marker:     true,
			})
		}
	}
	result := make([]string, 0, len(keys))
	for key := range keys {
		if !repair.ValidKey(key) || !strings.HasPrefix(key, prefix) {
			return repair.ObjectPage{}, repair.ErrUnsafe
		}
		result = append(result, key)
	}
	slices.Sort(result)
	if len(result) > limit {
		result = result[:limit]
	}
	if len(result) == 0 && aws.ToBool(page.IsTruncated) {
		return repair.ObjectPage{}, repair.ErrUnsafe
	}
	ready := make(map[string]repair.Snapshot, len(result))
	for _, key := range result {
		if grouped[key].Valid() && (!aws.ToBool(page.IsTruncated) || aws.ToString(page.NextKeyMarker) != key) {
			ready[key] = grouped[key]
		}
	}

	return repair.ObjectPage{
		Keys:      result,
		Snapshots: ready,
	}, nil
}

func (s *S3) RepairSnapshot(ctx context.Context, bucket, key string) (repair.Snapshot, error) {
	if !repair.ValidKey(key) {
		return nil, repair.ErrUnsafe
	}
	page, err := s.client.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{
		Bucket:  aws.String(bucket),
		Prefix:  aws.String(key),
		MaxKeys: aws.Int32(repair.MaxVersions),
	})
	if err != nil {
		return nil, err
	}
	if aws.ToBool(page.IsTruncated) && aws.ToString(page.NextKeyMarker) == key {
		return nil, repair.ErrUnsafe
	}
	result := make(repair.Snapshot, 0)
	for _, item := range page.Versions {
		if aws.ToString(item.Key) == key {
			result = append(result, repair.Version{
				ID:         aws.ToString(item.VersionId),
				ETag:       aws.ToString(item.ETag),
				ModifiedAt: aws.ToTime(item.LastModified),
				Size:       aws.ToInt64(item.Size),
				Latest:     aws.ToBool(item.IsLatest),
			})
		}
	}
	for _, item := range page.DeleteMarkers {
		if aws.ToString(item.Key) == key {
			result = append(result, repair.Version{
				ID:         aws.ToString(item.VersionId),
				ModifiedAt: aws.ToTime(item.LastModified),
				Latest:     aws.ToBool(item.IsLatest),
				Marker:     true,
			})
		}
	}
	if !result.Valid() {
		return nil, repair.ErrUnsafe
	}

	return result, nil
}

func (s *S3) DeleteRepairVersions(ctx context.Context, bucket, key string, expected repair.Snapshot) error {
	if !repair.ValidKey(key) || !expected.Valid() {
		return repair.ErrUnsafe
	}
	if err := s.VerifyRepairBucket(ctx, bucket); err != nil {
		return err
	}
	current, err := s.RepairSnapshot(ctx, bucket, key)
	if err != nil {
		return err
	}
	if !current.SubsetOf(expected) {
		return repair.ErrChanged
	}
	// Сначала удаляем данные, потом маркеры: старые байты не должны стать видимыми.
	slices.SortStableFunc(current, func(a, b repair.Version) int {
		if a.Marker != b.Marker {
			if a.Marker {
				return 1
			}

			return -1
		}
		if a.Latest != b.Latest {
			if a.Latest {
				return 1
			}

			return -1
		}

		return a.ModifiedAt.Compare(b.ModifiedAt)
	})
	for _, version := range current {
		_, deleteErr := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{
			Bucket:    aws.String(bucket),
			Key:       aws.String(key),
			VersionId: aws.String(version.ID),
		})
		if deleteErr != nil {
			return deleteErr
		}
	}
	remaining, err := s.RepairSnapshot(ctx, bucket, key)
	if err != nil {
		return err
	}
	if len(remaining) != 0 {
		return repair.ErrChanged
	}

	return nil
}
