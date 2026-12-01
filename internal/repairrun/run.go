package repairrun

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/overmindv/media/internal/domain"
	"github.com/overmindv/media/internal/repair"
	"github.com/overmindv/media/internal/repository"
)

type Objects interface {
	VerifyRepairBucket(context.Context, string) error
	RepairPage(context.Context, string, string, string, int) (repair.ObjectPage, error)
	RepairSnapshot(context.Context, string, string) (repair.Snapshot, error)
	DeleteRepairVersions(context.Context, string, string, repair.Snapshot) error
}

const originalsPrefix = "originals/"
const variantsPrefix = "variants/"

type Runner struct {
	Repository *repository.Postgres
	Objects    Objects
	Bucket     string
	Now        func() time.Time
	Grace      time.Duration
	Retention  time.Duration
}

type Summary struct {
	Scanned   int    `json:"scanned"`
	Observed  int    `json:"observed"`
	Waiting   int    `json:"waiting"`
	Erased    int    `json:"erased"`
	Blocked   int    `json:"blocked"`
	Changed   int    `json:"changed"`
	NextAfter string `json:"next_after,omitempty"`
}

func (r Runner) Observe(ctx context.Context, prefix, after string, limit int) (Summary, error) {
	var result Summary
	if limit < 1 || limit > repair.BatchSize || (prefix != originalsPrefix && prefix != variantsPrefix && prefix != domain.PublicVariantPrefix) ||
		(after != "" && !strings.HasPrefix(after, prefix)) {
		return result, repair.ErrUnsafe
	}
	if err := r.Objects.VerifyRepairBucket(ctx, r.Bucket); err != nil {
		return result, err
	}
	metadataKeys, err := r.Repository.RepairKeys(ctx, prefix, after, limit)
	if err != nil {
		return result, err
	}
	page, err := r.Objects.RepairPage(ctx, r.Bucket, prefix, after, limit)
	if err != nil {
		return result, err
	}
	keys := append(metadataKeys, page.Keys...)
	slices.Sort(keys)
	keys = slices.Compact(keys)
	if len(keys) > limit {
		keys = keys[:limit]
	}
	metadata, err := r.Repository.RepairMetadataBatch(ctx, keys, r.Now())
	if err != nil {
		return result, err
	}
	for _, key := range keys {
		snapshot, cached := page.Snapshots[key]
		if !cached {
			var readErr error
			snapshot, readErr = r.Objects.RepairSnapshot(ctx, r.Bucket, key)
			if readErr != nil {
				return result, readErr
			}
		}
		kind := repair.Classify(metadata[key], snapshot)
		if kind != "" {
			if err := r.Repository.ObserveRepair(ctx, r.Bucket, key, kind, snapshot, r.Now()); err != nil {
				return result, err
			}
			result.Observed++
		}
		result.Scanned++
		result.NextAfter = key
	}

	return result, nil
}

func (r Runner) Apply(ctx context.Context, prefix string, limit int) (Summary, error) {
	var result Summary
	if prefix != originalsPrefix && prefix != variantsPrefix && prefix != domain.PublicVariantPrefix {
		return result, repair.ErrUnsafe
	}
	if err := r.Objects.VerifyRepairBucket(ctx, r.Bucket); err != nil {
		return result, err
	}
	ids, err := r.Repository.PendingRepairs(ctx, r.Bucket, prefix, r.Now(), r.Grace, r.Retention, limit)
	if err != nil {
		return result, err
	}
	for _, id := range ids {
		result.Scanned++
		finding, err := r.Repository.Finding(ctx, id)
		if err != nil {
			return result, err
		}
		if finding.Bucket != r.Bucket {
			return result, repair.ErrUnsafe
		}
		snapshot, err := r.Objects.RepairSnapshot(ctx, r.Bucket, finding.Key)
		if err != nil {
			return result, err
		}
		action, err := r.Repository.PrepareRepair(ctx, id, snapshot, r.Now(), r.Grace, r.Retention)
		if errors.Is(err, repair.ErrChanged) {
			metadata, readErr := r.Repository.RepairMetadata(ctx, finding.Key, r.Now())
			if readErr != nil {
				return result, readErr
			}
			if kind := repair.Classify(metadata, snapshot); kind != "" {
				if observeErr := r.Repository.ObserveRepair(ctx, r.Bucket, finding.Key, kind, snapshot, r.Now()); observeErr != nil {
					return result, observeErr
				}
			}
			result.Changed++

			continue
		}
		if err != nil {
			return result, err
		}
		switch action {
		case "retired":
			err := r.Repository.CompleteRepair(ctx, id, r.Now(), func(locked repair.Finding) error {
				return r.Objects.DeleteRepairVersions(ctx, r.Bucket, locked.Key, locked.Versions)
			})
			if err != nil {
				if auditErr := r.Repository.RepairFailed(ctx, id, r.Now()); auditErr != nil {
					return result, auditErr
				}

				return result, err
			}
			finished, err := r.Repository.Finding(ctx, id)
			if err != nil {
				return result, err
			}
			if finished.Result == "erased" {
				result.Erased++
			} else {
				result.Blocked++
			}
		case "missing_blocked", "used":
			result.Blocked++
		case "changed":
			result.Changed++
		default:
			result.Waiting++
		}
	}

	return result, nil
}
