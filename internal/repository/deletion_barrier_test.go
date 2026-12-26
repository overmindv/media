package repository

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/overmindv/media/internal/apperror"
	"github.com/overmindv/media/internal/domain"
)

func TestDeletionBarrierBlocksDirectCalls(t *testing.T) {
	t.Parallel()
	calls := map[string]func(context.Context, *Postgres) error{
		"quota": func(ctx context.Context, r *Postgres) error {
			_, err := r.ActiveSize(ctx, "")

			return err
		},
		"create": func(ctx context.Context, r *Postgres) error {
			return r.CreateUpload(ctx, domain.File{}, domain.UploadSession{}, domain.UploadQuota{})
		},
		"file": func(ctx context.Context, r *Postgres) error {
			_, err := r.GetFile(ctx, "")

			return err
		},
		"session": func(ctx context.Context, r *Postgres) error {
			_, err := r.GetUploadSession(ctx, "")

			return err
		},
		"object": func(ctx context.Context, r *Postgres) error {
			_, err := r.GetObjectKey(ctx, "", "")

			return err
		},
		"complete": func(ctx context.Context, r *Postgres) error {
			_, err := r.CompleteUpload(ctx, "", nil)

			return err
		},
		"public": func(ctx context.Context, r *Postgres) error {
			_, err := r.ResolvePublicFiles(ctx, nil, nil)

			return err
		},
		"attachment": func(ctx context.Context, r *Postgres) error {
			_, err := r.PublishedAttachmentKey(ctx, domain.PublishedAttachmentRef{})

			return err
		},
		"avatar": func(ctx context.Context, r *Postgres) error {
			return r.ReplaceAvatarBinding(ctx, "", nil)
		},
		"binding": func(ctx context.Context, r *Postgres) error {
			return r.ReplaceResourceBinding(ctx, domain.ResourceBinding{})
		},
		"check-binding": func(ctx context.Context, r *Postgres) error {
			return r.CheckResourceBindingFiles(ctx, domain.ResourceBinding{})
		},
		"catalog-binding": func(ctx context.Context, r *Postgres) error {
			_, err := r.CatalogLogoBinding(ctx, "")

			return err
		},
		"claim": func(ctx context.Context, r *Postgres) error {
			_, _, err := r.ClaimJob(ctx, false)

			return err
		},
		"process": func(ctx context.Context, r *Postgres) error {
			return r.MarkProcessing(ctx, domain.Job{})
		},
		"blob": func(ctx context.Context, r *Postgres) error {
			_, _, err := r.LinkCleanBlob(ctx, domain.Job{}, domain.File{}, "", "", true)

			return err
		},
		"variants": func(ctx context.Context, r *Postgres) error {
			return r.SaveVariants(ctx, domain.Job{}, "", nil)
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := NewWithDeletionSync(nil, false)
			for _, stamp := range []int64{0, time.Now().Add(-2 * time.Minute).UnixNano(), time.Now().Add(2 * time.Minute).UnixNano()} {
				r.deletionSynced.Store(stamp)
				var public *apperror.Error
				if err := call(t.Context(), r); !errors.As(err, &public) || public.Status != http.StatusServiceUnavailable {
					t.Errorf("stamp=%d error=%v", stamp, err)
				}
			}
		})
	}
}

func TestDeletionGuardFreshness(t *testing.T) {
	t.Parallel()
	r := NewWithDeletionSync(nil, false)
	r.deletionSynced.Store(time.Now().UnixNano())
	if err := r.guardDeletionSync(); err != nil {
		t.Error("fresh ledger rejected", err)
	}
	r.InvalidateDeletionSync()
	if err := r.guardDeletionSync(); err == nil {
		t.Error("invalidated ledger accepted")
	}
	if err := New(nil, false).guardDeletionSync(); err != nil {
		t.Error("disabled deletion sync changed local behavior", err)
	}
}
