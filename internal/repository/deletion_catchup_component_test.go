//go:build component

package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/overmindv/media/internal/apperror"
	"github.com/overmindv/media/internal/privacy"
)

type catchupRepository struct {
	*Postgres
	stop    context.CancelFunc
	checked bool
	t       *testing.T
}

//nolint:paralleltest // Миграции Parker меняют глобальное состояние Goose.
func TestDeletedOwnerSessionIsHiddenAfterCatchup(t *testing.T) {
	base := componentRepository(t)
	file := completeFixture(t, base)
	guarded := NewWithDeletionSync(base.pool, false)
	request := uuid.NewString()
	page := privacy.Page{Watermark: 1, NextAfter: 1, Events: []privacy.Deletion{{
		EventID: request, EventType: "user.deleted.v1", SchemaVersion: 1,
		AggregateID: file.OwnerUserID, AggregateVersion: 1, OccurredAt: time.Now().UTC(),
		Payload: privacy.Payload{UserID: file.OwnerUserID, RequestID: request, Tombstone: true},
	}}}
	if err := guarded.SaveDeletionPage(t.Context(), 0, page, time.Now()); err != nil {
		t.Error(err)

		return
	}
	if err := guarded.DeletionReady(t.Context()); err != nil {
		t.Error("complete ledger stayed closed", err)
	}
	session, err := guarded.GetUploadSession(t.Context(), file.ID)
	var public *apperror.Error
	if !errors.As(err, &public) || public.Code != apperror.FileNotFound || session.FileID != "" || session.ObjectKey != "" {
		t.Error("deleted owner session exposed", err)
	}
}

func (s *catchupRepository) EraseOwnerBatch(ctx context.Context, _ time.Time, _ time.Duration) (int, error) {
	if err := s.DeletionReady(ctx); err != nil {
		s.t.Error("cleanup started before a complete ledger", err)
	}
	s.checked = true
	s.stop()

	return 0, ctx.Err()
}

//nolint:paralleltest // Миграции Parker меняют глобальное состояние Goose.
func TestDeletionConsumerCatchesUpOnPostgres(t *testing.T) {
	for _, total := range []int64{2001, 10000} {
		t.Run(strconv.FormatInt(total, 10), func(t *testing.T) {
			base := componentRepository(t)
			now := time.Now().UTC().Truncate(time.Microsecond)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				after, err := strconv.ParseInt(r.URL.Query().Get("after"), 10, 64)
				if err != nil || after < 0 || after > total {
					w.WriteHeader(http.StatusBadRequest)

					return
				}
				page := privacy.Page{Watermark: total, NextAfter: min(total, after+100)}
				for id := after + 1; id <= page.NextAfter; id++ {
					request := fmt.Sprintf("6e3ec8c1-f092-4fe7-8501-%012x", id)
					owner := fmt.Sprintf("dd78b54d-98e9-4ebe-b353-%012x", id)
					page.Events = append(page.Events, privacy.Deletion{
						EventID: request, EventType: "user.deleted.v1", SchemaVersion: 1,
						AggregateID: owner, AggregateVersion: 1, OccurredAt: now,
						Payload: privacy.Payload{UserID: owner, RequestID: request, Tombstone: true},
					})
				}
				if err := json.NewEncoder(w).Encode(page); err != nil {
					t.Error(err)
				}
			}))
			defer server.Close()
			client, clientErr := privacy.NewClient(server.URL, uuid.NewString(), true)
			if clientErr != nil {
				t.Error(clientErr)

				return
			}
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			store := &catchupRepository{Postgres: NewWithDeletionSync(base.pool, false), stop: cancel, t: t}
			if err := store.DeletionReady(ctx); err == nil {
				t.Error("cold start opened readiness")
			}
			start := time.Now()
			if err := privacy.Consume(ctx, client, store, 7*24*time.Hour, slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
				t.Error(err)
			}
			position, watermark, err := store.DeletionPosition(t.Context())
			if err != nil || position != total || watermark != total || !store.checked {
				t.Errorf("position=%d watermark=%d cleanup=%v error=%v", position, watermark, store.checked, err)
			}
			var count int64
			if err := base.pool.QueryRow(t.Context(), "SELECT count(*) FROM media_deleted_owners").Scan(&count); err != nil || count != total {
				t.Error("tombstones missing", count, err)
			}
			if err := store.DeletionReady(t.Context()); err == nil {
				t.Error("shutdown left readiness open")
			}
			t.Logf("events=%d duration=%s", total, time.Since(start))
		})
	}
}
