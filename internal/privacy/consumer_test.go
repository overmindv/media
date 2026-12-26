package privacy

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
	"sync/atomic"
	"testing"
	"time"
)

type catchupFixture struct {
	ledgerFixture
	watermark int64
	stop      context.CancelFunc
	erases    int
	ackFailed bool
	eraseErr  error
}

func (s *catchupFixture) DeletionPosition(context.Context) (int64, int64, error) {
	return s.position, s.watermark, nil
}

func (s *catchupFixture) SaveDeletionPage(ctx context.Context, after int64, page Page, now time.Time) error {
	if err := s.ledgerFixture.SaveDeletionPage(ctx, after, page, now); err != nil {
		return err
	}
	s.watermark = page.Watermark
	s.invalidated = page.NextAfter != page.Watermark

	return nil
}

func TestCatchupWatermarkChanges(t *testing.T) {
	t.Parallel()
	for _, next := range []int64{2000, 2002} {
		t.Run(strconv.FormatInt(next, 10), func(t *testing.T) {
			t.Parallel()
			first, second := catchupClient(t, 2001), catchupClient(t, next)
			if first == nil || second == nil {
				return
			}
			store := &catchupFixture{}
			if err := Sync(t.Context(), first, store, 1, time.Now()); !errors.Is(err, ErrIncomplete) {
				t.Error("first bounded pass did not preserve progress", err)
			}
			err := InitialSync(t.Context(), second, store)
			if next < 2001 {
				if !errors.Is(err, ErrUnavailable) || store.position != 100 || !store.invalidated {
					t.Error("regressed watermark accepted", err, store.position)
				}

				return
			}
			if err != nil || store.position != next || store.invalidated {
				t.Error("new watermark did not resume from checkpoint", err, store.position)
			}
		})
	}
}

func (s *catchupFixture) ClaimOwnerAcknowledgements(context.Context) ([]Acknowledgement, error) {
	if s.ackFailed {
		return nil, ErrAcknowledgementUnavailable
	}

	return nil, nil
}

func (s *catchupFixture) EraseOwnerBatch(context.Context, time.Time, time.Duration) (int, error) {
	s.erases++
	if s.stop != nil {
		s.stop()
	}

	return 0, s.eraseErr
}

func catchupClient(tb testing.TB, total int64) *Client {
	tb.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		after, err := strconv.ParseInt(r.URL.Query().Get("after"), 10, 64)
		if err != nil || after < 0 || after > total || r.URL.Query().Get("limit") != "100" {
			w.WriteHeader(http.StatusBadRequest)

			return
		}
		page := Page{Watermark: total, NextAfter: min(total, after+100)}
		for id := after + 1; id <= page.NextAfter; id++ {
			event := deletion()
			event.EventID = fmt.Sprintf("6e3ec8c1-f092-4fe7-8501-%012x", id)
			event.AggregateID = fmt.Sprintf("dd78b54d-98e9-4ebe-b353-%012x", id)
			event.Payload.RequestID, event.Payload.UserID = event.EventID, event.AggregateID
			page.Events = append(page.Events, event)
		}
		if err := json.NewEncoder(w).Encode(page); err != nil {
			tb.Error(err)
		}
	}))
	tb.Cleanup(server.Close)
	client, err := NewClient(server.URL, testToken, true)
	if err != nil {
		tb.Error(err)

		return nil
	}

	return client
}

func TestConsumeCatchesUpWithoutRestart(t *testing.T) {
	t.Parallel()
	for _, total := range []int64{2000, 2001, 10000} {
		t.Run(strconv.FormatInt(total, 10), func(t *testing.T) {
			t.Parallel()
			client := catchupClient(t, total)
			if client == nil {
				return
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			store := &catchupFixture{stop: cancel}
			if err := Consume(ctx, client, store, 7*24*time.Hour, slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
				t.Error(err)
			}
			if store.position != total || int64(store.pages) != (total+99)/100 || store.erases == 0 {
				t.Errorf("position=%d pages=%d erases=%d", store.position, store.pages, store.erases)
			}
			if !store.invalidated {
				t.Error("shutdown left the ledger ready")
			}
		})
	}
}

func TestIncompletePassDoesNotEraseOrDeliverACK(t *testing.T) {
	t.Parallel()
	client := catchupClient(t, 2001)
	if client == nil {
		return
	}
	store := &catchupFixture{ackFailed: true}
	err := PollOnce(t.Context(), client, store, 7*24*time.Hour)
	if !errors.Is(err, ErrIncomplete) || errors.Is(err, ErrAcknowledgementUnavailable) ||
		store.erases != 0 || !store.invalidated || store.position != 2000 {
		t.Error("incomplete pass performed cleanup or lost progress", err, store)
	}
	if err := InitialSync(t.Context(), client, store); err != nil || store.position != 2001 || store.invalidated {
		t.Error("next pass did not finish the ledger", err)
	}
}

func TestAcknowledgementAndCleanupFailures(t *testing.T) {
	t.Parallel()
	client := catchupClient(t, 0)
	if client == nil {
		return
	}
	store := &catchupFixture{ackFailed: true}
	if err := PollOnce(t.Context(), client, store, time.Hour); !errors.Is(err, ErrAcknowledgementUnavailable) ||
		errors.Is(err, ErrUnavailable) || store.invalidated || store.erases != 20 {
		t.Error("ACK failure invalidated a complete ledger or skipped cleanup", err)
	}
	store.eraseErr = errors.New("fixture cleanup failed")
	if err := PollOnce(t.Context(), client, store, time.Hour); !errors.Is(err, ErrUnavailable) {
		t.Error("cleanup failure was hidden by ACK failure", err)
	}
}

func TestConsumeBacksOffAndCancels(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, testToken, true)
	if err != nil {
		t.Error(err)

		return
	}
	ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
	defer cancel()
	store := &catchupFixture{}
	if err := Consume(ctx, client, store, time.Hour, slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
		t.Error(err)
	}
	if calls.Load() != 1 || !store.invalidated {
		t.Error("consumer did not back off or left the ledger ready", calls.Load())
	}
}

func TestConsumeCancelsActiveFetch(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer server.Close()
	client, err := NewClient(server.URL, testToken, true)
	if err != nil {
		t.Error(err)

		return
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	store := &catchupFixture{}
	start := time.Now()
	if err := Consume(ctx, client, store, time.Hour, slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
		t.Error(err)
	}
	if !store.invalidated || time.Since(start) > 2*time.Second {
		t.Error("shutdown did not cancel fetch and close readiness")
	}
}

func BenchmarkLedgerCatchup(b *testing.B) {
	for _, total := range []int64{2001, 10000} {
		b.Run(strconv.FormatInt(total, 10), func(b *testing.B) {
			client := catchupClient(b, total)
			if client == nil {
				return
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				store := &catchupFixture{}
				for {
					before := store.position
					err := InitialSync(b.Context(), client, store)
					if store.position > before && (errors.Is(err, ErrIncomplete) || errors.Is(err, ErrUnavailable)) {
						continue
					}
					if err != nil || store.position != total {
						b.Error("catch-up failed", err)
					}

					break
				}
			}
		})
	}
}
