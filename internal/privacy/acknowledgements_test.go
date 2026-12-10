package privacy

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

type acknowledgementFixture struct {
	ledgerFixture
	mu        sync.Mutex
	batch     []Acknowledgement
	delivered int
	failed    int
	claimed   bool
	deadline  time.Time
}

func (s *acknowledgementFixture) ClaimOwnerAcknowledgements(ctx context.Context) ([]Acknowledgement, error) {
	s.claimed = true
	s.deadline, _ = ctx.Deadline()

	return s.batch, nil
}

type acknowledgementTransport func(*http.Request) (*http.Response, error)

func (f acknowledgementTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestAcknowledgementDeadlines(t *testing.T) {
	t.Parallel()
	store := &acknowledgementFixture{
		batch: []Acknowledgement{{
			RequestID: uuid.NewString(),
			State:     statePolicyPending,
		}},
	}
	client, err := NewClient("https://users.example.test", testToken, false)
	if err != nil {
		t.Fatal(err)
	}
	client.http.Transport = acknowledgementTransport(func(r *http.Request) (*http.Response, error) {
		deadline, ok := r.Context().Deadline()
		if left := time.Until(deadline); !ok || left <= 0 || left > 2*time.Second {
			t.Error("HTTP deadline missing or exceeds 2 seconds", left)
		}

		return &http.Response{
			StatusCode: http.StatusNoContent,
			Body:       http.NoBody,
		}, nil
	})
	if err := DeliverAcknowledgements(t.Context(), client, store); err != nil {
		t.Fatal(err)
	}
	if budget := time.Until(store.deadline); budget <= 0 || budget > 12*time.Second {
		t.Error("batch deadline missing or exceeds 12 seconds", budget)
	}
}

func (s *acknowledgementFixture) FinishOwnerAcknowledgement(_ context.Context, _ Acknowledgement, delivered bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if delivered {
		s.delivered++
	} else {
		s.failed++
	}

	return nil
}

func TestAcknowledgementFailureDoesNotStopBatch(t *testing.T) {
	t.Parallel()
	store := &acknowledgementFixture{}
	for range AcknowledgementBatch {
		store.batch = append(store.batch, Acknowledgement{
			RequestID: uuid.NewString(),
			State:     statePolicyPending,
		})
	}
	failedPath := "/internal/privacy/deletions/" + store.batch[0].RequestID + "/ack"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == failedPath {
			w.WriteHeader(http.StatusServiceUnavailable)

			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, testToken, true)
	if err != nil {
		t.Fatal(err)
	}
	err = DeliverAcknowledgements(t.Context(), client, store)
	if !errors.Is(err, ErrAcknowledgementUnavailable) || store.delivered != 19 || store.failed != 1 {
		t.Error("one failure blocked the batch", err, store.delivered, store.failed)
	}
}

func TestAcknowledgementCancellationBoundsWorkers(t *testing.T) {
	t.Parallel()
	store := &acknowledgementFixture{}
	for range AcknowledgementBatch {
		store.batch = append(store.batch, Acknowledgement{
			RequestID: uuid.NewString(),
			State:     statePolicyPending,
		})
	}
	var mu sync.Mutex
	active, peak := 0, 0
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		mu.Lock()
		active++
		peak = max(peak, active)
		mu.Unlock()
		select {
		case <-r.Context().Done():
		case <-time.After(500 * time.Millisecond):
		}
		mu.Lock()
		active--
		mu.Unlock()
	}))
	defer server.Close()
	client, err := NewClient(server.URL, testToken, true)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := DeliverAcknowledgements(ctx, client, store); err == nil {
		t.Error("canceled delivery succeeded")
	}
	mu.Lock()
	if peak > 4 {
		t.Errorf("peak concurrency=%d", peak)
	}
	mu.Unlock()
	if time.Since(start) > 2*time.Second {
		t.Error("canceled delivery did not stop")
	}
}

func TestInitialSyncDoesNotWaitForAcknowledgements(t *testing.T) {
	t.Parallel()
	store := &acknowledgementFixture{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"watermark":0,"next_after":0,"events":[]}`))
	}))
	defer server.Close()
	client, err := NewClient(server.URL, testToken, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := InitialSync(t.Context(), client, store); err != nil || store.claimed || store.invalidated {
		t.Error("initial ledger sync depends on acknowledgement delivery", err)
	}
}
