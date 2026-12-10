package privacy

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

type ledgerFixture struct {
	position    int64
	pages       int
	invalidated bool
}

func (s *ledgerFixture) DeletionPosition(_ context.Context) (int64, int64, error) {
	return s.position, 0, nil
}
func (s *ledgerFixture) SaveDeletionPage(_ context.Context, after int64, page Page, _ time.Time) error {
	if after != s.position {
		return ErrUnavailable
	}
	s.position = page.NextAfter
	s.pages++

	return nil
}
func (*ledgerFixture) EraseOwnerBatch(context.Context, time.Time, time.Duration) (int, error) {
	return 0, nil
}
func (*ledgerFixture) ClaimOwnerAcknowledgements(context.Context) ([]Acknowledgement, error) {
	return nil, nil
}
func (*ledgerFixture) FinishOwnerAcknowledgement(context.Context, Acknowledgement, bool) error {
	return nil
}
func (s *ledgerFixture) InvalidateDeletionSync() { s.invalidated = true }

func TestSyncDoesNotSkipIncompleteLedger(t *testing.T) {
	t.Parallel()
	store := &ledgerFixture{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if err := json.NewEncoder(w).Encode(Page{
			Watermark: 2,
			NextAfter: 1,
			Events:    []Deletion{deletion()},
		}); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()
	client, err := NewClient(server.URL, testToken, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := Sync(t.Context(), client, store, 1, time.Now()); err == nil || store.position != 1 {
		t.Error("incomplete ledger marked ready")
	}
	server.Close()
	if err := PollOnce(t.Context(), client, store, 7*24*time.Hour); err == nil || !store.invalidated {
		t.Error("lost ledger did not close the read barrier")
	}
}
