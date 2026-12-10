package privacy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

var testToken = strings.Repeat("fixture-", 4)

func deletion() Deletion {
	return Deletion{
		EventID:          "6e3ec8c1-f092-4fe7-8501-c9573f6b7412",
		EventType:        "user.deleted.v1",
		SchemaVersion:    1,
		AggregateID:      "dd78b54d-98e9-4ebe-b353-52e6f427d435",
		AggregateVersion: 2,
		OccurredAt:       time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
		Payload: Payload{
			UserID:    "dd78b54d-98e9-4ebe-b353-52e6f427d435",
			RequestID: "6e3ec8c1-f092-4fe7-8501-c9573f6b7412",
			Tombstone: true,
		},
	}
}

func TestFetchDeletionLedgerWithStableWatermark(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/internal/privacy/deletions" || r.URL.Query().Get("after") != "7" ||
			r.URL.Query().Get("watermark") != "8" || r.URL.Query().Get("limit") != "100" ||
			r.Header.Get("X-Privacy-Service-Token") != testToken {
			t.Error("invalid deletion ledger request")
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(Page{
			Watermark: 8,
			NextAfter: 8,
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
	page, err := client.Fetch(t.Context(), 7, 8)
	if err != nil || len(page.Events) != 1 || page.NextAfter != 8 {
		t.Fatal("ledger page was not preserved", err)
	}
}

func TestInvalidDeletionPagesFailClosed(t *testing.T) {
	t.Parallel()

	for _, example := range []struct {
		name      string
		watermark int64
		change    func(*Page)
	}{
		{
			name:   "watermark changed",
			change: func(p *Page) { p.Watermark++ },
		},
		{
			name:   "cursor jumped",
			change: func(p *Page) { p.NextAfter = 9 },
		},
		{
			name:   "cursor did not move",
			change: func(p *Page) { p.NextAfter = 7 },
		},
		{
			name:   "empty page skipped deletion",
			change: func(p *Page) { p.Events = nil },
		},
		{
			name:   "wrong event",
			change: func(p *Page) { p.Events[0].EventType = "user.updated.v1" },
		},
		{
			name:   "wrong schema",
			change: func(p *Page) { p.Events[0].SchemaVersion = 2 },
		},
		{
			name:   "wrong subject",
			change: func(p *Page) { p.Events[0].Payload.UserID = p.Events[0].EventID },
		},
		{
			name:   "wrong request",
			change: func(p *Page) { p.Events[0].Payload.RequestID = p.Events[0].AggregateID },
		},
		{
			name:   "no tombstone",
			change: func(p *Page) { p.Events[0].Payload.Tombstone = false },
		},
		{
			name:   "no time",
			change: func(p *Page) { p.Events[0].OccurredAt = time.Time{} },
		},
		{
			name:   "no version",
			change: func(p *Page) { p.Events[0].AggregateVersion = 0 },
		},
		{
			name:      "duplicate",
			watermark: 9,
			change:    func(p *Page) { p.Watermark, p.NextAfter = 9, 9; p.Events = append(p.Events, p.Events[0]) },
		},
	} {
		t.Run(example.name, func(t *testing.T) {
			t.Parallel()

			page := Page{
				Watermark: 8,
				NextAfter: 8,
				Events:    []Deletion{deletion()},
			}
			example.change(&page)
			watermark := int64(8)
			if example.watermark != 0 {
				watermark = example.watermark
			}
			if page.Valid(7, watermark) {
				t.Error("invalid deletion page accepted")
			}
		})
	}
}

func TestDeletionHTTPFailuresDoNotExposeResponses(t *testing.T) {
	t.Parallel()

	for _, body := range []string{
		`{"watermark":0,"next_after":0,"events":[],"private":"` + testToken + `"}`,
		`{"watermark":0,"next_after":0,"events":[]} {}`,
		strings.Repeat("x", maxPageBytes+1),
	} {
		t.Run(fmt.Sprint(len(body)), func(t *testing.T) {
			t.Parallel()

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(body))
			}))
			defer server.Close()
			client, err := NewClient(server.URL, testToken, true)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := client.Fetch(t.Context(), 0, 0); !errors.Is(err, ErrUnavailable) || strings.Contains(err.Error(), testToken) {
				t.Error("invalid response was accepted or exposed")
			}
		})
	}
}

func TestDeletionClientDoesNotFollowRedirects(t *testing.T) {
	t.Parallel()

	var requests atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests.Add(1) }))
	defer target.Close()
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer source.Close()
	client, err := NewClient(source.URL, testToken, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Fetch(t.Context(), 0, 0); !errors.Is(err, ErrUnavailable) || requests.Load() != 0 {
		t.Error("redirected privacy credentials")
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := client.Fetch(canceled, 0, 0); !errors.Is(err, ErrUnavailable) {
		t.Error("canceled deletion fetch did not stop")
	}
}

func TestDeletionClientRejectsUnsafeConfiguration(t *testing.T) {
	t.Parallel()

	for _, address := range []string{"http://users", "https://user:password@users", "https://users?", "https://users/path", "https://users#fragment", "https://:443"} {
		t.Run(address, func(t *testing.T) {
			t.Parallel()

			if _, err := NewClient(address, testToken, false); err == nil {
				t.Error("unsafe deletion ledger URL accepted")
			}
		})
	}
	for _, token := range []string{"short", testToken + "\n", testToken + "\x7f"} {
		if _, err := NewClient("https://users", token, false); err == nil {
			t.Error("unsafe privacy service token accepted")
		}
	}
}

func TestDeletionAcknowledgementDoesNotClaimPendingErasure(t *testing.T) {
	t.Parallel()

	for _, state := range []string{stateCompleted, statePolicyPending} {
		t.Run(state, func(t *testing.T) {
			t.Parallel()

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/internal/privacy/deletions/"+deletion().EventID+"/ack" ||
					r.Header.Get("X-Privacy-Service-Token") != testToken {
					t.Error("invalid deletion acknowledgement request")
				}
				var body struct {
					State     string `json:"state"`
					ErrorCode string `json:"error_code"`
				}
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
				}
				if (state == stateCompleted && (body.State != state || body.ErrorCode != "")) ||
					(state == statePolicyPending && (body.State != stateFailed || body.ErrorCode != state)) {
					t.Error("pending erasure was reported as completed")
				}
				w.WriteHeader(http.StatusNoContent)
			}))
			defer server.Close()
			client, err := NewClient(server.URL, testToken, true)
			if err != nil {
				t.Fatal(err)
			}
			if err := client.Acknowledge(t.Context(), deletion().EventID, state); err != nil {
				t.Error(err)
			}
			if err := client.Acknowledge(t.Context(), "../bad", state); !errors.Is(err, ErrUnavailable) {
				t.Error("untrusted request ID accepted")
			}
		})
	}
}
