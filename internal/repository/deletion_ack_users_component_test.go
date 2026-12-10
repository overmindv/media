//go:build component

package repository

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/overmindv/media/internal/privacy"
)

//nolint:paralleltest // Настоящий Users работает только с собственной тестовой схемой.
func TestAcknowledgementsWithLiveUsers(t *testing.T) {
	repo := componentRepository(t)
	base, token, users := startAcknowledgementUsers(t, repo)
	var failing string
	for i := range 45 {
		user, request := uuid.NewString(), uuid.NewString()
		if i == 0 {
			failing = request
		}
		if _, err := users.Exec(t.Context(), `INSERT INTO users(id,email,password_hash,username,created_at,updated_at,deleted_at)
			VALUES($1,$2,'unused-fixture-hash',$3,NOW(),NOW(),NOW())`, user, user+"@example.test", "u"+user[:8]); err != nil {
			t.Fatal(err)
		}
		if _, err := users.Exec(t.Context(), `INSERT INTO privacy_requests(id,user_id,session_id,security_version,kind,state,receipt_hash,confirmed_at)
			VALUES($1,$2,gen_random_uuid(),1,'delete','processing',decode(repeat('00',32),'hex'),NOW())`, request, user); err != nil {
			t.Fatal(err)
		}
		if _, err := users.Exec(t.Context(), `INSERT INTO privacy_owner_steps(request_id,owner,state,error_code)
			VALUES($1,'media','failed','processing_failed')`, request); err != nil {
			t.Fatal(err)
		}
		event := privacy.Deletion{
			EventID:          request,
			EventType:        "user.deleted.v1",
			SchemaVersion:    1,
			AggregateID:      user,
			AggregateVersion: 1,
			OccurredAt:       time.Now().UTC(),
			Payload: privacy.Payload{
				UserID:    user,
				RequestID: request,
				Tombstone: true,
			},
		}
		data, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := users.Exec(t.Context(), `INSERT INTO privacy_deletion_ledger(position,request_id,user_id,event)
			VALUES($1,$2,$3,$4)`, i+1, request, user, data); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := users.Exec(t.Context(), `UPDATE privacy_deletion_counter SET position=45`); err != nil {
		t.Fatal(err)
	}
	address, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(address)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/internal/privacy/deletions/"+failing+"/ack" {
			w.WriteHeader(http.StatusServiceUnavailable)

			return
		}
		proxy.ServeHTTP(w, r)
	}))
	defer server.Close()
	client, err := privacy.NewClient(server.URL, token, true)
	if err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, base+"/internal/privacy/deletions?after=0&watermark=0&limit=100", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("X-Privacy-Service-Token", token)
	response, err := (&http.Client{
		Timeout: time.Second,
	}).Do(request)
	if err != nil {
		t.Fatal("Users fixture ledger transport unavailable")
	}
	var page privacy.Page
	decodeErr := json.NewDecoder(response.Body).Decode(&page)
	_ = response.Body.Close()
	if response.StatusCode != http.StatusOK || decodeErr != nil || !page.Valid(0, 0) {
		t.Fatal("Users ledger response", response.StatusCode, "events", len(page.Events), "watermark", page.Watermark, "after", page.NextAfter, "decode", decodeErr)
	}
	started := time.Now()
	for range 4 {
		worker := NewWithDeletionSync(repo.pool, false)
		err = privacy.PollOnce(t.Context(), client, worker, 7*24*time.Hour)
		if err != nil && !errors.Is(err, privacy.ErrAcknowledgementUnavailable) {
			t.Fatal(err)
		}
		if errors.Is(err, privacy.ErrAcknowledgementUnavailable) {
			if readyErr := worker.DeletionReady(t.Context()); readyErr != nil {
				t.Fatal("ACK failure closed the fresh ledger barrier", readyErr)
			}
			var processed int
			if readErr := repo.pool.QueryRow(t.Context(), `SELECT count(*) FROM media_deleted_owners WHERE processed_at IS NOT NULL`).Scan(&processed); readErr != nil || processed < 40 {
				t.Fatal("ACK failure stopped file processing", processed, readErr)
			}
		}
	}
	var delivered int
	if err = users.QueryRow(t.Context(), `SELECT count(*) FROM privacy_owner_steps WHERE owner='media'
		AND state='failed' AND error_code='policy_pending'`).Scan(&delivered); err != nil || delivered != 44 {
		t.Fatal("Users delivery count", delivered, err)
	}
	direct, err := privacy.NewClient(base, token, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.pool.Exec(t.Context(), `UPDATE media_deleted_owners SET ack_next_attempt_at=statement_timestamp()
		WHERE request_id=$1`, failing); err != nil {
		t.Fatal(err)
	}
	if err := privacy.DeliverAcknowledgements(t.Context(), direct, New(repo.pool, false)); err != nil {
		t.Fatal("retry with real Users failed", err)
	}
	if err := direct.Acknowledge(t.Context(), failing, "completed"); err != nil {
		t.Fatal(err)
	}
	if err := direct.Acknowledge(t.Context(), failing, "policy_pending"); err != nil {
		t.Fatal("duplicate acknowledgement failed", err)
	}
	var completed bool
	if err := users.QueryRow(t.Context(), `SELECT state='completed' AND error_code='' FROM privacy_owner_steps
		WHERE request_id=$1 AND owner='media'`, failing).Scan(&completed); err != nil || !completed {
		t.Fatal("late policy_pending regressed completion", err)
	}
	t.Logf("45 deletions via real Users: 4 polls, retry, duplicate and monotonic completion; elapsed=%s", time.Since(started))
}
