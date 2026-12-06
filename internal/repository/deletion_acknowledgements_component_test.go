//go:build component

package repository

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/overmindv/media/internal/privacy"
	"github.com/overmindv/media/internal/testutil"
)

const ackCompletedState = "completed"

func seedAcknowledgements(t testing.TB, repo *Postgres, count int) {
	t.Helper()
	_, err := repo.pool.Exec(t.Context(), `INSERT INTO media_deleted_owners(user_id,request_id,revision,deleted_at,processed_at)
		SELECT gen_random_uuid(),gen_random_uuid(),1,NOW(),NOW() FROM generate_series(1,$1)`, count)
	if err != nil {
		t.Fatal(err)
	}
}

//nolint:paralleltest // Проверяем очередь в отдельной схеме PostgreSQL.
func TestAcknowledgementQueueDrainsAndBacksOff(t *testing.T) {
	repo := componentRepository(t)
	seedAcknowledgements(t, repo, 45)
	var failing string
	if err := repo.pool.QueryRow(t.Context(), `SELECT request_id FROM media_deleted_owners ORDER BY user_id LIMIT 1`).Scan(&failing); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	seen := make(map[string]int)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/internal/privacy/deletions/"), "/ack")
		mu.Lock()
		seen[id]++
		mu.Unlock()
		if id == failing {
			w.WriteHeader(http.StatusServiceUnavailable)

			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := privacy.NewClient(server.URL, "fixture-"+uuid.NewString(), true)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	for range 3 {
		// Новый repository на каждом poll моделирует потерю памяти процесса.
		worker := New(repo.pool, false)
		if err := privacy.DeliverAcknowledgements(t.Context(), client, worker); err != nil && !errors.Is(err, privacy.ErrAcknowledgementUnavailable) {
			t.Fatal(err)
		}
	}
	mu.Lock()
	if len(seen) != 45 || seen[failing] != 1 {
		t.Errorf("distinct requests=%d, failed request attempts=%d", len(seen), seen[failing])
	}
	for id, attempts := range seen {
		if attempts != 1 {
			t.Errorf("request %s repeated %d times before backoff", id, attempts)
		}
	}
	mu.Unlock()
	var delivered, pending int
	if err := repo.pool.QueryRow(t.Context(), `SELECT count(*) FILTER(WHERE ack_delivered_state='policy_pending'),
		count(*) FILTER(WHERE ack_delivered_state IS NULL AND ack_last_error='privacy_unavailable'
		AND ack_next_attempt_at > statement_timestamp()) FROM media_deleted_owners`).Scan(&delivered, &pending); err != nil {
		t.Fatal(err)
	}
	if delivered != 44 || pending != 1 {
		t.Errorf("delivered=%d, pending=%d", delivered, pending)
	}
	t.Logf("45 requests: 3 batches, 45 HTTP calls, 3 claim SQL + 45 finish SQL, elapsed=%s", time.Since(start))
}

//nolint:paralleltest // Два poller разделяют собственную схему PostgreSQL.
func TestAcknowledgementClaimsAreExclusive(t *testing.T) {
	repo := componentRepository(t)
	seedAcknowledgements(t, repo, 45)
	results := make(chan []privacy.Acknowledgement, 2)
	failures := make(chan error, 2)
	var workers sync.WaitGroup
	for range 2 {
		workers.Go(func() {
			batch, err := repo.ClaimOwnerAcknowledgements(t.Context())
			results <- batch
			failures <- err
		})
	}
	workers.Wait()
	seen := make(map[string]bool)
	for range 2 {
		if err := <-failures; err != nil {
			t.Fatal(err)
		}
		batch := <-results
		if len(batch) != privacy.AcknowledgementBatch {
			t.Errorf("claim size=%d", len(batch))
		}
		for _, ack := range batch {
			if seen[ack.RequestID] {
				t.Error("concurrent claims overlap")
			}
			seen[ack.RequestID] = true
			if err := repo.FinishOwnerAcknowledgement(t.Context(), ack, true); err != nil {
				t.Fatal(err)
			}
		}
	}
	last, err := repo.ClaimOwnerAcknowledgements(t.Context())
	if err != nil || len(last) != 5 {
		t.Fatal("remaining claim size", len(last), "error", err)
	}
}

//nolint:paralleltest // Проверяем fencing и смену состояния в своей схеме.
func TestAcknowledgementCrashAndStateTransition(t *testing.T) {
	repo := componentRepository(t)
	seedAcknowledgements(t, repo, 1)
	first, err := repo.ClaimOwnerAcknowledgements(t.Context())
	if err != nil || len(first) != 1 {
		t.Fatal("first claim failed", err)
	}
	old := first[0]
	if _, err = repo.pool.Exec(t.Context(), `UPDATE media_deleted_owners SET
		ack_lease_until=statement_timestamp()-interval '1 second',ack_next_attempt_at=statement_timestamp()-interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	if err = repo.FinishOwnerAcknowledgement(t.Context(), old, true); !errors.Is(err, ErrLeaseLost) {
		t.Error("expired lease recorded delivery before reclaim", err)
	}
	// HTTP мог пройти до падения. После lease новый процесс отправляет тот же запрос.
	second, err := New(repo.pool, false).ClaimOwnerAcknowledgements(t.Context())
	if err != nil || len(second) != 1 || second[0].RequestID != old.RequestID || second[0].LeaseToken == old.LeaseToken {
		t.Fatal("expired acknowledgement was not reclaimed", err)
	}
	if err = repo.FinishOwnerAcknowledgement(t.Context(), old, true); !errors.Is(err, ErrLeaseLost) {
		t.Error("stale worker recorded delivery", err)
	}
	if err = repo.FinishOwnerAcknowledgement(t.Context(), second[0], true); err != nil {
		t.Fatal(err)
	}
	if batch, claimErr := repo.ClaimOwnerAcknowledgements(t.Context()); claimErr != nil || len(batch) != 0 {
		t.Fatal("delivered policy_pending was sent again", claimErr)
	}
	if _, err = repo.pool.Exec(t.Context(), `UPDATE media_deleted_owners SET ack_target_state='completed',
		ack_next_attempt_at=statement_timestamp()`); err != nil {
		t.Fatal(err)
	}
	third, err := repo.ClaimOwnerAcknowledgements(t.Context())
	if err != nil || len(third) != 1 || third[0].State != ackCompletedState {
		t.Fatal("state transition lost", err)
	}
	if err := repo.FinishOwnerAcknowledgement(t.Context(), third[0], false); err != nil {
		t.Fatal(err)
	}
	if batch, err := repo.ClaimOwnerAcknowledgements(t.Context()); err != nil || len(batch) != 0 {
		t.Fatal("backoff was ignored", err)
	}
}

//nolint:paralleltest // Контекст отменяется до SQL, память очереди не меняется.
func TestAcknowledgementCancelledClaim(t *testing.T) {
	repo := componentRepository(t)
	seedAcknowledgements(t, repo, 1)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := repo.ClaimOwnerAcknowledgements(ctx); err == nil {
		t.Error("canceled claim succeeded")
	}
	batch, err := repo.ClaimOwnerAcknowledgements(t.Context())
	if err != nil || len(batch) != 1 {
		t.Fatal("canceled claim lost the request", err)
	}
}

//nolint:paralleltest // Проверяем смену target при действующем lease и верхнюю границу backoff.
func TestAcknowledgementTargetFencingAndBackoffCap(t *testing.T) {
	repo := componentRepository(t)
	seedAcknowledgements(t, repo, 1)
	batch, err := repo.ClaimOwnerAcknowledgements(t.Context())
	if err != nil || len(batch) != 1 {
		t.Fatal("claim failed", err)
	}
	if _, err = repo.pool.Exec(t.Context(), `UPDATE media_deleted_owners SET ack_target_state='completed'`); err != nil {
		t.Fatal(err)
	}
	if err = repo.FinishOwnerAcknowledgement(t.Context(), batch[0], true); !errors.Is(err, ErrLeaseLost) {
		t.Error("old target recorded delivery", err)
	}
	if _, err = repo.pool.Exec(t.Context(), `UPDATE media_deleted_owners SET ack_lease_until=statement_timestamp()-interval '1 second',
		ack_next_attempt_at=statement_timestamp()-interval '1 second',ack_attempts=16`); err != nil {
		t.Fatal(err)
	}
	batch, err = repo.ClaimOwnerAcknowledgements(t.Context())
	if err != nil || len(batch) != 1 || batch[0].Attempts != 16 || batch[0].State != ackCompletedState {
		t.Fatal("new target claim failed", err)
	}
	if err = repo.FinishOwnerAcknowledgement(t.Context(), batch[0], false); err != nil {
		t.Fatal(err)
	}
	var seconds float64
	if err = repo.pool.QueryRow(t.Context(), `SELECT extract(epoch FROM ack_next_attempt_at-statement_timestamp())
		FROM media_deleted_owners`).Scan(&seconds); err != nil || seconds < 299 || seconds > 300 {
		t.Fatal("backoff cap seconds", seconds, err)
	}
}

//nolint:paralleltest // Обновление прежних записей проверяется на отдельной схеме.
func TestAcknowledgementMigrationPreservesOwners(t *testing.T) {
	pool := testutil.PostgresWithSeed(t, "202612060003_deletion_acknowledgements.sql", func(pool *pgxpool.Pool) {
		if _, err := pool.Exec(t.Context(), `INSERT INTO media_deleted_owners(user_id,request_id,revision,deleted_at,processed_at)
			SELECT gen_random_uuid(),gen_random_uuid(),1,NOW()-interval '2 hours',
			CASE WHEN n < 3 THEN NOW()-interval '1 hour' END FROM generate_series(1,3) AS n`); err != nil {
			t.Fatal(err)
		}
	})
	repo := New(pool, false)
	batch, err := repo.ClaimOwnerAcknowledgements(t.Context())
	if err != nil || len(batch) != 2 {
		t.Fatal("existing processed owners missing after migration", len(batch), err)
	}
	if _, err := pool.Exec(t.Context(), `UPDATE media_deleted_owners SET ack_target_state='arbitrary'`); err == nil {
		t.Error("invalid acknowledgement target accepted")
	}
	if _, err := pool.Exec(t.Context(), `UPDATE media_deleted_owners SET ack_lease_token=NULL WHERE ack_lease_until IS NOT NULL`); err == nil {
		t.Error("incomplete lease accepted")
	}
}

func BenchmarkAcknowledgementQueue(b *testing.B) {
	for _, durable := range []bool{false, true} {
		name := "legacy_first_failure"
		if durable {
			name = "durable_first_failure"
		}
		b.Run(name, func(b *testing.B) {
			repo := New(testutil.Postgres(b), false)
			seedAcknowledgements(b, repo, 45)
			var failing string
			if err := repo.pool.QueryRow(b.Context(), `SELECT request_id FROM media_deleted_owners ORDER BY user_id LIMIT 1`).Scan(&failing); err != nil {
				b.Fatal(err)
			}
			var calls atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.URL.Path == "/internal/privacy/deletions/"+failing+"/ack" {
					w.WriteHeader(http.StatusServiceUnavailable)

					return
				}
				w.WriteHeader(http.StatusNoContent)
			}))
			defer server.Close()
			client, err := privacy.NewClient(server.URL, "fixture-"+uuid.NewString(), true)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				b.StopTimer()
				if durable {
					if _, err := repo.pool.Exec(b.Context(), `UPDATE media_deleted_owners SET ack_delivered_state=NULL,
						ack_delivered_at=NULL,ack_next_attempt_at=statement_timestamp(),ack_attempts=0,ack_last_error=''`); err != nil {
						b.Fatal(err)
					}
				}
				b.StartTimer()
				for range 3 {
					if durable {
						_ = privacy.DeliverAcknowledgements(b.Context(), client, repo)

						continue
					}
					// Контроль повторяет прежние SQL и остановку на первой ошибке.
					rows, err := repo.pool.Query(b.Context(), `SELECT request_id FROM media_deleted_owners
						WHERE processed_at IS NOT NULL ORDER BY processed_at DESC,user_id ASC LIMIT 20`)
					if err != nil {
						b.Fatal(err)
					}
					ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
					if err != nil {
						b.Fatal(err)
					}
					for _, id := range ids {
						if err := client.Acknowledge(b.Context(), id, "policy_pending"); err != nil {
							break
						}
					}
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(calls.Load())/float64(b.N), "http/op")
			if durable {
				var delivered int
				if err := repo.pool.QueryRow(b.Context(), `SELECT count(*) FROM media_deleted_owners WHERE ack_delivered_state='policy_pending'`).Scan(&delivered); err != nil || delivered != 44 {
					b.Fatal("durable delivery failed", delivered, err)
				}
				b.ReportMetric(float64(delivered), "delivered/op")
				b.ReportMetric(48, "sql/op")
			} else {
				b.ReportMetric(0, "delivered/op")
				b.ReportMetric(3, "sql/op")
			}
		})
	}
}

func BenchmarkAcknowledgementIdle(b *testing.B) {
	repo := New(testutil.Postgres(b), false)
	if _, err := repo.pool.Exec(b.Context(), `INSERT INTO media_deleted_owners(user_id,request_id,revision,deleted_at,processed_at,
		ack_delivered_state,ack_delivered_at) SELECT gen_random_uuid(),gen_random_uuid(),1,NOW(),NOW(),'policy_pending',NOW()
		FROM generate_series(1,100000)`); err != nil {
		b.Fatal(err)
	}
	if _, err := repo.pool.Exec(b.Context(), `ANALYZE media_deleted_owners`); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		batch, err := repo.ClaimOwnerAcknowledgements(b.Context())
		if err != nil || len(batch) != 0 {
			b.Fatal("idle claim failed", err)
		}
	}
}
