//go:build component

package worker

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/overmindv/media/internal/config"
	"github.com/overmindv/media/internal/repository"
	"github.com/overmindv/media/internal/testutil"
)

type queueClaimTrace struct{}

type queueProbe struct {
	queries     atomic.Int64
	errors      atomic.Int64
	mu          sync.Mutex
	started     time.Time
	claims      []time.Duration
	beforeClaim func(context.Context)
	afterClaim  func()
}

func (p *queueProbe) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	p.queries.Add(1)
	if strings.HasPrefix(strings.TrimSpace(data.SQL), "WITH pending") {
		if p.beforeClaim != nil {
			p.beforeClaim(ctx)
		}

		return context.WithValue(ctx, queueClaimTrace{}, true)
	}

	return ctx
}

func (p *queueProbe) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	if ctx.Value(queueClaimTrace{}) == true && p.afterClaim != nil {
		p.afterClaim()
	}
	if data.Err != nil {
		p.errors.Add(1)
	}
	if ctx.Value(queueClaimTrace{}) != true || data.Err != nil || data.CommandTag.RowsAffected() != 1 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.claims = append(p.claims, time.Since(p.started))
}

func queueProbePool(t testing.TB, base *pgxpool.Pool, probe *queueProbe) *pgxpool.Pool {
	t.Helper()
	cfg := base.Config()
	cfg.ConnConfig.Tracer = probe
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Error(err)

		return nil
	}
	t.Cleanup(pool.Close)
	if err := pool.Ping(t.Context()); err != nil {
		t.Error(err)

		return nil
	}
	probe.queries.Store(0)

	return pool
}

func queuePurgeJobs(t testing.TB, pool *pgxpool.Pool, count int) bool {
	t.Helper()
	_, err := pool.Exec(t.Context(), `WITH inserted AS (
        INSERT INTO files (id,owner_user_id,purpose,visibility,original_name,declared_content_type,
            size_bytes,checksum_sha256,status,deleted_at,purge_after)
        SELECT gen_random_uuid(),$1,'attachment','private','queue fixture','application/pdf',
            1,'queue-fixture','deleted',statement_timestamp()-interval '1 day',statement_timestamp()-interval '1 second'
        FROM generate_series(1,$2::int) RETURNING id)
        INSERT INTO media_jobs (id,file_id,kind,available_at)
        SELECT gen_random_uuid(),id,'purge',statement_timestamp() FROM inserted`, uuid.NewString(), count)
	if err != nil {
		t.Error(err)

		return false
	}

	return true
}

func queueNotifications(t testing.TB, pool *pgxpool.Pool) *pgxpool.Conn {
	t.Helper()
	// Уведомления тестовой схемы приходят после фиксации завершенного задания.
	_, createErr := pool.Exec(t.Context(), `CREATE FUNCTION notify_job_completion() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF NEW.status='completed' AND OLD.status<>'completed' THEN
                PERFORM pg_notify(TG_TABLE_SCHEMA,NEW.id::text);
            END IF;
            RETURN NEW;
        END; $$`)
	if createErr != nil {
		t.Error(createErr)

		return nil
	}
	if _, err := pool.Exec(t.Context(), `CREATE TRIGGER notify_job_completion AFTER UPDATE ON media_jobs
        FOR EACH ROW EXECUTE FUNCTION notify_job_completion()`); err != nil {
		t.Error(err)

		return nil
	}
	var schema string
	if err := pool.QueryRow(t.Context(), "SELECT current_schema()").Scan(&schema); err != nil {
		t.Error(err)

		return nil
	}
	listener, err := pool.Acquire(t.Context())
	if err != nil {
		t.Error(err)

		return nil
	}
	t.Cleanup(listener.Release)
	if _, err := listener.Exec(t.Context(), "LISTEN "+pgx.Identifier{schema}.Sanitize()); err != nil {
		t.Error(err)

		return nil
	}

	return listener
}

func awaitQueueCompletions(ctx context.Context, listener *pgxpool.Conn, count int) (bool, error) {
	seen := make(map[string]bool, count)
	for i := 0; i < count; i++ {
		event, err := listener.Conn().WaitForNotification(ctx)
		if err != nil {
			return false, err
		}
		if seen[event.Payload] {
			return false, nil
		}
		seen[event.Payload] = true
	}

	return true, nil
}

func assertCompletedQueue(t testing.TB, pool *pgxpool.Pool, count int) {
	t.Helper()
	var completed, attempts, leased int
	err := pool.QueryRow(t.Context(), `SELECT count(*) FILTER (WHERE status='completed'),COALESCE(sum(attempts),0),
        count(*) FILTER (WHERE lease_token IS NOT NULL OR lease_until IS NOT NULL) FROM media_jobs`).
		Scan(&completed, &attempts, &leased)
	if err != nil || completed != count || attempts != count || leased != 0 {
		t.Errorf("unexpected queue completion: completed=%d attempts=%d leased=%d, %v", completed, attempts, leased, err)
	}
}

//nolint:paralleltest // Goose меняет глобальное состояние мигратора внутри процесса.
func TestQueueDrainsReadyJobsAndPreservesCleanup(t *testing.T) {
	pool := testutil.Postgres(t)
	listener := queueNotifications(t, pool)
	if listener == nil || !queuePurgeJobs(t, pool, 3) {
		return
	}
	orphan := uuid.NewString()
	_, err := pool.Exec(t.Context(), `INSERT INTO files
        (id,owner_user_id,purpose,visibility,original_name,declared_content_type,size_bytes,checksum_sha256,status,updated_at)
        VALUES ($1,$2,'avatar','private','old avatar','image/png',1,'orphan-fixture','ready',statement_timestamp()-interval '2 days')`,
		orphan, uuid.NewString())
	if err != nil {
		t.Error(err)

		return
	}
	processor := NewProcessor(repository.New(pool, false), nil, nil, config.Config{
		WorkerPoll:      5 * time.Second,
		DeleteRetention: 7 * 24 * time.Hour,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- processor.Run(ctx) }()
	complete, waitErr := awaitQueueCompletions(ctx, listener, 3)
	cancel()
	if runErr := <-done; waitErr != nil || runErr != nil || !complete {
		t.Errorf("ready queue did not drain before polling delay: %v, %v", waitErr, runErr)
	}
	assertCompletedQueue(t, pool, 3)
	var cleaned bool
	if err := pool.QueryRow(t.Context(), `SELECT status='deleted' AND purge_after>statement_timestamp()
        FROM files WHERE id=$1`, orphan).Scan(&cleaned); err != nil || !cleaned {
		t.Errorf("periodic orphan cleanup stopped: %v", err)
	}
}

//nolint:paralleltest // Goose меняет глобальное состояние мигратора внутри процесса.
func TestQueueIdleAndClaimErrorsWaitForPoll(t *testing.T) {
	for _, missingTable := range []bool{false, true} {
		t.Run(map[bool]string{false: "empty", true: "claim error"}[missingTable], func(t *testing.T) {
			base := testutil.Postgres(t)
			probe := &queueProbe{}
			cfg := base.Config()
			cfg.ConnConfig.Tracer = probe
			if missingTable {
				cfg.ConnConfig.RuntimeParams["search_path"] = "pg_catalog"
			}
			pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
			if err != nil {
				t.Error(err)

				return
			}
			t.Cleanup(pool.Close)
			processor := NewProcessor(repository.New(pool, false), nil, nil, config.Config{
				WorkerPoll: 100 * time.Millisecond,
			}, slog.New(slog.NewTextHandler(io.Discard, nil)))
			processor.nextOrphanCleanup = time.Now().Add(time.Hour)
			ctx, cancel := context.WithTimeout(t.Context(), 350*time.Millisecond)
			defer cancel()
			if runErr := processor.Run(ctx); runErr != nil {
				t.Error(runErr)
			}
			if queries := probe.queries.Load(); queries < 1 || queries > 5 {
				t.Errorf("polling produced a busy loop: %d queries", queries)
			}
			if missingTable && probe.errors.Load() == 0 {
				t.Error("claim-error fixture did not fail a query")
			}
		})
	}
}

//nolint:paralleltest // Goose меняет глобальное состояние мигратора внутри процесса.
func TestQueueWaitStartsAfterSlowClaim(t *testing.T) {
	base := testutil.Postgres(t)
	probe := &queueProbe{}
	pool := queueProbePool(t, base, probe)
	if pool == nil {
		return
	}
	const delay = 150 * time.Millisecond
	const poll = 100 * time.Millisecond
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	var starts []time.Time
	var firstEnd time.Time
	probe.afterClaim = func() {
		if firstEnd.IsZero() {
			firstEnd = time.Now()
		}
	}
	probe.beforeClaim = func(context.Context) {
		starts = append(starts, time.Now())
		if len(starts) == 1 {
			time.Sleep(delay)
		} else {
			cancel()
		}
	}
	processor := NewProcessor(repository.New(pool, false), nil, nil, config.Config{
		WorkerPoll: poll,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	processor.nextOrphanCleanup = time.Now().Add(time.Hour)
	if err := processor.Run(ctx); err != nil {
		t.Error(err)
	}
	if len(starts) != 2 || firstEnd.IsZero() || starts[1].Sub(firstEnd) < poll {
		t.Error("an expired tick bypassed the polling delay")
	}
}
