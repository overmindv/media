//go:build component

package repository

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/overmindv/media/internal/privacy"
	"github.com/overmindv/media/internal/testutil"
)

type deletionSQLCounter struct{ calls atomic.Int64 }

func (c *deletionSQLCounter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	c.calls.Add(1)

	return ctx
}

func (*deletionSQLCounter) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func deletionPageFixture(size int) privacy.Page {
	page := privacy.Page{Watermark: int64(size), NextAfter: int64(size)}
	for i := 0; i < size; i++ {
		owner := fmt.Sprintf("a0000000-0000-4000-8000-%012d", i+1)
		request := fmt.Sprintf("b0000000-0000-4000-8000-%012d", i+1)
		page.Events = append(page.Events, privacy.Deletion{
			EventID: request, EventType: "user.deleted.v1", SchemaVersion: 1,
			AggregateID: owner, AggregateVersion: 1,
			OccurredAt: time.Date(2026, 12, 1, 0, 0, 0, i*1000+999, time.UTC),
			Payload:    privacy.Payload{UserID: owner, RequestID: request, Tombstone: true},
		})
	}

	return page
}

func deletionMeasuredRepository(tb testing.TB) (*Postgres, *deletionSQLCounter) {
	tb.Helper()
	base := testutil.Postgres(tb)
	config := base.Config().Copy()
	counter := &deletionSQLCounter{}
	config.ConnConfig.Tracer = counter
	config.MaxConns = 2
	pool, poolErr := pgxpool.NewWithConfig(tb.Context(), config)
	if poolErr != nil {
		tb.Fatal(poolErr)
	}
	tb.Cleanup(pool.Close)

	return NewWithDeletionSync(pool, false), counter
}

func prepareDeletionMeasurement(tb testing.TB, repo *Postgres, page privacy.Page, kind string) {
	tb.Helper()
	owners := make([]string, 0, len(page.Events)+1)
	for _, event := range page.Events {
		owners = append(owners, event.AggregateID)
	}
	owners = append(owners, deletionPageFixture(1).Events[0].AggregateID)
	if _, resetErr := repo.pool.Exec(tb.Context(), "DELETE FROM media_deleted_owners WHERE user_id=ANY($1::uuid[])", owners); resetErr != nil {
		tb.Fatal(resetErr)
	}
	if _, resetErr := repo.pool.Exec(tb.Context(), "UPDATE media_deletion_checkpoint SET position=0,watermark=0,synced_at=NULL WHERE id=TRUE"); resetErr != nil {
		tb.Fatal(resetErr)
	}
	repo.InvalidateDeletionSync()
	switch kind {
	case "duplicate":
		if seedErr := repo.SaveDeletionPage(tb.Context(), 0, page, time.Now().UTC()); seedErr != nil {
			tb.Fatal(seedErr)
		}
	case "conflict":
		if len(page.Events) == 0 {
			if seedErr := repo.SaveDeletionPage(tb.Context(), 0, deletionPageFixture(1), time.Now().UTC()); seedErr != nil {
				tb.Fatal(seedErr)
			}
		} else {
			last := page.Events[len(page.Events)-1]
			_, seedErr := repo.pool.Exec(tb.Context(), `INSERT INTO media_deleted_owners(user_id,request_id,revision,deleted_at)
				VALUES($1,'f0000000-0000-4000-8000-000000000001',1,$2)`, last.AggregateID, last.OccurredAt)
			if seedErr != nil {
				tb.Fatal(seedErr)
			}
		}
	}
}

func checkDeletionMeasurement(tb testing.TB, repo *Postgres, page privacy.Page, kind string, saveErr error) {
	tb.Helper()
	if kind == "conflict" {
		if !errors.Is(saveErr, privacy.ErrUnavailable) {
			tb.Fatal("conflicting deletion accepted", saveErr)
		}
	} else if saveErr != nil {
		tb.Fatal(saveErr)
	}
	position, watermark, positionErr := repo.DeletionPosition(tb.Context())
	wantPosition, wantCount := page.NextAfter, len(page.Events)
	if kind == "conflict" {
		wantPosition, wantCount = 0, 1
		if len(page.Events) == 0 {
			wantPosition = 1
		}
	}
	var count int
	countErr := repo.pool.QueryRow(tb.Context(), "SELECT count(*) FROM media_deleted_owners").Scan(&count)
	if positionErr != nil || countErr != nil || position != wantPosition || watermark != wantPosition || count != wantCount {
		tb.Fatal("checkpoint or atomicity changed", position, watermark, count, positionErr, countErr)
	}
}

func BenchmarkSaveDeletionPage(b *testing.B) {
	for _, size := range []int{0, 1, 100} {
		for _, kind := range []string{"new", "duplicate", "conflict"} {
			b.Run(fmt.Sprintf("events_%d/%s", size, kind), func(b *testing.B) {
				repo, counter := deletionMeasuredRepository(b)
				page := deletionPageFixture(size)
				prepareDeletionMeasurement(b, repo, page, kind)
				warmErr := repo.SaveDeletionPage(b.Context(), 0, page, time.Now().UTC())
				checkDeletionMeasurement(b, repo, page, kind, warmErr)
				var sqlCount int64
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					b.StopTimer()
					prepareDeletionMeasurement(b, repo, page, kind)
					counter.calls.Store(0)
					b.StartTimer()
					saveErr := repo.SaveDeletionPage(b.Context(), 0, page, time.Now().UTC())
					b.StopTimer()
					sqlCount += counter.calls.Load()
					checkDeletionMeasurement(b, repo, page, kind, saveErr)
				}
				b.ReportMetric(float64(sqlCount)/float64(b.N), "sql/op")
			})
		}
	}
}
