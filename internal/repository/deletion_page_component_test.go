//go:build component

package repository

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/overmindv/media/internal/privacy"
	"github.com/overmindv/media/internal/testutil"
)

//nolint:paralleltest // Миграции Parker меняют глобальное состояние Goose.
func TestDeletionPageBatchedSQL(t *testing.T) {
	for _, size := range []int{0, 1, 100} {
		for _, kind := range []string{"new", "duplicate", "conflict"} {
			t.Run(fmt.Sprintf("events_%d/%s", size, kind), func(t *testing.T) {
				repo, counter := deletionMeasuredRepository(t)
				page := deletionPageFixture(size)
				prepareDeletionMeasurement(t, repo, page, kind)
				counter.calls.Store(0)
				saveErr := repo.SaveDeletionPage(t.Context(), 0, page, time.Now().UTC())
				count := counter.calls.Load()
				checkDeletionMeasurement(t, repo, page, kind, saveErr)
				want := int64(7)
				if kind != "new" {
					want = 6
				}
				if size == 0 {
					want = 4
					if kind == "conflict" {
						want = 3
					}
				}
				if count != want {
					t.Fatal("unexpected SQL count including transaction", count, "want", want)
				}
			})
		}
	}
}

//nolint:paralleltest // Миграции Parker меняют глобальное состояние Goose.
func TestDeletionPageLastConflictRollsBack(t *testing.T) {
	for _, field := range []string{"request", "revision", "time", "same_owner", "unique_request"} {
		t.Run(field, func(t *testing.T) {
			repo := componentRepository(t)
			page := deletionPageFixture(100)
			seed := page.Events[len(page.Events)-1]
			wantCount := 1
			switch field {
			case "request":
				seed.EventID = "f0000000-0000-4000-8000-000000000001"
			case "revision":
				seed.AggregateVersion++
			case "time":
				seed.OccurredAt = seed.OccurredAt.Add(time.Microsecond)
			case "same_owner":
				page.Events[len(page.Events)-1].AggregateID = page.Events[0].AggregateID
				page.Events[len(page.Events)-1].Payload.UserID = page.Events[0].AggregateID
				wantCount = 0
			case "unique_request":
				seed.AggregateID = "f0000000-0000-4000-8000-000000000002"
			}
			if field != "same_owner" {
				_, seedErr := repo.pool.Exec(t.Context(), `INSERT INTO media_deleted_owners(user_id,request_id,revision,deleted_at)
					VALUES($1,$2,$3,$4)`, seed.AggregateID, seed.EventID, seed.AggregateVersion, seed.OccurredAt)
				if seedErr != nil {
					t.Fatal(seedErr)
				}
			}
			saveErr := repo.SaveDeletionPage(t.Context(), 0, page, time.Now().UTC())
			if saveErr == nil || (field != "unique_request" && !errors.Is(saveErr, privacy.ErrUnavailable)) {
				t.Fatal("conflicting page accepted or wrong error", saveErr)
			}
			position, watermark, positionErr := repo.DeletionPosition(t.Context())
			var count int
			countErr := repo.pool.QueryRow(t.Context(), "SELECT count(*) FROM media_deleted_owners").Scan(&count)
			if positionErr != nil || countErr != nil || position != 0 || watermark != 0 || count != wantCount || repo.deletionSynced.Load() != 0 {
				t.Fatal("partial page persisted or barrier opened", position, watermark, count, positionErr, countErr)
			}
		})
	}
}

//nolint:paralleltest // Миграции Parker меняют глобальное состояние Goose.
func TestDeletionPageDuplicateVerifiesEachEvent(t *testing.T) {
	for _, field := range []string{"request", "revision", "time", "missing"} {
		t.Run(field, func(t *testing.T) {
			repo := componentRepository(t)
			page := deletionPageFixture(100)
			if seedErr := repo.SaveDeletionPage(t.Context(), 0, page, time.Now().UTC()); seedErr != nil {
				t.Fatal(seedErr)
			}
			last := &page.Events[len(page.Events)-1]
			wantCount := 100
			switch field {
			case "request":
				last.EventID = "f0000000-0000-4000-8000-000000000001"
				last.Payload.RequestID = last.EventID
			case "revision":
				last.AggregateVersion++
			case "time":
				last.OccurredAt = last.OccurredAt.Add(time.Microsecond)
			case "missing":
				if _, removeErr := repo.pool.Exec(t.Context(), "DELETE FROM media_deleted_owners WHERE user_id=$1", last.AggregateID); removeErr != nil {
					t.Fatal(removeErr)
				}
				wantCount--
			}
			if saveErr := repo.SaveDeletionPage(t.Context(), 0, page, time.Now().UTC()); !errors.Is(saveErr, privacy.ErrUnavailable) {
				t.Fatal("inconsistent duplicate accepted", saveErr)
			}
			position, watermark, positionErr := repo.DeletionPosition(t.Context())
			var count int
			countErr := repo.pool.QueryRow(t.Context(), "SELECT count(*) FROM media_deleted_owners").Scan(&count)
			if positionErr != nil || countErr != nil || position != 100 || watermark != 100 || count != wantCount {
				t.Fatal("duplicate changed stored state", position, watermark, count, positionErr, countErr)
			}
		})
	}
}

//nolint:paralleltest // Миграции Parker меняют глобальное состояние Goose.
func TestDeletionPageRejectsOversizedInput(t *testing.T) {
	repo, counter := deletionMeasuredRepository(t)
	counter.calls.Store(0)
	if err := repo.SaveDeletionPage(t.Context(), 0, deletionPageFixture(101), time.Now().UTC()); !errors.Is(err, privacy.ErrUnavailable) {
		t.Fatal("oversized page accepted", err)
	}
	if counter.calls.Load() != 0 {
		t.Fatal("invalid page reached PostgreSQL")
	}
}

func deletionConcurrentRepository(t *testing.T) *Postgres {
	t.Helper()
	base := testutil.Postgres(t)
	config := base.Config().Copy()
	config.MaxConns = 6
	config.ConnConfig.RuntimeParams["lock_timeout"] = "10s"
	pool, poolErr := pgxpool.NewWithConfig(t.Context(), config)
	if poolErr != nil {
		t.Fatal(poolErr)
	}
	t.Cleanup(pool.Close)

	return New(pool, false)
}

func waitForDeletionBlock(t *testing.T, ctx context.Context, repo *Postgres, blocker int) int {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var pid int
		err := repo.pool.QueryRow(ctx, `SELECT pid FROM pg_stat_activity
			WHERE datname=current_database() AND $1::integer=ANY(pg_blocking_pids(pid)) LIMIT 1`, blocker).Scan(&pid)
		if err == nil {
			return pid
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			t.Fatal("read blocked transaction", err)
		}
		select {
		case <-ctx.Done():
			t.Fatal("transaction did not wait for owner lock", ctx.Err())
		case <-ticker.C:
		}
	}
}

//nolint:paralleltest // Миграции Parker меняют глобальное состояние Goose.
func TestDeletionPageConcurrentPollers(t *testing.T) {
	repo := deletionConcurrentRepository(t)
	other := NewWithDeletionSync(repo.pool, false)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	page := deletionPageFixture(100)
	first := privacy.Page{Watermark: 100, NextAfter: 50, Events: page.Events[:50]}
	start := make(chan struct{})
	done := make(chan error, 2)
	for _, replica := range []*Postgres{repo, other} {
		go func() {
			<-start
			done <- replica.SaveDeletionPage(ctx, 0, first, time.Now().UTC())
		}()
	}
	close(start)
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal("concurrent page failed", err)
		}
	}
	if repo.deletionSynced.Load() != 0 || other.deletionSynced.Load() != 0 {
		t.Fatal("partial page opened read barrier")
	}
	last := privacy.Page{Watermark: 100, NextAfter: 100, Events: page.Events[50:]}
	if err := repo.SaveDeletionPage(ctx, 50, last, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	if err := other.SaveDeletionPage(ctx, 0, first, time.Now().UTC()); err != nil {
		t.Fatal("completed ledger rejected earlier duplicate", err)
	}
	position, watermark, err := repo.DeletionPosition(ctx)
	if err != nil || position != 100 || watermark != 100 || other.deletionSynced.Load() == 0 {
		t.Fatal("concurrent pollers lost progress", position, watermark, err)
	}
}

//nolint:paralleltest // Миграции Parker меняют глобальное состояние Goose.
func TestDeletionPageLocksAllOwnersBeforeUpload(t *testing.T) {
	repo := deletionConcurrentRepository(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	page := deletionPageFixture(100)
	first, last := page.Events[0].AggregateID, page.Events[0].AggregateID
	for _, event := range page.Events {
		if scopedLockKey("media/owner/"+event.AggregateID) < scopedLockKey("media/owner/"+first) {
			first = event.AggregateID
		}
		if scopedLockKey("media/owner/"+event.AggregateID) > scopedLockKey("media/owner/"+last) {
			last = event.AggregateID
		}
	}
	holder, beginErr := repo.pool.Begin(ctx)
	if beginErr != nil {
		t.Fatal(beginErr)
	}
	defer testutil.Rollback(t, holder)
	if lockErr := scopedLock(ctx, holder, "media/owner/"+last); lockErr != nil {
		t.Fatal(lockErr)
	}
	saved := make(chan error, 1)
	go func() { saved <- repo.SaveDeletionPage(ctx, 0, page, time.Now().UTC()) }()
	savePID := waitForDeletionBlock(t, ctx, repo, int(holder.Conn().PgConn().PID()))
	file, session := uploadFixture()
	file.OwnerUserID = first
	uploaded := make(chan error, 1)
	go func() { uploaded <- repo.CreateUpload(ctx, file, session, testutil.UploadQuota()) }()
	waitForDeletionBlock(t, ctx, repo, savePID)
	var count int
	if readErr := repo.pool.QueryRow(ctx, "SELECT count(*) FROM media_deleted_owners").Scan(&count); readErr != nil || count != 0 {
		t.Fatal("page wrote before locking every owner", count, readErr)
	}
	if releaseErr := holder.Rollback(ctx); releaseErr != nil {
		t.Fatal(releaseErr)
	}
	if saveErr := <-saved; saveErr != nil {
		t.Fatal(saveErr)
	}
	if uploadErr := <-uploaded; uploadErr == nil {
		t.Fatal("upload ignored committed owner deletion")
	}
	if readErr := repo.pool.QueryRow(ctx, "SELECT count(*) FROM files WHERE id=$1", file.ID).Scan(&count); readErr != nil || count != 0 {
		t.Fatal("deleted owner created upload", count, readErr)
	}
}

//nolint:paralleltest // Миграции Parker меняют глобальное состояние Goose.
func TestDeletionPageCancellationReleasesLocks(t *testing.T) {
	repo := deletionConcurrentRepository(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	page := deletionPageFixture(1)
	holder, beginErr := repo.pool.Begin(ctx)
	if beginErr != nil {
		t.Fatal(beginErr)
	}
	defer testutil.Rollback(t, holder)
	if lockErr := scopedLock(ctx, holder, "media/owner/"+page.Events[0].AggregateID); lockErr != nil {
		t.Fatal(lockErr)
	}
	work, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- repo.SaveDeletionPage(work, 0, page, time.Now().UTC()) }()
	waitForDeletionBlock(t, ctx, repo, int(holder.Conn().PgConn().PID()))
	stop()
	if err := <-done; err == nil {
		t.Fatal("canceled page committed")
	}
	if releaseErr := holder.Rollback(ctx); releaseErr != nil {
		t.Fatal(releaseErr)
	}
	position, watermark, err := repo.DeletionPosition(ctx)
	if err != nil || position != 0 || watermark != 0 || repo.deletionSynced.Load() != 0 {
		t.Fatal("canceled page advanced checkpoint", position, watermark, err)
	}
	if retryErr := repo.SaveDeletionPage(ctx, 0, page, time.Now().UTC()); retryErr != nil {
		t.Fatal("canceled page leaked transaction locks", retryErr)
	}
}
