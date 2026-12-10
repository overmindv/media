//go:build component

package repository

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/overmindv/media/internal/apperror"
	"github.com/overmindv/media/internal/domain"
	"github.com/overmindv/media/internal/testutil"
	"github.com/pressly/goose/v3"
)

//nolint:paralleltest // Последовательная приемка на отдельной component БД.
func TestFileCursorRepositoryCurrentVisibility(t *testing.T) {
	repo := componentRepository(t)
	owner := uuid.NewString()
	instant := time.UnixMicro(1234567).UTC()
	id := func(index int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012d", index) }
	insert := func(index int, user string) {
		t.Helper()
		file, session := uploadFixture()
		file.ID, session.FileID, file.OwnerUserID = id(index), id(index), user
		file.CreatedAt, file.UpdatedAt = instant, instant
		if err := repo.CreateUpload(t.Context(), file, session, testutil.UploadQuota()); err != nil {
			t.Fatal(err)
		}
		if _, err := repo.pool.Exec(t.Context(), "UPDATE files SET status='ready' WHERE id=$1", file.ID); err != nil {
			t.Fatal(err)
		}
	}
	for index := 1; index <= 7; index++ {
		insert(index, owner)
	}
	insert(9, uuid.NewString())
	first, err := repo.ListFilesPage(t.Context(), strings.ToUpper(owner), "ready", 2, nil)
	if err != nil || len(first) != 3 || first[0].ID != id(7) || first[1].ID != id(6) || first[2].ID != id(5) {
		t.Fatal(first, err)
	}
	legacy, err := repo.ListFiles(t.Context(), owner, "ready", 2, 1)
	if err != nil || len(legacy.Items) != 2 || legacy.Items[0].ID != id(6) || legacy.Items[1].ID != id(5) {
		t.Fatal(legacy, err)
	}
	after := &domain.FilePosition{
		ID:        first[1].ID,
		CreatedAt: first[1].CreatedAt,
	}
	for _, index := range []int{5, 6} {
		if err = repo.SoftDeleteFile(t.Context(), id(index), time.Now().Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = repo.pool.Exec(t.Context(), "UPDATE files SET status='processing' WHERE id=$1", id(4)); err != nil {
		t.Fatal(err)
	}
	insert(8, owner)
	next, err := repo.ListFilesPage(t.Context(), owner, "ready", 2, after)
	if err != nil || len(next) != 3 || next[0].ID != id(3) || next[1].ID != id(2) || next[2].ID != id(1) {
		t.Fatal(next, err)
	}
	last, err := repo.ListFilesPage(t.Context(), owner, "ready", 2, &domain.FilePosition{
		ID:        next[1].ID,
		CreatedAt: next[1].CreatedAt,
	})
	if err != nil || len(last) != 1 || last[0].ID != id(1) {
		t.Fatal(last, err)
	}
	allStatuses, err := repo.ListFilesPage(t.Context(), owner, "", 2, after)
	if err != nil || len(allStatuses) != 3 || allStatuses[0].ID != id(4) {
		t.Fatal(allStatuses, err)
	}
	guarded := NewWithDeletionSync(repo.pool, false)
	assertBarrier := func() {
		t.Helper()
		_, err := guarded.ListFilesPage(t.Context(), owner, "", 2, after)
		var public *apperror.Error
		if !errors.As(err, &public) || public.Status != 503 {
			t.Fatal("privacy barrier must fail closed", err)
		}
		if _, err := guarded.ListFiles(t.Context(), owner, "", 2, 0); !errors.As(err, &public) || public.Status != 503 {
			t.Fatal(err)
		}
	}
	assertBarrier()
	guarded.deletionSynced.Store(time.Now().UnixNano())
	if rows, err := guarded.ListFilesPage(t.Context(), owner, "", 2, nil); err != nil || len(rows) != 3 {
		t.Fatal(rows, err)
	}
	guarded.InvalidateDeletionSync()
	assertBarrier()
	if _, err := repo.pool.Exec(t.Context(), `INSERT INTO media_deleted_owners(user_id,request_id,revision,deleted_at) VALUES($1,$2,1,now())`, owner, uuid.NewString()); err != nil {
		t.Fatal(err)
	}
	if rows, err := repo.ListFilesPage(t.Context(), owner, "", 2, after); err != nil || rows == nil || len(rows) != 0 {
		t.Fatal(rows, err)
	}
	if page, err := repo.ListFiles(t.Context(), owner, "", 2, 0); err != nil || page.Items == nil || len(page.Items) != 0 {
		t.Fatal(page, err)
	}
	for _, limit := range []int{0, -1, 101} {
		if _, err := repo.ListFilesPage(t.Context(), owner, "", limit, nil); err == nil {
			t.Fatal("unbounded cursor page")
		}
	}
	sql, args := fileCursorStatement(owner, "ready' OR true --", 2, after).Sql()
	if strings.Contains(strings.ToUpper(sql), "OFFSET") || strings.Contains(sql, "OR true") || len(args) == 0 {
		t.Fatal("cursor query must use a bounded parameterized seek", sql)
	}
}

func fileCursorMigrationProvider(t *testing.T, pool *pgxpool.Pool) *goose.Provider {
	t.Helper()
	db := stdlib.OpenDB(*pool.Config().ConnConfig)
	db.SetMaxOpenConns(1)
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	// Recovery-тест удаляет одну запись версии, сохраняя остальные миграции.
	provider, err := goose.NewProvider(goose.DialectPostgres, db, os.DirFS("../../migrations"),
		goose.WithDisableGlobalRegistry(true), goose.WithAllowOutofOrder(true))
	if err != nil {
		t.Fatal(err)
	}

	return provider
}

//nolint:paralleltest // Накат новых индексов на существующие метаданные.
func TestFileCursorMigrationUpgrade(t *testing.T) {
	file, session := uploadFixture()
	pool := testutil.PostgresWithSeed(t, "202612060001_file_list_cursor.sql", func(pool *pgxpool.Pool) {
		if err := New(pool, false).CreateUpload(t.Context(), file, session, testutil.UploadQuota()); err != nil {
			t.Fatal(err)
		}
	})
	loaded, err := New(pool, false).GetFile(t.Context(), file.ID)
	if err != nil || loaded.ID != file.ID || loaded.OwnerUserID != file.OwnerUserID {
		t.Fatal(loaded, err)
	}
	provider := fileCursorMigrationProvider(t, pool)
	if results, err := provider.Up(t.Context()); err != nil || len(results) != 0 {
		t.Fatal(results, err)
	}
}

//nolint:paralleltest // Проверяется отмена CREATE INDEX CONCURRENTLY на своей схеме.
func TestFileCursorMigrationRecovery(t *testing.T) {
	pool := testutil.Postgres(t)
	provider := fileCursorMigrationProvider(t, pool)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	for _, fixture := range []struct {
		name          string
		columns       string
		table         string
		predicate     string
		version       int64
		serverTimeout bool
	}{
		{
			name:      "idx_files_owner_created_id",
			columns:   "owner_user_id, created_at DESC, id DESC",
			table:     "files",
			predicate: "deleted_at IS NULL",
			version:   202612060001,
		},
		{
			name:      "idx_files_owner_status_cursor",
			columns:   "owner_user_id, status, created_at DESC, id DESC",
			table:     "files",
			predicate: "deleted_at IS NULL",
			version:   202612060002,
		},
		{
			name:      "media_deletion_ack_due",
			columns:   "ack_next_attempt_at, user_id",
			table:     "media_deleted_owners",
			version:   202612060004,
			predicate: "processed_at IS NOT NULL AND (ack_delivered_state IS NULL OR ack_delivered_state <> ack_target_state)",
		},
		{
			name:          "media_deletion_ack_due",
			columns:       "ack_next_attempt_at, user_id",
			table:         "media_deleted_owners",
			version:       202612060004,
			serverTimeout: true,
			predicate:     "processed_at IS NOT NULL AND (ack_delivered_state IS NULL OR ack_delivered_state <> ack_target_state)",
		},
	} {
		// Имена и SQL ниже фиксированы тестом, search_path содержит только его схему.
		if _, err := pool.Exec(ctx, "DROP INDEX CONCURRENTLY "+fixture.name); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, "DELETE FROM goose_db_version WHERE version_id = $1", fixture.version); err != nil {
			t.Fatal(err)
		}
		writer, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := writer.Exec(ctx, "LOCK TABLE "+fixture.table+" IN ROW EXCLUSIVE MODE"); err != nil {
			testutil.Rollback(t, writer)
			t.Fatal(err)
		}
		buildCtx, cancelBuild := context.WithCancel(ctx)
		builder, acquireErr := pool.Acquire(ctx)
		if acquireErr != nil {
			cancelBuild()
			testutil.Rollback(t, writer)
			t.Fatal(acquireErr)
		}
		t.Cleanup(builder.Release)
		builderPID := builder.Conn().PgConn().PID()
		if fixture.serverTimeout {
			if _, timeoutErr := builder.Exec(ctx, "SET lock_timeout='250ms'"); timeoutErr != nil {
				cancelBuild()
				testutil.Rollback(t, writer)
				t.Fatal(timeoutErr)
			}
		}
		finished := make(chan error, 1)
		go func() {
			_, buildErr := builder.Exec(buildCtx, "CREATE INDEX CONCURRENTLY "+fixture.name+" ON "+fixture.table+" ("+fixture.columns+") WHERE "+fixture.predicate)
			finished <- buildErr
		}()
		invalid := false
		for !invalid && ctx.Err() == nil {
			if err := pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM pg_index WHERE indexrelid=to_regclass($1) AND NOT indisvalid)", fixture.name).Scan(&invalid); err != nil {
				cancelBuild()
				testutil.Rollback(t, writer)
				<-finished //nolint:errcheck // Сборка индекса отменена, ждём освобождения подключения.
				t.Fatal(err)
			}
			if !invalid {
				time.Sleep(5 * time.Millisecond)
			}
		}
		if !fixture.serverTimeout {
			cancelBuild()
		}
		buildErr := <-finished
		cancelBuild()
		if fixture.serverTimeout {
			var timeoutError *pgconn.PgError
			if !errors.As(buildErr, &timeoutError) || timeoutError.Code != "55P03" || builder.Conn().IsClosed() {
				testutil.Rollback(t, writer)
				t.Fatal("expected server lock timeout on an open connection", buildErr)
			}
		}
		// Клиент уже мог вернуть context canceled, пока сервер еще ждет writer.
		active := true
		for active && ctx.Err() == nil {
			if err := pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=$1 AND state='active')", builderPID).Scan(&active); err != nil {
				testutil.Rollback(t, writer)
				t.Fatal(err)
			}
			if active {
				time.Sleep(5 * time.Millisecond)
			}
		}
		builder.Release()
		testutil.Rollback(t, writer)
		if !invalid || buildErr == nil || ctx.Err() != nil {
			t.Fatal("fixture did not leave an invalid index", fixture.name, buildErr, ctx.Err())
		}
		if _, err := provider.Up(ctx); err == nil || !strings.Contains(err.Error(), "not ready or has an unexpected definition") {
			t.Fatal("INVALID index must block migration", fixture.name, err)
		}
		var applied bool
		if err := pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM goose_db_version WHERE version_id=$1 AND is_applied)", fixture.version).Scan(&applied); err != nil || applied {
			t.Fatal("failed migration recorded as applied", applied, err)
		}
		if _, err := pool.Exec(ctx, "DROP INDEX CONCURRENTLY "+fixture.name); err != nil {
			t.Fatal(err)
		}
		wrongColumn := strings.TrimSpace(strings.Split(fixture.columns, ",")[0])
		if _, err := pool.Exec(ctx, "CREATE INDEX "+fixture.name+" ON "+fixture.table+" ("+wrongColumn+")"); err != nil {
			t.Fatal(err)
		}
		if _, err := provider.Up(ctx); err == nil || !strings.Contains(err.Error(), "not ready or has an unexpected definition") {
			t.Fatal("wrong valid index must block migration", err)
		}
		if _, err := pool.Exec(ctx, "DROP INDEX CONCURRENTLY "+fixture.name); err != nil {
			t.Fatal(err)
		}
		if _, err := provider.Up(ctx); err != nil {
			t.Fatal("recover migration", err)
		}
		var valid, ready bool
		if err := pool.QueryRow(ctx, "SELECT indisvalid, indisready FROM pg_index WHERE indexrelid=$1::regclass", fixture.name).Scan(&valid, &ready); err != nil || !valid || !ready {
			t.Fatal(valid, ready, err)
		}
		if results, err := provider.Up(ctx); err != nil || len(results) != 0 {
			t.Fatal("migration repeat", results, err)
		}
	}
}
