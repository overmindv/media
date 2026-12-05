//go:build component

package testutil

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/overmindv/media/internal/domain"
	"github.com/overmindv/parker"
)

func UploadQuota() domain.UploadQuota {
	return domain.UploadQuota{MaxBytes: 5 << 30, MaxMultipartSessions: 4}
}

func Postgres(t testing.TB) *pgxpool.Pool {
	t.Helper()

	return PostgresWithSeed(t, "", nil)
}

// Rollback проверяет завершение тестовой транзакции, включая путь после Commit.
func Rollback(t testing.TB, tx pgx.Tx) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := tx.Rollback(ctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
		t.Error("rollback test transaction:", err)
	}
}

func PostgresWithSeed(t testing.TB, migration string, seed func(*pgxpool.Pool)) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("COMPONENT_TEST_DSN")
	if dsn == "" {
		t.Fatal("COMPONENT_TEST_DSN is required for component tests")
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	schema := "media_test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	quoted := pgx.Identifier{schema}.Sanitize()
	if _, createErr := admin.Exec(ctx, "CREATE SCHEMA "+quoted); createErr != nil {
		t.Fatal(createErr)
	}
	t.Cleanup(func() {
		if _, dropErr := admin.Exec(ctx, "DROP SCHEMA "+quoted+" CASCADE"); dropErr != nil {
			t.Errorf("clean up test schema: %v", dropErr)
		}
	})
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	config.ConnConfig.RuntimeParams["search_path"] = schema
	migrationDSN := stdlib.RegisterConnConfig(config.ConnConfig)
	t.Cleanup(func() { stdlib.UnregisterConnConfig(migrationDSN) })
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	dir := filepath.Join("..", "..", "migrations")
	if seed != nil {
		before := t.TempDir()
		source, openErr := os.OpenRoot(dir)
		if openErr != nil {
			t.Fatal(openErr)
		}
		defer func() { _ = source.Close() }()
		destination, openErr := os.OpenRoot(before)
		if openErr != nil {
			t.Fatal(openErr)
		}
		defer func() { _ = destination.Close() }()
		entries, listErr := fs.ReadDir(source.FS(), ".")
		if listErr != nil {
			t.Fatal(listErr)
		}
		for _, entry := range entries {
			name := entry.Name()
			if entry.IsDir() || filepath.Ext(name) != ".sql" || name >= migration {
				continue
			}
			data, readErr := source.ReadFile(name)
			if readErr != nil {
				t.Fatal(readErr)
			}
			if writeErr := destination.WriteFile(name, data, 0600); writeErr != nil {
				t.Fatal(writeErr)
			}
		}
		if migrateErr := parker.RunMigrate(before, migrationDSN, "up"); migrateErr != nil {
			t.Fatal(migrateErr)
		}
		seed(pool)
	}
	if migrateErr := parker.RunMigrate(dir, migrationDSN, "up"); migrateErr != nil {
		t.Fatal(migrateErr)
	}

	return pool
}
