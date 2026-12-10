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
	"github.com/overmindv/media/internal/domain"
)

const (
	componentSetupTimeout     = time.Minute
	componentCleanupTimeout   = 10 * time.Second
	componentStatementTimeout = "30s"
	componentLockTimeout      = "2s"
	componentAdminSearchPath  = "pg_catalog"
)

var errComponentDSN = errors.New("COMPONENT_TEST_DSN must select a dedicated database ending in _test")

func componentConfig(dsn string) (*pgxpool.Config, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, errComponentDSN
	}
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errComponentDSN
	}
	if config.ConnConfig.Database == "" || !strings.HasSuffix(config.ConnConfig.Database, "_test") {
		return nil, errComponentDSN
	}
	config.ConnConfig.ConnectTimeout = 5 * time.Second
	config.ConnConfig.RuntimeParams["search_path"] = componentAdminSearchPath
	config.ConnConfig.RuntimeParams["lock_timeout"] = componentLockTimeout
	config.ConnConfig.RuntimeParams["statement_timeout"] = componentStatementTimeout

	return config, nil
}

func UploadQuota() domain.UploadQuota {
	return domain.UploadQuota{
		MaxBytes:             5 << 30,
		MaxMultipartSessions: 4,
	}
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
	adminConfig, err := componentConfig(os.Getenv("COMPONENT_TEST_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), componentSetupTimeout)
	defer cancel()
	admin, err := pgxpool.NewWithConfig(ctx, adminConfig)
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
		cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), componentCleanupTimeout)
		defer cancelCleanup()
		if _, dropErr := admin.Exec(cleanupCtx, "DROP SCHEMA "+quoted+" CASCADE"); dropErr != nil {
			t.Errorf("clean up test schema: %v", dropErr)
		}
	})
	config := adminConfig.Copy()
	config.ConnConfig.RuntimeParams["search_path"] = quoted
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	dir := filepath.Join("..", "..", "migrations")
	source, openErr := os.OpenRoot(dir)
	if openErr != nil {
		t.Fatal(openErr)
	}
	defer func() { _ = source.Close() }()
	if seed != nil {
		before := t.TempDir()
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
		if migrateErr := migrateComponent(ctx, config.ConnConfig, destination.FS()); migrateErr != nil {
			t.Fatal(migrateErr)
		}
		seed(pool)
	}
	if migrateErr := migrateComponent(ctx, config.ConnConfig, source.FS()); migrateErr != nil {
		t.Fatal(migrateErr)
	}

	return pool
}
