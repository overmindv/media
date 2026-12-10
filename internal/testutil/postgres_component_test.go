//go:build component

package testutil

import (
	"context"
	"os"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//nolint:paralleltest // Сохраняем последовательность component-набора с миграциями.
func TestPostgresSchemaIsolationAndCleanup(t *testing.T) {
	config, err := componentConfig(os.Getenv("COMPONENT_TEST_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	admin, err := pgxpool.NewWithConfig(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	neighbor := "media_neighbor_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	quoted := pgx.Identifier{neighbor}.Sanitize()
	if _, createErr := admin.Exec(t.Context(), "CREATE SCHEMA "+quoted); createErr != nil {
		t.Fatal(createErr)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), componentCleanupTimeout)
		defer cancel()
		if _, dropErr := admin.Exec(ctx, "DROP SCHEMA "+quoted+" CASCADE"); dropErr != nil {
			t.Error(dropErr)
		}
	})
	canary := pgx.Identifier{neighbor, "fixture"}.Sanitize()
	if _, createErr := admin.Exec(t.Context(), "CREATE TABLE "+canary+"(value text)"); createErr != nil {
		t.Fatal(createErr)
	}
	if _, seedErr := admin.Exec(t.Context(), "INSERT INTO "+canary+" VALUES('preserved')"); seedErr != nil {
		t.Fatal(seedErr)
	}
	const publicRelations = `SELECT coalesce(string_agg(c.relname||':'||c.relkind::text,',' ORDER BY c.relname),'')
FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public'`
	var publicBefore, publicAfter string
	if readErr := admin.QueryRow(t.Context(), publicRelations).Scan(&publicBefore); readErr != nil {
		t.Fatal(readErr)
	}
	var schemas []string
	for _, name := range []string{"first", "second"} {
		t.Run(name, func(t *testing.T) {
			pool := Postgres(t)
			var schema string
			if readErr := pool.QueryRow(t.Context(), "SELECT current_schema()").Scan(&schema); readErr != nil {
				t.Fatal(readErr)
			}
			if !strings.HasPrefix(schema, "media_test_") {
				t.Fatal("fixture did not use an owned schema")
			}
			schemas = append(schemas, schema)
			var history int
			if readErr := pool.QueryRow(t.Context(), "SELECT count(*) FROM goose_db_version WHERE is_applied").Scan(&history); readErr != nil || history < 2 {
				t.Fatal("fixture migration history missing", readErr)
			}
		})
	}
	if len(schemas) != 2 || schemas[0] == schemas[1] {
		t.Fatal("fixtures shared a schema")
	}
	var remaining int
	if readErr := admin.QueryRow(t.Context(), "SELECT count(*) FROM pg_namespace WHERE nspname=ANY($1)", schemas).Scan(&remaining); readErr != nil || remaining != 0 {
		t.Error("fixture cleanup left an owned schema", readErr)
	}
	var value string
	if readErr := admin.QueryRow(t.Context(), "SELECT value FROM "+canary).Scan(&value); readErr != nil || value != "preserved" {
		t.Error("fixture changed the neighboring schema data", readErr)
	}
	if readErr := admin.QueryRow(t.Context(), publicRelations).Scan(&publicAfter); readErr != nil || publicAfter != publicBefore {
		t.Error("fixture changed public relations", readErr)
	}
}

//nolint:paralleltest // Сохраняем последовательность component-набора с миграциями.
func TestComponentMigrationDeadline(t *testing.T) {
	pool := Postgres(t)
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancel()
	source := fstest.MapFS{
		"999999999999_deadline.sql": {
			Data: []byte("-- +goose Up\nSELECT pg_sleep(30);\nCREATE TABLE deadline_should_not_exist(id int);\n"),
		},
	}
	started := time.Now()
	err := migrateComponent(ctx, pool.Config().ConnConfig, source)
	if err == nil || ctx.Err() == nil {
		t.Fatal("migration ignored its context deadline")
	}
	if time.Since(started) > 5*time.Second {
		t.Error("migration outlived its context deadline")
	}
	var exists bool
	if readErr := pool.QueryRow(t.Context(), "SELECT to_regclass('deadline_should_not_exist') IS NOT NULL").Scan(&exists); readErr != nil || exists {
		t.Error("canceled migration committed a late statement", readErr)
	}
}
