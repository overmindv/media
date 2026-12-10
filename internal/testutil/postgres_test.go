//go:build component

package testutil

import (
	"errors"
	"net"
	"net/url"
	"sync/atomic"
	"testing"
	"time"
)

const fixtureDatabase = "media_test"

//nolint:paralleltest // Проверяем fallback имени БД из env.
func TestComponentConfigRejectsNonTestDatabase(t *testing.T) {
	t.Setenv("PGDATABASE", "media")
	for _, dsn := range []string{
		"", " ", "postgres://%invalid",
		"postgres://fixture@127.0.0.1/media?sslmode=disable",
		"postgres://fixture@127.0.0.1/tasks?sslmode=disable",
		"postgres://fixture@127.0.0.1/media?application_name=media_test&sslmode=disable",
		"postgres://fixture:marker_test@127.0.0.1/media?sslmode=disable",
		"postgres://fixture@127.0.0.1/media_test?dbname=media&sslmode=disable",
		"host=127.0.0.1 user=fixture dbname='' sslmode=disable",
		"host=127.0.0.1 user=fixture dbname='media_test ' sslmode=disable",
		"host=127.0.0.1 user=fixture dbname=media_TEST sslmode=disable",
		"host=127.0.0.1 user=fixture password=marker_test dbname=media sslmode=disable",
		"host=127.0.0.1 user=fixture sslmode=disable",
	} {
		config, err := componentConfig(dsn)
		if config != nil || !errors.Is(err, errComponentDSN) {
			t.Error("unsafe component DSN was not rejected with a static error")
		}
	}
	t.Setenv("PGDATABASE", fixtureDatabase)
	if config, err := componentConfig(""); config != nil || !errors.Is(err, errComponentDSN) {
		t.Error("empty DSN used environment defaults")
	}
	config, err := componentConfig("host=127.0.0.1 user=fixture sslmode=disable")
	if err != nil || config.ConnConfig.Database != fixtureDatabase {
		t.Error("explicit DSN did not validate the resolved environment database")
	}
}

func TestComponentConfigAcceptsDedicatedDatabase(t *testing.T) {
	t.Parallel()
	for _, dsn := range []string{
		"postgres://fixture@127.0.0.1:1/media_test?sslmode=disable",
		"postgres://fixture@127.0.0.1:1/media%5Ftest?sslmode=disable",
		"postgres://fixture@127.0.0.1:1/media?dbname=media_test&sslmode=disable",
		"host=127.0.0.1 port=1 user=fixture dbname=media_test sslmode=disable",
		"host=127.0.0.1 port=1 user=fixture dbname=media_test connect_timeout=999 statement_timeout=0 lock_timeout=0 search_path=public sslmode=disable",
	} {
		config, err := componentConfig(dsn)
		if err != nil {
			t.Fatal("dedicated component DSN was rejected")
		}
		if config.ConnConfig.Database != fixtureDatabase || config.ConnConfig.ConnectTimeout != 5*time.Second ||
			config.ConnConfig.RuntimeParams["statement_timeout"] != "30s" ||
			config.ConnConfig.RuntimeParams["lock_timeout"] != "2s" ||
			config.ConnConfig.RuntimeParams["search_path"] != "pg_catalog" {
			t.Error("component DSN did not enforce database and timeout boundaries")
		}
	}
}

type componentFailure struct {
	args []any
}

type componentProbe struct {
	testing.TB
}

func (componentProbe) Fatal(args ...any) {
	panic(componentFailure{
		args: args,
	})
}

//nolint:paralleltest // PostgresWithSeed получает DSN через env.
func TestPostgresRejectsBeforeDial(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var dialed atomic.Bool
	done := make(chan struct{})
	t.Cleanup(func() {
		_ = listener.Close()
		<-done
	})
	go func() {
		defer close(done)
		if conn, acceptErr := listener.Accept(); acceptErr == nil {
			dialed.Store(true)
			_ = conn.Close()
		}
	}()
	dsn := url.URL{
		Scheme: "postgres",
		Host:   listener.Addr().String(),
		Path:   "/media",
	}
	query := dsn.Query()
	query.Set("sslmode", "disable")
	query.Set("application_name", "media_test")
	dsn.RawQuery = query.Encode()
	t.Setenv("COMPONENT_TEST_DSN", dsn.String())
	var failure any
	func() {
		defer func() { failure = recover() }()
		Postgres(componentProbe{
			TB: t,
		})
	}()
	captured, ok := failure.(componentFailure)
	if !ok || len(captured.args) != 1 || captured.args[0] != errComponentDSN {
		t.Error("fixture did not stop at DSN validation")
	}
	if dialed.Load() {
		t.Error("fixture connected before rejecting a non-test database")
	}
}
