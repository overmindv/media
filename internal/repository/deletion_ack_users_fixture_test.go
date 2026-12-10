//go:build component

package repository

import (
	"context"
	"debug/buildinfo"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	osexec "os/exec"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

const ackUsersRef = "da32a0c01ee04ac02ea46564daabd8a63ba3c7e2"

func startAcknowledgementUsers(t *testing.T, media *Postgres) (string, string, *pgxpool.Pool) {
	t.Helper()
	binary, migrations := os.Getenv("PRIVACY_TEST_USERS_BINARY"), os.Getenv("PRIVACY_TEST_USERS_MIGRATIONS")
	if binary == "" || migrations == "" {
		if os.Getenv("PRIVACY_TEST_USERS_REQUIRED") == "true" {
			t.Fatal("Users fixture binary and migrations are required")
		}
		t.Skip("build the pinned Users fixture for live acknowledgement tests")
	}
	info, err := buildinfo.ReadFile(binary)
	if err != nil {
		t.Fatal("cannot read Users fixture build information")
	}
	var ref, modified string
	for _, setting := range info.Settings {
		switch setting.Key {
		case "vcs.revision":
			ref = setting.Value
		case "vcs.modified":
			modified = setting.Value
		}
	}
	if ref != ackUsersRef || modified != "false" {
		t.Fatal("Users fixture does not match the pinned clean source")
	}
	schema := "ack_users_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	quoted := pgx.Identifier{schema}.Sanitize()
	if _, err = media.pool.Exec(t.Context(), "CREATE SCHEMA "+quoted); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, cleanupErr := media.pool.Exec(ctx, "DROP SCHEMA "+quoted+" CASCADE"); cleanupErr != nil {
			t.Error("clean up owned Users schema", cleanupErr)
		}
	})
	config := media.pool.Config().Copy()
	config.ConnConfig.RuntimeParams["search_path"] = quoted
	pool, err := pgxpool.NewWithConfig(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	db := stdlib.OpenDB(*config.ConnConfig)
	defer func() { _ = db.Close() }()
	provider, err := goose.NewProvider(goose.DialectPostgres, db, os.DirFS(migrations))
	if err != nil {
		t.Fatal("initialize Users migrations", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	_, err = provider.Up(ctx)
	cancel()
	if err != nil {
		t.Fatal("migrate isolated Users schema", err)
	}
	dependency := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(dependency.Close)
	owners := make(map[string]map[string]string)
	mediaToken := ""
	for _, name := range []string{"tasks", "recommendations", "content", "media", "rating", "feed", "sandbox"} {
		token := "fixture-" + uuid.NewString()
		owners[name] = map[string]string{"url": dependency.URL, "token": token}
		if name == "media" {
			mediaToken = token
		}
	}
	ownerJSON, err := json.Marshal(owners)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err = listener.Close(); err != nil {
		t.Fatal(err)
	}
	database, err := url.Parse(os.Getenv("COMPONENT_TEST_DSN"))
	if err != nil || (database.Scheme != "postgres" && database.Scheme != "postgresql") {
		t.Fatal("live Users fixture requires a PostgreSQL URL")
	}
	if database.User != nil {
		database.User = url.User(database.User.Username())
	}
	query := database.Query()
	query.Del("password")
	query.Set("search_path", schema)
	database.RawQuery = query.Encode()
	// Минимальное окружение не наследует credentials рабочего workspace.
	env := []string{
		"PATH=" + os.Getenv("PATH"), "ENV=test", "SERVICE_NAME=ack-users-fixture", "HTTP_ADDR=" + address,
		"DATABASE_URL=" + database.String(), "PGPASSWORD=" + config.ConnConfig.Password,
		"USERS_PROFILE=local", "JWT_SECRET=fixture-" + uuid.NewString(),
		"MEDIA_URL=" + dependency.URL, "MEDIA_USERS_TOKEN=fixture-" + uuid.NewString(),
		"USERS_PRIVACY_ENABLED=true", "USERS_PRIVACY_OWNERS=" + string(ownerJSON), "KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:1",
	}
	processContext, stop := context.WithCancel(t.Context())
	command := osexec.CommandContext(processContext, binary, "serve") //nolint:gosec // Только проверенная тестовая сборка Users, без shell.
	command.Env, command.Dir, command.Stdout, command.Stderr = env, t.TempDir(), io.Discard, io.Discard
	if err := command.Start(); err != nil {
		stop()
		t.Fatal("Users fixture start failed")
	}
	done := make(chan struct{})
	go func() { _ = command.Wait(); close(done) }()
	t.Cleanup(func() {
		stop()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("Users fixture did not stop")
		}
	})
	base := "http://" + address
	client := &http.Client{
		Timeout: time.Second,
	}
	deadline := time.Now().Add(15 * time.Second)
	for {
		response, err := client.Get(base + "/health")
		if err == nil {
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK {
				return base, mediaToken, pool
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("Users fixture did not become healthy")
		}
		time.Sleep(50 * time.Millisecond)
	}
}
