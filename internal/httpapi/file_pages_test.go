package httpapi

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/overmindv/media/internal/config"
	"github.com/overmindv/media/internal/service"
)

const missingFilePageIdentity = "none"

func TestFilePagesRejectInvalidRequestsBeforeRepository(t *testing.T) {
	t.Parallel()
	for _, fixture := range []struct {
		query  string
		actor  string
		caller string
		want   int
	}{
		{
			query: "cursor=&offset=0",
			want:  400,
		}, {
			query: "cursor=&cursor=",
			want:  400,
		},
		{
			query: "cursor=&limit=2&limit=2",
			want:  400,
		}, {
			query: "cursor=&status=ready&status=ready",
			want:  400,
		},
		{
			query: "cursor=&limit=0",
			want:  400,
		}, {
			query: "cursor=&limit=101",
			want:  400,
		},
		{
			query: "cursor=&limit=",
			want:  400,
		}, {
			query: "cursor=&limit=no",
			want:  400,
		},
		{
			query: "cursor=&limit=9223372036854775808",
			want:  400,
		}, {
			query: "cursor=&status=invalid",
			want:  400,
		},
		{
			query: "cursor=invalid",
			want:  400,
		}, {
			query: "cursor=" + strings.Repeat("a", 513),
			want:  400,
		},
		{
			query: "cursor=%QQ",
			want:  400,
		}, {
			query: "cursor=;limit=2",
			want:  400,
		},
		{
			query: "cursor=",
			actor: missingFilePageIdentity,
			want:  403,
		}, {
			query: "cursor=",
			actor: "invalid",
			want:  403,
		},
		{
			query:  "cursor=",
			caller: serviceUsers,
			want:   403,
		}, {
			query:  "cursor=",
			caller: missingFilePageIdentity,
			want:   403,
		},
	} {
		t.Run(fixture.query+fixture.actor+fixture.caller, func(t *testing.T) {
			t.Parallel()
			mux := http.NewServeMux()
			Register(mux, service.New(nil, nil, config.Config{}), map[string]string{serviceGateway: "gateway-fixture", serviceUsers: "users-fixture"}, slog.New(slog.NewTextHandler(io.Discard, nil)))
			r := httptest.NewRequest(http.MethodGet, "/v1/files?"+fixture.query, nil)
			caller := fixture.caller
			if caller == "" {
				caller = serviceGateway
			}
			if caller != missingFilePageIdentity {
				r.Header.Set(serviceTokenHeader, caller+"-fixture")
			}
			actor := fixture.actor
			if actor == "" {
				actor = uuid.NewString()
			}
			if actor != missingFilePageIdentity {
				r.Header.Set(userIDHeader, actor)
			}
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, r)
			if w.Code != fixture.want {
				t.Fatal(w.Code, w.Body.String())
			}
			if strings.Contains(w.Body.String(), fixture.query) {
				t.Fatal("query reflected in error")
			}
		})
	}
}
