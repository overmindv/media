//go:build component

package httpapi

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/overmindv/media/internal/config"
	"github.com/overmindv/media/internal/domain"
	"github.com/overmindv/media/internal/repository"
	"github.com/overmindv/media/internal/service"
	"github.com/overmindv/media/internal/testutil"
)

//nolint:paralleltest // Отдельная схема с миграциями и реальным repository.
func TestFilePagesHTTPCompatibility(t *testing.T) {
	pool := testutil.Postgres(t)
	owner, other := uuid.NewString(), uuid.NewString()
	instant := time.UnixMicro(1234567).UTC()
	ids := []string{
		"00000000-0000-4000-8000-000000000003", "00000000-0000-4000-8000-000000000002", "00000000-0000-4000-8000-000000000001",
	}
	for _, id := range append(append([]string{}, ids...), uuid.NewString()) {
		user := owner
		if id != ids[0] && id != ids[1] && id != ids[2] {
			user = other
		}
		_, err := pool.Exec(t.Context(), `INSERT INTO files(id,owner_user_id,purpose,visibility,original_name,declared_content_type,size_bytes,checksum_sha256,status,created_at,updated_at)
VALUES($1,$2,'attachment','private','fixture.dat','application/octet-stream',1,'fixture','ready',$3,$3)`, id, user, instant)
		if err != nil {
			t.Fatal(err)
		}
	}
	mux := http.NewServeMux()
	Register(mux, service.New(repository.New(pool, false), nil, config.Config{}), map[string]string{serviceGateway: "gateway-fixture"}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	request := func(query, actor string) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(http.MethodGet, "/v1/files?"+query, nil)
		r.Header.Set(serviceTokenHeader, "gateway-fixture")
		r.Header.Set(userIDHeader, actor)
		r.Header.Set(userRolesHeader, "admin")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)

		return w
	}
	firstResponse := request("cursor=&limit=2&status=ready", strings.ToUpper(owner))
	var first domain.FilePage
	if err := json.Unmarshal(firstResponse.Body.Bytes(), &first); err != nil || firstResponse.Code != 200 || len(first.Items) != 2 || first.Items[0].ID != ids[0] || first.Items[1].ID != ids[1] || first.NextCursor == "" {
		t.Fatal(firstResponse.Code, first, err)
	}
	lastResponse := request("cursor="+url.QueryEscape(first.NextCursor)+"&limit=2&status=ready", owner)
	var last domain.FilePage
	if err := json.Unmarshal(lastResponse.Body.Bytes(), &last); err != nil || lastResponse.Code != 200 || len(last.Items) != 1 || last.Items[0].ID != ids[2] || last.NextCursor != "" {
		t.Fatal(lastResponse.Code, last, err)
	}
	if changed := request("cursor="+url.QueryEscape(first.NextCursor)+"&status=processing", owner); changed.Code != 400 {
		t.Fatal(changed.Code)
	}
	if changed := request("cursor="+url.QueryEscape(first.NextCursor)+"&status=ready", other); changed.Code != 400 {
		t.Fatal(changed.Code)
	}
	legacyResponse := request("limit=2&offset=1&status=ready", owner)
	var legacy domain.FileList
	decoder := json.NewDecoder(legacyResponse.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&legacy); err != nil || legacyResponse.Code != 200 || legacy.Limit != 2 || legacy.Offset != 1 || len(legacy.Items) != 2 || legacy.Items[0].ID != ids[1] {
		t.Fatal(legacyResponse.Code, legacy, err)
	}
	defaultResponse := request("cursor=", owner)
	var defaultPage domain.FilePage
	if err := json.Unmarshal(defaultResponse.Body.Bytes(), &defaultPage); err != nil || defaultResponse.Code != 200 || defaultPage.Limit != domain.DefaultFilePageSize || len(defaultPage.Items) != 3 || defaultPage.NextCursor != "" {
		t.Fatal(defaultPage, err)
	}
	if _, err := pool.Exec(t.Context(), `INSERT INTO media_deleted_owners(user_id,request_id,revision,deleted_at) VALUES($1,$2,1,now())`, owner, uuid.NewString()); err != nil {
		t.Fatal(err)
	}
	emptyResponse := request("cursor=&status=ready", owner)
	if emptyResponse.Code != 200 || !strings.Contains(emptyResponse.Body.String(), `"items":[]`) || !strings.Contains(emptyResponse.Body.String(), `"next_cursor":""`) {
		t.Fatal(emptyResponse.Code, emptyResponse.Body.String())
	}
}
