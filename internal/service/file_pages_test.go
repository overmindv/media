package service

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/overmindv/media/internal/apperror"
	"github.com/overmindv/media/internal/domain"
)

func TestFileCursorRoundTrip(t *testing.T) {
	t.Parallel()
	scope := fileCursorScope(uuid.NewString(), "ready")
	for _, instant := range []time.Time{time.UnixMicro(0).UTC(), time.UnixMicro(-1).UTC(), time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC)} {
		position := domain.FilePosition{
			ID:        uuid.NewString(),
			CreatedAt: instant,
		}
		cursor, err := encodeFileCursor(position, scope)
		if err != nil || len(cursor) > domain.MaxFileCursorBytes {
			t.Fatal(cursor, err)
		}
		decoded, err := decodeFileCursor(cursor, scope)
		if err != nil || decoded == nil || !reflect.DeepEqual(*decoded, position) {
			t.Fatal(decoded, position, err)
		}
	}
	if position, err := decodeFileCursor("", scope); err != nil || position != nil {
		t.Fatal(position, err)
	}
}

func TestFileCursorRejectsNoncanonicalPayload(t *testing.T) {
	t.Parallel()
	scope := fileCursorScope(uuid.NewString(), "ready")
	payload := fileCursor{
		Version: 1,
		Scope:   scope,
		Micros:  1234567,
		ID:      "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
	}
	data, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	raw := string(data)
	canonical := base64.RawURLEncoding.EncodeToString(data)
	fixtures := map[string]string{
		"invalid base64": "not~base64", "too long": strings.Repeat("a", domain.MaxFileCursorBytes+1),
		"padding": canonical + "=", "newline": canonical + "\n",
	}
	for name, changed := range map[string]string{
		"duplicate key":                strings.Replace(raw, `"v":1`, `"v":1,"v":1`, 1),
		"case insensitive key":         strings.Replace(raw, `"v":1`, `"V":1`, 1),
		"unknown field":                strings.Replace(raw, `"v":1`, `"v":1,"other":0`, 1),
		"version":                      strings.Replace(raw, `"v":1`, `"v":2`, 1),
		"scope":                        strings.Replace(raw, scope, fileCursorScope(uuid.NewString(), "ready"), 1),
		"missing timestamp":            strings.Replace(raw, `"t":1234567,`, "", 1),
		"null timestamp":               strings.Replace(raw, `"t":1234567`, `"t":null`, 1),
		"timestamp overflow":           strings.Replace(raw, `"t":1234567`, `"t":9223372036854775808`, 1),
		"timestamp outside JSON range": strings.Replace(raw, `"t":1234567`, `"t":9223372036854775807`, 1),
		"invalid UUID":                 strings.Replace(raw, payload.ID, "invalid", 1),
		"uppercase UUID":               strings.Replace(raw, payload.ID, strings.ToUpper(payload.ID), 1),
		"whitespace":                   " " + raw, "trailing value": raw + "{}", "null": "null",
	} {
		fixtures[name] = base64.RawURLEncoding.EncodeToString([]byte(changed))
	}
	for name, cursor := range fixtures {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if position, err := decodeFileCursor(cursor, scope); !errors.Is(err, errInvalidFileCursor) || position != nil {
				t.Fatal(position, err)
			}
		})
	}
	for _, position := range []domain.FilePosition{
		{
			ID:        "invalid",
			CreatedAt: time.UnixMicro(0),
		},
		{
			ID:        uuid.NewString(),
			CreatedAt: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC),
		},
		{
			ID:        uuid.NewString(),
			CreatedAt: time.Unix(1, 1),
		},
	} {
		if _, err := encodeFileCursor(position, scope); !errors.Is(err, errInvalidFileCursor) {
			t.Fatal(err)
		}
	}
}

type filePageRepository struct {
	fakeRepository
	items  []domain.File
	err    error
	calls  int
	owner  string
	status string
	limit  int
	after  *domain.FilePosition
}

func (r *filePageRepository) ListFilesPage(_ context.Context, owner, status string, limit int, after *domain.FilePosition) ([]domain.File, error) {
	r.calls++
	r.owner, r.status, r.limit, r.after = owner, status, limit, after

	return r.items, r.err
}

func TestListFilesPageLookaheadAndScope(t *testing.T) {
	t.Parallel()
	owner := uuid.NewString()
	instant := time.UnixMicro(1234567).UTC()
	repo := &filePageRepository{
		items: []domain.File{
			{
				ID:        uuid.NewString(),
				CreatedAt: instant,
			}, {
				ID:        uuid.NewString(),
				CreatedAt: instant.Add(-time.Microsecond),
			},
			{
				ID:        uuid.NewString(),
				CreatedAt: instant.Add(-2 * time.Microsecond),
			},
		},
	}
	svc := New(repo, nil, testConfig())
	page, err := svc.ListFilesPage(t.Context(), domain.Actor{
		UserID: strings.ToUpper(owner),
	}, "ready", 2, "")
	if err != nil || len(page.Items) != 2 || page.Limit != 2 || page.NextCursor == "" {
		t.Fatal(page, err)
	}
	if repo.owner != owner || repo.status != "ready" || repo.limit != 2 || repo.after != nil {
		t.Fatal(repo)
	}
	repo.items = repo.items[2:]
	last, err := svc.ListFilesPage(t.Context(), domain.Actor{
		UserID: owner,
	}, "ready", 2, page.NextCursor)
	if err != nil || len(last.Items) != 1 || last.NextCursor != "" || repo.after == nil || repo.after.ID != page.Items[1].ID || !repo.after.CreatedAt.Equal(page.Items[1].CreatedAt) {
		t.Fatal(last, repo.after, err)
	}
	repo.items = nil
	empty, err := svc.ListFilesPage(t.Context(), domain.Actor{
		UserID: owner,
	}, "ready", 2, page.NextCursor)
	if err != nil || empty.Items == nil || len(empty.Items) != 0 || empty.NextCursor != "" {
		t.Fatal(empty, err)
	}
	for _, fixture := range []struct {
		actor  domain.Actor
		status string
		cursor string
		limit  int
		want   int
	}{
		{
			actor: domain.Actor{
				UserID: uuid.NewString(),
			},
			status: "ready",
			cursor: page.NextCursor,
			limit:  2,
			want:   400,
		},
		{
			actor: domain.Actor{
				UserID: owner,
			},
			status: "processing",
			cursor: page.NextCursor,
			limit:  2,
			want:   400,
		},
		{
			actor: domain.Actor{
				UserID: owner,
			},
			status: "READY",
			limit:  2,
			want:   400,
		},
		{
			actor: domain.Actor{
				UserID: owner,
			},
			limit: 0,
			want:  400,
		},
		{
			actor: domain.Actor{
				UserID: owner,
			},
			limit: 101,
			want:  400,
		},
		{
			actor: domain.Actor{
				UserID: "invalid",
			},
			limit: 2,
			want:  403,
		},
		{
			limit: 2,
			want:  403,
		},
	} {
		calls := repo.calls
		_, err := svc.ListFilesPage(t.Context(), fixture.actor, fixture.status, fixture.limit, fixture.cursor)
		var public *apperror.Error
		if !errors.As(err, &public) || public.Status != fixture.want || repo.calls != calls {
			t.Fatal(err, repo.calls, calls)
		}
	}
	repo.err = errors.New("fixture repository failure")
	if _, err := svc.ListFilesPage(t.Context(), domain.Actor{
		UserID: owner,
	}, "", 2, ""); !errors.Is(err, repo.err) {
		t.Fatal(err)
	}
	repo.err = nil
	repo.items = []domain.File{{
		ID: "invalid",
	}, {
		ID: uuid.NewString(),
	}}
	if _, err := svc.ListFilesPage(t.Context(), domain.Actor{
		UserID: owner,
	}, "", 1, ""); err == nil {
		t.Fatal("invalid stored position must fail")
	} else {
		var public *apperror.Error
		if errors.As(err, &public) && public.Status == http.StatusBadRequest {
			t.Fatal("stored position is not a request error")
		}
	}
}
