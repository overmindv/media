package repair

import (
	"testing"
	"time"
)

func TestSnapshotsHaveStableIdentityAndRejectUnknownVersions(t *testing.T) {
	t.Parallel()
	when := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	old := Snapshot{{
		ID:         "old",
		ETag:       "etag",
		ModifiedAt: when,
		Size:       1,
	}, {
		ID:         "new",
		ETag:       "next",
		ModifiedAt: when,
		Size:       1,
		Latest:     true,
	}}
	reversed := Snapshot{old[1], old[0]}
	a, err := old.Fingerprint()
	if err != nil {
		t.Fatal(err)
	}
	b, err := reversed.Fingerprint()
	if err != nil || a != b || !old.Valid() {
		t.Fatal("snapshot identity changed with order", err)
	}
	if !(Snapshot{old[1]}).SubsetOf(old) || (Snapshot{{
		ID: "unknown",
	}}).SubsetOf(old) {
		t.Error("unsafe version subset")
	}
	for _, value := range []Snapshot{
		{{
			ID:         "",
			ETag:       "etag",
			ModifiedAt: when,
			Latest:     true,
		}},
		{{
			ID:         "id",
			ModifiedAt: when,
			Latest:     true,
		}},
		{old[0], old[0]},
		{{
			ID:         "id",
			ModifiedAt: when,
			Marker:     true,
		}},
	} {
		if value.Valid() {
			t.Error("invalid version accepted")
		}
	}
}

func TestRetiredKeysIncludeVersionsHiddenByDeleteMarkers(t *testing.T) {
	t.Parallel()
	marker := Snapshot{{
		ID:         "delete-marker",
		ModifiedAt: time.Now(),
		Marker:     true,
		Latest:     true,
	}}
	if Classify(Metadata{
		Known:   true,
		Retired: true,
	}, marker) != Reappeared {
		t.Error("hidden versions ignored")
	}
	if Classify(Metadata{
		Known:    true,
		Used:     true,
		Expected: true,
	}, marker) != Missing {
		t.Error("unreadable referenced file not reported")
	}
	if Classify(Metadata{
		Known: true,
		Used:  true,
	}, nil) != "" {
		t.Error("unfinished worker upload counted as missing")
	}
	for _, key := range []string{"/originals/file", "originals/../file", "originals//file", "uploads/file", "originals/a\n"} {
		if ValidKey(key) {
			t.Error("unsafe repair key accepted")
		}
	}
}
