package repair

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	Missing     = "missing"
	Orphan      = "orphan"
	Reappeared  = "reappeared"
	MaxVersions = 1000
	BatchSize   = 20
)

var ErrUnsafe = errors.New("unsafe media repair target")
var ErrChanged = errors.New("media repair target changed")

type Version struct {
	ID         string    `json:"id"`
	ETag       string    `json:"etag"`
	ModifiedAt time.Time `json:"modified_at"`
	Size       int64     `json:"size"`
	Latest     bool      `json:"latest"`
	Marker     bool      `json:"marker"`
}

type Snapshot []Version

func (s Snapshot) Valid() bool {
	if len(s) > MaxVersions {
		return false
	}
	seen := make(map[string]bool, len(s))
	latest := 0
	for _, version := range s {
		if version.ID == "" || len(version.ID) > 1024 || seen[version.ID] ||
			version.ModifiedAt.IsZero() || version.ModifiedAt.Year() < 1 || version.ModifiedAt.Year() > 9999 ||
			!utf8.ValidString(version.ID) || version.Size < 0 || len(version.ETag) > 256 ||
			(!version.Marker && version.ETag == "") {
			return false
		}
		seen[version.ID] = true
		if version.Latest {
			latest++
		}
	}

	return (len(s) == 0 && latest == 0) || latest == 1
}

func (s Snapshot) LogicalMissing() bool {
	for _, version := range s {
		if version.Latest {
			return version.Marker
		}
	}

	return true
}

func (s Snapshot) ModifiedAt() time.Time {
	var result time.Time
	for _, version := range s {
		if version.ModifiedAt.After(result) {
			result = version.ModifiedAt
		}
	}

	return result
}

func (s Snapshot) JSON() ([]byte, error) {
	ordered := append(Snapshot{}, s...)
	slices.SortFunc(ordered, func(a, b Version) int { return strings.Compare(a.ID, b.ID) })

	return json.Marshal(ordered)
}

func (s Snapshot) Fingerprint() (string, error) {
	raw, err := s.JSON()
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)

	return hex.EncodeToString(sum[:]), nil
}

func (s Snapshot) SubsetOf(old Snapshot) bool {
	versions := make(map[string]Version, len(old))
	for _, version := range old {
		versions[version.ID] = version
	}
	for _, version := range s {
		previous, ok := versions[version.ID]
		if !ok || previous.ETag != version.ETag || previous.Marker != version.Marker || previous.Size != version.Size ||
			!previous.ModifiedAt.Equal(version.ModifiedAt) {
			return false
		}
	}

	return true
}

type Metadata struct {
	Known    bool
	Used     bool
	Expected bool
	Retired  bool
}

type ObjectPage struct {
	Keys      []string
	Snapshots map[string]Snapshot
}

func Classify(metadata Metadata, snapshot Snapshot) string {
	if metadata.Expected {
		if snapshot.LogicalMissing() {
			return Missing
		}

		return ""
	}
	if metadata.Used {
		return ""
	}
	if len(snapshot) == 0 {
		return ""
	}
	if metadata.Retired {
		return Reappeared
	}
	if !metadata.Known {
		return Orphan
	}

	return ""
}

func ValidKey(key string) bool {
	if len(key) == 0 || len(key) > 1024 || !utf8.ValidString(key) || strings.ContainsFunc(key, unicode.IsControl) {
		return false
	}
	if !strings.HasPrefix(key, "originals/") && !strings.HasPrefix(key, "variants/") && !strings.HasPrefix(key, "public/verified/variants/") {
		return false
	}
	for _, part := range strings.Split(key, "/") {
		if part == "." || part == ".." || part == "" {
			return false
		}
	}

	return true
}

type Finding struct {
	ID          string
	Bucket      string
	Key         string
	Kind        string
	Fingerprint string
	FirstSeen   time.Time
	ObjectTime  *time.Time
	Retired     bool
	Done        bool
	Result      string
	Versions    Snapshot
}
