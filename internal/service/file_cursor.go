package service

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"time"

	"github.com/google/uuid"
	"github.com/overmindv/media/internal/domain"
)

var errInvalidFileCursor = errors.New("invalid file cursor")

type fileCursor struct {
	Version int    `json:"v"`
	Scope   string `json:"q"`
	Micros  int64  `json:"t"`
	ID      string `json:"id"`
}

func fileCursorScope(owner, status string) string {
	digest := sha256.Sum256([]byte("media/files/v1\x00" + owner + "\x00" + status))

	return hex.EncodeToString(digest[:])
}

func encodeFileCursor(position domain.FilePosition, scope string) (string, error) {
	id, err := uuid.Parse(position.ID)
	if err != nil || id.String() != position.ID || !validFileCursorTime(position.CreatedAt) {
		return "", errInvalidFileCursor
	}
	data, err := json.Marshal(fileCursor{
		Version: 1,
		Scope:   scope,
		Micros:  position.CreatedAt.UnixMicro(),
		ID:      position.ID,
	})
	if err != nil {
		return "", err
	}

	return base64.RawURLEncoding.EncodeToString(data), nil
}

func decodeFileCursor(cursor, scope string) (*domain.FilePosition, error) {
	if cursor == "" {
		return nil, nil
	}
	if len(cursor) > domain.MaxFileCursorBytes {
		return nil, errInvalidFileCursor
	}
	data, err := base64.RawURLEncoding.Strict().DecodeString(cursor)
	if err != nil {
		return nil, errInvalidFileCursor
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var payload fileCursor
	if err = decoder.Decode(&payload); err != nil || decoder.Decode(new(any)) != io.EOF {
		return nil, errInvalidFileCursor
	}
	canonical, err := json.Marshal(payload)
	if err != nil || !bytes.Equal(data, canonical) || base64.RawURLEncoding.EncodeToString(data) != cursor || payload.Version != 1 || payload.Scope != scope {
		return nil, errInvalidFileCursor
	}
	position := domain.FilePosition{
		ID:        payload.ID,
		CreatedAt: time.UnixMicro(payload.Micros).UTC(),
	}
	id, err := uuid.Parse(position.ID)
	if err != nil || id.String() != position.ID || !validFileCursorTime(position.CreatedAt) {
		return nil, errInvalidFileCursor
	}

	return &position, nil
}

func validFileCursorTime(value time.Time) bool {
	return value.Year() >= 0 && value.Year() <= 9999 && value.Nanosecond()%1000 == 0
}
