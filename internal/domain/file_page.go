package domain

import "time"

const (
	DefaultFilePageSize = 20
	MaxFilePageSize     = 100
	MaxFileCursorBytes  = 512
)

type FilePosition struct {
	CreatedAt time.Time
	ID        string
}

type FilePage struct {
	Items      []File `json:"items"`
	Limit      int    `json:"limit"`
	NextCursor string `json:"next_cursor"`
}
