package privacy

import (
	"errors"
	"time"

	"github.com/google/uuid"
)

var ErrUnavailable = errors.New("deletion ledger unavailable")
var ErrIncomplete = errors.New("deletion ledger catch-up incomplete")

type Deletion struct {
	EventID          string    `json:"event_id"`
	EventType        string    `json:"event_type"`
	SchemaVersion    int       `json:"schema_version"`
	AggregateID      string    `json:"aggregate_id"`
	AggregateVersion int64     `json:"aggregate_version"`
	OccurredAt       time.Time `json:"occurred_at"`
	Payload          Payload   `json:"payload"`
}

type Payload struct {
	UserID    string `json:"user_id"`
	RequestID string `json:"request_id"`
	Tombstone bool   `json:"tombstone"`
}

type Page struct {
	Watermark int64      `json:"watermark"`
	NextAfter int64      `json:"next_after"`
	Events    []Deletion `json:"events"`
}

func (event Deletion) Valid() bool {
	request, requestErr := uuid.Parse(event.EventID)
	user, userErr := uuid.Parse(event.AggregateID)

	return requestErr == nil && userErr == nil && request != uuid.Nil && user != uuid.Nil &&
		event.EventID == request.String() && event.AggregateID == user.String() &&
		event.EventType == "user.deleted.v1" && event.SchemaVersion == 1 && event.AggregateVersion > 0 &&
		!event.OccurredAt.IsZero() && event.Payload.Tombstone && event.Payload.RequestID == event.EventID &&
		event.Payload.UserID == event.AggregateID
}

func (page Page) Valid(after, watermark int64) bool {
	if after < 0 || watermark < 0 || page.Watermark < after || page.NextAfter < after ||
		page.NextAfter > page.Watermark || (watermark != 0 && page.Watermark != watermark) ||
		len(page.Events) > 100 || int64(len(page.Events)) != page.NextAfter-after {
		return false
	}
	seen := make(map[string]bool, len(page.Events))
	for _, event := range page.Events {
		if !event.Valid() || seen[event.EventID] {
			return false
		}
		seen[event.EventID] = true
	}

	return page.NextAfter > after || page.NextAfter == page.Watermark
}
