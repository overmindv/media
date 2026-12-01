package privacy

import (
	"context"
	"log/slog"
	"time"
)

type ConsumerStore interface {
	LedgerStore
	EraseOwnerBatch(context.Context, time.Time, time.Duration) (int, error)
	PendingOwnerAcknowledgements(context.Context) ([]string, error)
	InvalidateDeletionSync()
}

func PollOnce(ctx context.Context, client *Client, store ConsumerStore, retention time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := Sync(ctx, client, store, 20, time.Now().UTC()); err != nil {
		store.InvalidateDeletionSync()

		return err
	}
	for batch := 0; batch < 20; batch++ {
		if _, err := store.EraseOwnerBatch(ctx, time.Now().UTC(), retention); err != nil {
			return err
		}
	}
	requests, err := store.PendingOwnerAcknowledgements(ctx)
	if err != nil {
		return err
	}
	for _, request := range requests {
		if err := client.Acknowledge(ctx, request, statePolicyPending); err != nil {
			return err
		}
	}

	return nil
}

func Consume(ctx context.Context, client *Client, store ConsumerStore, retention time.Duration, logger *slog.Logger) error {
	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := PollOnce(ctx, client, store, retention); err != nil {
				logger.WarnContext(ctx, "media deletion sync unavailable", "code", "privacy_unavailable")
			}
		}
	}
}
