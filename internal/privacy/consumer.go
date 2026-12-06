package privacy

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

type ConsumerStore interface {
	LedgerStore
	AcknowledgementStore
	EraseOwnerBatch(context.Context, time.Time, time.Duration) (int, error)
	InvalidateDeletionSync()
}

func InitialSync(ctx context.Context, client *Client, store ConsumerStore) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := Sync(ctx, client, store, 20, time.Now().UTC()); err != nil {
		store.InvalidateDeletionSync()

		return err
	}

	return nil
}

func PollOnce(ctx context.Context, client *Client, store ConsumerStore, retention time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := InitialSync(ctx, client, store); err != nil {
		return err
	}
	// Готовые ACK не ждут следующей пачки файлов. Новые отправятся на следующем poll.
	ackErr := DeliverAcknowledgements(ctx, client, store)
	for batch := 0; batch < 20; batch++ {
		if _, err := store.EraseOwnerBatch(ctx, time.Now().UTC(), retention); err != nil {
			return errors.Join(ackErr, err)
		}
	}

	return ackErr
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
				if errors.Is(err, ErrAcknowledgementUnavailable) {
					logger.WarnContext(ctx, "media deletion acknowledgement deferred", "code", "privacy_ack_unavailable")
				} else {
					logger.WarnContext(ctx, "media deletion sync unavailable", "code", "privacy_unavailable")
				}
			}
		}
	}
}
