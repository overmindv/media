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
			return errors.Join(ErrUnavailable, ackErr, err)
		}
	}

	return ackErr
}

func Consume(ctx context.Context, client *Client, store ConsumerStore, retention time.Duration, logger *slog.Logger) error {
	defer store.InvalidateDeletionSync()
	backoff := time.Second
	for {
		if ctx.Err() != nil {
			return nil
		}
		err := PollOnce(ctx, client, store, retention)
		if ctx.Err() != nil {
			return nil
		}
		delay := 20 * time.Second
		switch {
		case errors.Is(err, ErrIncomplete):
			delay = 100 * time.Millisecond
			backoff = time.Second
		case errors.Is(err, ErrAcknowledgementUnavailable) && !errors.Is(err, ErrUnavailable):
			backoff = time.Second
			logger.WarnContext(ctx, "media deletion acknowledgement deferred", "code", "privacy_ack_unavailable")
		case err != nil:
			store.InvalidateDeletionSync()
			delay = backoff
			backoff = min(2*backoff, 20*time.Second)
			logger.WarnContext(ctx, "media deletion sync unavailable", "code", "privacy_unavailable")
		default:
			backoff = time.Second
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()

			return nil
		case <-timer.C:
		}
	}
}
