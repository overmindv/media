package privacy

import (
	"context"
	"time"
)

type LedgerStore interface {
	DeletionPosition(context.Context) (int64, int64, error)
	SaveDeletionPage(context.Context, int64, Page, time.Time) error
}

func Sync(ctx context.Context, client *Client, store LedgerStore, maxPages int, now time.Time) error {
	if maxPages < 1 || maxPages > 1000 {
		return ErrUnavailable
	}
	after, previous, err := store.DeletionPosition(ctx)
	if err != nil {
		return err
	}
	watermark := int64(0)
	for pageNumber := 0; pageNumber < maxPages; pageNumber++ {
		page, err := client.Fetch(ctx, after, watermark)
		if err != nil || page.Watermark < previous {
			return ErrUnavailable
		}
		if err := store.SaveDeletionPage(ctx, after, page, now); err != nil {
			return err
		}
		after, watermark = page.NextAfter, page.Watermark
		if after == watermark {
			return nil
		}
	}

	return ErrUnavailable
}
