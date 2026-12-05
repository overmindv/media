package worker

import (
	"context"
	"time"
)

func drainBatch(ctx context.Context, maxJobs int, maxTime time.Duration, next func(context.Context) (bool, error)) error {
	started := time.Now()
	for i := 0; i < maxJobs; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if i > 0 && time.Since(started) >= maxTime {
			return nil
		}
		found, err := next(ctx)
		if err != nil || !found {
			return err
		}
	}

	return nil
}
