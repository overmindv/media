package worker

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/overmindv/media/internal/config"
	"github.com/overmindv/media/internal/domain"
)

func TestLeaseHeartbeatStopsWithDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		processor := NewProcessor(nil, nil, nil, config.Config{}, nil)
		if processor.config.WorkerJobTimeout != config.DefaultWorkerJobTimeout {
			t.Error("zero-valued config removed the default job budget")
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		jobCtx, release := processor.keepLease(ctx, domain.Job{})
		time.Sleep(time.Second)
		release()
		release()
		if !errors.Is(context.Cause(jobCtx), context.DeadlineExceeded) {
			t.Error("heartbeat replaced the deadline cause")
		}
		time.Sleep(3 * time.Minute)
		synctest.Wait()
	})
}
