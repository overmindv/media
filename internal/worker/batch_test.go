package worker

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/overmindv/media/internal/config"
)

func TestDrainBatchJobBudget(t *testing.T) {
	t.Parallel()
	calls := 0
	err := drainBatch(t.Context(), 3, time.Hour, func(context.Context) (bool, error) {
		calls++

		return true, nil
	})
	if err != nil || calls != 3 {
		t.Errorf("job budget ignored: calls=%d, %v", calls, err)
	}
}

func TestDrainBatchEmptyAndError(t *testing.T) {
	t.Parallel()
	failure := errors.New("claim failed")
	for _, expected := range []error{nil, failure} {
		calls := 0
		err := drainBatch(t.Context(), 8, time.Hour, func(context.Context) (bool, error) {
			calls++

			return false, expected
		})
		if !errors.Is(err, expected) || calls != 1 {
			t.Errorf("empty/error iteration continued: calls=%d, %v", calls, err)
		}
	}
}

func TestDrainBatchTimeBudget(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		err := drainBatch(t.Context(), 8, 25*time.Millisecond, func(context.Context) (bool, error) {
			calls++
			time.Sleep(10 * time.Millisecond)

			return true, nil
		})
		if err != nil || calls != 3 {
			t.Errorf("time budget ignored: calls=%d, %v", calls, err)
		}
	})
}

func TestDrainBatchDoesNotCancelLongJob(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		deadline, _ := ctx.Deadline()
		calls := 0
		err := drainBatch(ctx, 8, 25*time.Millisecond, func(jobCtx context.Context) (bool, error) {
			calls++
			got, found := jobCtx.Deadline()
			if !found || !got.Equal(deadline) {
				t.Error("batch replaced the job deadline")
			}
			time.Sleep(5 * time.Second)

			return true, jobCtx.Err()
		})
		if err != nil || calls != 1 || ctx.Err() != nil {
			t.Errorf("long job canceled by batch budget: calls=%d, %v", calls, err)
		}
	})
}

func TestDrainBatchStopsBetweenJobs(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	err := drainBatch(ctx, 8, time.Hour, func(context.Context) (bool, error) {
		calls++
		cancel()

		return true, nil
	})
	if !errors.Is(err, context.Canceled) || calls != 1 {
		t.Errorf("shutdown claimed another job: calls=%d, %v", calls, err)
	}
	processor := NewProcessor(nil, nil, nil, config.Config{}, nil)
	if err := processor.Run(ctx); err != nil {
		t.Errorf("already canceled worker did not stop: %v", err)
	}
}

func TestProcessorBatchDefaultsAndCaps(t *testing.T) {
	t.Parallel()
	processor := NewProcessor(nil, nil, nil, config.Config{}, nil)
	if processor.config.WorkerPoll != config.DefaultWorkerPoll ||
		processor.config.WorkerBatchMaxJobs != config.DefaultWorkerBatchMaxJobs ||
		processor.config.WorkerBatchMaxTime != config.DefaultWorkerBatchMaxTime {
		t.Error("zero-valued batch policy removed defaults")
	}
	processor = NewProcessor(nil, nil, nil, config.Config{
		WorkerBatchMaxJobs: config.HardMaxWorkerBatchJobs + 1,
		WorkerBatchMaxTime: time.Hour,
	}, nil)
	if processor.config.WorkerBatchMaxJobs != config.HardMaxWorkerBatchJobs || processor.config.WorkerBatchMaxTime != config.HardMaxWorkerBatchTime {
		t.Error("direct constructor bypassed hard batch limits")
	}
}
