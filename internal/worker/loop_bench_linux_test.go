//go:build component && linux

package worker

import (
	"context"
	"io"
	"log/slog"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/overmindv/media/internal/config"
	"github.com/overmindv/media/internal/repository"
	"github.com/overmindv/media/internal/testutil"
)

func BenchmarkQueueDrain(b *testing.B) {
	const jobs = 16
	pool := testutil.Postgres(b)
	listener := queueNotifications(b, pool)
	if listener == nil {
		return
	}
	probe := &queueProbe{}
	workerPool := queueProbePool(b, pool, probe)
	if workerPool == nil {
		return
	}
	processor := NewProcessor(repository.New(workerPool, false), nil, nil, config.Config{
		WorkerPoll: time.Second,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	processor.nextOrphanCleanup = time.Now().Add(time.Hour)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		if !queuePurgeJobs(b, pool, jobs) {
			return
		}
		ctx, cancel := context.WithTimeout(b.Context(), 30*time.Second)
		probe.started = time.Now()
		probe.claims = nil
		done := make(chan error, 1)
		b.StartTimer()
		go func() { done <- processor.Run(ctx) }()
		complete, err := awaitQueueCompletions(ctx, listener, jobs)
		elapsed := time.Since(probe.started)
		cancel()
		runErr := <-done
		b.StopTimer()
		if err != nil || runErr != nil || !complete || len(probe.claims) != jobs {
			b.Errorf("queue benchmark did not complete: %v, %v, claims=%d", err, runErr, len(probe.claims))

			return
		}
		slices.Sort(probe.claims)
		b.ReportMetric(float64(jobs)/elapsed.Seconds(), "jobs/s")
		b.ReportMetric(probe.claims[(jobs*95+99)/100-1].Seconds()*1000, "p95-claim-ms")
		assertCompletedQueue(b, pool, jobs*(i+1))
	}
}

func BenchmarkQueueIdle(b *testing.B) {
	pool := testutil.Postgres(b)
	probe := &queueProbe{}
	workerPool := queueProbePool(b, pool, probe)
	if workerPool == nil {
		return
	}
	processor := NewProcessor(repository.New(workerPool, false), nil, nil, config.Config{
		WorkerPoll: time.Second,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	processor.nextOrphanCleanup = time.Now().Add(time.Hour)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ctx, cancel := context.WithTimeout(b.Context(), 4500*time.Millisecond)
		probe.queries.Store(0)
		before := processCPU(b)
		started := time.Now()
		if err := processor.Run(ctx); err != nil {
			b.Error(err)
		}
		elapsed, cpu := time.Since(started), processCPU(b)-before
		cancel()
		b.ReportMetric(float64(probe.queries.Load())/elapsed.Seconds(), "queries/s")
		b.ReportMetric(float64(cpu.Microseconds())/1000/elapsed.Seconds(), "cpu-ms/s")
	}
}

func processCPU(b *testing.B) time.Duration {
	b.Helper()
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		b.Error(err)

		return 0
	}

	return time.Duration(usage.Utime.Sec+usage.Stime.Sec)*time.Second +
		time.Duration(usage.Utime.Usec+usage.Stime.Usec)*time.Microsecond
}
