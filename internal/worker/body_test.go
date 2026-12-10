package worker

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type blockedBody struct {
	closed chan struct{}
	closes atomic.Int32
}

func (b *blockedBody) Read([]byte) (int, error) {
	<-b.closed

	return 0, io.EOF
}

func (b *blockedBody) Close() error {
	b.closes.Add(1)
	close(b.closed)

	return nil
}

func TestCancelReadClosesBodyOnce(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		body := &blockedBody{
			closed: make(chan struct{}),
		}
		reader, finish := cancelReadOnDone(ctx, body)
		done := make(chan error, 1)
		go func() {
			_, err := reader.Read(make([]byte, 1))
			done <- err
		}()
		time.Sleep(time.Second)
		synctest.Wait()
		if err := <-done; !errors.Is(err, io.EOF) {
			t.Errorf("canceled reader: %v", err)
		}
		if err := errors.Join(finish(), finish(), reader.Close()); err != nil || body.closes.Load() != 1 {
			t.Errorf("body must be closed once: %v", err)
		}
	})
}

func TestFinishedReadStopsCancellationCallback(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		body := &blockedBody{
			closed: make(chan struct{}),
		}
		_, finish := cancelReadOnDone(ctx, body)
		if err := finish(); err != nil {
			t.Error(err)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if body.closes.Load() != 1 {
			t.Error("finished body was closed again by cancellation")
		}
	})
}
