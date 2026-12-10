package worker

import (
	"context"
	"io"
	"sync"
)

type onceReadCloser struct {
	io.ReadCloser
	closeOnce sync.Once
	closeErr  error
}

func (r *onceReadCloser) Close() error {
	r.closeOnce.Do(func() { r.closeErr = r.ReadCloser.Close() })

	return r.closeErr
}

// cancelReadOnDone разблокирует Read через Close и дожидается callback при выходе.
func cancelReadOnDone(ctx context.Context, body io.ReadCloser) (io.ReadCloser, func() error) {
	reader := &onceReadCloser{
		ReadCloser: body,
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(done)
		_ = reader.Close()
	})
	var finish sync.Once
	var closeErr error

	return reader, func() error {
		finish.Do(func() {
			if !stop() {
				<-done
			}
			closeErr = reader.Close()
		})

		return closeErr
	}
}
