package privacy

import (
	"context"
	"errors"
	"sync"
	"time"
)

const AcknowledgementBatch = 20
const AcknowledgementLease = 35 * time.Second

var ErrAcknowledgementUnavailable = errors.New("privacy acknowledgement unavailable")

type Acknowledgement struct {
	RequestID  string
	State      string
	LeaseToken string
	Attempts   int
}

type AcknowledgementStore interface {
	ClaimOwnerAcknowledgements(context.Context) ([]Acknowledgement, error)
	FinishOwnerAcknowledgement(context.Context, Acknowledgement, bool) error
}

func DeliverAcknowledgements(ctx context.Context, client *Client, store AcknowledgementStore) error {
	ctx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	batch, err := store.ClaimOwnerAcknowledgements(ctx)
	if err != nil || len(batch) > AcknowledgementBatch {
		return ErrAcknowledgementUnavailable
	}
	jobs := make(chan Acknowledgement, len(batch))
	for _, ack := range batch {
		jobs <- ack
	}
	close(jobs)
	failures := make(chan struct{}, len(batch))
	var workers sync.WaitGroup
	for range min(4, len(batch)) {
		workers.Go(func() {
			for ack := range jobs {
				if ctx.Err() != nil {
					failures <- struct{}{}

					continue
				}
				attempt, stop := context.WithTimeout(ctx, 2*time.Second)
				ackErr := client.Acknowledge(attempt, ack.RequestID, ack.State)
				stop()
				finishErr := store.FinishOwnerAcknowledgement(ctx, ack, ackErr == nil)
				if ackErr != nil || finishErr != nil {
					failures <- struct{}{}
				}
			}
		})
	}
	workers.Wait()
	if len(failures) != 0 {
		return ErrAcknowledgementUnavailable
	}

	return nil
}
