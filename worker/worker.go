// Package worker consumes SQS messages with bounded concurrency and durable delete confirmations.
package worker

import (
	"context"
	"fmt"
	"strconv"
	"sync"

	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

type Client interface {
	ReceiveMessage(context.Context, *sqs.ReceiveMessageInput, ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error)
	DeleteMessage(context.Context, *sqs.DeleteMessageInput, ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error)
	DeleteMessageBatch(context.Context, *sqs.DeleteMessageBatchInput, ...func(*sqs.Options)) (*sqs.DeleteMessageBatchOutput, error)
}

type Worker struct {
	Client   Client
	QueueURL string
	// Concurrency bounds reserved receive slots, running handlers and unconfirmed deletes together.
	Concurrency int
	Handle      func(context.Context, types.Message) error
	// OnDeleted runs after the broker confirms this receipt. Callbacks can run concurrently.
	OnDeleted func(types.Message)
}

// Run long-polls until cancellation or the first handler or broker error.
// Unconfirmed jobs become eligible for redelivery when their visibility timeout expires.
func (w Worker) Run(parent context.Context) error {
	if w.Client == nil || w.QueueURL == "" || w.Concurrency < 1 || w.Handle == nil {
		return fmt.Errorf("worker requires a client, queue URL, positive concurrency and handler")
	}
	ctx, stop := context.WithCancelCause(parent)
	defer stop(nil)
	var lanes sync.WaitGroup
	for remaining := w.Concurrency; remaining > 0; remaining -= 10 {
		n := min(remaining, 10)
		lanes.Go(func() { w.lane(ctx, stop, n) })
	}
	lanes.Wait()
	return context.Cause(ctx)
}

func (w Worker) lane(ctx context.Context, stop context.CancelCauseFunc, limit int) {
	slots := make(chan struct{}, limit)
	for range limit {
		slots <- struct{}{}
	}
	ready := make(chan types.Message, limit)
	var tasks sync.WaitGroup
	tasks.Go(func() {
		for ctx.Err() == nil {
			var first types.Message
			select {
			case <-ctx.Done():
				return
			case first = <-ready:
			}
			messages := []types.Message{first}
			for len(ready) > 0 && len(messages) < 10 {
				messages = append(messages, <-ready)
			}
			if err := w.remove(ctx, messages); err != nil {
				stop(err)
				return
			}
			for range messages {
				slots <- struct{}{}
			}
		}
	})
	defer tasks.Wait()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-slots:
		}
		n := 1
		for len(slots) > 0 && n < limit {
			<-slots
			n++
		}
		out, err := w.Client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
			QueueUrl: &w.QueueURL, WaitTimeSeconds: 20, MaxNumberOfMessages: int32(n),
		})
		if err != nil {
			stop(err)
			return
		}
		if len(out.Messages) > n {
			stop(fmt.Errorf("queue returned more messages than requested"))
			return
		}
		for i := len(out.Messages); i < n; i++ {
			slots <- struct{}{}
		}
		for _, m := range out.Messages {
			tasks.Go(func() {
				if m.ReceiptHandle == nil || *m.ReceiptHandle == "" {
					stop(fmt.Errorf("message missing receipt handle"))
					return
				}
				if err := w.Handle(ctx, m); err != nil {
					stop(err)
					return
				}
				select {
				case ready <- m:
				case <-ctx.Done():
				}
			})
		}
	}
}

func (w Worker) remove(ctx context.Context, messages []types.Message) error {
	if len(messages) == 1 {
		m := messages[0]
		_, err := w.Client.DeleteMessage(ctx, &sqs.DeleteMessageInput{QueueUrl: &w.QueueURL, ReceiptHandle: m.ReceiptHandle})
		if err == nil && w.OnDeleted != nil {
			w.OnDeleted(m)
		}
		return err
	}
	entries := make([]types.DeleteMessageBatchRequestEntry, len(messages))
	for i, m := range messages {
		id := strconv.Itoa(i)
		entries[i] = types.DeleteMessageBatchRequestEntry{Id: &id, ReceiptHandle: m.ReceiptHandle}
	}
	out, err := w.Client.DeleteMessageBatch(ctx, &sqs.DeleteMessageBatchInput{QueueUrl: &w.QueueURL, Entries: entries})
	if err != nil {
		return err
	}
	var confirmed [10]bool
	for _, entry := range out.Successful {
		if entry.Id == nil {
			return fmt.Errorf("missing successful delete ID")
		}
		i, err := strconv.Atoi(*entry.Id)
		if err != nil || i < 0 || i >= len(messages) || confirmed[i] {
			return fmt.Errorf("unexpected successful delete ID %q", *entry.Id)
		}
		confirmed[i] = true
		if w.OnDeleted != nil {
			w.OnDeleted(messages[i])
		}
	}
	if len(out.Failed) > 0 || len(out.Successful) != len(messages) {
		return fmt.Errorf("queue confirmed %d of %d deletes: %v", len(out.Successful), len(messages), out.Failed)
	}
	return nil
}
