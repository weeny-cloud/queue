// Package worker consumes SQS messages with bounded concurrency and durable delete confirmations.
package worker

import (
	"context"
	"fmt"
	"strconv"
	"strings"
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
	credits := &leaseCredits{remaining: w.Concurrency}
	credits.changed = sync.NewCond(&credits.mu)
	wake := context.AfterFunc(ctx, func() {
		credits.mu.Lock()
		credits.changed.Broadcast()
		credits.mu.Unlock()
	})
	defer wake()

	ready := make(chan types.Message, w.Concurrency)
	var tasks sync.WaitGroup
	receiveBatch := 10
	if strings.HasSuffix(w.QueueURL, ".fifo") {
		// SQS can lease several jobs of one group in a batch. One job per
		// receive lets the broker serialize that group across all workers.
		receiveBatch = 1
	}
	pollers := (w.Concurrency-1)/receiveBatch + 1
	for range (pollers-1)/2 + 1 {
		tasks.Go(func() { w.deleteReady(ctx, stop, credits, ready) })
	}
	for range pollers {
		tasks.Go(func() { w.poll(ctx, stop, credits, ready, &tasks, receiveBatch) })
	}
	tasks.Wait()
	return context.Cause(ctx)
}

// Reserve up to ten slots in one operation. Any poller can use the slots
// returned by a short receive or a confirmed delete.
type leaseCredits struct {
	mu        sync.Mutex
	changed   *sync.Cond
	remaining int
}

func (c *leaseCredits) reserve(ctx context.Context, maximum int) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	for c.remaining == 0 && ctx.Err() == nil {
		c.changed.Wait()
	}
	if ctx.Err() != nil {
		return 0
	}
	n := min(c.remaining, maximum)
	c.remaining -= n
	return n
}

func (c *leaseCredits) release(n int) {
	if n == 0 {
		return
	}
	c.mu.Lock()
	c.remaining += n
	c.changed.Signal()
	c.mu.Unlock()
}

func (w Worker) poll(ctx context.Context, stop context.CancelCauseFunc, credits *leaseCredits, ready chan<- types.Message, tasks *sync.WaitGroup, maximum int) {
	for {
		n := credits.reserve(ctx, maximum)
		if n == 0 {
			return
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
		credits.release(n - len(out.Messages))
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

func (w Worker) deleteReady(ctx context.Context, stop context.CancelCauseFunc, credits *leaseCredits, ready <-chan types.Message) {
	for ctx.Err() == nil {
		var batch [10]types.Message
		select {
		case <-ctx.Done():
			return
		case batch[0] = <-ready:
		}
		n := 1
	drain:
		for n < len(batch) {
			select {
			case batch[n] = <-ready:
				n++
			default:
				break drain
			}
		}
		if err := w.remove(ctx, batch[:n]); err != nil {
			stop(err)
			return
		}
		credits.release(n)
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
