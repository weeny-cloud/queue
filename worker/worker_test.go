package worker

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

type stub struct {
	poll   func(context.Context, int32) ([]types.Message, error)
	remove func(string) error
	batch  func([]types.DeleteMessageBatchRequestEntry) (*sqs.DeleteMessageBatchOutput, error)
}

func (s stub) ReceiveMessage(ctx context.Context, p *sqs.ReceiveMessageInput, _ ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	m, err := s.poll(ctx, p.MaxNumberOfMessages)
	return &sqs.ReceiveMessageOutput{Messages: m}, err
}
func (s stub) DeleteMessage(_ context.Context, p *sqs.DeleteMessageInput, _ ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error) {
	return &sqs.DeleteMessageOutput{}, s.remove(*p.ReceiptHandle)
}
func (s stub) DeleteMessageBatch(_ context.Context, p *sqs.DeleteMessageBatchInput, _ ...func(*sqs.Options)) (*sqs.DeleteMessageBatchOutput, error) {
	return s.batch(p.Entries)
}
func msg(s string) types.Message { return types.Message{ReceiptHandle: &s} }

func TestReadyJobConfirmedWhileReceiveAndSlowHandlerAreBlocked(t *testing.T) {
	for _, slow := range []bool{false, true} {
		t.Run(fmt.Sprint("slow_sibling_", slow), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			var polls atomic.Int32
			polling := make(chan struct{})
			slowStarted := make(chan struct{})
			confirmed := make(chan string, 1)
			client := stub{
				poll: func(c context.Context, n int32) ([]types.Message, error) {
					if polls.Add(1) == 1 {
						if n != 3 {
							return nil, fmt.Errorf("first receive size %d", n)
						}
						jobs := []types.Message{msg("fast")}
						if slow {
							jobs = append(jobs, msg("slow"))
						}
						return jobs, nil
					}
					close(polling)
					<-c.Done()
					return nil, c.Err()
				},
				remove: func(r string) error {
					if r != "fast" {
						return fmt.Errorf("unexpected delete %s", r)
					}
					return nil
				},
			}
			w := Worker{Client: client, QueueURL: "q", Concurrency: 3,
				Handle: func(c context.Context, m types.Message) error {
					if *m.ReceiptHandle == "slow" {
						close(slowStarted)
						<-c.Done()
						return c.Err()
					}
					if slow {
						select {
						case <-slowStarted:
						case <-c.Done():
							return c.Err()
						}
					}
					select {
					case <-polling:
						return nil
					case <-c.Done():
						return c.Err()
					}
				},
				OnDeleted: func(m types.Message) { confirmed <- *m.ReceiptHandle },
			}
			exited := make(chan error, 1)
			go func() { exited <- w.Run(ctx) }()
			select {
			case r := <-confirmed:
				if r != "fast" {
					t.Fatal(r)
				}
			case <-ctx.Done():
				t.Fatal("ready job waited for another completion")
			}
			cancel()
			if err := <-exited; !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		})
	}
}

func TestPartialDeletesConfirmOnlyReportedSuccess(t *testing.T) {
	for _, explicitFailure := range []bool{true, false} {
		client := stub{batch: func(entries []types.DeleteMessageBatchRequestEntry) (*sqs.DeleteMessageBatchOutput, error) {
			out := &sqs.DeleteMessageBatchOutput{Successful: []types.DeleteMessageBatchResultEntry{{Id: entries[1].Id}}}
			if explicitFailure {
				out.Failed = []types.BatchResultErrorEntry{{Id: entries[0].Id}}
			}
			return out, nil
		}}
		var confirmed []string
		w := Worker{Client: client, QueueURL: "q", OnDeleted: func(m types.Message) { confirmed = append(confirmed, *m.ReceiptHandle) }}
		if err := w.remove(context.Background(), []types.Message{msg("a"), msg("b")}); err == nil {
			t.Fatal("expected partial failure")
		}
		if len(confirmed) != 1 || confirmed[0] != "b" {
			t.Fatal(confirmed)
		}
	}
}

func TestHandlerFailureLeavesJobForRedelivery(t *testing.T) {
	want := errors.New("handler failed")
	w := Worker{Client: stub{poll: func(context.Context, int32) ([]types.Message, error) { return []types.Message{msg("job")}, nil }}, QueueURL: "q", Concurrency: 1, Handle: func(context.Context, types.Message) error { return want }}
	if err := w.Run(context.Background()); !errors.Is(err, want) {
		t.Fatal(err)
	}
}

func TestConcurrencyIncludesDeletesAwaitingConfirmation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	entered := make(chan int32, 2)
	release := make(chan struct{})
	var leased atomic.Int32
	w := Worker{QueueURL: "q", Concurrency: 13, Client: stub{
		poll: func(c context.Context, n int32) ([]types.Message, error) {
			jobs := make([]types.Message, n)
			for i := range jobs {
				jobs[i] = msg(fmt.Sprint(leased.Add(1)))
			}
			select {
			case entered <- n:
			case <-c.Done():
				return nil, c.Err()
			}
			return jobs, nil
		},
		remove: func(string) error { <-release; return nil },
		batch: func(entries []types.DeleteMessageBatchRequestEntry) (*sqs.DeleteMessageBatchOutput, error) {
			<-release
			out := new(sqs.DeleteMessageBatchOutput)
			for _, e := range entries {
				out.Successful = append(out.Successful, types.DeleteMessageBatchResultEntry{Id: e.Id})
			}
			return out, nil
		},
	}, Handle: func(context.Context, types.Message) error { return nil }}
	result := make(chan error, 1)
	go func() { result <- w.Run(ctx) }()
	var reserved int32
	for range 2 {
		select {
		case n := <-entered:
			reserved += n
		case <-ctx.Done():
			close(release)
			t.Fatal("polls stalled")
		}
	}
	cancel()
	close(release)
	<-result
	if reserved != 13 || leased.Load() != 13 {
		t.Fatalf("reserved %d, leased %d", reserved, leased.Load())
	}
}

// A poller can be stuck in a long poll when one of its earlier jobs finishes.
// Another poller should be able to spend that newly released slot.
func TestConfirmedSlotAvailableWhileOriginalPollIsBlocked(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	type receive struct {
		slots int32
		reply chan []types.Message
	}
	requests := make(chan receive)
	finishFast := make(chan struct{})
	client := stub{
		poll: func(ctx context.Context, n int32) ([]types.Message, error) {
			req := receive{n, make(chan []types.Message, 1)}
			select {
			case requests <- req:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			select {
			case jobs := <-req.reply:
				return jobs, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
		remove: func(string) error { return nil },
	}
	w := Worker{Client: client, QueueURL: "q", Concurrency: 20, Handle: func(ctx context.Context, m types.Message) error {
		if *m.ReceiptHandle == "fast" {
			select {
			case <-finishFast:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		<-ctx.Done()
		return ctx.Err()
	}}
	exited := make(chan error, 1)
	go func() { exited <- w.Run(ctx) }()
	defer func() { cancel(); <-exited }()
	next := func(want int32) receive {
		t.Helper()
		select {
		case req := <-requests:
			if req.slots != want {
				t.Fatalf("requested %d slots, want %d", req.slots, want)
			}
			return req
		case <-ctx.Done():
			t.Fatal("timed out waiting for a free receive slot")
			return receive{}
		}
	}

	first, second := next(10), next(10)
	jobs := make([]types.Message, 19)
	for i := range jobs {
		jobs[i] = msg(fmt.Sprint(i))
	}
	jobs[0] = msg("fast")
	first.reply <- jobs[:9]
	next(1) // Leave the first poller blocked on this request.
	second.reply <- jobs[9:]
	close(finishFast)
	next(1) // The second poller can use the first poller's confirmed slot.
}

func TestFIFOWorkerRequestsOneMessageAtATime(t *testing.T) {
	checked := errors.New("receive limit checked")
	w := Worker{QueueURL: "https://example.test/account/orders.fifo", Concurrency: 16,
		Client: stub{poll: func(_ context.Context, n int32) ([]types.Message, error) {
			if n != 1 {
				return nil, fmt.Errorf("FIFO worker requested %d messages", n)
			}
			return nil, checked
		}}, Handle: func(context.Context, types.Message) error { return nil }}
	if err := w.Run(context.Background()); !errors.Is(err, checked) {
		t.Fatal(err)
	}
}
