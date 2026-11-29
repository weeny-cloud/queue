package main

import (
	"context"
	"encoding/csv"
	"errors"
	"flag"
	"fmt"
	aws "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/weeny-cloud/queue/worker"
	"log"
	"net/http"
	"os"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Each ID has one owner per column. All timestamps use the monotonic component
// of the same Go clock, including the planned issue time used to expose stalls.
type row struct{ scheduled, start, confirm, delivery, done time.Duration }
type sender func(context.Context, []string) error
type receiver func(context.Context, func(string) func()) error

func main() {
	kind := flag.String("broker", "sqs", "sqs or amqp")
	endpoint := flag.String("endpoint", "http://queue:9324", "service endpoint")
	rate := flag.Int("rate", 100, "offered messages/sec")
	seconds := flag.Int("seconds", 10, "measurement duration")
	warmup := flag.Int("warmup", 2, "warmup duration, excluded from CSV")
	drain := flag.Duration("drain", 90*time.Second, "extra time for scheduled jobs to finish")
	workers := flag.Int("concurrency", 32, "concurrent producers and default consumer count")
	consumers := flag.Int("consumers", 0, "independent consumer count (defaults to concurrency)")
	size := flag.Int("size", 1024, "payload bytes")
	output := flag.String("output", "samples.csv", "raw sample path")
	group := flag.Int("batch-size", 1, "maximum messages per publish and receive window (1 to 10)")
	queueType := flag.String("queue-type", "classic", "AMQP queue type")
	unlimited := flag.Bool("unlimited", false, "run one publisher and one consumer for the configured duration, recording completed calls/sec")
	probe := flag.String("probe-file", "", "measure 4 KiB write and fsync on this fixture path")
	cpuProfile := flag.String("cpu-profile", "", "write a Go CPU profile of the fixed-rate workload")
	workersGroup := flag.Int("receive-batch", 0, "receive batch or prefetch, defaults to publish batch size")
	individualDeletes := flag.Bool("individual-deletes", false, "delete each SQS receipt separately after a batched receive")
	meterFile := flag.String("http-meter", "", "record SQS call counts and time to response headers")
	readyWorker := flag.Bool("ready-worker", false, "use the Go SQS worker with consumers as the maximum total in-flight jobs")
	separate := flag.Bool("separate-phases", false, "delay SQS workers until every publisher has confirmed")
	leanPublish := flag.Bool("lean-publish", false, "use the signed queue client for individual sends")
	leanWorker := flag.Bool("lean-worker", false, "use the signed queue client for the ready worker")
	flag.Parse()
	if (*leanPublish && (*kind != "sqs" || *group != 1)) || (*leanWorker && !*readyWorker) {
		log.Fatal("lean publishing needs individual SQS sends; lean workers need -ready-worker")
	}
	if *separate && (*kind != "sqs" || *unlimited) {
		log.Fatal("separate phases require fixed-rate SQS publishing")
	}
	if *readyWorker && (*kind != "sqs" || *individualDeletes || *workersGroup > 1 || *unlimited) {
		log.Fatal("ready-worker requires a fixed-rate SQS workload and controls its own receive and delete batching")
	}
	if *consumers == 0 {
		*consumers = *workers
	}
	if *workersGroup == 0 {
		*workersGroup = *group
	}
	if *probe != "" {
		f, err := os.OpenFile(*probe, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			log.Fatal(err)
		}
		defer os.Remove(*probe)
		data := make([]byte, 4096)
		fmt.Println("fsync_ns")
		for range 256 {
			begin := time.Now()
			if _, err = f.Write(data); err != nil {
				log.Fatal(err)
			}
			if err = f.Sync(); err != nil {
				log.Fatal(err)
			}
			fmt.Println(time.Since(begin).Nanoseconds())
		}
		if err = f.Close(); err != nil {
			log.Fatal(err)
		}
		return
	}
	if *workersGroup < 1 || *workersGroup > 10 || *group < 1 || *group > 10 || *rate < 1 || *seconds < 1 || *workers < 1 || *consumers < 1 || *size < 12 || *drain < 0 {
		log.Fatal("invalid benchmark parameters")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(*warmup+*seconds)*time.Second+*drain)
	defer cancel()
	name := fmt.Sprintf("wqbench-%d", time.Now().UnixNano())
	var senders []sender
	var receivers []receiver
	var cleanup func()
	var meter *httpMeter
	switch *kind {
	case "sqs":
		// Explicit endpoint and fixture keys: this harness cannot accidentally use an AWS account.
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.MaxIdleConns = 2 * (*workers + *consumers)
		transport.MaxIdleConnsPerHost = 2 * (*workers + *consumers)
		var wire http.RoundTripper = transport
		if *meterFile != "" {
			meter = &httpMeter{base: transport}
			wire = meter
		}
		client := sqs.New(sqs.Options{Region: "us-east-1", BaseEndpoint: endpoint, Credentials: credentials.NewStaticCredentialsProvider("bench", "bench-secret", ""), RetryMaxAttempts: 1, HTTPClient: &http.Client{Transport: wire}})
		q, e := client.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: &name})
		if e != nil {
			log.Fatal(e)
		}
		cleanup = func() {
			_, e := client.DeleteQueue(context.Background(), &sqs.DeleteQueueInput{QueueUrl: q.QueueUrl})
			if e != nil {
				log.Print(e)
			}
		}
		var lean *worker.SignedQueue
		if *leanPublish || *leanWorker {
			lean, e = worker.NewSignedQueue(*endpoint, *q.QueueUrl, "us-east-1", credentials.NewStaticCredentialsProvider("bench", "bench-secret", ""), wire)
			if e != nil {
				log.Fatal(e)
			}
		}
		for i := 0; i < *workers; i++ {
			if *leanPublish {
				senders = append(senders, func(c context.Context, b []string) error { _, err := lean.Send(c, b[0]); return err })
				continue
			}
			senders = append(senders, func(c context.Context, bodies []string) error {
				if *group > 1 {
					entries := make([]types.SendMessageBatchRequestEntry, len(bodies))
					for i, b := range bodies {
						entries[i] = types.SendMessageBatchRequestEntry{Id: aws.String(strconv.Itoa(i)), MessageBody: aws.String(b)}
					}
					r, err := client.SendMessageBatch(c, &sqs.SendMessageBatchInput{QueueUrl: q.QueueUrl, Entries: entries})
					if err == nil && len(r.Successful) != len(entries) {
						return fmt.Errorf("send batch: %v", r.Failed)
					}
					return err
				}
				b := bodies[0]
				_, e := client.SendMessage(c, &sqs.SendMessageInput{QueueUrl: q.QueueUrl, MessageBody: &b})
				return e
			})
		}
		if *readyWorker {
			receivers = append(receivers, func(c context.Context, receive func(string) func()) error {
				var pending sync.Map
				w := worker.Worker{Client: client, QueueURL: *q.QueueUrl, Concurrency: *consumers,
					Handle: func(_ context.Context, m types.Message) error {
						pending.Store(*m.ReceiptHandle, receive(aws.ToString(m.Body)))
						return nil
					},
					OnDeleted: func(m types.Message) {
						finish, _ := pending.LoadAndDelete(*m.ReceiptHandle)
						finish.(func())()
					},
				}
				if *leanWorker {
					return lean.Run(c, w.Concurrency, w.Handle, w.OnDeleted)
				}
				return w.Run(c)
			})
			break
		}
		for i := 0; i < *consumers; i++ {
			receivers = append(receivers, func(c context.Context, receive func(string) func()) error {
				for c.Err() == nil {
					r, e := client.ReceiveMessage(c, &sqs.ReceiveMessageInput{QueueUrl: q.QueueUrl, WaitTimeSeconds: 1, MaxNumberOfMessages: int32(*workersGroup)})
					if e != nil {
						return e
					}
					if *workersGroup > 1 && !*individualDeletes && len(r.Messages) > 0 {
						entries := make([]types.DeleteMessageBatchRequestEntry, len(r.Messages))
						done := make([]func(), len(r.Messages))
						for i, m := range r.Messages {
							done[i] = receive(aws.ToString(m.Body))
							entries[i] = types.DeleteMessageBatchRequestEntry{Id: aws.String(strconv.Itoa(i)), ReceiptHandle: m.ReceiptHandle}
						}
						ack, err := client.DeleteMessageBatch(c, &sqs.DeleteMessageBatchInput{QueueUrl: q.QueueUrl, Entries: entries})
						if err != nil {
							return err
						}
						if len(ack.Successful) != len(entries) {
							return fmt.Errorf("delete batch: %v", ack.Failed)
						}
						for _, finish := range done {
							finish()
						}
						continue
					}
					var arrived []func()
					if *individualDeletes && *workersGroup > 1 {
						arrived = make([]func(), len(r.Messages))
						for i, m := range r.Messages {
							arrived[i] = receive(aws.ToString(m.Body))
						}
					}
					for i, m := range r.Messages {
						var ack func()
						if arrived != nil {
							ack = arrived[i]
						} else {
							ack = receive(aws.ToString(m.Body))
						}
						_, e = client.DeleteMessage(c, &sqs.DeleteMessageInput{QueueUrl: q.QueueUrl, ReceiptHandle: m.ReceiptHandle})
						if e != nil {
							return e
						}
						ack()
					}
				}
				return c.Err()
			})
		}
	case "amqp":
		conn, e := amqp.Dial(*endpoint)
		if e != nil {
			log.Fatal(e)
		}
		ch, e := conn.Channel()
		if e != nil {
			log.Fatal(e)
		}
		_, e = ch.QueueDeclare(name, true, false, false, false, amqp.Table{"x-queue-type": *queueType})
		if e != nil {
			log.Fatal(e)
		}
		cleanup = func() { _, _ = ch.QueueDelete(name, false, false, false); conn.Close() }
		for i := 0; i < *workers; i++ {
			p, e := conn.Channel()
			if e != nil {
				log.Fatal(e)
			}
			if e = p.Confirm(false); e != nil {
				log.Fatal(e)
			}
			senders = append(senders, func(c context.Context, bodies []string) error {
				confirms := make([]*amqp.DeferredConfirmation, 0, len(bodies))
				for _, b := range bodies {
					d, err := p.PublishWithDeferredConfirmWithContext(c, "", name, true, false, amqp.Publishing{DeliveryMode: amqp.Persistent, Body: []byte(b)})
					if err != nil {
						return err
					}
					confirms = append(confirms, d)
				}
				for _, d := range confirms {
					ok, err := d.WaitContext(c)
					if err != nil {
						return err
					}
					if !ok {
						return fmt.Errorf("publish nacked")
					}
				}
				return nil
			})
		}
		for i := 0; i < *consumers; i++ {
			sub, e := conn.Channel()
			if e != nil {
				log.Fatal(e)
			}
			if e = sub.Qos(*workersGroup, 0, false); e != nil {
				log.Fatal(e)
			}
			deliveries, e := sub.Consume(name, "", false, false, false, false, nil)
			if e != nil {
				log.Fatal(e)
			}
			receivers = append(receivers, func(c context.Context, receive func(string) func()) error {
				for {
					select {
					case <-c.Done():
						return c.Err()
					case m, ok := <-deliveries:
						if !ok {
							return fmt.Errorf("delivery stream closed")
						}
						ack := receive(string(m.Body))
						if e := m.Ack(false); e != nil {
							return e
						}
						ack()
					}
				}
			})
		}
	default:
		log.Fatal("unknown broker")
	}
	defer cleanup()
	if *unlimited {
		if *workers != 1 || *consumers != 1 || *group != 1 || *workersGroup != 1 {
			log.Fatal("unlimited workload requires one publisher and one consumer")
		}
		throughput(ctx, senders[0], receivers[0], time.Duration(*seconds)*time.Second, *size)
		return
	}
	var profile *os.File
	if *cpuProfile != "" {
		var err error
		profile, err = os.Create(*cpuProfile)
		if err != nil {
			log.Fatal(err)
		}
		if err = pprof.StartCPUProfile(profile); err != nil {
			log.Fatal(err)
		}
	}
	count := *rate * (*warmup + *seconds)
	samples := make([]row, count)
	start := time.Now().Add(100 * time.Millisecond)
	var done atomic.Int64
	var duplicates atomic.Int64
	var errs atomic.Int64
	var mu sync.Mutex
	fail := func(e error) {
		if ctx.Err() == nil {
			if errs.Add(1) <= 3 {
				log.Print(e)
			}
		}
	}
	receive := func(b string) func() {
		if len(b) < 10 {
			fail(fmt.Errorf("short payload"))
			return func() {}
		}
		i, e := strconv.Atoi(b[:10])
		if e != nil || i < 0 || i >= count {
			fail(fmt.Errorf("bad id"))
			return func() {}
		}
		mu.Lock()
		if samples[i].delivery != 0 {
			duplicates.Add(1)
			mu.Unlock()
			return func() {}
		}
		samples[i].delivery = time.Since(start)
		mu.Unlock()
		return func() { samples[i].done = time.Since(start); done.Add(1) }
	}
	var subs sync.WaitGroup
	startWorkers := func() {
		for _, sub := range receivers {
			subs.Go(func() {
				if e := sub(ctx, receive); e != nil {
					fail(e)
				}
			})
		}
	}
	if !*separate {
		startWorkers()
	}
	ids := make(chan int, count)
	var pubs sync.WaitGroup
	filler := strings.Repeat("x", *size-10)
	for _, pub := range senders {
		pubs.Go(func() {
			for offset := range ids {
				n := min(*group, count-offset)
				bodies := make([]string, n)
				issued := time.Since(start)
				for i := range n {
					samples[offset+i].start = issued
					bodies[i] = fmt.Sprintf("%010d%s", offset+i, filler)
				}
				e := pub(ctx, bodies)
				if e != nil {
					fail(e)
					continue
				}
				confirmed := time.Since(start)
				for i := range n {
					samples[offset+i].confirm = confirmed
				}
			}
		})
	}
	for offset := 0; offset < count; offset += *group {
		end := min(offset+*group, count)
		for i := offset; i < end; i++ {
			samples[i].scheduled = time.Duration(i) * time.Second / time.Duration(*rate)
		}
		// Include the wait for the last scheduled member in the first member's latency.
		time.Sleep(time.Until(start.Add(samples[end-1].scheduled)))
		ids <- offset
	}
	close(ids)
	pubs.Wait()
	var drainStart time.Duration
	if *separate {
		drainStart = time.Since(start)
		startWorkers()
	}
	for done.Load() < int64(count) && errs.Load() == 0 && ctx.Err() == nil {
		time.Sleep(time.Millisecond * 5)
	}
	cancel()
	subs.Wait()
	if *separate && done.Load() == int64(count) && errs.Load() == 0 {
		var lastConfirm, lastDelete time.Duration
		for _, r := range samples {
			lastConfirm = max(lastConfirm, r.confirm)
			lastDelete = max(lastDelete, r.done)
		}
		fmt.Printf("phase_jobs=%d publish_seconds=%.9f drain_start_seconds=%.9f drain_seconds=%.9f\n", count, lastConfirm.Seconds(), drainStart.Seconds(), (lastDelete - drainStart).Seconds())
	}
	if meter != nil {
		if err := meter.save(*meterFile); err != nil {
			log.Fatal(err)
		}
	}
	if profile != nil {
		pprof.StopCPUProfile()
		if err := profile.Close(); err != nil {
			log.Fatal(err)
		}
	}
	f, e := os.Create(*output)
	if e != nil {
		log.Fatal(e)
	}
	w := csv.NewWriter(f)
	w.Write([]string{"id", "scheduled_ns", "start_ns", "confirm_ns", "delivery_ns", "done_ns"})
	for i := *rate * (*warmup); i < count; i++ {
		s := samples[i]
		w.Write([]string{strconv.Itoa(i), strconv.FormatInt(int64(s.scheduled), 10), strconv.FormatInt(int64(s.start), 10), strconv.FormatInt(int64(s.confirm), 10), strconv.FormatInt(int64(s.delivery), 10), strconv.FormatInt(int64(s.done), 10)})
	}
	w.Flush()
	if e := w.Error(); e != nil {
		log.Fatal(e)
	}
	if e = f.Close(); e != nil {
		log.Fatal(e)
	}
	fmt.Printf("confirmed and consumed run: completed=%d offered=%d duplicate_deliveries=%d errors=%d\n", done.Load(), count, duplicates.Load(), errs.Load())
	if done.Load() != int64(count) || errs.Load() > 0 {
		os.Exit(1)
	}
}

// This closed-loop diagnostic mirrors the upstream publisher/consumer count
// and duration. Each SQS call still waits for its normal durable response.
func throughput(parent context.Context, publish sender, consume receiver, duration time.Duration, size int) {
	ctx, cancel := context.WithTimeout(parent, duration)
	defer cancel()
	var received, deleted atomic.Int64
	consumerDone := make(chan error, 1)
	go func() {
		consumerDone <- consume(ctx, func(_ string) func() {
			if ctx.Err() == nil {
				received.Add(1)
			}
			return func() {
				if ctx.Err() == nil {
					deleted.Add(1)
				}
			}
		})
	}()
	body := strings.Repeat("x", size)
	sent := 0
	for ctx.Err() == nil {
		if err := publish(ctx, []string{body}); err != nil && ctx.Err() == nil {
			log.Fatal(err)
		}
		if ctx.Err() == nil {
			sent++
		}
	}
	if err := <-consumerDone; err != nil && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
	fmt.Printf("duration_s=%.0f bytes=%d confirmed_sends=%d received=%d confirmed_deletes=%d\n", duration.Seconds(), size, sent, received.Load(), deleted.Load())
	fmt.Printf("Average publish rate: %.2f msgs/s\nAverage consume rate: %.2f msgs/s\n", float64(sent)/duration.Seconds(), float64(received.Load())/duration.Seconds())
}
