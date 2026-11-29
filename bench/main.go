package main

import (
	"context"
	"encoding/csv"
	"flag"
	"fmt"
	aws "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	amqp "github.com/rabbitmq/amqp091-go"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Each ID has one owner per column. All timestamps use the monotonic component
// of the same Go clock, including the planned issue time used to expose stalls.
type row struct{ scheduled, start, confirm, delivery, done time.Duration }
type sender func(context.Context, string) error
type receiver func(context.Context, func(string) func()) error

func main() {
	kind := flag.String("broker", "sqs", "sqs or amqp")
	endpoint := flag.String("endpoint", "http://queue:9324", "service endpoint")
	rate := flag.Int("rate", 100, "offered messages/sec")
	seconds := flag.Int("seconds", 10, "measurement duration")
	warmup := flag.Int("warmup", 2, "warmup duration, excluded from CSV")
	workers := flag.Int("concurrency", 32, "concurrent producers and consumers")
	size := flag.Int("size", 1024, "payload bytes")
	output := flag.String("output", "samples.csv", "raw sample path")
	queueType := flag.String("queue-type", "classic", "AMQP queue type")
	probe := flag.String("probe-file", "", "measure 4 KiB write and fsync on this fixture path")
	flag.Parse()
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
	if *rate < 1 || *seconds < 1 || *workers < 1 || *size < 12 {
		log.Fatal("invalid benchmark parameters")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(*warmup+*seconds)*time.Second+90*time.Second)
	defer cancel()
	name := fmt.Sprintf("wqbench-%d", time.Now().UnixNano())
	var senders []sender
	var receivers []receiver
	var cleanup func()
	switch *kind {
	case "sqs":
		// Explicit endpoint and fixture keys: this harness cannot accidentally use an AWS account.
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.MaxIdleConns = 4 * (*workers)
		transport.MaxIdleConnsPerHost = 4 * (*workers)
		client := sqs.New(sqs.Options{Region: "us-east-1", BaseEndpoint: endpoint, Credentials: credentials.NewStaticCredentialsProvider("bench", "bench-secret", ""), RetryMaxAttempts: 1, HTTPClient: &http.Client{Transport: transport}})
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
		for i := 0; i < *workers; i++ {
			senders = append(senders, func(c context.Context, b string) error {
				_, e := client.SendMessage(c, &sqs.SendMessageInput{QueueUrl: q.QueueUrl, MessageBody: &b})
				return e
			})
			receivers = append(receivers, func(c context.Context, receive func(string) func()) error {
				for c.Err() == nil {
					r, e := client.ReceiveMessage(c, &sqs.ReceiveMessageInput{QueueUrl: q.QueueUrl, WaitTimeSeconds: 1})
					if e != nil {
						return e
					}
					for _, m := range r.Messages {
						ack := receive(aws.ToString(m.Body))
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
			senders = append(senders, func(c context.Context, b string) error {
				d, e := p.PublishWithDeferredConfirmWithContext(c, "", name, true, false, amqp.Publishing{DeliveryMode: amqp.Persistent, Body: []byte(b)})
				if e != nil {
					return e
				}
				ok, e := d.WaitContext(c)
				if e == nil && !ok {
					return fmt.Errorf("publish nacked")
				}
				return e
			})
			sub, e := conn.Channel()
			if e != nil {
				log.Fatal(e)
			}
			if e = sub.Qos(1, 0, false); e != nil {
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
	for _, sub := range receivers {
		subs.Go(func() {
			if e := sub(ctx, receive); e != nil {
				fail(e)
			}
		})
	}
	ids := make(chan int, count)
	var pubs sync.WaitGroup
	filler := strings.Repeat("x", *size-10)
	for _, pub := range senders {
		pubs.Go(func() {
			for i := range ids {
				samples[i].start = time.Since(start)
				e := pub(ctx, fmt.Sprintf("%010d%s", i, filler))
				if e != nil {
					fail(e)
					continue
				}
				samples[i].confirm = time.Since(start)
			}
		})
	}
	for i := range count {
		t := time.Duration(i) * time.Second / time.Duration(*rate)
		samples[i].scheduled = t
		time.Sleep(time.Until(start.Add(t)))
		ids <- i
	}
	close(ids)
	pubs.Wait()
	for done.Load() < int64(count) && errs.Load() == 0 && ctx.Err() == nil {
		time.Sleep(time.Millisecond * 5)
	}
	cancel()
	subs.Wait()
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
