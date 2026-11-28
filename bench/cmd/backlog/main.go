package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

func main() {
	var total, jobs int
	var endpoint, output string
	flag.IntVar(&total, "messages", 1000000, "number of 1 KiB jobs")
	flag.IntVar(&jobs, "workers", 24, "parallel client calls")
	flag.StringVar(&endpoint, "endpoint", "http://broker:9324", "fixture endpoint")
	flag.StringVar(&output, "output", "backlog.json", "report")
	flag.Parse()
	if total < 100 || total%100 != 0 || jobs < 1 {
		log.Fatal("use a positive multiple of 100 messages and positive workers")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Minute)
	defer cancel()
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConns = jobs * 3
	tr.MaxIdleConnsPerHost = jobs * 3
	client := sqs.New(sqs.Options{Region: "us-east-1", BaseEndpoint: &endpoint, Credentials: credentials.NewStaticCredentialsProvider("bench", "bench-secret", ""), RetryMaxAttempts: 1, HTTPClient: &http.Client{Transport: tr}})
	q, e := client.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String(fmt.Sprintf("backlog-%d", time.Now().UnixNano()))})
	must(e)
	input := make(chan int, jobs)
	var writers sync.WaitGroup
	fill := time.Now()
	pad := strings.Repeat("x", 1014)
	for range jobs {
		writers.Go(func() {
			for offset := range input {
				entries := make([]types.SendMessageBatchRequestEntry, 10)
				for i := range entries {
					entries[i] = types.SendMessageBatchRequestEntry{Id: aws.String(strconv.Itoa(i)), MessageBody: aws.String(fmt.Sprintf("%010d%s", offset+i, pad))}
				}
				r, e := client.SendMessageBatch(ctx, &sqs.SendMessageBatchInput{QueueUrl: q.QueueUrl, Entries: entries})
				must(e)
				if len(r.Successful) != 10 {
					log.Fatal(r.Failed)
				}
			}
		})
	}
	for i := 0; i < total; i += 10 {
		input <- i
	}
	close(input)
	writers.Wait()
	fillSeconds := time.Since(fill).Seconds()
	fmt.Printf("filled %d jobs in %.2fs\n", total, fillSeconds)
	held := make(chan string, total/100)
	seen := make([]atomic.Bool, total)
	var n atomic.Int64
	var mu sync.Mutex
	var samples []int64
	drain := time.Now()
	var readers sync.WaitGroup
	for range jobs {
		readers.Go(func() {
			for int(n.Load()) < total {
				begin := time.Now()
				r, e := client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: q.QueueUrl, MaxNumberOfMessages: 10, VisibilityTimeout: 3600, WaitTimeSeconds: 1})
				must(e)
				if len(r.Messages) == 0 {
					continue
				}
				dels := []types.DeleteMessageBatchRequestEntry{}
				for _, m := range r.Messages {
					body := aws.ToString(m.Body)
					id, e := strconv.Atoi(body[:10])
					must(e)
					if id < 0 || id >= total || !seen[id].CompareAndSwap(false, true) {
						log.Fatal("unexpected or duplicate ID ", id)
					}
					if id%100 == 0 {
						held <- aws.ToString(m.ReceiptHandle)
					} else {
						dels = append(dels, types.DeleteMessageBatchRequestEntry{Id: aws.String(strconv.Itoa(id)), ReceiptHandle: m.ReceiptHandle})
					}
				}
				if len(dels) > 0 {
					out, e := client.DeleteMessageBatch(ctx, &sqs.DeleteMessageBatchInput{QueueUrl: q.QueueUrl, Entries: dels})
					must(e)
					if len(out.Successful) != len(dels) {
						log.Fatal(out.Failed)
					}
				}
				elapsed := time.Since(begin).Microseconds()
				mu.Lock()
				samples = append(samples, elapsed)
				mu.Unlock()
				n.Add(int64(len(r.Messages)))
			}
		})
	}
	readers.Wait()
	drainSeconds := time.Since(drain).Seconds()
	close(held)
	fmt.Printf("drained live jobs; %d leases held, observing reclamation\n", len(held))
	time.Sleep(20 * time.Second)
	// Release stragglers so they must be delivered again with fresh receipt handles.
	batch := []types.ChangeMessageVisibilityBatchRequestEntry{}
	release := func() {
		r, e := client.ChangeMessageVisibilityBatch(ctx, &sqs.ChangeMessageVisibilityBatchInput{QueueUrl: q.QueueUrl, Entries: batch})
		must(e)
		if len(r.Successful) != len(batch) {
			log.Fatal(r.Failed)
		}
		batch = batch[:0]
	}
	for h := range held {
		batch = append(batch, types.ChangeMessageVisibilityBatchRequestEntry{Id: aws.String(strconv.Itoa(len(batch))), ReceiptHandle: aws.String(h), VisibilityTimeout: 0})
		if len(batch) == 10 {
			release()
		}
	}
	if len(batch) > 0 {
		release()
	}
	remaining := total / 100
	retryIDs := map[int]bool{}
	for remaining > 0 {
		r, e := client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: q.QueueUrl, MaxNumberOfMessages: 10, WaitTimeSeconds: 1})
		must(e)
		var dels []types.DeleteMessageBatchRequestEntry
		for _, m := range r.Messages {
			id, e := strconv.Atoi((*m.Body)[:10])
			must(e)
			if id%100 != 0 || retryIDs[id] {
				log.Fatal("unexpected retry ", id)
			}
			retryIDs[id] = true
			dels = append(dels, types.DeleteMessageBatchRequestEntry{Id: aws.String(strconv.Itoa(id)), ReceiptHandle: m.ReceiptHandle})
		}
		if len(dels) > 0 {
			out, e := client.DeleteMessageBatch(ctx, &sqs.DeleteMessageBatchInput{QueueUrl: q.QueueUrl, Entries: dels})
			must(e)
			if len(out.Successful) != len(dels) {
				log.Fatal(out.Failed)
			}
			remaining -= len(dels)
		}
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	report := map[string]any{"messages": total, "payload_bytes": 1024, "fill_seconds": fillSeconds, "drain_seconds": drainSeconds, "received_distinct": n.Load(), "stragglers_redelivered": len(retryIDs), "drain_batch_cycle_p99_ms": float64(samples[len(samples)*99/100]) / 1000}
	f, e := os.Create(output)
	must(e)
	must(json.NewEncoder(f).Encode(report))
	must(f.Close())
	fmt.Println(report)
}
func must(e error) {
	if e != nil {
		log.Fatal(e)
	}
}
