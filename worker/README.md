# Go SQS worker

Pass a configured AWS SDK for Go v2 SQS client and queue URL. The concurrency limit includes jobs being received, jobs in handlers and jobs waiting for delete confirmation.

```go
w := worker.Worker{
    Client: sqsClient, QueueURL: queueURL, Concurrency: 32,
    Handle: func(ctx context.Context, job types.Message) error {
        return process(ctx, *job.Body)
    },
}
err := w.Run(ctx)
```

Import `github.com/weeny-cloud/queue/worker` and `github.com/aws/aws-sdk-go-v2/service/sqs/types`. Each poll asks for up to ten jobs and can return a single available job immediately. Each completed handler makes its receipt available for deletion immediately. A delete request includes other receipts already ready across polling lanes, up to ten. A lone completion uses an individual delete. Slow handlers can finish independently. For a `.fifo` queue the worker receives one message per poll so the broker enforces sequential processing within each group.

Use an idempotent handler and set the queue visibility timeout above your processing and acknowledgement time. The worker uses the queue's visibility timeout. On a handler or broker error it cancels its lanes, waits for handlers to return and returns the first error. Handlers should honor their context. Unconfirmed receipts are eligible for redelivery after lease expiry. The optional concurrent `OnDeleted` callback runs for each delete confirmed by the broker, including confirmed entries in a partially successful batch.

## Sending individual jobs with the signed queue client

`SignedQueue` calls the same Weeny SQS endpoint and uses the AWS Go SigV4 signer. It supports individual message bodies and the worker's receive and delete operations. Use the full SDK to create queues or supply additional message attributes. You can use either client independently on the publisher and worker.

```go
q, err := worker.NewSignedQueue(endpoint, queueURL, region, credentialsProvider, transport)
if err != nil {
    return err
}
id, err := q.Send(ctx, body)
```

`Send` verifies the broker’s returned message ID and body checksum. Use `q.SendFIFO(ctx, body, group, deduplicationID)` for a FIFO queue. Pass an empty deduplication ID if the queue uses content-based deduplication. To run a worker, call `q.Run(ctx, concurrency, handle, onDeleted)`. The final callback is optional and may be nil. The worker checks received body checksums and confirms each successful batch delete entry. Pass nil for a shared HTTP pool that retains up to 256 idle connections per host with the default Go transport, or supply your own transport. Use a credential provider suitable for concurrent calls. The client signs each call and returns service or transport errors directly. A lost response can leave a send's outcome uncertain. A caller retry can create another job.
