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

Import `github.com/weeny-cloud/queue/worker` and `github.com/aws/aws-sdk-go-v2/service/sqs/types`. Each poll asks for up to ten jobs and can return a single available job immediately. Each completed handler makes its receipt available for deletion immediately. A delete request includes other receipts already ready in that polling lane, up to ten. A lone completion uses an individual delete. Slow handlers can finish independently.

Use an idempotent handler and set the queue visibility timeout above your processing and acknowledgement time. The worker uses the queue's visibility timeout. On a handler or broker error it cancels its lanes, waits for handlers to return and returns the first error. Handlers should honor their context. Unconfirmed receipts are eligible for redelivery after lease expiry. The optional concurrent `OnDeleted` callback runs for each delete confirmed by the broker, including confirmed entries in a partially successful batch.
