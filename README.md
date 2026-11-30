# Weeny Queue

A durable work queue for Linux with an SQS-compatible endpoint. Send a job with an existing SQS client, give a worker a time-limited lease, and delete it when the work is done. Run it on one machine or build the optional three-node journal cluster. The server and benchmark code are MIT licensed.

At 1,000 individual 1 KiB jobs/s on the measured Linux host, SQLite used **9.3 MiB** of end-of-run cgroup memory, with **2.75 ms p99** from scheduled send to confirmation and **2.73 ms p99** to delivery. LavinMQ delivered at **1.23 ms p99** on the same host. Under a 1 GiB limit, Weeny filled one million jobs in 103 seconds and drained them in 132 seconds. [Full benchmark, raw measurements and recovery results](bench/results/README.md).

## Try the SQLite-free journal

This branch includes an experimental append-only storage engine. To build a binary containing only the journal engine, run:

```sh
cargo build --release --locked --no-default-features
./target/release/weeny-queue serve --data-dir ./journal-data
```

The regular build can also select it with `serve --journal --data-dir ./journal-data`. Use a fresh directory. Each format has its own recovery implementation. The public alpha.1 downloads use SQLite. The current journal reads existing journal directories. Keep a backup before opening an old directory with a new build because newer journal records require the newer binary. Upgrade clustered voters together before resuming traffic so they apply retention changes consistently. The journal currently keeps one scheduling entry per live job in RAM and reads the bodies from disk. Space reclamation rewrites the live set and can pause requests on large queues. In three ten-second runs at an offered 20,000 jobs/s with batches of ten, the journal completed 19,997 jobs/s with 2.94 ms p99 delivery. LavinMQ completed 19,998 with 1.92 ms p99. The [individual-message results, native AMQP comparison and crash tests](bench/results/journal/README.md) show where the gap widens.

### FIFO, replay and failover

| Capability | Standalone SQLite | Standalone journal | Three-node journal |
| --- | --- | --- | --- |
| SQS Standard queues and local dead-letter routing | Yes | Yes | Yes |
| SQS FIFO message groups and deduplication | — | Yes | Yes |
| Dead-letter replay, progress and cancellation | — | Yes | Yes |
| Durable failover after losing one member | — | — | Yes |

On the journal, create a FIFO queue with a `.fifo` name and `FifoQueue=true`. Send a `MessageGroupId` plus a `MessageDeduplicationId`, or enable `ContentBasedDeduplication`. Jobs are ordered within each group and groups can run concurrently. A receive can return a batch from one group. Deletes and visibility changes release the group when its outstanding leases clear. Send deduplication and receive-attempt state survive restart for the five-minute retry window.

Use `StartMessageMoveTask` with the DLQ's `SourceArn` to replay jobs to their original queues. Pass `DestinationArn` to replay to a specific local queue of the same type. `ListMessageMoveTasks` shows durable progress, and `CancelMessageMoveTask` stops the remainder of a task. The task covers the jobs already in the DLQ when it starts. It works in enqueue order and waits for source leases to clear before moving those jobs. Use an explicit destination for older DLQ records whose original queue was not saved.

The cluster requires a build with `--features cluster` and retains the SQS endpoint. [Three-node setup and failure semantics](docs/clustering.md)

## Run a worker against it

The [Go worker](worker/) consumes available jobs and deletes completed receipts without a batch timer. With 96 individual publishers and a 160-job worker limit, a two-CPU journal broker completed 9,999.1 jobs/s in a one-minute staging trial. [Worker benchmarks and sparse-job latency](bench/results/ready-worker/README.md) · [Original 20k/s comparison with LavinMQ](bench/results/worker-headroom/README.md).

The worker also includes a Go client for individually signed SQS sends, receives and deletes. The paired benchmark measures what changes when an application keeps its AWS SDK publisher, switches its publisher, or adopts the client at both ends. [Individual sends against LavinMQ](bench/results/individual-path/README.md) · [Go client usage](worker/README.md).

Build with stable Rust using `cargo build --release --locked`, or download a Linux binary from the [alpha releases](https://github.com/weeny-cloud/queue/releases). The archives include the executable, systemd unit and dependency licenses. On x86-64 Linux:

```sh
base=https://github.com/weeny-cloud/queue/releases/download/v0.1.0-alpha.1
archive=weeny-queue-linux-amd64.tar.gz
curl -fLO "$base/$archive"
curl -fLO "$base/SHA256SUMS"
grep "  $archive$" SHA256SUMS | sha256sum -c -
tar xzf "$archive"
cd weeny-queue-linux-amd64
./weeny-queue serve --data-dir ./queue-data
```

Use the `arm64` archive and directory on AArch64 Linux. When the binary is on the path, start it with

```sh
weeny-queue serve --data-dir ./queue-data
```

In another terminal:

```sh
export AWS_ACCESS_KEY_ID=local AWS_SECRET_ACCESS_KEY=local AWS_DEFAULT_REGION=us-east-1
sqs() { aws --endpoint-url http://127.0.0.1:9324 sqs "$@"; }

url=$(sqs create-queue --queue-name jobs --query QueueUrl --output text)
sqs send-message --queue-url "$url" --message-body '{"invoice":42}'
job=$(sqs receive-message --queue-url "$url" --wait-time-seconds 2)
printf '%s\n' "$job" | jq -r '.Messages[0].Body'
sqs delete-message --queue-url "$url" --receipt-handle "$(printf '%s' "$job" | jq -r '.Messages[0].ReceiptHandle')"
```

The default loopback listener accepts fixture credentials for local development. To verify signatures, set `WEENY_QUEUE_ACCESS_KEY` and `WEENY_QUEUE_SECRET_KEY`; clients use those same values. A listener on a non-loopback IP requires credentials. Use `--public-url` for the client-reachable origin, `--region` for the signing region and `--tls-cert` / `--tls-key` to serve HTTPS. One credential pair administers the whole server. A [systemd unit](packaging/weeny-queue.service) runs the binary with a private data directory.

## What survives

Sends, leases, deletes and moves to a dead-letter queue are committed before their success responses. The default engine uses SQLite WAL with FULL synchronization, a single writer, and separate tables for immutable payloads and lease state. Concurrent requests can share a commit; an idle writer starts immediately. When a worker is already waiting, an individual send and its first delivery can share one commit. Both clients receive their response after the commit succeeds.

Delivery is at least once. A worker that completes an external action and dies before deleting its message can see it again. Use an idempotency key for external side effects. Local storage protects against process restarts with the disk intact. Losing the only disk loses the queue. Back up a stopped data directory, including its WAL. Start a restored copy with the same storage engine. The server takes an exclusive lock to prevent two writers.

## SQS client coverage

The endpoint speaks the AWS JSON 1.0 SQS protocol. The checks exercise the AWS CLI and the official Go, Python and JavaScript clients. The [AWS API reference](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_Operations.html) defines the upstream contract.

| Operations | Local behaviour |
| --- | --- |
| CreateQueue, GetQueueUrl, ListQueues, DeleteQueue, PurgeQueue | Standard queue names, prefix filtering and pagination. Purges and name reuse take effect immediately. |
| TagQueue, UntagQueue, ListQueueTags | Up to 50 tags per queue. Tags can also be supplied on CreateQueue. |
| GetQueueAttributes, SetQueueAttributes | Visibility timeout, queue delay, receive wait, retention, maximum size, local dead-letter target, queue ARN and approximate message counts. |
| SendMessage, SendMessageBatch | Delayed jobs, UTF-8 bodies, string, number and binary message attributes, MD5s, and typed batch validation errors. Standard batches report empty bodies per entry. FIFO batches refuse an empty body before enqueueing any entry. |
| ReceiveMessage | Up to ten messages, short or long polling, visibility leases, selected attributes, receipt handles scoped to each delivery. |
| DeleteMessage, DeleteMessageBatch | A stale receipt cannot delete a subsequent delivery. |
| ChangeMessageVisibility, ChangeMessageVisibilityBatch | Extend a current lease or make the job immediately eligible again. |
| RedrivePolicy | Move repeatedly received jobs to a local dead-letter queue on a subsequent receive. |

Standard queues accept and return `MessageGroupId` as a tenant identifier. When a group holds at least 30 leases and more than 10% of in-flight messages, ready messages from quiet groups and ungrouped messages take priority. Among noisy groups, the one with fewer active leases is preferred. This implements concurrency-based fairness. AWS also accounts for consumer processing time. Upgrade all journal voters before accepting grouped Standard messages or queue tags. A journal containing grouped Standard messages requires a binary that understands those records. Restore a pre-upgrade backup to run an older journal binary.

This is an SQS subset. AWS IAM policies, AWS KMS, cross-account access and streaming are outside its current scope. See [Amazon’s delivery semantics](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/standard-queues.html).

## Other open-source queues

- **LavinMQ** is a message broker for AMQP workloads and the main comparison in our individual-message tests. [LavinMQ](https://github.com/cloudamqp/lavinmq) · [Benchmark and method](bench/results/individual-path/README.md)
- **RabbitMQ** offers AMQP routing and durable replicated quorum queues. [RabbitMQ quorum queues](https://www.rabbitmq.com/docs/quorum-queues)
- **ElasticMQ** exposes an SQS-compatible interface for standalone or embedded use, with optional on-disk message storage. [ElasticMQ](https://github.com/softwaremill/elasticmq#persisting-queues-and-messages-to-sql-database)
- **NATS JetStream** offers persistent streams, independent consumers, and replay for workloads that need a retained event history. [NATS JetStream](https://docs.nats.io/concepts/jetstream)

## Reproduce the experiments

Use a disposable Linux machine with Docker, Bash and Go (version in `bench/go.mod`). Docker Desktop runs are useful for development. Keep enough free Docker storage for the images, builder, and several GiB of backlog data.

```sh
bash bench/build.sh
OUT="$PWD/bench/runs/local" bash bench/local.sh
python3 bench/report.py bench/runs/local bench/runs/local
```

The comparison uses 1 KiB messages at fixed offered rates. A separate Go process timestamps scheduled send, actual issue, publisher confirmation, delivery, and delete/ack on one monotonic clock. The AMQP fixtures use durable queues, persistent messages, publisher confirms, prefetch one and manual consumer acknowledgements. RabbitMQ runs once with a classic queue and once with a single-member quorum queue. The SQS client signs individual requests and long-polls. Each broker gets two CPUs and 1 GiB. The client gets four CPUs. Each run includes a warmup. CSV timestamps and per-run logs accompany summary percentiles. The AMQP acknowledgement is returned to the client's socket; SQS DeleteMessage includes a server response. Compare send and delivery independently.

The benchmark build adds `--segments`, which stores immutable payloads in checksummed 4 MiB files with a transactional SQLite index for leases and offsets. Compaction moves live records, syncs their new location, commits their references and only then unlinks the old file. Fully written records from aborted transactions remain unreachable. That hybrid candidate requires `--features bench-segments`. The independent journal has its own log format and can run in a build with no SQLite dependency.

### Recovery and backlog

```sh
python3 -m venv .venv && .venv/bin/pip install boto3
.venv/bin/python tests/crash.py --binary target/release/weeny-queue
PYTHON=.venv/bin/python bash tests/qualify.sh
```

The crash test reconciles externally confirmed sends and deletes, and counts interrupted operations separately. The VM fixture kills only a disposable QEMU guest with an ext4 disk image, then boots it again. The disk-full fixture fills a small dedicated filesystem and reconciles the successful sends after freeing a reserve. The backlog test inserts one million distinct 1 KiB messages, holds one in a hundred during drain, then releases their leases and verifies redelivery. Set `MESSAGES=10000` for a shorter trial.
