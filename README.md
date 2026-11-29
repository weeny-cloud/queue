# Weeny Queue

A single-node work queue for Linux. Send a job with an existing SQS client, give a worker a time-limited lease, and delete it when the work is done. Queue state lives in one local data directory. The server and benchmark code are MIT licensed.

At 1,000 individual 1 KiB jobs/s on the measured Linux host, SQLite used **9.3 MiB** of end-of-run cgroup memory, with **2.75 ms p99** from scheduled send to confirmation and **2.73 ms p99** to delivery. LavinMQ delivered at **1.23 ms p99** on the same host. Under a 1 GiB limit, Weeny filled one million jobs in 103 seconds and drained them in 132 seconds. [Full benchmark, raw measurements and recovery results](bench/results/README.md).

## Run a worker against it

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
| GetQueueAttributes, SetQueueAttributes | Visibility timeout, queue delay, receive wait, retention, maximum size, local dead-letter target, queue ARN and approximate message counts. |
| SendMessage, SendMessageBatch | Delayed jobs, UTF-8 bodies, string, number and binary message attributes, MD5s, per-entry batch results. |
| ReceiveMessage | Up to ten messages, short or long polling, visibility leases, selected attributes, receipt handles scoped to each delivery. |
| DeleteMessage, DeleteMessageBatch | A stale receipt cannot delete a subsequent delivery. |
| ChangeMessageVisibility, ChangeMessageVisibilityBatch | Extend a current lease or make the job immediately eligible again. |
| RedrivePolicy | Move repeatedly received jobs to a local dead-letter queue on a subsequent receive. |

This is an SQS Standard subset. AWS IAM policies, encryption via AWS KMS, FIFO queues, fair-queue scheduling, tags, cross-account access, queue redrive jobs, streaming, and clustering are outside the first release. The single-host model differs from SQS's multi-AZ acknowledgement. See [Amazon's delivery semantics](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/standard-queues.html).

## Reproduce the experiments

Use a disposable Linux machine with Docker, Bash and Go (version in `bench/go.mod`). Docker Desktop runs are useful for development. Keep enough free Docker storage for the images, builder, and several GiB of backlog data.

```sh
bash bench/build.sh
OUT="$PWD/bench/runs/local" bash bench/local.sh
python3 bench/report.py bench/runs/local bench/runs/local
```

The comparison uses 1 KiB messages at fixed offered rates. A separate Go process timestamps scheduled send, actual issue, publisher confirmation, delivery, and delete/ack on one monotonic clock. The AMQP fixtures use durable queues, persistent messages, publisher confirms, prefetch one and manual consumer acknowledgements. RabbitMQ runs once with a classic queue and once with a single-member quorum queue. The SQS client signs individual requests and long-polls. Each broker gets two CPUs and 1 GiB. The client gets four CPUs. Each run includes a warmup. CSV timestamps and per-run logs accompany summary percentiles. The AMQP acknowledgement is returned to the client's socket; SQS DeleteMessage includes a server response. Compare send and delivery independently.

The benchmark build adds `--segments`, which stores immutable payloads in checksummed 4 MiB files with a transactional SQLite index for leases and offsets. Compaction moves live records, syncs their new location, commits their references and only then unlinks the old file. Fully written records from aborted transactions remain unreachable. This candidate is available for experiments; default distribution builds expose one engine.

### Recovery and backlog

```sh
python3 -m venv .venv && .venv/bin/pip install boto3
.venv/bin/python tests/crash.py --binary target/release/weeny-queue
PYTHON=.venv/bin/python bash tests/qualify.sh
```

The crash test reconciles externally confirmed sends and deletes, and counts interrupted operations separately. The VM fixture kills only a disposable QEMU guest with an ext4 disk image, then boots it again. The disk-full fixture fills a small dedicated filesystem and reconciles the successful sends after freeing a reserve. The backlog test inserts one million distinct 1 KiB messages, holds one in a hundred during drain, then releases their leases and verifies redelivery. Set `MESSAGES=10000` for a shorter trial.
