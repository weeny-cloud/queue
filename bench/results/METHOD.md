# Reproducing the queue comparison

Run the commands in the [quickstart](../../README.md#reproduce-the-experiments) on a disposable Linux host. To repeat just RabbitMQ with a one-member quorum queue, use `MODES=quorum`. To skip the additional load sweep and native throughput tools, set `EXTRAS=0`. Go dependencies, the Rust lockfile and the Rust builder image digest are in this repository. Each result archive records the actual broker image IDs.

## What a millisecond means

A Go client assigns every message an ID and a scheduled send time on a single monotonic clock. Thirty-two publisher workers and 32 consumer workers use a shared 4-vCPU host with the broker. The broker has a two-CPU quota and a 1 GiB memory limit. CPU quotas overlap and the client can contend with the broker. A fresh Docker volume is used per broker configuration. For each repetition, a new queue gets a two-second warmup and ten seconds of measured traffic. The order is fixed: 100 jobs/s, then 1,000. Runs use individual sends and individual consumer acknowledgements. The backlog qualification uses batches of ten.

**Send p99** measures scheduled send to observed publisher confirmation. **Delivery p99** measures scheduled send to the waiting client's receipt of the body. Both include dispatch delay when a client falls behind. The raw data also exposes the actual send start, completion of delete/ack, dispatch lag and actual-start-to-confirm latency. The main table shows the median of five independently calculated p99s. The figure shows their full range. At 100 jobs/s a single run contains 1,000 measured jobs, so p99.9 is especially sensitive to individual samples.

The offered load uses one queue, a repeated 1 KiB body with a unique message ID, an already connected client, and plaintext networking on the same Docker bridge. The SQS requests are signed. The shared host, short trials and finite number of workers bound what these numbers can establish. End-of-run cgroup memory includes charged filesystem cache. The cgroup logs also give the configuration-wide peak, cumulative CPU time and block I/O counters. Multiple layers can report the same I/O; adding their bytes double-counts writes.

## What a confirmation means

| Configuration | Send and delivery semantics exercised |
| --- | --- |
| Weeny SQLite | Signed SQS JSON request. The writer commits a SQLite FULL-synchronous WAL transaction before a successful response. A waiting worker can share the enqueue commit with its visibility lease. Delete gets a server response. |
| Weeny segments | The same wire protocol and lease path, with immutable bodies in checksummed files. The writer syncs appended data before committing its SQLite metadata. |
| LavinMQ | Persistent AMQP messages on a durable queue, publisher confirms enabled, manual consumer acknowledgements, prefetch one. The server documents local synchronization before confirm with its default settings. [Publisher confirms](https://lavinmq.com/documentation/publishers) |
| RabbitMQ classic | Same AMQP client configuration. A waiting consumer can receive and acknowledge a job before the disk write. A classic publisher confirm does not require an fsync. [RabbitMQ storage behaviour](https://www.rabbitmq.com/blog/2025/01/17/how-are-the-messages-stored) |
| RabbitMQ quorum | Persistent messages on a single-member quorum queue. The quorum can be satisfied on one node. The test covers the local log flush and incurs no network replication. [RabbitMQ storage behaviour](https://www.rabbitmq.com/blog/2025/01/17/how-are-the-messages-stored) |

AMQP brokers push to a subscribed channel; the SQS SDK initiates a long poll and receives a time-limited lease. The AMQP consumer's acknowledgement is written to the socket without a server reply. As a result, completion of AMQP ack and completion of SQS DeleteMessage have different meanings. The benchmark keeps both timestamps and compares send confirmation and delivery separately.

## Additional experiments

The saturation sweep runs three-second bursts at 2,000, 5,000 and 10,000 jobs/s and lets late jobs drain. The completed rate includes that drain. A producer eventually sending all jobs can still have unacceptable tail latency. A single burst provides no sustained-throughput guarantee.

The native AMQP throughput tools use their own clients, concurrency and acknowledgement settings. Their logs provide a separate diagnostic for client overhead. Their throughput is not used in the comparison chart.

The recovery fixture maintains a ledger outside the broker. A process kill, abrupt QEMU guest loss, and running out of filesystem space exercise different failures. A response lost during interruption is ambiguous to the producer even if the server committed the send. Report this separately from a confirmed message that goes missing. The million-job test checks all original IDs, keeps 1% leased across the drain, then explicitly makes them visible and reconciles their second deliveries.
