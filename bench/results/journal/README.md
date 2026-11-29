# Weeny journal and LavinMQ 2.11.2 on Linux

Both brokers completed the offered 20,000 durable 1 KiB jobs/s with batches or publish windows of ten, within 0.02% of target. LavinMQ delivered those jobs sooner at p99. With individual sends at an offered 10,000/s, the journal fell behind, completing 3,639 jobs/s including drain time on the final runner. LavinMQ completed 10,000/s. The upstream AMQP streaming test reached one million deliveries/s. The journal's signed SQS interface is much slower in that scenario.

The [follow-up CPU, storage and worker profiles](../profile/README.md) measure where time accumulates on the individual-message path.

## Durable 1 KiB jobs

| Client pattern | Offered jobs/s | Weeny completed/s | LavinMQ completed/s | Weeny p99 delivery, ms | LavinMQ p99 delivery, ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Individual | 100 | 100.1 | 100.1 | 2.51 | 1.25 |
| Individual | 1,000 | 1,000.0 | 1,000.0 | 3.86 | 1.25 |
| Individual | 5,000 | 3,756.8 | 4,999.9 | 3,668.84 | 1.36 |
| Individual | 10,000 | 3,638.8 | 9,999.8 | 17,410.33 | 3.77 |
| Batch/window of ten | 5,000 | 4,999.2 | 4,999.6 | 3.59 | 2.96 |
| Batch/window of ten | 10,000 | 9,998.4 | 9,999.3 | 2.38 | 2.09 |
| Batch/window of ten | 20,000 | 19,996.6 | 19,998.3 | 2.94 | 1.92 |

All 3,710,000 measured jobs across these two experiments completed. The load generator detected zero request errors and zero duplicate deliveries. Time spent waiting in the queue counts toward the delivery percentile. At 10,000 individual jobs/s, Weeny's 17.41-second p99 includes jobs that waited through the end of the ten-second measurement window. At 1,000 individual jobs/s, p99 time until both publisher confirmation and worker delivery was 4.12 ms for Weeny and 2.85 ms for LavinMQ.

The individual runs used an AMD EPYC 7763 VM. The batched runs used an Intel Xeon 6975P-C VM. Each pair shared its host and resource limits. A previous five-repeat individual run on an Intel Xeon 6973P-C, with the brokers in the opposite order, recorded 5,576/s for Weeny and 10,000/s for LavinMQ at the 10,000/s offer. Weeny kept up at 5,000/s on that host with 35.83 ms p99 delivery. Its earlier 100/s runs ranged from 2.30 to 18.45 ms p99. The host, broker order and Weeny revision all changed between runs. These experiments cannot assign that variation to a specific code change. [Earlier comparison including SQLite](forward-order.csv)

## Reproducing LavinMQ’s native benchmark

The upstream tool opens one publishing channel and one consuming channel and runs for 120 seconds per message size. LavinMQ streams transient AMQP messages without waiting for publisher confirms, and the consumer uses automatic acknowledgements. The journal trial uses the same duration, body sizes and client count with fully signed individual SQS operations. The producer waits for a confirmed send before issuing the next send. The worker waits for a receive and a confirmed delete before asking for the next message. Only the LavinMQ column reproduces the upstream command itself. These numbers measure what a client can achieve through each interface. They cannot isolate storage-engine speed. [LavinMQ’s benchmark](https://lavinmq.com/benchmark) · [Pinned command and defaults](LAVINMQ.md) · [Machine-readable results](native-throughput.csv)

| Body size | Weeny sends/s | Weeny receives/s | LavinMQ publishes/s | LavinMQ deliveries/s |
| --- | ---: | ---: | ---: | ---: |
| 16 B | 2,860 | 1,440 | 1,031,063 | 1,030,486 |
| 1 KiB | 2,575 | 1,341 | 453,105 | 453,636 |

Both columns ran on the same Intel Xeon 6975P-C hosted VM. Each size ran once in this paired trial, using the journal revision before the final request-copy optimization. A separate Linux VM ran LavinMQ’s command at 519,888 and 156,403 deliveries/s respectively. LavinMQ's native tool calculates the displayed publish and delivery rates separately. Weeny counts confirmed sends and observed deliveries within the window and can finish with an outstanding backlog.

## What removing SQLite changed

- **Disk writes.** On the first journal revision, the underlying block device recorded 3,723,792,384 bytes written by SQLite, 618,786,816 by the journal and 325,656,576 by LavinMQ over the same 100 and 1,000 jobs/s matrix. Removing SQLite cut writes by a factor of six. The journal still wrote 1.9 times as many bytes as LavinMQ. These are cgroup I/O counters for the same device, including filesystem work and warmup. [Device counters](device-writes.csv) · [Raw run](https://github.com/weeny-cloud/queue/actions/runs/46191911551)
- **Memory.** In the separate three-run trial at 1,000 jobs/s, median end-of-run cgroup memory was 13.2 MiB for the journal, 18.7 MiB for LavinMQ and 9.1 MiB for SQLite. The journal and LavinMQ had 4.15 and 9.07 MiB of anonymous memory, and 7.56 and 7.63 MiB of charged file cache respectively. The earlier full matrix put the journal above 30 MiB at 1,000/s and LavinMQ at 19.1 MiB. The memory ranking depends on workload history and cache reclamation. [Memory counters](resource-profile.csv) · [Earlier full matrix](forward-order.csv)
- **File mapping.** On a hosted ext4 filesystem, writing 1 KiB to a growing file and calling fdatasync took 102 µs at p50 per barrier. On a pre-sized file, pwrite plus fdatasync took 37.6 µs and a mapped write plus msync took 38.2 µs. At sixteen 1 KiB messages per barrier the medians converged to 135–144 µs. Pre-sizing accounts for most of the low-volume p50 difference in this probe. It leaves open whether fixed-size segments improve the broker under load. The journal measured here uses regular file writes. [Storage probe and timings](sync-methods.csv) · [Runner filesystem and raw samples](https://github.com/weeny-cloud/queue/actions/runs/46193794663)

## Backlog and recovery

The final journal filled one million distinct 1 KiB jobs in **16.99 s** and drained them in **23.48 s** under a 1 GiB cgroup limit. The drain verified all one million IDs and separately redelivered 10,000 intentionally held jobs. Its batch-cycle p99 was 7.02 ms. The original SQLite baseline took 103.1 s and 131.7 s on a different runner. This bulk backlog workload has a ready supply of jobs throughout the fill and most of the drain. [Journal backlog](journal-backlog.json) · [Original SQLite workload](../README.md)

After a hard QEMU guest power cut, all 219 confirmed outstanding sends were recovered and none of the 20 confirmed deletes reappeared. Two of the 21 sends interrupted before confirmation were also recovered. Guest restart to readiness took 8.22 s. After a separate full-disk failure, all 25 confirmed sends were recoverable. These runs cover a single node with its disk intact. Physical device loss and a replicated cluster were outside the experiment. The hosted ext4 runner used `nobarrier`; host power-failure guarantees depend on the physical storage stack. [Guest power cut](hard-vm.json) · [Disk-full recovery](journal-disk-full.json)

## Reproduce

Build on a disposable Linux Docker host. The published tests assigned the broker a two-CPU quota and 1 GiB of memory. The load generator shared the four-vCPU host. It used a single monotonic clock for the individual job latencies. Each broker configuration got a fresh Docker volume.

```sh
bash bench/build.sh
MODES='lavinmq journal' HIGH_RATES='5000 10000' EXTRAS=0 OUT="$PWD/bench/runs/paired" bash bench/local.sh
python3 bench/report.py bench/runs/paired bench/runs/paired
MODES='lavinmq journal' RATES='5000 10000 20000' BATCH_SIZE=10 REPS=3 EXTRAS=0 OUT="$PWD/bench/runs/batches" bash bench/local.sh
MODES='journal lavinmq' UPSTREAM_ONLY=1 OUT="$PWD/bench/runs/upstream" bash bench/local.sh
```

The primary experiment issued individual persistent 1 KiB messages. Each rate had five ten-second measured intervals after a two-second warmup. Values in the tables are medians of per-run measurements. The completion rate includes time spent draining late messages. The signed SQS client used one operation per send, receive, and delete. The AMQP client used publisher confirms, prefetch one and manual consumer acknowledgements. A raw elapsed delivery measures when the worker saw a body. The additional “both” percentile measures when the client had seen the body **and** a successful publisher confirmation.

The batched experiment issued groups of ten according to the same per-message schedule. It includes time spent waiting for a group to fill. SQS used batch send, receive up to ten and batch delete. AMQP used a publisher window of ten, prefetch ten and individual manual acknowledgements. Publish-confirm latency marks the completion of the group on both sides. Individual, group and upstream throughputs answer different workload questions.

## Evidence

The request samples are in the `native-linux-measurements` artifacts. Raw upstream tool output is in `upstream-throughput`. The repo retains [per-run percentiles](runs.json), [individual messages](single.csv), [batch results](batches.csv), [earlier full comparison](forward-order.csv), [synchronous journal](earlier-sync.csv), [first pipelined journal](earlier-pipeline.csv), and [memory counters](resource-profile.csv). Disk type, runner variation and the two protocols affect these comparisons. The code paths and upstream flags are documented in the [LavinMQ source analysis](LAVINMQ.md).

| Experiment | Source and raw run |
| --- | --- |
| Individual messages on the final broker, reverse broker order, backlog, ENOSPC and guest power cut | [GitHub Actions](https://github.com/weeny-cloud/queue/actions/runs/46192987221) |
| Individual messages, earlier revision, journal first, same-run SQLite baseline | [GitHub Actions](https://github.com/weeny-cloud/queue/actions/runs/46192310786) |
| Batches and publisher windows of ten | [GitHub Actions](https://github.com/weeny-cloud/queue/actions/runs/46193152120) |
| Paired one-publisher/one-consumer upstream-shaped workloads | [GitHub Actions](https://github.com/weeny-cloud/queue/actions/runs/46192773289) |
| Matched 1,000 jobs/s memory breakdown | [GitHub Actions](https://github.com/weeny-cloud/queue/actions/runs/46192620352) |
| First synchronous journal | [GitHub Actions](https://github.com/weeny-cloud/queue/actions/runs/46191911551) |
| First pipelined journal | [GitHub Actions](https://github.com/weeny-cloud/queue/actions/runs/46192110090) |
