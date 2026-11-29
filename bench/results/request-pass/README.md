# Signed SQS request performance

With the journal and individual 1 KiB messages, median completions rose from **4,960 to 5,080 jobs/s** (+2.4%) and broker CPU fell from **192 to 170 µs/job** (−11.4%). The candidate finished faster in each of four paired trials. At one job per second, median delivery took **1.58 ms**, and p95 rose by **0.18 ms**. All 1,220,960 measured jobs completed, with zero observed workload errors or duplicate deliveries.

## Linux end-to-end results

| Traffic offered | Completed jobs/s, before → after | Broker CPU µs/job, before → after | Delivery p99 ms, before → after |
| --- | ---: | ---: | ---: |
| 10,000/s, individual, 1 KiB | 4,960 → 5,080 | 191.8 → 169.9 | 5,068 → 4,832 |
| 20,000/s, batches of ten, 1 KiB | 19,994 → 19,994 | 61.5 → 56.4 | 3.82 → 3.70 |
| 500/s, individual, 64 KiB | 499.9 → 500.0 | 863.6 → 828.1 | 2.83 → 2.78 |

Each cell is the median of four trials. Completion rate includes the drain through the last confirmed delete. Delivery latency starts at the scheduled publish time and includes backlog. Both builds reached the offered batch rate. Their maximum batched throughputs are unknown. The individual workload accumulated seconds of backlog on both builds. The Go SDK client used 285 µs of CPU per completed single-message job on the candidate.

### Quiet queues

One producer and one long-polling consumer used individual signed calls. Latency runs from the scheduled send until the worker sees the body. These percentiles pool the individual jobs from four trials per build.

| Offered | Jobs per build | p50 ms, before → after | p95 ms, before → after | Maximum ms, before → after |
| --- | ---: | ---: | ---: | ---: |
| 1/s | 80 | 1.55 → 1.58 | 2.20 → 2.38 | 2.44 → 3.16 |
| 10/s | 400 | 1.56 → 1.61 | 2.25 → 2.15 | 2.81 → 2.56 |

At 1/s, p95 from the scheduled send through the durable delete was 2.74 ms before and 2.90 ms after. The 80 observations per build give limited information about infrequent stalls. A separate macOS loopback smoke test let a worker renew its long poll during 35 seconds of idle time. It then received the job, held a 90-second lease for 32 seconds and deleted the job successfully.

## What changed

SigV4 verification now hashes canonical request bytes directly, reuses the parsed timestamp when requests share a second, and retains the keyed HMAC state for the credential date. Each request still checks its current clock skew, body and signature. Both storage engines borrow the body for serialization on send and move the decoded body into the receive response. The journal continues to sync before confirming a send, lease or delete. A lone send can proceed immediately.

On a separate macOS arm64 loopback run with tracing enabled, median mean signature-verification time fell from **31.24 to 14.52 µs/request** and response encoding fell from **3.49 to 2.38 µs/request**. The Go SDK issued 800 individual 1 KiB jobs/s with eight producers and eight consumers, two Tokio workers and GOMAXPROCS=2. Four alternating pairs each ran for one warmup second and four measured seconds. Stage counters include warmup and queue setup. Host scheduling contributes to these wall-clock measurements. [Per-trial stage counts and timings](local-stages.csv)

## Reproducing the comparison

The paired workflow builds the baseline `a7267f0` and candidate `f2aa458` separately in release mode with `--locked --no-default-features`. Each workload group used one Ubuntu 24.04 Intel Xeon 6975P-C runner, two logical CPUs for the broker, two for the Go SDK client, a 1 GiB broker cgroup, signed HTTP and a new journal volume per trial. Build order alternated within pairs. The large-message case used eight producers and eight consumers. The single-message and batch load cases used 32 of each. Measurements cover single-node journal operation. The previous paired broker study covers the AMQP comparison. [Earlier LavinMQ comparison](../profile/README.md)

The workflow records the compiler outputs' hashes, host information, CPU counters, individual job timestamps and completion checks. Each trial excludes one warmup second from latency and completion-rate statistics and includes it in CPU accounting. [Trial results](linux-trials.csv) · [Workload definitions](../../profile/request_pass.py) · [Build and run commands](../../../.github/workflows/request-pass.yml) · [Raw Linux artifacts](https://github.com/weeny-cloud/queue/actions/runs/46243888153)

A subsequent minute-long comparison gave the stock SDK its own eight-vCPU VM and measured both brokers under the same two-vCPU limit. [Separate-host results and backlog curves](../separate-hosts/README.md)
