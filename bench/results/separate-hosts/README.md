# Can a two-CPU broker sustain 10,000 individual jobs/s?

LavinMQ kept up in both minute-long trials. With the stock AWS Go SDK on a separate eight-vCPU machine, Weeny Queue sustained **5,190–5,309 completed jobs/s**. All 600,000 measured jobs finished in each trial. Weeny required another 53–56 seconds after the offer ended.

| Broker | Completed jobs/s | Jobs awaiting worker completion at 60 s | Drain after 60 s | Scheduled-to-delivery p99 |
| --- | ---: | ---: | ---: | ---: |
| Weeny Queue, first trial | 5,309 | 358,184 | 53.0 s | 52.86 s |
| Weeny Queue, second trial | 5,190 | 366,179 | 55.6 s | 55.26 s |
| LavinMQ, first trial | 9,999.94 | 4 | 0.36 ms | 8.12 ms |
| LavinMQ, second trial | 9,999.94 | 5 | 0.36 ms | 19.63 ms |

![Cumulative completions over the minute for two trials per broker](completions.png)

Most of Weeny's backlog had already passed the publisher. At second 60, **289,571–299,320 jobs** had been issued and were still awaiting delivery, while **58,848–76,594** were waiting for the client to start their send. During a representative 50-second interval under load, Weeny used **1.32–1.34 of its two broker CPUs**. Its Tokio request-serving threads accounted for 1.00–1.02 cores, the writer for 0.25 and the sync thread for 0.07. LavinMQ used 0.86 cores. CPU time excludes time blocked on network or storage.

The Weeny generator consumed 604–608 µs of CPU per job across the whole run. At 10,000/s, that cost would require roughly six of the eight client CPUs. Weeny's server cost of 231–238 µs/job would require 2.31–2.38 broker CPUs at that rate if it remained constant. The observed gap includes the pull-and-confirm worker cycle, network, storage and client costs. Giving the generator a larger machine by itself did not close it.

### More concurrent individual requests

With 64 producers and 128 consumers, Weeny completed **6,847 jobs/s** in one additional trial. Delivery p99 fell to **27.39 s**. At the end of the minute 192,882 jobs still awaited worker completion. Of these, **192,077 had yet to start their publish call**, **738 had been issued and had yet to reach a worker**, and **67 were awaiting acknowledgement after delivery**. Increasing concurrency helped workers clear issued jobs, but most of the remaining delay moved to the publisher. The stock SDK still issued an individual SendMessage, ReceiveMessage and DeleteMessage per job.

LavinMQ completed 9,999.69/s in the same wider configuration, with 4.37 ms delivery p99. Across all six minute-long trials the client reconciled **3.6 million measured jobs**, plus 300,000 warmup jobs, with zero observed workload errors or duplicate deliveries. Requiring both the publisher confirmation and the worker acknowledgement yields 9,999.74–9,999.80/s for LavinMQ in the two primary trials. Weeny's figures are identical at the precision shown.

### Where the time went

In a separate instrumented Weeny run with the original 32 producers and 32 workers, the stock SDK measured **2.93 ms to receive response headers** and **2.90 ms to delete response headers** on average. Each worker waits for both calls before its next job. At these timings, 32 workers can complete roughly **5,500 jobs/s** before accounting for SDK work outside the measured round trips. This closely matches the 5,190–5,309/s primary runs. It also explains why additional workers helped until the publisher fell behind.

The same run recorded **33,621 fdatasync calls for 200,000 jobs**, averaging **1.02 ms** each. Positioned reads averaged **3.65 µs**. Those measurements include five seconds of warmup and 15 measured seconds, using the same host pair and durability settings. Storage time overlaps the signed calls and the concurrent work on other threads. These measurements cannot assign the whole delay to disk or HTTP individually. [HTTP operation counts and time to response headers](diagnostic-http.json) · [Storage call counts and timings](diagnostic-io.json)

[Per-trial throughput, CPU, latency and raw capture hashes](trials.csv) · [Weeny backlog by second](sqs-1-timeline.csv) · [LavinMQ backlog by second](amqp-1-timeline.csv) · [Worker batching experiments](../profile/README.md#which-requests-are-worth-batching)

## Workload and reproduction

The November 29, 2026 test used two x86-64 Hetzner VMs on a dedicated private network in Nuremberg. The broker ran on the reserved staging control VM (CX23, two shared vCPUs, AMD EPYC Rome). The generator ran on a temporary CCX33 (eight dedicated vCPUs, AMD EPYC Milan). Both brokers used CPU IDs 0–1, a 1 GiB memory cgroup with swap disabled, and fresh local data directories on the same virtual disk. The staging service continued running. Ten idle pings between VMs averaged 0.785 ms, ranging from 0.454 to 2.623 ms. Results describe this VM pair and network.

Weeny ran the release journal binary from commit `9be421c`, SHA-256 `17a8f52f4a0621650897c584567c73ec959a86fc694f9ac3ef4fd209a60f0c45`. LavinMQ ran the native amd64 filesystem from the upstream 2.11.2 image, manifest `sha256:e732a7d9b2dba1022448319e4d09ff3718a5e3c8861c2981f1f8a6aae6bf6ff7`. Both brokers ran as transient systemd services in the same private network namespace. SQS used the stock Go AWS SDK, signed HTTP, durable sends, restart-safe leases and durable confirmed deletes. AMQP used persistent publishes with confirms, a durable classic queue, prefetch one and individual manual acknowledgements. The AMQP completion timestamp records when the client wrote its ack. SQS completion requires the successful DeleteMessage response.

The initial order was Weeny, LavinMQ, LavinMQ, Weeny, with 32 producers and 32 consumers. Each workload used five seconds of warmup and 60 seconds of scheduled 1 KiB jobs. All application-level calls and AMQP publish windows remained individual. A six-minute drain allowance made it possible to observe any late jobs. The client used its own monotonic clock for all latency and backlog measurements, so clock synchronization between hosts does not affect the results.

On the separate client, use the repository's Go benchmark and substitute the private endpoint for each broker. Give the broker two CPUs and give the client all eight.

```sh
go -C bench build -o /tmp/queue-bench .
/tmp/queue-bench -broker sqs -endpoint "$SQS_ENDPOINT" \
  -concurrency 32 -consumers 32 -rate 10000 -seconds 60 -warmup 5 \
  -size 1024 -batch-size 1 -receive-batch 1 -drain 6m -output sqs.csv
/tmp/queue-bench -broker amqp -endpoint "$AMQP_ENDPOINT" \
  -concurrency 32 -consumers 32 -rate 10000 -seconds 60 -warmup 5 \
  -size 1024 -batch-size 1 -receive-batch 1 -drain 6m -output amqp.csv
gzip -1c sqs.csv > sqs.csv.gz
python3 bench/profile/minute.py sqs.csv.gz
```

Completed jobs/s divides 600,000 by the time from the first measured scheduled send to the final completion. Delivery p99 runs from scheduled send to first delivery and includes queueing and client issue lag. Backlog counts cover the measured cohort only. Client CPU includes the SDK, benchmark, warmup and CSV export. Broker thread and cgroup CPU samples summarize seconds 10–60 after the sampler started, overlapping the offered load. A local shared-VM calibration stopped at LavinMQ's disk-space check and is excluded from the comparison.
