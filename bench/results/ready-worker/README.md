# Individual publishers and a batching Go worker

**PR #6 uses the original broker and the Go worker.** The “New” broker in the historical measurements below was an experiment that moved payload preparation outside the writer. The PR now retains the original writer.

With 96 concurrent individual publishers and a budget of 160 worker jobs, the new broker completed **9,998.41–9,998.91 jobs/s** against an offer of 10,000/s. Five seconds of warmup preceded each 60-second trial. All 600,000 measured jobs per trial reached confirmed deletion. The last delete came **6.55–9.55 ms** after the minute ended. Delivery p99 was **125.0–184.0 ms**. These are one-minute results for short jobs on a two-CPU broker. The original broker with the new worker also reached **9,999.14/s** with 28.0 ms delivery p99 in one run at the same settings.

| Broker | Publishers | Worker and max jobs in flight | Completed jobs/s | Drain after the minute |
| --- | ---: | --- | ---: | ---: |
| Original | 32 | Individual, 32 | 5,125–5,158 | 56.3–57.1 s |
| New | 32 | Individual, 32 | 5,011–5,069 | 58.4–59.7 s |
| New | 32 | Go worker, 32 | 4,952–4,985 | 60.4–61.2 s |
| New | 32 | Individual, 320 | 5,103 | 57.6 s |
| New | 32 | Go worker, 320 | 7,443–7,595 | 19.0–20.6 s |
| New | 64 | Go worker, 320 | 9,574 | 2.67 s |
| New | 96 | Go worker, 96 | 8,833 | 7.93 s |
| New | 96 | Go worker, 160 | 9,998.41–9,998.91 | 6.55–9.55 ms |
| Original | 96 | Go worker, 160 | 9,999.14 | 5.13 ms |

![Completed jobs per second against an offer of 10,000 across worker budgets and publisher counts](throughput.png)

Across the 32 trials, the client reconciled **11,840,120 measured jobs**, or **12,894,128 including warmup**, with zero observed workload errors or duplicate deliveries.

The previous two-host LavinMQ trials reached 9,999.94 jobs/s, with 8.1–19.6 ms scheduled-to-delivery p99. LavinMQ used 32 publishers, 32 consumers, AMQP prefetch one and manual acknowledgements. Its completion timestamp records the client's acknowledgement write. SQS completion waits for the broker's durable delete response. Those earlier runs used a different load-client VM. [Earlier LavinMQ measurements](../separate-hosts/README.md)

At the same 320-job limit and 32 individual publishers, the new worker completed **7,443–7,595 jobs/s**. The individual worker completed **5,103/s** on the same new broker. Broker CPU fell from 277 to 178–180 µs/job. At the minute mark almost the entire remaining backlog was waiting to start its publish call. Just 36–37 issued jobs were still waiting for delivery in the two batched runs.

The 32-job limit gave a different result. Batching brought broker CPU from 243–247 down to 181–183 µs/job, but completed throughput also fell slightly, from **5,011–5,069 to 4,952–4,985/s** on the new broker. Each worker lane holds up to ten slots, including pending receives and deletes. Four lanes can save requests while leaving enough jobs behind to extend the drain. These results support a wider in-flight budget for short handlers under sustained load.

The SmoothMQ-inspired change showed no consistent speedup. With 32 individual consumers the original broker completed **5,125–5,158/s**. With the Go worker and 32 slots it completed **4,929–4,948/s**, close to the new broker. With 320 slots the old broker reached **8,027/s** in a single additional run, above both runs of the new broker. The branch keeps the worker and restores the original broker implementation.

## Isolated jobs and larger payloads

At one job/s the new worker made **32 individual deletes and zero batch deletes** for 30 measured jobs plus two warmup jobs. Scheduled send to confirmed delete was **5.04 ms median and 8.33 ms p95**. The original broker with the individual worker measured **4.63 and 5.60 ms** respectively. The Go worker made 36 receives, including outstanding polls at shutdown. The 32 individual one-second pollers made 1,026. Poll duration and poller count both differ. These are small samples.

At 500 individual 64 KiB sends/s, both brokers kept up with individual workers. The scheduled-to-confirmed-delete p95 was **8.24 ms before and 8.23 ms after** the broker change. The new broker and Go worker together measured **10.07 ms**. Most deletes were individual even at this rate. Ten thousand jobs were measured per configuration, with one run each.

## How many calls did the worker save?

A separate metered run used 96 individual publishers and 160 worker slots for 100,000 jobs, including warmup. It recorded 100,000 sends, 27,805 receives, 14,307 individual deletes and 14,386 batch deletes. That is **1.56 work requests/job**, with **3.5 jobs per delete request** on average. The same worker used one delete per job in the sparse test.

A trial variant with two delete loops per lane completed 4,910/s at a 32-job limit and 7,008/s at 320, both below the one-loop worker at the same settings. The worker in this branch uses one delete loop per lane. The metered workloads offered 10,000 1 KiB jobs/s, with two seconds of warmup and eight measured seconds. Rows marked `two_delete_loops` describe the trial variant.

## What was measured

Two x86-64 Linux VMs in Hetzner Nuremberg communicated over a temporary private network. The journal ran on the same two shared broker CPUs and local disk as the previous comparison, with a 1 GiB memory limit and swap disabled inside the cgroup. The Go generator ran on eight dedicated CPUs. Eight idle pings averaged 0.745 ms. Each trial used a fresh broker data directory, signed requests, a successful send response, a restart-safe lease and a confirmed delete. Jobs had an empty application handler.

The primary test offered 10,000 individual 1 KiB sends/s for 60 seconds after five seconds of warmup. The client recorded the schedule, send, delivery and confirmed delete against one monotonic clock. Throughput divides 600,000 measured jobs by elapsed time through the last delete, including drain. Scheduled-to-delivery latency includes time waiting for a publisher. CPU per job counts warmup and drain on both machines and CSV export on the client. A trial passed only after the client reconciled every offered job with zero observed workload errors and duplicate deliveries.

The individual worker has one outstanding job per poller and waits for its delete response before polling again. The Go worker divides its configured in-flight budget into lanes of up to ten, runs handlers independently, and groups only receipts already ready when a delete can start. A budget of 32 permits four active polls (10 + 10 + 10 + 2). A budget of 320 permits 32 polls. Individual workers use one-second long polls and the Go worker uses 20-second long polls. Both can return as soon as work arrives.

The baseline journal executable is the previous staging build from `9be421c` (SHA-256 `17a8f52f4a0621650897c584567c73ec959a86fc694f9ac3ef4fd209a60f0c45`). The candidate executable is from `4d1ebac` (SHA-256 `8f571dc1241c76a18b8275f2a45aa58d88c1566d1982e4d07bd73c9f48c5e259`). The Go worker and harness are in `5d0ce52`. In the candidate, request tasks prepare the stored bytes and checksums before submitting sends. The writer still applies current queue settings, reads stored payloads and assigns leases. The request task formats the receive response after the commit. This borrows the boundary between protocol and storage work in [SmoothMQ's SQS handler](https://github.com/poundifdef/smoothmq/blob/a6094b12b2f13f3a0f6349ac12cccc2f4715a47b/protocols/sqs/sqs.go#L355).

## Reproduce a matched trial

Start the release journal on the broker and configure the harness's fixture credentials as described in the [two-host benchmark](../separate-hosts/README.md). Run each command on the separate client, substituting the broker's private endpoint. Use a fresh broker data directory for each trial.

```sh
go -C bench build -o /tmp/queue-bench .
/tmp/queue-bench -broker sqs -endpoint "$SQS_ENDPOINT" -concurrency 32 -consumers 32 \
  -rate 10000 -seconds 60 -warmup 5 -size 1024 -batch-size 1 -drain 4m -output stock.csv
/tmp/queue-bench -broker sqs -endpoint "$SQS_ENDPOINT" -concurrency 32 -consumers 32 \
  -ready-worker -rate 10000 -seconds 60 -warmup 5 -size 1024 -batch-size 1 -drain 4m -output ready.csv
gzip -1c ready.csv > ready.csv.gz
python3 bench/profile/minute.py ready.csv.gz
```

The primary five configurations ran twice in reverse order on the second pass. Additional comparisons varied the publisher count or the in-flight worker budget. The same older and newer broker binaries and the same client machine were used throughout.

The sparse test used one job/s, two warmup jobs and 30 measured jobs. The large-payload test used 500 jobs/s, two seconds of warmup and 20 measured seconds of 64 KiB jobs. Both recorded HTTP operation counts with `-http-meter`. Counts include warmup and polls outstanding at cancellation. [Minute trials](minute.csv) · [Per-second backlog](timeline.csv) · [Latency and request counts](latency.csv)
