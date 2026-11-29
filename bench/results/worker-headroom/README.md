# Weeny Queue and LavinMQ above 10,000 offered jobs/s

**With 20,000 individual jobs/s offered, LavinMQ completed 19,999–20,000/s and Weeny completed 5,682–5,791/s.** Both sides had much less client CPU than the earlier two-host staging run where Weeny reached 9,999.14/s. Staging was occupied for this comparison. A fresh GitHub Linux VM gave the broker one physical core with two hardware threads and the Go client a separate core with two hardware threads. These figures measure the complete client and broker system on that allocation.

The Weeny configuration uses the original journal and the Go worker in PR #6. Both brokers received the same scheduled stream of 1 KiB jobs, with a cap of 96 outstanding publish jobs and 160 worker slots. Each row spans two runs.

| Offered jobs/s | Publisher | Broker | Completed jobs/s, including drain | Scheduled-to-delivery p99 | Drain after 30 s |
| ---: | --- | --- | ---: | ---: | ---: |
| 10,000 | Individual | Weeny | 5,688.7–5,796.9 | 27.7–28.6 s | 21.8–22.7 s |
| 10,000 | Individual | LavinMQ | 9,999.88–9,999.92 | 1.81–1.84 ms | 0.2–0.4 ms |
| 20,000 | Individual | Weeny | 5,681.5–5,791.1 | 73.5–75.5 s | 73.6–75.6 s |
| 20,000 | Individual | LavinMQ | 19,998.9–19,999.6 | 5.4–5.9 ms | 0.6–1.7 ms |
| 20,000 | Groups of eight | Weeny | 12,661.4–12,712.6 | 17.2–17.3 s | 17.2–17.4 s |
| 20,000 | Groups of eight | LavinMQ | 19,999.4–19,999.6 | 4.7–4.9 ms | 0.6–0.9 ms |

## Where the gap opens

After 30 seconds of the 20k individual-send workload, **392,125–398,093 of 600,000 jobs had yet to start their publish call**. A further 111,119–113,816 had been issued and had yet to reach a worker. Weeny used 267–271 µs of client CPU and 185–189 µs of broker CPU per job. LavinMQ used 59 µs and 49–50 µs respectively. Client CPU includes the load generator and SDK. These measurements cannot attribute the full difference to a specific HTTP, SDK or storage function.

Grouping eight jobs per publish reduced Weeny's client cost to 118–119 µs/job, broker cost to 95 µs/job, and throughput rose **2.2×**. Only 16 measured jobs still awaited a publish call at the end of either run. At that point, 280,679–284,040 jobs had been issued and still awaited delivery. LavinMQ's scheduled-to-delivery p99 stayed below 6 ms across both 20k configurations.

A concrete next feature is a producer that accepts individual jobs and submits already-queued jobs together when a request slot opens. A lone job can leave immediately. Each caller would get its own result only after its entry is confirmed. The fixed-group experiment used eight jobs per request, waiting for the eighth scheduled arrival before sending (0.35 ms between the first and eighth at 20k/s). It measures the benefit available when groups form, while a production implementation would also need to verify sparse latency, partial batch failures and the actual group sizes it achieves.

## Interpreting the individual-send result

Both clients had 96 publishers operating concurrently. Each waits for confirmation before it can submit another job. On this runner Weeny averaged roughly 4.6 times the client CPU per job and 3.8 times the broker CPU per job of the AMQP path at the 20k offer. Doubling the individual-job offer from 10k to 20k barely changed Weeny's drain-inclusive throughput. Scheduled-to-delivery p99 rose from about 28 seconds to about 75 seconds. The backlog includes waiting to issue a send and waiting to reach a worker after issue. A growing queue upstream is visible to users even when the broker has yet to see those jobs.

SQS uses signed HTTP requests, JSON and a broker-confirmed delete. AMQP streams deliveries over established channels, uses publisher confirms and lets the consumer write an acknowledgement without waiting for a reply. Both clients reuse connections. These differences suggest places to measure. The timings do not isolate a cost for signing, parsing, disk sync or a particular library. The next diagnostic for individual sends is to hold this workload and worker constant, vary client CPU independently of broker CPU on the same host pair, then profile the signed SDK and server on the constrained configuration. A leaner signed client can then be tested against the stock SDK under the same contract and durability fence.

## Consumer diagnostic with grouped publishes

A separate runner repeated the 20k grouped-publish workload, with the Go worker, a harness that immediately marks a returned group complete and issues one batch delete for the group, and AMQP prefetch ten. On that runner even the Go worker reached 19,997.6–19,998.5/s. The immediate-group harness reached 19,999.1–19,999.2/s and reduced delivery p99 from 9.0–85.0 ms to 3.5–4.4 ms. LavinMQ reached 19,999.2–19,999.4/s with 1.9 ms delivery p99. The harness has empty handlers and need not handle independent slow siblings. It is a diagnostic, and PR #6 keeps the production worker's independent acknowledgements.

The follow-up used an Intel Xeon 6975P-C and the primary run used an AMD EPYC 7763. The Intel runner assigned each side a thread on each of two physical cores, with the two sides sharing sibling threads. The primary runner assigned the two siblings of one physical core to each side. The Go worker's grouped-publish baseline changed substantially between runners, so only within-runner comparisons support an inference about worker behavior. Every case in the diagnostic used eight-job publisher groups. The individual-send gap remains open. [Worker diagnostic and captures](https://github.com/weeny-cloud/queue/actions/runs/46273342729) · [Diagnostic results](worker-probe.csv)

## Method and reproduction

Each trial started with a fresh broker data volume, a 1 GiB broker memory limit, one second of warmup and 30 seconds of measured 1 KiB jobs with empty handlers. The second repetition reversed the order of configurations and brokers. Individual mode used 96 publishers each waiting for its confirmation. Grouped mode used 12 publishers with eight entries per SQS request or eight individual persistent AMQP publishes per confirmation window. The 160 worker slots comprised 16 Go polling lanes of ten, or 16 AMQP consumers with prefetch ten. The staging comparison used an eight-dedicated-vCPU client on a separate VM. [Earlier staging results](../ready-worker/README.md)

LavinMQ 2.11.2 used a durable classic queue, persistent messages, publisher confirms and a manual acknowledgement for each job. Weeny signed each SQS request and committed sends, leases and deletes before reporting success. Weeny's completion includes the delete response. LavinMQ's completion records the client's acknowledgement write. Requiring both publisher confirmation and worker completion produces the same whole-job throughput conclusion. This experiment exercised the normal durability settings and did not induce disk failure.

The client records all timestamps against its own monotonic clock. Completed jobs/s divides the measured cohort by elapsed time through the final acknowledgement, including drain. Delivery p99 starts at the scheduled publish time and therefore includes client queueing. All six million measured job IDs across the twelve primary trials reconciled, with zero observed workload errors or duplicate deliveries. CPU and network counters include warmup. Client CPU also includes writing the timing CSV.

Use the **Paired request benchmark** workflow on this PR branch with suite `headroom`. The run artifact contains the compressed per-job samples, CPU counters, CPU topology, binary hashes and image IDs. The trial table includes hashes of the raw captures. [Primary run and artifact](https://github.com/weeny-cloud/queue/actions/runs/46271980292) · [Trial results](trials.csv)
