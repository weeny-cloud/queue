# Where Weeny Queue and LavinMQ spend time

At an offered 10,000 individual durable 1 KiB jobs/s, Weeny's journal completed **4,929 jobs/s** and LavinMQ 2.11.2 completed **10,000/s** on the paired Intel Xeon 6975P-C runner. The Go SQS client used **292 µs of CPU per job**, compared with **81 µs** for the Go AMQP client. The brokers used **192 µs** and **80 µs** respectively. The SQS stack consumed about **three times** as much combined client and broker CPU per job. Roughly **65% of that incremental CPU** was in the load generator. “Client” includes the SDK, Go runtime, networking and benchmark code.

The largest measured improvement preserved all durability guarantees and every individual producer send. On the separate batching runner, changing only the worker to receive up to ten messages and batch its deletes increased goodput from 6,714 to 9,994 jobs/s. With both sides using batches of ten, delivery p99 fell to 2.31 ms. The three detailed suites comprise 75 trials and 3.48 million measured jobs, with zero observed duplicate deliveries or workload errors. Warmup added 696,000 jobs.

![Throughput under independent CPU restrictions and a representative cumulative delivery trace](throughput.png)

A subsequent request-path change reduced broker CPU for individual jobs and measured delivery at one job per second. [Paired before-and-after results](../request-pass/README.md)

## Independent CPU budgets

The two-vCPU client and two-vCPU broker baseline was repeated with one side restricted to one logical CPU. The whiskers in the figure span the range of three runs. The cumulative curve uses the median-throughput Weeny baseline trial. Its early gap includes outstanding warmup work. Throughput includes all time required to finish late jobs.

| Workload | Broker | Completed/s | p99 delivery | Client CPU µs/job | Broker CPU µs/job | Broker network bytes/job |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1,000 offered | Weeny | 1,000 | 1.84 ms | 560.0 | 420.0 | 5,927 |
| 1,000 offered | LavinMQ | 1,000 | 1.18 ms | 163.3 | 110.6 | 2,622 |
| 10,000 individual | Weeny | 4,929 | 5,129.43 ms | 292.2 | 191.9 | 5,973 |
| 10,000 individual | LavinMQ | 10,000 | 1.21 ms | 81.2 | 79.8 | 2,615 |
| 10,000, one client vCPU | Weeny | 3,726 | 8,392.84 ms | 234.5 | 261.2 | 5,904 |
| 10,000, one client vCPU | LavinMQ | 10,000 | 1.21 ms | 46.8 | 75.2 | 2,593 |
| 10,000, one broker vCPU | Weeny | 5,088 | 4,813.26 ms | 282.7 | 155.7 | 5,948 |
| 10,000, one broker vCPU | LavinMQ | 10,000 | 2.57 ms | 72.2 | 62.2 | 2,628 |
| 10,000, batches/window of ten | Weeny | 9,997 | 2.65 ms | 72.0 | 74.6 | 2,811 |
| 10,000, batches/window of ten | LavinMQ | 9,999 | 2.15 ms | 34.5 | 21.7 | 2,415 |

The median individual trial finished confirming sends 6.51 seconds after the first measured job was due. It finished the last delete at 10.14 seconds. At the last publisher confirmation, 29,724 of the 50,000 measured messages still awaited first delivery. LavinMQ's corresponding median was zero. Weeny's individual baseline sent and received 5,973 bytes across the broker's network interface per 1,024-byte job, compared with 2,615 for LavinMQ. The counters include headers, protocol framing, requests, acknowledgements, both payload transfers, and link/transport overhead.

The baseline Rust broker used about **129 µs CPU/job on Tokio request-serving threads**, **42 µs on the queue writer** and **20.5 µs on the journal sync thread**, based on uninstrumented Linux thread CPU counters. Roughly two thirds of broker CPU was on the request-serving threads. Time blocked on disk is absent from thread CPU. LavinMQ's main thread accounted for roughly 79 µs/job in the same trial set.

On the paired Intel machine the host exposed CPU 0 and 2 as siblings and CPU 1 and 3 as siblings. The client and broker used different logical CPUs on the same two physical cores. Giving the broker one vCPU instead of two could free execution resources for the client. The 5,088/s result is evidence that restricting the broker did little harm on this machine. It does not establish a general benefit from running a one-core broker.

## What the code and profiles show

**The client serializes two worker round trips.** The benchmark's SQS worker receives a body and waits for DeleteMessage to succeed before it issues its next receive. A published AMQP subscription lets LavinMQ push another delivery as credit becomes available. Its consumer acknowledgement is a one-way frame. LavinMQ can deliver while its persister drains publisher confirms. Those differences explain why the two interfaces have different work to do, although the measurements cannot assign all of the gap to protocol semantics. [SDK and AMQP client loops](../../main.go) · [LavinMQ delivery loop](https://github.com/cloudamqp/lavinmq/blob/2259499196c482f1f4235fc581bbf748fbb1a010/src/lavinmq/amqp/consumer.cr#L72) · [LavinMQ confirm batching](https://github.com/cloudamqp/lavinmq/blob/2259499196c482f1f4235fc581bbf748fbb1a010/src/lavinmq/persister.cr#L307)

Across the three SQS client profiles, **21.3%** of sampled CPU was in stacks passing through Go's allocator, compared with **9.7%** for AMQP. Smithy's decorated request handler appeared in 47.1% of SQS samples, including all work below it. That percentage includes downstream SDK and HTTP work. Treating it as middleware self-time would substantially overstate the cost of the wrapper. [Combined SQS CPU profile](journal-client-cum.txt) · [SQS flat samples](journal-client-flat.txt) · [AMQP CPU profile](lavinmq-client-cum.txt)

**The server verifies and encodes each individual exchange.** Weeny checks SigV4 over the request body, parses JSON, hands the operation to one writer, then serializes the response. The journal also stores payload data as JSON and materializes it again during receive. Signature verification averaged 13.7 µs on each of roughly three calls per job, or about 41 µs of aggregate wall time per completed job. Request-body JSON decoding alone averaged 1.2 µs per call. The time after dispatch until the writer started the operation averaged 126 µs. This includes scheduling and admission delay. It excludes the later durability/response wait. [Signature canonicalization and hashing](../../../src/auth.rs#L57) · [HTTP request and response path](../../../src/main.rs#L346) · [Journal receive](../../../src/journal.rs#L605)

The following are medians across the three traced Weeny trials. The histograms report conservative power-of-two upper bounds. “Calls/trial” includes warmup. The send, receive and delete scopes time work on the writer. The aggregate waiting across concurrent requests exceeds elapsed test time.

| Weeny stage | Calls/trial | Mean wall time/call | p99 histogram upper bound |
| --- | ---: | ---: | ---: |
| Verify request signature | 180,034 | 13.7 µs | <256 µs |
| Decode request JSON | 180,034 | 1.2 µs | <4 µs |
| Wait to start on writer | 180,049 | 125.5 µs | <1,024 µs |
| Execute send on writer | 60,000 | 14.6 µs | <128 µs |
| Execute receive on writer | 60,076 | 17.5 µs | <128 µs |
| Execute delete on writer | 60,000 | 2.2 µs | <32 µs |
| Write a batch to the file | 90,995 | 11.8 µs | <128 µs |
| Rewrite live data during compaction | 2 | 25,535.3 µs | <65,536 µs |
| Encode response JSON | 180,002 | 3.2 µs | <32 µs |

**The native CPU stacks corroborate the thread counters.** In a supplementary single-message trial, Linux perf resolved 772 Weeny broker samples and 434 LavinMQ samples with zero reported losses. For Weeny, 67.6% of samples had the Tokio worker run loop on the stack, 19.8% had the queue writer, and 14.1% had signature verification. The signature percentage sits inside the request-serving path. Only 1.3% of all broker samples landed directly in the SHA-256 block function. In the flat profile, Linux task switching led at 10.9%, followed by an IRQ spin-unlock routine at 4.2%. Those kernel samples indicate real scheduling cost, but do not identify which individual channel handoff caused it. The direct libc malloc/free/realloc leaves together accounted for 5.2%.

For LavinMQ, 17.1% of broker CPU samples had its socket write method on the stack and 15.7% had libc msync. The flat profile also resolves its AMQP consumer delivery loop and its Crystal channel receive routine. Different total broker CPU/job means a higher percentage in a LavinMQ function does not imply more absolute CPU time than in Weeny. These brief stacks are suitable for prioritizing substantial costs. Individual one- or two-sample symbols have little ranking value. [Rust inclusive stacks](journal-broker-inclusive.txt) · [Rust flat samples](journal-broker-cpu.txt) · [LavinMQ inclusive stacks](lavinmq-broker-inclusive.txt) · [LavinMQ flat samples](lavinmq-broker-cpu.txt) · [Raw native capture](https://github.com/weeny-cloud/queue/actions/runs/46242063371)

**The journal pays for small commits, while backlogged body reads were comparatively cheap.** Across 60,000 jobs per traced trial the journal made about 54,934 fdatasync calls, averaging 109 µs each. LavinMQ made about 51,316 synchronous msync calls, averaging 67 µs each. These operations cover different file types and durability boundaries. Weeny's positioned reads averaged 3.4 µs on this short, cache-warm workload. The count includes compaction reads. The two observed compactions in the median run cost tens of milliseconds in total. This set of measurements gives little support for blaming long backlog delays on individual body reads or JSON decoding. Disk sync and the scheduling of replies behind sync remain relevant. [Journal write and recovery](../../../src/journal.rs#L340) · [Group commit](../../../src/commit.rs) · [LavinMQ mapped sync](https://github.com/cloudamqp/lavinmq/blob/2259499196c482f1f4235fc581bbf748fbb1a010/src/lavinmq/mfile.cr#L260) · [LavinMQ segment acknowledgements](https://github.com/cloudamqp/lavinmq/blob/2259499196c482f1f4235fc581bbf748fbb1a010/src/lavinmq/message_store.cr#L233)

With the tracing instrumentation on, median goodput was 5,029/s for Weeny versus 4,929/s uninstrumented. Both LavinMQ configurations reached the offered rate. These comparisons establish the scale of measurement variation. Performance claims use the uninstrumented CPU sweep.

| Broker and libc operation | Calls/trial | Calls/job | Mean wall time/call | p99 upper bound |
| --- | ---: | ---: | ---: | ---: |
| journal fdatasync | 54,934 | 0.916 | 109.3 µs | <512 µs |
| journal fsync | 3 | 0.000 | 2,087.0 µs | <4,096 µs |
| journal pread64 | 74,508 | 1.242 | 3.4 µs | <64 µs |
| lavinmq msync_sync | 51,316 | 0.855 | 67.3 µs | <256 µs |
| lavinmq syncfs | 1 | 0.000 | 1,623.1 µs | <2,048 µs |
| lavinmq fsync | 11 | 0.000 | 70.3 µs | <256 µs |

## Which requests are worth batching?

On the AMD EPYC 9V45 runner, 32 producers and 32 workers used the same signed Go SDK, durable sends, restart-safe leases and confirmed deletes. The target was 10,000 jobs/s. Each row is a median of three trials. A receive batch is a maximum of ten. The server returns whatever is currently available.

| Producer | Worker receive | Worker delete | Completed/s | p99 delivery | Client CPU µs/job¹ | Broker CPU µs/job | SQS work calls/job |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| Individual | Individual | Individual | 6,714 | 2,567 ms | 206 | 123 | 3.00 |
| Batch of ten | Individual | Individual | 8,536 | 868 ms | 151 | 100 | 2.10 |
| Individual | Up to ten | Individual | 9,730 | 233 ms | 146 | 90 | 2.10 |
| Individual | Up to ten | Batch | 9,994 | 14.2 ms | 141 | 94 | 1.94 |
| Batch of ten | Up to ten | Batch | 9,998 | 2.31 ms | 49 | 49 | 0.30 |

¹ CPU for the full Go load-generator process, including SDK, runtime, application and CSV output.

The receive-only and publish-only changes produced almost identical calls/job, but receiving up to ten cleared the queue faster. In the all-individual case a worker waited an average of **2.23 ms** for receive headers and **2.18 ms** for delete headers. It issued those calls serially. A rough ceiling from these waits alone is 32 / 0.00441, or **7,250 jobs/s**, before decoding, signing and application work. The measured result was 6,714/s. The producer's mean send-header round trip was 2.77 ms. At the last send confirmation, 25,674 of the 50,000 measured jobs still awaited first delivery in the median trial.

With individual sends and both worker operations batched, the typical run made about 28,300 delete-batch calls for 60,000 jobs including warmup, averaging roughly 2.1 messages per delete call. Workers reached the offered rate without waiting to fill tens. Batching the publishers as well reduced SQS work calls to 0.30 per job and kept p99 well below the worker-only result. Lower CPU/job and lower latency at the fixed offer do not establish peak throughput.

## Can more individual workers solve it?

The worker experiment kept every SQS call individual. It used a separate AMD EPYC 9V74 runner with two physical cores exposed as four logical CPUs. Each side got the two sibling threads of one physical core. All four configurations used the same CPU allocation. The table gives Weeny medians and the full throughput range from three repetitions.

| Producers | Workers | Completed/s (min–max) | Last send confirmed | Last delete finished | Measured jobs still to deliver at last send confirmation |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 32 | 2,508 (2,294–3,327) | 13.44 s | 19.94 s | 29,809 |
| 32 | 64 | 3,277 (3,118–3,309) | 15.25 s | 15.26 s | 26 |
| 32 | 128 | 3,348 (3,190–3,438) | 14.93 s | 14.93 s | 0 |
| 64 | 32 | 3,628 (2,885–3,662) | 6.59 s | 13.78 s | 44,853 |

Increasing workers eliminated almost all of the post-publish drain. At 128 workers the p99 time from scheduled send to actual publish issue was 9.85 s, essentially the whole 9.86 s delivery p99. The workload had shifted the wait upstream. Adding producers instead let publishers finish sooner and accumulated more jobs for the same 32 workers. LavinMQ stayed within 0.02% of the offered rate in all four configurations. The range for the Weeny baseline overlaps the expanded pools. The change in *where* the backlog accumulated reproduced much more consistently than a precise percentage improvement in throughput.

All four configurations use the same worker behavior inside each broker. These timings also depend on the CPU available to the client. Cross-host absolute values in this report should be compared within their experiment.

## Engineering priorities

1. **For existing SDK users, reduce worker round trips first.** Receive up to ten jobs and use DeleteMessageBatch for receipts whose work has completed successfully. Handle individual failures in a batch response. This was the largest demonstrated improvement that kept producers unchanged.
2. **For individual-call performance, start in the HTTP request path.** The existing verifier allocates temporary collections for authorization fields and signed headers, canonicalizes header values and hashes the body for every call. Its 14.1% inclusive CPU share makes reducing those allocations a measurable target. Hashing is only one part. Retain the signature checks and compare an implementation change against this individual-call baseline. The Tokio thread total includes HTTP I/O, parsing, response serialization, wakeups and other work, so it is not all avoidable overhead.
3. **Measure commit grouping alongside request handoffs.** Roughly one data sync per job leaves room to amortize barriers without weakening what each reply guarantees. Track jobs per durability barrier and individual delivery p99 together. The fast warm-cache body reads and small number of compactions make a wholesale storage rewrite a lower priority for this five-second workload. Long-running and deep-backlog workloads may rank those costs differently.

## Workload and evidence

All three suites used 1 KiB jobs, five seconds of scheduled sends after a one-second warmup, fresh single-node brokers, and three repetitions per configuration. Every completed run reconciled distinct workload IDs and successful completions. AWS SDK requests were signed. Weeny committed sends, leases and deletes before success. LavinMQ 2.11.2 used a durable queue, persistent messages, publisher confirms, manual acknowledgements and prefetch one for the individual comparison. An AMQP client can finish its ack by writing to its socket. An SQS worker waits for a successful delete response. Delivery p99 is measured from the *scheduled* send and includes time waiting to issue the request and time in the queue.

The same host ran both clients and both brokers within each paired comparison. Broker and client ran on separate sets of logical CPUs. The CPU sweep changes the resources of one process at a time. It does not isolate two physical computers, disk models, or network paths. The published CPU/job numbers include all warmup and measured jobs, and cover the whole Go client process or the broker cgroup. Stage and syscall timings are wall time. They overlap other work and cannot be added to estimate CPU utilization.

The earlier paired runner logged 4,962 individual Weeny jobs/s in the two-client/two-broker-vCPU configuration. Assigning one client vCPU gave 3,772/s. Assigning one broker vCPU gave 5,183/s. LavinMQ met the 10,000/s offered rate in all three. The measurements completed but the artifact uploader could not read the root-owned perf file. The detailed suite was repeated after correcting artifact permissions. The earlier rounded results are retained separately. [Earlier host, 36 trial rates](first-host.csv) · [Original runner log](https://github.com/weeny-cloud/queue/actions/runs/46240624591/job/141276367453)

The hosted disks are virtual and the trials are short. These results characterize these clients, queue settings and hosts. They do not measure a multi-AZ SQS service, clustered LavinMQ, a long-running soak, or either broker's maximum batched throughput. At 10,000 jobs/s offered a result near 10,000 establishes that the workload kept up.

[Raw paired traces, CPU stacks and per-message timestamps](https://github.com/weeny-cloud/queue/actions/runs/46241285993) · [SQS batch decomposition](https://github.com/weeny-cloud/queue/actions/runs/46240624591/job/141276367258) · [Worker concurrency](https://github.com/weeny-cloud/queue/actions/runs/46241055126) · [All per-run measurements](measurements.json) · [Reproduction and counter definitions](../../profile/README.md)
