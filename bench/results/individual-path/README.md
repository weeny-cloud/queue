# Individual signed SQS sends against LavinMQ

At 20,000 individual jobs/s offered, Weeny completed **19,998–19,999 jobs/s** with its signed Go client and **15,266–15,692/s** when the application kept its AWS SDK publisher. The original client and worker completed **12,390–12,574/s** and LavinMQ completed **20,000/s** on the same Intel Xeon 6975P-C runner.

## Final paired comparison

| Publisher and consumer | Completed jobs/s | Scheduled-to-delivery p99 | Client CPU µs/job | Broker CPU µs/job |
| --- | ---: | ---: | ---: | ---: |
| AWS SDK publisher and previous worker | 12,390–12,574 | 24.36–25.12 s | 121.1–122.6 | 79.6–80.1 |
| AWS SDK publisher and updated Weeny worker¹ | 15,266–15,692 | 16.48–17.48 s | 100.4–101.5 | 67.8–69.2 |
| Weeny publisher and previous AWS SDK worker | 18,018–18,460 | 4.48–5.74 s | 82.8–82.9 | 66.8–67.6 |
| Weeny publisher and updated Weeny worker¹ | 19,998–19,999 | 7.72–8.20 ms | 71.2–71.6 | 67.6–68.2 |
| LavinMQ with AMQP | 20,000 | 0.89–0.92 ms | 39.8–40.0 | 40.0 |

¹ The updated worker uses the streamlined SQS client and shares receive slots and ready receipts. The publisher-only comparison uses the previous worker executable in both arms.

Across corresponding trials, switching both ends raised completed throughput **1.59–1.61×**. The unchanged AWS SDK publisher plus updated worker achieved **1.23–1.25×** the baseline. Each of the ten high-load trials reconciled all 600,000 measured job IDs, publisher confirms and worker acknowledgements with zero observed errors or duplicate deliveries. [Trial table](final.csv) · [Per-job data and machine details](https://github.com/weeny-cloud/queue/actions/runs/46275996121)

On this runner the selected client sustained the offered rate through confirmed deletion. It finished draining 2.1–3.5 ms after the 30-second offer. LavinMQ delivered at roughly one ninth of Weeny's p99 latency and used about 80 µs of combined broker and client CPU per job, versus 139 µs for Weeny. A higher offered rate would be needed to locate their respective ceilings.

At one job per second, the quiet comparison measured 24 jobs per version after warmup. The previous worker's delivery p99 was 2.52 ms and the new client's was 2.18 ms. Each used 25 individual deletes including warmup. The longest sample is the p99 in a cohort of 24.

## Where the gain came from

With the original Go worker and AWS SDK, we paused all consumers and filled the queue with 280,000 individually confirmed messages. The Xeon 8370C confirmed 10,651–10,681 sends/s. Once publishing stopped, the worker drained 20,159–20,641 jobs/s. Running both sides of the client together completed 6,312–6,335 jobs/s. Even a free consumer would have left the original publisher well below 20k on this runner. [Phase trials](phases.csv) · [Raw captures](https://github.com/weeny-cloud/queue/actions/runs/46274686046)

Next we changed only the client issuing each type of request. On an EPYC 9V45, with the original worker scheduling in all four combinations, the stock SDK completed 7,614–10,566 jobs/s. Changing only the publisher reached 14,268–14,410. Changing only the worker's SQS client reached 10,170–11,327. Changing both reached 16,812–17,298. LavinMQ completed 20,000/s to the nearest job. The new client issued the same individual signed requests through the same HTTP transport and checked body digests. Isolated publish throughput increased from 16.8–18.2k to 30.5–30.7k/s. These measurements establish an implementation cost in the client and leave the attribution between individual SDK middleware steps open. [Client trials](client.csv) · [Raw captures](https://github.com/weeny-cloud/queue/actions/runs/46274957792)

Finally, we shared the worker's free receive slots and ready-to-delete receipts across polling lanes. Across two trials on a Xeon 6975P-C, the **stock SDK at both ends** improved from 11,368–12,060 to 14,148–14,462 completed jobs/s. Total SQS operations per job fell from 1.51–1.52 to 1.26. Every publish still issued its own request. Available jobs could use free slots sooner, and one delete could acknowledge completions from multiple lanes. With the streamlined client already hitting the offer rate, throughput held near 20k and client CPU fell from 73.6 to 70.5–71.5 µs/job. At one arrival per second, each version used 13 individual deletes for 13 jobs including warmup. [Scheduling trials](pool.csv) · [Raw captures](https://github.com/weeny-cloud/queue/actions/runs/46275344339)

## Benchmark contract

The high-load test scheduled 20,000 individual 1 KiB jobs/s with 96 concurrent publishers and empty handlers. Each SQS publisher waited for a signed individual send's durable response before issuing another. Each Weeny worker had a cap of 160 reserved or in-flight jobs, and completion required a confirmed delete. LavinMQ 2.11.2 used a durable classic queue, persistent publishes with individual publisher confirms, and 16 consumers with prefetch ten. AMQP records completion when its consumer writes a manual ack. Weeny records completion when it receives the broker's delete response. The workload used the brokers' normal durability settings. Power-loss and replicated operation were outside this throughput test.

The broker had both hardware threads of one physical core and a 1 GiB memory limit. The Go client shared its own separate physical core between publishing and consuming. Both ran on one disposable GitHub Linux VM, using loopback and a fresh broker volume per trial. The two repetitions reversed the order of the configurations. Comparisons between builds use figures from the same VM. The [earlier 5,682–5,791/s result](../worker-headroom/README.md) was on an EPYC 7763. The 20k offer places an upper bound on what this experiment can demonstrate.

The final high-load trials used three seconds of warmup and 30 seconds of measured arrivals. Completed jobs/s divides the measured jobs by elapsed time from the first scheduled arrival through the last worker acknowledgement, including drain. Delivery p99 starts at the scheduled publish time, including time waiting for a publish slot. CPU counters include warmup and the client writing its timing file. The CSVs include raw file hashes. Workflow artifacts contain per-job timestamps, CPU topology, counters and reconciliation logs.

To repeat the final comparison, run the **Paired request benchmark** workflow with suite `individual-final`. It builds the previous worker and the selected worker against the same broker and pins each role to verified sibling threads. [Workflow](../../../.github/workflows/request-pass.yml) · [Trial definitions](../../profile/individual_path.py)
