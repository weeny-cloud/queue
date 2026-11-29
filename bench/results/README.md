# Linux queue benchmark · 28 November 2026

For the subsequent SQLite-free design, see the [journal versus LavinMQ experiments](journal/README.md).

Each row summarizes five ten-second runs at each offered rate. Values are median run p99 in milliseconds. Both rates used individual 1 KiB sends and 32 waiting workers. All 275,000 measured jobs completed. Run logs reported zero duplicate deliveries and zero request errors.

| Broker | Send at 100/s | Delivery at 100/s | Send at 1,000/s | Delivery at 1,000/s | End memory at 1,000/s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Weeny SQLite | 2.538 | 2.539 | 2.754 | 2.729 | 9.3 MiB |
| Weeny segments | 2.836 | 2.834 | 4.474 | 4.448 | 11.2 MiB |
| RabbitMQ classic | 1.819 | 1.523 | 1.808 | 1.509 | 120.9 MiB |
| RabbitMQ quorum (one node) | 2.154 | 2.163 | 2.308 | 2.332 | 181.8 MiB |
| LavinMQ | 1.825 | 1.275 | 1.807 | 1.228 | 18.9 MiB |

![Median p99 send and delivery latency at both offered rates](latency.png)

## What to ship

SQLite is the default. It had the lowest end-of-run memory across all configurations and lower p99 latency than the segment candidate at both target rates. The segment candidate performed best on Weeny’s batched million-job drain. It stores bodies in segment files and still uses SQLite for leases and offsets. That extra storage path is available in the experimental build.

LavinMQ had the lowest delivery p99 on this host. At an offered 5,000 individual jobs/s, Weeny SQLite completed about 2,984/s including the time to drain, and delivery p99 reached 2.02 seconds. LavinMQ and both RabbitMQ queue types kept pace in that burst. Applications that require fast deliveries under that load should take the saturation results into account.

## Durability and backlog

| Engine | Fill one million | Drain one million with 1% held | p99 per receive/delete batch cycle | Stragglers redelivered |
| --- | ---: | ---: | ---: | ---: |
| Weeny SQLite | 103.1 s | 131.7 s | 92.1 ms | 10,000 |
| Weeny segments | 62.4 s | 79.3 s | 36.0 ms | 10,000 |

The first SQLite implementation took 842.1 seconds to drain the same backlog. The receipt-index implementation took 131.7 seconds. Its segment counterpart went from 944.1 seconds to 79.3 seconds. The earlier and later jobs ran on separate hosted runners. Each pair used the same workload.

| Engine | Peak observed data directory | Last observed data directory | Peak sampled cgroup memory |
| --- | ---: | ---: | ---: |
| Weeny SQLite | 1,467.2 MiB | 1,467.2 MiB | 1,021.9 MiB |
| Weeny segments | 1,225.9 MiB | 868.9 MiB | 1,021.8 MiB |

The workload capped each broker at 1 GiB including charged page cache. After the initial drain, the driver kept 10,000 leases for 20 seconds and explicitly released them. The SQLite database keeps freed pages for reuse. The segment candidate reclaims at most one sparse file per maintenance pass. Disk and memory time series are included in the raw archive.

- Weeny SQLite confirmed 15 large messages before the disk-full error. After freeing reserved space, every confirmed ID was readable and no unexpected IDs were returned.
- Weeny segments confirmed 22 large messages before the disk-full error. After freeing reserved space, every confirmed ID was readable and no unexpected IDs were returned.
- The default SQLite engine recovered 211 outstanding confirmed messages after an abrupt guest power cut. All 20 confirmed deletes stayed deleted. Of 29 interrupted sends, 0 appeared on restart. Guest boot plus readiness took 8.23 s.

## Host and storage

The full comparison ran sequentially on one GitHub-hosted x86-64 Ubuntu runner. See [CPU, block device and mount details](linux-host.txt), [Docker host details](host.txt), and the [measurement method](METHOD.md). The ext4 mount options and virtualization matter when interpreting fsync timings. The guest power-cut experiment interrupts the guest while the physical host remains powered. Both hosted mounts used `nobarrier`. These tests do not certify physical power-loss protection.

| Volume before each broker | 4 KiB write + fsync median | p99 |
| --- | ---: | ---: |
| Weeny SQLite | 0.451 ms | 1.303 ms |
| Weeny segments | 0.367 ms | 1.062 ms |
| RabbitMQ classic | 0.354 ms | 0.516 ms |
| RabbitMQ quorum (one node) | 0.372 ms | 0.563 ms |
| LavinMQ | 0.380 ms | 0.496 ms |

## Runner variation

An [earlier full comparison](previous-five-way.csv) used the same shared-commit design on an AMD EPYC 7763 runner with a virtual SCSI disk and the previous receipt lookup. At 1,000 jobs/s its median p99 send confirmation was 11.915 ms for Weeny SQLite, 11.268 ms for LavinMQ, 12.928 ms for RabbitMQ quorum and 1.936 ms for RabbitMQ classic. Machine and source revision both changed between these runs, so their differences cannot be attributed to the code change alone. The raw archive retains both full comparisons.

## Reuse the data

The [compressed raw archive](https://github.com/weeny-cloud/queue/releases/download/v0.1.0-alpha.1/queue-benchmark-raw.tar.gz) contains per-message timestamps, all individual runs, cgroup counters, native tool output and qualification data. The [per-run percentiles](runs.json) include p50, p95, p99, p99.9, dispatch lag and completed rate. The [load sweep](saturation.csv) reports completed rate and p99 at higher offered rates. The [earlier four-way baseline](before-handoff.csv) used a separate commit for a waiting worker to acquire a newly sent job. It ran on another hosted runner.

Measured revision [d8c6763](https://github.com/weeny-cloud/queue/commit/d8c6763a407c08daa8a25dfe26d1603510b3b801). [Benchmark and qualification run](https://github.com/weeny-cloud/queue/actions/runs/46189458392). Live Amazon SQS is deferred.
