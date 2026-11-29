# Measure broker and client costs

Use a disposable x86-64 Linux host with at least four available vCPUs, Docker, Rust, Go, Python 3.10+, GCC, GNU time and util-linux. The collector reads the broker's host PID, cgroup v2 counters and network namespace under /proc. Run it as root on the test host. It starts fresh, loopback-only Docker brokers with synthetic messages and removes the containers and their anonymous volumes after each trial.

```sh
export RUSTFLAGS="-C force-frame-pointers=yes"
export CARGO_PROFILE_RELEASE_STRIP=false CARGO_PROFILE_RELEASE_DEBUG=1
cargo build --release --locked --no-default-features
cp target/release/weeny-queue target/queue-plain
cargo build --release --locked --no-default-features --features bench-trace
cp target/release/weeny-queue target/queue-traced
(cd bench && go build -o ../target/queue-bench .)
gcc -O2 -shared -fPIC -Wall -Werror bench/profile/io.c -o target/io.so -ldl
sudo env "PATH=$PATH" python3 bench/profile/run.py /tmp/wq-paired
sudo env "PATH=$PATH" python3 bench/profile/run.py /tmp/wq-split --split-batches
sudo env "PATH=$PATH" python3 bench/profile/run.py /tmp/wq-workers --workers
python3 bench/profile/summarize.py /tmp/wq-paired /tmp/wq-split /tmp/wq-workers /tmp/measurements.json
```

Use a fresh output directory for each suite. Optionally set `BENCH_PERF` to the full path of the host's perf tool. The paired suite compares the same brokers on the same host. The split suite uses the same AWS SDK client and journal for every trial and varies the batch size of each operation. The workers suite varies the numbers of sending and receiving goroutines independently and keeps every message individual. All three suites run three repetitions and reverse ordering in the middle repetition.

Each trial records five seconds of scheduled sends after a one-second warmup. Completions include drain time. Each application body is exactly 1,024 bytes. By default 32 producers and 32 workers use the ordinary signed SQS or persistent AMQP code paths. A fresh broker gets a 1 GiB memory limit. Broker and client run on disjoint sets of logical CPUs. Machine topology and filesystem metadata are recorded per suite. CPU restriction in the client also sets GOMAXPROCS. Each experiment uses a separate runner in GitHub Actions.

## Reading the artifacts

- `samples.csv.gz` carries scheduled send, actual issue, publisher confirmation, worker delivery and successful delete/AMQP ack timestamps for every measured message. The SQS delete completes on a server response. AMQP ack completion is a local socket write. Worker ack times have different guarantees.
- `result.json` includes completed jobs/s and the client-visible stage percentiles. `resources.json` records the broker cgroup CPU clock, thread CPU ticks grouped by name, network bytes and device counters. CPU and network totals cover client startup, warmup, the measured interval, drain and teardown. Rates per job use all six seconds of offered jobs. Client CPU includes writing the timestamp CSV. Thread clocks have tick granularity and omit any threads that disappeared before the final snapshot.
- `client.pprof` samples Go CPU stacks during warmup, load and drain, ending before CSV serialization. Flat time is charged to the sampled function. Cumulative time includes callees, so ancestor and descendant percentages overlap.
- `storage.json` records before/after counts, cumulative wall time and logarithmic histograms for libc calls to fsync, fdatasync, syncfs, synchronous msync and positioned reads. Cached reads can appear here. Asynchronous writeback, page faults, direct syscalls and drive-internal behavior are outside the probe. Bucket zero is below 1 µs, bucket one below 2 µs, bucket two below 4 µs, and so on.
- `stages.json` records wall-clock intervals for journal operations in the traced Rust build. SEND and RECEIVE include the nested payload and record work. APPEND measures the writer's file write. DISPATCH_WAIT measures the time from entering Server::call until the writer takes up that operation. Parked long-poll handoffs and maintenance are excluded from that wait measurement. Overlapping stages and threads prevent summing wall times into a CPU percentage.
- `broker-cpu.txt` and the corresponding perf data contain sampled broker stacks if the kernel grants access. `perf.log` records profiler errors. The trace run enables the libc probe and Go CPU sampling on both brokers, and Rust scope timers only on Weeny. The separately measured untraced trials determine throughput.
- `http.json` in the split suite counts AWS protocol calls and accumulates RoundTrip time until response headers arrive. It includes queue creation and final canceled receives. Queue teardown occurs after the meter is saved. The measured jobs/s are computed from successful completions.

To reproduce the supplementary live native-symbol capture, pass `--stacks` to run.py on a host with perf installed. To regenerate the plot, run `python3 bench/profile/plot.py /tmp/wq-paired throughput.png` in an environment with Matplotlib.

All workloads retain publisher confirmation or durable send, manual consumer acknowledgement or durable SQS delete, and the normal journal lease semantics. The `pull10` arm receives up to ten messages, records arrival for the entire returned batch and sends individual deletes sequentially. The `workers10` arm batches the deletes as well.
