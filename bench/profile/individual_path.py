"""Compare individually signed requests with one physical core per role."""
from run import CPUS, OUT, command, run

READY = ["-ready-worker", "-consumers", "160"]
LEAN = ["-lean-publish", "-lean-worker"]


def pin_cores():
    cores = {}
    for row in command("lscpu", "-p=CPU,CORE,SOCKET").splitlines():
        if not row.startswith("#"):
            cpu, core, socket = map(int, row.split(","))
            if cpu in CPUS:
                cores.setdefault((socket, core), []).append(cpu)
    pairs = [cpus[:2] for cpus in cores.values() if len(cpus) >= 2]
    if len(pairs) < 2:
        raise RuntimeError("Use two cores with SMT")
    CPUS[:] = pairs[0] + pairs[1]


def trial(label, rep, args, *, seconds=12, rate=20000, binary="queue-bench", warmup=1, meter=False):
    if label == "amqp":
        run("lavinmq", (label, rate, 1, 2, 2), rep, seconds=seconds, warmup=warmup,
            concurrency=96, client_args=["-consumers", "16", "-receive-batch", "10"])
        return
    opts = [*READY, "-drain", "4m", *args]
    if meter:
        opts += ["-http-meter", OUT / f"candidate-{label}-{rep}" / "http.json"]
    run("journal", (label, rate, 1, 2, 2), rep, seconds=seconds, warmup=warmup,
        concurrency=1 if rate == 1 else 96, variant="candidate", client_binary=binary, client_args=opts)


def scheduling():
    profiles = [("stock", []), ("direct-worker", ["-lean-worker"]), ("direct-both", LEAN)]
    versions = [("lanes", "queue-bench-lanes"), ("pool", "queue-bench")]
    for rep in (1, 2):
        for profile, args in profiles:
            for version, binary in versions:
                trial(f"{profile}-{version}", rep, args, seconds=10, binary=binary, meter=True)
        profiles.reverse()
        versions.reverse()
    for version, binary in versions:
        trial(f"sparse-{version}", 1, [], rate=1, binary=binary, meter=True)


def experiment(suite):
    pin_cores()
    if suite == "worker-scheduling":
        scheduling()
        return
    cases = [("phased", ["-separate-phases"]), ("combined", [])]
    if suite != "phases":
        cases = [("stock", []), ("direct-worker", ["-lean-worker"]),
                 ("direct-send", ["-lean-publish"]), ("direct-both", LEAN), ("amqp", [])]
    if suite == "signed-client":
        cases.extend([("phased-stock", ["-separate-phases"]),
                      ("phased-direct", ["-separate-phases", *LEAN])])
    for rep in (1, 2):
        for label, args in cases:
            phased = "-separate-phases" in args
            if suite == "individual-final":
                trial(label, rep, args, seconds=30, warmup=3,
                      binary="queue-bench-lanes" if label in ("stock", "direct-send") else "queue-bench")
            else:
                trial(label, rep, args, seconds=6 if phased else 12, rate=40000 if phased else 20000)
        cases.reverse()
    if suite == "individual-final":
        trial("quiet-stock", 1, [], rate=1, seconds=24, binary="queue-bench-lanes", meter=True)
        trial("quiet-direct", 1, LEAN, rate=1, seconds=24, meter=True)
