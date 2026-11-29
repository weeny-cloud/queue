"""Matched client CPU, 96 outstanding publish jobs and 160 worker slots."""
import sys

from run import BIN, CPUS, IMAGE, OUT, command, run, save


def main():
    for img in IMAGE.values():
        command("docker", "pull", img)
    save(OUT / "environment.json", dict(
        cpu=command("lscpu"), topology=command("lscpu", "-e=CPU,CORE,SOCKET"),
        assigned=CPUS, kernel=command("uname", "-a"),
        filesystem=command("findmnt", "-T", "/var/lib/docker"),
        commit=command("git", "rev-parse", "HEAD"),
        binaries=command("sha256sum", BIN / "candidate", BIN / "queue-bench"),
        images={k: command("docker", "inspect", "-f", "{{.Id}}", v) for k, v in IMAGE.items()},
    ))
    if sys.argv[2:] in (["phases"], ["signed-client"], ["worker-scheduling"]):
        # Use one full physical core per role even when SMT siblings have
        # nonconsecutive CPU numbers on the runner.
        topology = command("lscpu", "-p=CPU,CORE,SOCKET")
        cores = {}
        for row in topology.splitlines():
            if not row.startswith("#"):
                cpu, core, socket = map(int, row.split(","))
                if cpu in CPUS:
                    cores.setdefault((socket, core), []).append(cpu)
        pairs = [cpus[:2] for cpus in cores.values() if len(cpus) >= 2]
        if len(pairs) < 2:
            raise RuntimeError("The phase experiment requires two cores with SMT")
        CPUS[:] = pairs[0] + pairs[1]
        if sys.argv[2:] == ["worker-scheduling"]:
            profiles = [("stock", []), ("direct-worker", ["-lean-worker"]),
                        ("direct-both", ["-lean-worker", "-lean-publish"])]
            versions = [("lanes", "queue-bench-lanes"), ("pool", "queue-bench")]
            for rep in (1, 2):
                for profile, args in profiles:
                    for version, executable in versions:
                        label = profile + "-" + version
                        meter = OUT / f"candidate-{label}-{rep}" / "http.json"
                        run("journal", (label, 20000, 1, 2, 2), rep, seconds=10,
                            concurrency=96, variant="candidate", client_binary=executable,
                            client_args=["-ready-worker", "-consumers", "160", "-http-meter", meter, *args])
                profiles.reverse()
                versions.reverse()
            for version, executable in versions:
                label = "sparse-" + version
                run("journal", (label, 1, 1, 2, 2), 1, seconds=12, concurrency=1,
                    variant="candidate", client_binary=executable, client_args=[
                        "-ready-worker", "-consumers", "160", "-http-meter",
                        OUT / f"candidate-{label}-1" / "http.json"])
            return
        cases = [("phased", 40000, 6, ["-separate-phases"]),
                 ("combined", 20000, 12, [])]
        if sys.argv[2:] == ["signed-client"]:
            cases = [
                ("stock", 20000, 12, []),
                ("direct-worker", 20000, 12, ["-lean-worker"]),
                ("direct-send", 20000, 12, ["-lean-publish"]),
                ("direct-both", 20000, 12, ["-lean-publish", "-lean-worker"]),
                ("phased-stock", 40000, 6, ["-separate-phases"]),
                ("phased-direct", 40000, 6, ["-separate-phases", "-lean-publish", "-lean-worker"]),
                ("amqp", 20000, 12, []),
            ]
        for rep in (1, 2):
            for label, rate, seconds, args in cases:
                if label == "amqp":
                    run("lavinmq", (label, rate, 1, 2, 2), rep, seconds=seconds,
                        concurrency=96, client_args=["-consumers", "16", "-receive-batch", "10"])
                    continue
                run("journal", (label, rate, 1, 2, 2), rep, seconds=seconds,
                    concurrency=96, variant="candidate",
                    client_args=["-ready-worker", "-consumers", "160", *args])
            cases.reverse()
        return
    if sys.argv[2:] == ["worker-probe"]:
        # First two use the same SQS broker, 12 publishers of eight and 16
        # polling lanes. The cohort client has an immediate no-op handler.
        profiles = [
            ("go-worker", "journal", ["-ready-worker", "-consumers", "160"]),
            ("cohort", "journal", ["-consumers", "16", "-receive-batch", "10"]),
            ("prefetch", "lavinmq", ["-consumers", "16", "-receive-batch", "10"]),
        ]
        for rep in (1, 2):
            for label, mode, args in profiles:
                run(mode, (label, 20000, 8, 2, 2), rep, seconds=30,
                    concurrency=12, client_args=args,
                    variant="candidate" if mode == "journal" else None)
            profiles.reverse()
        return

    cases = [("individual-10k", 10000, 1), ("individual-20k", 20000, 1),
             ("publish8-20k", 20000, 8)]
    modes = ["journal", "lavinmq"]
    for rep in (1, 2):
        for label, rate, batch in cases:
            for mode in modes:
                # Sixteen AMQP streams with prefetch ten match the Go worker's
                # sixteen polling lanes, each with ten reserved slots.
                client = (["-ready-worker", "-consumers", "160"] if mode == "journal"
                          else ["-consumers", "16", "-receive-batch", "10"])
                run(mode, (label, rate, batch, 2, 2), rep, seconds=30,
                    concurrency=96 // batch, client_args=client,
                    variant="candidate" if mode == "journal" else None)
        modes.reverse()
        cases.reverse()


if __name__ == "__main__":
    main()
