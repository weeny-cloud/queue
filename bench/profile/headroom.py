"""Matched client CPU, 96 outstanding publish jobs and 160 worker slots."""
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
