"""Paired release-build benchmark. See request-pass.yml for build commands."""
import sys
from run import BIN, CPUS, IMAGE, OUT, command, run, save

# label, jobs/s, batch size, timed seconds, client concurrency, body bytes
workloads = {
    "quiet": [("idle", 1, 1, 20, 1, 1024), ("light", 10, 1, 10, 1, 1024)],
    "load": [("single", 10000, 1, 5, 32, 1024), ("batch", 20000, 10, 5, 32, 1024),
             ("large", 500, 1, 5, 8, 65536)],
}
if __name__ == "__main__":
    command("docker", "pull", IMAGE["journal"])
    save(OUT/"environment.json", dict(cpu=command("lscpu"), assigned=CPUS,
         kernel=command("uname", "-a"), filesystem=command("findmnt", "-T", "/var/lib/docker"),
         image=command("docker", "inspect", "-f", "{{.Id}}", IMAGE["journal"]),
         baseline=command("git", "-C", "baseline", "rev-parse", "HEAD"),
         candidate=command("git", "rev-parse", "HEAD"),
         binaries=command("sha256sum", BIN/"baseline", BIN/"candidate")))
    for rep in range(1, 5):
        for label, rate, batch, seconds, workers, size in workloads[sys.argv[2]]:
            for variant in (("baseline", "candidate") if rep % 2 else ("candidate", "baseline")):
                run("journal", (label, rate, batch, 2, 2), rep, variant=variant,
                    seconds=seconds, concurrency=workers, size=size)
