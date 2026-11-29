"""Sample a Linux cgroup's CPU and live thread counters until the service exits."""
import json
import os
import sys
import time
from collections import Counter
from pathlib import Path


def snapshot(group, start):
    rows = (line.split() for line in (group / "cpu.stat").read_text().splitlines())
    threads = Counter()
    for pid in (group / "cgroup.procs").read_text().split():
        for task in (Path("/proc") / pid / "task").glob("*"):
            try:
                stat = (task / "stat").read_text().rsplit(")", 1)[1].split()
                name = (task / "comm").read_text().strip()
            except FileNotFoundError:
                continue
            threads[name] += int(stat[11]) + int(stat[12])
    host = list(map(int, Path("/proc/stat").read_text().splitlines()[0].split()[1:9]))
    return dict(seconds=time.monotonic() - start, cpu={k: int(v) for k, v in rows},
                thread_ticks=threads, hz=os.sysconf("SC_CLK_TCK"), host_ticks=host)


if __name__ == "__main__":
    group = Path(sys.argv[1])
    start = time.monotonic()
    while group.exists():
        try:
            sample = snapshot(group, start)
        except FileNotFoundError:
            if group.exists():
                raise
            break
        print(json.dumps(sample), flush=True)
        time.sleep(2)
