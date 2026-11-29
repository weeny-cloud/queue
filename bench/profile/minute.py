"""Reconcile a 10,000 jobs/s, 60-second cohort after five seconds of warmup."""
import csv
import gzip
import json
import math
import sys
from array import array
from pathlib import Path

RATE = 10_000
SECONDS = 60
WARMUP = 5
NS = 10**9
FIELDS = ("id", "scheduled_ns", "start_ns", "confirm_ns", "delivery_ns", "done_ns")


def summarize(path):
    totals = [[0] * SECONDS for _ in range(5)]
    seen = bytearray(RATE * SECONDS)
    latency = array("q")
    last_done = 0
    last_confirm = 0
    with gzip.open(path, "rt") as f:
        for row in csv.DictReader(f):
            job, scheduled, start, confirm, delivered, done = (int(row[k]) for k in FIELDS)
            index = job - WARMUP * RATE
            if not 0 <= index < len(seen) or seen[index]:
                raise ValueError(f"Invalid or duplicate workload ID {job}")
            if not (scheduled == job * NS // RATE and confirm >= start >= scheduled
                    and done >= delivered >= start):
                raise ValueError(f"Incomplete timing for job {job}")
            seen[index] = 1
            latency.append(delivered - scheduled)
            last_done = max(last_done, done)
            last_confirm = max(last_confirm, confirm)
            for bins, timestamp in zip(totals, (start, confirm, delivered, done, max(confirm, done))):
                second = (timestamp - WARMUP * NS) // NS
                if second < SECONDS:
                    bins[second] += 1
    if not all(seen):
        raise ValueError("Missing measured jobs")
    counts = [0] * 5
    timeline = []
    for second in range(SECONDS):
        counts = [prior + bins[second] for prior, bins in zip(counts, totals)]
        offered = (second + 1) * RATE
        issued, confirmed, delivered, completed, both = counts
        timeline.append(dict(
            second=second + 1, offered=offered, issued=issued, confirmed=confirmed,
            delivered=delivered, completed=completed, confirmed_and_completed=both, awaiting_issue=offered - issued,
            issued_awaiting_delivery=issued - delivered, awaiting_completion=offered - completed,
        ))
    with Path(path).with_name("timeline.csv").open("w", newline="") as f:
        writer = csv.DictWriter(f, timeline[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(timeline)
    duration = last_done / NS - WARMUP
    return dict(
        measured=len(latency), completed_s=len(latency) / duration,
        delivery_p99_ms=sorted(latency)[math.ceil(.99 * len(latency)) - 1] / 1e6,
        drain_s=max(0, duration - SECONDS),
        confirmed_and_completed_s=len(latency) / (max(last_done, last_confirm) / NS - WARMUP),
        at_minute=timeline[-1],
    )


if __name__ == "__main__":
    print(json.dumps(summarize(sys.argv[1]), indent=2))
