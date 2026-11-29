"""Compare three Linux durability primitives on fresh disposable files."""
import csv
import mmap
import os
import sys
import tempfile
import time
from pathlib import Path

modes = ("append", "presized", "mapped")
samples = 2048
segment_size = 8 * 1024 * 1024


def trial(directory, mode, count):
    payload = os.urandom(1024) * count
    with tempfile.TemporaryFile(dir=directory) as file:
        fd = file.fileno()
        if mode != "append":
            os.ftruncate(fd, segment_size)
        mapping = None
        if mode == "mapped":
            mapping = mmap.mmap(fd, segment_size)
            mapping.madvise(mmap.MADV_RANDOM)
        os.fsync(fd)
        try:
            for i in range(samples // count):
                off = i * len(payload)
                start = time.perf_counter_ns()
                if mapping is None:
                    if os.pwrite(fd, payload, off) != len(payload):
                        raise OSError("short probe write")
                    os.fdatasync(fd)
                else:
                    mapping[off:off + len(payload)] = payload
                    mapping.flush(0, off + len(payload))
                yield time.perf_counter_ns() - start
        finally:
            if mapping is not None:
                mapping.close()


def main():
    out = Path(sys.argv[1])
    out.mkdir(parents=True, exist_ok=True)
    with (out / "sync-methods.csv").open("w") as dest:
        rows = csv.writer(dest)
        rows.writerow(("mode", "jobs_per_barrier", "rep", "elapsed_ns"))
        for rep in range(6):
            for count in (1, 16):
                for index in range(len(modes)):
                    mode = modes[(index + rep) % len(modes)]
                    rows.writerows((mode, count, rep + 1, elapsed)
                                   for elapsed in trial(out, mode, count))


if __name__ == "__main__":
    main()
