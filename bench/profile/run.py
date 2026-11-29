"""Run matched broker/client measurements on a disposable four-vCPU Linux host."""
import csv
import gzip
import json
import math
import os
import shutil
import signal
import socket
import struct
import subprocess
import sys
import time
import uuid
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
BIN = ROOT / "target"
OUT = Path(sys.argv[1]).resolve()
OUT.mkdir(parents=True, exist_ok=True)
CPUS = sorted(os.sched_getaffinity(0))
if len(CPUS) < 4:
    raise SystemExit("Use a Linux host with at least four vCPUs")
IMAGE = {"journal": "ubuntu:24.04", "lavinmq": "cloudamqp/lavinmq:2.11.2"}
# name, offered jobs/s, client batch/window, number of client CPUs, number of broker CPUs
CASES = [("low", 1000, 1, 2, 2), ("single", 10000, 1, 2, 2),
         ("client1", 10000, 1, 1, 2), ("broker1", 10000, 1, 2, 1),
         ("batch", 10000, 10, 2, 2), ("trace", 10000, 1, 2, 2)]
SPLIT = "--split-batches" in sys.argv[2:]
WORKERS = "--workers" in sys.argv[2:]
STACKS = "--stacks" in sys.argv[2:]
POOL_CASES = [(name, 10000, 1, 2, 2) for name in ("p32w32","p32w64","p32w128","p64w32")]
SPLIT_CASES = [("single", 10000, 1, 2, 2), ("publish10", 10000, 10, 2, 2),
               ("workers10", 10000, 1, 2, 2), ("pull10", 10000, 1, 2, 2),
               ("batch", 10000, 10, 2, 2)]
PERF = os.environ.get("BENCH_PERF", "perf")


def command(*args):
    return subprocess.check_output([str(a) for a in args], text=True).strip()


def save(path, obj):
    path.write_text(json.dumps(obj, indent=2) + "\n")


def snapshot(pid):
    proc = Path("/proc") / str(pid)
    group = Path("/sys/fs/cgroup") / (proc / "cgroup").read_text().strip().split("::")[1].lstrip("/")
    cpu = {k: int(v) for k, v in (line.split() for line in (group / "cpu.stat").read_text().splitlines())}
    threads = Counter()
    for t in (proc / "task").iterdir():
        try:
            stat = (t / "stat").read_text().rsplit(")", 1)[1].split()
            threads[(t / "comm").read_text().strip()] += int(stat[11]) + int(stat[12])
        except FileNotFoundError:
            pass
    net = next(line for line in (proc / "net/dev").read_text().splitlines() if "eth0:" in line)
    net = net.split(":")[1].split()
    return dict(cpu=cpu, threads=dict(threads), net_rx=int(net[0]), net_tx=int(net[8]),
                memory=int((group / "memory.current").read_text()), io=(group / "io.stat").read_text())


def io_stats(path):
    contents = path.read_bytes()
    names = ["fsync", "fdatasync", "syncfs", "msync_sync", "pread", "pread64"]
    return {name: dict(calls=row[0], ns=row[1], errors=row[2], buckets=list(row[3:]))
            for name, row in zip(names, struct.iter_unpack("=35Q", contents), strict=True)}


def summarize_samples(path, expected):
    with path.open() as f:
        rows = [{k: int(v) for k, v in row.items()} for row in csv.DictReader(f)]
    assert len(rows) == expected and len({r["id"] for r in rows}) == expected
    assert all(r["done_ns"] >= r["delivery_ns"] > 0 and r["confirm_ns"] >= r["start_ns"] for r in rows)
    t0 = rows[0]["scheduled_ns"]
    last_send = max(r["confirm_ns"] for r in rows)
    last_done = max(r["done_ns"] for r in rows)
    stats = dict(samples=len(rows), completed_s=len(rows)*1e9/(last_done-t0),
                 last_confirm_s=(last_send-t0)/1e9, last_done_s=(last_done-t0)/1e9,
                 remaining_after_last_confirm=sum(r["delivery_ns"] > last_send for r in rows))
    for label, end, begin in [("issue_lag", "start_ns", "scheduled_ns"),
                              ("publisher_rtt", "confirm_ns", "start_ns"),
                              ("delivery", "delivery_ns", "scheduled_ns"),
                              ("worker_ack", "done_ns", "delivery_ns")]:
        samples = sorted((r[end] - r[begin])/1e6 for r in rows)
        for q in (50, 99):
            stats[f"{label}_p{q}_ms"] = samples[math.ceil(len(samples)*q/100)-1]
    with path.open("rb") as src, gzip.open(str(path)+".gz", "wb", compresslevel=1) as dst:
        shutil.copyfileobj(src, dst)
    path.unlink()
    return stats


def dump_stages(name, prior_reports=0):
    command("docker", "kill", "--signal=USR1", name)
    for _ in range(40):
        log = subprocess.run(["docker", "logs", name], capture_output=True, text=True, check=True)
        lines = [s.removeprefix("WQ_PROFILE ") for s in (log.stdout+log.stderr).splitlines()
                 if s.startswith("WQ_PROFILE ")]
        if len(lines) > prior_reports:
            return json.loads(lines[-1]), len(lines)
        time.sleep(.025)
    raise RuntimeError("broker did not return scope timings")


def start_perf(pid, folder):
    try:
        err = (folder / "perf.log").open("w")
        proc = subprocess.Popen([PERF, "record", "-q", "-e", "cpu-clock", "-F", "97",
                                 "--call-graph", "fp", "-p", str(pid), "-o", folder/"broker.perf.data"],
                                stderr=err, stdout=err)
        err.close()
        time.sleep(.2)
        return proc
    except FileNotFoundError:
        (folder/"perf.log").write_text("perf unavailable")
        return None


def stop_perf(proc, pid, folder):
    if proc is None:
        return
    if proc.poll() is None:
        proc.send_signal(signal.SIGINT)
    proc.wait()
    data = folder/"broker.perf.data"
    # SIGINT can produce a signal exit status after perf has flushed valid samples.
    if data.exists() and data.stat().st_size:
        for args, filename in [(["--no-children"],"broker-cpu.txt"),
                               (["--children"],"broker-inclusive.txt")]:
            with (folder/filename).open("w") as output:
                subprocess.run([PERF,"report","--stdio","--sort","dso,symbol","--percent-limit","0.5",
                                *args,"-g","none","--symfs",f"/proc/{pid}/root","-i",data],
                               stdout=output, stderr=subprocess.STDOUT, check=True)


def run(mode, case, rep, *, variant=None, seconds=5, concurrency=None, size=1024, client_args=(), client_binary="queue-bench", warmup=1):
    label, rate, batch, clients, servers = case
    traced = label == "trace"
    folder = OUT / f"{variant or mode}-{label}-{rep}"
    folder.mkdir()
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    name = "wq-profile-" + uuid.uuid4().hex[:12]
    broker_cpus = ",".join(map(str, CPUS[:servers]))
    client_cpus = ",".join(map(str, CPUS[2:2+clients]))
    flags = ["--name", name, "--cpuset-cpus", broker_cpus, "--memory", "1g", "--memory-swap", "1g",
             "-p", f"127.0.0.1:{port}:"+("9324" if mode=="journal" else "5672")]
    if traced:
        flags += ["-v", f"{BIN}/io.so:/meter/io.so:ro", "-v", f"{folder}:/trace",
                  "-e", "LD_PRELOAD=/meter/io.so", "-e", "BENCH_IO_FILE=/trace/io.bin"]
    if mode == "journal":
        url = f"http://127.0.0.1:{port}"
        binary = BIN / (variant or ("queue-traced" if traced else "queue-plain"))
        flags += ["-v", f"{binary}:/usr/local/bin/wq:ro",
                  "-v", "/data", "-e", "WEENY_QUEUE_ACCESS_KEY=bench", "-e", "WEENY_QUEUE_SECRET_KEY=bench-secret"]
        entry = ["wq", "serve", "--data-dir", "/data", "--listen", "0.0.0.0:9324", "--public-url", url]
    else:
        url, entry = f"amqp://guest:guest@127.0.0.1:{port}/", []
    bench = ["taskset","-c",client_cpus, BIN/client_binary, "-broker","sqs" if mode=="journal" else "amqp",
             "-endpoint",url]
    env = dict(os.environ, GOMAXPROCS=str(clients), NO_PROXY="127.0.0.1")
    command("docker", "run", "-d", *flags, IMAGE[mode], *entry)
    perf = None
    try:
        for _ in range(40):
            smoke = subprocess.run([*bench, "-rate","2","-concurrency","1","-seconds","1","-warmup","0",
                                    "-output",folder/"smoke.csv"], env=env, capture_output=True)
            if smoke.returncode == 0:
                break
            time.sleep(.15)
        else:
            raise RuntimeError(smoke.stderr.decode()+command("docker","logs",name))
        pid = int(command("docker", "inspect", "-f", "{{.State.Pid}}", name))
        if traced:
            before_io = io_stats(folder/"io.bin")
            if mode == "journal":
                before_stages, before_reports = dump_stages(name)
            perf = start_perf(pid, folder)
        a = snapshot(pid)
        extra = ["-size",str(size)]
        if concurrency is not None:
            extra += ["-concurrency",str(concurrency)]
        if WORKERS:
            pubs, subs = label[1:].split("w")
            extra = ["-concurrency",pubs,"-consumers",subs]
            if mode == "journal":
                extra += ["-http-meter",folder/"http.json"]
        if SPLIT:
            recv = 10 if label in {"workers10","pull10","batch"} else 1
            extra = ["-receive-batch", str(recv), "-http-meter", folder/"http.json"]
            if label == "pull10":
                extra.append("-individual-deletes")
        with (folder/"client.log").open("w") as log:
            subprocess.run(["/usr/bin/time","-f","%U %S","-o",folder/"client-cpu.txt",*bench,"-rate",str(rate),
                            "-batch-size",str(batch),*extra,*client_args,"-warmup",str(warmup),"-seconds",str(seconds),"-output",folder/"samples.csv",
                            *(["-cpu-profile",folder/"client.pprof"] if traced else [])],
                           env=env, check=True, stdout=log, stderr=subprocess.STDOUT)
        b = snapshot(pid)
        assert "duplicate_deliveries=0 errors=0" in (folder/"client.log").read_text()
        if traced:
            after_io = io_stats(folder/"io.bin")
            save(folder/"storage.json", {"before":before_io,"after":after_io})
            if mode == "journal":
                after_stages, _ = dump_stages(name, before_reports)
                save(folder/"stages.json", {"before":before_stages,"after":after_stages})
            stop_perf(perf,pid,folder)
            perf = None
            for top in ("flat", "cum"):
                (folder/f"client-{top}.txt").write_text(command("go","tool","pprof","-top",
                     *(["-cum"] if top == "cum" else []),"-nodecount=55",BIN/"queue-bench",folder/"client.pprof")+"\n")
        attempts=rate*(seconds+warmup)
        cpu=[float(v) for v in (folder/"client-cpu.txt").read_text().split()]
        stats = summarize_samples(folder/"samples.csv", rate*seconds)
        stats.update(mode=mode, case=label, rep=rep, rate=rate, batch=batch, broker_cpus=broker_cpus,
                     client_cpus=client_cpus, total_jobs=attempts,
                     broker_cpu_us_job=(b["cpu"]["usage_usec"]-a["cpu"]["usage_usec"])/attempts,
                     client_cpu_us_job=sum(cpu)*1e6/attempts,
                     network_bytes_job=(b["net_tx"]+b["net_rx"]-a["net_tx"]-a["net_rx"])/attempts)
        save(folder/"resources.json",dict(before=a,after=b,hz=os.sysconf("SC_CLK_TCK")))
        save(folder/"result.json",stats)
        print(json.dumps(stats, separators=(",",":")),flush=True)
    finally:
        if perf is not None and perf.poll() is None:
            perf.send_signal(signal.SIGINT)
            perf.wait()
        subprocess.run(["docker","rm","-fv",name],stdout=subprocess.DEVNULL,check=True)


if __name__ == "__main__":
    for img in IMAGE.values():
        command("docker","pull",img)
    save(OUT/"environment.json", dict(cpu=command("lscpu"), topology=command("lscpu","-e=CPU,CORE,SOCKET"), filesystem=command("findmnt","-T","/var/lib/docker"),
         kernel=command("uname","-a"), commit=command("git","rev-parse","HEAD"), assigned=CPUS,
         images={k:command("docker","inspect","-f","{{.Id}}",v) for k,v in IMAGE.items()}))
    for rep in range(1, 2 if STACKS else 4):
        cases = [CASES[-1]] if STACKS else SPLIT_CASES if SPLIT else POOL_CASES if WORKERS else CASES
        for case in cases if rep % 2 else reversed(cases):
            for mode in (("journal",) if SPLIT else ("journal","lavinmq") if rep%2 else ("lavinmq","journal")):
                run(mode,case,rep)
