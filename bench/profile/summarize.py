"""Combine completed paired/split artifacts into one reviewable JSON file."""
import json
import math
import sys
from pathlib import Path


def load(path):
    return json.loads(path.read_text())


def delta_metrics(path):
    data = load(path)
    out = {}
    for name, last in data["after"].items():
        first = data["before"][name]
        n = last["calls"] - first["calls"]
        ns = last["ns"] - first["ns"]
        if not n:
            continue
        hist = [a-b for a,b in zip(last["buckets"],first["buckets"],strict=True)]
        assert sum(hist) == n, (name,n,hist)
        assert last.get("errors",0) == first.get("errors",0), name
        def upper(q):
            cumulative = 0
            for i, count in enumerate(hist):
                cumulative += count
                if cumulative >= math.ceil(n*q): return 2**i
        out[name] = {"calls":n, "seconds":round(ns/1e9,6),
                     "mean_us":round(ns/n/1000,3),"p50_below_us":upper(.5),"p99_below_us":upper(.99)}
    return out


def summarize(paired, split, workers):
    result = dict(hosts={}, runs=[])
    for suite, folder in [("paired",paired),("split",split),("workers",workers)]:
        result["hosts"][suite] = load(folder/"environment.json")
        for file in sorted(folder.glob("*/result.json")):
            row = load(file)
            directory = file.parent
            res = load(directory/"resources.json")
            row["suite"]=suite
            row["thread_cpu_us_job"] = {k:round((v-res["before"]["threads"].get(k,0))/
                    res["hz"]*1e6/row["total_jobs"],3) for k,v in res["after"]["threads"].items()}
            for metric, filename in [("io","storage.json"),("stages","stages.json")]:
                if (directory/filename).exists(): row[metric]=delta_metrics(directory/filename)
            if (directory/"http.json").exists(): row["http"]=load(directory/"http.json")
            result["runs"].append(row)
    return result


if __name__ == "__main__":
    paired, split, workers, dest = map(Path, sys.argv[1:])
    result = summarize(paired, split, workers)
    assert sum(r["suite"]=="paired" for r in result["runs"]) == 36
    assert sum(r["suite"]=="split" for r in result["runs"]) == 15
    assert sum(r["suite"]=="workers" for r in result["runs"]) == 24
    dest.write_text(json.dumps(result,indent=2)+"\n")
