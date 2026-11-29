"""Compute percentiles from raw per-message monotonic timestamps; no third-party dependencies."""
import csv, gzip, json, math, statistics, sys
from collections import defaultdict
from pathlib import Path

def percentile(values, p):
    return sorted(values)[math.ceil(p*len(values))-1]

def summarize(source):
    rows=[]
    with gzip.open(source,"rt") as stream:
        rows=[{key:int(value) for key,value in row.items()} for row in csv.DictReader(stream)]
    if any(row["confirm_ns"]<=0 or row["done_ns"]<=0 for row in rows):raise ValueError(f"incomplete run {source}")
    mode,rate,rep=source.name.split(".")[0].rsplit("-",2)
    result={"broker":mode,"rate":int(rate),"rep":int(rep),"samples":len(rows)}
    for row in rows:
        row["both_ns"]=max(row["confirm_ns"],row["delivery_ns"])
    for name,stop,start in [("confirmed_delivery","both_ns","scheduled_ns"),("send","confirm_ns","scheduled_ns"),("delivery","delivery_ns","scheduled_ns"),("dispatch_lag","start_ns","scheduled_ns"),("roundtrip","confirm_ns","start_ns"),("complete","done_ns","scheduled_ns")]:
        vals=[(r[stop]-r[start])/1e6 for r in rows]
        for p in [.5,.95,.99,.999]:result[f"{name}_p{p*100:g}_ms"]=round(percentile(vals,p),4)
    result["completed_per_second"]=round(len(rows)*1e9/(max(r["done_ns"] for r in rows)-min(r["scheduled_ns"] for r in rows)),2)
    mem=source.with_name(source.name.split(".")[0]+".memory")
    if mem.exists() and mem.read_text().strip():result["end_memory_bytes"]=int(mem.read_text())
    return result

def main():
    source=Path(sys.argv[1]);out=Path(sys.argv[2]);out.mkdir(exist_ok=True,parents=True)
    results=[summarize(f) for f in sorted(source.glob("*.csv.gz"))]
    (out/"runs.json").write_text(json.dumps(results,indent=2)+"\n")
    groups=defaultdict(list)
    for row in results:groups[(row["broker"],row["rate"])].append(row)
    with (out/"summary.csv").open("w") as f:
        w=csv.writer(f);w.writerow(["broker","jobs_per_s","runs","send_p99_ms","delivery_p99_ms","completed_per_s","end_memory_MiB"])
        for (broker,rate),rs in sorted(groups.items()):
            med=lambda k:statistics.median(r[k] for r in rs)
            w.writerow([broker,rate,len(rs),round(med("send_p99_ms"),3),round(med("delivery_p99_ms"),3),round(med("completed_per_second"),1),round(med("end_memory_bytes")/1048576,1) if all("end_memory_bytes" in r for r in rs) else ""])
    print((out/"summary.csv").read_text())
if __name__=="__main__":main()

