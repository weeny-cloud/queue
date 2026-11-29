"""Plot scaling and a representative backlog from the paired profile artifact."""
import csv
import gzip
import json
import statistics
import sys
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

root, output = map(Path, sys.argv[1:])
runs = [json.loads(p.read_text()) for p in root.glob("*/result.json")]
fig, axes = plt.subplots(1, 2, figsize=(12, 4.5), layout="constrained")
left, right = axes
colors = {"journal":"#17665e", "lavinmq":"#93602b"}
labels = {"journal":"Weeny journal", "lavinmq":"LavinMQ"}
cases = [("single","2 client / 2 broker"), ("client1","1 client / 2 broker"), ("broker1","2 client / 1 broker")]
for mode, offset in (("journal",-.13),("lavinmq",.13)):
    for i, (case, _) in enumerate(cases):
        rates = [r["completed_s"] for r in runs if r["case"] == case and r["mode"] == mode]
        mid = statistics.median(rates)
        left.errorbar(mid, -i-offset, xerr=[[mid-min(rates)],[max(rates)-mid]],
                      fmt="o", capsize=4, color=colors[mode],label=labels[mode] if i==0 else None)
left.set_yticks([0,-1,-2], [label for _,label in cases])
left.set_ylim(-2.5,.5)
left.set_xlim(0,10500)
left.set_xlabel("Completed jobs/s, including drain")
left.set_title("Individual jobs at 10,000/s offered",loc="left")
left.legend(frameon=False,loc="lower left",bbox_to_anchor=(0,-.37),ncol=2)
left.xaxis.set_major_formatter(FuncFormatter(lambda v,_:f"{v/1000:g}k"))
group = sorted((r for r in runs if r["case"]=="single" and r["mode"]=="journal"),
               key=lambda r:r["completed_s"])
trial = group[len(group)//2]
with gzip.open(root/f"journal-single-{trial['rep']}"/"samples.csv.gz","rt") as src:
    rows = list(csv.DictReader(src))
start = int(rows[0]["scheduled_ns"])
for field,label,color,style in [("scheduled_ns","Scheduled","#667085","--"),
                                ("confirm_ns","Send confirmed","#a85f22","-"),
                                ("delivery_ns","Delivered","#17665e","-")]:
    times=sorted((int(r[field])-start)/1e9 for r in rows)
    indexes = sorted({*range(0,len(times),max(1,len(times)//300)),len(times)-1})
    right.plot([times[i] for i in indexes],[i+1 for i in indexes],label=label,color=color,ls=style,lw=2.2)
right.set_title("Where the Weeny backlog forms",loc="left")
right.set_xlabel("Seconds since first measured job was due")
right.set_ylabel("Measured jobs")
right.yaxis.set_major_formatter(FuncFormatter(lambda v,_:f"{v/1000:g}k"))
right.legend(loc="lower left",bbox_to_anchor=(0,-.37),ncol=3,frameon=False,fontsize=9)
for ax in axes:
    ax.spines[["top","right"]].set_visible(False)
    ax.grid(axis="x",alpha=.18)
fig.savefig(output,dpi=150,bbox_inches="tight")
