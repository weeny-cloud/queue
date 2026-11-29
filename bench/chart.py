"""Plot median p99 and the full run-to-run range from report.py output."""
import json, statistics, sys
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter, NullFormatter

data=json.loads(Path(sys.argv[1]).read_text())
labels={"sqlite":"Weeny · SQLite","segments":"Weeny · segments","rabbitmq":"RabbitMQ · classic","quorum":"RabbitMQ · quorum (1 node)","lavinmq":"LavinMQ"}
palette={"sqlite":"#155f50","segments":"#619281","rabbitmq":"#b5531f","quorum":"#8e622e","lavinmq":"#486a9b"}
plt.rcParams.update({"font.size":10,"svg.fonttype":"none","font.family":"DejaVu Sans"})
fig,axes=plt.subplots(1,2,figsize=(10.5,4.1),layout="constrained")
for ax,field,title in zip(axes,["send_p99_ms","delivery_p99_ms"],["Publisher confirmation","Delivery to a waiting worker"]):
    for index,(mode,name) in enumerate(labels.items()):
        for j,rate in enumerate([100,1000]):
            values=[r[field] for r in data if r["broker"]==mode and r["rate"]==rate]
            if not values:continue
            mid=statistics.median(values);y=index+(.13 if j else -.13)
            ax.errorbar(mid,y,xerr=[[mid-min(values)],[max(values)-mid]],color=palette[mode],marker="s" if j else "o",mfc=palette[mode] if j else "white",ms=6,capsize=2)
    ax.set(yticks=range(len(labels)),yticklabels=list(labels.values()),ylim=(len(labels)-.35,-.65),xscale="log",xlabel="p99 latency (milliseconds, log scale)",title=title)
    low,high=ax.get_xlim()
    ticks=[v for v in [1,2,5,10,20,50,100,200,500] if low <= v <= high]
    ax.set_xticks(ticks)
    ax.xaxis.set_minor_formatter(NullFormatter())
    ax.xaxis.set_major_formatter(FuncFormatter(lambda value,_:f"{value:g}"))
    ax.grid(axis="x",alpha=.2,which="both");ax.spines[["top","right","left"]].set_visible(False)
axes[0].plot([],[],"o",mfc="white",mec="#444",label="100 jobs/s")
axes[0].plot([],[],"s",color="#444",label="1,000 jobs/s")
axes[0].legend(loc="lower left",bbox_to_anchor=(-.02,-.36),frameon=False,ncol=2)
fig.suptitle("1 KiB jobs on Linux · median across five runs, whiskers show the range",fontsize=13)
fig.savefig(sys.argv[2],dpi=160)

