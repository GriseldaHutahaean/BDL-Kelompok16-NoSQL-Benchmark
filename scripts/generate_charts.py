"""Create separate metric panels with mean ± sample SD. Missing data is not zero."""
import argparse
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from benchmark_config import ROOT, SCENARIOS, read_json, safe_id

LABEL = {"insert": "Insert/Bulk Load", "read": "Read by Key",
         "filter": "Query Filter", "update": "Update"}
FIGURE = {"insert": 6, "read": 9, "filter": 12, "update": 15}
COLORS = {"firestore": "#356CA5", "couchdb": "#30343A"}
PANELS = [
    ("throughput_ops_s", "Throughput (ops/detik)"),
    ("average_latency_ms", "Average latency (ms)"),
    ("p95_latency_ms", "P95 latency (ms)"),
    ("p99_latency_ms", "P99 latency (ms)"),
    ("memory_peak_mb", "Memori server puncak (MB)"),
]
STAGE_EXTRA = {"insert": [("bulk_insert_time_s","Bulk insert time (detik)"),
                           ("storage_total_mb","Storage total (MB)")],
               "update": [("storage_total_mb","Storage setelah update (MB)")]}
def make_charts(summary, out):
    out.mkdir(parents=True, exist_ok=False)
    rows = summary["summary"]
    databases = [r["database"] for r in summary["runs"]]
    indexed = {(r["scenario"],r["metric_key"],r["database"]): r for r in rows}
    pilot = summary["plan"]["pilot"]
    for stage in SCENARIOS:
        panels = PANELS + STAGE_EXTRA.get(stage, [])
        nrows = (len(panels)+1)//2
        fig, axes = plt.subplots(nrows, 2, figsize=(10, 3.0*nrows), squeeze=False)
        for ax, (key,title) in zip(axes.flat, panels):
            present = []
            missing = []
            for db in databases:
                r = indexed.get((stage,key,db))
                if r and r["mean"] is not None and r["sd_sample"] is not None:
                    present.append((db, r))
                else:
                    missing.append(db)
            if present:
                names = [x[0].capitalize() for x in present]
                values = [r["mean"] for _,r in present]
                errors = [r["sd_sample"] for _,r in present]
                bars = ax.bar(names, values, yerr=errors, capsize=5,
                              color=[COLORS[d] for d,_ in present], width=.5)
                top = max((v+e for v,e in zip(values, errors)), default=0)
                ax.set_ylim(0, max(1e-6, top*1.3))
                for b,v,e in zip(bars,values,errors):
                    ax.text(b.get_x()+b.get_width()/2, v+e+top*.04,
                            f"{v:.3g}", ha="center", fontsize=9)
            else:
                ax.text(.5,.52,"Tidak dapat diukur",transform=ax.transAxes,
                        ha="center",va="center")
                ax.set_xticks([])
                ax.set_yticks([])
            title2 = title
            if stage == "insert" and "latency" in key:
                title2 += " / batch"
            ax.set_title(title2,fontsize=10)
            if missing:
                ax.text(.98,.96,"NA: "+", ".join(missing),transform=ax.transAxes,
                        ha="right",va="top",fontsize=8)
            ax.spines["top"].set_visible(False)
            ax.spines["right"].set_visible(False)
            ax.grid(axis="y",alpha=.18)
            ax.set_axisbelow(True)
        for ax in list(axes.flat)[len(panels):]:
            ax.axis("off")
        mode_str = " / ".join(r["database"]+" "+r["mode"] for r in summary["runs"])
        title = f"{LABEL[stage]} — rata-rata ± SB sampel (n=3)"
        if pilot:
            title = "PILOT — " + title
        fig.suptitle(title,fontsize=13,fontweight="bold")
        fig.text(.5,.02,mode_str+"; NA tidak diplot. MB = 10^6 byte.",
                 ha="center",fontsize=9)
        fig.tight_layout(rect=(0,.05,1,.94))
        fig.savefig(out / f"gambar_{FIGURE[stage]}_{stage}.png",dpi=220,bbox_inches="tight")
        plt.close(fig)
    # Cross-operation throughput and latencies; per-batch insert explicitly labelled.
    for key,label in PANELS[:4]:
        fig,ax=plt.subplots(figsize=(9,4.8))
        width=.34 if len(databases)>1 else .5
        for j,db in enumerate(databases):
            xs=[]; ys=[]; es=[]
            for i,stage in enumerate(SCENARIOS):
                row=indexed.get((stage,key,db))
                if row and row["mean"] is not None and row["sd_sample"] is not None:
                    xs.append(i+(j-(len(databases)-1)/2)*width)
                    ys.append(row["mean"]); es.append(row["sd_sample"])
            if xs:
                ax.bar(xs,ys,yerr=es,capsize=4,width=width,color=COLORS[db],label=db.capitalize())
        xlabels=[LABEL[s]+("\n(per batch)" if s=="insert" and "latency" in key else "")
                 for s in SCENARIOS]
        ax.set_xticks(range(4),xlabels)
        ax.set_ylabel(label)
        ax.set_title(("PILOT — " if pilot else "")+label+" (mean ± SB)")
        ax.legend(); ax.grid(axis="y",alpha=.2); ax.set_axisbelow(True)
        fig.tight_layout()
        fig.savefig(out / f"lintas_operasi_{key}.png",dpi=220)
        plt.close(fig)
    print("CHARTS COMPLETE:",out)

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--analysis", required=True)
    args=p.parse_args()
    key=safe_id(args.analysis)
    make_charts(read_json(ROOT / "results/comparison" / key / "summary.json"),
                ROOT / "figures" / key)

if __name__=="__main__":
    main()
