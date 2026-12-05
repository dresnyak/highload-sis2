import csv, os, sys
from collections import defaultdict
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

PANELS = [
    ("rps", "RPS (API)", 1),
    ("p99_http", "p99 REST, ms", 1000),
    ("replicas", "task-service pods", 1),
    ("cpu_by_pod", "CPU by pod, cores", 1),
    ("outbox_rows", "outbox rows", 1),
    ("event_latency_p99", "event e2e p99, s", 1),
    ("consumer_lag", "consumer lag", 1),
    ("errors_5xx", "5xx per second", 1),
]

def load(path):
    series = defaultdict(list)
    if not os.path.exists(path):
        return series
    with open(path) as f:
        for row in csv.DictReader(f):
            try:
                series[row["series"]].append((float(row["timestamp"]), float(row["value"])))
            except ValueError:
                pass
    return series

def main():
    mdir, out = sys.argv[1], sys.argv[2]
    fig, axes = plt.subplots(len(PANELS), 1, figsize=(11, 2.2 * len(PANELS)), sharex=True)
    t0 = None
    for ax, (name, title, scale) in zip(axes, PANELS):
        data = load(os.path.join(mdir, name + ".csv"))
        for label, pts in sorted(data.items()):
            if not pts:
                continue
            t0 = t0 or pts[0][0]
            xs = [(t - t0) / 60 for t, _ in pts]
            ys = [v * scale for _, v in pts]
            ax.plot(xs, ys, label=label if len(data) > 1 else None, linewidth=1)
        if name == "p99_http":
            ax.axhline(100, color="red", linestyle="--", linewidth=0.8)
        ax.set_ylabel(title, fontsize=8)
        ax.grid(alpha=0.3)
        if len(data) > 1 and len(data) <= 10:
            ax.legend(fontsize=6, loc="upper right")
    axes[-1].set_xlabel("minutes since start")
    fig.tight_layout()
    path = os.path.join(out, "overview.png")
    fig.savefig(path, dpi=110)
    print("wrote", path)

if __name__ == "__main__":
    main()
