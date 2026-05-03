#!/usr/bin/env python3
"""Generate the 4 required charts for hw5 sharding report."""
import os
import sys
import pandas as pd
import matplotlib.pyplot as plt

ROOT = os.path.dirname(os.path.abspath(__file__))
CSV = os.path.join(ROOT, "results.csv")
OUT_DIR = os.path.join(ROOT, "charts")
os.makedirs(OUT_DIR, exist_ok=True)

if not os.path.exists(CSV):
    sys.exit(f"missing {CSV}; run the benchmark first")

df = pd.read_csv(CSV)
df["strategy"] = df["strategy"].str.replace("_", " ").str.title()


def chart_throughput():
    sub = df[df["part"] == "A"].copy()
    sub["putRatio"] = sub["workload"].str.extract(r"putRatio=(\d\.\d)").astype(float)
    pivot = sub.pivot_table(
        index="strategy", columns="putRatio", values="opsPerSecond", aggfunc="mean"
    )
    ax = pivot.plot(kind="bar", figsize=(8, 5), color=["#3b82f6", "#22c55e"])
    ax.set_title("Throughput by Strategy (5 nodes, 10K keys, 16 threads)")
    ax.set_ylabel("ops / sec")
    ax.set_xlabel("strategy")
    ax.legend(title="putRatio")
    plt.xticks(rotation=15)
    plt.tight_layout()
    out = os.path.join(OUT_DIR, "throughput.png")
    plt.savefig(out, dpi=120)
    plt.close()
    print("wrote", out)


def chart_migration_pct():
    sub = df[df["part"] == "B"].copy()
    sub["scenario"] = sub["workload"].str.extract(r"^(addNode|removeNode)")
    pivot = sub.pivot_table(
        index="strategy", columns="scenario", values="migrationPct", aggfunc="mean"
    )
    ax = pivot.plot(kind="bar", figsize=(8, 5), color=["#ef4444", "#0ea5e9"])
    ax.set_title("Avg keys migrated when topology changes (4↔5 nodes, 10K keys)")
    ax.set_ylabel("migrated keys (%)")
    ax.set_xlabel("strategy")
    ax.legend(title="event")
    for p in ax.patches:
        h = p.get_height()
        ax.annotate(f"{h:.1f}%", (p.get_x() + p.get_width() / 2, h),
                    ha="center", va="bottom", fontsize=8)
    plt.xticks(rotation=15)
    plt.tight_layout()
    out = os.path.join(OUT_DIR, "migration_pct.png")
    plt.savefig(out, dpi=120)
    plt.close()
    print("wrote", out)


def chart_uniformity_vnodes():
    sub = df[df["part"] == "C"].copy()
    sub["vnodes"] = sub["workload"].str.extract(r"vnodes=(\d+)").astype(int)
    sub = sub.sort_values("vnodes")
    fig, ax = plt.subplots(figsize=(8, 5))
    ax.plot(sub["vnodes"], sub["maxOverAvg"], marker="o", color="#9333ea", label="max/avg")
    ax2 = ax.twinx()
    ax2.plot(sub["vnodes"], sub["stddevOverMean"], marker="s", color="#f59e0b", label="stddev/mean")
    ax.set_xscale("log")
    ax.set_title("Consistent hashing — uniformity vs number of vnodes")
    ax.set_xlabel("vnodes per physical node (log)")
    ax.set_ylabel("max/avg", color="#9333ea")
    ax2.set_ylabel("stddev/mean", color="#f59e0b")
    ax.grid(True, which="both", alpha=0.3)
    fig.legend(loc="upper right", bbox_to_anchor=(0.9, 0.85))
    plt.tight_layout()
    out = os.path.join(OUT_DIR, "uniformity_vnodes.png")
    plt.savefig(out, dpi=120)
    plt.close()
    print("wrote", out)


def chart_latency_p95():
    sub = df[df["part"] == "A"].copy()
    sub["putRatio"] = sub["workload"].str.extract(r"putRatio=(\d\.\d)").astype(float)
    pivot = sub.pivot_table(
        index="strategy", columns="putRatio", values="p95Ms", aggfunc="mean"
    )
    ax = pivot.plot(kind="bar", figsize=(8, 5), color=["#fb923c", "#34d399"])
    ax.set_title("Latency p95 by Strategy (5 nodes, 10K keys, 16 threads)")
    ax.set_ylabel("p95 latency (ms)")
    ax.set_xlabel("strategy")
    ax.legend(title="putRatio")
    plt.xticks(rotation=15)
    plt.tight_layout()
    out = os.path.join(OUT_DIR, "latency_p95.png")
    plt.savefig(out, dpi=120)
    plt.close()
    print("wrote", out)


if __name__ == "__main__":
    chart_throughput()
    chart_migration_pct()
    chart_uniformity_vnodes()
    chart_latency_p95()
    print("done")
