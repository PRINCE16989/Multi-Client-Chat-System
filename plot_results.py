#!/usr/bin/env python3
"""
plot_results.py — chart the fork / thread / select comparison.

Two modes:

  Single run (default)
      ./run_bench.sh 20 20 100 all
      ./plot_results.py
    Reads bench_results/<server>/ and produces latency CDF, latency
    percentiles, CPU-over-time, memory-over-time, and a combined dashboard.

  Scaling sweep
      ./run_scaling.sh
      ./plot_results.py --scaling bench_results/scaling
    Reads <dir>/c<N>/<server>/summary.json for several client counts and
    charts how each architecture behaves as concurrency grows. This is the
    plot that actually separates the three designs — at low client counts
    they all look the same.

Options:
  --input DIR     result directory for single-run mode (default bench_results)
  --outdir DIR    where PNGs are written (default plots)
  --scaling DIR   scaling-sweep mode, reading DIR/c<N>/<server>/
  --format EXT    png (default) or pdf, for embedding in a LaTeX report

Only numpy and matplotlib are required:
    pip3 install --user numpy matplotlib
"""

import argparse
import csv
import json
import os
import sys

try:
    import numpy as np
    import matplotlib
    matplotlib.use("Agg")          # no display needed; write straight to file
    import matplotlib.pyplot as plt
except ImportError:
    sys.exit("Missing dependencies. Install with:\n"
             "    pip3 install --user numpy matplotlib")

# Fixed identity per server so colours mean the same thing in every chart.
SERVERS = [
    ("server",        "fork",   "Fork (process per client)",  "#c0392b"),
    ("thread_server", "thread", "Thread (thread per client)", "#2471a3"),
    ("select_server", "select", "Select (single-threaded)",   "#1e8449"),
]

plt.rcParams.update({
    "figure.dpi": 130,
    "savefig.dpi": 160,
    "font.size": 9,
    "axes.grid": True,
    "grid.alpha": 0.3,
    "axes.spines.top": False,
    "axes.spines.right": False,
})


# ---------------------------------------------------------------------------
# Loading
# ---------------------------------------------------------------------------
def load_latency(path):
    """Sorted latency samples in microseconds, or None."""
    if not os.path.isfile(path):
        return None
    vals = []
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                v = float(line)
            except ValueError:
                continue
            # A negative or absurd sample means a timestamp was never filled in
            # by the server. Drop it rather than let it distort the axes.
            if 0 <= v < 60_000_000:
                vals.append(v)
    if not vals:
        return None
    return np.sort(np.array(vals))


def load_metrics(path):
    """(elapsed_seconds, cpu_pct, rss_kb, pss_kb) arrays, or None."""
    if not os.path.isfile(path):
        return None
    t, cpu, rss, pss = [], [], [], []
    with open(path) as f:
        for row in csv.DictReader(f):
            try:
                t.append(float(row["Timestamp"]))
                cpu.append(float(row["CPU_Usage_Pct"]))
                rss.append(float(row["VmRSS_KB"]))
                pss.append(float(row["PSS_KB"]))
            except (KeyError, ValueError, TypeError):
                continue
    if not t:
        return None
    t = np.array(t)
    return t - t[0], np.array(cpu), np.array(rss), np.array(pss)


def load_run(root, server, label):
    d = os.path.join(root, server)
    summary_path = os.path.join(d, "summary.json")
    summary = None
    if os.path.isfile(summary_path):
        try:
            with open(summary_path) as f:
                summary = json.load(f)
        except (OSError, json.JSONDecodeError):
            summary = None
    return {
        "latency": load_latency(os.path.join(d, "latency_sorted.txt")),
        "metrics": load_metrics(os.path.join(d, f"metrics_{label}.csv")),
        "summary": summary,
    }


# ---------------------------------------------------------------------------
# Single-run charts
# ---------------------------------------------------------------------------
def plot_latency_cdf(runs, ax):
    """A CDF shows the whole distribution, not just an average that hides tails."""
    for server, _, name, colour in SERVERS:
        lat = runs.get(server, {}).get("latency")
        if lat is None:
            continue
        y = np.arange(1, len(lat) + 1) / len(lat) * 100
        ax.plot(lat, y, label=name, color=colour, linewidth=1.6)
    ax.set_xscale("log")
    ax.set_xlabel("End-to-end latency (µs, log scale)")
    ax.set_ylabel("Percentage of messages ≤ x")
    ax.set_title("Latency distribution (CDF)")
    ax.legend(fontsize=7, loc="lower right")
    ax.set_ylim(0, 100)


def plot_latency_percentiles(runs, ax):
    pcts = [50, 90, 95, 99]
    names = [f"p{p}" for p in pcts]
    width = 0.26
    x = np.arange(len(pcts))
    plotted = 0
    for i, (server, _, name, colour) in enumerate(SERVERS):
        lat = runs.get(server, {}).get("latency")
        if lat is None:
            continue
        vals = [np.percentile(lat, p) for p in pcts]
        bars = ax.bar(x + (i - 1) * width, vals, width, label=name, color=colour)
        ax.bar_label(bars, fmt="%.0f", fontsize=6, padding=1)
        plotted += 1
    ax.set_xticks(x, names)
    ax.set_ylabel("Latency (µs)")
    ax.set_title("Latency percentiles")
    if plotted:
        ax.legend(fontsize=7)


def plot_cpu(runs, ax):
    for server, _, name, colour in SERVERS:
        m = runs.get(server, {}).get("metrics")
        if m is None:
            continue
        t, cpu, _, _ = m
        ax.plot(t, cpu, label=name, color=colour, linewidth=1.4, marker="o", markersize=2.5)
    ax.set_xlabel("Elapsed time (s)")
    ax.set_ylabel("CPU usage (%)")
    ax.set_title("CPU over the run  (>100% = more than one core)")
    ax.legend(fontsize=7)


def plot_memory(runs, ax):
    """PSS is solid, RSS dashed.

    RSS counts every resident page in full, so summing it over a process tree
    double-counts the copy-on-write pages the fork server's children share with
    the parent. PSS divides shared pages by the number of processes mapping
    them, so it is the honest number for a fork-vs-thread comparison. Both are
    drawn so the gap between them is visible — that gap IS the sharing.
    """
    for server, _, name, colour in SERVERS:
        m = runs.get(server, {}).get("metrics")
        if m is None:
            continue
        t, _, rss, pss = m
        ax.plot(t, pss / 1024.0, label=f"{name} — PSS", color=colour, linewidth=1.6)
        ax.plot(t, rss / 1024.0, color=colour, linewidth=1.0, linestyle="--", alpha=0.55)
    ax.set_xlabel("Elapsed time (s)")
    ax.set_ylabel("Memory (MB)")
    ax.set_title("Memory over the run  (solid = PSS, dashed = RSS)")
    ax.legend(fontsize=7)


def plot_peak_memory(runs, ax):
    labels, pss_vals, rss_vals, colours = [], [], [], []
    for server, _, name, colour in SERVERS:
        m = runs.get(server, {}).get("metrics")
        if m is None:
            continue
        _, _, rss, pss = m
        labels.append(name.split(" (")[0])
        pss_vals.append(pss.max() / 1024.0)
        rss_vals.append(rss.max() / 1024.0)
        colours.append(colour)
    if not labels:
        return
    x = np.arange(len(labels))
    b1 = ax.bar(x - 0.19, pss_vals, 0.38, label="Peak PSS", color=colours)
    b2 = ax.bar(x + 0.19, rss_vals, 0.38, label="Peak RSS", color=colours, alpha=0.45)
    ax.bar_label(b1, fmt="%.1f", fontsize=6, padding=1)
    ax.bar_label(b2, fmt="%.1f", fontsize=6, padding=1)
    ax.set_xticks(x, labels, fontsize=8)
    ax.set_ylabel("Peak memory (MB)")
    ax.set_title("Peak memory")
    ax.legend(fontsize=7)


def single_run(input_dir, outdir, ext):
    runs = {s: load_run(input_dir, s, lbl) for s, lbl, _, _ in SERVERS}
    found = [s for s in runs if runs[s]["latency"] is not None or runs[s]["metrics"] is not None]
    if not found:
        sys.exit(f"No results under {input_dir}/. Run ./run_bench.sh first.")

    print(f"Found results for: {', '.join(found)}")

    charts = [
        ("latency_cdf",         plot_latency_cdf,         (6.0, 4.0)),
        ("latency_percentiles", plot_latency_percentiles, (6.0, 4.0)),
        ("cpu_usage",           plot_cpu,                 (7.0, 4.0)),
        ("memory_usage",        plot_memory,              (7.0, 4.0)),
        ("peak_memory",         plot_peak_memory,         (5.5, 4.0)),
    ]
    for name, fn, size in charts:
        fig, ax = plt.subplots(figsize=size)
        fn(runs, ax)
        fig.tight_layout()
        path = os.path.join(outdir, f"{name}.{ext}")
        fig.savefig(path)
        plt.close(fig)
        print(f"  wrote {path}")

    # Combined dashboard — the one figure to paste into a report.
    fig, axes = plt.subplots(2, 2, figsize=(12, 8))
    plot_latency_cdf(runs, axes[0][0])
    plot_latency_percentiles(runs, axes[0][1])
    plot_cpu(runs, axes[1][0])
    plot_memory(runs, axes[1][1])
    cfg = next((r["summary"] for r in runs.values() if r["summary"]), None)
    title = "Chat server comparison: fork vs thread vs select"
    if cfg:
        title += (f"   ({cfg['clients']} clients × {cfg['messages_per_client']} msgs, "
                  f"{cfg['interval_ms']} ms apart)")
    fig.suptitle(title, fontsize=12, y=0.995)
    fig.tight_layout(rect=[0, 0, 1, 0.97])
    path = os.path.join(outdir, f"dashboard.{ext}")
    fig.savefig(path)
    plt.close(fig)
    print(f"  wrote {path}")

    write_table(runs, outdir)


def write_table(runs, outdir):
    """Console table plus a CSV you can drop straight into the report."""
    rows = []
    for server, _, name, _ in SERVERS:
        r = runs.get(server, {})
        lat, m, sm = r.get("latency"), r.get("metrics"), r.get("summary")
        if lat is None and m is None:
            continue
        row = {"server": name.split(" (")[0]}
        row["samples"] = len(lat) if lat is not None else 0
        for key, p in (("p50_us", 50), ("p95_us", 95), ("p99_us", 99)):
            row[key] = f"{np.percentile(lat, p):.0f}" if lat is not None else "-"
        row["max_us"] = f"{lat.max():.0f}" if lat is not None else "-"
        if m is not None:
            _, cpu, rss, pss = m
            row["peak_cpu_pct"] = f"{cpu.max():.2f}"
            row["peak_rss_mb"] = f"{rss.max()/1024:.1f}"
            row["peak_pss_mb"] = f"{pss.max()/1024:.1f}"
        else:
            row["peak_cpu_pct"] = row["peak_rss_mb"] = row["peak_pss_mb"] = "-"
        if sm and sm.get("deliveries_expected"):
            row["delivery_pct"] = f"{100.0*sm['deliveries_received']/sm['deliveries_expected']:.1f}"
        else:
            row["delivery_pct"] = "-"
        rows.append(row)

    if not rows:
        return
    cols = list(rows[0].keys())
    widths = [max(len(c), max(len(str(r[c])) for r in rows)) for c in cols]

    print("\n" + "  ".join(c.ljust(w) for c, w in zip(cols, widths)))
    print("  ".join("-" * w for w in widths))
    for r in rows:
        print("  ".join(str(r[c]).ljust(w) for c, w in zip(cols, widths)))

    csv_path = os.path.join(outdir, "summary_table.csv")
    with open(csv_path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        w.writerows(rows)
    print(f"\n  wrote {csv_path}")


# ---------------------------------------------------------------------------
# Scaling-sweep charts
# ---------------------------------------------------------------------------
def scaling(scaling_dir, outdir, ext):
    """Read <dir>/c<N>/<server>/summary.json for every client count N."""
    data = {s: [] for s, _, _, _ in SERVERS}
    if not os.path.isdir(scaling_dir):
        sys.exit(f"No such directory: {scaling_dir}. Run ./run_scaling.sh first.")

    for entry in sorted(os.listdir(scaling_dir)):
        if not entry.startswith("c"):
            continue
        run_dir = os.path.join(scaling_dir, entry)
        for server, _, _, _ in SERVERS:
            path = os.path.join(run_dir, server, "summary.json")
            if not os.path.isfile(path):
                continue
            try:
                with open(path) as f:
                    data[server].append(json.load(f))
            except (OSError, json.JSONDecodeError):
                continue

    for server in data:
        data[server].sort(key=lambda d: d["clients"])
    if not any(data.values()):
        sys.exit(f"No summary.json files under {scaling_dir}/.")

    panels = [
        ("latency_p50_us", "Median latency (µs)",  "Median latency vs concurrency"),
        ("latency_p95_us", "p95 latency (µs)",     "Tail latency vs concurrency"),
        ("peak_cpu_pct",   "Peak CPU (%)",         "CPU cost vs concurrency"),
        ("peak_pss_kb",    "Peak PSS (MB)",        "Memory cost vs concurrency"),
    ]
    fig, axes = plt.subplots(2, 2, figsize=(12, 8))
    for ax, (key, ylabel, title) in zip(axes.flat, panels):
        for server, _, name, colour in SERVERS:
            runs = data[server]
            if not runs:
                continue
            xs = [r["clients"] for r in runs]
            ys = [r[key] / 1024.0 if key == "peak_pss_kb" else r[key] for r in runs]
            ax.plot(xs, ys, marker="o", color=colour, label=name, linewidth=1.6)
        ax.set_xlabel("Concurrent clients")
        ax.set_ylabel(ylabel)
        ax.set_title(title)
        ax.legend(fontsize=7)
    fig.suptitle("Scaling behaviour: fork vs thread vs select", fontsize=12, y=0.995)
    fig.tight_layout(rect=[0, 0, 1, 0.97])
    path = os.path.join(outdir, f"scaling.{ext}")
    fig.savefig(path)
    plt.close(fig)
    print(f"  wrote {path}")

    for server, _, name, _ in SERVERS:
        for r in data[server]:
            print(f"  {name.split(' (')[0]:<7} clients={r['clients']:<4} "
                  f"p50={r['latency_p50_us']:<8} p95={r['latency_p95_us']:<8} "
                  f"cpu={r['peak_cpu_pct']:<7} pss={r['peak_pss_kb']} KB")


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input", default="bench_results")
    ap.add_argument("--outdir", default="plots")
    ap.add_argument("--scaling", metavar="DIR")
    ap.add_argument("--format", default="png", choices=["png", "pdf"])
    args = ap.parse_args()

    os.makedirs(args.outdir, exist_ok=True)
    if args.scaling:
        scaling(args.scaling, args.outdir, args.format)
    else:
        single_run(args.input, args.outdir, args.format)


if __name__ == "__main__":
    main()
