import marimo

__generated_with = "0.11.0"
app = marimo.App(width="medium")


@app.cell
def _():
    import json
    from pathlib import Path

    import marimo as mo
    import matplotlib.pyplot as plt
    import polars as pl

    root = Path(__file__).resolve().parents[1]
    results_dir = root / "benchmarks" / "results"
    rows = []
    for path in sorted(results_dir.glob("m1_*.json")):
        result = json.loads(path.read_text(encoding="utf-8"))
        config = result.get("config", {})
        correctness = result.get("correctness", [])
        rows.append(
            {
                "scenario": result["name"],
                "workload": config.get("workload", ""),
                "policy": config.get("policy"),
                "layout": config.get("layout"),
                "pool_pages": config.get("buffer_pool_pages"),
                "columns": ",".join(config["columns"]) if "columns" in config else "",
                "mean_ms": result["mean_ms"],
                "stdev_ms": result["stdev_ms"],
                "median_ms": result["median_ms"],
                "p95_ms": result["p95_ms"],
                "throughput_ops_sec": result["throughput_ops_per_sec"],
                "hit_ratio": config.get("hit_ratio"),
                "cache_hits": config.get("cache_hits"),
                "cache_misses": config.get("cache_misses"),
                "pages_read": config.get("pages_read"),
                "pages_written": config.get("pages_written"),
                "correctness": all(check["passed"] for check in correctness),
            }
        )
    frame = pl.DataFrame(rows) if rows else pl.DataFrame()
    return frame, mo, pl, plt


@app.cell
def _(frame, mo):
    if frame.is_empty():
        summary_view = mo.md("No `m1_*.json` benchmark results found.")
    else:
        summary_view = mo.vstack(
            [
                mo.md("## M1 storage benchmark summary"),
                mo.ui.table(frame),
            ]
        )
    summary_view
    return


@app.cell
def _(frame, pl, plt):
    policy_rows = (
        frame.filter(pl.col("policy").is_not_null()) if not frame.is_empty() else pl.DataFrame()
    )
    if policy_rows.is_empty():
        _policy_fig, _policy_ax = plt.subplots()
        _policy_ax.set_title("Policy results unavailable")
        _policy_chart = _policy_fig
    else:
        policy_rows = policy_rows.filter(pl.col("workload") == "skewed_hot_set_80_20")
        _policy_fig, (_hit_ax, _read_ax) = plt.subplots(1, 2, figsize=(11, 4))
        for policy in ("lru", "fifo"):
            _subset = policy_rows.filter(pl.col("policy") == policy).sort("pool_pages")
            if not _subset.is_empty():
                _hit_ax.plot(
                    _subset["pool_pages"].to_list(),
                    _subset["hit_ratio"].to_list(),
                    marker="o",
                    label=policy.upper(),
                )
                _read_ax.plot(
                    _subset["pool_pages"].to_list(),
                    _subset["pages_read"].to_list(),
                    marker="o",
                    label=policy.upper(),
                )
        _hit_ax.set_title("LRU vs FIFO cache hit ratio")
        _hit_ax.set_xlabel("Buffer pool pages")
        _hit_ax.set_ylabel("Hit ratio")
        _hit_ax.legend()
        _read_ax.set_title("LRU vs FIFO disk page reads")
        _read_ax.set_xlabel("Buffer pool pages")
        _read_ax.set_ylabel("Pages read")
        _read_ax.legend()
        _policy_fig.tight_layout()
        _policy_chart = _policy_fig
    _policy_chart
    return


@app.cell
def _(frame, pl, plt):
    layout_rows = (
        frame.filter(pl.col("layout").is_not_null()) if not frame.is_empty() else pl.DataFrame()
    )
    if layout_rows.is_empty():
        _layout_fig, _layout_ax = plt.subplots()
        _layout_ax.set_title("Layout results unavailable")
        _layout_chart = _layout_fig
    else:
        layout_rows = layout_rows.sort(["workload", "layout"])
        workloads = layout_rows["workload"].unique().to_list()
        layouts = ("row", "column")
        _layout_fig, (_latency_ax, _throughput_ax) = plt.subplots(1, 2, figsize=(12, 4))
        x = range(len(workloads))
        width = 0.35
        for index, layout in enumerate(layouts):
            latencies = []
            throughputs = []
            for workload in workloads:
                _subset = layout_rows.filter(
                    (pl.col("layout") == layout) & (pl.col("workload") == workload)
                )
                latencies.append(_subset["mean_ms"].mean() if not _subset.is_empty() else 0)
                throughputs.append(
                    _subset["throughput_ops_sec"].mean() if not _subset.is_empty() else 0
                )
            offsets = [position + (index - 0.5) * width for position in x]
            _latency_ax.bar(offsets, latencies, width=width, label=layout.upper())
            _throughput_ax.bar(offsets, throughputs, width=width, label=layout.upper())
        labels = [
            "Point lookup" if workload == "full_row_point_lookup" else "Projected scan"
            for workload in workloads
        ]
        _latency_ax.set_xticks(list(x), labels)
        _latency_ax.set_ylabel("Mean latency (ms)")
        _latency_ax.set_title("Row vs column mean latency")
        _latency_ax.legend()
        _throughput_ax.set_xticks(list(x), labels)
        _throughput_ax.set_ylabel("Throughput (ops/sec)")
        _throughput_ax.set_title("Row vs column throughput")
        _throughput_ax.legend()
        _layout_fig.tight_layout()
        _layout_chart = _layout_fig
    _layout_chart
    return


if __name__ == "__main__":
    app.run()
