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

    return Path, json, mo, pl, plt


@app.cell
def _(Path, json, mo, pl):
    _results_dir = Path("benchmarks/results")
    _result_paths = sorted(_results_dir.glob("m1_*.json"))

    if not _result_paths:
        results_df = None
        _overview_view = mo.md(
            "No M1 benchmark JSON files found under `benchmarks/results/m1_*.json`. "
            "Run `uv run python benchmarks/m1_storage_bench.py --seed 302` first."
        )
    else:
        _records = []
        _total_checks = 0
        _passed_checks = 0
        _sample_env = {}
        _sample_meta = {}
        for _path in _result_paths:
            _payload = json.loads(_path.read_text(encoding="utf-8"))
            _cfg = _payload.get("config", {})
            _checks = _payload.get("correctness", [])
            _file_passed = bool(_checks) and all(_c.get("passed", False) for _c in _checks)
            _total_checks += len(_checks)
            _passed_checks += sum(1 for _c in _checks if _c.get("passed", False))
            if not _sample_env:
                _sample_env = _payload.get("environment", {})
                _sample_meta = _payload

            _db_bytes = int(_cfg.get("db_file_bytes", 0))
            _records.append(
                {
                    "name": _payload["name"],
                    "suite": str(_cfg.get("suite", "")),
                    "workload": str(_cfg.get("workload", "")),
                    "policy": str(_cfg.get("policy", "-")),
                    "layout": str(_cfg.get("layout", "-")),
                    "pool_pages": int(_cfg.get("buffer_pool_pages", 0)),
                    "columns_projected": int(_cfg.get("columns_projected", 0)),
                    "mean_ms": float(_payload["mean_ms"]),
                    "stdev_ms": float(_payload["stdev_ms"]),
                    "median_ms": float(_payload["median_ms"]),
                    "p95_ms": float(_payload["p95_ms"]),
                    "throughput_ops_s": float(_payload["throughput_ops_per_sec"]),
                    "hit_ratio": float(_cfg.get("hit_ratio", 0.0)),
                    "cache_hits": int(_cfg.get("cache_hits", 0)),
                    "cache_misses": int(_cfg.get("cache_misses", 0)),
                    "pages_read": int(_cfg.get("pages_read", 0)),
                    "pages_written": int(_cfg.get("pages_written", 0)),
                    "evictions": int(_cfg.get("evictions", 0)),
                    "file_kb": round(_db_bytes / 1024.0, 1),
                    "correctness": "PASS" if _file_passed else "FAIL",
                }
            )

        results_df = pl.DataFrame(_records).sort(["suite", "workload", "pool_pages", "name"])
        _ram_gib = (
            f"{_sample_env['total_ram_bytes'] / (1024**3):.1f} GiB"
            if _sample_env.get("total_ram_bytes")
            else "unknown"
        )
        _cmd_str = " ".join(_sample_meta.get("command", []))
        _overview_view = mo.md(
            "\n".join(
                [
                    "# M1 Storage Engine Benchmark Results",
                    "",
                    (
                        f"- **Protocol**: {_sample_meta.get('warmup_runs')} warm-up + "
                        f"{_sample_meta.get('measured_runs')} measured runs | "
                        f"**Seed**: `{_sample_meta.get('seed')}` | "
                        f"**Dataset**: `{_sample_meta.get('dataset_source')}` "
                        f"(`{_sample_meta.get('dataset_size')}` rows)"
                    ),
                    (
                        f"- **Environment**: {_sample_env.get('os_system')} "
                        f"{_sample_env.get('os_release')} ({_sample_env.get('machine')}), "
                        f"{_sample_env.get('processor')}, {_sample_env.get('cpu_count')} CPUs, "
                        f"{_ram_gib} RAM, Python {_sample_env.get('python_version')}, "
                        f"commit `{_sample_env.get('git_commit')}`"
                    ),
                    f"- **Command**: `{_cmd_str}`",
                    (
                        f"- **Correctness**: `{_passed_checks}/{_total_checks}` checks passed "
                        f"across `{len(_result_paths)}` result files."
                    ),
                ]
            )
        )

    _overview_view
    return (results_df,)


@app.cell
def _(mo, pl, results_df):
    if results_df is None:
        _tables_view = mo.md("No M1 results available.")
    else:
        _policy_df = (
            results_df.filter(pl.col("suite") == "A_replacement_policy")
            .select(
                [
                    "workload",
                    "policy",
                    "pool_pages",
                    "mean_ms",
                    "stdev_ms",
                    "median_ms",
                    "p95_ms",
                    "throughput_ops_s",
                    "hit_ratio",
                    "pages_read",
                    "pages_written",
                    "evictions",
                    "correctness",
                ]
            )
            .sort(["workload", "pool_pages", "policy"])
        )

        _layout_df = (
            results_df.filter(pl.col("suite") == "B_storage_layout")
            .select(
                [
                    "workload",
                    "layout",
                    "columns_projected",
                    "mean_ms",
                    "stdev_ms",
                    "median_ms",
                    "p95_ms",
                    "throughput_ops_s",
                    "file_kb",
                    "pages_read",
                    "correctness",
                ]
            )
            .sort(["workload", "layout"])
        )

        _tables_view = mo.vstack(
            [
                mo.md("## Suite A: Replacement Policy Comparison (LRUPolicy vs FIFOPolicy)"),
                _policy_df,
                mo.md("## Suite B: Storage Layout Comparison (RowLayout vs ColumnLayout)"),
                _layout_df,
            ]
        )

    _tables_view
    return


@app.cell
def _(mo, pl, plt, results_df):
    if results_df is None:
        _policy_chart = mo.md("Chart renders once M1 JSON files are available.")
    else:
        _skewed = results_df.filter(
            (pl.col("suite") == "A_replacement_policy") & (pl.col("workload") == "skewed_80_20")
        ).sort(["pool_pages", "policy"])

        _pool_sizes = sorted(_skewed["pool_pages"].unique().to_list())
        _lru_rows = _skewed.filter(pl.col("policy") == "lru").sort("pool_pages")
        _fifo_rows = _skewed.filter(pl.col("policy") == "fifo").sort("pool_pages")

        _lru_hits = [_val * 100.0 for _val in _lru_rows["hit_ratio"].to_list()]
        _fifo_hits = [_val * 100.0 for _val in _fifo_rows["hit_ratio"].to_list()]
        _lru_reads = _lru_rows["pages_read"].to_list()
        _fifo_reads = _fifo_rows["pages_read"].to_list()

        _fig1, (_ax_hit, _ax_io) = plt.subplots(1, 2, figsize=(11, 4.2))
        _x_pos = list(range(len(_pool_sizes)))
        _bar_w = 0.36

        _b1 = _ax_hit.bar(
            [_x - _bar_w / 2 for _x in _x_pos],
            _lru_hits,
            width=_bar_w,
            label="LRUPolicy",
            color="#1f77b4",
        )
        _b2 = _ax_hit.bar(
            [_x + _bar_w / 2 for _x in _x_pos],
            _fifo_hits,
            width=_bar_w,
            label="FIFOPolicy",
            color="#ff7f0e",
        )
        _ax_hit.set_xticks(_x_pos)
        _ax_hit.set_xticklabels([f"{_p} pages" for _p in _pool_sizes])
        _ax_hit.set_ylabel("Cache Hit Ratio (%)")
        _ax_hit.set_ylim(0, max([*_lru_hits, *_fifo_hits, 10]) * 1.18)
        _ax_hit.set_title("80/20 Skewed Workload: Hit Ratio (Higher is Better)")
        _ax_hit.legend()
        _ax_hit.grid(axis="y", linestyle="--", alpha=0.35)
        for _bar in [*_b1, *_b2]:
            _h = _bar.get_height()
            _ax_hit.text(
                _bar.get_x() + _bar.get_width() / 2,
                _h + 1.0,
                f"{_h:.1f}%",
                ha="center",
                va="bottom",
                fontsize=8,
            )

        _r1 = _ax_io.bar(
            [_x - _bar_w / 2 for _x in _x_pos],
            _lru_reads,
            width=_bar_w,
            label="LRUPolicy",
            color="#1f77b4",
        )
        _r2 = _ax_io.bar(
            [_x + _bar_w / 2 for _x in _x_pos],
            _fifo_reads,
            width=_bar_w,
            label="FIFOPolicy",
            color="#ff7f0e",
        )
        _ax_io.set_xticks(_x_pos)
        _ax_io.set_xticklabels([f"{_p} pages" for _p in _pool_sizes])
        _ax_io.set_ylabel("Disk Pages Read (2,000 lookups)")
        _ax_io.set_ylim(0, max([*_lru_reads, *_fifo_reads, 10]) * 1.18)
        _ax_io.set_title("80/20 Skewed Workload: Disk Reads (Lower is Better)")
        _ax_io.legend()
        _ax_io.grid(axis="y", linestyle="--", alpha=0.35)
        for _bar in [*_r1, *_r2]:
            _h = _bar.get_height()
            _ax_io.text(
                _bar.get_x() + _bar.get_width() / 2,
                _h + 18,
                f"{int(_h)}",
                ha="center",
                va="bottom",
                fontsize=8,
            )

        _fig1.suptitle(
            "M1 Buffer Pool Replacement Policies (Sequential Scan Baseline: 0.0% Hit Ratio, "
            "324 Pages Read for Both)",
            fontsize=11,
        )
        _fig1.tight_layout()
        _policy_chart = _fig1

    _policy_chart
    return


@app.cell
def _(mo, pl, plt, results_df):
    if results_df is None:
        _layout_chart = mo.md("Chart renders once M1 JSON files are available.")
    else:
        _layout_df = results_df.filter(pl.col("suite") == "B_storage_layout")
        _workloads = [
            ("point_lookup_all_cols", "Point Lookup\n(9/9 cols)"),
            ("projected_scan_2cols", "Projected Scan\n(2/9 cols)"),
            ("projected_scan_1col", "Projected Scan\n(1/9 cols)"),
        ]
        _lookup_map = {
            (_row["workload"], _row["layout"]): _row for _row in _layout_df.iter_rows(named=True)
        }

        _row_means = [_lookup_map[(_w, "row")]["mean_ms"] for _w, _ in _workloads]
        _row_stds = [_lookup_map[(_w, "row")]["stdev_ms"] for _w, _ in _workloads]
        _col_means = [_lookup_map[(_w, "column")]["mean_ms"] for _w, _ in _workloads]
        _col_stds = [_lookup_map[(_w, "column")]["stdev_ms"] for _w, _ in _workloads]

        _row_tp = [_lookup_map[(_w, "row")]["throughput_ops_s"] / 1000.0 for _w, _ in _workloads]
        _col_tp = [_lookup_map[(_w, "column")]["throughput_ops_s"] / 1000.0 for _w, _ in _workloads]

        _fig2, (_ax_lat, _ax_tp) = plt.subplots(1, 2, figsize=(11, 4.2))
        _x_pos = list(range(len(_workloads)))
        _bar_w = 0.36

        _l1 = _ax_lat.bar(
            [_x - _bar_w / 2 for _x in _x_pos],
            _row_means,
            yerr=_row_stds,
            capsize=3,
            width=_bar_w,
            label="RowLayout",
            color="#2ca02c",
        )
        _l2 = _ax_lat.bar(
            [_x + _bar_w / 2 for _x in _x_pos],
            _col_means,
            yerr=_col_stds,
            capsize=3,
            width=_bar_w,
            label="ColumnLayout",
            color="#9467bd",
        )
        _ax_lat.set_xticks(_x_pos)
        _ax_lat.set_xticklabels([_label for _, _label in _workloads])
        _ax_lat.set_ylabel("Mean Wall-Clock Latency (ms)")
        _ax_lat.set_ylim(0, max([*_row_means, *_col_means, 1.0]) * 1.22)
        _ax_lat.set_title("Latency Comparison (Lower is Better)")
        _ax_lat.legend()
        _ax_lat.grid(axis="y", linestyle="--", alpha=0.35)
        for _bar in [*_l1, *_l2]:
            _h = _bar.get_height()
            _ax_lat.text(
                _bar.get_x() + _bar.get_width() / 2,
                _h + 4.0,
                f"{_h:.1f}",
                ha="center",
                va="bottom",
                fontsize=8,
            )

        _t1 = _ax_tp.bar(
            [_x - _bar_w / 2 for _x in _x_pos],
            _row_tp,
            width=_bar_w,
            label="RowLayout",
            color="#2ca02c",
        )
        _t2 = _ax_tp.bar(
            [_x + _bar_w / 2 for _x in _x_pos],
            _col_tp,
            width=_bar_w,
            label="ColumnLayout",
            color="#9467bd",
        )
        _ax_tp.set_xticks(_x_pos)
        _ax_tp.set_xticklabels([_label for _, _label in _workloads])
        _ax_tp.set_ylabel("Throughput (k ops/sec)")
        _ax_tp.set_ylim(0, max([*_row_tp, *_col_tp, 1.0]) * 1.18)
        _ax_tp.set_title("Throughput Comparison (Higher is Better)")
        _ax_tp.legend()
        _ax_tp.grid(axis="y", linestyle="--", alpha=0.35)
        for _bar in [*_t1, *_t2]:
            _h = _bar.get_height()
            _ax_tp.text(
                _bar.get_x() + _bar.get_width() / 2,
                _h + 8.0,
                f"{_h:.1f}k",
                ha="center",
                va="bottom",
                fontsize=8,
            )

        _fig2.suptitle(
            "M1 Storage Layouts: RowLayout vs ColumnLayout (3,000 EVA Tickets)",
            fontsize=11,
        )
        _fig2.tight_layout()
        _layout_chart = _fig2

    _layout_chart
    return


@app.cell
def _(mo, pl, results_df):
    if results_df is None:
        _takeaways_view = mo.md("")
    else:
        _p32_lru = results_df.filter(pl.col("name") == "m1_policy_skewed_lru_p32").to_dicts()[0]
        _p32_fifo = results_df.filter(pl.col("name") == "m1_policy_skewed_fifo_p32").to_dicts()[0]
        _pt_row = results_df.filter(pl.col("name") == "m1_layout_point_lookup_row").to_dicts()[0]
        _pt_col = results_df.filter(pl.col("name") == "m1_layout_point_lookup_column").to_dicts()[0]
        _p1_row = results_df.filter(pl.col("name") == "m1_layout_proj1_scan_row").to_dicts()[0]
        _p1_col = results_df.filter(pl.col("name") == "m1_layout_proj1_scan_column").to_dicts()[0]
        _p2_row = results_df.filter(pl.col("name") == "m1_layout_proj2_scan_row").to_dicts()[0]
        _p2_col = results_df.filter(pl.col("name") == "m1_layout_proj2_scan_column").to_dicts()[0]

        _speedup_p2 = _p2_row["mean_ms"] / _p2_col["mean_ms"]
        _speedup_p1 = _p1_row["mean_ms"] / _p1_col["mean_ms"]
        _read_reduction = _p32_fifo["pages_read"] - _p32_lru["pages_read"]

        _takeaways_view = mo.md(
            "\n".join(
                [
                    "## Analytical Observations",
                    "",
                    (
                        f"- **LRU vs FIFO (80/20 hot-set)**: At `buffer_pool_pages=32` "
                        f"(exceeding the ~22 hot pages out of 108 total pages), `LRUPolicy` "
                        f"achieved a `{_p32_lru['hit_ratio'] * 100:.2f}%` hit ratio with "
                        f"`{_p32_lru['pages_read']}` disk reads compared to "
                        f"`{_p32_fifo['hit_ratio'] * 100:.2f}%` and `{_p32_fifo['pages_read']}` "
                        f"reads for `FIFOPolicy` (`{_read_reduction}` fewer page reads), "
                        "because LRU retains repeatedly accessed hot pages while FIFO evicts "
                        "pages strictly by admission age."
                    ),
                    (
                        "- **Sequential flooding**: When scanning all 108 pages across 3 passes "
                        "with a pool smaller than the table (`8`, `16`, or `32` pages), both "
                        "LRU and FIFO hit `0.00%` cache hits and read `324` pages."
                    ),
                    (
                        f"- **Row vs Column layout**: `RowLayout` completed full 9-column point "
                        f"lookups slightly faster (`{_pt_row['mean_ms']:.2f}` ms vs "
                        f"`{_pt_col['mean_ms']:.2f}` ms) and used less disk space "
                        f"(`{_pt_row['file_kb']}` KB vs `{_pt_col['file_kb']}` KB). "
                        f"Conversely, `ColumnLayout` skipped decoding unrequested columns on "
                        f"projected scans, running `{_speedup_p2:.2f}x` faster on 2-column scans "
                        f"(`{_p2_col['mean_ms']:.2f}` ms vs `{_p2_row['mean_ms']:.2f}` ms) and "
                        f"`{_speedup_p1:.2f}x` faster on 1-column scans "
                        f"(`{_p1_col['mean_ms']:.2f}` ms vs `{_p1_row['mean_ms']:.2f}` ms)."
                    ),
                ]
            )
        )

    _takeaways_view
    return


if __name__ == "__main__":
    app.run()
