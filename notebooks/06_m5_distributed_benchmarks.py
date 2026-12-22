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
def _(Path, json, mo):
    _paths = sorted(Path("benchmarks/results").glob("m5_*.json"))
    results = {_path.stem: json.loads(_path.read_text(encoding="utf-8")) for _path in _paths}

    if not results:
        _overview = mo.md(
            "No M5 benchmark JSON files found under `benchmarks/results/m5_*.json`. "
            "Run `uv run python benchmarks/m5_distributed_bench.py --seed 302` first."
        )
    else:
        _first = next(iter(results.values()))
        _env = _first["environment"]
        _checks = [_check for _result in results.values() for _check in _result["correctness"]]
        _passed = sum(_check["passed"] for _check in _checks)
        _ram_bytes = _env.get("total_ram_bytes")
        _ram = f"{_ram_bytes / 1024**3:.1f} GiB RAM, " if _ram_bytes else ""
        _overview = mo.md(
            f"""
# M5 Distributed and Vector Benchmark Results

- **Protocol**: {_first["warmup_runs"]} warm-up + {_first["measured_runs"]} measured runs |
  **Seed**: `{_first["seed"]}` | **Files**: `{len(results)}` scenarios
- **Environment**: {_env["os_system"]} {_env["os_release"]} ({_env["machine"]}),
  {_env["cpu_count"]} CPUs, {_ram}Python {_env["python_version"]},
  commit `{_env["git_commit"]}`
- **Command**: `{" ".join(_first["command"])}`
- **Correctness**: `{_passed}/{len(_checks)}` checks passed
- **Execution**: all nodes run in one process and are visited in turn, without network delay.
  The results show protocol and disk cost, not parallel speed-up.
"""
        )

    _overview
    return (results,)


@app.cell
def _(mo, pl, results):
    def per_operation(result):
        """Return the mean and standard deviation in ms for one operation."""
        _operations = result["config"]["operations_per_run"]
        return result["mean_ms"] / _operations, result["stdev_ms"] / _operations

    def _table(suite, columns):
        return pl.DataFrame(
            [
                {
                    "name": _name,
                    **{_column: _result["config"].get(_column) for _column in columns},
                    "mean_ms": round(_result["mean_ms"], 2),
                    "stdev_ms": round(_result["stdev_ms"], 2),
                    "median_ms": round(_result["median_ms"], 2),
                    "p95_ms": round(_result["p95_ms"], 2),
                    "ms_per_op": round(per_operation(_result)[0], 4),
                    "ops_per_sec": round(_result["throughput_ops_per_sec"], 1),
                    "correctness": (
                        "PASS" if all(_c["passed"] for _c in _result["correctness"]) else "FAIL"
                    ),
                }
                for _name, _result in results.items()
                if _result["config"]["suite"] == suite
            ]
        )

    if results:
        _tables = mo.vstack(
            [
                mo.md("## Suite 1: Sharding and Replication (3,000 EVA Tickets)"),
                _table(
                    "1_scaling",
                    ["operation", "shards", "replication_factor", "network_messages_per_run"],
                ),
                mo.md("## Suite 2: One Node, Raft, and Two-Phase Commit"),
                _table("2_consensus", ["protocol", "nodes", "initial_log_entries"]),
                mo.md("## Suite 3: Exact Top-k Vector Search (3 queries per run)"),
                _table("3_vector_search", ["metric", "k", "vectors", "dimension"]),
            ]
        )
    else:
        _tables = mo.md("No M5 results available.")

    _tables
    return (per_operation,)


@app.cell
def _(mo, per_operation, plt, results):
    _layouts = [
        (1, 1, "1 shard\n1 copy"),
        (3, 1, "3 shards\n1 copy"),
        (5, 1, "5 shards\n1 copy"),
        (3, 3, "3 shards\n3 copies"),
        (5, 3, "5 shards\n3 copies"),
    ]
    _operations = [
        ("batch_write", "Batch write (3,000 rows)"),
        ("single_write", "Single write"),
        ("point_read", "Point read"),
        ("full_scan", "Full scan (3,000 rows)"),
    ]
    if "m5_scaling_batch_write_s1_rf1" not in results:
        _chart1 = mo.md("Chart 1 renders once the scaling results are available.")
    else:
        _fig1, _axes = plt.subplots(2, 4, figsize=(15, 7))
        _colors = ["#1f77b4" if _copies == 1 else "#ff7f0e" for _, _copies, _ in _layouts]
        for _column, (_operation, _title) in enumerate(_operations):
            _runs = [results[f"m5_scaling_{_operation}_s{_s}_rf{_c}"] for _s, _c, _ in _layouts]
            _latency = [per_operation(_run) for _run in _runs]
            _panels = [
                ([_mean for _mean, _ in _latency], [_dev for _, _dev in _latency], "ms per row"),
                ([_run["throughput_ops_per_sec"] for _run in _runs], None, "Rows per second"),
            ]
            for _ax, (_values, _errors, _label) in zip(_axes[:, _column], _panels, strict=True):
                _bars = _ax.bar(
                    range(len(_layouts)), _values, yerr=_errors, capsize=3, color=_colors
                )
                _ax.bar_label(_bars, fmt="{:,.3g}" if _errors else "{:,.0f}", fontsize=7, padding=2)
                _ax.set_xticks(range(len(_layouts)))
                _ax.set_xticklabels([_text for _, _, _text in _layouts], fontsize=7)
                _ax.set_ylabel(_label)
                _ax.margins(y=0.15)
                _ax.set_title(_title, fontsize=10)
                _ax.grid(axis="y", linestyle="--", alpha=0.35)
        _fig1.suptitle(
            "Chart 1: Latency (top, lower is better) and Throughput (bottom, higher is better) "
            "by Shard Count and Copies",
            fontsize=11,
        )
        _fig1.tight_layout()
        _chart1 = _fig1

    _chart1
    return


@app.cell
def _(mo, per_operation, plt, results):
    _protocols = [
        ("m5_commit_single_node", "One node", "#7f7f7f"),
        ("m5_commit_2pc_3_shards", "Two-phase commit\n3 shards", "#2ca02c"),
        ("m5_commit_raft_n1", "Raft\n1 node", "#aec7e8"),
        ("m5_commit_raft_n3", "Raft\n3 nodes", "#1f77b4"),
        ("m5_commit_raft_n3_long_log", "Raft 3 nodes\n500-entry log", "#d62728"),
    ]
    _recovery = [
        ("m5_raft_failover", "Leader crash to\nfirst new commit", "#ff7f0e"),
        ("m5_raft_catch_up", "Crashed node\ncatches up", "#9467bd"),
    ]
    if "m5_commit_single_node" not in results:
        _chart2 = mo.md("Chart 2 renders once the consensus results are available.")
    else:
        _fig2, _axes = plt.subplots(1, 2, figsize=(12, 4.6), width_ratios=[5, 2])
        for _ax, _items, _title in [
            (_axes[0], _protocols, "Commit latency per three-row transaction (log scale)"),
            (_axes[1], _recovery, "Raft recovery (compute time only)"),
        ]:
            _latency = [per_operation(results[_name]) for _name, _, _ in _items]
            _bars = _ax.bar(
                range(len(_items)),
                [_mean for _mean, _ in _latency],
                yerr=[_dev for _, _dev in _latency],
                capsize=3,
                width=0.6,
                color=[_color for _, _, _color in _items],
            )
            _ax.bar_label(_bars, fmt="{:.1f} ms", fontsize=8, padding=2)
            _ax.set_xticks(range(len(_items)))
            _ax.set_xticklabels([_text for _, _text, _ in _items], fontsize=8)
            _ax.set_ylabel("Mean latency (ms, lower is better)")
            _ax.set_title(_title, fontsize=10)
            _ax.margins(y=0.15)
            _ax.grid(axis="y", linestyle="--", alpha=0.35)
        _axes[0].set_yscale("log")
        _fig2.suptitle("Chart 2: Commit Protocol Cost and Raft Failover", fontsize=11)
        _fig2.tight_layout()
        _chart2 = _fig2

    _chart2
    return


@app.cell
def _(mo, per_operation, plt, results):
    _counts, _dimensions = [160, 1000, 3000], [32, 64, 128]
    _colors = ["#1f77b4", "#ff7f0e", "#2ca02c"]
    if "m5_vector_cosine_k5_n160_d32" not in results:
        _chart3 = mo.md("Chart 3 renders once the vector results are available.")
    else:
        _fig3, _axes = plt.subplots(1, 3, figsize=(15, 4.6), sharey=True)
        for _ax, _metric in zip(_axes[:2], ["cosine", "euclidean"], strict=True):
            for _dimension, _color in zip(_dimensions, _colors, strict=True):
                _latency = [
                    per_operation(results[f"m5_vector_{_metric}_k5_n{_count}_d{_dimension}"])
                    for _count in _counts
                ]
                _ax.errorbar(
                    _counts,
                    [_mean for _mean, _ in _latency],
                    yerr=[_dev for _, _dev in _latency],
                    marker="o",
                    capsize=3,
                    color=_color,
                    label=f"{_dimension} dimensions",
                )
            _ax.set_xticks(_counts)
            _ax.set_xlabel("Stored vectors (160 articles, then tickets)")
            _ax.set_title(f"{_metric.capitalize()}, top 5", fontsize=10)
        for _offset, (_metric, _k, _color) in enumerate(
            [
                ("cosine", 5, "#1f77b4"),
                ("cosine", 10, "#aec7e8"),
                ("euclidean", 5, "#d62728"),
                ("euclidean", 10, "#ff9896"),
            ]
        ):
            _latency = [
                per_operation(results[f"m5_vector_{_metric}_k{_k}_n3000_d{_dimension}"])
                for _dimension in _dimensions
            ]
            _axes[2].bar(
                [_index + (_offset - 1.5) * 0.2 for _index in range(len(_dimensions))],
                [_mean for _mean, _ in _latency],
                yerr=[_dev for _, _dev in _latency],
                capsize=2,
                width=0.2,
                color=_color,
                label=f"{_metric}, top {_k}",
            )
        _axes[2].set_xticks(range(len(_dimensions)))
        _axes[2].set_xticklabels([str(_dimension) for _dimension in _dimensions])
        _axes[2].set_xlabel("Dimensions")
        _axes[2].set_title("3,000 tickets by metric and k", fontsize=10)
        _axes[2].margins(y=0.3)
        for _ax in _axes:
            _ax.set_ylabel("Mean latency per query (ms, lower is better)")
            _ax.tick_params(labelleft=True)
            _ax.set_ylim(bottom=0)
            _ax.legend(fontsize=8, loc="upper left")
            _ax.grid(axis="y", linestyle="--", alpha=0.35)
        _fig3.suptitle("Chart 3: Exact Top-k Search Latency by Vector Count and Dimension")
        _fig3.tight_layout()
        _chart3 = _fig3

    _chart3
    return


@app.cell
def _(mo, results):
    if (
        not {
            "m5_scaling_batch_write_s1_rf1",
            "m5_commit_single_node",
            "m5_vector_cosine_k5_n160_d32",
        }
        <= results.keys()
    ):
        _findings = mo.md("")
    else:

        def _ms(name):
            return results[name]["median_ms"] / results[name]["config"]["operations_per_run"]

        def _ratio(name, base):
            return _ms(name) / _ms(base)

        _failover = results["m5_raft_failover"]
        _ticks = _failover["config"]["election_ticks_per_run"]
        _messages = results["m5_scaling_single_write_s3_rf3"]["config"]
        _per_write = _messages["network_messages_per_run"] / _messages["operations_per_run"]
        _findings = mo.md(
            f"""
## Findings

All values are medians, so a single slow run does not distort them.

- **Shard count**: with one copy, 5 shards took
  `{_ratio("m5_scaling_batch_write_s5_rf1", "m5_scaling_batch_write_s1_rf1"):.2f}x` the time of
  1 shard for a batch write and
  `{_ratio("m5_scaling_point_read_s5_rf1", "m5_scaling_point_read_s1_rf1"):.2f}x` for a point
  read. Nodes are visited in turn, so more shards cannot make this setup faster.
- **Replication**: on 3 shards, keeping three copies took
  `{_ratio("m5_scaling_single_write_s3_rf3", "m5_scaling_single_write_s3_rf1"):.1f}x` the time
  per single write (`{_per_write:.0f}` messages each) and
  `{_ratio("m5_scaling_point_read_s3_rf3", "m5_scaling_point_read_s3_rf1"):.2f}x` per point read,
  because reads use only the primary.
- **Two-phase commit**: a transaction across 3 shards took
  `{_ms("m5_commit_2pc_3_shards"):.1f}` ms, against `{_ms("m5_commit_single_node"):.1f}` ms on
  one node. The work is not identical: two-phase commit writes extra log records, but each shard
  saves a smaller catalog.
- **Raft**: 3 nodes took `{_ms("m5_commit_raft_n3"):.1f}` ms per transaction,
  `{_ratio("m5_commit_raft_n3", "m5_commit_raft_n1"):.1f}x` a 1-node group. With 500 entries
  already in the log this rose to `{_ms("m5_commit_raft_n3_long_log"):.0f}` ms, because each save
  rewrites the whole log.
- **Failover**: electing a new leader and committing through it took
  `{_failover["median_ms"]:.0f}` ms of compute plus {min(_ticks)} to {max(_ticks)} logical clock
  ticks. The ticks do not wait in real time, so a deployment adds ticks times its tick length.
- **Vector search**: at 64 dimensions, one cosine top-5 query took
  `{_ms("m5_vector_cosine_k5_n160_d64"):.0f}` ms over 160 articles and
  `{_ms("m5_vector_cosine_k5_n3000_d64"):.0f}` ms over 3,000 tickets, because an exact search
  scores every vector. Going from 32 to 128 dimensions took only
  `{_ratio("m5_vector_cosine_k5_n3000_d128", "m5_vector_cosine_k5_n3000_d32"):.2f}x` the time,
  since each vector is read from its own file. All results equal a full sort of the source
  vectors. Creating the vectors and storing them is not part of these times.
"""
        )

    _findings
    return


if __name__ == "__main__":
    app.run()
