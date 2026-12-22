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
    _paths = sorted(Path("benchmarks/results").glob("m7_*.json"))
    results = {_path.stem: json.loads(_path.read_text(encoding="utf-8")) for _path in _paths}

    if not results:
        _overview = mo.md(
            "No M7 benchmark JSON files found under `benchmarks/results/m7_*.json`. "
            "Run `uv run python benchmarks/m7_vector_ann_bench.py --seed 302` first."
        )
    else:
        _first = next(iter(results.values()))
        _env = _first["environment"]
        _checks = [_check for _result in results.values() for _check in _result["correctness"]]
        _passed = sum(_check["passed"] for _check in _checks)
        _overview = mo.md(
            f"""
# M7 Bonus: Approximate and Hybrid Vector Search Results

- **Protocol**: {_first["warmup_runs"]} warm-up + {_first["measured_runs"]} measured runs |
  **Seed**: `{_first["seed"]}` | **Files**: `{len(results)}` scenarios
- **Environment**: {_env["os_system"]} {_env["os_release"]} ({_env["machine"]}),
  {_env["cpu_count"]} CPUs, Python {_env["python_version"]}, commit `{_env["git_commit"]}`
- **Command**: `{" ".join(_first["command"])}`
- **Correctness**: `{_passed}/{len(_checks)}` checks passed
- **Embedding**: `{_first["config"]["embedding_model"]}`, {_first["config"]["dimension"]}
  dimensions except in suite 4. Embedding time is measured separately and is not part of any
  search time.
- **Data**: many tickets share the same text, so their vectors form tight groups. This favors a
  clustered index, and recall on more varied text can be lower.
"""
        )

    _overview
    return (results,)


@app.cell
def _(mo, pl, results):
    def per_query(result):
        """Return the median and standard deviation in ms for one operation."""
        _operations = result["config"]["operations_per_run"]
        return result["median_ms"] / _operations, result["stdev_ms"] / _operations

    def _table(suite, columns):
        return pl.DataFrame(
            [
                {
                    "name": _name,
                    **{_column: _result["config"].get(_column) for _column in columns},
                    "median_ms_per_op": round(per_query(_result)[0], 4),
                    "stdev_ms_per_op": round(per_query(_result)[1], 4),
                    "ops_per_sec": round(_result["throughput_ops_per_sec"], 1),
                    "correctness": (
                        "PASS" if all(_c["passed"] for _c in _result["correctness"]) else "FAIL"
                    ),
                }
                for _name, _result in results.items()
                if _result["config"]["suite"] == suite
            ],
            infer_schema_length=None,
        )

    if results:
        _tables = mo.vstack(
            [
                mo.md("## Suite 1: Recall@k and Latency"),
                _table("1_recall", ["vectors", "index", "nprobe", "k", "recall_at_k"]),
                mo.md("## Suite 2: Hybrid SQL and Vector Search (3,000 tickets, top 10)"),
                _table("2_hybrid", ["index", "strategy", "selectivity", "recall_at_k"]),
                mo.md("## Suite 3: Embedding and Index Cost"),
                _table(
                    "3_cost",
                    [
                        "measures",
                        "vectors",
                        "store_bytes",
                        "ivf_bytes",
                        "build_peak_kib",
                        "exact_search_peak_kib",
                        "ivf_search_peak_kib",
                    ],
                ),
                mo.md("## Suite 4: Vector Dimension (1,000 tickets, top 10)"),
                _table("4_dimension", ["index", "dimension", "nprobe", "recall_at_k"]),
            ]
        )
    else:
        _tables = mo.md("No M7 results available.")

    _tables
    return (per_query,)


@app.cell
def _(mo, per_query, plt, results):
    if "m7_recall_exact_k5_n160" not in results:
        _chart1 = mo.md("Chart 1 renders once the recall results are available.")
    else:
        _probes = [1, 2, 4, 8, 16]
        _fig1, _axes = plt.subplots(1, 3, figsize=(15, 4.6), sharey=True)
        for _ax, (_count, _title) in zip(
            _axes,
            [(160, "160 articles"), (1000, "1,000 tickets"), (3000, "3,000 tickets")],
            strict=True,
        ):
            for _k, _color in [(5, "#1f77b4"), (10, "#ff7f0e"), (20, "#2ca02c")]:
                _runs = [results[f"m7_recall_ivf_p{_p}_k{_k}_n{_count}"] for _p in _probes]
                _ax.plot(
                    [per_query(_run)[0] for _run in _runs],
                    [_run["config"]["recall_at_k"] for _run in _runs],
                    marker="o",
                    color=_color,
                    label=f"IVF-Flat, Recall@{_k}",
                )
            for _p, _run in zip(_probes, _runs, strict=True):
                _ax.annotate(
                    f"nprobe {_p}",
                    (per_query(_run)[0], _run["config"]["recall_at_k"]),
                    textcoords="offset points",
                    xytext=(4, -12),
                    fontsize=7,
                )
            _exact = per_query(results[f"m7_recall_exact_k10_n{_count}"])[0]
            _ax.axvline(_exact, color="#7f7f7f", linestyle="--", label="Exact search latency")
            _ax.set_title(_title, fontsize=10)
            _ax.set_xlabel("Median latency per query (ms, lower is better)")
            _ax.set_ylabel("Recall@k (higher is better)")
            _ax.tick_params(labelleft=True)
            _ax.set_ylim(0, 1.05)
            _ax.set_xlim(left=0, right=_exact * 1.18)
            _ax.legend(fontsize=8, loc="lower right")
            _ax.grid(linestyle="--", alpha=0.35)
        _fig1.suptitle("Chart 1: Recall and Latency of the ANN Index Against Exact Search")
        _fig1.tight_layout()
        _chart1 = _fig1

    _chart1
    return


@app.cell
def _(mo, per_query, plt, results):
    if "m7_build_ivf_n160" not in results:
        _chart2 = mo.md("Chart 2 renders once the cost results are available.")
    else:
        _counts = [160, 1000, 3000]
        _builds = [results[f"m7_build_ivf_n{_count}"] for _count in _counts]
        _configs = [_build["config"] for _build in _builds]
        _embeddings = [results[f"m7_embedding_n{_count}"] for _count in _counts]
        _panels = [
            (
                "Time to prepare",
                "ms (log scale, lower is better)",
                [
                    ("Embedding", [_run["median_ms"] for _run in _embeddings], "#2ca02c"),
                    (
                        "Storing vectors (one run)",
                        [_c["store_build_ms_once"] for _c in _configs],
                        "#1f77b4",
                    ),
                    ("Building IVF-Flat", [_run["median_ms"] for _run in _builds], "#ff7f0e"),
                ],
            ),
            (
                "Size on disk",
                "KiB (log scale, lower is better)",
                [
                    (
                        "Vectors (used by both)",
                        [_c["store_bytes"] / 1024 for _c in _configs],
                        "#1f77b4",
                    ),
                    ("IVF-Flat extra", [_c["ivf_bytes"] / 1024 for _c in _configs], "#ff7f0e"),
                ],
            ),
            (
                "Peak Python memory",
                "KiB (log scale, lower is better)",
                [
                    ("Exact search", [_c["exact_search_peak_kib"] for _c in _configs], "#1f77b4"),
                    (
                        "IVF-Flat search, nprobe 4",
                        [_c["ivf_search_peak_kib"] for _c in _configs],
                        "#ff7f0e",
                    ),
                    ("Building IVF-Flat", [_c["build_peak_kib"] for _c in _configs], "#d62728"),
                ],
            ),
        ]
        _fig2, _axes = plt.subplots(1, 3, figsize=(15, 4.6))
        for _ax, (_title, _label, _series) in zip(_axes, _panels, strict=True):
            _width = 0.8 / len(_series)
            for _index, (_name, _values, _color) in enumerate(_series):
                _bars = _ax.bar(
                    [_x + (_index - (len(_series) - 1) / 2) * _width for _x in range(3)],
                    _values,
                    width=_width,
                    color=_color,
                    label=_name,
                )
                _ax.bar_label(_bars, fmt="{:,.0f}", fontsize=7, padding=2)
            _ax.set_yscale("log")
            _ax.margins(y=0.3)
            _ax.set_xticks(range(3))
            _ax.set_xticklabels([f"{_count:,}" for _count in _counts])
            _ax.set_xlabel("Stored vectors")
            _ax.set_ylabel(_label)
            _ax.set_title(_title, fontsize=10)
            _ax.legend(fontsize=8, loc="upper left")
            _ax.grid(axis="y", linestyle="--", alpha=0.35)
        _fig2.suptitle("Chart 2: Cost of Embeddings and of the ANN Index")
        _fig2.tight_layout()
        _chart2 = _fig2

    _chart2
    return


@app.cell
def _(mo, per_query, plt, results):
    if "m7_hybrid_exact_pre_all" not in results:
        _chart3 = mo.md("Chart 3 renders once the hybrid results are available.")
    else:
        _filters = ["all", "third", "tenth", "hundredth"]
        _modes = [
            ("exact", "pre", "Exact, SQL first", "#1f77b4"),
            ("exact", "post", "Exact, SQL last", "#aec7e8"),
            ("ann", "pre", "ANN, SQL first", "#ff7f0e"),
            ("ann", "post", "ANN, SQL last", "#ffbb78"),
        ]
        _fig3, _ax3 = plt.subplots(figsize=(11, 5))
        for _index, (_mode, _strategy, _name, _color) in enumerate(_modes):
            _runs = [results[f"m7_hybrid_{_mode}_{_strategy}_{_filter}"] for _filter in _filters]
            _bars = _ax3.bar(
                [_x + (_index - 1.5) * 0.2 for _x in range(len(_filters))],
                [per_query(_run)[0] for _run in _runs],
                yerr=[per_query(_run)[1] for _run in _runs],
                capsize=2,
                width=0.2,
                color=_color,
                label=_name,
            )
            _ax3.bar_label(
                _bars,
                labels=[
                    f"{per_query(_run)[0]:.0f}\nR {_run['config']['recall_at_k']:.2f}"
                    for _run in _runs
                ],
                fontsize=7,
                padding=2,
            )
        _shares = [results[f"m7_hybrid_exact_pre_{_filter}"]["config"] for _filter in _filters]
        _ax3.set_xticks(range(len(_filters)))
        _ax3.set_xticklabels(
            [f"{_c['selectivity']:.1%} ({_c['rows_matching']:,} rows)" for _c in _shares]
        )
        _ax3.set_xlabel("Tickets that satisfy the SQL condition")
        _ax3.set_ylabel("Median latency per query (ms, lower is better)")
        _ax3.set_title("Chart 3: Hybrid Search Latency by Filter Selectivity (R = Recall@10)")
        _ax3.margins(y=0.15)
        _ax3.legend(fontsize=8, loc="upper left")
        _ax3.grid(axis="y", linestyle="--", alpha=0.35)
        _fig3.tight_layout()
        _chart3 = _fig3

    _chart3
    return


@app.cell
def _(mo, per_query, results):
    if (
        not {"m7_recall_exact_k10_n3000", "m7_hybrid_exact_pre_all", "m7_build_ivf_n3000"}
        | {"m7_dimension_exact_d32", "m7_dimension_ivf_flat_d128"}
        <= results.keys()
    ):
        _findings = mo.md("")
    else:

        def _ms(name):
            return per_query(results[name])[0]

        def _recall(name):
            return results[name]["config"]["recall_at_k"]

        _exact = _ms("m7_recall_exact_k10_n3000")
        _build = results["m7_build_ivf_n3000"]
        _findings = mo.md(
            f"""
## Findings

- **Recall and speed**: on 3,000 tickets, reading 4 of 16 clusters took
  `{_ms("m7_recall_ivf_p4_k10_n3000"):.0f}` ms against `{_exact:.0f}` ms for exact search, with
  Recall@10 of `{_recall("m7_recall_ivf_p4_k10_n3000"):.2f}`. Reading 1 cluster took
  `{_ms("m7_recall_ivf_p1_k10_n3000"):.0f}` ms with Recall@10 of
  `{_recall("m7_recall_ivf_p1_k10_n3000"):.2f}`. Reading all 16 gives the exact answer without
  any time saved.
- **Small collections**: on 160 articles exact search needs only
  `{_ms("m7_recall_exact_k10_n160"):.0f}` ms, and 4 clusters reach a Recall@10 of
  `{_recall("m7_recall_ivf_p4_k10_n160"):.2f}`.
- **Cost**: building the index for 3,000 vectors took `{_build["median_ms"] / 1000:.1f}` s and
  added `{_build["config"]["ivf_bytes"] / 1024:.0f}` KiB to
  `{_build["config"]["store_bytes"] / 1024:,.0f}` KiB of vectors.
- **Hybrid search**: when 1.5% of the tickets match, running the SQL first and scoring only
  those rows took `{_ms("m7_hybrid_exact_pre_hundredth"):.0f}` ms and is exact. ANN search took
  `{_ms("m7_hybrid_ann_pre_hundredth"):.0f}` ms with Recall@10 of
  `{_recall("m7_hybrid_ann_pre_hundredth"):.2f}`. Without a condition the order is reversed:
  `{_ms("m7_hybrid_exact_pre_all"):.0f}` ms exact against
  `{_ms("m7_hybrid_ann_post_all"):.0f}` ms for ANN with SQL last.
- **Dimensions**: going from 32 to 128 dimensions on 1,000 tickets raised exact search from
  `{_ms("m7_dimension_exact_d32"):.0f}` to `{_ms("m7_dimension_exact_d128"):.0f}` ms and
  4-cluster ANN search from `{_ms("m7_dimension_ivf_flat_d32"):.0f}` to
  `{_ms("m7_dimension_ivf_flat_d128"):.0f}` ms, with Recall@10 moving from
  `{_recall("m7_dimension_ivf_flat_d32"):.2f}` to
  `{_recall("m7_dimension_ivf_flat_d128"):.2f}`.
"""
        )

    _findings
    return


if __name__ == "__main__":
    app.run()
