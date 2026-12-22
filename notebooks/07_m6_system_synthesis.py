import marimo

__generated_with = "0.25.2"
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
    _patterns = ("m1_*.json", "m2_*.json", "m3_*.json", "m4_*.json", "m5_*.json", "m6_*.json")
    _paths = sorted(
        path for pattern in _patterns for path in (Path("benchmarks/results")).glob(pattern)
    )
    results = {path.stem: json.loads(path.read_text(encoding="utf-8")) for path in _paths}
    if not results:
        overview = mo.md("No M1-M6 benchmark JSON files found.")
    else:
        _checks = [check for result in results.values() for check in result["correctness"]]
        overview = mo.md(
            f"""
    # M1-M6 System Synthesis

    - **Benchmark files**: `{len(results)}`
    - **Correctness**: `{sum(check["passed"] for check in _checks)}/{len(_checks)}` checks passed
    - **M6 command**: `uv run python benchmarks/m6_e2e_bench.py --seed 302`
    """
        )
    overview
    return (results,)


@app.cell
def _(mo, pl, results):
    _m6 = [
        {
            "name": name,
            "batch_size": result["config"].get("batch_size"),
            "cluster_nodes": result["config"].get("cluster_nodes"),
            "median_ms": result["median_ms"],
            "p95_ms": result["p95_ms"],
            "throughput": result["throughput_ops_per_sec"],
            "correctness": (
                "PASS" if all(check["passed"] for check in result["correctness"]) else "FAIL"
            ),
        }
        for name, result in sorted(results.items())
        if name.startswith("m6_e2e")
    ]
    _cross_milestone = [
        {
            "milestone": name.split("_", 1)[0].upper(),
            "scenario": name,
            "median_ms": result["median_ms"],
            "throughput": result["throughput_ops_per_sec"],
        }
        for name, result in sorted(results.items())
    ]
    tables = mo.vstack(
        [
            mo.md("## M6 end-to-end triage"),
            pl.DataFrame(_m6),
            mo.md("## Cross-milestone summary"),
            pl.DataFrame(_cross_milestone),
        ]
    )
    tables
    return


@app.cell
def _(mo, plt, results):
    _m6 = [result for name, result in results.items() if name.startswith("m6_e2e")]
    if _m6:
        _fig, _axis = plt.subplots(figsize=(8, 4.5))
        for _nodes in (1, 3):
            _subset = [result for result in _m6 if result["config"]["cluster_nodes"] == _nodes]
            _subset.sort(key=lambda result: result["config"]["batch_size"])
            _axis.plot(
                [result["config"]["batch_size"] for result in _subset],
                [result["throughput_ops_per_sec"] for result in _subset],
                marker="o",
                label=f"{_nodes}-node",
            )
        _axis.set(
            xlabel="Batch size",
            ylabel="Tickets per second",
            title="M6 end-to-end triage scalability",
        )
        _axis.legend()
        _axis.grid(linestyle="--", alpha=0.35)
        _fig.tight_layout()
        chart = _fig
    else:
        chart = mo.md("Run the M6 benchmark to populate the scalability chart.")
    chart
    return


if __name__ == "__main__":
    app.run()
