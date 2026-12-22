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
    paths = sorted(Path("benchmarks/results").glob("m4_*.json"))
    results = {path.stem: json.loads(path.read_text(encoding="utf-8")) for path in paths}

    if not results:
        overview = mo.md(
            "No M4 benchmark JSON files found under `benchmarks/results/m4_*.json`. "
            "Run `uv run python benchmarks/m4_tx_bench.py --seed 302` first."
        )
    else:
        first = next(iter(results.values()))
        environment = first["environment"]
        checks = [check for result in results.values() for check in result["correctness"]]
        ram = (
            f"{environment['total_ram_bytes'] / 1024**3:.1f} GiB RAM, "
            if environment.get("total_ram_bytes")
            else ""
        )
        overview = mo.md(
            f"""
# M4 Transaction and Recovery Benchmark Results

- **Protocol**: {first["warmup_runs"]} warm-up + {first["measured_runs"]} measured runs |
  **Seed**: `{first["seed"]}` | **Files**: `{len(results)}`
- **Environment**: {environment["os_system"]} {environment["os_release"]}
  ({environment["machine"]}), {environment["cpu_count"]} CPUs, {ram}
  Python {environment["python_version"]}, commit `{environment["git_commit"]}`
- **Command**: `{" ".join(first["command"])}`
- **Correctness**: `{sum(check["passed"] for check in checks)}/{len(checks)}` checks passed
"""
        )

    overview
    return (results,)


@app.cell
def _(mo, pl, results):
    if results:
        concurrency = [
            {
                "worker_threads": result["config"]["worker_threads"],
                "throughput_tx_sec": result["throughput_ops_per_sec"],
                "committed": result["config"].get("committed", 0),
                "aborted": result["config"].get("aborted", 0),
                "deadlocks": result["config"].get("deadlocks", 0),
                "median_ms": result["median_ms"],
                "p95_ms": result["p95_ms"],
                "correctness": (
                    "PASS" if all(check["passed"] for check in result["correctness"]) else "FAIL"
                ),
            }
            for name, result in sorted(results.items())
            if result["config"]["suite"] == "1_concurrent_throughput"
        ]
        contention = [
            {
                "contending": result["config"]["contention"],
                "isolation": result["config"]["isolation_level"],
                "median_ms": result["median_ms"],
                "p95_ms": result["p95_ms"],
                "throughput_tx_sec": result["throughput_ops_per_sec"],
                "aborted": result["config"].get("aborted", 0),
                "deadlocks": result["config"].get("deadlocks", 0),
                "correctness": (
                    "PASS" if all(check["passed"] for check in result["correctness"]) else "FAIL"
                ),
            }
            for name, result in sorted(results.items())
            if result["config"]["suite"] == "2_contention_deadlocks"
        ]
        recovery = [
            {
                "log_operations": result["config"]["log_operations"],
                "median_ms": result["median_ms"],
                "redo_applied": result["config"].get("redo_applied", 0),
                "undo_applied": result["config"].get("undo_applied", 0),
                "correctness": (
                    "PASS" if all(check["passed"] for check in result["correctness"]) else "FAIL"
                ),
            }
            for name, result in sorted(results.items())
            if result["config"]["suite"] == "3_aries_recovery"
        ]

        tables = mo.vstack(
            [
                mo.md("## Concurrent throughput"),
                pl.DataFrame(concurrency),
                mo.md("## Contention and isolation"),
                pl.DataFrame(contention),
                mo.md("## ARIES recovery"),
                pl.DataFrame(recovery),
            ]
        )
    else:
        tables = mo.md("No M4 benchmark tables available.")

    tables
    return


@app.cell
def _(mo, plt, results):
    _throughput = [
        result
        for result in results.values()
        if result["config"]["suite"] == "1_concurrent_throughput"
    ]
    if _throughput:
        _throughput.sort(key=lambda result: result["config"]["worker_threads"])
        _threads = [result["config"]["worker_threads"] for result in _throughput]
        _fig, _axes = plt.subplots(1, 2, figsize=(12, 4.5))
        _axes[0].plot(
            _threads,
            [result["throughput_ops_per_sec"] for result in _throughput],
            marker="o",
        )
        _axes[0].set(
            xlabel="Worker threads",
            ylabel="Transactions per second",
            title="Throughput vs thread count",
        )
        _axes[0].grid(linestyle="--", alpha=0.35)
        _abort_rates = [
            (result["config"].get("aborted", 0) / result["config"]["transactions_per_run"] * 100)
            for result in _throughput
        ]
        _axes[1].plot(_threads, _abort_rates, marker="o", color="#d62728")
        _axes[1].set(
            xlabel="Worker threads",
            ylabel="Abort rate (%)",
            title="Abort and deadlock rate vs thread count",
        )
        _axes[1].grid(linestyle="--", alpha=0.35)
        _fig.suptitle("Chart 1: Concurrent Transaction Throughput")
        _fig.tight_layout()
        chart1 = _fig
    else:
        chart1 = mo.md("Chart 1 renders after concurrency results are available.")

    chart1
    return


@app.cell
def _(mo, plt, results):
    _contention = [
        result
        for result in results.values()
        if result["config"]["suite"] == "2_contention_deadlocks"
    ]
    if _contention:
        _isolations = ("READ_COMMITTED", "REPEATABLE_READ", "SERIALIZABLE")
        _fig, _axes = plt.subplots(1, 2, figsize=(12, 4.5))
        for _column, _contending in enumerate(("low", "high")):
            _subset = [
                result for result in _contention if result["config"]["contention"] == _contending
            ]
            _by_isolation = {result["config"]["isolation_level"]: result for result in _subset}
            _means = [
                _by_isolation[name]["median_ms"] for name in _isolations if name in _by_isolation
            ]
            _labels = [
                name.replace("_", " ").title() for name in _isolations if name in _by_isolation
            ]
            _axes[_column].bar(
                _labels,
                _means,
                color=["#1f77b4", "#ff7f0e", "#2ca02c"][: len(_means)],
            )
            _axes[_column].set(
                ylabel="Median transaction batch latency (ms)",
                title=f"{_contending.title()} contention",
            )
            _axes[_column].tick_params(axis="x", rotation=20)
            _axes[_column].grid(axis="y", linestyle="--", alpha=0.35)
        _fig.suptitle("Chart 2: Isolation-Level Overhead by Contention")
        _fig.tight_layout()
        chart2 = _fig
    else:
        chart2 = mo.md("Chart 2 renders after contention results are available.")

    chart2
    return


@app.cell
def _(mo, plt, results):
    _recovery = [
        result for result in results.values() if result["config"]["suite"] == "3_aries_recovery"
    ]
    if _recovery:
        _recovery.sort(key=lambda result: result["config"]["log_operations"])
        _operations = [result["config"]["log_operations"] for result in _recovery]
        _durations = [result["median_ms"] for result in _recovery]
        _fig, _axis = plt.subplots(figsize=(8, 4.5))
        _bars = _axis.bar([str(value) for value in _operations], _durations, color="#9467bd")
        _axis.bar_label(_bars, fmt="{:.2f} ms", padding=3)
        _axis.set(
            xlabel="WAL operations",
            ylabel="ARIES recovery duration (ms)",
            title="Recovery duration vs WAL log size",
        )
        _axis.grid(axis="y", linestyle="--", alpha=0.35)
        _fig.tight_layout()
        chart3 = _fig
    else:
        chart3 = mo.md("Chart 3 renders after recovery results are available.")

    chart3
    return


if __name__ == "__main__":
    app.run()
