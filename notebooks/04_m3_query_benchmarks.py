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
    _paths = sorted(Path("benchmarks/results").glob("m3_*.json"))
    if not _paths:
        m3_df = None
        plans_md = ""
        _overview = mo.md(
            "No M3 benchmark JSON files found under `benchmarks/results/m3_*.json`. "
            "Run `uv run python -m benchmarks.m3_query_bench --seed 302` first."
        )
    else:
        _rows = []
        _plan_blocks = []
        _env = {}
        _meta = {}
        _passed = 0
        _total = 0
        for _path in _paths:
            _payload = json.loads(_path.read_text(encoding="utf-8"))
            _cfg = _payload.get("config", {})
            _checks = _payload.get("correctness", [])
            _ok = bool(_checks) and all(_c.get("passed", False) for _c in _checks)
            _total += len(_checks)
            _passed += sum(1 for _c in _checks if _c.get("passed", False))
            if not _env:
                _env = _payload.get("environment", {})
                _meta = _payload
            if _cfg.get("explain_ascii") and _cfg.get("suite") == "optimizer_cost":
                _plan_blocks.append(
                    f"### {_cfg['query_label']} (est_cost={_cfg['estimated_cost']}, "
                    f"mean={_payload['mean_ms']} ms)\n```text\n{_cfg['explain_ascii']}\n```"
                )
            _rows.append(
                {
                    "name": _payload["name"],
                    "suite": str(_cfg.get("suite", "")),
                    "label": str(
                        _cfg.get("dataset")
                        or _cfg.get("query_label")
                        or _cfg.get("query_name")
                        or "-"
                    ),
                    "variant": str(
                        _cfg.get("mode")
                        or _cfg.get("algorithm")
                        or _cfg.get("root_operator")
                        or "-"
                    ),
                    "estimated_cost": float(_cfg.get("estimated_cost", 0.0)),
                    "mean_ms": float(_payload["mean_ms"]),
                    "stdev_ms": float(_payload["stdev_ms"]),
                    "median_ms": float(_payload["median_ms"]),
                    "p95_ms": float(_payload["p95_ms"]),
                    "throughput_ops_s": float(_payload["throughput_ops_per_sec"]),
                    "correctness": "PASS" if _ok else "FAIL",
                }
            )
        m3_df = pl.DataFrame(_rows).sort(["suite", "label", "variant"])
        plans_md = "\n\n".join(_plan_blocks)
        _ram = (
            f"{_env['total_ram_bytes'] / (1024**3):.1f} GiB"
            if _env.get("total_ram_bytes")
            else "unknown"
        )
        _overview = mo.vstack(
            [
                mo.md(
                    f"# M3 query processing benchmarks\n\n"
                    f"- Host: `{_env.get('os_system')} {_env.get('os_release')}` "
                    f"({_env.get('cpu_count')} CPUs, {_ram}, "
                    f"Python `{_env.get('python_version')}`)\n"
                    f"- Protocol: `{_meta.get('warmup_runs')}` warm-up + "
                    f"`{_meta.get('measured_runs')}` measured runs, seed `{_meta.get('seed')}`\n"
                    f"- Correctness: `{_passed}/{_total}` passed across `{len(_paths)}` files"
                ),
                m3_df,
            ]
        )
    _overview
    return m3_df, plans_md


@app.cell
def _(m3_df, mo, pl, plt):
    if m3_df is None:
        _view = mo.md("No M3 results to plot.")
    else:
        _join_df = m3_df.filter(pl.col("suite") == "join_algorithms")
        _datasets = _join_df["label"].unique().sort().to_list()
        _algos = ["hash_join", "sort_merge", "nested_loop"]
        _lookup = {(r["label"], r["variant"]): r["mean_ms"] for r in _join_df.iter_rows(named=True)}
        _fig, _ax = plt.subplots(figsize=(8, 4))
        _w = 0.25
        _xs = list(range(len(_datasets)))
        for _idx, _algo in enumerate(_algos):
            _offsets = [x + (_idx - 1) * _w for x in _xs]
            _vals = [_lookup.get((ds, _algo), 0.0) for ds in _datasets]
            _ax.bar(_offsets, _vals, width=_w, label=_algo)
        _ax.set_yscale("log")
        _ax.set_xticks(_xs)
        _ax.set_xticklabels(_datasets)
        _ax.set_ylabel("Mean wall-clock time (ms, log scale)")
        _ax.set_title("M3 join algorithms: Hash vs Sort-Merge vs Nested Loop")
        _ax.legend()
        _fig.tight_layout()
        _view = _fig
    _view
    return


@app.cell
def _(m3_df, mo, pl, plt):
    if m3_df is None:
        _view = mo.md("No M3 results to plot.")
    else:
        _sel_df = m3_df.filter(pl.col("suite") == "vectorized_vs_row")
        _q_df = m3_df.filter(pl.col("suite") == "tpch_and_eva")

        _fig, (_ax1, _ax2) = plt.subplots(1, 2, figsize=(11, 4))

        _datasets = _sel_df["label"].unique().sort().to_list()
        _modes = ["row_at_a_time", "vectorized"]
        _slookup = {(r["label"], r["variant"]): r["mean_ms"] for r in _sel_df.iter_rows(named=True)}
        _xs = list(range(len(_datasets)))
        for _idx, _mode in enumerate(_modes):
            _ax1.bar(
                [x + (_idx - 0.5) * 0.32 for x in _xs],
                [_slookup.get((ds, _mode), 0.0) for ds in _datasets],
                width=0.32,
                label=_mode,
            )
        _ax1.set_xticks(_xs)
        _ax1.set_xticklabels(_datasets)
        _ax1.set_ylabel("Mean wall-clock time (ms)")
        _ax1.set_title("SELECT filter: row-at-a-time vs vectorized")
        _ax1.legend()

        _qnames = _q_df["label"].to_list()
        _qmeans = _q_df["mean_ms"].to_list()
        _ax2.bar(_qnames, _qmeans)
        _ax2.set_ylabel("Mean wall-clock time (ms)")
        _ax2.set_title("Declared TPC-H (SF=0.01) & EVA join queries")
        _fig.tight_layout()
        _view = _fig
    _view
    return


@app.cell
def _(m3_df, mo, pl, plans_md, plt):
    if m3_df is None:
        _view = mo.md("No optimizer results to plot.")
    else:
        _opt_df = m3_df.filter(pl.col("suite") == "optimizer_cost")
        _fig, _ax = plt.subplots(figsize=(7, 4))
        _ax.scatter(_opt_df["estimated_cost"].to_list(), _opt_df["mean_ms"].to_list(), s=60)
        for _row in _opt_df.iter_rows(named=True):
            _ax.annotate(
                _row["label"],
                (_row["estimated_cost"], _row["mean_ms"]),
                textcoords="offset points",
                xytext=(6, 4),
            )
        _ax.set_xlabel("Optimizer estimated cost")
        _ax.set_ylabel("Measured mean wall-clock time (ms)")
        _ax.set_title("Optimizer estimated cost vs measured runtime")
        _fig.tight_layout()
        _view = mo.vstack([_fig, mo.md("## Chosen EXPLAIN plans\n\n" + plans_md)])
    _view
    return


if __name__ == "__main__":
    app.run()
