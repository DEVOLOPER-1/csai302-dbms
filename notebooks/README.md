# Exploration notebooks

Notebooks in this directory inspect datasets from `data/` and plot benchmark outputs from `benchmarks/results/`. Engine logic, query parsers, and benchmark loops belong in `src/` and `benchmarks/`, never in notebooks.

## Setup and launch

Run `uv sync` to install the `notebooks` dependency group (`marimo`, `polars`, and `matplotlib`), then open the starter notebook:

```bash
uv run marimo edit notebooks/01_explore_tickets.py
```

Number notebooks sequentially (`01_`, `02_`, ...).
