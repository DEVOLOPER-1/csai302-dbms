# Exploration notebooks

Notebooks in this directory inspect synthetic datasets from `data/` and plot benchmark outputs from `benchmarks/results/`. Engine logic, query parsers, and benchmark loops belong in `src/` and `benchmarks/`, never in notebooks.

## Setup and launch

Install the `notebooks` dependency group (`marimo`, `polars`, and `matplotlib`) and open the starter notebook:

```bash
uv sync --group notebooks
uv run marimo edit notebooks/01_explore_synthetic_tickets.py
```

Number notebooks sequentially (`01_`, `02_`, ...).
