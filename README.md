# csai302-dbms
[![CI](https://github.com/DEVOLOPER-1/csai302-dbms/actions/workflows/ci.yml/badge.svg)](https://github.com/DEVOLOPER-1/csai302-dbms/actions/workflows/ci.yml)

Custom database management system (`dbcore`) and EVA customer-support triage workload (`ticketdesk`) for CSAI 302. Milestones M1 through M6 and optional Bonus M7 are completed, including the formal technical report (`docs/report/final-technical-report.pdf`) and the live Dual-UI web app (`ticketdesk.web`) with OpenRouter free-model routing and real-time `dbcore` benchmarking.

## Quick start

Install `uv` if missing (`curl -LsSf https://astral.sh/uv/install.sh | sh`), then clone and sync Python 3.14 plus all dependencies:

```bash
git clone https://github.com/DEVOLOPER-1/csai302-dbms.git
cd csai302-dbms
uv sync
uv run pytest
```

`uv sync` creates `.venv` with Python 3.14, `sqlalchemy`, `alembic`, dev tools, and notebook dependencies.

## Daily commands

```bash
uv run pytest                                             # Run unit and integration tests
uv run ruff check .                                       # Lint codebase
uv run ruff format --check .                              # Check code formatting
uv run ty check                                           # Static type check src/
uv run python scripts/check_docs_style.py --strict        # Check markdown documentation style
uv run python benchmarks/m1_storage_bench.py --seed 302   # Run M1 storage benchmarks (5 runs)
uv run python benchmarks/m2_indexing_bench.py --seed 302  # Run M2 indexing benchmarks (5 runs)
uv run python benchmarks/m3_query_bench.py --seed 302     # Run M3 query benchmarks (5 runs)
uv run python benchmarks/m4_tx_bench.py --seed 302        # Run M4 transaction benchmarks (5 runs)
uv run python benchmarks/m5_distributed_bench.py --seed 302 # Run M5 distributed benchmarks (5 runs)
uv run python benchmarks/m7_vector_ann_bench.py --seed 302 # Run M7 vector and hybrid search benchmarks (5 runs)
uv run python benchmarks/m6_e2e_bench.py --seed 302       # Run M6 end-to-end benchmarks (5 runs)
uv run python -m ticketdesk.web --port 8080               # Launch Dual-UI Agent (/) & Live DB Monitor (/monitor)
uv run marimo edit notebooks/01_explore_tickets.py        # Open data exploration notebook
uv run marimo edit notebooks/02_m1_storage_benchmarks.py  # Open M1 benchmark results notebook
uv run marimo edit notebooks/03_m2_indexing_benchmarks.py # Open M2 benchmark results notebook
uv run marimo edit notebooks/04_m3_query_benchmarks.py    # Open M3 benchmark results notebook
uv run marimo edit notebooks/05_m4_tx_benchmarks.py       # Open M4 benchmark results notebook
uv run marimo edit notebooks/06_m5_distributed_benchmarks.py # Open M5 benchmark results notebook
uv run marimo edit notebooks/08_m7_vector_ann_benchmarks.py # Open M7 benchmark results notebook
uv run marimo edit notebooks/07_m6_system_synthesis.py    # Open M6 synthesis notebook
```

## M6 reproducibility

The end-to-end benchmark uses seed `302`, one warm-up run, and five measured runs:

```bash
uv run pytest tests/integration/test_m6_end_to_end.py
uv run python benchmarks/m6_e2e_bench.py --seed 302
uv run marimo check notebooks/07_m6_system_synthesis.py
uv run python notebooks/07_m6_system_synthesis.py
```

Raw M6 outputs are JSON files under `benchmarks/results/m6_*.json`. Every scenario
records the environment, command, five wall-clock runs, throughput, and correctness checks.

## Live Dual-UI web app (OpenRouter + real-time dbcore monitor)

Set `openrouterKey` in `.env` (see `.env.example`; `.env` is git-ignored) and start the local server:

```bash
uv run python -m ticketdesk.web --port 8080
```

Open `http://127.0.0.1:8080/` (UI 1: Agent Query Console) and `http://127.0.0.1:8080/monitor` (UI 2: Live DB & Phase Benchmark Monitor via SSE) side by side. UI 1 forwards queries to OpenRouter (`openrouter/free` with automatic free-model fallback), and UI 2 streams live phase timings (`OpenRouter Plan` -> `Embedding` -> `Vector Search` -> `dbcore Read` -> `OpenRouter Decision` -> `dbcore ACID Write & WAL`), `BufferPool` metrics, WAL LSNs, and table mutations.

## Where to start in the code

- `src/dbcore/`: Custom stdlib-only DBMS engine (storage, buffer pool, layouts, indexing, security hooks, query execution, ORM dialect, MVCC/2PL/WAL/ARIES transactions, Raft/2PC distributed layer, and exact + IVF-Flat vector search). Never imports `ticketdesk` or external databases.
- `src/ticketdesk/`: EVA support-ticket schemas, KB loaders, SQLAlchemy ORM models, offline HMAS-MoE `TriagePipeline`, OpenRouter free-model client (`agent/openrouter.py`), and the live Dual-UI web app (`web/`).

## Documentation

- [Formal technical report (PDF)](docs/report/final-technical-report.pdf) and [Markdown](docs/report/final-technical-report.md)
- [Week 15 live demo runbook](docs/demo-runbook.md) and [Final presentation decks](docs/presentations/README.md)
- [Project idea and workload](docs/project-idea.md)
- [System architecture](docs/architecture.md)
- [Design decisions and open questions](docs/design-decisions.md)
- [Benchmarking protocol](docs/benchmarking.md)
- [M1 storage milestone](docs/milestones/m1-storage.md)
- [M2 indexing milestone](docs/milestones/m2-indexing.md)
- [M3 query processing milestone](docs/milestones/m3-query-processing.md)
- [M4 transactions and recovery milestone](docs/milestones/m4-transactions-recovery.md)
- [M5 distributed and vector baseline milestone](docs/milestones/m5-distributed-vector.md)
- [M6 integration and report milestone](docs/milestones/m6-integration-report.md)
- [M7 optional bonus vector ANN milestone](docs/milestones/m7-bonus-vector-ann.md)

## Contributing and git workflow

Create a short-lived branch off `main` for each issue, run `uv run pytest`, `uv run ruff check .`, `uv run ruff format --check .`, and `uv run ty check`, and open a pull request. Use conventional commits (`chore:`, `docs:`, `feat:`, `fix:`, `test:`, `bench:`) and tag completed milestones `m1-final` through `m6-final`.
