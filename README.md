# csai302-dbms
[![CI](https://github.com/DEVOLOPER-1/csai302-dbms/actions/workflows/ci.yml/badge.svg)](https://github.com/DEVOLOPER-1/csai302-dbms/actions/workflows/ci.yml)

Custom database management system (`dbcore`) and support-ticket workload (`ticketdesk`) for CSAI 302. This repository currently holds scaffolding for Milestones M1 and M2; engine logic is not built yet.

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
uv run pytest                                             # Run unit and boundary tests
uv run ruff check .                                       # Lint codebase
uv run ruff format --check .                              # Check code formatting
uv run ty check                                           # Static type check src/
uv run marimo edit notebooks/01_explore_tickets.py        # Open data exploration notebook
```

## Where to start in the code

- `src/dbcore/`: Custom DBMS engine (storage, buffer pool, layouts, indexing, security hooks, query execution). Never imports `ticketdesk` or external databases.
- `src/ticketdesk/`: EVA support-ticket schemas, KB loaders, and planned triage agent acting as a client of `dbcore`.

## Documentation

- [Project idea and workload](docs/project-idea.md)
- [System architecture](docs/architecture.md)
- [Design decisions and open questions](docs/design-decisions.md)
- [Benchmarking protocol](docs/benchmarking.md)
- [M1 storage milestone](docs/milestones/m1-storage.md)
- [M2 indexing milestone](docs/milestones/m2-indexing.md)

## Contributing and git workflow

Create a short-lived branch off `main` for each feature, run `uv run pytest`, `uv run ruff check .`, and `uv run ty check`, and open a pull request. Use conventional commits (`chore:`, `docs:`, `feat:`, `fix:`, `test:`, `bench:`) and tag completed milestones `m1-final` through `m6-final`.
