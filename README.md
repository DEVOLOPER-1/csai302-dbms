# csai302-dbms

Custom database management system (`dbcore`) and support-ticket workload (`ticketdesk`) for CSAI 302. This repository currently contains scaffolding for Milestones M1 and M2; engine logic is not built yet.

## Prerequisites

- Python 3.14
- `uv` package manager

## Setup

```bash
uv python pin 3.14
uv sync --all-groups
```

## Running checks

```bash
uv run pytest
uv run ruff check .
uv run ruff format --check .
uv run ty check
```

To run the starter notebook after syncing the notebook group:

```bash
uv sync --group notebooks
uv run marimo edit notebooks/01_explore_synthetic_tickets.py
```

## Documentation

- [Project idea and workload](file:///home/youssef/projects/ADB_project/docs/project-idea.md)
- [System architecture](file:///home/youssef/projects/ADB_project/docs/architecture.md)
- [Design decisions and open questions](file:///home/youssef/projects/ADB_project/docs/design-decisions.md)
- [Benchmarking protocol](file:///home/youssef/projects/ADB_project/docs/benchmarking.md)
- [M1 storage milestone](file:///home/youssef/projects/ADB_project/docs/milestones/m1-storage.md)
- [M2 indexing milestone](file:///home/youssef/projects/ADB_project/docs/milestones/m2-indexing.md)

## Contributing and git workflow

Work happens on short-lived feature branches off `main` and merges via pull requests after CI passes. Use conventional commit prefixes (`chore:`, `docs:`, `feat:`, `fix:`, `test:`, `bench:`). Tag each completed milestone on `main` as `m1-final` through `m6-final`.
