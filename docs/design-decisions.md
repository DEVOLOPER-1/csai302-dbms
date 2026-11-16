# Design decisions

The course brief requires settling seven implementation boundaries before writing large amounts of code. Unsettled topics are marked `Not decided` until confirmed with the instructor.

## Implementation boundaries

| Topic | Decision |
| --- | --- |
| Language and runtime | Python 3.14 (`requires-python = ">=3.14"`), pinned in `.python-version`, managed with `uv` and `uv.lock`. `dbcore` uses the Python standard library only in M1 and M2. For M3, the team chose SQLAlchemy (ORM layer) and Alembic (migrations) backed by a custom `dbcore` PEP 249 driver and SQLAlchemy dialect. |
| Storage format | Not decided. `ticketdesk` uses CSV and JSONL (`data/samples/`) only for importing initial workload files; `dbcore` stores tables in custom binary pages under `.dbdata/`. |
| Supported query subset | ORM layer and migrations decided: SQLAlchemy + Alembic routed through a custom `dbcore` PEP 249 (DB-API 2.0) driver and dialect into `dbcore` execution (no external database backend). Exact SQL-like grammar and JOIN scope: Not decided. |
| TPC-H scope | Not decided. |
| Transaction scope | Not decided. |
| Distributed scope | Not decided. |
| Measurement plan | Protocol decided from the course brief: 1 warm-up run followed by 5 measured runs via `benchmarks/harness.py`, reporting wall-clock ms, throughput, mean, standard deviation, median, p95 latency, environment metadata, and correctness checks. Specific dataset sizes and CLI flags are not decided. |

## Declared dependencies

All dependencies declared in `pyproject.toml`:

| Package | Group | Reason |
| --- | --- | --- |
| `sqlalchemy` | `project.dependencies` | M3 ORM API layer routed through a custom `dbcore` dialect and DB-API 2.0 driver. |
| `alembic` | `project.dependencies` | M3 schema migration runner executed against `dbcore` via the custom dialect. |
| `pytest` | `dev` | Runs unit and integration test suites. |
| `pytest-cov` | `dev` | Measures test line coverage across `src/dbcore` and `src/ticketdesk`. |
| `hypothesis` | `dev` | Runs property-based tests for M2 B+ Tree and LSM Tree invariants. |
| `ruff` | `dev` | Enforces Python linting and formatting rules. |
| `ty` | `dev` | Performs static type checking on `src/` under Python 3.14. |
| `pre-commit` | `dev` | Runs local lint, format, and type checks before commits. |
| `marimo` | `notebooks` | Renders reactive Python notebooks for exploring data and benchmark plots. |
| `polars` | `notebooks` | Loads CSV and benchmark JSON tables inside exploration notebooks. |
| `matplotlib` | `notebooks` | Plots distributions and benchmark comparisons in notebooks. |

M1 and M2 storage and indexing implementations in `src/dbcore/` remain standard-library only; `sqlalchemy` and `alembic` will be exercised starting in M3.

## Open questions for the instructor

1. Which third-party libraries are permitted for M2-M5, specifically confirming `sqlalchemy` and `alembic` for the M3 ORM/migrations layer, `numpy` or `pyarrow` for M3 vectorized execution, and `cryptography` or standard-library hashing for the M2 encryption hook?
2. What exact SQL-like grammar and DDL/DML subset must the custom `dbcore` dialect support for M3?
3. Which TPC-H queries and scale factor are expected for M3 evaluation?
4. Which isolation levels, lock modes, and crash points define the required M4 ARIES recovery scope?
5. How many nodes, what replication factor, and which Raft log scope are required for M5?
6. Does the EVA retail customer-support dataset (`data/samples/tickets.csv`, `tickets_labeled.csv`, `kb_articles.jsonl`) satisfy all workload requirements alongside the separate M3 TPC-H queries?
