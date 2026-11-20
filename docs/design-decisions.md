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

## M2 index selection rule

`dbcore.indexing.selector.IndexSelector` deterministically chooses between `BPlusTreeIndex` (`"bptree"`) and `LSMTreeIndex` (`"lsm"`) without coupling `dbcore` to application schemas. When workload traits overlap, rules evaluate in strict precedence order:

1. Range-scan priority: If `workload == WorkloadHint.RANGE_SCAN` or `range_queries_required=True`, select `"bptree"` so sequential leaf-sibling scans avoid multi-SSTable merge sorting.
2. Append and write-heavy ingestion: Otherwise, if `workload == WorkloadHint.WRITE_HEAVY`, `append_only=True`, or `write_ratio >= 0.6`, select `"lsm"` so sequential MemTable and SSTable flushes avoid random page splits.
3. Read-heavy and mixed default: Otherwise (`READ_HEAVY`, `MIXED`, or `write_ratio < 0.6`), select `"bptree"` for bounded $O(\log_B N)$ point lookups and predictable latency without background compaction.

### Decision matrix

| Workload input | Chosen index | Rationale |
| --- | --- | --- |
| `READ_HEAVY` / `write_ratio < 0.6` | `"bptree"` | Single root-to-leaf path bounds point-lookup latency without SSTable fan-out. |
| `RANGE_SCAN` / `range_queries_required=True` | `"bptree"` | Linked leaf pages support sequential range scans without merge-sorting runs. |
| `WRITE_HEAVY` (`range_queries_required=False`) | `"lsm"` | Sequential MemTable appends and immutable SSTable flushes maximize write throughput. |
| `append_only=True` (`range_queries_required=False`) | `"lsm"` | Pure append streams avoid in-place updates and random B+ Tree page splits. |
| `MIXED` (`range_queries_required=False`) | `"bptree"` | Balanced read/write access avoids compaction-induced read tail latency. |

### Conceptual mapping to the EVA workload

| Access archetype | `ticketdesk` tables | Selector signals | Chosen index |
| --- | --- | --- | --- |
| Key and time-range queries | `tickets` | `RANGE_SCAN` / `range_queries_required=True` (`created_at`) | `"bptree"` |
| Mutable point-lookup records | `ticket_labels`, `customers`, `kb_documents` | `READ_HEAVY` or `MIXED`, `append_only=False` (in-place updates) | `"bptree"` |
| Append-only triage audit logs | `ticket_events`, `agent_actions` | `WRITE_HEAVY` / `append_only=True`, `range_queries_required=False` | `"lsm"` |

Consistent with `docs/project-idea.md`, this rule serves as our M2 analytical baseline and will be validated experimentally in M2 benchmarks (`#11`) across lookup latency, insert throughput, and index size at scales exceeding buffer-pool and MemTable capacity.

## Open questions for the instructor

1. Which third-party libraries are permitted for M2-M5, specifically confirming `sqlalchemy` and `alembic` for the M3 ORM/migrations layer, `numpy` or `pyarrow` for M3 vectorized execution, and `cryptography` or standard-library hashing for the M2 encryption hook?
2. What exact SQL-like grammar and DDL/DML subset must the custom `dbcore` dialect support for M3?
3. Which TPC-H queries and scale factor are expected for M3 evaluation?
4. Which isolation levels, lock modes, and crash points define the required M4 ARIES recovery scope?
5. How many nodes, what replication factor, and which Raft log scope are required for M5?
6. Does the EVA retail customer-support dataset (`data/samples/tickets.csv`, `tickets_labeled.csv`, `kb_articles.jsonl`) satisfy all workload requirements alongside the separate M3 TPC-H queries?
