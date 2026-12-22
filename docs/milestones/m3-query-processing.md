# Milestone 3: query processing engine

Status: Completed.

Internal deadline: end of Week 10. Rubric weight: 20 marks out of 100.

## Requirements from the course brief

- ORM-based API layer routed to the custom `dbcore` engine (`sqlalchemy` + `alembic` via a custom PEP 249 driver and SQLAlchemy dialect).
- Secure parameterized query interface with no SQL injection.
- Vectorized execution engine (`ColumnBatch`) for `SELECT`, filtering, projection, and aggregation.
- Multiple join algorithms implemented and compared (Nested Loop Join, Hash Join, Sort-Merge Join).
- Basic cost-based optimizer (`TableStats` + `CostModel`) and execution plan selection.
- Query plan visualization (`EXPLAIN` ASCII tree and Mermaid diagram).
- Declared subset of TPC-H benchmark queries (`SF=0.01`, Q1, Q3, Q6) with correctness checks, chosen plans, and measured runtime.

## Checklist

- [x] (#24, `@mosherby10`) Implement PEP 249 driver in `src/dbcore/dbapi/`, custom `dbcore://` SQLAlchemy dialect in `src/dbcore/sqlalchemy_dialect/`, and EVA ORM models + Alembic smoke test in `src/ticketdesk/models.py` (3 marks).
- [x] (#25, `@HadySaeedcs`) Extend `src/dbcore/query/parser.py` (`JOIN`, multi-predicate `WHERE`, `GROUP BY`, aggregates, `ORDER BY`, `EXPLAIN`) and implement vectorized `ColumnBatch` operators in `src/dbcore/query/vectorized.py` (4 marks).
- [x] (#26, `@Mohamed0-0Mourad`) Implement `NestedLoopJoin`, `HashJoin`, and `SortMergeJoin` in `src/dbcore/query/joins.py` with Hypothesis property tests and EVA join parity checks (6 marks).
- [x] (#27, `@DEVOLOPER-1`) Implement `TableStats` (`src/dbcore/query/stats.py`), `CostBasedOptimizer` (`src/dbcore/query/planner.py`), ASCII/Mermaid visualizer (`src/dbcore/query/explain.py`), and `QueryExecutor` integration (5 marks).
- [x] (#28, `@Mohamed0-0Mourad`, `@DEVOLOPER-1`) Build TPC-H SF=0.01 loader (`benchmarks/tpch.py` for Q1, Q3, Q6), run 5-run `benchmarks/m3_query_bench.py`, and visualize results in `notebooks/04_m3_query_benchmarks.py` (2 marks).

## Evidence and benchmark artifacts

- TPC-H SF=0.01 loader and reference ground-truth checkers: `benchmarks/tpch.py` (150 customers, 1,500 orders, 6,000 lineitems, 200 parts, 10 suppliers; seed `302`).
- Integration tests: `tests/integration/test_m3_tpch_queries.py` (verifies TPC-H Q6, Q1, Q3 restart durability and 3-algorithm join parity on Q3 and EVA `tickets JOIN ticket_labels` aggregation).
- Benchmark script: `uv run python -m benchmarks.m3_query_bench --seed 302 --runs 5`
- Raw 5-run JSON outputs: 18 files under `benchmarks/results/m3_*.json` (all correctness checks passed).
- Results notebook: `uv run marimo edit notebooks/04_m3_query_benchmarks.py`

## DB-API and ORM interface (#24)

`dbcore.dbapi.connect(data_dir)` returns a PEP 249 connection. `dbcore:///relative/dir` and `dbcore:////absolute/dir` are the SQLAlchemy URLs for the same engine.

| Statement | Supported form |
| --- | --- |
| `CREATE TABLE` | `[IF NOT EXISTS]`, types `INT`, `FLOAT`, `TEXT`, `BYTES`, `BOOL`, `TIMESTAMP`, `NOT NULL`, one primary-key column |
| `INSERT` | `INSERT INTO t [(columns)] VALUES (...)[, (...)]` |
| Queries | Everything `QueryExecutor.parse()` accepts |

- Parameters use `?` with a sequence or `:name` with a mapping. Only whole placeholder tokens are replaced, `INSERT` receives typed values, and query values become escaped literals. Comments and multiple statements are rejected.
- `NOT NULL` and primary-key uniqueness are enforced. `TIMESTAMP` values are ISO 8601 strings.
- Changes are visible to other connections after `commit()`. One connection writes at a time, and a data directory must be opened by one process at a time.
- Indexes built through `connection.executor` are dropped when their table changes, because the engine does not maintain them.
- `UPDATE`, `DELETE`, `DROP`, and `ALTER` raise `NotSupportedError`. Alembic can therefore apply an initial revision, but not a second one, which updates `alembic_version`.
