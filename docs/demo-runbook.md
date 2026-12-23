# Week 15 final live demonstration runbook

This runbook guides the 10 to 15 minute live demonstration of `csai302-dbms` (`dbcore` + `ticketdesk`). Every command below was tested on `main` using Python 3.14 and `uv`.

Presentation decks and slide outline live in [presentations/README.md](presentations/README.md):

- Editable PowerPoint deck: [DBCore_TicketDesk_Presentation.pptx](presentations/DBCore_TicketDesk_Presentation.pptx)
- Offline HTML deck: [DBCore_TicketDesk_Presentation.html](presentations/DBCore_TicketDesk_Presentation.html)
- Formal technical report: [final-technical-report.pdf](report/final-technical-report.pdf) and [final-technical-report.md](report/final-technical-report.md)

## Pre-demo setup (2 minutes before presenting)

Run these commands once before stepping up so the virtual environment and a clean demo directory are ready:

```bash
uv sync
rm -rf .dbdata/demo
uv run dbcore init --data-dir .dbdata/demo
uv run python -m ticketdesk.agent.triage load-eva --source data --data-dir .dbdata/demo
```

Expected output from `load-eva`:

```json
{"tickets": 3000, "labels": 900, "kb_documents": 164}
```

## Timed live demo script (13 minutes)

### Minute 0 to 2: M1 storage and M2 indexing

Show that `tickets`, `ticket_labels`, and `kb_documents` survived process exit inside `.dbdata/demo/pages.db`, `catalog.json`, and `objects/`:

```bash
ls -lh .dbdata/demo
uv run dbcore query --data-dir .dbdata/demo "SELECT ticket_id, priority, product FROM tickets WHERE ticket_id = 'T002701'"
```

Expected output: `[{"ticket_id": "T002701", "priority": "low", "product": "lipstick"}]`.

Open the M1 and M2 benchmark notebooks (or reference the report tables) to highlight LRU vs FIFO (`73.25%` vs `64.30%` hit ratio at 32 frames), Column vs Row (`3.06x` speedup on 1-column projection), and B+ Tree vs LSM (`24x` to `32x` faster point lookups than full scan; `8.7x` write-heavy LSM throughput):

```bash
uv run marimo edit notebooks/02_m1_storage_benchmarks.py
uv run marimo edit notebooks/03_m2_indexing_benchmarks.py
```

### Minute 2 to 5: M3 query processing, EXPLAIN, ORM, and TPC-H

Run live `EXPLAIN` on `tickets`, then run the M3 TPC-H Q1/Q3/Q6 and SQLAlchemy ORM/Alembic integration tests:

```bash
uv run dbcore explain --data-dir .dbdata/demo "SELECT ticket_id, priority FROM tickets WHERE ticket_id = 'T002701'"
uv run pytest tests/integration/test_m3_tpch_queries.py tests/unit/dbcore/test_dbapi_and_orm.py -v
```

Talking points: `HashJoin` beats `NestedLoopJoin` by `102.4x` on EVA and `96.7x` on TPC-H `orders` x `lineitem`; SQLAlchemy and Alembic run directly over `dbcore://` without any external database.

### Minute 5 to 8: M4 ACID transactions, deadlocks, and ARIES crash recovery

Run the live crash-recovery command (commits txn 1, writes uncommitted txn 2 to WAL, closes without committing, reopens, and runs ARIES Analysis, Redo, and Undo with CLRs):

```bash
uv run dbcore demo-crash-recovery --data-dir .dbdata/demo
```

Expected output shows `"winners": [1]`, `"losers": [2]`, `"clrs_written": 1`, and `"rows": [{"id": "committed"}]`.

Next, run the Strict 2PL wait-for graph deadlock test and EVA 3-table ACID suite:

```bash
uv run pytest tests/unit/dbcore/test_locks_and_deadlocks.py tests/integration/test_m4_acid_eva.py -v
```

### Minute 8 to 11: M5 distributed Raft failover, 2PC, and vector search

Run the live 3-node Raft failover demonstration (elects leader, replicates a command, kills the leader, elects a new leader, commits a second command, restarts the old leader, and verifies all three replicas catch up identically):

```bash
uv run dbcore demo-failover --data-dir .dbdata/demo
```

Expected output ends with `"verified": true` and both commands present on `n0`, `n1`, and `n2`.

Verify 3-shard Raft + 2PC + exact vector search and M7 IVF-Flat hybrid search:

```bash
uv run pytest tests/integration/test_m5_distributed_and_vector.py tests/integration/test_m7_hybrid_search.py -v
```

### Minute 11 to 13: M6 TicketDesk triage and optional live Dual-UI

Run the offline four-stage `TriagePipeline` against ticket `T002701`:

```bash
uv run python -m ticketdesk.agent.triage demo-triage --ticket-id T002701 --data-dir .dbdata/demo
```

Expected output:

```json
{"ticket_id": "T002701", "category": "billing", "action_type": "escalate", "cited_article_id": "A0053", "duplicate_ticket_id": null, "confidence": 0.5698, "needs_human_review": true}
```

Open the cross-milestone synthesis notebook, or launch the optional Dual-UI live web app (Agent Console at `/` and Live DB & Phase Benchmark Monitor at `/monitor`):

```bash
uv run marimo edit notebooks/07_m6_system_synthesis.py
uv run python -m ticketdesk.web --port 8080
```

## Slide deck outline (12 slides)

Aligned with [presentations/README.md](presentations/README.md):

1. Title: `dbcore` and `ticketdesk`, course, university, and four team members.
2. Motivation: custom persistence, inspectable execution, fair algorithm comparisons, and application integration.
3. System architecture: application, query, storage, transaction, distributed, and vector layers plus the stdlib-only `dbcore` boundary.
4. Workload and method: EVA bilingual support dataset, TPC-H `SF=0.01`, and 1 warm-up + 5 measured runs (`--seed 302`).
5. M1 storage: 4 KiB CRC32 `SlottedPage`, LRU vs FIFO hit ratios, and Row vs Column projection trade-offs.
6. M2 indexing and objects: B+ Tree, LSM Tree, `ObjectStore`, `EncryptionHook`, and `IndexSelector` rule.
7. M3 query processing: DB-API 2.0 + `dbcore://` SQLAlchemy dialect, join comparison, cost optimizer, `EXPLAIN`, and TPC-H Q1/Q3/Q6.
8. M4 transactions and recovery: MVCC isolation levels, Strict 2PL + WFG deadlocks, CRC32 WAL, and ARIES 3-phase recovery.
9. M5 distributed and M7 vector: sharding, `RF=3`, Raft failover, durable 2PC, exact top-k, IVF-Flat ANN, and hybrid search.
10. M6 TicketDesk integration: offline atomic 4-stage triage pipeline and optional Dual-UI live monitor.
11. Cross-milestone results: verified timings, throughput, Recall@10 vs latency, and failure-test outcomes.
12. Contributions, trade-offs, and lessons: per-member ownership, real bugs caught (`#21`, `#54`), limitations, and reproducibility.

## Individual contribution matrix

Verified against `git log` and merged pull requests (`#12` through `#61`) on `main`:

| Team member | Merged PRs and issues | Owned modules and live demo section |
| --- | --- | --- |
| `DEVOLOPER-1` | `#13`, `#22`, `#23`, `#44`, `#48`, `#49`, `#50`, `#54`, `#56`, `#58`, `#59`, `#60`, `#41` | Repo setup, M1/M2/M3 benchmarks, `LSMTreeIndex` (`#8`), M3 cost optimizer + `EXPLAIN` (`#27`) + TPC-H (`#28`), M4 Strict 2PL `LockManager` (`#31`), M5 durable 2PC (`#35`, `#54`), M7 embeddings + `IVFFlatIndex` (`#42`), report (`#40`), Dual-UI web app (`#60`), demo runbook (`#41`). Presents M2 LSM, M3 optimizer/TPC-H, M5 2PC, and Dual-UI. |
| `HadySaeedcs` | `#18`, `#19`, `#20`, `#21`, `#45`, `#52`, `#55`, `#57`, `#61` | M1 `RowLayout`/`ColumnLayout`, M2 `BPlusTreeIndex`, minimal SQL executor, LSM duplicate fix (`#21`), M3 vectorized `SELECT`, M4 MVCC (`#29`), M5 Raft consensus (`#34`), M6 offline `TriagePipeline`, KB loader, `dbcore` CLI (`#38`), presentation decks (`#61`). Presents M1 layouts, M2 B+ Tree, M4 MVCC, M5 Raft, and M6 triage. |
| `mosherby10` | `#12`, `#16`, `#17`, `#46`, `#47`, `#51`, `#53`, `#39`, `#43` | M1 `BufferPool` (`LRU`/`FIFO`), `TableStore` + `Catalog`, M2 `ObjectStore` + `EncryptionHook`, M3 DB-API + SQLAlchemy dialect + Alembic (`#24`), M4 WAL + ARIES recovery (`#30`), M5 `ClusterNode`, shard routers, replication (`#33`), M5 cluster test and benchmarks (`#37`), M6 integration (`#39`), M7 hybrid search (`#43`). Presents M1 pool, M3 ORM, M4 ARIES, and M5 sharding. |
| `Mohamed0-0Mourad` | `#14`, `#15`, `#26`, `#32`, `#36`, `#39`, `#43` | M1 `DiskManager` + 4 KiB CRC32 `SlottedPage`, M2 `IndexSelector` rule, M3 join operators (`#26`), M4 EVA ACID tests + `m4_tx_bench.py` (`#32`), M5 `VectorStore` + exact top-k search (`#36`), M6 full-stack test + `m6_e2e_bench.py` + `07_m6_system_synthesis.py` (`#39`), M7 hybrid benchmarks (`#43`). Presents M1 pages, M2 selector, M4/M6/M7 benchmarks. |

## Instructor Q&A defense prep

### M1 storage engine

- Why use fixed 4 KiB pages instead of variable-length files? Fixed 4 KiB pages match OS page caches, keep `BufferPool` frame eviction uniform, and allow `BPlusTreeIndex` nodes to share the same pool as heap tables. Variable-length KB articles bypass fixed pages via `ObjectStore`.
- Why did `ColumnLayout` use more pages (134 vs 108) yet run 3.06x faster on 1-column scans? Per-column page framing adds header overhead, but projected scans decode only the requested column bytes instead of deserializing all 9 columns per row.
- How do we detect silent page corruption on disk? Every `SlottedPage` stores a CRC32 checksum in its header verified on read in `DiskManager`.

### M2 indexing, object storage, and security

- Why did pure-Python `LSMTreeIndex` beat `BPlusTreeIndex` on the 3,000-row 80/20 read-heavy benchmark? `BPlusTreeIndex` serializes and deserializes 4 KiB pages through `BufferPool` on every node visit, whereas a compacted single-SSTable LSM holds its sparse index in memory. Once SSTables accumulate (4 files on `ticket_labels`), `BPlusTreeIndex` wins (44.91 ms vs 49.82 ms).
- Why did `BPlusTreeIndex` barely beat full scan on `created_at` range scans? `tickets` is not physically clustered by `created_at`, so resolving matching `RecordId` entries causes random heap page lookups; above roughly 10% to 15% selectivity, sequential scan ties an unclustered index.
- Why did `XorMaskEncryptionHook` show no slowdown on `ObjectStore` but 74.7x slowdown on `DiskManager`? `ObjectStore` performs per-blob temp-file write and `fsync`, which dominates small-blob latency; `DiskManager` writes 512 contiguous pages without per-blob metadata `fsync`, exposing pure-Python byte-loop XOR cost.

### M3 query processing and TPC-H

- How does SQLAlchemy talk to `dbcore` without SQLite or PostgreSQL? `src/dbcore/dbapi.py` implements PEP 249 connections/cursors over `QueryExecutor`, and `src/dbcore/sqlalchemy_dialect.py` registers the `dbcore://` dialect entry point in `pyproject.toml`.
- Why was pure-Python `vectorized` `SELECT` slower than `row_at_a_time`? Without C/SIMD arrays (`numpy`/`pyarrow`), transposing row dictionaries into Python lists and re-materializing output rows adds interpreter allocation overhead.
- How does `QueryPlanner` choose between index scan, table scan, and join algorithms? `TableStatistics` tracks row counts and distinct-value counts per column to estimate selectivity and operator cost, picking `HashJoin` over `NestedLoopJoin` (96x to 102x faster) and selective index scans over table scans.

### M4 transactions and ARIES recovery

- How do `READ_COMMITTED`, `REPEATABLE_READ`, and `SERIALIZABLE` differ in `MVCCStore`? `READ_COMMITTED` takes a fresh snapshot per statement; `REPEATABLE_READ` fixes the snapshot at transaction start and aborts on first-committer-wins write conflicts; `SERIALIZABLE` validates read sets at commit to abort write skew.
- How does `LockManager` break deadlocks? It maintains a wait-for graph across `S` and `X` lock waiters (`S -> X` upgrades included) and deterministically aborts the youngest transaction in any detected cycle.
- How does `ARIESRecoveryManager` survive a crash during recovery? Undo writes a Compensation Log Record (CLR) with `undo_next_lsn` for every reversed operation, so a repeated recovery skips already-undone steps and converges to the exact committed state.

### M5 distributed layer

- What happens if a 2PC coordinator crashes after logging its commit decision? Both coordinator and participants persist `PREPARE`/`COMMIT`/`ABORT` logs on disk; on restart, recovery replays the persisted decision idempotently across shards without duplicating rows (verified by PR `#54`).
- How does Raft prevent split-brain after a leader crash? Terms increase monotonically, votes persist on disk, and a candidate needs a majority quorum with an up-to-date log before committing new entries; a restarted old leader steps down and catches up.
- What is the difference between sharding and replication here? `HashShardRouter` or `KeyShardRouter` splits rows across shards, while each shard keeps `RF=3` copies on different nodes. A write commits after a majority (2 of 3) has synced it, so one failed node loses no confirmed row.

### M6 system integration

- How does triage keep its three tables consistent? `TriagePipeline` writes the `ticket_labels` row, one `agent_actions` row, and four `ticket_events` rows in one `SERIALIZABLE` transaction. `test_m6_end_to_end.py` injects a failure before the event rows and verifies that all three tables stay unchanged.
- How do you prove `dbcore` is independent of the application and of other databases? `tests/unit/test_import_boundary.py` parses every file in `src/dbcore/` and fails on an import of `ticketdesk`, `sqlite3`, `duckdb`, or another listed database driver.
- What happens if the network or OpenRouter fails during the demo? `TriagePipeline` makes no network calls, so `demo-triage` still works. The optional web app switches to local rules and marks the response as a fallback.

### M7 vector search (optional bonus)

- How does `IVFFlatIndex` trade off latency and recall, and how does hybrid search choose pre- vs post-filtering? At `N=3,000`, `nprobe=4` gives 3.73x speedup at 96.67% Recall@10 and `nprobe=8` reaches 100% Recall@10 at 1.94x speedup. Pre-filtering wins at tight SQL selectivity (`0.0147`: Exact Pre 157.7 ms vs Post 2,832.7 ms), while ANN post-filtering wins at wide selectivity (`0.3293`: 432.9 ms).
- Do the embeddings understand meaning? No. `hashed-ngram-tfidf-v1` hashes words, word pairs, and character trigrams into 64 dimensions, so it matches shared wording and not synonyms. It runs offline without a trained model.
- What happens to `IVFFlatIndex` after an update, delete, or restart? Updates and deletes change the stored vector and its cluster list, then save the index. A restart loads the saved centroids and lists, and `rebuild_from_store()` recreates them from `VectorStore` if needed.

## Dry-run sign-off and release tag checklist

Run the full verification sweep before tagging `m6-final`:

```bash
uv run pytest
uv run ruff check .
uv run ruff format --check .
uv run ty check
uv run python scripts/check_docs_style.py --strict
```

Team dry-run sign-off before Week 15:

| Team member | Demo segment verified | Dry-run status |
| --- | --- | --- |
| `DEVOLOPER-1` | M2 LSM, M3 optimizer/TPC-H, M5 2PC, Dual-UI | Verified on `main` |
| `HadySaeedcs` | M1 layouts, M2 B+ Tree, M4 MVCC, M5 Raft, M6 triage, slides | Pending team rehearsal |
| `mosherby10` | M1 pool, M3 ORM/Alembic, M4 ARIES, M5 sharding | Pending team rehearsal |
| `Mohamed0-0Mourad` | M1 pages, M2 selector, M4/M6/M7 benchmarks | Pending team rehearsal |

When all four members finish the rehearsal, tag the final commit on `main`:

```bash
git tag -a m6-final -m "CSAI 302 final submission (M1-M6 + optional M7)"
git push origin m6-final
```
