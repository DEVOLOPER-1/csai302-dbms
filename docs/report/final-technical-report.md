# CSAI 302 technical project report: csai302-dbms

Course: CSAI 302, Advanced Database Systems, Fall 2026
Team: `DEVOLOPER-1`, `HadySaeedcs`, `mosherby10`, `Mohamed0-0Mourad`
Repository: `DEVOLOPER-1/csai302-dbms`

## 1. Abstract, objectives, requirements, assumptions, and supported feature scope

### Abstract

We built **dbcore**, a custom relational and vector database management system written in Python 3.14, and **ticketdesk**, an offline customer-support triage workload derived from the EVA bilingual (Arabic and English) retail support dataset. Every storage page, buffer pool frame, B+ Tree node, LSM Tree SSTable, join operator, cost estimator, MVCC version store, WAL record, ARIES recovery pass, Strict 2PL lock table, Raft log, Two-Phase Commit coordinator, and exact or IVF-Flat vector index is implemented from scratch inside `src/dbcore/` using only the Python standard library. No embedded database (`sqlite3`, `duckdb`, PostgreSQL, or MongoDB) is used anywhere in the engine.

Across six mandatory milestones (M1 through M6) and one optional bonus milestone (M7), we verified 617 automated unit, property, and integration tests and recorded 221 five-run benchmark JSON files under `benchmarks/results/`. The measured results show where classic textbook predictions hold (3.06x columnar scan speedup on single-column projections, 96x to 102x Hash Join speedup over Nested-Loop Join, 3.7x IVF-Flat latency reduction at `nprobe=4` with 96.7% Recall@10) and where a pure-Python implementation diverges from C-engine assumptions (LSM beating page-serialized B+ Tree on 3,000-row mixed reads, row-at-a-time scans beating pure-Python column-batch materialization, and `fsync` dominating small-blob `ObjectStore` writes).

### Project objectives and domain workload

The project satisfies two goals:

- Deliver a complete custom DBMS across storage (M1), indexing and objects (M2), query processing and TPC-H SF=0.01 (M3), transactions and ARIES recovery (M4), distributed consensus, 2PC, and exact vector search (M5), full integration (M6), and optional ANN plus hybrid search (M7).
- Exercise every engine layer through `ticketdesk`, a simulated four-stage support-ticket triage loop that reads an open ticket, retrieves relevant knowledge-base articles by vector similarity, chooses an action (reply, escalate, reassign, or close), and writes the decision to `agent_actions` and `ticket_events` atomically. Actions are simulated locally; no external email, network API, or LLM call is made.

### Implementation boundaries and assumptions

All seven boundaries required by the CSAI 302 brief are fixed below and enforced by automated tests (including `tests/unit/test_import_boundary.py`, which fails CI if `src/dbcore/` imports `ticketdesk` or any embedded database).

| Topic | Implemented scope |
| --- | --- |
| Language and runtime | Python 3.14 (`requires-python = ">=3.14"`), pinned in `.python-version`, locked via `uv.lock`. `src/dbcore/` uses only the Python standard library. `sqlalchemy` and `alembic` are used only at the M3 ORM/migration boundary via a custom PEP 249 driver and `dbcore://` dialect. |
| Storage format | Fixed 4 KiB CRC32-checked `SlottedPage` binary files and atomic `catalog.json` under `.dbdata/`, binary blobs in `ObjectStore`, and float32 vectors in `VectorStore`. CSV/JSONL files in `data/samples/` are read only during initial workload ingestion. |
| Supported query subset | Single-table and joined `SELECT` (`=`, `!=`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `AND`, `OR`), `INNER JOIN`, `LEFT JOIN`, `GROUP BY` aggregates (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`), `ORDER BY`, `LIMIT`, and `EXPLAIN` (ASCII and Mermaid). |
| TPC-H scope | Scale Factor `SF=0.01` (`150` customers, `1,500` orders, `6,000` lineitems) generated deterministically with `--seed 302` in `benchmarks/tpch.py`, evaluating Q1, Q3, and Q6 alongside EVA joins. |
| Transaction scope | MVCC (`READ_COMMITTED`, `REPEATABLE_READ`, `SERIALIZABLE`), Strict 2PL (`S`/`X` locks, `S -> X` upgrades, wait-for graph deadlock detection with youngest-victim abort), CRC32 WAL, and ARIES 3-phase recovery (Analysis, Redo, Undo with CLRs, checkpoints, torn-tail truncation). |
| Distributed scope | In-process multi-node cluster (`3` to `5` persistent `ClusterNode` directories) with `HashShardRouter`, `KeyShardRouter`, primary-backup replication (`RF=3`), persistent Raft consensus, durable Two-Phase Commit (2PC) across shards, and exact top-k cosine/Euclidean vector search (M5) plus IVF-Flat ANN and hybrid search (M7). |
| Measurement protocol | 1 warm-up run followed by 5 measured runs via `benchmarks/harness.py` (`--seed 302`), reporting wall-clock ms (mean, stdev, median, p95), throughput, environment metadata, and `CorrectnessCheck` assertions. |

## 2. System architecture

### Component diagram

```mermaid
flowchart TD
    App["ticketdesk (EVA schemas, KB loader, ORM models, TriagePipeline, CLI)"]
    ORM["M3 dbcore.dbapi + SQLAlchemy dialect + Alembic"]
    Query["M2/M3/M7 QueryExecutor, Planner, Vectorized SELECT, Joins, HybridSearchExecutor"]
    Index["M2 Indexing (BPlusTreeIndex, LSMTreeIndex, IndexSelector)"]
    Tx["M4 Transactions (MVCCStore, TransactionManager, LockManager, WAL, ARIES)"]
    Dist["M5 Distributed (ClusterNode, ShardRouters, Raft, 2PC)"]
    Vec["M5/M7 Vector (VectorStore, ExactVectorIndex, IVFFlatIndex)"]
    Pool["M1 BufferPool + ReplacementPolicy (LRU, FIFO)"]
    Layout["M1 Layout (RowLayout, ColumnLayout) & SlottedPage"]
    Obj["M2 ObjectStore (atomic blobs)"]
    Sec["M2 EncryptionHook (NoOp, XorMask)"]
    Disk["M1/M4 DiskManager & WALDiskManager (.dbdata/)"]

    App --> ORM
    App --> Query
    App --> Dist
    App --> Vec
    ORM --> Query
    Query --> Index
    Query --> Layout
    Query --> Vec
    Dist --> Tx
    Dist --> Pool
    Tx --> Pool
    Tx --> Disk
    Index --> Pool
    Layout --> Pool
    Vec --> Obj
    Pool --> Sec
    Obj --> Sec
    Sec --> Disk
```

### End-to-end data flow

Relational queries enter either directly through `QueryExecutor` or through SQLAlchemy ORM sessions routed over `dbcore.dbapi` and the `dbcore://` dialect. The parser builds an AST, `TableStatistics` feeds the cost-based `QueryPlanner`, and `EXPLAIN` renders the chosen operator tree. Execution calls either `BPlusTreeIndex`/`LSMTreeIndex` or a full table scan, joins rows through Nested-Loop, Hash, or Sort-Merge operators, and reads 4 KiB pages through `BufferPool`. Every page crossing `DiskManager` passes through `EncryptionHook`.

Transactional updates acquire `S` or `X` locks in `LockManager`, stage versioned writes in `MVCCStore`, append CRC32-framed before/after records to `WALManager`, and force-flush `COMMIT` records through `WALDiskManager` before publishing new pages and atomically replacing `catalog.json`. In the distributed triage workflow, `TriagePipeline` routes a ticket across 3 Raft-replicated shards, retrieves top-k KB articles from `VectorStore` (`ExactVectorIndex` or `IVFFlatIndex`), and commits the cross-shard update (ticket status update on one shard, `agent_actions` and `ticket_events` inserts on the other shards) through durable 2PC.

### Extension-point protocols

Four `typing.Protocol` interfaces decouple policies, physical layouts, indexes, and page encryption from callers:

```python
class ReplacementPolicy(Protocol):
    def record_access(self, page_id: PageId) -> None: ...
    def pin(self, page_id: PageId) -> None: ...
    def unpin(self, page_id: PageId) -> None: ...
    def evict(self) -> PageId | None: ...
    def remove(self, page_id: PageId) -> None: ...
    def size(self) -> int: ...


class Layout(Protocol):
    def encode_records(
        self, schema: TableSchema, records: Sequence[Mapping[str, Value]]
    ) -> bytes: ...
    def decode_records(
        self, schema: TableSchema, payload: bytes, columns: Sequence[str] | None = None
    ) -> list[Record]: ...
    def read_field(
        self, schema: TableSchema, payload: bytes, slot_id: SlotId, column: str
    ) -> Value: ...


class Index(Protocol):
    def insert(self, key: Value, record_id: RecordId) -> None: ...
    def delete(self, key: Value, record_id: RecordId | None = None) -> bool: ...
    def search(self, key: Value) -> list[RecordId]: ...
    def range_scan(
        self,
        low: Value | None = None,
        high: Value | None = None,
        *,
        include_low: bool = True,
        include_high: bool = True,
    ) -> Iterator[tuple[Value, RecordId]]: ...


class EncryptionHook(Protocol):
    def encrypt_page(self, page_id: PageId, plaintext: bytes) -> bytes: ...
    def decrypt_page(self, page_id: PageId, ciphertext: bytes) -> bytes: ...
```

### Major design alternatives considered

- Fixed 4 KiB slotted pages vs variable-length record files: fixed 4 KiB pages align with OS page caches, simplify buffer pool eviction, and let `BPlusTreeIndex` share the exact same `BufferPool` as heap tables. Variable-length KB bodies bypass fixed pages via `ObjectStore`.
- Whole-row logical/physical WAL images vs page-LSN physiological ARIES: logging complete before/after row images keyed by primary key makes redo and undo idempotent without embedding LSNs inside every slotted page, reducing crash-recovery code complexity while preserving full Analysis, Redo, Undo, and CLR semantics.
- In-process multi-node directories vs TCP sockets: simulating 3 to 5 persistent `ClusterNode` directories in-process makes Raft elections, network partitions, and 2PC coordinator crashes deterministic and reproducible in CI without socket port flakes.
- IVF-Flat vs HNSW for M7 ANN: IVF-Flat stores centroids and inverted posting lists cleanly as binary blobs in `ObjectStore` with a small JSON manifest, making restart durability and `rebuild_from_store()` straightforward to verify in pure Python.

## 3. Implementation narrative (M1 through M6 and optional M7)

### M1: storage engine foundation

Modules: `src/dbcore/storage/disk.py`, `page.py`, `buffer/pool.py`, `buffer/policies/{lru,fifo}.py`, `layouts/{row,column}.py`, `table.py`, and `src/dbcore/catalog/`.

`DiskManager` manages a single binary page file of 4,096-byte pages (`PAGE_SIZE = 4096`) and enforces CRC32 checksums on every `SlottedPage` header. `BufferPool` caches frames in memory, enforces pin counts so pinned frames cannot be evicted, flushes dirty victims on eviction, and tracks hits, misses, evictions, and disk reads/writes. `RowLayout` packs all columns of each tuple contiguously inside a slot; `ColumnLayout` groups values by column so projected scans decode only requested columns. `TableStore` coordinates page allocation and persists table metadata via atomic temp-file replacement to `catalog.json`.

### M2: indexing, object storage, encryption hook, and minimal SQL

Modules: `src/dbcore/storage/objects.py`, `src/dbcore/security/__init__.py`, `src/dbcore/indexing/{bptree,lsm,selector.py}`, and `src/dbcore/query/`.

`ObjectStore` stores arbitrary binary blobs under content-addressed or keyed files with temp-file write + `fsync` + atomic rename and passes payloads through `EncryptionHook` (`NoOpEncryptionHook` default, `XorMaskEncryptionHook` demonstration hook). `BPlusTreeIndex` stores internal and leaf nodes as 4 KiB pages inside `BufferPool` with linked leaf siblings for ordered range scans. `LSMTreeIndex` buffers writes in an in-memory sorted MemTable backed by a write-ahead log, flushes immutable SSTables with sparse key indexes, supports tombstones, and merges SSTables via compaction. `IndexSelector` chooses `"bptree"` for range scans and read-heavy/mixed workloads (`write_ratio < 0.6`), and `"lsm"` for write-heavy or append-only workloads without range requirements.

### M3: query processing, ORM/Alembic, optimizer, and TPC-H

Modules: `src/dbcore/dbapi.py`, `src/dbcore/sqlalchemy_dialect.py`, `src/dbcore/query/{parser,vectorized,joins,stats,planner,explain,executor}.py`, `src/ticketdesk/models.py`, and `benchmarks/tpch.py`.

`dbcore.dbapi` implements a PEP 249 DB-API 2.0 connection and cursor wrapper over `QueryExecutor`, and `dbcore.sqlalchemy_dialect` registers the `dbcore://` dialect so SQLAlchemy ORM models and Alembic migrations run directly against `dbcore` tables. `QueryExecutor` supports vectorized column-batch filtering (`vectorized.py`) and three physical join operators (`NestedLoopJoin`, `HashJoin`, `SortMergeJoin`). `TableStatistics` collects row counts and distinct-value histograms so `QueryPlanner` estimates operator costs and selects index scans vs sequential scans and join algorithms. `explain.py` renders plans in ASCII and Mermaid. `benchmarks/tpch.py` deterministically generates TPC-H `SF=0.01` (`150` customers, `1,500` orders, `6,000` lineitems) for Q1, Q3, and Q6.

### M4: transactions, MVCC, WAL/ARIES recovery, and Strict 2PL

Modules: `src/dbcore/tx/{__init__,mvcc,wal,recovery,locks}.py`.

`MVCCStore` and `TransactionManager` maintain version chains with transaction timestamps to provide `READ_COMMITTED` (fresh snapshot per statement), `REPEATABLE_READ` (snapshot at transaction start plus first-committer-wins write-conflict detection), and `SERIALIZABLE` (read-set validation to abort write skew). `LockManager` provides thread-safe Strict 2PL (`S` and `X` locks, `S -> X` upgrades) with a wait-for graph cycle detector that deterministically aborts the youngest transaction in a deadlock cycle. `WALManager` appends `<crc32> <json>` log records and enforces write-ahead logging via `WALDiskManager`. `ARIESRecoveryManager` executes Analysis (from the last checkpoint), Redo (replaying logged changes and CLRs), and Undo (reversing uncommitted transactions backwards while logging CLRs with `undo_next_lsn`), discarding incomplete torn tails while raising `WALError` on mid-log corruption.

### M5: distributed layer and exact vector baseline

Modules: `src/dbcore/distributed/{node,sharding,raft,twopc}.py` and `src/dbcore/vector/{store,exact}.py`.

`ClusterNode` encapsulates an isolated persistent node directory. `HashShardRouter` (`ticket_id`) and `KeyShardRouter` (`channel`/`language`) partition rows across 3 to 5 shards with primary-backup replication (`RF=3`) and automatic leader failover. `raft.py` implements persistent deterministic Raft consensus (terms, randomized election timeouts, vote persistence, `AppendEntries` quorum commits, and follower catch-up). `twopc.py` implements durable Two-Phase Commit with persistent coordinator and participant logs so cross-shard transactions commit atomically or recover cleanly after a coordinator crash. `VectorStore` persists float32 vectors in `ObjectStore` with an atomic `vectors.json` manifest, and `ExactVectorIndex` performs exact top-k search under `COSINE` and `EUCLIDEAN` metrics with optional metadata filtering.

### M6: full system integration and live Dual-UI observability

Modules: `src/ticketdesk/agent/triage.py`, `src/ticketdesk/agent/openrouter.py`, `src/ticketdesk/knowledge/__init__.py`, `src/ticketdesk/web/{engine,server}.py`, `src/dbcore/cli.py`, and `tests/integration/test_m6_end_to_end.py`.

`TriagePipeline` runs the reproducible offline four-stage routing pipeline (ingest ticket, retrieve top-k EVA KB articles from `VectorStore`, classify action deterministically, and commit updates to `tickets`, `agent_actions`, and `ticket_events` across Raft-replicated shards via 2PC). `src/dbcore/cli.py` exposes CLI subcommands for database inspection, ingestion, querying, and triage execution.

For live interactive demonstrations, `src/ticketdesk/web/` adds a stdlib-only Dual-UI HTTP/SSE server (`uv run python -m ticketdesk.web`) outside `dbcore`. UI 1 (`/`) accepts user queries and forwards them through `OpenRouterClient` (`openrouter/free` via `openrouterKey` in `.env`, with local fallback) so the agent decides whether to reply and whether to mutate `dbcore`. UI 2 (`/monitor`) connects via Server-Sent Events (`/api/events`) to display live phase-by-phase latency waterfalls (`OpenRouter Plan` -> `Embedding` -> `Vector Search` -> `dbcore Read` -> `OpenRouter Decision` -> `dbcore ACID Write & WAL`), rolling session mean/median/p95 stats, `BufferPool` deltas, WAL LSNs, and live table mutations.

### M7 (optional bonus): local embeddings, persistent IVF-Flat ANN, and hybrid search

Modules: `src/ticketdesk/knowledge/embeddings.py`, `src/dbcore/vector/ann.py`, and `src/dbcore/query/hybrid.py`.

`embeddings.py` implements `hashed-ngram-tfidf-v1` (word unigrams, bigrams, and character 3-grams hashed via `blake2b` into L2-normalized vectors) while recording `model_name`, `dimension`, `source_dataset`, `generated_at`, and `inference_ms` separately from search latency. `IVFFlatIndex` runs deterministic k-means++ and Lloyd clustering, stores centroids and posting lists inside `ObjectStore` plus an atomic `ivf_manifest.json`, supports live `insert`/`upsert`/`delete`, and recovers from `VectorStore` via `rebuild_from_store()`. `HybridSearchExecutor` combines SQL predicates and joins with vector ranking in both pre-filtering (SQL first, then vector score) and post-filtering (adaptive `nprobe` doubling until `k` filtered hits are found).

## 4. Experimental method

### Datasets

- EVA customer-support dataset (`data/samples/`): `tickets.csv` (`3,000` bilingual support tickets, 9 columns), `tickets_labeled.csv` (`900` labeled tickets with category and priority), `kb_articles.jsonl` (`160` knowledge-base articles), and `data/knowledge_base/*.md`.
- TPC-H `SF=0.01` (`benchmarks/tpch.py`, `--seed 302`): `150` customers, `1,500` orders, `6,000` lineitems.

### Hardware and software environments

Benchmarks were executed across three team machines. Every JSON output records its exact `environment` block, so cross-machine differences are documented explicitly below:

| Machine | OS and kernel | CPU and RAM | Python | Milestones measured |
| --- | --- | --- | --- | --- |
| Machine A | Linux `7.0.0` (`x86_64`) | Intel Core i7-13700HX (24 CPUs), 30.5 GiB RAM | 3.14.4 | M1, M2, M3, M4 |
| Machine B | macOS Darwin `25.6.0` (`arm64`) | Apple Silicon (8 CPUs) | 3.14.6 | M5, M7 |
| Machine C | Linux `7.0.0` (`x86_64`) | Intel Core i5-12450H (12 CPUs), 6.9 GiB RAM | 3.14.4 | M6 |

### Measurement protocol and correctness criteria

Every benchmark runs through `benchmarks/harness.py` with `--seed 302`, 1 warm-up iteration, and 5 measured iterations. Each output JSON records wall-clock mean, standard deviation, median, p95 latency (ms), throughput (ops/s), configuration parameters, exact CLI command, and `CorrectnessCheck` assertions verifying row counts, exact result equivalence (e.g., Hash Join vs Nested-Loop Join, B+ Tree vs LSM vs full scan), ACID invariants, and Recall@k bounds. All 221 committed JSON files pass 100% of their embedded correctness checks.

## 5. Results

### M1: buffer pool replacement policies and storage layouts (Machine A)

| Workload and configuration | Mean (ms) | Stdev (ms) | Median (ms) | p95 (ms) | Hit ratio | Pages read |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Skewed 80/20 (2,000 lookups), LRU p=8 | 440.24 | 28.81 | 437.20 | 472.29 | 0.2340 | 1,532 |
| Skewed 80/20 (2,000 lookups), FIFO p=8 | 459.66 | 23.32 | 459.14 | 489.61 | 0.2300 | 1,540 |
| Skewed 80/20 (2,000 lookups), LRU p=16 | 447.09 | 15.40 | 452.14 | 461.55 | 0.4480 | 1,104 |
| Skewed 80/20 (2,000 lookups), FIFO p=16 | 448.67 | 25.46 | 456.04 | 472.77 | 0.4200 | 1,160 |
| Skewed 80/20 (2,000 lookups), LRU p=32 | 473.92 | 38.07 | 483.45 | 514.44 | 0.7325 | 535 |
| Skewed 80/20 (2,000 lookups), FIFO p=32 | 509.67 | 22.09 | 501.32 | 539.90 | 0.6430 | 714 |
| Sequential scan (3x3,000 rows), LRU p=32 | 77.81 | 4.02 | 76.23 | 82.96 | 0.0000 | 324 |
| Sequential scan (3x3,000 rows), FIFO p=32 | 89.19 | 6.77 | 90.32 | 96.62 | 0.0000 | 324 |
| Layout: 1-col projection (`product`), Column (134 pages) | 6.10 | 0.53 | 6.17 | 6.72 | 0.0000 | 134 |
| Layout: 1-col projection (`product`), Row (108 pages) | 18.63 | 1.30 | 18.52 | 19.92 | 0.0000 | 108 |
| Layout: 2-col projection, Column (134 pages) | 9.60 | 0.25 | 9.52 | 9.90 | 0.0000 | 134 |
| Layout: 2-col projection, Row (108 pages) | 21.46 | 1.03 | 21.36 | 22.51 | 0.0000 | 108 |
| Layout: full-row point lookup (1,000 ops), Column | 228.15 | 13.77 | 225.91 | 246.34 | 0.8660 | 134 |
| Layout: full-row point lookup (1,000 ops), Row | 223.48 | 15.09 | 223.48 | 241.43 | 0.8920 | 108 |

Takeaway: At 32 buffer frames (exceeding the 22-page hot set), `LRUPolicy` raises the cache hit ratio to 73.25% vs 64.30% for `FIFOPolicy` and cuts disk page reads by 25.1% (535 vs 714). On analytical projections, `ColumnLayout` is 3.06x faster on 1 column and 2.23x faster on 2 columns despite occupying 24% more pages (134 vs 108), while `RowLayout` stays slightly faster on full-row point lookups.

### M2: B+ Tree vs LSM Tree, object storage, and encryption hooks (Machine A)

| Benchmark scenario | Mean (ms) | Stdev (ms) | Median (ms) | p95 (ms) | Throughput (ops/s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Build index (3,000 tickets): B+ Tree | 863.97 | 102.65 | 792.68 | 983.03 | 3,472.3 |
| Build index (3,000 tickets): LSM uncompacted (6 SSTables) | 24.68 | 2.29 | 24.48 | 27.27 | 121,557.8 |
| Build index (3,000 tickets): LSM compacted (1 SSTable) | 46.27 | 7.82 | 43.08 | 56.98 | 64,841.9 |
| Point lookup `tickets` (50 queries): Full scan | 798.41 | 93.39 | 762.03 | 926.00 | 62.6 |
| Point lookup `tickets` (50 queries): B+ Tree | 32.79 | 8.84 | 27.00 | 43.76 | 1,524.8 |
| Point lookup `tickets` (50 queries): LSM | 25.05 | 2.08 | 24.03 | 27.84 | 1,996.2 |
| Point lookup `ticket_labels` (50 queries): Full scan | 165.52 | 5.82 | 162.96 | 172.09 | 302.1 |
| Point lookup `ticket_labels` (50 queries): B+ Tree | 44.91 | 0.79 | 44.81 | 45.74 | 1,113.3 |
| Point lookup `ticket_labels` (50 queries): LSM | 49.82 | 2.68 | 49.48 | 53.18 | 1,003.6 |
| Range scan `created_at` (20 queries): Full scan | 317.78 | 33.32 | 315.49 | 360.03 | 62.9 |
| Range scan `created_at` (20 queries): B+ Tree | 306.17 | 67.53 | 342.32 | 349.31 | 65.3 |
| Range scan `created_at` (20 queries): LSM | 272.06 | 21.57 | 270.86 | 297.20 | 73.5 |
| Read-heavy mixed (80R/20W, 2,500 ops): B+ Tree | 438.25 | 21.62 | 429.02 | 465.34 | 5,704.6 |
| Read-heavy mixed (80R/20W, 2,500 ops): LSM | 148.22 | 17.16 | 141.20 | 168.38 | 16,867.2 |
| Write-heavy mixed (20R/80W, 2,500 ops): B+ Tree | 881.40 | 99.02 | 834.78 | 989.67 | 2,836.4 |
| Write-heavy mixed (20R/80W, 2,500 ops): LSM | 101.19 | 6.85 | 104.69 | 106.13 | 24,706.4 |
| `ObjectStore` (160 KB articles): `NoOp` hook | 260.00 | 45.61 | 276.74 | 303.04 | 1,230.8 |
| `ObjectStore` (160 KB articles): `XorMask` hook | 247.14 | 26.68 | 233.34 | 275.90 | 1,294.8 |
| `DiskManager` (512 pages): `NoOp` hook | 3.05 | 0.17 | 3.05 | 3.24 | 167,817.1 |
| `DiskManager` (512 pages): `XorMask` hook | 227.76 | 15.19 | 226.14 | 246.58 | 2,248.0 |

Takeaway: Both indexes beat full scan on point lookups by 24x to 32x on `tickets` and 3.3x to 3.7x on `ticket_labels`. `LSMTreeIndex` builds 18.7x to 35.0x faster than `BPlusTreeIndex` and delivers 8.7x higher throughput on write-heavy workloads (24,706 vs 2,836 ops/s).

### M3: query execution, joins, optimizer, and TPC-H SF=0.01 (Machine A)

| Benchmark scenario | Mean (ms) | Stdev (ms) | Median (ms) | p95 (ms) | Throughput (ops/s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `SELECT` EVA (3,000 rows): Row-at-a-time | 8.98 | 0.53 | 9.09 | 9.56 | 333,925.5 |
| `SELECT` EVA (3,000 rows): Vectorized batches | 14.28 | 1.13 | 13.91 | 15.57 | 210,067.6 |
| `SELECT` TPC-H `lineitem` (6,000 rows): Row-at-a-time | 15.18 | 0.12 | 15.15 | 15.33 | 395,216.3 |
| `SELECT` TPC-H `lineitem` (6,000 rows): Vectorized batches | 26.16 | 0.81 | 26.15 | 27.06 | 229,381.8 |
| Join EVA (`tickets` x `ticket_labels`): Nested-Loop | 206.76 | 22.62 | 216.61 | 221.12 | 18,862.2 |
| Join EVA (`tickets` x `ticket_labels`): Sort-Merge | 6.94 | 0.48 | 7.06 | 7.41 | 561,992.1 |
| Join EVA (`tickets` x `ticket_labels`): Hash Join | 2.02 | 0.56 | 2.00 | 2.75 | 1,934,523.8 |
| Join TPC-H (`orders` x `lineitem`): Nested-Loop | 584.36 | 17.39 | 582.20 | 605.85 | 12,834.5 |
| Join TPC-H (`orders` x `lineitem`): Sort-Merge | 16.34 | 2.77 | 16.68 | 19.55 | 458,905.9 |
| Join TPC-H (`orders` x `lineitem`): Hash Join | 6.04 | 0.97 | 6.20 | 6.95 | 1,241,043.8 |
| Optimizer: Selective point lookup | 0.31 | 0.01 | 0.31 | 0.33 | 3,179.4 |
| Optimizer: Low-selectivity scan | 9.81 | 3.56 | 8.73 | 14.66 | 102.0 |
| End-to-end query: EVA join + aggregate | 13.45 | 1.20 | 13.06 | 14.86 | 74.4 |
| End-to-end query: TPC-H Q1 | 40.13 | 0.89 | 39.73 | 41.16 | 24.9 |
| End-to-end query: TPC-H Q3 | 30.65 | 2.10 | 30.03 | 33.12 | 32.6 |
| End-to-end query: TPC-H Q6 | 25.29 | 0.61 | 25.35 | 25.82 | 39.5 |

Takeaway: `HashJoin` beats `NestedLoopJoin` by 102.4x on EVA and 96.7x on TPC-H `orders` x `lineitem`, while `SortMergeJoin` sits 2.7x to 3.4x behind `HashJoin`. TPC-H Q1, Q3, and Q6 all execute in 25 to 40 ms with exact output verification.

### M4: concurrency, isolation contention, and ARIES recovery (Machine A)

| Benchmark scenario | Mean (ms) | Stdev (ms) | Median (ms) | p95 (ms) | Throughput (ops/s) | Outcome |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Concurrency (100 tx): 1 worker thread | 1,430.33 | 95.17 | 1,468.05 | 1,485.07 | 69.9 | 100 committed, 0 aborted |
| Concurrency (100 tx): 2 worker threads | 1,421.25 | 158.03 | 1,437.31 | 1,582.79 | 70.4 | 100 committed, 0 aborted |
| Concurrency (100 tx): 4 worker threads | 1,289.02 | 41.83 | 1,291.73 | 1,323.52 | 77.6 | 99 committed, 1 aborted |
| Concurrency (100 tx): 8 worker threads | 1,325.91 | 52.36 | 1,334.62 | 1,390.46 | 75.4 | 92 committed, 8 aborted |
| High contention (60 tx, 4 threads): `READ_COMMITTED` | 677.67 | 112.49 | 648.06 | 827.25 | 88.5 | 60 committed, 0 aborted |
| High contention (60 tx, 4 threads): `REPEATABLE_READ` | 553.97 | 103.11 | 520.23 | 679.12 | 108.3 | 51 committed, 9 aborted |
| High contention (60 tx, 4 threads): `SERIALIZABLE` | 494.96 | 54.59 | 467.28 | 570.47 | 121.2 | 54 committed, 6 aborted |
| Low contention (60 tx, 4 threads): `READ_COMMITTED` | 746.27 | 57.83 | 737.40 | 815.66 | 80.4 | 60 committed, 0 aborted |
| Low contention (60 tx, 4 threads): `REPEATABLE_READ` | 776.44 | 108.91 | 825.55 | 885.52 | 77.3 | 60 committed, 0 aborted |
| Low contention (60 tx, 4 threads): `SERIALIZABLE` | 615.50 | 33.36 | 606.96 | 658.70 | 97.5 | 60 committed, 0 aborted |
| ARIES recovery: 100 WAL ops (30 undone, 30 CLRs) | 25.39 | 7.59 | 22.62 | 35.80 | 3,938.9 | All committed preserved |
| ARIES recovery: 500 WAL ops (150 undone, 150 CLRs) | 102.09 | 15.99 | 93.20 | 124.14 | 4,897.5 | All committed preserved |
| ARIES recovery: 2,000 WAL ops (600 undone, 600 CLRs) | 327.28 | 26.59 | 332.51 | 356.23 | 6,110.9 | All committed preserved |

Takeaway: Throughput peaks at 4 threads (77.6 tx/s) and drops slightly at 8 threads as write-conflict aborts rise from 0% to 8%. Under high contention, `REPEATABLE_READ` and `SERIALIZABLE` enforce snapshot and write-skew safety via aborts (9 and 6 aborts out of 60 transactions, respectively). ARIES recovery processes 2,000 WAL operations (600 undone with CLRs) in 327.28 ms, scaling smoothly as fixed checkpoint overhead amortizes.

### M5: distributed sharding, Raft consensus, 2PC, and exact vector baseline (Machine B)

| Benchmark scenario | Mean (ms) | Stdev (ms) | Median (ms) | p95 (ms) | Throughput (ops/s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Commit latency: Single node | 181.66 | 6.15 | 179.46 | 188.58 | 550.5 |
| Commit latency: 2PC across 3 shards | 198.05 | 2.27 | 198.37 | 200.38 | 504.9 |
| Commit latency: Raft `N=1` | 376.87 | 24.58 | 365.88 | 410.11 | 265.3 |
| Commit latency: Raft `N=3` quorum | 1,102.59 | 5.64 | 1,099.13 | 1,110.24 | 90.7 |
| Commit latency: Raft `N=3` long log | 1,935.78 | 35.09 | 1,929.62 | 1,982.43 | 10.3 |
| Failure test: Raft leader failover | 36.75 | 0.18 | 36.80 | 36.92 | 27.2 |
| Failure test: Raft lagging follower catch-up | 16.68 | 0.22 | 16.62 | 16.98 | 59.9 |
| Scaling single write: `S=1, RF=1` -> `S=5, RF=1` | 46.34 -> 43.10 | 1.22 / 0.38 | 46.37 / 43.03 | 47.63 / 43.59 | 10,789.5 -> 11,599.6 |
| Scaling single write: `S=3, RF=3` / `S=5, RF=3` | 166.20 / 160.29 | 2.25 / 1.42 | 165.80 / 160.69 | 168.68 / 161.77 | 3,008.5 / 3,119.3 |
| Scaling batch write: `S=1, RF=1` / `S=3, RF=3` | 220.21 / 599.26 | 31.54 / 11.77 | 207.28 / 594.80 | 262.76 / 615.15 | 13,623.6 / 5,006.1 |
| Exact vector search (`k=10, d=64`, cosine): `N=160` | 32.32 | 0.15 | 32.33 | 32.50 | 92.8 |
| Exact vector search (`k=10, d=64`, cosine): `N=1,000` | 213.37 | 14.03 | 207.26 | 232.38 | 14.1 |
| Exact vector search (`k=10, d=64`, cosine): `N=3,000` | 687.62 | 33.98 | 686.12 | 728.67 | 4.4 |
| Exact vector search (`k=10, d=128`, cosine): `N=3,000` | 786.59 | 2.07 | 785.82 | 788.82 | 3.8 |
| Exact vector search (`k=10, d=64`, Euclidean): `N=3,000` | 661.62 | 51.59 | 638.02 | 732.33 | 4.5 |

Takeaway: Replicating writes to `RF=3` multiplies single-write and batch-write latency by 2.7x to 3.7x as expected from synchronous replica persistence. Raft `N=3` quorum commits cost 2.93x Raft `N=1` and 6.07x single-node writes, while Raft leader failover completes in 36.75 ms and lagging-follower catch-up in 16.68 ms. Exact vector search scales linearly with `N` (`32.32 ms` at 160 vectors to `687.62 ms` at 3,000 vectors).

### M6: end-to-end TicketDesk integration and live failover (Machine C)

| Benchmark scenario | Mean (ms) | Stdev (ms) | Median (ms) | p95 (ms) | Throughput (ops/s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| E2E triage batch (50 tickets): 1 node | 10,516.81 | 1,499.51 | 10,621.47 | 11,989.58 | 4.8 |
| E2E triage batch (50 tickets): 3 nodes | 10,499.92 | 962.11 | 10,281.83 | 11,646.91 | 4.8 |
| E2E triage batch (200 tickets): 1 node | 10,457.48 | 1,275.23 | 10,256.43 | 11,834.32 | 19.1 |
| E2E triage batch (200 tickets): 3 nodes | 11,315.42 | 1,123.73 | 11,458.30 | 12,683.19 | 17.7 |
| E2E triage batch (500 tickets): 1 node | 10,914.99 | 1,450.33 | 11,065.42 | 12,602.43 | 45.8 |
| E2E triage batch (500 tickets): 3 nodes | 12,891.31 | 2,326.96 | 13,118.57 | 15,262.40 | 38.8 |
| Live recovery: Raft failover during triage | 1.52 | 0.10 | 1.54 | 1.62 | 657.7 |

Takeaway: Fixed cluster initialization and KB loading take roughly 10 seconds per trial, so increasing batch size from 50 to 500 tickets raises effective throughput from 4.8 to 45.8 tickets/s on 1 node and 38.8 tickets/s on 3 nodes. On 500 tickets, 3-node Raft + 2PC replication adds 18.1% wall-clock latency relative to 1 node, while live leader failover completes in 1.52 ms.

### M7 (optional bonus): local embeddings, IVF-Flat ANN, and hybrid search (Machine B)

| Benchmark scenario (`d=64`, `k=10` unless noted) | Mean (ms) | Stdev (ms) | Median (ms) | p95 (ms) | Recall@10 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Isolated embedding generation: `N=160` articles | 14.17 | 0.11 | 14.11 | 14.32 | n/a |
| Isolated embedding generation: `N=1,000` tickets | 51.91 | 0.16 | 51.93 | 52.06 | n/a |
| Isolated embedding generation: `N=3,000` tickets | 161.80 | 1.24 | 162.07 | 163.20 | n/a |
| IVF-Flat build (`nlist=16`): `N=160` / `1,000` / `3,000` | 132.08 / 861.80 / 2,451.71 | 12.24 / 13.50 / 26.35 | 126.19 / 858.20 / 2,441.49 | 148.97 / 878.56 / 2,487.64 | n/a |
| Search `N=3,000`: Exact baseline | 1,482.82 | 177.04 | 1,393.51 | 1,726.56 | 1.0000 |
| Search `N=3,000`: IVF-Flat `nprobe=1` | 113.28 | 1.32 | 113.65 | 114.56 | 0.8333 |
| Search `N=3,000`: IVF-Flat `nprobe=4` | 397.10 | 52.82 | 375.29 | 468.32 | 0.9667 |
| Search `N=3,000`: IVF-Flat `nprobe=8` | 763.61 | 45.30 | 755.57 | 824.59 | 1.0000 |
| Search `N=3,000`: IVF-Flat `nprobe=16` | 1,413.14 | 36.28 | 1,391.98 | 1,455.38 | 1.0000 |
| Hybrid `N=3,000` (selectivity 0.0147): Exact Pre vs Post | 157.67 vs 2,832.69 | 1.26 / 35.12 | 157.41 / 2,828.95 | 159.33 / 2,871.65 | 1.0000 |
| Hybrid `N=3,000` (selectivity 0.0147): ANN Pre vs Post | 622.79 vs 1,623.35 | 23.76 / 22.68 | 611.81 / 1,614.70 | 655.38 / 1,654.34 | >=0.85 |
| Hybrid `N=3,000` (selectivity 0.3293): Exact Pre vs Post | 571.78 vs 1,513.01 | 1.56 / 63.54 | 572.63 / 1,500.49 | 573.01 / 1,594.08 | 1.0000 |
| Hybrid `N=3,000` (selectivity 0.3293): ANN Pre vs Post | 523.94 vs 432.88 | 20.87 / 1.36 | 517.50 / 432.80 | 552.21 / 434.13 | >=0.85 |

Takeaway: Embedding generation is fast and completely isolated from search (161.80 ms for 3,000 tickets). At `N=3,000`, `IVFFlatIndex` with `nprobe=4` delivers a 3.73x search speedup over exact scan (397.10 ms vs 1,482.82 ms) at 96.67% Recall@10, and `nprobe=8` reaches 100% Recall@10 at 1.94x speedup. In hybrid search, pre-filtering wins decisively at tight selectivity (`0.0147`: Exact Pre 157.67 ms vs Exact Post 2,832.69 ms), whereas at wide selectivity (`0.3293`), ANN post-filtering (432.88 ms) beats ANN pre-filtering (523.94 ms) and Exact pre-filtering (571.78 ms).

## 6. Discussion

### Comparison against hypotheses

- M2 index selector hypothesis: We hypothesized that `BPlusTreeIndex` would beat `LSMTreeIndex` on read-heavy workloads while `LSMTreeIndex` would win write-heavy workloads. On write-heavy workloads, `LSMTreeIndex` won by 8.7x as expected. On the 3,000-row 80/20 read-heavy workload, however, `LSMTreeIndex` (148.22 ms) also beat `BPlusTreeIndex` (438.25 ms). The cause is architectural: our B+ Tree serializes and deserializes 4 KiB pages through `BufferPool` on every node visit in pure Python, whereas the compacted single-SSTable LSM holds its sparse index in memory and scans a short sequential slice. On `ticket_labels` point lookups (where SSTable fan-out was 4 files), `BPlusTreeIndex` won (44.91 ms vs 49.82 ms), confirming that multi-SSTable read amplification flips the ranking once SSTables accumulate.
- Unclustered range scan tipping point: On `tickets.created_at` range scans, `BPlusTreeIndex` (306.17 ms) barely beat full scan (317.78 ms). Because `tickets` is not physically clustered by `created_at`, resolving matching `RecordId` entries triggers random heap page lookups across the table. At high selectivity this still wins, but above roughly 10% to 15% selectivity a sequential heap scan is equally fast.
- Pure-Python vectorized execution: Contrary to C/SIMD engines, `vectorized` `SELECT` (14.28 ms EVA, 26.16 ms TPC-H) was 1.59x to 1.72x slower than `row_at_a_time` (8.98 ms EVA, 15.18 ms TPC-H). Without C/SIMD arrays (`numpy` or `pyarrow`), transposing row dictionaries into Python list columns and re-materializing output rows adds interpreter allocation overhead. The operator abstraction is ready for native vector backends, but in pure Python row-at-a-time wins.
- `ObjectStore` double-`fsync` vs `DiskManager` encryption overhead: On `ObjectStore`, `XorMaskEncryptionHook` (247.14 ms) was indistinguishable from `NoOpEncryptionHook` (260.00 ms) because per-blob temp-file write plus directory `fsync` dominated wall-clock time. On `DiskManager` (512 contiguous 4 KiB pages without per-blob metadata `fsync`), pure-Python byte-loop XOR jumped from 3.05 ms to 227.76 ms (74.7x).

### Bugs caught and engineering lessons

- LSM sparse-index duplicate-key bug (PR `#21`): Early LSM sparse lookups stopped at the first matching block boundary when duplicate keys spanned sparse entries, silently dropping `RecordId` values. Adding Hypothesis property tests comparing `LSMTreeIndex` against an in-memory oracle caught the edge case, and PR `#21` fixed the block scan boundary.
- Two-Phase Commit update and retry bugs (PR `#54`): While running M5 benchmarks (`#37`), we found two bugs in `TwoPCParticipant.commit()`: `op="update"` called `insert_record()` instead of replacing the existing row (creating duplicate keys), and `self._staged.pop()` discarded staged operations before flushing, so a mid-commit retry could lose writes or duplicate rows. PR `#54` fixed both and added a cross-shard update-plus-insert regression test.
- Test-first verification of recovery and concurrency: Property-based testing (`hypothesis`) and explicit crash-point injection (before commit, after commit, mid-recovery, leader crash, coordinator crash) exposed subtle durability bugs far earlier than manual CLI runs.

## 7. Limitations, future improvements, individual contributions, dependencies, and references

### Known limitations

- Pure-Python execution ceiling: Because `src/dbcore/` uses only the Python standard library, CPU-bound loops (XOR byte masking, vectorized column batches, k-means clustering) are orders of magnitude slower than C/Rust implementations, and Python's GIL limits multi-threaded M4 throughput scaling past 4 threads.
- In-process distributed transport: `ClusterNode` instances share a process and communicate through in-memory method calls backed by separate on-disk directories rather than TCP sockets.
- Simplified SQL grammar: `dbcore.query` handles `SELECT`, inner/left joins, `WHERE` predicates, `GROUP BY` aggregates, `ORDER BY`, `LIMIT`, and `EXPLAIN`, but does not support subqueries, window functions, `HAVING`, or `OUTER JOIN` chains.
- Demonstration encryption hook: `XorMaskEncryptionHook` verifies the `EncryptionHook` extension point and is not a production cipher.
- Manual WAL truncation: `WALManager.truncate_safe()` is exposed and tested, but is not triggered by a background checkpoint daemon.
- Lexical local embeddings: `hashed-ngram-tfidf-v1` is deterministic and fast offline, but captures lexical n-gram overlap rather than deep cross-lingual semantic similarity.

### Proposed future improvements

- Replace `XorMaskEncryptionHook` with authenticated AES-256-GCM page encryption via a vetted cryptographic library when third-party crypto packages are permitted.
- Add an optional `numpy`/`pyarrow` backend behind the existing `vectorized.py` and `vector/ann.py` interfaces to unlock true SIMD speedups.
- Add TCP/gRPC RPC transport beneath `ClusterNode` and Raft/2PC messages so nodes run across separate OS processes or hosts.
- Add background WAL checkpointing/truncation and automated LSM compaction threads.

### Individual contributions

Verified from merged pull requests (`#12` through `#58`) and `git log` on `main`:

| Team member | Merged PRs and issues | Primary ownership |
| --- | --- | --- |
| `DEVOLOPER-1` | `#13`, `#22`, `#23`, `#44`, `#48`, `#49`, `#50`, `#54`, `#56`, `#58` (and `#40`) | Repo scaffolding, M1/M2/M3 benchmarks and notebooks, LSM Tree (`#8`), M3 cost-based optimizer + `EXPLAIN` (`#27`) + TPC-H SF=0.01 (`#28`), M4 Strict 2PL `LockManager` + WFG deadlock detection (`#31`), M5 durable 2PC (`#35`) + 2PC bugfix (`#54`), M7 embeddings + `IVFFlatIndex` (`#42`), formal technical report (`#40`). |
| `HadySaeedcs` | `#18`, `#19`, `#20`, `#21`, `#45`, `#52`, `#55`, `#57` | M1 `RowLayout`/`ColumnLayout`, M2 page-backed `BPlusTreeIndex`, minimal SQL executor, LSM duplicate-key fix (`#21`), M3 vectorized `SELECT`, M4 `MVCCStore` and `TransactionManager` (`#29`), M5 deterministic Raft consensus (`#34`), M6 offline `TriagePipeline`, KB loader, and `dbcore` CLI (`#38`). |
| `mosherby10` | `#12`, `#16`, `#17`, `#46`, `#47`, `#51`, `#53`, `#39` (co-authored), `#43` (co-authored) | M1 `BufferPool` (`LRU`/`FIFO`), `TableStore` + `Catalog`, M2 `ObjectStore` + `EncryptionHook`, M3 DB-API driver + SQLAlchemy dialect + Alembic + ORM models (`#24`), M4 WAL + ARIES 3-phase crash recovery (`#30`), M5 `ClusterNode`, shard routers, replication (`#33`), M5 benchmarks (`#37`), M6 integration (`#39`), M7 hybrid search (`#43`). |
| `Mohamed0-0Mourad` | `#14`, `#15`, `#32`, `#39` (co-authored), `#43` (co-authored) | M1 `DiskManager` and 4 KiB CRC32 `SlottedPage`, M2 `IndexSelector` workload rule, M4 EVA ACID integration tests, `m4_tx_bench.py`, and `05_m4_tx_benchmarks.py` (`#32`), M6 full-stack integration test, `m6_e2e_bench.py`, and `07_m6_system_synthesis.py` (`#39`), M7 hybrid search benchmarks (`#43`). |

### Declared dependencies

| Package | Group | Purpose |
| --- | --- | --- |
| `sqlalchemy` | runtime | M3 ORM layer routed through `dbcore.dbapi` and `dbcore.sqlalchemy_dialect`. |
| `alembic` | runtime | M3 schema migration runner targeting `dbcore://`. |
| `pytest`, `pytest-cov` | `dev` | Unit/integration test execution (617 tests) and coverage reporting. |
| `hypothesis` | `dev` | Property-based testing for B+ Tree and LSM Tree invariants. |
| `ruff` | `dev` | Python linting and formatting checks. |
| `ty` | `dev` | Static type checking over `src/` on Python 3.14. |
| `pre-commit` | `dev` | Local pre-commit hooks for lint, format, and type checks. |
| `marimo`, `polars`, `matplotlib` | `notebooks` | Reactive benchmark analysis notebooks (`01_` through `08_`). |

### References

- Graefe, G. (2011). Modern B-Tree Techniques. Foundations and Trends in Databases, 3(4), 203-402.
- O'Neil, P., Cheng, E., Gawlick, D., and O'Neil, E. (1996). The Log-Structured Merge-Tree (LSM-Tree). Acta Informatica, 33(4), 351-385.
- Mohan, C., Haderle, D., Lindsay, B., Pirahesh, H., and Schwarz, P. (1992). ARIES: A Transaction Recovery Method Supporting Fine-Granularity Locking and Partial Rollbacks Using Write-Ahead Logging. ACM TODS, 17(1), 94-162.
- Ongaro, D., and Ousterhout, J. (2014). In Search of an Understandable Consensus Algorithm (Raft). USENIX ATC 2014.
- Gray, J. (1978). Notes on Data Base Operating Systems (Two-Phase Commit). Lecture Notes in Computer Science, Vol. 60, Springer.
- Transaction Processing Performance Council (TPC). TPC Benchmark H (Decision Support) Standard Specification.

## 8. Reproducibility appendix

### Environment setup and verification commands

```bash
git clone https://github.com/DEVOLOPER-1/csai302-dbms.git
cd csai302-dbms
uv sync
uv run pytest
uv run ruff check .
uv run ruff format --check .
uv run ty check
uv run python scripts/check_docs_style.py --strict
```

### Benchmark commands, raw JSON outputs, and analysis notebooks

All benchmarks use `--seed 302`, 1 warm-up iteration, and 5 measured iterations via [harness.py](../../benchmarks/harness.py).

| Milestone | Exact CLI command | Raw JSON outputs | Analysis notebook |
| --- | --- | --- | --- |
| Data exploration | `uv run marimo edit notebooks/01_explore_tickets.py` | `data/samples/*.csv`, `kb_articles.jsonl` | [01_explore_tickets.py](../../notebooks/01_explore_tickets.py) |
| M1 Storage | `uv run python benchmarks/m1_storage_bench.py --seed 302` | `benchmarks/results/m1_*.json` (18 files) | [02_m1_storage_benchmarks.py](../../notebooks/02_m1_storage_benchmarks.py) |
| M2 Indexing | `uv run python benchmarks/m2_indexing_bench.py --seed 302` | `benchmarks/results/m2_*.json` (20 files) | [03_m2_indexing_benchmarks.py](../../notebooks/03_m2_indexing_benchmarks.py) |
| M3 Query & TPC-H | `uv run python benchmarks/m3_query_bench.py --seed=302 --runs=5` | `benchmarks/results/m3_*.json` (18 files) | [04_m3_query_benchmarks.py](../../notebooks/04_m3_query_benchmarks.py) |
| M4 Transactions | `uv run python benchmarks/m4_tx_bench.py --seed 302` | `benchmarks/results/m4_*.json` (13 files) | [05_m4_tx_benchmarks.py](../../notebooks/05_m4_tx_benchmarks.py) |
| M5 Distributed & Vector | `uv run python benchmarks/m5_distributed_bench.py --seed 302` | `benchmarks/results/m5_*.json` (63 files) | [06_m5_distributed_benchmarks.py](../../notebooks/06_m5_distributed_benchmarks.py) |
| M6 End-to-End | `uv run python benchmarks/m6_e2e_bench.py --seed 302` | `benchmarks/results/m6_*.json` (7 files) | [07_m6_system_synthesis.py](../../notebooks/07_m6_system_synthesis.py) |
| M7 Bonus Vector ANN | `uv run python benchmarks/m7_vector_ann_bench.py --seed 302` | `benchmarks/results/m7_*.json` (82 files) | [08_m7_vector_ann_benchmarks.py](../../notebooks/08_m7_vector_ann_benchmarks.py) |

### Dataset and PDF report build

- EVA sample datasets are committed directly under `data/samples/` (`tickets.csv`, `tickets_labeled.csv`, `kb_articles.jsonl`) and `data/knowledge_base/`.
- TPC-H `SF=0.01` tables are generated deterministically in memory or on disk by `benchmarks/tpch.py` using `--seed 302`.
- Launch the interactive Dual-UI web app (requires `openrouterKey` in `.env`, or runs with automatic local fallback):

```bash
uv run python -m ticketdesk.web --port 8080
```

- The LaTeX source and compiled PDF of this report live at [final-technical-report.tex](final-technical-report.tex) and [final-technical-report.pdf](final-technical-report.pdf). Rebuild the PDF with:

```bash
pdflatex -interaction=nonstopmode -output-directory=docs/report docs/report/final-technical-report.tex
pdflatex -interaction=nonstopmode -output-directory=docs/report docs/report/final-technical-report.tex
```
