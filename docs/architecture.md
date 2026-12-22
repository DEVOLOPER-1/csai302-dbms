# System architecture

`csai302-dbms` separates the reusable database engine (`dbcore`) from the support-ticket demonstration workload (`ticketdesk`). Milestones M1 through M6 and optional Bonus M7 are completed on `main`, accompanied by the live Dual-UI observability web app in `src/ticketdesk/web/`.

## Package layers and dependency rule

- Application layer (`src/ticketdesk/`): defines the EVA support-ticket schemas (`schema.py`), SQLAlchemy ORM models (`models.py`), CSV/JSONL/embedding KB loaders (`knowledge/`), the offline HMAS-MoE `TriagePipeline` (`agent/triage.py`), the optional OpenRouter free-model client (`agent/openrouter.py`), and the live Dual-UI HTTP/SSE web server (`web/`). It imports `dbcore` public APIs only.
- Engine layer (`src/dbcore/`): implements storage, indexing, security hooks, query execution, ORM connectivity, MVCC/2PL/WAL/ARIES transactions, distributed sharding/Raft/2PC, and exact plus IVF-Flat vector search independently of any domain. `dbcore` never imports `ticketdesk` or any third-party or embedded database library.

## Milestone-to-package map

| Milestone | Package or module | Status |
| --- | --- | --- |
| M1 Storage | `src/dbcore/storage/disk.py`, `page.py`, `buffer/`, `layouts/`, `table.py`, `catalog/` | Completed |
| M2 Indexing and objects | `src/dbcore/storage/objects.py`, `src/dbcore/indexing/`, `security/`, `query/` | Completed |
| M3 Query processing | `dbcore.dbapi`, `dbcore.sqlalchemy_dialect`, `dbcore.query` (`parser.py`, `vectorized.py`, `joins.py`, `stats.py`, `planner.py`, `explain.py`, `executor.py`), `ticketdesk.models` | Completed |
| M4 Transactions and recovery | `dbcore.tx` (`mvcc.py`, `wal.py`, `recovery.py`, `locks.py`) | Completed |
| M5 Distributed and exact vector | `dbcore.distributed` (`node.py`, `sharding.py`, `raft.py`, `twopc.py`), `dbcore.vector` (`store.py`, `exact.py`) | Completed |
| M6 Full integration | `ticketdesk.agent.triage`, `ticketdesk.knowledge`, `dbcore.cli`, `docs/report/final-technical-report.{md,tex,pdf}` | Completed |
| M7 (Bonus) Vector ANN and hybrid | `ticketdesk.knowledge.embeddings`, `dbcore.vector.ann`, `dbcore.query.hybrid` | Completed (`#42` to `#43`) |
| Live Dual-UI Demo | `ticketdesk.agent.openrouter`, `ticketdesk.web` (`engine.py`, `server.py`, `static/`) | Completed |

## Extension-point interfaces

Three `typing.Protocol` definitions allow swapping buffer policies, physical page layouts, and index structures without modifying callers.

### ReplacementPolicy

Defined in [policies/base.py](file:///home/youssef/projects/ADB_project/src/dbcore/storage/buffer/policies/base.py). Tracks buffer pool frame usage and selects unpinned eviction victims (`LRUPolicy` and `FIFOPolicy` in M1):

```python
class ReplacementPolicy(Protocol):
    def record_access(self, page_id: PageId) -> None: ...
    def pin(self, page_id: PageId) -> None: ...
    def unpin(self, page_id: PageId) -> None: ...
    def evict(self) -> PageId | None: ...
    def remove(self, page_id: PageId) -> None: ...
    def size(self) -> int: ...
```

### Layout

Defined in [layouts/base.py](file:///home/youssef/projects/ADB_project/src/dbcore/storage/layouts/base.py). Encodes and decodes table records inside a slotted page payload (`RowLayout` and `ColumnLayout` in M1):

```python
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
```

### Index

Defined in [indexing/base.py](file:///home/youssef/projects/ADB_project/src/dbcore/indexing/base.py). Provides point and range lookup semantics across `BPlusTreeIndex` and `LSMTreeIndex` in M2:

```python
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
```

## Data flow for M1 and M2 (implemented)

In M1, records serialized through a `Layout` (`RowLayout` or `ColumnLayout`) are packed into `SlottedPage` byte arrays and cached in `BufferPool`. `BufferPool` delegates eviction decisions to a `ReplacementPolicy` (`LRUPolicy` or `FIFOPolicy`) and delegates physical file reads and writes to `DiskManager`, which persists page files under `.dbdata/`.

In M2, `QueryExecutor` parses minimal SQL-like lookup statements, consults `IndexSelector` to pick `BPlusTreeIndex` or `LSMTreeIndex`, resolves matching `RecordId` entries, and reads target pages via `BufferPool`. Variable-length payloads such as knowledge-base article bodies bypass fixed-size pages and go through `ObjectStore` in `src/dbcore/storage/objects.py`. Pages leaving or entering `DiskManager` pass through `EncryptionHook` in `src/dbcore/security/__init__.py`.

## Component diagram

```mermaid
flowchart TD
    App["ticketdesk (EVA schemas, KB loader, TriagePipeline, Dual-UI Web + OpenRouter)"]
    Query["M2/M3/M7 QueryExecutor, SQLAlchemy Dialect, Optimizer, HybridSearch"]
    Index["M2 Indexing (BPlusTreeIndex, LSMTreeIndex, IndexSelector)"]
    Tx["M4 Transactions (MVCC, WAL, ARIES, Strict 2PL Locks)"]
    Dist["M5/M7 Distributed (Sharding, Raft, 2PC) & Vector (Exact, IVF-Flat)"]
    Pool["M1 BufferPool + ReplacementPolicy (LRU, FIFO)"]
    Layout["M1 Layout (RowLayout, ColumnLayout) & SlottedPage"]
    Obj["M2 ObjectStore (blobs)"]
    Sec["M2 EncryptionHook"]
    Disk["M1/M4 DiskManager & WALDiskManager (.dbdata/)"]

    App --> Query
    App --> Obj
    App --> Dist
    Query --> Index
    Query --> Layout
    Query --> Tx
    Query --> Dist
    Dist --> Tx
    Index --> Pool
    Layout --> Pool
    Tx --> Pool
    Tx --> Disk
    Dist --> Obj
    Pool --> Sec
    Obj --> Sec
    Sec --> Disk
```
