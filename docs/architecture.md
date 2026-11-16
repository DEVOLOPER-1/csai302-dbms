# System architecture

`csai302-dbms` separates the reusable database engine (`dbcore`) from the support-ticket demonstration workload (`ticketdesk`). At this stage, only M1 and M2 package skeletons exist as typed stubs and extension-point protocols.

## Package layers and dependency rule

- Application layer (`src/ticketdesk/`): defines table schemas (`schema.py`), deterministic synthetic data generation (`datagen/`), knowledge-base document loading (`knowledge/`), and the placeholder simulated agent (`agent/`). It imports `dbcore.catalog` and `dbcore.types` only.
- Engine layer (`src/dbcore/`): implements storage, indexing, security hooks, and query execution independently of any domain. `dbcore` never imports `ticketdesk` or any third-party/embedded database library.

## Milestone-to-package map

| Milestone | Package or module | Status |
| --- | --- | --- |
| M1 Storage | `src/dbcore/storage/disk.py`, `page.py`, `buffer/`, `layouts/` | Scaffolded stubs; not built yet |
| M2 Indexing and objects | `src/dbcore/storage/objects.py`, `src/dbcore/indexing/`, `security/`, `query/` | Scaffolded stubs; not built yet |
| M3 Query processing | `dbcore.query` (vectorized SELECT, join algorithms, cost optimizer, custom PEP 249 driver, SQLAlchemy ORM dialect, Alembic migrations) | Planned; module not created yet |
| M4 Transactions and recovery | `dbcore.tx` (MVCC, WAL, ARIES recovery, lock manager, deadlock detector) | Planned; module not created yet |
| M5 Distributed and vector search | `dbcore.distributed`, `dbcore.vector` (sharding, Raft, 2PC, exact top-k) | Planned; module not created yet |
| M6 Full integration | End-to-end `dbcore` + `ticketdesk.agent` workflow and CLI runner | Planned; module not created yet |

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

## Planned data flow for M1 and M2

In M1, records serialized through a `Layout` (`RowLayout` or `ColumnLayout`) are packed into `SlottedPage` byte arrays and cached in `BufferPool`. `BufferPool` delegates eviction decisions to a `ReplacementPolicy` (`LRUPolicy` or `FIFOPolicy`) and delegates physical file reads and writes to `DiskManager`, which persists page files under `.dbdata/`.

In M2, `QueryExecutor` parses minimal SQL-like lookup statements, consults `IndexSelector` to pick `BPlusTreeIndex` or `LSMTreeIndex`, resolves matching `RecordId` entries, and reads target pages via `BufferPool`. Variable-length payloads such as knowledge-base article bodies bypass fixed-size pages and go through `ObjectStore` in `src/dbcore/storage/objects.py`. Pages leaving or entering `DiskManager` pass through `EncryptionHook` in `src/dbcore/security/__init__.py`.

## Component diagram

```mermaid
flowchart TD
    App["ticketdesk (workload schemas, datagen, kb, planned agent)"]
    Query["M2/M3 QueryExecutor & Planned Optimizer"]
    Index["M2 Indexing (Index protocol: BPlusTreeIndex, LSMTreeIndex, IndexSelector)"]
    Tx["Planned M4 Transactions (MVCC, WAL, ARIES, Locks)"]
    Dist["Planned M5 Distributed & Exact Top-K Vector Search"]
    Pool["M1 BufferPool + ReplacementPolicy (LRU, FIFO)"]
    Layout["M1 Layout (RowLayout, ColumnLayout) & SlottedPage"]
    Obj["M2 ObjectStore (blobs)"]
    Sec["M2 EncryptionHook"]
    Disk["M1 DiskManager (.dbdata/)"]

    App --> Query
    App --> Obj
    Query --> Index
    Query --> Layout
    Query -. planned .-> Tx
    Query -. planned .-> Dist
    Index --> Pool
    Layout --> Pool
    Pool --> Sec
    Obj --> Sec
    Sec --> Disk
```
