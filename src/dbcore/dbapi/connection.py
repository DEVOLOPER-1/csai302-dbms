"""PEP 249 connections and cursors over TableStore and QueryExecutor.

Connections to one directory within a process share a single DiskManager and
BufferPool, because each DiskManager allocates page numbers independently. Tables
only ever gain new pages, so a transaction is a private list of page identifiers:
COMMIT publishes the lists in one atomic catalog save and ROLLBACK forgets them
(leaving unreferenced pages in the file). Readers see the latest committed state,
plus their own writes. One connection may write at a time.

Opening one directory from several processes at once is not supported.
"""

from __future__ import annotations

import threading
from collections.abc import Generator, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from pathlib import Path
from types import TracebackType
from typing import Self

from dbcore.catalog import Catalog, TableSchema
from dbcore.config import StorageConfig
from dbcore.dbapi import _sql
from dbcore.dbapi.exceptions import (
    DatabaseError,
    DataError,
    Error,
    IntegrityError,
    InterfaceError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
)
from dbcore.errors import (
    CatalogError,
    DbCoreError,
    IndexKeyError,
    QuerySyntaxError,
    StorageError,
)
from dbcore.query import QueryExecutor
from dbcore.storage.buffer import BufferPool, LRUPolicy
from dbcore.storage.disk import DiskManager
from dbcore.storage.layouts import ColumnLayout, RowLayout
from dbcore.storage.table import TableStore
from dbcore.types import PageId, Record, Value

PAGE_FILE = "pages.db"
CATALOG_FILE = "catalog.json"

type Row = tuple[Value, ...]
type ColumnDescription = tuple[str, str | None, None, None, None, None, bool | None]


@contextmanager
def _translate_errors() -> Generator[None]:
    """Map engine exceptions onto the PEP 249 hierarchy."""
    try:
        yield
    except Error:
        raise
    except (QuerySyntaxError, CatalogError, IndexKeyError) as exc:
        raise ProgrammingError(str(exc)) from exc
    except (StorageError, OSError) as exc:
        raise OperationalError(str(exc)) from exc
    except DbCoreError as exc:
        raise DatabaseError(str(exc)) from exc


class _Database:
    """Storage handles shared by every connection to one directory in this process."""

    _open: dict[Path, _Database] = {}
    _open_lock = threading.Lock()

    def __init__(self, data_dir: Path) -> None:
        config = StorageConfig(data_dir)
        data_dir.mkdir(parents=True, exist_ok=True)
        self.data_dir = data_dir
        self.catalog = Catalog.load(data_dir / CATALOG_FILE)
        self.disk = DiskManager(data_dir / PAGE_FILE, page_size=config.page_size)
        self.pool = BufferPool(
            self.disk, LRUPolicy(config.buffer_pool_pages), config.buffer_pool_pages
        )
        self.version = 0
        self.latch = threading.RLock()  # Held for one statement; guards the buffer pool.
        self.writer = threading.Lock()  # Held by the writing transaction until it ends.
        self.users = 0

    @classmethod
    def acquire(cls, data_dir: Path) -> _Database:
        path = Path(data_dir).resolve()
        with cls._open_lock:
            database = cls._open.get(path)
            if database is None:
                database = cls._open[path] = cls(path)
            database.users += 1
            return database

    def release(self) -> None:
        with self._open_lock:
            self.users -= 1
            if self.users == 0:
                del self._open[self.data_dir]
                self.disk.close()


class Connection:
    """A DB-API connection with implicit transactions.

    ``executor`` may be supplied to choose an index selector or workload hint. Indexes
    built through ``connection.executor`` are dropped when their table changes, since
    the engine does not maintain them; queries then fall back to a correct full scan.
    """

    def __init__(
        self,
        data_dir: Path | str,
        executor: QueryExecutor | None = None,
        *,
        timeout: float = 5.0,
    ) -> None:
        self.closed = True  # Until opening succeeds.
        self.executor = executor if executor is not None else QueryExecutor()
        self.timeout = timeout
        self._stores: dict[str, TableStore] = {}
        self._dirty: set[str] = set()
        self._rolled_back: set[str] = set()  # The executor cannot unregister a table.
        self._keys: dict[str, tuple[TableStore, set[Value]]] = {}
        self._writing = False
        self._seen_version = -1
        with _translate_errors():
            self._database = _Database.acquire(Path(data_dir))
        self.closed = False

    def _check_open(self) -> None:
        if self.closed:
            raise InterfaceError("Connection is closed")

    def _install(self, schema: TableSchema, layout_name: str, page_ids: list[PageId]) -> TableStore:
        """Register a new store object, which makes the executor drop stale indexes."""
        layout = ColumnLayout() if layout_name == "column" else RowLayout()
        store = TableStore(schema, self._database.pool, layout, page_ids)
        self._adopt(store)
        return store

    def _adopt(self, store: TableStore) -> None:
        self.executor.register_table(store.schema.name, store)
        self._stores[store.schema.name] = store
        self._rolled_back.discard(store.schema.name)

    def _refresh(self) -> None:
        """Pick up tables and rows committed by other connections."""
        if self._seen_version == self._database.version:
            return
        for name, table in self._database.catalog.tables.items():
            store = self._stores.get(name)
            if name not in self._dirty and (store is None or store.page_ids != table.page_ids):
                self._install(table.schema, table.layout_name, table.page_ids)
        self._seen_version = self._database.version

    @contextmanager
    def _reading(self) -> Generator[None]:
        self._check_open()
        with self._database.latch, _translate_errors():
            self._refresh()
            yield

    @contextmanager
    def _changing(self) -> Generator[None]:
        """Join or start the write transaction; a failed first statement leaves none open."""
        self._check_open()
        if not self._writing:
            if not self._database.writer.acquire(timeout=self.timeout):
                raise OperationalError("Database is locked by another writing connection")
            self._writing = True
        try:
            with self._reading():
                yield
        finally:
            if not self._dirty:
                self._end_write()

    def _end_write(self) -> None:
        self._dirty.clear()
        if self._writing:
            self._writing = False
            self._database.writer.release()

    def table_names(self) -> list[str]:
        """Return the names of visible tables."""
        with self._reading():
            return sorted(self._stores)

    def table_schema(self, name: str) -> TableSchema | None:
        """Return a visible table's schema, or None when it does not exist."""
        with self._reading():
            store = self._stores.get(name)
            return store.schema if store is not None else None

    def _create(self, statement: _sql.CreateTable) -> None:
        name = statement.schema.name
        with self._changing():
            if name in self._stores:
                if statement.if_not_exists:
                    return
                raise ProgrammingError(f"Table {name!r} already exists")
            self._install(statement.schema, StorageConfig().default_layout, [])
            self._dirty.add(name)

    def _primary_keys(self, store: TableStore, key: str) -> set[Value]:
        cached = self._keys.get(store.schema.name)
        if cached is not None and cached[0] is store:
            return cached[1]
        return {row[key] for _, row in store.scan(columns=[key])}

    def _insert(self, table: str, columns: tuple[str, ...] | None, rows: Sequence[Row]) -> int:
        """Append all rows or none."""
        with self._changing():
            store = self._stores.get(table)
            if store is None:
                raise ProgrammingError(f"Unknown table {table!r}")
            schema = store.schema
            names = columns if columns is not None else schema.column_names()
            unknown = set(names) - set(schema.column_names())
            if unknown:
                raise ProgrammingError(f"Unknown column {min(unknown)!r} in table {table!r}")
            records: list[Record] = []
            required = [column.name for column in schema.columns if not column.nullable]
            for row in rows:
                if len(row) != len(names):
                    raise ProgrammingError(f"INSERT has {len(names)} columns but {len(row)} values")
                record = dict(zip(names, row, strict=True))
                for name in required:
                    if record.get(name) is None:
                        raise IntegrityError(f"NOT NULL constraint failed: {table}.{name}")
                records.append(record)
            key = schema.primary_key
            keys: set[Value] = set()
            if key is not None:
                existing = self._primary_keys(store, key)
                for record in records:
                    if record[key] in existing or record[key] in keys:
                        raise IntegrityError(f"Primary key constraint failed: {table}.{key}")
                    keys.add(record[key])
                keys |= existing
            if not records:
                return 0
            # Write to a separate store, so a failure part-way leaves the table untouched.
            changed = TableStore(schema, self._database.pool, store.layout, store.page_ids)
            try:
                changed.insert_records(records)
            except (CatalogError, UnicodeError) as exc:
                raise DataError(str(exc)) from exc
            self._adopt(changed)
            self._keys[table] = (changed, keys)
            self._dirty.add(table)
            return len(records)

    def _query(self, text: str) -> tuple[list[ColumnDescription], list[Row]]:
        with self._reading():
            query = self.executor.parse(text)
            if query.table_name in self._rolled_back:
                raise ProgrammingError(f"Unknown table {query.table_name!r}")
            records = self.executor.execute(query)
            store = self._stores.get(query.table_name)
            known = {column.name: column for column in store.schema.columns} if store else {}
            names = tuple(records[0]) if records else query.columns or tuple(known)
            description: list[ColumnDescription] = []
            for name in names:
                column = known.get(name)
                description.append(
                    (
                        name,
                        column.col_type if column else None,
                        None,
                        None,
                        None,
                        None,
                        column.nullable if column else None,
                    )
                )
            return description, [tuple(record[name] for name in names) for record in records]

    def cursor(self) -> Cursor:
        """Return a new cursor."""
        self._check_open()
        return Cursor(self)

    def commit(self) -> None:
        """Persist pages, then publish every changed table in one catalog replacement."""
        self._check_open()
        if not self._writing:
            return
        database = self._database
        with database.latch, _translate_errors():
            database.pool.flush_all()
            path = database.data_dir / CATALOG_FILE
            catalog = Catalog.load(path)
            for name in self._dirty:
                store = self._stores[name]
                catalog.register_table(store.schema, store.layout_name, store.page_ids)
            catalog.save(path)
            database.catalog = catalog
            database.version += 1
        self._end_write()

    def rollback(self) -> None:
        """Forget every change since the last commit."""
        self._check_open()
        if not self._writing:
            return
        with self._database.latch, _translate_errors():
            for name in self._dirty:
                table = self._database.catalog.tables.get(name)
                if table is not None:
                    self._install(table.schema, table.layout_name, table.page_ids)
                else:
                    store = self._stores[name]
                    self._install(store.schema, store.layout_name, [])
                    del self._stores[name]
                    self._rolled_back.add(name)
        self._end_write()

    def close(self) -> None:
        """Roll back unfinished work and release the storage handles; idempotent."""
        if self.closed:
            return
        try:
            self.rollback()
        finally:
            self._end_write()
            self.closed = True
            self._database.release()

    def __enter__(self) -> Self:
        self._check_open()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Commit on success or roll back on error, then close."""
        try:
            if exc_type is None and not self.closed:
                self.commit()
        finally:
            self.close()


class Cursor:
    """Execute statements and fetch their results."""

    def __init__(self, connection: Connection) -> None:
        self.connection = connection
        self.arraysize = 1
        self.description: list[ColumnDescription] | None = None
        self.rowcount = -1
        self.lastrowid: None = None  # Tables have no implicit integer row identifier.
        self.closed = False
        self._rows: list[Row] = []
        self._position = 0

    def _reset(self) -> None:
        if self.closed:
            raise InterfaceError("Cursor is closed")
        self.connection._check_open()
        self.description = None
        self.rowcount = -1
        self._rows = []
        self._position = 0

    def execute(self, operation: str, parameters: _sql.Parameters | None = None) -> Self:
        """Run one statement with ``?`` or ``:name`` parameters bound as inert data."""
        self._reset()
        tokens = _sql.bind(_sql.tokenize(operation), parameters)
        verb = _sql.verb(tokens)
        if verb == "CREATE":
            self.connection._create(_sql.parse_create(tokens))
        elif verb == "INSERT":
            insert = _sql.parse_insert(tokens)
            self.rowcount = self.connection._insert(insert.table_name, insert.columns, insert.rows)
        elif verb in ("UPDATE", "DELETE", "DROP", "ALTER"):
            raise NotSupportedError(f"{verb} is not supported by the storage engine")
        else:
            self.description, self._rows = self.connection._query(_sql.render(tokens))
            self.rowcount = len(self._rows)
        return self

    def executemany(self, operation: str, seq_of_parameters: Iterable[_sql.Parameters]) -> Self:
        """Insert every parameter set as one packed, all-or-nothing batch."""
        self._reset()
        tokens = _sql.tokenize(operation)
        if _sql.verb(tokens) != "INSERT":
            raise ProgrammingError("executemany() supports only INSERT")
        inserts = [_sql.parse_insert(_sql.bind(tokens, item)) for item in seq_of_parameters]
        self.rowcount = 0
        if inserts:
            rows = [row for insert in inserts for row in insert.rows]
            first = inserts[0]
            self.rowcount = self.connection._insert(first.table_name, first.columns, rows)
        return self

    def _check_results(self) -> None:
        if self.closed:
            raise InterfaceError("Cursor is closed")
        self.connection._check_open()
        if self.description is None:
            raise ProgrammingError("No query results to fetch")

    def fetchone(self) -> Row | None:
        """Return the next row, or None when exhausted."""
        rows = self.fetchmany(1)
        return rows[0] if rows else None

    def fetchmany(self, size: int | None = None) -> list[Row]:
        """Return up to ``size`` rows (default ``arraysize``)."""
        self._check_results()
        count = self.arraysize if size is None else size
        if count < 0:
            raise ProgrammingError("fetchmany() size must be nonnegative")
        rows = self._rows[self._position : self._position + count]
        self._position += len(rows)
        return rows

    def fetchall(self) -> list[Row]:
        """Return every remaining row."""
        self._check_results()
        rows = self._rows[self._position :]
        self._position = len(self._rows)
        return rows

    def __iter__(self) -> Iterator[Row]:
        while (row := self.fetchone()) is not None:
            yield row

    def close(self) -> None:
        """Discard results; the cursor is unusable afterwards."""
        self.closed = True
        self._rows = []

    def setinputsizes(self, sizes: Sequence[object] | Mapping[str, object]) -> None:
        """Accepted and ignored, as PEP 249 permits."""

    def setoutputsize(self, size: int, column: int | None = None) -> None:
        """Accepted and ignored, as PEP 249 permits."""

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()
