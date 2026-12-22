"""PEP 249 (DB-API 2.0) driver for dbcore.

Supports CREATE TABLE, INSERT, and every query the engine's QueryExecutor accepts,
with ``?`` or ``:name`` parameters. TIMESTAMP values are ISO 8601 strings.
"""

from __future__ import annotations

from datetime import date, datetime, time
from pathlib import Path

from dbcore.dbapi.connection import Connection, Cursor
from dbcore.dbapi.exceptions import (
    DatabaseError,
    DataError,
    Error,
    IntegrityError,
    InterfaceError,
    InternalError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    Warning,  # noqa: A004 -- name mandated by PEP 249.
)
from dbcore.query import QueryExecutor
from dbcore.types import ColumnType

apilevel = "2.0"
threadsafety = 1  # Threads may share the module, but not connections.
paramstyle = "qmark"


def connect(
    data_dir: Path | str, executor: QueryExecutor | None = None, *, timeout: float = 5.0
) -> Connection:
    """Open (creating if needed) a database directory.

    ``timeout`` is how long a write waits for another connection's transaction.
    """
    return Connection(data_dir, executor, timeout=timeout)


class _TypeObject:
    """Compares equal to each matching ``description`` type code."""

    def __init__(self, *types: ColumnType) -> None:
        self.types = frozenset(types)

    def __eq__(self, other: object) -> bool:
        return other in self.types

    def __hash__(self) -> int:
        return hash(self.types)


STRING = _TypeObject(ColumnType.TEXT)
BINARY = _TypeObject(ColumnType.BYTES)
NUMBER = _TypeObject(ColumnType.INT, ColumnType.FLOAT, ColumnType.BOOL)
DATETIME = _TypeObject(ColumnType.TIMESTAMP)
ROWID = _TypeObject()

Binary = bytes


def Date(year: int, month: int, day: int) -> str:  # noqa: N802 -- PEP 249 name.
    """Build an ISO date string."""
    return date(year, month, day).isoformat()


def Time(hour: int, minute: int, second: int) -> str:  # noqa: N802 -- PEP 249 name.
    """Build an ISO time string."""
    return time(hour, minute, second).isoformat()


def Timestamp(  # noqa: N802 -- PEP 249 name.
    year: int, month: int, day: int, hour: int, minute: int, second: int
) -> str:
    """Build an ISO timestamp string."""
    return datetime(year, month, day, hour, minute, second).isoformat()


def DateFromTicks(ticks: float) -> str:  # noqa: N802 -- PEP 249 name.
    """Build an ISO date string from a Unix timestamp in local time."""
    return date.fromtimestamp(ticks).isoformat()


def TimeFromTicks(ticks: float) -> str:  # noqa: N802 -- PEP 249 name.
    """Build an ISO time string from a Unix timestamp in local time."""
    return datetime.fromtimestamp(ticks).time().isoformat(timespec="seconds")


def TimestampFromTicks(ticks: float) -> str:  # noqa: N802 -- PEP 249 name.
    """Build an ISO timestamp string from a Unix timestamp in local time."""
    return datetime.fromtimestamp(ticks).isoformat(timespec="seconds")


__all__ = [
    "BINARY",
    "DATETIME",
    "NUMBER",
    "ROWID",
    "STRING",
    "Binary",
    "Connection",
    "Cursor",
    "DataError",
    "DatabaseError",
    "Date",
    "DateFromTicks",
    "Error",
    "IntegrityError",
    "InterfaceError",
    "InternalError",
    "NotSupportedError",
    "OperationalError",
    "ProgrammingError",
    "Time",
    "TimeFromTicks",
    "Timestamp",
    "TimestampFromTicks",
    "Warning",
    "apilevel",
    "connect",
    "paramstyle",
    "threadsafety",
]
