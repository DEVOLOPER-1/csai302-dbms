"""Shared M4 types and dependency-free WAL/lock integration contracts."""

from __future__ import annotations

from enum import StrEnum
from typing import NewType, Protocol

from dbcore.types import Record, Value

TxnId = NewType("TxnId", int)


class IsolationLevel(StrEnum):
    READ_COMMITTED = "READ_COMMITTED"
    REPEATABLE_READ = "REPEATABLE_READ"
    SERIALIZABLE = "SERIALIZABLE"


class TxnState(StrEnum):
    ACTIVE = "ACTIVE"
    COMMITTED = "COMMITTED"
    ABORTED = "ABORTED"


class TransactionError(RuntimeError):
    """Invalid transaction use or failure before a durable commit decision."""


class SerializationError(TransactionError):
    """A concurrency conflict aborted the transaction; retry the whole transaction."""


class DeadlockError(TransactionError):
    def __init__(self, victim_txn_id: TxnId, cycle: tuple[TxnId, ...] = ()) -> None:
        self.victim_txn_id, self.cycle = victim_txn_id, cycle
        super().__init__(f"Deadlock victim {victim_txn_id}: {cycle}")


class WALProtocol(Protocol):
    """#30 adapter: preserve per-transaction prev_lsn links inside append().

    COMMIT is forced before TableStore pages can reach disk. Recovery must replay
    committed logical after-images if a crash interrupts the catalog checkpoint.
    String record types match LogRecordType(StrEnum). No page-steal before commit.
    """

    def append(
        self,
        *,
        txn_id: TxnId,
        record_type: str,
        table_name: str | None = None,
        key: Value = None,
        before_image: Record | None = None,
        after_image: Record | None = None,
    ) -> int: ...

    def flush_to(self, lsn: int) -> None: ...


class LockManagerProtocol(Protocol):
    """#31 adapter: acquire may block/raise; release_all must be idempotent.

    The manager never holds its own mutex while waiting in acquire(). Resource
    is (table_name, logical_key), mode is 'S' or 'X'. MVCC reads use snapshots;
    SERIALIZABLE additionally validates point/range reads at commit.
    """

    def acquire(self, txn_id: TxnId, resource: tuple[str, Value], mode: str) -> None: ...

    def release_all(self, txn_id: TxnId) -> None: ...
