"""Durable Two-Phase Commit (2PC) coordinator and participant protocol (Milestone M5)."""

from __future__ import annotations

import json
import os
import threading
import uuid
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FuturesTimeoutError
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Literal, Protocol, runtime_checkable

from dbcore.storage.table import TableStore
from dbcore.types import Record


class Vote(StrEnum):
    """Participant Phase 1 vote."""

    COMMIT = "COMMIT"
    ABORT = "ABORT"


class DTxState(StrEnum):
    """Distributed transaction lifecycle state."""

    INIT = "INIT"
    PREPARING = "PREPARING"
    COMMITTED = "COMMITTED"
    ABORTED = "ABORTED"


@dataclass(frozen=True)
class ShardOperation:
    """Single logical write staged on a participant shard."""

    table_name: str
    op: Literal["insert", "update"]
    key: str
    record: Record

    def to_dict(self) -> dict[str, object]:
        return {
            "table_name": self.table_name,
            "op": self.op,
            "key": self.key,
            "record": dict(self.record),
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, object]) -> ShardOperation:
        op_val = str(raw["op"])
        if op_val not in ("insert", "update"):
            raise ValueError(f"Unsupported ShardOperation op: {op_val!r}")
        raw_rec = raw["record"]
        if not isinstance(raw_rec, dict):
            raise ValueError("ShardOperation record must be a dict")
        return cls(
            table_name=str(raw["table_name"]),
            op="insert" if op_val == "insert" else "update",
            key=str(raw["key"]),
            record=dict(raw_rec),
        )


@runtime_checkable
class TwoPCParticipantProtocol(Protocol):
    """Protocol implemented by shard nodes participating in 2PC."""

    shard_id: str

    def prepare(self, dtx_id: str, operations: Sequence[ShardOperation]) -> Vote:
        """Validate and durably stage operations, returning Vote.COMMIT or Vote.ABORT."""
        ...

    def commit(self, dtx_id: str) -> None:
        """Idempotently apply prepared operations and release local locks."""
        ...

    def abort(self, dtx_id: str) -> None:
        """Idempotently discard prepared operations and release local locks."""
        ...


class CoordinatorLog:
    """Append-only fsynced JSONL log recording 2PC coordinator decisions."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._mu = threading.Lock()

    def append(self, event: str, dtx_id: str, participants: Sequence[str] = ()) -> None:
        """Durably append one coordinator decision record."""
        entry = {"event": event, "dtx_id": dtx_id, "participants": list(participants)}
        line = json.dumps(entry, separators=(",", ":")) + "\n"
        with self._mu, self.path.open("a", encoding="utf-8") as handle:
            handle.write(line)
            handle.flush()
            os.fsync(handle.fileno())

    def replay(self) -> dict[str, dict[str, object]]:
        """Replay log records into per-dtx_id latest state and participant lists."""
        if not self.path.exists():
            return {}
        txns: dict[str, dict[str, object]] = {}
        with self.path.open("r", encoding="utf-8") as handle:
            for raw_line in handle:
                line = raw_line.strip()
                if not line:
                    continue
                rec = json.loads(line)
                dtx_id = str(rec["dtx_id"])
                info = txns.setdefault(
                    dtx_id,
                    {"participants": [], "decision": None, "done": False},
                )
                if rec.get("participants"):
                    info["participants"] = list(rec["participants"])
                event = str(rec["event"])
                if event in ("DECISION_COMMIT", "DECISION_ABORT"):
                    info["decision"] = event
                elif event == "DONE":
                    info["done"] = True
        return txns


class TwoPCParticipant:
    """Durable shard participant storing PREPARED/COMMITTED/ABORTED state on disk."""

    def __init__(
        self,
        shard_id: str,
        log_path: Path,
        stores: Mapping[str, TableStore],
    ) -> None:
        self.shard_id = shard_id
        self.log_path = Path(log_path)
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self._stores = dict(stores)
        self._mu = threading.Lock()
        self._staged: dict[str, list[ShardOperation]] = {}
        # Prepared before a restart: their rows may already be on disk.
        self._recovered: set[str] = set()
        self._locked_keys: dict[tuple[str, str], str] = {}
        self._final_state: dict[str, Literal["COMMITTED", "ABORTED"]] = {}
        self._replay_log()

    def prepare(self, dtx_id: str, operations: Sequence[ShardOperation]) -> Vote:
        """Validate operations, acquire local key locks, and fsync PREPARED before voting."""
        with self._mu:
            if self._final_state.get(dtx_id) == "ABORTED":
                return Vote.ABORT
            if dtx_id in self._staged or self._final_state.get(dtx_id) == "COMMITTED":
                return Vote.COMMIT

            if not self._validate_operations(dtx_id, operations):
                self._append_log({"event": "ABORTED", "dtx_id": dtx_id})
                self._final_state[dtx_id] = "ABORTED"
                return Vote.ABORT

            ops_list = list(operations)
            self._append_log(
                {
                    "event": "PREPARED",
                    "dtx_id": dtx_id,
                    "operations": [op.to_dict() for op in ops_list],
                }
            )
            self._staged[dtx_id] = ops_list
            for op in ops_list:
                self._locked_keys[(op.table_name, op.key)] = dtx_id
            return Vote.COMMIT

    def commit(self, dtx_id: str) -> None:
        """Idempotently apply staged operations to local TableStores and release locks.

        A failed commit leaves the transaction prepared, so it can be retried.
        """
        with self._mu:
            if self._final_state.get(dtx_id) == "COMMITTED":
                return
            ops = self._staged.get(dtx_id, [])
            stores = {op.table_name: self._stores[op.table_name] for op in ops}
            old_pages = {name: list(store.page_ids) for name, store in stores.items()}
            try:
                for op in ops:
                    replace = op.op == "update" or dtx_id in self._recovered
                    if not (replace and self._replace_row(stores[op.table_name], op.record)):
                        stores[op.table_name].insert_record(op.record)
                for store in stores.values():
                    store.flush()
                self._append_log({"event": "COMMITTED", "dtx_id": dtx_id})
            except Exception:
                for name, page_ids in old_pages.items():
                    stores[name].page_ids = page_ids
                raise
            self._staged.pop(dtx_id, None)
            self._recovered.discard(dtx_id)
            self._release_locks(dtx_id)
            self._final_state[dtx_id] = "COMMITTED"

    def abort(self, dtx_id: str) -> None:
        """Idempotently discard staged operations and release local locks."""
        with self._mu:
            if self._final_state.get(dtx_id) == "ABORTED":
                return
            self._staged.pop(dtx_id, None)
            self._recovered.discard(dtx_id)
            self._release_locks(dtx_id)
            self._append_log({"event": "ABORTED", "dtx_id": dtx_id})
            self._final_state[dtx_id] = "ABORTED"

    @property
    def prepared_dtx_ids(self) -> set[str]:
        """Return currently prepared but undecided distributed transaction IDs."""
        with self._mu:
            return set(self._staged)

    @staticmethod
    def _replace_row(store: TableStore, record: Record) -> bool:
        """Replace the row with the same primary key; return False when there is none.

        The page's rows are written to new pages, so the old version stays intact on disk
        until ``flush`` publishes the new page list in the catalog.
        """
        key = store.schema.primary_key
        if key is None:
            return False
        for row_id, row in store.scan([key]):
            if row[key] != record[key]:
                continue
            batch = [item for rid, item in store.scan() if rid.page_id == row_id.page_id]
            batch[int(row_id.slot_id)] = record
            position, count = store.page_ids.index(row_id.page_id), len(store.page_ids)
            store.insert_records(batch)
            new_pages = store.page_ids[count:]
            del store.page_ids[count:]
            store.page_ids[position : position + 1] = new_pages
            return True
        return False

    @staticmethod
    def _can_update(
        store: TableStore, op: ShardOperation, earlier: Sequence[ShardOperation]
    ) -> bool:
        """Check that the row exists, or that this transaction inserts it first."""
        key = store.schema.primary_key
        if key is None or str(op.record[key]) != op.key:
            return False
        return any(
            item.table_name == op.table_name and item.record[key] == op.record[key]
            for item in earlier
        ) or any(row[key] == op.record[key] for _, row in store.scan([key]))

    def _validate_operations(self, dtx_id: str, operations: Sequence[ShardOperation]) -> bool:
        for index, op in enumerate(operations):
            store = self._stores.get(op.table_name)
            if store is None:
                return False
            owner = self._locked_keys.get((op.table_name, op.key))
            if owner is not None and owner != dtx_id:
                return False
            for col in store.schema.columns:
                if col.name not in op.record:
                    return False
                if not col.nullable and op.record[col.name] is None:
                    return False
            if op.op == "update" and not self._can_update(store, op, operations[:index]):
                return False
        return True

    def _release_locks(self, dtx_id: str) -> None:
        for key in [k for k, owner in self._locked_keys.items() if owner == dtx_id]:
            del self._locked_keys[key]

    def _append_log(self, entry: Mapping[str, object]) -> None:
        line = json.dumps(entry, separators=(",", ":")) + "\n"
        with self.log_path.open("a", encoding="utf-8") as handle:
            handle.write(line)
            handle.flush()
            os.fsync(handle.fileno())

    def _replay_log(self) -> None:
        if not self.log_path.exists():
            return
        with self.log_path.open("r", encoding="utf-8") as handle:
            for raw_line in handle:
                line = raw_line.strip()
                if not line:
                    continue
                rec = json.loads(line)
                dtx_id = str(rec["dtx_id"])
                event = str(rec["event"])
                if event == "PREPARED":
                    ops = [ShardOperation.from_dict(item) for item in rec.get("operations", [])]
                    self._staged[dtx_id] = ops
                    self._recovered.add(dtx_id)
                    for op in ops:
                        self._locked_keys[(op.table_name, op.key)] = dtx_id
                elif event == "COMMITTED":
                    self._staged.pop(dtx_id, None)
                    self._recovered.discard(dtx_id)
                    self._release_locks(dtx_id)
                    self._final_state[dtx_id] = "COMMITTED"
                elif event == "ABORTED":
                    self._staged.pop(dtx_id, None)
                    self._recovered.discard(dtx_id)
                    self._release_locks(dtx_id)
                    self._final_state[dtx_id] = "ABORTED"


class TwoPhaseCoordinator:
    """Durable 2PC coordinator managing atomic commit/abort across shard participants."""

    def __init__(
        self,
        log_path: Path,
        participants: Mapping[str, TwoPCParticipantProtocol],
        *,
        prepare_timeout_sec: float = 2.0,
    ) -> None:
        if prepare_timeout_sec <= 0:
            raise ValueError("prepare_timeout_sec must be positive")
        self.log = CoordinatorLog(log_path)
        self._participants = dict(participants)
        self._prepare_timeout_sec = prepare_timeout_sec

    def execute_distributed_tx(
        self,
        shard_ops: Mapping[str, Sequence[ShardOperation]],
        *,
        dtx_id: str | None = None,
        crash_after_decision: bool = False,
    ) -> DTxState:
        """Run Phase 1 (Prepare) and Phase 2 (Commit/Abort) across participating shards."""
        tx_id = dtx_id or f"dtx-{uuid.uuid4().hex[:12]}"
        shard_ids = list(shard_ops.keys())
        if not shard_ids:
            return DTxState.COMMITTED

        self.log.append("PREPARING", tx_id, shard_ids)

        all_commit = True
        for shard_id in shard_ids:
            participant = self._participants.get(shard_id)
            if participant is None:
                all_commit = False
                break
            vote = self._call_prepare(participant, tx_id, shard_ops[shard_id])
            if vote != Vote.COMMIT:
                all_commit = False
                break

        decision = "DECISION_COMMIT" if all_commit else "DECISION_ABORT"
        # Durable decision log is the point of no return for crash recovery.
        self.log.append(decision, tx_id, shard_ids)

        if crash_after_decision:
            raise RuntimeError(f"Simulated coordinator crash after {decision} for {tx_id}")

        target_state = DTxState.COMMITTED if all_commit else DTxState.ABORTED
        if self._deliver_phase2(tx_id, shard_ids, commit=all_commit):
            self.log.append("DONE", tx_id, shard_ids)
        return target_state

    def recover_pending(self) -> dict[str, DTxState]:
        """Replay coordinator log and finish all undecided or undelivered transactions."""
        recovered: dict[str, DTxState] = {}
        for dtx_id, info in self.log.replay().items():
            if info["done"]:
                continue
            raw_participants = info["participants"]
            shard_ids = (
                [str(p) for p in raw_participants] if isinstance(raw_participants, list) else []
            )
            # Presumed abort: transactions with only PREPARING and no decision abort cleanly.
            should_commit = info["decision"] == "DECISION_COMMIT"
            if info["decision"] is None:
                self.log.append("DECISION_ABORT", dtx_id, shard_ids)

            if self._deliver_phase2(dtx_id, shard_ids, commit=should_commit):
                self.log.append("DONE", dtx_id, shard_ids)
                recovered[dtx_id] = DTxState.COMMITTED if should_commit else DTxState.ABORTED
        return recovered

    def _call_prepare(
        self,
        participant: TwoPCParticipantProtocol,
        dtx_id: str,
        ops: Sequence[ShardOperation],
    ) -> Vote:
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(participant.prepare, dtx_id, ops)
            try:
                return future.result(timeout=self._prepare_timeout_sec)
            except FuturesTimeoutError, Exception:
                return Vote.ABORT

    def _deliver_phase2(
        self,
        dtx_id: str,
        shard_ids: Sequence[str],
        *,
        commit: bool,
    ) -> bool:
        all_acked = True
        for shard_id in shard_ids:
            participant = self._participants.get(shard_id)
            if participant is None:
                all_acked = False
                continue
            try:
                if commit:
                    participant.commit(dtx_id)
                else:
                    participant.abort(dtx_id)
            except Exception:
                all_acked = False
        return all_acked


__all__ = [
    "CoordinatorLog",
    "DTxState",
    "ShardOperation",
    "TwoPCParticipant",
    "TwoPCParticipantProtocol",
    "TwoPhaseCoordinator",
    "Vote",
]
