"""Strict 2PL lock manager with S/X locks, upgrades, and wait-for graph deadlock detection."""

from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass, field
from enum import StrEnum

from dbcore.tx import DeadlockError, TxnId
from dbcore.types import Value

ResourceId = tuple[str, Value]


class LockMode(StrEnum):
    """Supported lock modes for Strict 2PL."""

    SHARED = "S"
    EXCLUSIVE = "X"


@dataclass
class LockStats:
    """Runtime counters exposed by LockManager for M4 benchmarks."""

    locks_granted: int = 0
    lock_waits: int = 0
    deadlocks_detected: int = 0
    upgrades: int = 0


@dataclass
class _Waiter:
    txn_id: TxnId
    mode: LockMode
    is_upgrade: bool = False


@dataclass
class _LockEntry:
    holders: dict[TxnId, LockMode] = field(default_factory=dict)
    waiters: deque[_Waiter] = field(default_factory=deque)


class WaitForGraph:
    """Directed graph tracking txn_A -> txn_B wait dependencies for cycle detection."""

    def __init__(self) -> None:
        self._edges: dict[TxnId, set[TxnId]] = {}

    def set_edges(self, waiter: TxnId, blockers: set[TxnId]) -> None:
        """Replace outgoing wait edges for waiter, ignoring self-loops."""
        cleaned = {txn for txn in blockers if txn != waiter}
        if cleaned:
            self._edges[waiter] = cleaned
        else:
            self._edges.pop(waiter, None)

    def remove_txn(self, txn_id: TxnId) -> None:
        """Remove all incoming and outgoing edges involving txn_id."""
        self._edges.pop(txn_id, None)
        for neighbors in list(self._edges.values()):
            neighbors.discard(txn_id)

    def find_cycle(self) -> tuple[TxnId, ...] | None:
        """Return a deterministic cycle of TxnIds if one exists, else None."""
        state: dict[TxnId, int] = {}  # 0=unvisited, 1=visiting, 2=done
        path: list[TxnId] = []

        def dfs(node: TxnId) -> tuple[TxnId, ...] | None:
            state[node] = 1
            path.append(node)
            for nxt in sorted(self._edges.get(node, ())):
                nxt_state = state.get(nxt, 0)
                if nxt_state == 1:
                    start = path.index(nxt)
                    return tuple(path[start:])
                if nxt_state == 0:
                    found = dfs(nxt)
                    if found is not None:
                        return found
            path.pop()
            state[node] = 2
            return None

        for start_node in sorted(self._edges):
            if state.get(start_node, 0) == 0:
                cycle = dfs(start_node)
                if cycle is not None:
                    return cycle
        return None


class LockManager:
    """Thread-safe Strict 2PL lock manager satisfying LockManagerProtocol."""

    def __init__(self, *, lock_timeout_sec: float = 5.0) -> None:
        if lock_timeout_sec <= 0:
            raise ValueError("lock_timeout_sec must be positive")
        self._lock_timeout_sec = lock_timeout_sec
        self._mu = threading.RLock()
        self._cond = threading.Condition(self._mu)
        self._table: dict[ResourceId, _LockEntry] = {}
        self._txn_resources: dict[TxnId, set[ResourceId]] = {}
        self._wfg = WaitForGraph()
        self._aborted_victims: dict[TxnId, tuple[TxnId, ...]] = {}
        self._stats = LockStats()

    @property
    def stats(self) -> LockStats:
        """Return a snapshot of lock and deadlock counters."""
        with self._mu:
            return LockStats(
                locks_granted=self._stats.locks_granted,
                lock_waits=self._stats.lock_waits,
                deadlocks_detected=self._stats.deadlocks_detected,
                upgrades=self._stats.upgrades,
            )

    def held_locks(self, txn_id: TxnId) -> dict[ResourceId, LockMode]:
        """Return a copy of all locks currently held by txn_id."""
        with self._mu:
            resources = self._txn_resources.get(txn_id, set())
            return {
                res: self._table[res].holders[txn_id]
                for res in resources
                if res in self._table and txn_id in self._table[res].holders
            }

    def detect_deadlock(self) -> tuple[TxnId, ...] | None:
        """Run cycle detection on the current wait-for graph."""
        with self._mu:
            return self._wfg.find_cycle()

    def acquire(self, txn_id: TxnId, resource: ResourceId, mode: LockMode | str) -> None:
        """Acquire S or X lock on resource, blocking or raising DeadlockError on cycle."""
        requested = mode if isinstance(mode, LockMode) else LockMode(mode)

        with self._cond:
            entry = self._table.setdefault(resource, _LockEntry())
            current = entry.holders.get(txn_id)

            if current == LockMode.EXCLUSIVE or current == requested:
                return

            is_upgrade = current == LockMode.SHARED and requested == LockMode.EXCLUSIVE
            if self._can_grant_immediately(entry, txn_id, requested, is_upgrade=is_upgrade):
                self._grant(entry, resource, txn_id, requested, is_upgrade=is_upgrade)
                return

            waiter = _Waiter(txn_id=txn_id, mode=requested, is_upgrade=is_upgrade)
            self._enqueue_waiter(entry, waiter)
            self._stats.lock_waits += 1
            deadline = time.monotonic() + self._lock_timeout_sec

            try:
                while True:
                    if txn_id in self._aborted_victims:
                        cycle = self._aborted_victims.pop(txn_id)
                        raise DeadlockError(txn_id, cycle)

                    if self._can_grant_waiter(entry, waiter):
                        entry.waiters.remove(waiter)
                        self._wfg.set_edges(txn_id, set())
                        self._grant(entry, resource, txn_id, requested, is_upgrade=is_upgrade)
                        return

                    blockers = self._blocking_txns(entry, waiter)
                    self._wfg.set_edges(txn_id, blockers)
                    self._check_and_break_deadlock(txn_id)

                    if txn_id in self._aborted_victims:
                        cycle = self._aborted_victims.pop(txn_id)
                        raise DeadlockError(txn_id, cycle)

                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError(
                            f"Lock timeout after {self._lock_timeout_sec}s for txn {txn_id} "
                            f"on {resource!r}"
                        )
                    self._cond.wait(timeout=remaining)
            except BaseException:
                if waiter in entry.waiters:
                    entry.waiters.remove(waiter)
                self._wfg.set_edges(txn_id, set())
                self._cleanup_entry(resource)
                self._cond.notify_all()
                raise

    def release(self, txn_id: TxnId, resource: ResourceId) -> None:
        """Release a single lock held by txn_id on resource."""
        with self._cond:
            entry = self._table.get(resource)
            if entry is not None and txn_id in entry.holders:
                del entry.holders[txn_id]
                self._cleanup_entry(resource)
            resources = self._txn_resources.get(txn_id)
            if resources is not None:
                resources.discard(resource)
                if not resources:
                    del self._txn_resources[txn_id]
            self._cond.notify_all()

    def release_all(self, txn_id: TxnId) -> None:
        """Idempotently release every lock held by txn_id (Strict 2PL)."""
        with self._cond:
            resources = self._txn_resources.pop(txn_id, set())
            for res in resources:
                entry = self._table.get(res)
                if entry is not None:
                    entry.holders.pop(txn_id, None)
                    self._cleanup_entry(res)
            self._wfg.remove_txn(txn_id)
            self._aborted_victims.pop(txn_id, None)
            self._cond.notify_all()

    def _enqueue_waiter(self, entry: _LockEntry, waiter: _Waiter) -> None:
        # Place upgrade waiters ahead of normal waiters to prevent starvation.
        if waiter.is_upgrade:
            insert_at = 0
            for idx, existing in enumerate(entry.waiters):
                if existing.is_upgrade:
                    insert_at = idx + 1
                else:
                    break
            entry.waiters.insert(insert_at, waiter)
        else:
            entry.waiters.append(waiter)

    def _can_grant_immediately(
        self,
        entry: _LockEntry,
        txn_id: TxnId,
        mode: LockMode,
        *,
        is_upgrade: bool,
    ) -> bool:
        if is_upgrade:
            return len(entry.holders) == 1 and txn_id in entry.holders
        if mode == LockMode.EXCLUSIVE:
            return not entry.holders and not entry.waiters
        has_x_holder = any(m == LockMode.EXCLUSIVE for m in entry.holders.values())
        has_x_waiter = any(w.mode == LockMode.EXCLUSIVE for w in entry.waiters)
        return not has_x_holder and not has_x_waiter

    def _can_grant_waiter(self, entry: _LockEntry, waiter: _Waiter) -> bool:
        if waiter.is_upgrade:
            if not (len(entry.holders) == 1 and waiter.txn_id in entry.holders):
                return False
            return entry.waiters[0] is waiter

        if waiter.mode == LockMode.EXCLUSIVE:
            return not entry.holders and entry.waiters[0] is waiter

        if any(m == LockMode.EXCLUSIVE for m in entry.holders.values()):
            return False
        for queued in entry.waiters:
            if queued is waiter:
                return True
            if queued.mode == LockMode.EXCLUSIVE:
                return False
        return False

    def _blocking_txns(self, entry: _LockEntry, waiter: _Waiter) -> set[TxnId]:
        blockers: set[TxnId] = set()
        if waiter.mode == LockMode.EXCLUSIVE:
            blockers.update(h for h in entry.holders if h != waiter.txn_id)
        else:
            blockers.update(
                h
                for h, mode in entry.holders.items()
                if mode == LockMode.EXCLUSIVE and h != waiter.txn_id
            )
        for queued in entry.waiters:
            if queued is waiter:
                break
            if (
                queued.mode == LockMode.EXCLUSIVE or waiter.mode == LockMode.EXCLUSIVE
            ) and queued.txn_id != waiter.txn_id:
                blockers.add(queued.txn_id)
        return blockers

    def _check_and_break_deadlock(self, current_txn: TxnId) -> None:
        cycle = self._wfg.find_cycle()
        if cycle is None:
            return
        victim = max(cycle)
        self._stats.deadlocks_detected += 1
        self._wfg.remove_txn(victim)
        if victim == current_txn:
            raise DeadlockError(victim, cycle)
        self._aborted_victims[victim] = cycle
        self._cond.notify_all()

    def _grant(
        self,
        entry: _LockEntry,
        resource: ResourceId,
        txn_id: TxnId,
        mode: LockMode,
        *,
        is_upgrade: bool,
    ) -> None:
        entry.holders[txn_id] = mode
        self._txn_resources.setdefault(txn_id, set()).add(resource)
        self._stats.locks_granted += 1
        if is_upgrade:
            self._stats.upgrades += 1

    def _cleanup_entry(self, resource: ResourceId) -> None:
        entry = self._table.get(resource)
        if entry is not None and not entry.holders and not entry.waiters:
            del self._table[resource]


__all__ = ["LockManager", "LockMode", "LockStats", "ResourceId", "WaitForGraph"]
