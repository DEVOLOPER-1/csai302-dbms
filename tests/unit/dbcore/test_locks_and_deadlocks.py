"""Unit and multi-threaded tests for Strict 2PL LockManager and deadlock detection."""

from __future__ import annotations

import threading
import time

import pytest

from dbcore.tx import DeadlockError, LockManagerProtocol, TxnId
from dbcore.tx.locks import LockManager, LockMode


def _run_threads(targets: list[threading.Thread]) -> None:
    for thread in targets:
        thread.start()
    for thread in targets:
        thread.join(timeout=5.0)
        assert not thread.is_alive(), f"Thread {thread.name} hung"


def test_lock_manager_satisfies_protocol_and_idempotent_release() -> None:
    mgr: LockManagerProtocol = LockManager()
    t1 = TxnId(1)
    mgr.acquire(t1, ("tickets", "T000001"), "S")
    mgr.acquire(t1, ("tickets", "T000001"), "S")
    mgr.release_all(t1)
    mgr.release_all(t1)


def test_shared_locks_granted_concurrently_without_blocking() -> None:
    mgr = LockManager(lock_timeout_sec=2.0)
    resource = ("tickets", "T000004")
    both_holding = threading.Barrier(2, timeout=2.0)
    errors: list[BaseException] = []

    def reader(tid: int) -> None:
        txn = TxnId(tid)
        try:
            mgr.acquire(txn, resource, LockMode.SHARED)
            both_holding.wait()
        except BaseException as exc:
            errors.append(exc)
        finally:
            mgr.release_all(txn)

    _run_threads(
        [
            threading.Thread(target=reader, args=(1,)),
            threading.Thread(target=reader, args=(2,)),
        ]
    )
    assert not errors
    assert mgr.stats.locks_granted == 2
    assert mgr.stats.lock_waits == 0


def test_exclusive_lock_blocks_readers_and_writers_until_release() -> None:
    mgr = LockManager(lock_timeout_sec=2.0)
    resource = ("tickets", "T000010")
    t1, t2, t3 = TxnId(1), TxnId(2), TxnId(3)
    events: list[str] = []
    t1_locked = threading.Event()
    t2_started = threading.Event()
    errors: list[BaseException] = []

    def writer_one() -> None:
        try:
            mgr.acquire(t1, resource, LockMode.EXCLUSIVE)
            events.append("t1_acquired")
            t1_locked.set()
            t2_started.wait(timeout=2.0)
            time.sleep(0.05)
            events.append("t1_releasing")
        except BaseException as exc:
            errors.append(exc)
        finally:
            mgr.release_all(t1)

    def reader_two() -> None:
        try:
            t1_locked.wait(timeout=2.0)
            t2_started.set()
            mgr.acquire(t2, resource, LockMode.SHARED)
            events.append("t2_acquired")
        except BaseException as exc:
            errors.append(exc)
        finally:
            mgr.release_all(t2)

    def writer_three() -> None:
        try:
            t1_locked.wait(timeout=2.0)
            mgr.acquire(t3, resource, LockMode.EXCLUSIVE)
            events.append("t3_acquired")
        except BaseException as exc:
            errors.append(exc)
        finally:
            mgr.release_all(t3)

    _run_threads(
        [
            threading.Thread(target=writer_one),
            threading.Thread(target=reader_two),
            threading.Thread(target=writer_three),
        ]
    )
    assert not errors
    assert events.index("t1_releasing") < events.index("t2_acquired")
    assert events.index("t1_releasing") < events.index("t3_acquired")
    assert mgr.stats.lock_waits >= 1


def test_lock_upgrade_immediate_and_waiting() -> None:
    mgr = LockManager(lock_timeout_sec=2.0)
    r1 = ("tickets", "T000020")
    t1, t2 = TxnId(1), TxnId(2)

    # Sole holder upgrades immediately.
    mgr.acquire(t1, r1, LockMode.SHARED)
    mgr.acquire(t1, r1, LockMode.EXCLUSIVE)
    assert mgr.held_locks(t1) == {r1: LockMode.EXCLUSIVE}
    assert mgr.stats.upgrades == 1
    mgr.release_all(t1)

    # Waiting upgrade blocks until the other S holder releases.
    r2 = ("tickets", "T000021")
    both_shared = threading.Barrier(2, timeout=2.0)
    upgraded = threading.Event()
    errors: list[BaseException] = []

    def upgrader() -> None:
        try:
            mgr.acquire(t1, r2, LockMode.SHARED)
            both_shared.wait()
            mgr.acquire(t1, r2, LockMode.EXCLUSIVE)
            upgraded.set()
        except BaseException as exc:
            errors.append(exc)
        finally:
            mgr.release_all(t1)

    def other_reader() -> None:
        try:
            mgr.acquire(t2, r2, LockMode.SHARED)
            both_shared.wait()
            time.sleep(0.05)
            assert not upgraded.is_set()
        except BaseException as exc:
            errors.append(exc)
        finally:
            mgr.release_all(t2)

    _run_threads([threading.Thread(target=upgrader), threading.Thread(target=other_reader)])
    assert not errors
    assert upgraded.is_set()
    assert mgr.stats.upgrades == 2


def test_two_way_deadlock_aborts_youngest_victim() -> None:
    mgr = LockManager(lock_timeout_sec=2.0)
    r1 = ("tickets", "T000100")
    r2 = ("ticket_labels", "T000100")
    t1, t2 = TxnId(1), TxnId(2)
    initial_locks = threading.Barrier(2, timeout=2.0)
    outcomes: dict[TxnId, str] = {}

    def worker(txn: TxnId, first: tuple[str, str], second: tuple[str, str]) -> None:
        try:
            mgr.acquire(txn, first, LockMode.EXCLUSIVE)
            initial_locks.wait()
            mgr.acquire(txn, second, LockMode.EXCLUSIVE)
            outcomes[txn] = "committed"
        except DeadlockError as exc:
            assert exc.victim_txn_id == txn
            outcomes[txn] = "deadlock"
        finally:
            mgr.release_all(txn)

    _run_threads(
        [
            threading.Thread(target=worker, args=(t1, r1, r2)),
            threading.Thread(target=worker, args=(t2, r2, r1)),
        ]
    )
    assert outcomes[t2] == "deadlock"
    assert outcomes[t1] == "committed"
    assert mgr.stats.deadlocks_detected == 1
    assert mgr.detect_deadlock() is None


def test_three_way_deadlock_cycle_broken_cleanly() -> None:
    mgr = LockManager(lock_timeout_sec=2.0)
    r1 = ("tickets", "T1")
    r2 = ("tickets", "T2")
    r3 = ("tickets", "T3")
    t1, t2, t3 = TxnId(1), TxnId(2), TxnId(3)
    initial_locks = threading.Barrier(3, timeout=2.0)
    outcomes: dict[TxnId, str] = {}

    def worker(txn: TxnId, hold: tuple[str, str], want: tuple[str, str]) -> None:
        try:
            mgr.acquire(txn, hold, LockMode.EXCLUSIVE)
            initial_locks.wait()
            mgr.acquire(txn, want, LockMode.EXCLUSIVE)
            outcomes[txn] = "committed"
        except DeadlockError as exc:
            assert exc.victim_txn_id == txn
            outcomes[txn] = "deadlock"
        finally:
            mgr.release_all(txn)

    _run_threads(
        [
            threading.Thread(target=worker, args=(t1, r1, r2)),
            threading.Thread(target=worker, args=(t2, r2, r3)),
            threading.Thread(target=worker, args=(t3, r3, r1)),
        ]
    )
    assert outcomes[t3] == "deadlock"
    assert outcomes[t1] == "committed"
    assert outcomes[t2] == "committed"
    assert mgr.stats.deadlocks_detected == 1


def test_concurrent_upgrade_deadlock_aborts_youngest() -> None:
    mgr = LockManager(lock_timeout_sec=2.0)
    r1 = ("tickets", "T000999")
    t1, t2 = TxnId(10), TxnId(20)
    both_shared = threading.Barrier(2, timeout=2.0)
    outcomes: dict[TxnId, str] = {}

    def upgrader(txn: TxnId) -> None:
        try:
            mgr.acquire(txn, r1, LockMode.SHARED)
            both_shared.wait()
            mgr.acquire(txn, r1, LockMode.EXCLUSIVE)
            outcomes[txn] = "committed"
        except DeadlockError as exc:
            assert exc.victim_txn_id == txn
            outcomes[txn] = "deadlock"
        finally:
            mgr.release_all(txn)

    _run_threads(
        [
            threading.Thread(target=upgrader, args=(t1,)),
            threading.Thread(target=upgrader, args=(t2,)),
        ]
    )
    assert outcomes[t2] == "deadlock"
    assert outcomes[t1] == "committed"
    assert mgr.stats.deadlocks_detected == 1


def test_lock_timeout_raises_when_holder_never_releases() -> None:
    mgr = LockManager(lock_timeout_sec=0.08)
    r1 = ("tickets", "T_TIMEOUT")
    t1, t2 = TxnId(1), TxnId(2)
    mgr.acquire(t1, r1, LockMode.EXCLUSIVE)
    try:
        with pytest.raises(TimeoutError):
            mgr.acquire(t2, r1, LockMode.EXCLUSIVE)
    finally:
        mgr.release_all(t1)
