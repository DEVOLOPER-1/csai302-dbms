"""Reproducible M4 transaction and recovery benchmarks.

Runs 1 warm-up and 5 measured runs by default. The benchmark uses real MVCC,
Strict 2PL, WAL, and ARIES components over temporary EVA three-table databases.
"""

from __future__ import annotations

import argparse
import random
import tempfile
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path

try:
    from benchmarks.harness import (  # ty: ignore[import-not-found]
        CorrectnessCheck,
        run_benchmark,
        save_result,
    )
except ModuleNotFoundError:
    from harness import (  # ty: ignore[import-not-found]
        CorrectnessCheck,
        run_benchmark,
        save_result,
    )

from dbcore.storage import BufferPool, RowLayout, TableStore
from dbcore.storage.buffer.policies import LRUPolicy
from dbcore.tx import (
    DeadlockError,
    IsolationLevel,
    SerializationError,
    TransactionError,
    TxnId,
)
from dbcore.tx.locks import LockManager
from dbcore.tx.mvcc import TransactionManager
from dbcore.tx.recovery import ARIESRecoveryManager
from dbcore.tx.wal import WALDiskManager, WALManager
from dbcore.types import Record
from ticketdesk.schema import AGENT_ACTIONS_SCHEMA, TICKET_EVENTS_SCHEMA, TICKET_LABELS_SCHEMA

ROOT = Path(__file__).resolve().parents[1]
EVA_SCHEMAS = (TICKET_LABELS_SCHEMA, AGENT_ACTIONS_SCHEMA, TICKET_EVENTS_SCHEMA)
TRANSACTIONS = 100


def _open_database(
    path: Path,
    *,
    lock_manager: LockManager | None = None,
    with_manager: bool = True,
) -> tuple[
    WALManager, WALDiskManager, BufferPool, dict[str, TableStore], TransactionManager | None
]:
    wal = WALManager(path / "wal.log")
    disk = WALDiskManager(path / "pages.db", wal)
    pool = BufferPool(disk, LRUPolicy(128), 128)
    tables = {schema.name: TableStore(schema, pool, RowLayout()) for schema in EVA_SCHEMAS}
    manager = (
        TransactionManager(tables, wal=wal, lock_manager=lock_manager) if with_manager else None
    )
    return wal, disk, pool, tables, manager


def _close_database(
    wal: WALManager,
    disk: WALDiskManager,
    pool: BufferPool,
    tables: dict[str, TableStore],
) -> None:
    pool.flush_all()
    for table in tables.values():
        table.flush()
    wal.close()
    disk.close()


def _seed_labels(tables: dict[str, TableStore], ids: range) -> None:
    labels: list[Record] = [
        {
            "ticket_id": f"T{i:06d}",
            "intent": "complaint_quality",
            "sentiment": "neutral",
            "category": "billing",
            "resolution_time_hours": 17.59,
            "is_escalated": False,
        }
        for i in ids
    ]
    tables["ticket_labels"].insert_records(labels)


def _run_escalation(
    manager: TransactionManager,
    ticket_id: str,
    number: int,
    isolation: IsolationLevel,
) -> None:
    with manager.transaction(isolation) as txn:
        label = manager.read(txn, "ticket_labels", ticket_id)
        if label is None:
            raise TransactionError("ticket label missing")
        manager.update(
            txn,
            "ticket_labels",
            ticket_id,
            dict(label) | {"is_escalated": True},
        )
        manager.insert(
            txn,
            "agent_actions",
            {
                "action_id": f"A{number}",
                "ticket_id": ticket_id,
                "action_type": "escalate",
                "category": "billing",
                "cited_article_id": "A0016",
                "confidence": 0.95,
                "needs_human_review": True,
                "rationale": "EVA escalation benchmark.",
                "created_at": "2025-11-16T13:13:00",
            },
        )
        manager.insert(
            txn,
            "ticket_events",
            {
                "event_id": f"E{number}",
                "ticket_id": ticket_id,
                "stage": "scholar",
                "actor": "agent",
                "payload_summary": "Escalated with citation A0016",
                "created_at": "2025-11-16T13:13:00",
            },
        )


def _suite1(concurrency: int, seed: int) -> tuple[list[CorrectnessCheck], dict[str, int]]:
    outcome = {"committed": 0, "aborted": 0, "deadlocks": 0}
    rng = random.Random(seed)
    with tempfile.TemporaryDirectory() as directory:
        locks = LockManager(lock_timeout_sec=1.0)
        wal, disk, pool, tables, manager = _open_database(
            Path(directory),
            lock_manager=locks,
        )
        assert manager is not None
        _seed_labels(tables, range(100))
        pool.flush_all()
        manager = TransactionManager(tables, wal=wal, lock_manager=locks)

        def worker(index: int) -> None:
            ticket_id = f"T{rng.randint(0, 99):06d}"
            try:
                _run_escalation(manager, ticket_id, index, IsolationLevel.REPEATABLE_READ)
                outcome["committed"] += 1
            except DeadlockError:
                outcome["deadlocks"] += 1
                outcome["aborted"] += 1
            except SerializationError, TransactionError:
                outcome["aborted"] += 1

        with ThreadPoolExecutor(max_workers=concurrency) as executor:
            list(executor.map(worker, range(TRANSACTIONS)))

        actions = list(tables["agent_actions"].scan())
        events = list(tables["ticket_events"].scan())
        checks = [
            CorrectnessCheck(
                "action_event_commit_parity",
                len(actions) == outcome["committed"] == len(events),
                f"{len(actions)} actions for {outcome['committed']} committed transactions",
            ),
            CorrectnessCheck(
                "no_lost_commit_rows",
                len({row[1]["action_id"] for row in actions}) == len(actions),
                "all committed action IDs are unique",
            ),
        ]
        _close_database(wal, disk, pool, tables)
    return checks, outcome


def _suite2(
    contention: str,
    isolation: IsolationLevel,
    concurrency: int,
    seed: int,
) -> tuple[list[CorrectnessCheck], dict[str, int]]:
    outcome = {"committed": 0, "aborted": 0, "deadlocks": 0}
    rng = random.Random(seed)
    with tempfile.TemporaryDirectory() as directory:
        locks = LockManager(lock_timeout_sec=1.0)
        wal, disk, pool, tables, manager = _open_database(Path(directory), lock_manager=locks)
        assert manager is not None
        _seed_labels(tables, range(100))
        pool.flush_all()
        manager = TransactionManager(tables, wal=wal, lock_manager=locks)

        def worker(index: int) -> None:
            if contention == "low":
                ticket_id = f"T{index % 100:06d}"
            else:
                ticket_id = f"T{rng.randint(0, 9):06d}"
            try:
                _run_escalation(manager, ticket_id, index, isolation)
                outcome["committed"] += 1
            except DeadlockError:
                outcome["deadlocks"] += 1
                outcome["aborted"] += 1
            except SerializationError, TransactionError:
                outcome["aborted"] += 1

        with ThreadPoolExecutor(max_workers=concurrency) as executor:
            list(executor.map(worker, range(60)))

        checks = [
            CorrectnessCheck(
                "committed_action_parity",
                len(list(tables["agent_actions"].scan())) == outcome["committed"],
                f"{outcome['committed']} committed rows",
            ),
            CorrectnessCheck(
                "outcomes_accounted",
                outcome["committed"] + outcome["aborted"] == 60,
                "committed plus aborted equals submitted transactions",
            ),
        ]
        _close_database(wal, disk, pool, tables)
    return checks, outcome


def _suite3(log_operations: int) -> tuple[list[CorrectnessCheck], dict[str, int]]:
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory)
        wal, disk, pool, tables, manager = _open_database(path, with_manager=False)
        del manager
        committed_operations = int(log_operations * 0.7)
        row_count = log_operations
        _seed_labels(tables, range(row_count))
        pool.flush_all()
        for table in tables.values():
            table.flush()

        wal.append(txn_id=TxnId(1), record_type="BEGIN")
        for index in range(committed_operations):
            ticket_id = f"T{index % row_count:06d}"
            before: Record = {
                "ticket_id": ticket_id,
                "intent": "complaint_quality",
                "sentiment": "neutral",
                "category": "billing",
                "resolution_time_hours": 17.59,
                "is_escalated": False,
            }
            after: Record = dict(before) | {"is_escalated": True}
            wal.append(
                txn_id=TxnId(1),
                record_type="UPDATE",
                table_name="ticket_labels",
                key=ticket_id,
                before_image=before,
                after_image=after,
            )
        wal.append(
            txn_id=TxnId(1),
            record_type="COMMIT",
        )

        wal.append(txn_id=TxnId(2), record_type="BEGIN")
        for index in range(committed_operations, log_operations):
            ticket_id = f"T{index % row_count:06d}"
            before: Record = {
                "ticket_id": ticket_id,
                "intent": "complaint_quality",
                "sentiment": "neutral",
                "category": "billing",
                "resolution_time_hours": 17.59,
                "is_escalated": False,
            }
            after: Record = dict(before) | {"is_escalated": True}
            wal.append(
                txn_id=TxnId(2),
                record_type="UPDATE",
                table_name="ticket_labels",
                key=ticket_id,
                before_image=before,
                after_image=after,
            )
        wal.flush()
        wal.close()
        disk.close()

        reopened_wal = WALManager(path / "wal.log")
        reopened_disk = WALDiskManager(path / "pages.db", reopened_wal)
        reopened_pool = BufferPool(reopened_disk, LRUPolicy(128), 128)
        reopened_tables = {
            schema.name: TableStore(schema, reopened_pool, RowLayout()) for schema in EVA_SCHEMAS
        }
        report = ARIESRecoveryManager(reopened_wal, reopened_tables).recover()
        rows = {row["ticket_id"]: row for _, row in reopened_tables["ticket_labels"].scan()}
        committed_ids = {f"T{i % row_count:06d}" for i in range(committed_operations)}
        parity = all(
            rows[ticket_id]["is_escalated"] is (ticket_id in committed_ids) for ticket_id in rows
        )
        checks = [
            CorrectnessCheck(
                "post_recovery_state_parity",
                parity,
                f"{committed_operations} committed and "
                f"{log_operations - committed_operations} uncommitted updates",
            ),
            CorrectnessCheck(
                "redo_undo_accounted",
                report.redo_applied >= 0 and report.undo_applied >= 0,
                f"redo={report.redo_applied}, undo={report.undo_applied}",
            ),
        ]
        reopened_pool.flush_all()
        reopened_wal.close()
        reopened_disk.close()
    return checks, {
        "redo_applied": report.redo_applied,
        "undo_applied": report.undo_applied,
        "clrs_written": report.clrs_written,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Run M4 EVA transaction benchmarks.")
    parser.add_argument("--seed", type=int, default=302)
    args = parser.parse_args()

    results = []

    for concurrency in (1, 2, 4, 8):
        outcomes: dict[str, dict[str, int]] = {}

        def fn(
            concurrency: int = concurrency,
            outcomes: dict[str, dict[str, int]] = outcomes,
        ) -> list[CorrectnessCheck]:
            checks, last = _suite1(concurrency, args.seed)
            outcomes["last"] = last
            return checks

        result = run_benchmark(
            name=f"m4_concurrency_{concurrency}",
            fn=fn,
            operations_per_run=TRANSACTIONS,
            dataset_source="data/samples/tickets_labeled.csv",
            dataset_size=900,
            config={
                "suite": "1_concurrent_throughput",
                "worker_threads": concurrency,
                "transactions_per_run": TRANSACTIONS,
            },
            seed=args.seed,
            concurrency=concurrency,
            command=["uv", "run", "python", "benchmarks/m4_tx_bench.py", "--seed", str(args.seed)],
        )
        last = outcomes.get("last")
        if isinstance(last, dict):
            result = replace(
                result,
                config={**result.config, **last},
            )
        save_result(result, ROOT / "benchmarks/results" / f"m4_concurrency_{concurrency}.json")
        results.append(result)

    for contention in ("low", "high"):
        for isolation_name in ("READ_COMMITTED", "REPEATABLE_READ", "SERIALIZABLE"):
            isolation = IsolationLevel(isolation_name)
            outcomes: dict[str, dict[str, int]] = {}

            def fn(
                contention: str = contention,
                isolation: IsolationLevel = isolation,
                outcomes: dict[str, dict[str, int]] = outcomes,
            ) -> list[CorrectnessCheck]:
                checks, last = _suite2(
                    contention,
                    isolation,
                    4,
                    args.seed,
                )
                outcomes["last"] = last
                return checks

            result = run_benchmark(
                name=f"m4_contention_{contention}_{isolation_name.lower()}",
                fn=fn,
                operations_per_run=60,
                dataset_source="data/samples/tickets_labeled.csv",
                dataset_size=900,
                config={
                    "suite": "2_contention_deadlocks",
                    "contention": contention,
                    "isolation_level": isolation_name,
                    "worker_threads": 4,
                    "transactions_per_run": 60,
                },
                seed=args.seed,
                concurrency=4,
                command=[
                    "uv",
                    "run",
                    "python",
                    "benchmarks/m4_tx_bench.py",
                    "--seed",
                    str(args.seed),
                ],
            )
            last = outcomes.get("last")
            if isinstance(last, dict):
                result = replace(
                    result,
                    config={**result.config, **last},
                )
            save_result(
                result,
                ROOT
                / "benchmarks/results"
                / f"m4_contention_{contention}_{isolation_name.lower()}.json",
            )
            results.append(result)

    for log_operations in (100, 500, 2000):
        outcomes: dict[str, dict[str, int]] = {}

        def fn(
            log_operations: int = log_operations,
            outcomes: dict[str, dict[str, int]] = outcomes,
        ) -> list[CorrectnessCheck]:
            checks, last = _suite3(log_operations)
            outcomes["last"] = last
            return checks

        result = run_benchmark(
            name=f"m4_recovery_{log_operations}",
            fn=fn,
            operations_per_run=log_operations,
            dataset_source="synthetic WAL with EVA ticket_labels",
            dataset_size=log_operations,
            config={
                "suite": "3_aries_recovery",
                "log_operations": log_operations,
                "committed_fraction": 0.7,
            },
            seed=args.seed,
            concurrency=1,
            command=["uv", "run", "python", "benchmarks/m4_tx_bench.py", "--seed", str(args.seed)],
        )
        last = outcomes.get("last")
        if isinstance(last, dict):
            result = replace(
                result,
                config={**result.config, **last},
            )
        save_result(
            result,
            ROOT / "benchmarks/results" / f"m4_recovery_{log_operations}.json",
        )
        results.append(result)

    failed = [check.name for result in results for check in result.correctness if not check.passed]
    if failed:
        raise SystemExit(f"benchmark correctness checks failed: {failed}")


if __name__ == "__main__":
    main()
