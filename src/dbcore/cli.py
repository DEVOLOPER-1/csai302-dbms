"""Domain-neutral database commands and isolated recovery demonstrations."""

from __future__ import annotations

import argparse
import json
from collections.abc import Sequence
from dataclasses import asdict
from pathlib import Path
from tempfile import TemporaryDirectory

from dbcore import __version__
from dbcore.catalog import Catalog, ColumnDef, TableSchema
from dbcore.distributed import RaftCluster
from dbcore.distributed.raft import Command
from dbcore.query import QueryExecutor
from dbcore.storage import BufferPool, ColumnLayout, RowLayout, TableStore
from dbcore.storage.buffer.policies import LRUPolicy
from dbcore.tx.locks import LockManager
from dbcore.tx.mvcc import TransactionManager
from dbcore.tx.recovery import ARIESRecoveryManager
from dbcore.tx.wal import WALDiskManager, WALManager
from dbcore.types import ColumnType


def _query(directory: Path, statement: str, explain: bool) -> None:
    catalog = Catalog.load(directory / "catalog.json")
    with (
        WALManager(directory / "wal.log") as wal,
        WALDiskManager(directory / "pages.db", wal) as disk,
    ):
        pool = BufferPool(disk, LRUPolicy(128), 128)
        executor = QueryExecutor()
        stores = {}
        for name, meta in catalog.tables.items():
            layout = RowLayout() if meta.layout_name == "row" else ColumnLayout()
            stores[name] = TableStore(meta.schema, pool, layout)
            executor.register_table(name, stores[name])
        ARIESRecoveryManager(wal, stores).recover()
        if explain:
            print(executor.explain(executor.parse(statement)))
        else:
            print(json.dumps(executor.execute(executor.parse(statement)), ensure_ascii=False))


def _recovery(directory: Path) -> None:
    schema = TableSchema("demo", (ColumnDef("id", ColumnType.TEXT),), "id")
    with TemporaryDirectory(prefix="recovery-", dir=directory) as temp:
        root = Path(temp)
        with WALManager(root / "wal.log") as wal, WALDiskManager(root / "pages.db", wal) as disk:
            store = TableStore(schema, BufferPool(disk, LRUPolicy(16), 16), RowLayout())
            store.flush()
            manager = TransactionManager({"demo": store}, wal=wal, lock_manager=LockManager())
            with manager.transaction() as txn:
                manager.insert(txn, "demo", {"id": "committed"})
            loser = manager.begin()
            manager.insert(loser, "demo", {"id": "uncommitted"})
            wal.flush()
        with WALManager(root / "wal.log") as wal, WALDiskManager(root / "pages.db", wal) as disk:
            store = TableStore(schema, BufferPool(disk, LRUPolicy(16), 16), RowLayout())
            report = ARIESRecoveryManager(wal, {"demo": store}).recover()
            rows = [row for _, row in store.scan()]
            if rows != [{"id": "committed"}]:
                raise RuntimeError("Recovery verification failed")
            print(json.dumps({"recovery": asdict(report), "rows": rows}, default=str))


def _failover(directory: Path) -> None:
    with TemporaryDirectory(prefix="raft-", dir=directory) as temp:
        cluster = RaftCluster(Path(temp), ("n0", "n1", "n2"), seed=302)
        leader = cluster.elect()
        before: Command = {"request_id": "before", "value": "committed before failure"}
        after: Command = {"request_id": "after", "value": "committed after failover"}
        if not leader.propose(before)[0]:
            raise RuntimeError("Initial replication failed")
        old = leader.node_id
        cluster.kill_node(old)
        leader = cluster.elect()
        new = leader.node_id
        if old == new or not leader.propose(after)[0]:
            raise RuntimeError("Failover replication failed")
        cluster.restart_node(old)
        cluster.tick(20)
        expected = [before, after]
        if any(commands != expected for commands in cluster.applied.values()):
            raise RuntimeError("Replica catch-up failed")
        print(
            json.dumps(
                {
                    "old_leader": old,
                    "new_leader": new,
                    "replicas": cluster.applied,
                    "verified": True,
                }
            )
        )


def main(argv: Sequence[str] | None = None) -> int:
    """Run the domain-neutral CLI; application commands use a separate runner."""
    parser = argparse.ArgumentParser(prog="dbcore", description=__doc__)
    parser.add_argument("--version", action="version", version=f"dbcore {__version__}")
    commands = parser.add_subparsers(dest="command")
    for name in ("init", "query", "explain", "demo-crash-recovery", "demo-failover"):
        command = commands.add_parser(name)
        command.add_argument("--data-dir", type=Path, default=Path(".dbdata"))
        if name in ("query", "explain"):
            command.add_argument("statement")
            command.add_argument("--explain", action="store_true")
    args = parser.parse_args(argv)
    if args.command is None:
        parser.print_help()
        return 0
    directory = args.data_dir
    directory.mkdir(parents=True, exist_ok=True)
    if args.command == "init":
        path = directory / "catalog.json"
        Catalog.load(path).save(path)
        with WALManager(directory / "wal.log") as wal, WALDiskManager(directory / "pages.db", wal):
            wal.flush()
        print(f"Initialized {directory}")
    elif args.command in ("query", "explain"):
        _query(directory, args.statement, args.explain or args.command == "explain")
    elif args.command == "demo-crash-recovery":
        _recovery(directory)
    else:
        _failover(directory)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
