"""All EVA rows through real TableStore, binary layouts, M1 pages, B+ Tree and LSM."""

from __future__ import annotations

import csv
from pathlib import Path

import pytest

from dbcore.indexing import BPlusTreeIndex, LSMTreeIndex
from dbcore.query import QueryExecutor
from dbcore.storage import BufferPool, ColumnLayout, DiskManager, RowLayout, TableStore
from dbcore.storage.buffer.policies import LRUPolicy
from dbcore.types import Record, WorkloadHint
from ticketdesk.schema import TICKET_LABELS_SCHEMA, TICKETS_SCHEMA

SAMPLES = Path(__file__).resolve().parents[2] / "data/samples"


def eva_rows() -> tuple[list[Record], list[Record]]:
    with (SAMPLES / "tickets.csv").open(encoding="utf-8", newline="") as file:
        tickets: list[Record] = list(csv.DictReader(file))
    with (SAMPLES / "tickets_labeled.csv").open(encoding="utf-8", newline="") as file:
        labels: list[Record] = [
            {
                **row,
                "resolution_time_hours": float(row["resolution_time_hours"]),
                "is_escalated": row["is_escalated"].lower() in ("1", "true"),
            }
            for row in csv.DictReader(file)
        ]
    assert len(tickets) == 3000 and len(labels) == 900
    return tickets, labels


def canonical(records: list[Record]) -> list[tuple]:
    return sorted(tuple(sorted(row.items())) for row in records)


@pytest.mark.parametrize("layout_cls", [RowLayout, ColumnLayout], ids=["row", "column"])
def test_eva_all_access_paths_and_restart(
    tmp_path: Path, layout_cls: type[RowLayout] | type[ColumnLayout]
) -> None:
    tickets, labels = eva_rows()
    columns = {
        "tickets": ["ticket_id", "created_at", "priority"],
        "ticket_labels": ["resolution_time_hours", "is_escalated"],
    }
    cases: list[tuple[str, list[Record], bool]] = [
        (
            "SELECT ticket_id, priority, product FROM tickets WHERE ticket_id = 'T000004'",
            [
                {name: row[name] for name in ("ticket_id", "priority", "product")}
                for row in tickets
                if row["ticket_id"] == "T000004"
            ],
            True,
        ),
        (
            "SELECT ticket_id, created_at, priority FROM tickets "
            "WHERE created_at BETWEEN '2025-11-01T00:00:00' AND '2025-11-15T23:59:59'",
            [
                {name: row[name] for name in ("ticket_id", "created_at", "priority")}
                for row in tickets
                if "2025-11-01T00:00:00" <= str(row["created_at"]) <= "2025-11-15T23:59:59"
            ],
            True,
        ),
        (
            "SELECT product FROM tickets WHERE ticket_id = 'T000004'",
            [{"product": row["product"]} for row in tickets if row["ticket_id"] == "T000004"],
            True,
        ),
        (
            "SELECT ticket_id FROM tickets WHERE priority = 'high'",
            [{"ticket_id": row["ticket_id"]} for row in tickets if row["priority"] == "high"],
            True,
        ),
        (
            "SELECT ticket_id FROM tickets WHERE created_at > '2025-11-01T00:00:00' "
            "AND created_at < '2025-11-02T00:00:00'",
            [
                {"ticket_id": row["ticket_id"]}
                for row in tickets
                if "2025-11-01T00:00:00" < str(row["created_at"]) < "2025-11-02T00:00:00"
            ],
            True,
        ),
        ("SELECT ticket_id FROM tickets WHERE ticket_id = 'MISSING'", [], True),
        (
            "SELECT ticket_id FROM ticket_labels WHERE resolution_time_hours >= 10.5 "
            "AND resolution_time_hours <= 12.5",
            [
                {"ticket_id": row["ticket_id"]}
                for row in labels
                if 10.5 <= float(str(row["resolution_time_hours"])) <= 12.5
            ],
            True,
        ),
        (
            "SELECT ticket_id FROM ticket_labels WHERE is_escalated = true",
            [{"ticket_id": row["ticket_id"]} for row in labels if row["is_escalated"] is True],
            True,
        ),
        (
            "SELECT ticket_id FROM tickets WHERE product = 'gift_box'",
            [{"ticket_id": row["ticket_id"]} for row in tickets if row["product"] == "gift_box"],
            False,
        ),
        (
            "SELECT ticket_id FROM tickets LIMIT 5",
            [{"ticket_id": row["ticket_id"]} for row in tickets[:5]],
            False,
        ),
    ]
    assert len(cases[0][1]) == 1 and len(cases[1][1]) == 761
    plans = {kind: QueryExecutor() for kind in ("scan", "bptree", "lsm")}
    selected = QueryExecutor(workload=WorkloadHint.WRITE_HEAVY)
    bptrees: dict[tuple[str, str], BPlusTreeIndex] = {}
    lsms: dict[tuple[str, str], LSMTreeIndex] = {}
    page_file = tmp_path / "pages.db"
    with DiskManager(page_file) as disk:
        pool = BufferPool(disk, LRUPolicy(3), capacity=3)
        stores = {
            "tickets": TableStore(TICKETS_SCHEMA, pool, layout_cls()),
            "ticket_labels": TableStore(TICKET_LABELS_SCHEMA, pool, layout_cls()),
        }
        stores["tickets"].insert_records(tickets)
        stores["tickets"].flush()
        stores["ticket_labels"].insert_records(labels)
        stores["ticket_labels"].flush()
        for name, store in stores.items():
            for executor in [*plans.values(), selected]:
                executor.register_table(name, store)
        try:
            for table_name, names in columns.items():
                for column in names:
                    key = table_name, column
                    bptree = BPlusTreeIndex(
                        pool, meta_path=tmp_path / f"{table_name}-{column}.meta"
                    )
                    lsm = LSMTreeIndex(tmp_path / f"{table_name}-{column}-lsm", memtable_limit=512)
                    bptrees[key], lsms[key] = bptree, lsm
                    expected_count = 3000 if table_name == "tickets" else 900
                    assert plans["bptree"].build_index(table_name, column, bptree) == expected_count
                    assert plans["lsm"].build_index(table_name, column, lsm) == expected_count
                    selected.register_index(table_name, column, bptree)
                    selected.register_index(table_name, column, lsm)
            for sql, expected, has_index in cases:
                for kind, executor in plans.items():
                    result, stats = executor.execute_with_stats(executor.parse(sql))
                    assert canonical(result) == canonical(expected), (kind, sql)
                    assert stats.rows_returned == len(expected)
                    if kind != "scan" and has_index:
                        assert stats.used_index == kind
                        assert stats.rows_scanned == len(expected)
                    else:
                        assert stats.used_index is None
                if has_index:
                    query = selected.parse(sql)
                    result, stats = selected.execute_with_stats(query)
                    assert canonical(result) == canonical(expected)
                    assert stats.used_index == ("lsm" if query.predicate_op == "=" else "bptree")
            for kind, executor in plans.items():
                for sql, expected, _ in cases[:2]:
                    _, stats = executor.execute_with_stats(executor.parse(sql))
                    if kind == "scan":
                        assert stats.rows_scanned == 3000
                    else:
                        assert stats.rows_scanned == len(expected) < 3000 // 3
            for executor in (plans["bptree"], plans["lsm"], selected):
                query = executor.parse(
                    "SELECT ticket_id FROM tickets "
                    "WHERE created_at >= '2025-11-01T00:00:00' LIMIT 5"
                )
                rows, stats = executor.execute_with_stats(query)
                assert len(rows) == stats.rows_scanned == stats.index_entries == 5
                assert stats.used_index is not None
            assert pool.evictions > 0
            assert all(frame.pin_count == 0 for frame in pool.frames.values())
            pool.flush_all()
        finally:
            for index in lsms.values():
                index.close()
    # Reopen data, catalog, and both index types; registration is intentionally in memory.
    with DiskManager(page_file) as disk:
        pool = BufferPool(disk, LRUPolicy(3), capacity=3)
        restored = {kind: QueryExecutor() for kind in ("scan", "bptree", "lsm")}
        reopened_lsm: list[LSMTreeIndex] = []
        try:
            for schema in (TICKETS_SCHEMA, TICKET_LABELS_SCHEMA):
                store = TableStore(schema, pool, layout_cls())
                for executor in restored.values():
                    executor.register_table(schema.name, store)
                for column in columns[schema.name]:
                    bptree = BPlusTreeIndex(
                        pool, meta_path=tmp_path / f"{schema.name}-{column}.meta"
                    )
                    lsm = LSMTreeIndex(tmp_path / f"{schema.name}-{column}-lsm")
                    reopened_lsm.append(lsm)
                    restored["bptree"].register_index(schema.name, column, bptree)
                    restored["lsm"].register_index(schema.name, column, lsm)
            for sql, expected, _ in cases:
                for executor in restored.values():
                    assert canonical(executor.execute(executor.parse(sql))) == canonical(expected)
            assert all(frame.pin_count == 0 for frame in pool.frames.values())
        finally:
            for index in reopened_lsm:
                index.close()
