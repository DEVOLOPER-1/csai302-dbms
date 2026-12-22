"""Integration tests verifying declared TPC-H SF=0.01 queries and EVA join aggregation."""

from __future__ import annotations

import csv
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.m3_query_bench import (  # noqa: E402  # ty: ignore[import-not-found]
    _reference_eva_join_agg,
    _run_eva_join_agg,
)
from benchmarks.tpch import (  # noqa: E402  # ty: ignore[import-not-found]
    EVA_JOIN_AGG_SQL,
    TPCH_COUNTS,
    TPCH_Q1_SQL,
    TPCH_Q3_SQL,
    TPCH_Q6_SQL,
    TPCH_SCHEMAS,
    generate_tpch_sf001,
    load_tpch_into_stores,
    reference_tpch_q1,
    reference_tpch_q3,
    reference_tpch_q6,
    rows_match,
    run_tpch_q1,
    run_tpch_q3,
    run_tpch_q6,
)

from dbcore.query import (  # noqa: E402
    CostBasedOptimizer,
    HashJoin,
    NestedLoopJoin,
    SortMergeJoin,
    analyze_table,
    format_plan_ascii,
    format_plan_mermaid,
)
from dbcore.query.parser import parse_extended  # noqa: E402
from dbcore.storage import (  # noqa: E402
    BufferPool,
    ColumnLayout,
    DiskManager,
    RowLayout,
    TableStore,
)
from dbcore.storage.buffer.policies import LRUPolicy  # noqa: E402
from dbcore.types import Record  # noqa: E402
from ticketdesk.schema import TICKET_LABELS_SCHEMA, TICKETS_SCHEMA  # noqa: E402


def test_tpch_sf001_queries_q6_q1_q3_match_ground_truth(tmp_path: Path) -> None:
    ds = generate_tpch_sf001(seed=302)
    assert len(ds.customer) == TPCH_COUNTS["customer"]
    assert len(ds.orders) == TPCH_COUNTS["orders"]
    assert len(ds.lineitem) == TPCH_COUNTS["lineitem"]

    disks, stores = load_tpch_into_stores(tmp_path / "tpch", ds, layout_name="column")
    try:
        assert rows_match(run_tpch_q6(stores), reference_tpch_q6(ds.lineitem))
        assert rows_match(run_tpch_q1(stores), reference_tpch_q1(ds.lineitem))

        expected_q3 = reference_tpch_q3(ds.customer, ds.orders, ds.lineitem)
        for join_cls in (HashJoin, SortMergeJoin, NestedLoopJoin):
            assert rows_match(run_tpch_q3(stores, join_cls=join_cls), expected_q3)

        stats = {name: analyze_table(store) for name, store in stores.items()}
        optimizer = CostBasedOptimizer()
        for sql in (TPCH_Q6_SQL, TPCH_Q1_SQL, TPCH_Q3_SQL):
            plan = optimizer.optimize(parse_extended(sql), table_stats=stats)
            assert format_plan_ascii(plan)
            assert format_plan_mermaid(plan).startswith("flowchart TD")
    finally:
        for disk in disks:
            disk.close()

    # Reopen lineitem from disk and verify Q6 still matches after restart.
    reopened_disk = DiskManager(tmp_path / "tpch" / "lineitem.db")
    reopened_pool = BufferPool(reopened_disk, LRUPolicy(capacity=256), capacity=256)
    reopened_store = TableStore(TPCH_SCHEMAS["lineitem"], reopened_pool, ColumnLayout())
    try:
        assert rows_match(run_tpch_q6({"lineitem": reopened_store}), reference_tpch_q6(ds.lineitem))
    finally:
        reopened_disk.close()


def test_eva_tickets_join_ticket_labels_aggregation_parity(tmp_path: Path) -> None:
    tickets: list[Record] = []
    with (REPO_ROOT / "data" / "samples" / "tickets.csv").open(
        "r", encoding="utf-8", newline=""
    ) as handle:
        for row in csv.DictReader(handle):
            tickets.append(dict(row))

    labels: list[Record] = []
    with (REPO_ROOT / "data" / "samples" / "tickets_labeled.csv").open(
        "r", encoding="utf-8", newline=""
    ) as handle:
        for row in csv.DictReader(handle):
            labels.append(
                {
                    "ticket_id": row["ticket_id"],
                    "intent": row["intent"],
                    "sentiment": row["sentiment"],
                    "category": row["category"],
                    "resolution_time_hours": float(row["resolution_time_hours"]),
                    "is_escalated": row["is_escalated"] in ("1", "true", "True"),
                }
            )

    eva_dir = tmp_path / "eva"
    eva_dir.mkdir(parents=True, exist_ok=True)
    t_disk = DiskManager(eva_dir / "tickets.db")
    l_disk = DiskManager(eva_dir / "ticket_labels.db")
    try:
        t_store = TableStore(
            TICKETS_SCHEMA, BufferPool(t_disk, LRUPolicy(128), capacity=128), ColumnLayout()
        )
        t_store.insert_records(tickets)
        t_store.flush()

        l_store = TableStore(
            TICKET_LABELS_SCHEMA, BufferPool(l_disk, LRUPolicy(128), capacity=128), RowLayout()
        )
        l_store.insert_records(labels)
        l_store.flush()

        expected = _reference_eva_join_agg(tickets, labels)
        for join_cls in (HashJoin, SortMergeJoin, NestedLoopJoin):
            actual = _run_eva_join_agg(t_store, l_store, join_cls=join_cls)
            assert rows_match(actual, expected)

        stats = {
            "tickets": analyze_table(t_store),
            "ticket_labels": analyze_table(l_store),
        }
        plan = CostBasedOptimizer().optimize(parse_extended(EVA_JOIN_AGG_SQL), table_stats=stats)
        assert "HashJoin" in format_plan_ascii(plan)
    finally:
        t_disk.close()
        l_disk.close()
