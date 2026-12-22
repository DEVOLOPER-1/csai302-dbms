"""Unit tests for TableStats, CostBasedOptimizer, plan visualization, and executor wiring."""

from __future__ import annotations

import csv
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

import pytest

from dbcore.catalog import ColumnDef, TableSchema
from dbcore.indexing import BPlusTreeIndex, LSMTreeIndex
from dbcore.query import (
    AggregateNode,
    ColumnStats,
    CostBasedOptimizer,
    CostModel,
    FilterNode,
    IndexScanNode,
    JoinNode,
    LimitNode,
    ParsedQuery,
    QueryExecutor,
    SortNode,
    TableScanNode,
    TableStats,
    analyze_table,
    format_plan_ascii,
    format_plan_mermaid,
)
from dbcore.storage import BufferPool, DiskManager, RowLayout, TableStore
from dbcore.storage.buffer.policies import LRUPolicy
from dbcore.types import ColumnType, Record, WorkloadHint
from ticketdesk.schema import TICKET_LABELS_SCHEMA, TICKETS_SCHEMA

SAMPLES = Path(__file__).resolve().parents[3] / "data" / "samples"


def _load_eva_rows() -> tuple[list[Record], list[Record]]:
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
    return tickets, labels


def test_analyze_table_stats_and_selectivity(tmp_path: Path) -> None:
    schema = TableSchema(
        "metrics",
        (
            ColumnDef("id", ColumnType.INT),
            ColumnDef("bucket", ColumnType.TEXT),
            ColumnDef("score", ColumnType.FLOAT, nullable=True),
        ),
    )
    rows: list[Record] = [
        {"id": 1, "bucket": "a", "score": 0.0},
        {"id": 2, "bucket": "a", "score": 50.0},
        {"id": 3, "bucket": "b", "score": 100.0},
        {"id": 4, "bucket": "b", "score": None},
    ]
    with DiskManager(tmp_path / "metrics.db") as disk:
        pool = BufferPool(disk, LRUPolicy(4), capacity=4)
        store = TableStore(schema, pool, RowLayout())
        store.insert_records(rows)
        stats = analyze_table(store)

    assert stats.table_name == "metrics"
    assert stats.row_count == 4
    assert stats.page_count >= 1
    assert stats.columns["id"] == ColumnStats(
        distinct_count=4, null_count=0, min_value=1, max_value=4
    )
    assert stats.columns["bucket"] == ColumnStats(
        distinct_count=2, null_count=0, min_value="a", max_value="b"
    )
    assert stats.columns["score"] == ColumnStats(
        distinct_count=3, null_count=1, min_value=0.0, max_value=100.0
    )

    assert stats.equality_selectivity("id") == pytest.approx(0.25)
    assert stats.equality_selectivity("bucket") == pytest.approx(0.5)
    assert stats.equality_selectivity("score") == pytest.approx(0.75 / 3)
    # Numeric range interpolation on [0, 100] with 75% non-null: [25, 75] -> 0.5 * 0.75
    assert stats.range_selectivity("score", 25.0, 75.0) == pytest.approx(0.375)
    assert stats.range_selectivity("score", 200.0, 300.0) == 0.0
    # Non-numeric column falls back to default 0.25
    assert stats.range_selectivity("bucket", "a", "b") == pytest.approx(0.25)


def test_optimizer_scan_selectivity_tipping_point_on_eva(tmp_path: Path) -> None:
    tickets, _ = _load_eva_rows()
    with DiskManager(tmp_path / "eva.db") as disk:
        pool = BufferPool(disk, LRUPolicy(16), capacity=16)
        store = TableStore(TICKETS_SCHEMA, pool, RowLayout())
        store.insert_records(tickets)

        executor = QueryExecutor()
        executor.register_table("tickets", store)
        idx_id = BPlusTreeIndex(pool, meta_path=tmp_path / "ticket_id.meta")
        idx_priority = BPlusTreeIndex(pool, meta_path=tmp_path / "priority.meta")
        executor.build_index("tickets", "ticket_id", idx_id)
        executor.build_index("tickets", "priority", idx_priority)

        table_stats = executor.analyze("tickets")
        assert table_stats.row_count == 3000
        assert table_stats.columns["ticket_id"].distinct_count == 3000
        assert table_stats.columns["priority"].distinct_count == 3

        # High selectivity (1 / 3000) -> IndexScan
        point_sql = "SELECT ticket_id, priority FROM tickets WHERE ticket_id = 'T000004'"
        point_plan = executor.plan(point_sql)
        assert isinstance(point_plan, IndexScanNode)
        assert point_plan.index_kind == "bptree"
        assert len(point_plan.alternatives_considered) == 2

        point_rows, point_exec = executor.execute_with_stats(executor.parse(point_sql))
        assert len(point_rows) == 1
        assert point_exec.used_index == "bptree"

        # Low selectivity (~33% of table) -> FullScan beats IndexScan
        low_sel_sql = "SELECT ticket_id FROM tickets WHERE priority = 'high'"
        low_sel_plan = executor.plan(low_sel_sql)
        assert isinstance(low_sel_plan, FilterNode)
        assert isinstance(low_sel_plan.child, TableScanNode)
        assert len(low_sel_plan.alternatives_considered) == 2
        costs = dict(low_sel_plan.alternatives_considered)
        assert costs["FullScan(tickets)"] < costs["IndexScan(bptree:priority)"]

        low_rows, low_exec = executor.execute_with_stats(executor.parse(low_sel_sql))
        assert len(low_rows) == sum(1 for row in tickets if row["priority"] == "high")
        assert low_exec.used_index is None


def test_optimizer_consults_index_selector_between_bptree_and_lsm(tmp_path: Path) -> None:
    tickets, _ = _load_eva_rows()
    with DiskManager(tmp_path / "selector.db") as disk:
        pool = BufferPool(disk, LRUPolicy(16), capacity=16)
        store = TableStore(TICKETS_SCHEMA, pool, RowLayout())
        store.insert_records(tickets)

        executor = QueryExecutor(workload=WorkloadHint.WRITE_HEAVY)
        executor.register_table("tickets", store)
        bptree = BPlusTreeIndex(pool, meta_path=tmp_path / "tid.meta")
        lsm = LSMTreeIndex(tmp_path / "tid_lsm", memtable_limit=512)
        try:
            executor.build_index("tickets", "ticket_id", bptree)
            executor.build_index("tickets", "ticket_id", lsm)
            executor.analyze("tickets")

            eq_plan = executor.plan("SELECT ticket_id FROM tickets WHERE ticket_id = 'T000004'")
            assert isinstance(eq_plan, IndexScanNode)
            assert eq_plan.index_kind == "lsm"

            # Narrow range on write-heavy workload still prefers B+Tree via IndexSelector
            tight_stats = TableStats(
                table_name="tickets",
                row_count=3000,
                page_count=100,
                columns={"seq": ColumnStats(3000, 0, 1, 3000)},
            )
            opt = CostBasedOptimizer(workload=WorkloadHint.WRITE_HEAVY)
            range_plan = opt.plan_scan(
                tight_stats,
                predicate_column="seq",
                predicate_op="range",
                range_low=10,
                range_high=20,
                available_indexes={"bptree": bptree, "lsm": lsm},
            )
            assert isinstance(range_plan, IndexScanNode)
            assert range_plan.index_kind == "bptree"
        finally:
            lsm.close()


def test_optimizer_join_selection_nlj_hash_and_sort_merge() -> None:
    opt = CostBasedOptimizer(cost_model=CostModel())

    # 1. Tiny tables (10 x 10) -> NestedLoopJoin
    tiny_a = TableStats("a", row_count=10, page_count=1, columns={"id": ColumnStats(10, 0, 1, 10)})
    tiny_b = TableStats("b", row_count=10, page_count=1, columns={"id": ColumnStats(10, 0, 1, 10)})
    nlj = opt.plan_join(
        opt.plan_scan(tiny_a),
        opt.plan_scan(tiny_b),
        left_key="a.id",
        right_key="b.id",
        left_stats=tiny_a,
        right_stats=tiny_b,
    )
    assert isinstance(nlj, JoinNode)
    assert nlj.algorithm == "NestedLoopJoin"
    assert len(nlj.alternatives_considered) == 3

    # 2. EVA tickets (3,000) JOIN ticket_labels (900) -> HashJoin with smaller table on build side
    tickets_stats = TableStats(
        "tickets",
        row_count=3000,
        page_count=120,
        columns={"ticket_id": ColumnStats(3000, 0, "T000001", "T003000")},
    )
    labels_stats = TableStats(
        "ticket_labels",
        row_count=900,
        page_count=35,
        columns={"ticket_id": ColumnStats(900, 0, "T000001", "T000900")},
    )
    hj = opt.plan_join(
        opt.plan_scan(tickets_stats),
        opt.plan_scan(labels_stats),
        left_key="tickets.ticket_id",
        right_key="ticket_labels.ticket_id",
        left_stats=tickets_stats,
        right_stats=labels_stats,
    )
    assert hj.algorithm == "HashJoin"
    assert hj.build_side == "right"
    assert hj.cost.est_rows == 900

    hj_swapped = opt.plan_join(
        opt.plan_scan(labels_stats),
        opt.plan_scan(tickets_stats),
        left_key="ticket_labels.ticket_id",
        right_key="tickets.ticket_id",
        left_stats=labels_stats,
        right_stats=tickets_stats,
    )
    assert hj_swapped.algorithm == "HashJoin"
    assert hj_swapped.build_side == "left"

    # 3. ORDER BY matching join key -> SortMergeJoin
    smj = opt.plan_join(
        opt.plan_scan(tickets_stats),
        opt.plan_scan(labels_stats),
        left_key="tickets.ticket_id",
        right_key="ticket_labels.ticket_id",
        left_stats=tickets_stats,
        right_stats=labels_stats,
        order_by_join_key=True,
    )
    assert smj.algorithm == "SortMergeJoin"

    # 4. Already-sorted inputs -> SortMergeJoin
    smj_sorted = opt.plan_join(
        opt.plan_scan(tickets_stats),
        opt.plan_scan(labels_stats),
        left_key="tickets.ticket_id",
        right_key="ticket_labels.ticket_id",
        left_stats=tickets_stats,
        right_stats=labels_stats,
        left_sorted=True,
        right_sorted=True,
    )
    assert smj_sorted.algorithm == "SortMergeJoin"


def test_optimize_duck_typed_m3_join_and_order_by() -> None:
    @dataclass(frozen=True)
    class FakeJoin:
        join_type: str
        table_name: str
        left_col: str
        right_col: str

    @dataclass(frozen=True)
    class FakeOrder:
        column: str
        descending: bool = False

    @dataclass(frozen=True)
    class FakeQuery(ParsedQuery):
        joins: tuple[FakeJoin, ...] = (
            FakeJoin("INNER", "ticket_labels", "tickets.ticket_id", "ticket_labels.ticket_id"),
        )
        order_by: tuple[FakeOrder, ...] = (FakeOrder("ticket_id", False),)

    stats = {
        "tickets": TableStats(
            "tickets", 3000, 120, {"ticket_id": ColumnStats(3000, 0, "T000001", "T003000")}
        ),
        "ticket_labels": TableStats(
            "ticket_labels", 900, 35, {"ticket_id": ColumnStats(900, 0, "T000001", "T000900")}
        ),
    }
    query = FakeQuery("SELECT", "tickets", ("ticket_id",), limit=10)
    plan = CostBasedOptimizer().optimize(query, table_stats=stats)
    assert isinstance(plan, LimitNode)
    assert isinstance(plan.child, JoinNode)
    assert plan.child.algorithm == "SortMergeJoin"


def test_explain_ascii_and_mermaid_formatters(tmp_path: Path) -> None:
    opt = CostBasedOptimizer()
    tickets_stats = TableStats(
        "tickets", 3000, 120, {"ticket_id": ColumnStats(3000, 0, "T000001", "T003000")}
    )
    labels_stats = TableStats(
        "ticket_labels", 900, 35, {"ticket_id": ColumnStats(900, 0, "T000001", "T000900")}
    )
    join_node = opt.plan_join(
        opt.plan_scan(tickets_stats),
        opt.plan_scan(labels_stats),
        left_key="tickets.ticket_id",
        right_key="ticket_labels.ticket_id",
        left_stats=tickets_stats,
        right_stats=labels_stats,
    )
    agg_node = AggregateNode(
        child=join_node,
        group_by=("category",),
        aggregates=("AVG(resolution_time_hours)",),
        cost=opt.cost_model.aggregate_cost(join_node.cost, 5),
    )
    sort_node = SortNode(
        child=agg_node,
        order_by=(("category", False),),
        cost=opt.cost_model.sort_cost(agg_node.cost),
    )
    root = LimitNode(
        child=sort_node,
        limit=10,
        cost=opt.cost_model.limit_cost(sort_node.cost, 10),
    )

    ascii_out = format_plan_ascii(root)
    assert ascii_out == format_plan_ascii(root)  # Deterministic
    for token in (
        "Limit (limit=10)",
        "Sort (category ASC)",
        "Aggregate (group_by=category; aggs=AVG(resolution_time_hours))",
        "HashJoin (tickets.ticket_id = ticket_labels.ticket_id, build=right)",
        "TableScan (tickets)",
        "TableScan (ticket_labels)",
        "est_rows=",
        "cost=",
        "├─ ",
        "└─ ",
    ):
        assert token in ascii_out

    mermaid_out = format_plan_mermaid(root)
    assert mermaid_out == format_plan_mermaid(root)  # Deterministic
    assert mermaid_out.startswith("flowchart TD\n")
    assert 'n0["Limit (limit=10)' in mermaid_out
    assert "n0 --> n1" in mermaid_out
    assert "HashJoin" in mermaid_out
    assert "TableScan (tickets)" in mermaid_out

    # End-to-end QueryExecutor.explain
    with DiskManager(tmp_path / "explain.db") as disk:
        pool = BufferPool(disk, LRUPolicy(4), capacity=4)
        store = TableStore(TICKET_LABELS_SCHEMA, pool, RowLayout())
        _, labels = _load_eva_rows()
        store.insert_records(labels[:50])

        executor = QueryExecutor()
        executor.register_table("ticket_labels", store)
        sql = "SELECT ticket_id FROM ticket_labels WHERE is_escalated = true LIMIT 5"
        ascii_plan = executor.explain(sql)
        mermaid_plan = executor.explain(sql, fmt="mermaid")
        assert "Limit (limit=5)" in ascii_plan
        assert "TableScan (ticket_labels)" in ascii_plan
        assert mermaid_plan.startswith("flowchart TD")
        with pytest.raises(ValueError, match="Unsupported explain format"):
            executor.explain(sql, fmt=cast(Any, "xml"))
