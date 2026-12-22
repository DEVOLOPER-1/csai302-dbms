"""Reproducible M3 query processing benchmarks (1 warm-up + 5 measured runs)."""

from __future__ import annotations

import argparse
import csv
import sys
import tempfile
from collections import defaultdict
from pathlib import Path

from benchmarks.harness import (  # ty: ignore[import-not-found]
    CorrectnessCheck,
    run_benchmark,
    save_result,
)
from benchmarks.tpch import (  # ty: ignore[import-not-found]
    EVA_JOIN_AGG_SQL,
    TPCH_COUNTS,
    TPCH_Q1_SQL,
    TPCH_Q3_SQL,
    TPCH_Q6_SQL,
    TPCH_SCALE_FACTOR,
    _as_float,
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

from dbcore.indexing import BPlusTreeIndex
from dbcore.query import (
    CostBasedOptimizer,
    HashJoin,
    NestedLoopJoin,
    QueryExecutor,
    SortMergeJoin,
    analyze_table,
    format_plan_ascii,
    format_plan_mermaid,
)
from dbcore.query.parser import parse_extended
from dbcore.query.vectorized import (
    ColumnBatch,
    VectorizedAggregate,
    VectorizedFilter,
    VectorizedTableScan,
)
from dbcore.storage import BufferPool, ColumnLayout, DiskManager, RowLayout, TableStore
from dbcore.storage.buffer.policies import LRUPolicy
from dbcore.types import Record
from ticketdesk.schema import TICKET_LABELS_SCHEMA, TICKETS_SCHEMA

REPO_ROOT = Path(__file__).resolve().parents[1]
RESULTS_DIR = REPO_ROOT / "benchmarks" / "results"


def _load_eva_rows() -> tuple[list[Record], list[Record]]:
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
    return tickets, labels


def _reference_eva_join_agg(
    tickets: list[Record],
    labels: list[Record],
) -> list[Record]:
    by_id = {str(t["ticket_id"]): t for t in tickets}
    groups: dict[tuple[str, str], list[float]] = defaultdict(list)
    for lbl in labels:
        tid = str(lbl["ticket_id"])
        ticket = by_id.get(tid)
        if ticket is None:
            continue
        key = (str(lbl["category"]), str(ticket["priority"]))
        groups[key].append(_as_float(lbl["resolution_time_hours"]))
    return [
        {
            "category": cat,
            "priority": prio,
            "ticket_count": len(vals),
            "avg_resolution_hours": sum(vals) / len(vals),
        }
        for (cat, prio), vals in sorted(groups.items())
    ]


def _run_eva_join_agg(
    tickets_store: TableStore,
    labels_store: TableStore,
    *,
    join_cls: type[HashJoin | NestedLoopJoin | SortMergeJoin] = HashJoin,
) -> list[Record]:
    parsed = parse_extended(EVA_JOIN_AGG_SQL)
    t_rows = [row for _, row in tickets_store.scan(columns=["ticket_id", "priority"])]
    l_rows = [
        row
        for _, row in labels_store.scan(columns=["ticket_id", "category", "resolution_time_hours"])
    ]
    joined = join_cls(t_rows, l_rows, left_key="ticket_id", right_key="ticket_id").execute()
    batch = ColumnBatch.from_records(joined, ["category", "priority", "resolution_time_hours"])
    agg = VectorizedAggregate([batch], parsed.group_by, parsed.aggregates)
    rows = [row for out_batch in agg for row in out_batch.to_records()]
    rows.sort(key=lambda r: (str(r["category"]), str(r["priority"])))
    return rows


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run M3 query processing benchmarks.")
    parser.add_argument("--seed", type=int, default=302, help="PRNG seed for TPC-H SF=0.01.")
    parser.add_argument("--runs", type=int, default=5, help="Measured runs after warm-up.")
    args = parser.parse_args(argv)

    cmd = [
        "uv",
        "run",
        "python",
        "benchmarks/m3_query_bench.py",
        f"--seed={args.seed}",
        f"--runs={args.runs}",
    ]
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)

    eva_tickets, eva_labels = _load_eva_rows()
    tpch_ds = generate_tpch_sf001(seed=args.seed)

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        tpch_disks, tpch_stores = load_tpch_into_stores(
            tmp_path / "tpch", tpch_ds, layout_name="column", pool_pages=512
        )

        eva_dir = tmp_path / "eva"
        eva_dir.mkdir(parents=True, exist_ok=True)
        t_disk = DiskManager(eva_dir / "tickets.db")
        t_pool = BufferPool(t_disk, LRUPolicy(capacity=256), capacity=256)
        tickets_store = TableStore(TICKETS_SCHEMA, t_pool, ColumnLayout())
        tickets_store.insert_records(eva_tickets)
        tickets_store.flush()

        l_disk = DiskManager(tmp_path / "eva" / "ticket_labels.db")
        l_pool = BufferPool(l_disk, LRUPolicy(capacity=256), capacity=256)
        labels_store = TableStore(TICKET_LABELS_SCHEMA, l_pool, RowLayout())
        labels_store.insert_records(eva_labels)
        labels_store.flush()

        idx_disk = DiskManager(tmp_path / "eva" / "tickets_pk.idx")
        idx_pool = BufferPool(idx_disk, LRUPolicy(capacity=128), capacity=128)
        pk_index = BPlusTreeIndex(idx_pool, order=32)

        executor = QueryExecutor()
        executor.register_table("tickets", tickets_store)
        executor.register_table("ticket_labels", labels_store)
        executor.build_index("tickets", "ticket_id", pk_index, index_kind="bptree")
        executor.analyze("tickets")
        executor.analyze("ticket_labels")

        tpch_stats = {name: analyze_table(store) for name, store in tpch_stores.items()}
        eva_stats = {
            "tickets": analyze_table(tickets_store),
            "ticket_labels": analyze_table(labels_store),
        }

        try:
            # --- Suite 1: Vectorized vs Row-at-a-Time SELECT ---
            eva_pred_sql = (
                "SELECT ticket_id, priority, channel FROM tickets "
                "WHERE priority = 'high' AND channel = 'email'"
            )
            eva_parsed = parse_extended(eva_pred_sql)
            expected_eva_count = sum(
                1 for r in eva_tickets if r["priority"] == "high" and r["channel"] == "email"
            )

            def run_eva_vec() -> list[CorrectnessCheck]:
                scan = VectorizedTableScan(
                    tickets_store, ["ticket_id", "priority", "channel"], batch_size=1024
                )
                rows = [
                    row
                    for batch in VectorizedFilter(
                        scan, predicate_groups=eva_parsed.predicate_groups
                    )
                    for row in batch.to_records()
                ]
                return [
                    CorrectnessCheck(
                        "eva_vectorized_count",
                        len(rows) == expected_eva_count,
                        f"got {len(rows)}, expected {expected_eva_count}",
                    )
                ]

            def run_eva_row() -> list[CorrectnessCheck]:
                rows = [
                    row
                    for _, row in tickets_store.scan(columns=["ticket_id", "priority", "channel"])
                    if row["priority"] == "high" and row["channel"] == "email"
                ]
                return [
                    CorrectnessCheck(
                        "eva_row_count",
                        len(rows) == expected_eva_count,
                        f"got {len(rows)}, expected {expected_eva_count}",
                    )
                ]

            for mode_name, fn in (("vectorized", run_eva_vec), ("row_at_a_time", run_eva_row)):
                res = run_benchmark(
                    name=f"m3_select_eva_{mode_name}",
                    fn=fn,
                    operations_per_run=len(eva_tickets),
                    dataset_source="data/samples/tickets.csv",
                    dataset_size=len(eva_tickets),
                    config={
                        "suite": "vectorized_vs_row",
                        "dataset": "eva_tickets",
                        "mode": mode_name,
                        "batch_size": 1024 if mode_name == "vectorized" else 1,
                    },
                    seed=args.seed,
                    command=cmd,
                    measured_runs=args.runs,
                )
                save_result(res, RESULTS_DIR / f"m3_select_eva_{mode_name}.json")

            li_parsed = parse_extended(TPCH_Q6_SQL)
            expected_li_count = sum(
                1
                for r in tpch_ds.lineitem
                if "1994-01-01" <= str(r["l_shipdate"]) < "1995-01-01"
                and 0.05 <= _as_float(r["l_discount"]) <= 0.07
                and _as_float(r["l_quantity"]) < 24
            )

            def run_li_vec() -> list[CorrectnessCheck]:
                scan = VectorizedTableScan(
                    tpch_stores["lineitem"],
                    ["l_shipdate", "l_discount", "l_quantity", "l_extendedprice"],
                    batch_size=1024,
                )
                rows = [
                    row
                    for batch in VectorizedFilter(scan, predicate_groups=li_parsed.predicate_groups)
                    for row in batch.to_records()
                ]
                return [
                    CorrectnessCheck(
                        "tpch_lineitem_vectorized_count",
                        len(rows) == expected_li_count,
                        f"got {len(rows)}, expected {expected_li_count}",
                    )
                ]

            def run_li_row() -> list[CorrectnessCheck]:
                rows = [
                    row
                    for _, row in tpch_stores["lineitem"].scan(
                        columns=["l_shipdate", "l_discount", "l_quantity", "l_extendedprice"]
                    )
                    if "1994-01-01" <= str(row["l_shipdate"]) < "1995-01-01"
                    and 0.05 <= _as_float(row["l_discount"]) <= 0.07
                    and _as_float(row["l_quantity"]) < 24
                ]
                return [
                    CorrectnessCheck(
                        "tpch_lineitem_row_count",
                        len(rows) == expected_li_count,
                        f"got {len(rows)}, expected {expected_li_count}",
                    )
                ]

            for mode_name, fn in (("vectorized", run_li_vec), ("row_at_a_time", run_li_row)):
                res = run_benchmark(
                    name=f"m3_select_tpch_lineitem_{mode_name}",
                    fn=fn,
                    operations_per_run=len(tpch_ds.lineitem),
                    dataset_source=f"tpch_sf{TPCH_SCALE_FACTOR}_lineitem",
                    dataset_size=len(tpch_ds.lineitem),
                    config={
                        "suite": "vectorized_vs_row",
                        "dataset": "tpch_lineitem",
                        "mode": mode_name,
                        "batch_size": 1024 if mode_name == "vectorized" else 1,
                    },
                    seed=args.seed,
                    command=cmd,
                    measured_runs=args.runs,
                )
                save_result(res, RESULTS_DIR / f"m3_select_tpch_lineitem_{mode_name}.json")

            # --- Suite 2: Join Algorithm Comparison (NLJ vs Hash vs Sort-Merge) ---
            t_join_rows = [row for _, row in tickets_store.scan(columns=["ticket_id", "priority"])]
            l_join_rows = [
                row
                for _, row in labels_store.scan(
                    columns=["ticket_id", "category", "resolution_time_hours"]
                )
            ]
            o_join_rows = [
                row for _, row in tpch_stores["orders"].scan(columns=["o_orderkey", "o_orderdate"])
            ]
            li_join_rows = [
                row
                for _, row in tpch_stores["lineitem"].scan(
                    columns=["l_orderkey", "l_extendedprice", "l_discount"]
                )
            ]

            join_variants: tuple[
                tuple[str, type[HashJoin | NestedLoopJoin | SortMergeJoin]], ...
            ] = (
                ("nested_loop", NestedLoopJoin),
                ("hash_join", HashJoin),
                ("sort_merge", SortMergeJoin),
            )

            for algo_name, join_cls in join_variants:

                def run_eva_join(
                    cls: type[HashJoin | NestedLoopJoin | SortMergeJoin] = join_cls,
                ) -> list[CorrectnessCheck]:
                    out = cls(
                        t_join_rows, l_join_rows, left_key="ticket_id", right_key="ticket_id"
                    ).execute()
                    return [
                        CorrectnessCheck(
                            "eva_join_row_count",
                            len(out) == 900,
                            f"got {len(out)} matched rows, expected 900",
                        )
                    ]

                res = run_benchmark(
                    name=f"m3_join_eva_{algo_name}",
                    fn=run_eva_join,
                    operations_per_run=len(t_join_rows) + len(l_join_rows),
                    dataset_source="data/samples/tickets.csv + tickets_labeled.csv",
                    dataset_size=len(t_join_rows) + len(l_join_rows),
                    config={
                        "suite": "join_algorithms",
                        "dataset": "eva_tickets_x_labels",
                        "algorithm": algo_name,
                        "left_rows": len(t_join_rows),
                        "right_rows": len(l_join_rows),
                    },
                    seed=args.seed,
                    command=cmd,
                    measured_runs=args.runs,
                )
                save_result(res, RESULTS_DIR / f"m3_join_eva_{algo_name}.json")

                def run_tpch_join(
                    cls: type[HashJoin | NestedLoopJoin | SortMergeJoin] = join_cls,
                ) -> list[CorrectnessCheck]:
                    out = cls(
                        o_join_rows, li_join_rows, left_key="o_orderkey", right_key="l_orderkey"
                    ).execute()
                    return [
                        CorrectnessCheck(
                            "tpch_orders_lineitem_count",
                            len(out) == TPCH_COUNTS["lineitem"],
                            f"got {len(out)} matched rows, expected {TPCH_COUNTS['lineitem']}",
                        )
                    ]

                res = run_benchmark(
                    name=f"m3_join_tpch_orders_lineitem_{algo_name}",
                    fn=run_tpch_join,
                    operations_per_run=len(o_join_rows) + len(li_join_rows),
                    dataset_source=f"tpch_sf{TPCH_SCALE_FACTOR}_orders+lineitem",
                    dataset_size=len(o_join_rows) + len(li_join_rows),
                    config={
                        "suite": "join_algorithms",
                        "dataset": "tpch_orders_x_lineitem",
                        "algorithm": algo_name,
                        "left_rows": len(o_join_rows),
                        "right_rows": len(li_join_rows),
                    },
                    seed=args.seed,
                    command=cmd,
                    measured_runs=args.runs,
                )
                save_result(res, RESULTS_DIR / f"m3_join_tpch_orders_lineitem_{algo_name}.json")

            # --- Suite 3: Optimizer Estimated vs Measured Cost ---
            opt = CostBasedOptimizer()
            point_sql = (
                "SELECT ticket_id, priority, product FROM tickets WHERE ticket_id = 'T000004'"
            )
            scan_sql = "SELECT ticket_id, priority FROM tickets WHERE priority = 'high'"

            point_plan = executor.plan(point_sql)
            scan_plan = executor.plan(scan_sql)
            eva_join_plan = opt.optimize(parse_extended(EVA_JOIN_AGG_SQL), table_stats=eva_stats)
            q3_plan = opt.optimize(parse_extended(TPCH_Q3_SQL), table_stats=tpch_stats)

            optimizer_cases = [
                (
                    "selective_point_lookup",
                    point_plan,
                    lambda: [
                        CorrectnessCheck(
                            "point_lookup_exact",
                            len(executor.execute(executor.parse(point_sql))) == 1,
                            "returned 1 row for T000004",
                        )
                    ],
                    len(eva_tickets),
                ),
                (
                    "low_selectivity_scan",
                    scan_plan,
                    lambda: [
                        CorrectnessCheck(
                            "low_sel_scan_count",
                            len(executor.execute(executor.parse(scan_sql))) > 500,
                            "low-selectivity priority='high' scan",
                        )
                    ],
                    len(eva_tickets),
                ),
                (
                    "eva_join_agg",
                    eva_join_plan,
                    lambda: [
                        CorrectnessCheck(
                            "eva_join_agg_parity",
                            rows_match(
                                _run_eva_join_agg(tickets_store, labels_store),
                                _reference_eva_join_agg(eva_tickets, eva_labels),
                            ),
                            "EVA join aggregation matches ground truth",
                        )
                    ],
                    len(eva_tickets) + len(eva_labels),
                ),
                (
                    "tpch_q3_join",
                    q3_plan,
                    lambda: [
                        CorrectnessCheck(
                            "tpch_q3_parity",
                            rows_match(
                                run_tpch_q3(tpch_stores),
                                reference_tpch_q3(
                                    tpch_ds.customer, tpch_ds.orders, tpch_ds.lineitem
                                ),
                            ),
                            "TPC-H Q3 matches ground truth",
                        )
                    ],
                    TPCH_COUNTS["customer"] + TPCH_COUNTS["orders"] + TPCH_COUNTS["lineitem"],
                ),
            ]

            for label, plan_node, fn, ds_size in optimizer_cases:
                res = run_benchmark(
                    name=f"m3_optimizer_{label}",
                    fn=fn,
                    operations_per_run=1,
                    dataset_source="eva_and_tpch_sf0.01",
                    dataset_size=ds_size,
                    config={
                        "suite": "optimizer_cost",
                        "query_label": label,
                        "estimated_cost": round(plan_node.cost.total_cost, 2),
                        "estimated_rows": plan_node.cost.est_rows,
                        "root_operator": type(plan_node).__name__,
                        "explain_ascii": format_plan_ascii(plan_node),
                        "explain_mermaid": format_plan_mermaid(plan_node),
                    },
                    seed=args.seed,
                    command=cmd,
                    measured_runs=args.runs,
                )
                save_result(res, RESULTS_DIR / f"m3_optimizer_{label}.json")

            # --- Suite 4: Declared TPC-H Queries (Q6, Q1, Q3) + EVA Join Aggregation ---
            ref_q6 = reference_tpch_q6(tpch_ds.lineitem)
            ref_q1 = reference_tpch_q1(tpch_ds.lineitem)
            ref_q3 = reference_tpch_q3(tpch_ds.customer, tpch_ds.orders, tpch_ds.lineitem)
            ref_eva = _reference_eva_join_agg(eva_tickets, eva_labels)

            q6_plan = opt.optimize(parse_extended(TPCH_Q6_SQL), table_stats=tpch_stats)
            q1_plan = opt.optimize(parse_extended(TPCH_Q1_SQL), table_stats=tpch_stats)

            tpch_cases = [
                (
                    "tpch_q6",
                    TPCH_Q6_SQL,
                    q6_plan,
                    lambda: [
                        CorrectnessCheck(
                            "tpch_q6_exact",
                            rows_match(run_tpch_q6(tpch_stores), ref_q6),
                            f"revenue={ref_q6[0]['revenue']:.2f}",
                        )
                    ],
                    TPCH_COUNTS["lineitem"],
                ),
                (
                    "tpch_q1",
                    TPCH_Q1_SQL,
                    q1_plan,
                    lambda: [
                        CorrectnessCheck(
                            "tpch_q1_exact",
                            rows_match(run_tpch_q1(tpch_stores), ref_q1),
                            f"{len(ref_q1)} groups matched",
                        )
                    ],
                    TPCH_COUNTS["lineitem"],
                ),
                (
                    "tpch_q3",
                    TPCH_Q3_SQL,
                    q3_plan,
                    lambda: [
                        CorrectnessCheck(
                            "tpch_q3_exact",
                            rows_match(run_tpch_q3(tpch_stores), ref_q3),
                            f"top {len(ref_q3)} orders matched",
                        )
                    ],
                    TPCH_COUNTS["customer"] + TPCH_COUNTS["orders"] + TPCH_COUNTS["lineitem"],
                ),
                (
                    "eva_join_agg",
                    EVA_JOIN_AGG_SQL,
                    eva_join_plan,
                    lambda: [
                        CorrectnessCheck(
                            "eva_join_agg_exact",
                            rows_match(_run_eva_join_agg(tickets_store, labels_store), ref_eva),
                            f"{len(ref_eva)} (category, priority) groups matched",
                        )
                    ],
                    len(eva_tickets) + len(eva_labels),
                ),
            ]

            for qname, sql, plan_node, fn, ds_size in tpch_cases:
                res = run_benchmark(
                    name=f"m3_query_{qname}",
                    fn=fn,
                    operations_per_run=1,
                    dataset_source=f"tpch_sf{TPCH_SCALE_FACTOR}"
                    if qname.startswith("tpch")
                    else "eva_samples",
                    dataset_size=ds_size,
                    config={
                        "suite": "tpch_and_eva",
                        "query_name": qname,
                        "scale_factor": TPCH_SCALE_FACTOR if qname.startswith("tpch") else None,
                        "sql": sql,
                        "estimated_cost": round(plan_node.cost.total_cost, 2),
                        "estimated_rows": plan_node.cost.est_rows,
                        "explain_ascii": format_plan_ascii(plan_node),
                    },
                    seed=args.seed,
                    command=cmd,
                    measured_runs=args.runs,
                )
                save_result(res, RESULTS_DIR / f"m3_query_{qname}.json")
        finally:
            for d in (*tpch_disks, t_disk, l_disk, idx_disk):
                d.close()

    print(f"Wrote M3 benchmark JSON files to {RESULTS_DIR}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
