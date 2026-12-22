"""Deterministic TPC-H SF=0.01 dataset loader and declared Q1/Q3/Q6 query runners."""

from __future__ import annotations

import math
import random
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

from dbcore.catalog import ColumnDef, TableSchema
from dbcore.query.joins import HashJoin, NestedLoopJoin, SortMergeJoin
from dbcore.query.parser import parse_extended
from dbcore.query.vectorized import (
    ColumnBatch,
    VectorizedAggregate,
    VectorizedFilter,
    VectorizedTableScan,
)
from dbcore.storage import BufferPool, ColumnLayout, DiskManager, Layout, RowLayout, TableStore
from dbcore.storage.buffer.policies import LRUPolicy
from dbcore.types import ColumnType, Record, Value

TPCH_SCALE_FACTOR = 0.01
TPCH_COUNTS = {
    "customer": 150,
    "orders": 1500,
    "lineitem": 6000,
    "part": 200,
    "supplier": 10,
}

CUSTOMER_SCHEMA = TableSchema(
    name="customer",
    primary_key="c_custkey",
    columns=(
        ColumnDef("c_custkey", ColumnType.INT),
        ColumnDef("c_name", ColumnType.TEXT),
        ColumnDef("c_mktsegment", ColumnType.TEXT),
        ColumnDef("c_acctbal", ColumnType.FLOAT),
    ),
)

ORDERS_SCHEMA = TableSchema(
    name="orders",
    primary_key="o_orderkey",
    columns=(
        ColumnDef("o_orderkey", ColumnType.INT),
        ColumnDef("o_custkey", ColumnType.INT),
        ColumnDef("o_orderstatus", ColumnType.TEXT),
        ColumnDef("o_totalprice", ColumnType.FLOAT),
        ColumnDef("o_orderdate", ColumnType.TEXT),
        ColumnDef("o_shippriority", ColumnType.INT),
    ),
)

LINEITEM_SCHEMA = TableSchema(
    name="lineitem",
    primary_key="l_id",
    columns=(
        ColumnDef("l_id", ColumnType.INT),
        ColumnDef("l_orderkey", ColumnType.INT),
        ColumnDef("l_partkey", ColumnType.INT),
        ColumnDef("l_suppkey", ColumnType.INT),
        ColumnDef("l_quantity", ColumnType.FLOAT),
        ColumnDef("l_extendedprice", ColumnType.FLOAT),
        ColumnDef("l_discount", ColumnType.FLOAT),
        ColumnDef("l_tax", ColumnType.FLOAT),
        ColumnDef("l_returnflag", ColumnType.TEXT),
        ColumnDef("l_linestatus", ColumnType.TEXT),
        ColumnDef("l_shipdate", ColumnType.TEXT),
    ),
)

PART_SCHEMA = TableSchema(
    name="part",
    primary_key="p_partkey",
    columns=(
        ColumnDef("p_partkey", ColumnType.INT),
        ColumnDef("p_name", ColumnType.TEXT),
        ColumnDef("p_brand", ColumnType.TEXT),
        ColumnDef("p_retailprice", ColumnType.FLOAT),
    ),
)

SUPPLIER_SCHEMA = TableSchema(
    name="supplier",
    primary_key="s_suppkey",
    columns=(
        ColumnDef("s_suppkey", ColumnType.INT),
        ColumnDef("s_name", ColumnType.TEXT),
        ColumnDef("s_acctbal", ColumnType.FLOAT),
    ),
)

TPCH_SCHEMAS: dict[str, TableSchema] = {
    "customer": CUSTOMER_SCHEMA,
    "orders": ORDERS_SCHEMA,
    "lineitem": LINEITEM_SCHEMA,
    "part": PART_SCHEMA,
    "supplier": SUPPLIER_SCHEMA,
}

TPCH_Q6_SQL = (
    "SELECT SUM(l_extendedprice * l_discount) AS revenue "
    "FROM lineitem "
    "WHERE l_shipdate >= '1994-01-01' AND l_shipdate < '1995-01-01' "
    "AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24"
)

TPCH_Q1_SQL = (
    "SELECT l_returnflag, l_linestatus, "
    "SUM(l_quantity) AS sum_qty, "
    "SUM(l_extendedprice) AS sum_base_price, "
    "AVG(l_quantity) AS avg_qty, "
    "AVG(l_extendedprice) AS avg_price, "
    "AVG(l_discount) AS avg_disc, "
    "COUNT(*) AS count_order "
    "FROM lineitem "
    "WHERE l_shipdate <= '1998-09-02' "
    "GROUP BY l_returnflag, l_linestatus "
    "ORDER BY l_returnflag ASC, l_linestatus ASC"
)

TPCH_Q3_SQL = (
    "SELECT l_orderkey, SUM(l_extendedprice * 1 - l_extendedprice * l_discount) AS revenue "
    "FROM customer "
    "JOIN orders ON customer.c_custkey = orders.o_custkey "
    "JOIN lineitem ON orders.o_orderkey = lineitem.l_orderkey "
    "WHERE c_mktsegment = 'BUILDING' AND o_orderdate < '1995-03-15' "
    "AND l_shipdate > '1995-03-15' "
    "GROUP BY l_orderkey "
    "ORDER BY revenue DESC, l_orderkey ASC "
    "LIMIT 10"
)

EVA_JOIN_AGG_SQL = (
    "SELECT category, priority, COUNT(*) AS ticket_count, "
    "AVG(resolution_time_hours) AS avg_resolution_hours "
    "FROM tickets "
    "JOIN ticket_labels ON tickets.ticket_id = ticket_labels.ticket_id "
    "GROUP BY category, priority "
    "ORDER BY category ASC, priority ASC"
)

_SEGMENTS = ("AUTOMOBILE", "BUILDING", "FURNITURE", "HOUSEHOLD", "MACHINERY")
_STATUSES = ("F", "O", "P")
_RETURN_FLAGS = ("A", "N", "R")
_LINE_STATUSES = ("F", "O")


@dataclass(frozen=True)
class TPCHDataset:
    """Seeded SF=0.01 TPC-H tables in memory prior to loading into TableStore."""

    seed: int
    customer: list[Record]
    orders: list[Record]
    lineitem: list[Record]
    part: list[Record]
    supplier: list[Record]


def generate_tpch_sf001(seed: int = 302) -> TPCHDataset:
    """Generate a deterministic SF=0.01 TPC-H subset using Python's stdlib PRNG."""
    rng = random.Random(seed)
    start_date = date(1992, 1, 1)

    customers: list[Record] = []
    for cid in range(1, TPCH_COUNTS["customer"] + 1):
        customers.append(
            {
                "c_custkey": cid,
                "c_name": f"Customer#{cid:09d}",
                "c_mktsegment": rng.choice(_SEGMENTS),
                "c_acctbal": round(rng.uniform(-999.99, 9999.99), 2),
            }
        )

    parts: list[Record] = []
    for pid in range(1, TPCH_COUNTS["part"] + 1):
        parts.append(
            {
                "p_partkey": pid,
                "p_name": f"part-{pid:04d}",
                "p_brand": f"Brand#{rng.randint(1, 5)}{rng.randint(1, 5)}",
                "p_retailprice": round(900.0 + (pid % 200) * 1.05, 2),
            }
        )

    suppliers: list[Record] = []
    for sid in range(1, TPCH_COUNTS["supplier"] + 1):
        suppliers.append(
            {
                "s_suppkey": sid,
                "s_name": f"Supplier#{sid:09d}",
                "s_acctbal": round(rng.uniform(-500.0, 9500.0), 2),
            }
        )

    orders: list[Record] = []
    order_dates: dict[int, date] = {}
    for oid in range(1, TPCH_COUNTS["orders"] + 1):
        odate = start_date + timedelta(days=rng.randint(0, 2400))
        order_dates[oid] = odate
        orders.append(
            {
                "o_orderkey": oid,
                "o_custkey": rng.randint(1, TPCH_COUNTS["customer"]),
                "o_orderstatus": rng.choice(_STATUSES),
                "o_totalprice": round(rng.uniform(1000.0, 250000.0), 2),
                "o_orderdate": odate.isoformat(),
                "o_shippriority": rng.randint(0, 3),
            }
        )

    lineitems: list[Record] = []
    for lid in range(1, TPCH_COUNTS["lineitem"] + 1):
        oid = ((lid - 1) % TPCH_COUNTS["orders"]) + 1
        shipdate = order_dates[oid] + timedelta(days=rng.randint(1, 120))
        qty = float(rng.randint(1, 50))
        partkey = rng.randint(1, TPCH_COUNTS["part"])
        unit_price = 900.0 + (partkey % 200) * 1.05
        ext_price = round(qty * unit_price, 2)
        discount = round(rng.randint(0, 10) / 100.0, 2)
        tax = round(rng.randint(0, 8) / 100.0, 2)
        lineitems.append(
            {
                "l_id": lid,
                "l_orderkey": oid,
                "l_partkey": partkey,
                "l_suppkey": rng.randint(1, TPCH_COUNTS["supplier"]),
                "l_quantity": qty,
                "l_extendedprice": ext_price,
                "l_discount": discount,
                "l_tax": tax,
                "l_returnflag": rng.choice(_RETURN_FLAGS),
                "l_linestatus": rng.choice(_LINE_STATUSES),
                "l_shipdate": shipdate.isoformat(),
            }
        )

    return TPCHDataset(
        seed=seed,
        customer=customers,
        orders=orders,
        lineitem=lineitems,
        part=parts,
        supplier=suppliers,
    )


def load_tpch_into_stores(
    data_dir: Path,
    dataset: TPCHDataset,
    *,
    layout_name: str = "column",
    pool_pages: int = 256,
) -> tuple[list[DiskManager], dict[str, TableStore]]:
    """Persist all five SF=0.01 TPC-H tables into dbcore TableStores."""
    data_dir.mkdir(parents=True, exist_ok=True)
    disks: list[DiskManager] = []
    stores: dict[str, TableStore] = {}
    table_rows: dict[str, list[Record]] = {
        "customer": dataset.customer,
        "orders": dataset.orders,
        "lineitem": dataset.lineitem,
        "part": dataset.part,
        "supplier": dataset.supplier,
    }
    for name, schema in TPCH_SCHEMAS.items():
        layout: Layout = ColumnLayout() if layout_name == "column" else RowLayout()
        disk = DiskManager(data_dir / f"{name}.db")
        pool = BufferPool(disk, LRUPolicy(capacity=pool_pages), capacity=pool_pages)
        store = TableStore(schema, pool, layout)
        store.insert_records(table_rows[name])
        store.flush()
        disks.append(disk)
        stores[name] = store
    return disks, stores


def _sort_records(rows: list[Record], order_by: Sequence[tuple[str, bool]]) -> list[Record]:
    result = list(rows)
    for col, desc in reversed(order_by):
        result.sort(key=lambda row: _sort_key(row[col]), reverse=desc)
    return result


def _sort_key(value: Value) -> tuple[int, object]:
    if value is None:
        return (1, "")
    return (0, value)


def run_tpch_q6(stores: Mapping[str, TableStore], *, batch_size: int = 1024) -> list[Record]:
    """Execute declared TPC-H Q6 through parse_extended + vectorized operators."""
    parsed = parse_extended(TPCH_Q6_SQL)
    scan = VectorizedTableScan(
        stores["lineitem"],
        ["l_shipdate", "l_discount", "l_quantity", "l_extendedprice"],
        batch_size=batch_size,
    )
    filtered = VectorizedFilter(scan, predicate_groups=parsed.predicate_groups)
    agg = VectorizedAggregate(filtered, parsed.group_by, parsed.aggregates, batch_size=batch_size)
    return [row for batch in agg for row in batch.to_records()]


def run_tpch_q1(stores: Mapping[str, TableStore], *, batch_size: int = 1024) -> list[Record]:
    """Execute declared TPC-H Q1 through parse_extended + vectorized operators."""
    parsed = parse_extended(TPCH_Q1_SQL)
    scan = VectorizedTableScan(
        stores["lineitem"],
        [
            "l_returnflag",
            "l_linestatus",
            "l_quantity",
            "l_extendedprice",
            "l_discount",
            "l_shipdate",
        ],
        batch_size=batch_size,
    )
    filtered = VectorizedFilter(scan, predicate_groups=parsed.predicate_groups)
    agg = VectorizedAggregate(filtered, parsed.group_by, parsed.aggregates, batch_size=batch_size)
    rows = [row for batch in agg for row in batch.to_records()]
    return _sort_records(rows, [(spec.column, spec.descending) for spec in parsed.order_by])


def run_tpch_q3(
    stores: Mapping[str, TableStore],
    *,
    join_cls: type[HashJoin | NestedLoopJoin | SortMergeJoin] = HashJoin,
    batch_size: int = 1024,
) -> list[Record]:
    """Execute declared TPC-H Q3 via vectorized filters, 3-way join, and vectorized aggregate."""
    parsed = parse_extended(TPCH_Q3_SQL)
    cust_preds = [p for p in parsed.predicates if p.column == "c_mktsegment"]
    ord_preds = [p for p in parsed.predicates if p.column == "o_orderdate"]
    li_preds = [p for p in parsed.predicates if p.column == "l_shipdate"]

    c_rows = [
        row
        for batch in VectorizedFilter(
            VectorizedTableScan(
                stores["customer"], ["c_custkey", "c_mktsegment"], batch_size=batch_size
            ),
            cust_preds,
        )
        for row in batch.to_records()
    ]
    o_rows = [
        row
        for batch in VectorizedFilter(
            VectorizedTableScan(
                stores["orders"],
                ["o_orderkey", "o_custkey", "o_orderdate", "o_shippriority"],
                batch_size=batch_size,
            ),
            ord_preds,
        )
        for row in batch.to_records()
    ]
    l_rows = [
        row
        for batch in VectorizedFilter(
            VectorizedTableScan(
                stores["lineitem"],
                ["l_orderkey", "l_extendedprice", "l_discount", "l_shipdate"],
                batch_size=batch_size,
            ),
            li_preds,
        )
        for row in batch.to_records()
    ]

    co_rows = join_cls(c_rows, o_rows, left_key="c_custkey", right_key="o_custkey").execute()
    col_rows = join_cls(co_rows, l_rows, left_key="o_orderkey", right_key="l_orderkey").execute()

    batch = ColumnBatch.from_records(col_rows, ["l_orderkey", "l_extendedprice", "l_discount"])
    agg = VectorizedAggregate([batch], parsed.group_by, parsed.aggregates, batch_size=batch_size)
    rows = [row for out_batch in agg for row in out_batch.to_records()]
    ordered = _sort_records(rows, [(spec.column, spec.descending) for spec in parsed.order_by])
    return ordered[: parsed.limit] if parsed.limit is not None else ordered


def _as_float(value: Value) -> float:
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        raise TypeError(f"Expected numeric value, got {value!r}")
    return float(value)


def _as_int(value: Value) -> int:
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"Expected integer value, got {value!r}")
    return value


def reference_tpch_q6(lineitems: Iterable[Mapping[str, Value]]) -> list[Record]:
    """Independent Python ground truth for TPC-H Q6."""
    total = 0.0
    found = False
    for row in lineitems:
        ship = str(row["l_shipdate"])
        disc = _as_float(row["l_discount"])
        qty = _as_float(row["l_quantity"])
        price = _as_float(row["l_extendedprice"])
        if "1994-01-01" <= ship < "1995-01-01" and 0.05 <= disc <= 0.07 and qty < 24:
            total += price * disc
            found = True
    return [{"revenue": total if found else None}]


def reference_tpch_q1(lineitems: Iterable[Mapping[str, Value]]) -> list[Record]:
    """Independent Python ground truth for TPC-H Q1."""
    groups: dict[tuple[str, str], list[Mapping[str, Value]]] = defaultdict(list)
    for row in lineitems:
        if str(row["l_shipdate"]) <= "1998-09-02":
            key = (str(row["l_returnflag"]), str(row["l_linestatus"]))
            groups[key].append(row)

    out: list[Record] = []
    for (rflag, lstat), items in sorted(groups.items()):
        n = len(items)
        sum_qty = sum(_as_float(r["l_quantity"]) for r in items)
        sum_price = sum(_as_float(r["l_extendedprice"]) for r in items)
        sum_disc = sum(_as_float(r["l_discount"]) for r in items)
        out.append(
            {
                "l_returnflag": rflag,
                "l_linestatus": lstat,
                "sum_qty": sum_qty,
                "sum_base_price": sum_price,
                "avg_qty": sum_qty / n,
                "avg_price": sum_price / n,
                "avg_disc": sum_disc / n,
                "count_order": n,
            }
        )
    return out


def reference_tpch_q3(
    customers: Iterable[Mapping[str, Value]],
    orders: Iterable[Mapping[str, Value]],
    lineitems: Iterable[Mapping[str, Value]],
) -> list[Record]:
    """Independent Python ground truth for TPC-H Q3."""
    valid_custs = {_as_int(c["c_custkey"]) for c in customers if c["c_mktsegment"] == "BUILDING"}
    valid_orders = {
        _as_int(o["o_orderkey"])
        for o in orders
        if _as_int(o["o_custkey"]) in valid_custs and str(o["o_orderdate"]) < "1995-03-15"
    }
    rev_by_order: dict[int, float] = defaultdict(float)
    for item in lineitems:
        oid = _as_int(item["l_orderkey"])
        if oid in valid_orders and str(item["l_shipdate"]) > "1995-03-15":
            price = _as_float(item["l_extendedprice"])
            disc = _as_float(item["l_discount"])
            rev_by_order[oid] += price - price * disc

    ranked = sorted(rev_by_order.items(), key=lambda pair: (-pair[1], pair[0]))[:10]
    return [{"l_orderkey": oid, "revenue": rev} for oid, rev in ranked]


def rows_match(
    actual: Sequence[Mapping[str, Value]],
    expected: Sequence[Mapping[str, Value]],
    *,
    rel_tol: float = 1e-6,
    abs_tol: float = 1e-6,
) -> bool:
    """Compare two sequences of records with float tolerance."""
    if len(actual) != len(expected):
        return False
    for left, right in zip(actual, expected, strict=True):
        if set(left.keys()) != set(right.keys()):
            return False
        for key in left:
            lv, rv = left[key], right[key]
            if isinstance(lv, float) or isinstance(rv, float):
                if not isinstance(lv, (int, float)) or not isinstance(rv, (int, float)):
                    return False
                if not math.isclose(float(lv), float(rv), rel_tol=rel_tol, abs_tol=abs_tol):
                    return False
            elif lv != rv:
                return False
    return True
