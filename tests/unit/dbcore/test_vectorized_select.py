"""M3 grammar, security, column batches and real all-EVA layout parity."""

from __future__ import annotations

import csv
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st

from dbcore.errors import QuerySyntaxError
from dbcore.query.parser import AggregateExpr, Predicate, parse, parse_extended
from dbcore.query.vectorized import (
    ColumnBatch,
    VectorizedAggregate,
    VectorizedFilter,
    VectorizedProject,
    VectorizedTableScan,
)
from dbcore.storage import BufferPool, ColumnLayout, DiskManager, RowLayout, TableStore
from dbcore.storage.buffer.policies import LRUPolicy
from ticketdesk.schema import TICKET_LABELS_SCHEMA, TICKETS_SCHEMA


def test_extended_ast_and_legacy_entrypoint() -> None:
    sql = (
        "EXPLAIN SELECT t.priority, COUNT(*) AS total, AVG(l.resolution_time_hours) AS hours "
        "FROM tickets AS t LEFT JOIN ticket_labels AS l ON t.ticket_id = l.ticket_id "
        "JOIN events AS e ON t.ticket_id = e.ticket_id "
        "WHERE t.priority != 'low' AND l.resolution_time_hours BETWEEN 1 AND 20 "
        "OR t.priority = 'urgent' GROUP BY t.priority ORDER BY total DESC, t.priority LIMIT 10"
    )
    query = parse_extended(sql)
    assert query.explain and query.table_alias == "t" and len(query.joins) == 2
    assert query.joins[0].join_type == "LEFT"
    assert [len(g) for g in query.predicate_groups] == [2, 1]
    assert query.group_by == ("t.priority",) and query.order_by[0].descending
    assert query.aggregates[0] == AggregateExpr("COUNT", "*", "total")
    assert parse(sql, extended=True) == query
    with pytest.raises(QuerySyntaxError):
        parse(sql)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM t; DROP TABLE t",
        "DELETE FROM t",
        "SELECT * FROM t UNION SELECT * FROM u",
        "SELECT * FROM t WHERE a = 'unterminated",
        "SELECT SUM(*) FROM t",
        "SELECT a, COUNT(*) FROM t",
        "SELECT * FROM t JOIN u ON a != b",
        "SELECT * FROM t WHERE a = 1 OR",
        "SELECT * FROM t LIMIT -1",
        "SELECT * FROM t WHERE a = __import__('os')",
        "SELECT a AS x, b AS x FROM t",
        "SELECT * FROM t WHERE a = NULL",
        "SELECT * FROM t JOIN t ON a = b",
        "SELECT * FROM t --comment",
        "SELECT * FROM t ORDER BY a DOWN",
        "SELECT * FROM t WHERE a = 1+2",
        "SELECT * FROM t WHERE (a = 1 OR a = 2)",
        "SELECT * FROM t LIMIT 1.5",
    ],
)
def test_extended_rejects_malformed_and_injection(sql: str) -> None:
    with pytest.raises(QuerySyntaxError):
        parse_extended(sql)


def test_quoted_keywords_and_aliases() -> None:
    q = parse_extended("SELECT x AS y FROM t WHERE x <> 'OR; DROP TABLE t' ORDER BY y ASC;")
    assert q.predicates[0].value == "OR; DROP TABLE t" and q.predicates[0].op == "!="
    assert q.projections[0].alias == "y"


@given(st.lists(st.one_of(st.none(), st.integers(-100, 100)), max_size=150))
def test_generated_batches_aggregate_nulls(values: list[int | None]) -> None:
    batch = ColumnBatch.from_records(({"x": v} for v in values), ["x"])
    assert batch.to_records() == [{"x": v} for v in values]
    aggregates = [AggregateExpr(f, "x", f) for f in ("COUNT", "SUM", "AVG", "MIN", "MAX")]
    got = list(VectorizedAggregate([batch], [], aggregates))[0].to_records()[0]
    kept = [v for v in values if v is not None]
    assert got == {
        "COUNT": len(kept),
        "SUM": sum(kept) if kept else None,
        "AVG": sum(kept) / len(kept) if kept else None,
        "MIN": min(kept) if kept else None,
        "MAX": max(kept) if kept else None,
    }


def test_empty_and_invalid_batches() -> None:
    assert ColumnBatch({}, 3).to_records() == [{}, {}, {}]
    with pytest.raises(ValueError):
        ColumnBatch({"x": [1]}, 2)
    with pytest.raises(IndexError):
        ColumnBatch({"x": [1]}, 1).take([-1])
    assert list(VectorizedAggregate([], ["x"], [AggregateExpr("COUNT", "*")])) == []
    assert list(VectorizedAggregate([], [], [AggregateExpr("COUNT", "*")]))[0].to_records() == [
        {"COUNT(*)": 0}
    ]


def test_or_and_null_semantics() -> None:
    batch = ColumnBatch({"x": [1, 2, None, 4], "y": [0, 1, 1, 0]}, 4)
    groups = ((Predicate("x", "<", 3), Predicate("y", "=", 1)), (Predicate("x", "=", 4),))
    got = list(VectorizedFilter([batch], predicate_groups=groups))[0]
    assert got.columns["x"] == [2, 4]
    assert batch.columns["x"] == [1, 2, None, 4]


@pytest.mark.parametrize("layout", [RowLayout, ColumnLayout])
@pytest.mark.parametrize("batch_size", [64, 256, 1024])
def test_all_eva_project_filter_group(tmp_path: Path, layout: type, batch_size: int) -> None:
    samples = Path(__file__).resolve().parents[3] / "data/samples"
    with (samples / "tickets.csv").open(newline="") as f:
        tickets = list(csv.DictReader(f))
    with (samples / "tickets_labeled.csv").open(newline="") as f:
        labels = [
            {
                **r,
                "resolution_time_hours": float(r["resolution_time_hours"]),
                "is_escalated": r["is_escalated"].lower() in ("1", "true"),
            }
            for r in csv.DictReader(f)
        ]
    assert len(tickets) == 3000 and len(labels) == 900
    with DiskManager(tmp_path / "pages.db") as disk:
        pool = BufferPool(disk, LRUPolicy(3), capacity=3)
        for schema, rows, group, value, predicates in [
            (
                TICKETS_SCHEMA,
                tickets,
                "priority",
                "ticket_id",
                [Predicate("priority", "!=", "low")],
            ),
            (
                TICKET_LABELS_SCHEMA,
                labels,
                "is_escalated",
                "resolution_time_hours",
                [Predicate("resolution_time_hours", ">=", 10)],
            ),
        ]:
            store = TableStore(schema, pool, layout())
            store.insert_records(rows)
            store.flush()
            names = [group, value]
            child = VectorizedProject(
                VectorizedFilter(VectorizedTableScan(store, names, batch_size), predicates), names
            )
            aggs = [AggregateExpr("COUNT", "*", "n"), AggregateExpr("MIN", value, "minimum")]
            actual = [r for b in VectorizedAggregate(child, [group], aggs) for r in b.to_records()]
            expected = {}
            for row in rows:
                keep = row[group] != "low" if schema == TICKETS_SCHEMA else float(row[value]) >= 10
                if keep:
                    expected.setdefault(row[group], []).append(row[value])
            reference = [{group: k, "n": len(v), "minimum": min(v)} for k, v in expected.items()]
            assert actual == reference
        assert all(frame.pin_count == 0 for frame in pool.frames.values())


def test_tpch_q3_ast_and_arithmetic_revenue() -> None:
    q = parse_extended(
        "SELECT l.l_orderkey, SUM(l.l_extendedprice * (1-l.l_discount)) AS revenue, "
        "o.o_orderdate, o.o_shippriority FROM customer AS c "
        "JOIN orders AS o ON c.c_custkey = o.o_custkey "
        "JOIN lineitem AS l ON l.l_orderkey = o.o_orderkey "
        "WHERE c.c_mktsegment = 'BUILDING' AND o.o_orderdate < DATE '1995-03-15' "
        "AND l.l_shipdate > DATE '1995-03-15' "
        "GROUP BY l.l_orderkey, o.o_orderdate, o.o_shippriority "
        "ORDER BY revenue DESC, o.o_orderdate LIMIT 10"
    )
    expression = q.aggregates[0].expression
    assert expression is not None
    assert expression.column_names() == ("l.l_extendedprice", "l.l_discount")
    batch = ColumnBatch(
        {"l.l_extendedprice": [100.0, 50.0, None], "l.l_discount": [0.1, 0.2, 0]}, 3
    )
    actual = list(VectorizedAggregate([batch], [], q.aggregates))[0].to_records()
    assert actual == [{"revenue": 130.0}]
    assert len(q.select_items) == 4 and q.predicates[1].value == "1995-03-15"


def test_tpch_q1_q6_and_negative_literals() -> None:
    q1 = parse_extended(
        "SELECT l_returnflag, l_linestatus, SUM(l_quantity) AS sum_qty, "
        "SUM(l_extendedprice*(1-l_discount)*(1+l_tax)) AS sum_charge, "
        "AVG(l_discount) AS avg_disc, COUNT(*) AS count_order FROM lineitem "
        "WHERE l_shipdate <= DATE '1998-09-02' GROUP BY l_returnflag, l_linestatus "
        "ORDER BY l_returnflag, l_linestatus"
    )
    assert len(q1.aggregates) == 4
    q6 = parse_extended(
        "SELECT SUM(l_extendedprice*l_discount) AS revenue FROM lineitem "
        "WHERE l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01' "
        "AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24"
    )
    assert len(q6.predicates) == 4
    assert parse_extended("SELECT * FROM t WHERE x = -42").predicates[0].value == -42
    with pytest.raises(QuerySyntaxError):
        parse_extended("SELECT * FROM t WHERE day = DATE '1995-99-31'")


def test_m3_ast_cannot_silently_execute_on_m2_executor() -> None:
    from dbcore.query import QueryExecutor

    query = parse_extended("SELECT * FROM t WHERE x = 1 OR x = 2")
    with pytest.raises(QuerySyntaxError, match="Unsupported predicate"):
        QueryExecutor().execute(query)
