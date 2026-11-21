"""M2 grammar and access-path tests, with explicit observable unit doubles."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from operator import ge, gt, le, lt

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from dbcore.catalog import ColumnDef, TableSchema
from dbcore.errors import CatalogError, QuerySyntaxError
from dbcore.query import ExecutionStats, ParsedQuery, QueryExecutor
from dbcore.storage.table import TableStore
from dbcore.types import ColumnType, PageId, Record, RecordId, SlotId, Value, WorkloadHint

SCHEMA = TableSchema(
    "sample",
    (
        ColumnDef("id", ColumnType.INT),
        ColumnDef("name", ColumnType.TEXT),
        ColumnDef("score", ColumnType.FLOAT, nullable=True),
        ColumnDef("active", ColumnType.BOOL),
    ),
)
ROWS: list[Record] = [
    {"id": 1, "name": "O'Brien", "score": 1.5, "active": True},
    {"id": 2, "name": "طلب", "score": 2.5, "active": False},
    {"id": 3, "name": "FROM", "score": 4.0, "active": True},
    {"id": 4, "name": "empty", "score": None, "active": False},
]


class ObservableTable(TableStore):
    """A unit double, not persistence evidence; integration tests use real TableStore."""

    def __init__(self) -> None:
        self.schema = SCHEMA
        self.rows = [dict(row) for row in ROWS]
        self.scans: list[tuple[str, ...] | None] = []
        self.fetches: list[RecordId] = []

    def scan(self, columns: Sequence[str] | None = None) -> Iterator[tuple[RecordId, Record]]:
        self.scans.append(None if columns is None else tuple(columns))
        selected = self.schema.column_names() if columns is None else columns
        for index, row in enumerate(self.rows):
            yield RecordId(PageId(0), SlotId(index)), {name: row[name] for name in selected}

    def get_record(self, record_id: RecordId, columns: Sequence[str] | None = None) -> Record:
        self.fetches.append(record_id)
        row = self.rows[record_id.slot_id]
        selected = self.schema.column_names() if columns is None else columns
        return {name: row[name] for name in selected}


class ObservableIndex:
    def __init__(self) -> None:
        self.entries: dict[int | float | str | bytes | bool, list[RecordId]] = {}
        self.searches: list[Value] = []
        self.ranges: list[tuple[Value, Value, bool, bool]] = []

    def insert(self, key: Value, record_id: RecordId) -> None:
        assert key is not None
        values = self.entries.setdefault(key, [])
        if record_id not in values:
            values.append(record_id)

    def delete(self, key: Value, record_id: RecordId | None = None) -> bool:
        if key is None or key not in self.entries:
            return False
        if record_id is None:
            del self.entries[key]
        elif record_id in self.entries[key]:
            self.entries[key].remove(record_id)
            if not self.entries[key]:
                del self.entries[key]
        else:
            return False
        return True

    def search(self, key: Value) -> list[RecordId]:
        self.searches.append(key)
        return [] if key is None else list(self.entries.get(key, []))

    def range_scan(
        self,
        low: Value = None,
        high: Value = None,
        *,
        include_low: bool = True,
        include_high: bool = True,
    ) -> Iterator[tuple[Value, RecordId]]:
        self.ranges.append((low, high, include_low, include_high))
        for key in sorted(self.entries):
            if low is not None and not (ge(key, low) if include_low else gt(key, low)):
                continue
            if high is not None and not (le(key, high) if include_high else lt(key, high)):
                continue
            for record_id in self.entries[key]:
                yield key, record_id


def setup(workload: WorkloadHint = WorkloadHint.MIXED) -> tuple[QueryExecutor, ObservableTable]:
    executor = QueryExecutor(workload=workload)
    table = ObservableTable()
    executor.register_table("sample", table)
    return executor, table


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT * FROM sample", ParsedQuery("SELECT", "sample")),
        (" select id, name FrOm sample ; ", ParsedQuery("SELECT", "sample", ("id", "name"))),
        (
            "SELECT name FROM sample WHERE name = 'O''Brien'",
            ParsedQuery("SELECT", "sample", ("name",), "name", "O'Brien"),
        ),
        ("SELECT * FROM sample WHERE id = -42", ParsedQuery("SELECT", "sample", (), "id", -42)),
        (
            "SELECT * FROM sample WHERE score = +1.25e1",
            ParsedQuery("SELECT", "sample", (), "score", 12.5),
        ),
        (
            "SELECT * FROM sample WHERE active = tRuE",
            ParsedQuery("SELECT", "sample", (), "active", True),
        ),
        ("SELECT * FROM sample LIMIT 0", ParsedQuery("SELECT", "sample", limit=0)),
        ("SELECT * FROM sample LIMIT 5;", ParsedQuery("SELECT", "sample", limit=5)),
        (
            "SELECT * FROM sample WHERE name = 'FROM; DROP TABLE sample'",
            ParsedQuery("SELECT", "sample", (), "name", "FROM; DROP TABLE sample"),
        ),
    ],
)
def test_parser_fields(sql: str, expected: ParsedQuery) -> None:
    assert QueryExecutor().parse(sql) == expected


@pytest.mark.parametrize(
    ("sql", "low", "high", "inc_low", "inc_high"),
    [
        ("id BETWEEN 1 AND 4", 1, 4, True, True),
        ("id >= 1 AND id <= 4", 1, 4, True, True),
        ("id > 1 AND id < 4", 1, 4, False, False),
        ("id <= 4 AND id >= 1", 1, 4, True, True),
        ("id > 1", 1, None, False, True),
        ("id >= 1", 1, None, True, True),
        ("id < 4", None, 4, True, False),
        ("id <= 4", None, 4, True, True),
    ],
)
def test_parser_bounds(sql: str, low: Value, high: Value, inc_low: bool, inc_high: bool) -> None:
    query = QueryExecutor().parse("SELECT id FROM sample WHERE " + sql + " LIMIT 3")
    assert query.predicate_column == "id" and query.predicate_op == "range"
    assert (query.range_low, query.range_high) == (low, high)
    assert (query.include_low, query.include_high) == (inc_low, inc_high)
    assert query.limit == 3


@pytest.mark.parametrize(
    "sql",
    [
        "",
        "SELECT",
        "SELECT FROM sample",
        "SELECT * sample",
        "SELECT * FROM",
        "SELECT ,id FROM sample",
        "SELECT id, FROM sample",
        "SELECT id id FROM sample",
        "SELECT id,id FROM sample",
        "SELECT *,id FROM sample",
        "SELECT * FROM sample;;",
        "SELECT * FROM sample; DROP TABLE sample",
        "SELECT * FROM sample; SELECT * FROM sample",
        "DELETE FROM sample",
        "SELECT * FROM sample JOIN other",
        "SELECT * FROM sample ORDER BY id",
        "SELECT * FROM sample WHERE id = 1 OR id = 2",
        "SELECT * FROM sample WHERE id != 1",
        "SELECT * FROM sample WHERE id = 1 AND id = 2",
        "SELECT * FROM sample WHERE id > 1 AND id > 2",
        "SELECT * FROM sample WHERE id > 1 AND score < 2",
        "SELECT * FROM sample WHERE id BETWEEN 1",
        "SELECT * FROM sample WHERE id BETWEEN 1 OR 2",
        "SELECT * FROM sample WHERE name = 'unclosed",
        "SELECT * FROM sample WHERE name = unquoted",
        "SELECT * FROM sample WHERE id = NULL",
        "SELECT * FROM sample WHERE score = 1e9999",
        "SELECT * FROM sample LIMIT -1",
        "SELECT * FROM sample LIMIT 1.5",
        "SELECT * FROM sample LIMIT true",
        "SELECT * FROM sample LIMIT",
        "SELECT * FROM sample --comment",
        "SELECT * FROM sample /* comment */",
        "SELECT * FROM sample WHERE id = __import__(1)",
        "SELECT * FROM sample WHERE id = 1+1",
        "SELECT * FROM sample WHERE id = 1 UNION SELECT * FROM other",
    ],
)
def test_invalid_grammar_and_injection_are_rejected(sql: str) -> None:
    with pytest.raises(QuerySyntaxError):
        QueryExecutor().parse(sql)


@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT id FROM sample WHERE score > 2", [{"id": 2}, {"id": 3}]),
        ("SELECT name FROM sample WHERE id = 2", [{"name": "طلب"}]),
        ("SELECT name FROM sample WHERE active = true", [{"name": "O'Brien"}, {"name": "FROM"}]),
        ("SELECT id FROM sample WHERE score >= 1.5 AND score < 4", [{"id": 1}, {"id": 2}]),
        ("SELECT id FROM sample WHERE score BETWEEN 4 AND 1", []),
        ("SELECT id FROM sample WHERE id > 1 AND id < 1", []),
        ("SELECT id FROM sample WHERE id = 999", []),
        ("SELECT id FROM sample WHERE id <= 3 LIMIT 1", [{"id": 1}]),
    ],
)
def test_execute_parity_and_hidden_filter_column(
    indexed: bool, sql: str, expected: list[Record]
) -> None:
    executor, table = setup()
    query = executor.parse(sql)
    if indexed:
        assert query.predicate_column is not None
        executor.build_index("sample", query.predicate_column, ObservableIndex())
        table.scans.clear()
    rows, stats = executor.execute_with_stats(query)
    assert rows == expected
    assert stats.rows_returned == len(expected)
    if indexed:
        assert table.scans == []
        assert stats.rows_scanned == len(table.fetches)
    else:
        assert table.fetches == []
        assert stats.used_index is None
    assert executor.execute(query) == rows


def test_scan_no_predicate_and_limit_zero_do_no_unneeded_reads() -> None:
    executor, table = setup()
    result, stats = executor.execute_with_stats(executor.parse("SELECT name FROM sample LIMIT 2"))
    assert result == [{"name": "O'Brien"}, {"name": "طلب"}]
    assert stats == ExecutionStats(rows_scanned=2, rows_returned=2)
    table.scans.clear()
    assert executor.execute_with_stats(executor.parse("SELECT * FROM sample LIMIT 0")) == (
        [],
        ExecutionStats(),
    )
    assert table.scans == [] and table.fetches == []


def test_build_index_projects_column_skips_nulls_and_registers_after_success() -> None:
    executor, table = setup()
    index = ObservableIndex()
    assert executor.build_index("sample", "score", index) == 3
    assert table.scans == [("score",)] and table.fetches == []
    table.scans.clear()
    query = executor.parse("SELECT id FROM sample WHERE score = 2.5")
    rows, stats = executor.execute_with_stats(query)
    assert rows == [{"id": 2}] and stats.used_index == "index"
    assert stats.rows_scanned == 1 and index.searches == [2.5]
    assert table.scans == []


def test_failed_build_does_not_register_partial_index() -> None:
    class FailingIndex(ObservableIndex):
        def insert(self, key: Value, record_id: RecordId) -> None:
            raise RuntimeError("simulated index failure")

    executor, _ = setup()
    with pytest.raises(RuntimeError):
        executor.build_index("sample", "id", FailingIndex())
    _, stats = executor.execute_with_stats(executor.parse("SELECT id FROM sample WHERE id = 1"))
    assert stats.used_index is None


@pytest.mark.parametrize("workload", [WorkloadHint.READ_HEAVY, WorkloadHint.WRITE_HEAVY])
def test_selector_picks_registered_index_and_prioritizes_ranges(workload: WorkloadHint) -> None:
    executor, table = setup(workload)
    bptree, lsm = ObservableIndex(), ObservableIndex()
    executor.build_index("sample", "id", bptree, index_kind="bptree")
    executor.build_index("sample", "id", lsm, index_kind="lsm")
    table.scans.clear()
    _, point_stats = executor.execute_with_stats(
        executor.parse("SELECT id FROM sample WHERE id = 2")
    )
    assert point_stats.used_index == ("lsm" if workload == WorkloadHint.WRITE_HEAVY else "bptree")
    _, range_stats = executor.execute_with_stats(
        executor.parse("SELECT id FROM sample WHERE id >= 2")
    )
    assert range_stats.used_index == "bptree" and table.scans == []
    assert bptree.ranges == [(2, None, True, True)]


def test_unindexed_predicate_falls_back_and_table_replacement_invalidates_indexes() -> None:
    executor, table = setup()
    executor.build_index("sample", "id", ObservableIndex())
    _, stats = executor.execute_with_stats(
        executor.parse("SELECT id FROM sample WHERE active = true")
    )
    assert stats.used_index is None
    executor.register_table("sample", table)  # Same object retains valid registration.
    _, stats = executor.execute_with_stats(executor.parse("SELECT id FROM sample WHERE id = 1"))
    assert stats.used_index == "index"
    executor.register_table("sample", ObservableTable())
    _, stats = executor.execute_with_stats(executor.parse("SELECT id FROM sample WHERE id = 1"))
    assert stats.used_index is None


def test_recheck_index_candidates_and_deduplicate_ids() -> None:
    executor, table = setup()
    index = ObservableIndex()
    index.entries[2] = [
        RecordId(PageId(0), SlotId(0)),
        RecordId(PageId(0), SlotId(1)),
        RecordId(PageId(0), SlotId(1)),
    ]
    executor.register_index("sample", "id", index)
    rows, stats = executor.execute_with_stats(
        executor.parse("SELECT name FROM sample WHERE id = 2")
    )
    assert rows == [{"name": "طلب"}]
    assert stats.rows_scanned == 2 and stats.index_entries == 3 and len(table.fetches) == 2


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT unknown FROM sample",
        "SELECT id FROM unknown",
        "SELECT id FROM sample WHERE unknown = 1",
        "SELECT id FROM sample WHERE id = '1'",
        "SELECT id FROM sample WHERE id = true",
        "SELECT id FROM sample WHERE active = 1",
        "SELECT id FROM sample WHERE score BETWEEN 'a' AND 'z'",
    ],
)
def test_catalog_and_type_errors_precede_data_access(sql: str) -> None:
    executor, table = setup()
    with pytest.raises(CatalogError):
        executor.execute(executor.parse(sql))
    assert table.scans == [] and table.fetches == []


@pytest.mark.parametrize(
    "query",
    [
        ParsedQuery("DELETE", "sample"),
        ParsedQuery("SELECT", "sample", limit=-1),
        ParsedQuery("SELECT", "sample", limit=True),
        ParsedQuery("SELECT", "sample", predicate_column="id", predicate_op="unsupported"),
        ParsedQuery("SELECT", "sample", predicate_column="id"),
        ParsedQuery("SELECT", "sample", predicate_value=1),
        ParsedQuery("SELECT", "sample", predicate_column="id", predicate_value=1, range_low=2),
        ParsedQuery(
            "SELECT", "sample", predicate_column="id", predicate_op="range", predicate_value=1
        ),
    ],
)
def test_invalid_manual_ast(query: ParsedQuery) -> None:
    executor, table = setup()
    with pytest.raises(QuerySyntaxError):
        executor.execute(query)
    assert table.scans == [] and table.fetches == []


def test_registration_errors() -> None:
    executor, table = setup()
    for table_name, column in [("unknown", "id"), ("sample", "unknown")]:
        with pytest.raises(CatalogError):
            executor.register_index(table_name, column, ObservableIndex())
    with pytest.raises(CatalogError):
        executor.register_index("sample", "id", ObservableIndex(), index_kind="")
    with pytest.raises(CatalogError):
        executor.register_table("bad;name", table)


@settings(max_examples=100, deadline=None)
@given(text=st.text())
def test_generated_quoted_strings_round_trip_as_data(text: str) -> None:
    escaped = text.replace("'", "''")
    query = QueryExecutor().parse("SELECT name FROM sample WHERE name = '" + escaped + "'")
    assert query.predicate_value == text


@settings(max_examples=100, deadline=None)
@given(
    low=st.integers(-10, 10),
    high=st.integers(-10, 10),
    inc_low=st.booleans(),
    inc_high=st.booleans(),
)
def test_generated_bound_execution_matches_reference(
    low: int, high: int, inc_low: bool, inc_high: bool
) -> None:
    executor, _ = setup()
    left, right = (">=" if inc_low else ">"), ("<=" if inc_high else "<")
    query = executor.parse(f"SELECT id FROM sample WHERE id {left} {low} AND id {right} {high}")
    expected = [
        {"id": row["id"]}
        for row in ROWS
        if (ge(int(str(row["id"])), low) if inc_low else gt(int(str(row["id"])), low))
        and (le(int(str(row["id"])), high) if inc_high else lt(int(str(row["id"])), high))
    ]
    assert executor.execute(query) == expected
    executor.build_index("sample", "id", ObservableIndex())
    assert executor.execute(query) == expected
