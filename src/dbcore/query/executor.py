"""Projection-aware table scans and protocol-based indexed SELECT execution."""

from __future__ import annotations

import math
import re
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Literal

from dbcore.catalog import ColumnDef
from dbcore.errors import CatalogError, QuerySyntaxError
from dbcore.indexing import BPlusTreeIndex, Index, LSMTreeIndex
from dbcore.indexing.selector import IndexSelector
from dbcore.query.explain import format_plan_ascii, format_plan_mermaid
from dbcore.query.parser import ParsedQuery, parse
from dbcore.query.planner import CostBasedOptimizer, IndexScanNode, PlanNode
from dbcore.query.stats import TableStats, analyze_table
from dbcore.storage.table import TableStore
from dbcore.types import ColumnType, Record, RecordId, Value, WorkloadHint


@dataclass(frozen=True)
class ExecutionStats:
    """Candidate records fetched/evaluated, not decoded rows or disk-page I/O.

    ``used_index`` is None for scans, zero-limit and contradictory predicates.
    ``index_entries`` counts visited index results before duplicate-RID removal.
    """

    used_index: str | None = None
    rows_scanned: int = 0
    rows_returned: int = 0
    index_entries: int = 0


def _compare(left: Value, right: Value) -> int:
    if isinstance(left, bool) and isinstance(right, bool):
        return (left > right) - (left < right)
    if (
        isinstance(left, (int, float))
        and not isinstance(left, bool)
        and isinstance(right, (int, float))
        and not isinstance(right, bool)
    ):
        return (left > right) - (left < right)
    if isinstance(left, str) and isinstance(right, str):
        return (left > right) - (left < right)
    if isinstance(left, bytes) and isinstance(right, bytes):
        return (left > right) - (left < right)
    raise CatalogError("Predicate values must match the column comparison type")


def _validate_literal(column: ColumnDef, value: Value) -> None:
    if value is None:
        raise QuerySyntaxError("NULL predicates are outside the M2 query grammar")
    kind = column.col_type
    valid = (
        (
            kind in (ColumnType.INT, ColumnType.FLOAT)
            and isinstance(value, (int, float))
            and not isinstance(value, bool)
        )
        or (kind in (ColumnType.TEXT, ColumnType.TIMESTAMP) and isinstance(value, str))
        or (kind == ColumnType.BOOL and isinstance(value, bool))
        or (kind == ColumnType.BYTES and isinstance(value, bytes))
    )
    if not valid or (isinstance(value, float) and not math.isfinite(value)):
        raise CatalogError(f"Predicate type is incompatible with column {column.name!r}")


class QueryExecutor:
    """Execute the supported SELECT subset against registered, externally maintained tables.

    Registered indexes must describe current table contents. build_index adds current
    non-null rows to a caller-provided fresh index and registers it after success. Table
    mutation and persistent index registration are outside the SELECT-only M2 contract.
    Without ORDER BY, scan order and index order may differ, including LIMIT subsets.
    """

    def __init__(
        self,
        *,
        selector: IndexSelector | None = None,
        workload: WorkloadHint = WorkloadHint.MIXED,
        optimizer: CostBasedOptimizer | None = None,
    ) -> None:
        self.selector = selector if selector is not None else IndexSelector()
        self.workload = workload
        self.optimizer = (
            optimizer
            if optimizer is not None
            else CostBasedOptimizer(selector=self.selector, workload=self.workload)
        )
        self._tables: dict[str, TableStore] = {}
        self._indexes: dict[tuple[str, str], dict[str, Index]] = {}
        self._stats: dict[str, TableStats] = {}

    def parse(self, statement: str) -> ParsedQuery:
        return parse(statement)

    def register_table(self, table_name: str, store: TableStore) -> None:
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", table_name):
            raise CatalogError("Table registration requires a supported identifier")
        if self._tables.get(table_name) is not store:
            self._indexes = {
                key: value for key, value in self._indexes.items() if key[0] != table_name
            }
            self._stats.pop(table_name, None)
        self._tables[table_name] = store

    def analyze(self, table_name: str) -> TableStats:
        """Scan ``table_name`` once and cache its TableStats for cost-based planning."""
        stats = analyze_table(self._table(table_name))
        self._stats[table_name] = stats
        return stats

    def plan(self, statement: str | ParsedQuery) -> PlanNode:
        """Build a cost-based execution plan for a SQL string or ParsedQuery."""
        query = self.parse(statement) if isinstance(statement, str) else statement
        joins = tuple(getattr(query, "joins", ()) or ())
        if not joins:
            self._validate(query)
        else:
            self._table(query.table_name)
            for join in joins:
                self._table(join.table_name)

        table_names = [query.table_name, *(join.table_name for join in joins)]
        for name in table_names:
            if name not in self._stats:
                self.analyze(name)

        return self.optimizer.optimize(
            query,
            table_stats=self._stats,
            indexes=self._indexes,
        )

    def explain(
        self,
        statement: str | ParsedQuery,
        *,
        fmt: Literal["ascii", "mermaid"] = "ascii",
    ) -> str:
        """Format the optimizer's chosen plan as an ASCII tree or Mermaid flowchart."""
        plan = self.plan(statement)
        if fmt == "ascii":
            return format_plan_ascii(plan)
        if fmt == "mermaid":
            return format_plan_mermaid(plan)
        raise ValueError(f"Unsupported explain format: {fmt!r}")

    def _table(self, name: str) -> TableStore:
        try:
            return self._tables[name]
        except KeyError as exc:
            raise CatalogError(f"Unknown table {name!r}") from exc

    def _column(self, table_name: str, column_name: str) -> ColumnDef:
        for column in self._table(table_name).schema.columns:
            if column.name == column_name:
                return column
        raise CatalogError(f"Unknown column {column_name!r} in table {table_name!r}")

    @staticmethod
    def _index_kind(index: Index, index_kind: str) -> str:
        if not isinstance(index_kind, str) or not index_kind.strip():
            raise CatalogError("Index kind must be a nonempty string")
        if index_kind == "index":
            if isinstance(index, BPlusTreeIndex):
                return "bptree"
            if isinstance(index, LSMTreeIndex):
                return "lsm"
        return index_kind

    def register_index(
        self, table_name: str, column_name: str, index: Index, *, index_kind: str = "index"
    ) -> None:
        self._column(table_name, column_name)
        kind = self._index_kind(index, index_kind)
        self._indexes.setdefault((table_name, column_name), {})[kind] = index

    def build_index(
        self, table_name: str, column_name: str, index: Index, *, index_kind: str = "index"
    ) -> int:
        """Populate and register an index; NULLs are omitted because indexes reject them."""
        column = self._column(table_name, column_name)
        self._index_kind(index, index_kind)  # Validate arguments before populating an index.
        count = 0
        for record_id, row in self._table(table_name).scan(columns=[column_name]):
            value = row[column_name]
            if value is not None:
                _validate_literal(column, value)
                index.insert(value, record_id)
                count += 1
        self.register_index(table_name, column_name, index, index_kind=index_kind)
        return count

    def _validate(self, query: ParsedQuery) -> tuple[TableStore, tuple[str, ...]]:
        if query.predicate_op not in ("=", "range"):
            raise QuerySyntaxError("Unsupported predicate operation")
        if query.operation.upper() != "SELECT":
            raise QuerySyntaxError("Only SELECT is supported")
        if query.limit is not None and (type(query.limit) is not int or query.limit < 0):
            raise QuerySyntaxError("LIMIT requires a nonnegative integer")
        if type(query.include_low) is not bool or type(query.include_high) is not bool:
            raise QuerySyntaxError("Range inclusivity flags must be boolean")
        store = self._table(query.table_name)
        selected = query.columns or store.schema.column_names()
        for name in selected:
            self._column(query.table_name, name)
        if query.predicate_column is None:
            if (
                query.predicate_value is not None
                or query.range_low is not None
                or query.range_high is not None
            ):
                raise QuerySyntaxError("Predicate values require a column")
        else:
            column = self._column(query.table_name, query.predicate_column)
            if query.predicate_op == "=":
                _validate_literal(column, query.predicate_value)
                if query.range_low is not None or query.range_high is not None:
                    raise QuerySyntaxError("Equality cannot have range bounds")
            elif query.predicate_op == "range":
                if query.predicate_value is not None:
                    raise QuerySyntaxError("Range predicates use range_low/range_high")
                for value in (query.range_low, query.range_high):
                    if value is not None:
                        _validate_literal(column, value)
            else:
                raise QuerySyntaxError("Unsupported predicate operation")
        return store, selected

    @staticmethod
    def _matches(row: Record, query: ParsedQuery) -> bool:
        if query.predicate_column is None:
            return True
        value = row[query.predicate_column]
        if value is None or (isinstance(value, float) and math.isnan(value)):
            return False
        if query.predicate_op == "=":
            return _compare(value, query.predicate_value) == 0
        if query.range_low is not None:
            comparison = _compare(value, query.range_low)
            if comparison < 0 or (comparison == 0 and not query.include_low):
                return False
        if query.range_high is not None:
            comparison = _compare(value, query.range_high)
            if comparison > 0 or (comparison == 0 and not query.include_high):
                return False
        return True

    def _choose_index(self, query: ParsedQuery) -> tuple[str, Index] | None:
        if query.predicate_column is None:
            return None
        available = self._indexes.get((query.table_name, query.predicate_column), {})
        if not available:
            return None
        if query.table_name in self._stats:
            scan_plan = self.optimizer.plan_scan(
                self._stats[query.table_name],
                columns=query.columns,
                predicate_column=query.predicate_column,
                predicate_op=query.predicate_op,
                predicate_value=query.predicate_value,
                range_low=query.range_low,
                range_high=query.range_high,
                include_low=query.include_low,
                include_high=query.include_high,
                available_indexes=available,
            )
            if isinstance(scan_plan, IndexScanNode):
                return scan_plan.index_kind, available[scan_plan.index_kind]
            return None
        preferred = self.selector.select_index_type(
            self.workload, range_queries_required=query.predicate_op == "range"
        )
        kind = preferred if preferred in available else next(iter(available))
        return kind, available[kind]

    @staticmethod
    def _record_ids(index: Index, query: ParsedQuery) -> Iterator[RecordId]:
        if query.predicate_op == "=":
            yield from index.search(query.predicate_value)
        else:
            for _, record_id in index.range_scan(
                query.range_low,
                query.range_high,
                include_low=query.include_low,
                include_high=query.include_high,
            ):
                yield record_id

    def execute(self, query: ParsedQuery) -> list[Record]:
        return self.execute_with_stats(query)[0]

    def execute_with_stats(self, query: ParsedQuery) -> tuple[list[Record], ExecutionStats]:
        """Fetch candidate rows, filter before projecting, and stop when LIMIT is met."""
        store, selected = self._validate(query)
        if query.limit == 0:
            return [], ExecutionStats()
        if (
            query.predicate_op == "range"
            and query.range_low is not None
            and query.range_high is not None
        ):
            comparison = _compare(query.range_low, query.range_high)
            if comparison > 0 or (
                comparison == 0 and not (query.include_low and query.include_high)
            ):
                return [], ExecutionStats()
        fetched = list(selected)
        if query.predicate_column is not None and query.predicate_column not in fetched:
            fetched.append(query.predicate_column)
        chosen = self._choose_index(query)
        rows: list[Record] = []
        scanned = entries = 0
        if chosen is None:
            for _, row in store.scan(columns=fetched):
                scanned += 1
                if self._matches(row, query):
                    rows.append({name: row[name] for name in selected})
                    if query.limit is not None and len(rows) >= query.limit:
                        break
        else:
            _, index = chosen
            seen: set[RecordId] = set()
            for record_id in self._record_ids(index, query):
                entries += 1
                if record_id in seen:
                    continue
                seen.add(record_id)
                row = store.get_record(record_id, columns=fetched)
                scanned += 1
                if self._matches(row, query):
                    rows.append({name: row[name] for name in selected})
                    if query.limit is not None and len(rows) >= query.limit:
                        break
        return rows, ExecutionStats(chosen[0] if chosen else None, scanned, len(rows), entries)
