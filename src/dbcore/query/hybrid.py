"""Hybrid search: SQL conditions combined with vector similarity ranking.

A statement such as ``SELECT subject FROM tickets WHERE priority = 'high'`` decides which
rows are allowed, and a query vector decides their order. A row and its vector are linked
by the table's TEXT primary key, which is also the vector's item id.
"""

from __future__ import annotations

import functools
import heapq
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from enum import StrEnum

from dbcore.errors import CatalogError, QuerySyntaxError
from dbcore.query.executor import QueryExecutor
from dbcore.query.parser import ParsedQuery, Predicate, parse_extended
from dbcore.query.vectorized import ColumnBatch, VectorizedFilter
from dbcore.storage.table import TableStore
from dbcore.types import ColumnType, Record
from dbcore.vector.ann import IVFFlatIndex
from dbcore.vector.exact import (
    DistanceMetric,
    ExactVectorIndex,
    SearchHit,
    cosine_similarity,
    euclidean_distance,
)

type _Lookup = Callable[[str], Record | None]


class IndexMode(StrEnum):
    """Which vector index ranks the rows."""

    EXACT = "exact"
    ANN = "ann"


class FilterStrategy(StrEnum):
    """Whether the SQL conditions run before or after vector ranking."""

    PRE = "pre"
    POST = "post"


@dataclass(frozen=True)
class HybridHit:
    """One matching row, its similarity score, and the selected columns."""

    item_id: str
    score: float
    row: Record


@dataclass(frozen=True)
class HybridStats:
    """Work done by one search.

    ``rows_matched`` counts rows allowed by the SQL conditions (pre-filtering only).
    ``rows_checked`` counts ranked vectors tested against the conditions until k passed.
    ``nprobe`` is the number of ANN clusters read in the last round.
    """

    rows_matched: int | None = None
    rows_checked: int = 0
    nprobe: int | None = None


@dataclass(frozen=True)
class _Table:
    name: str
    key: str
    store: TableStore


class _Filter:
    """A validated statement: its tables, conditions, and output columns.

    Columns are handled internally as ``reference.column`` so joined tables cannot clash.
    """

    def __init__(
        self, executor: QueryExecutor, tables: Mapping[str, TableStore], statement: str
    ) -> None:
        self._executor = executor
        query = parse_extended(statement)
        if query.aggregates or query.group_by or query.order_by or query.explain:
            raise QuerySyntaxError("Hybrid search ranks rows by similarity; use a plain SELECT")
        if query.limit is not None:
            raise QuerySyntaxError("Use k instead of LIMIT in hybrid search")

        self.tables = {query.table_alias or query.table_name: _table(tables, query.table_name)}
        for join in query.joins:
            reference = getattr(join, "alias", None) or join.table_name
            self.tables[reference] = _table(tables, join.table_name)
            sides = {self._resolve(join.left_col, on=True), self._resolve(join.right_col, on=True)}
            allowed = {f"{name}.{table.key}" for name, table in self.tables.items()}
            if (
                join.join_type != "INNER"
                or len(sides) != 2
                or not sides <= allowed
                or not any(side.startswith(f"{reference}.") for side in sides)
            ):
                raise QuerySyntaxError("Hybrid search supports INNER JOIN on primary keys only")

        groups = query.predicate_groups or ((),)
        self.groups = tuple(
            tuple(replace(item, column=self._resolve(item.column)) for item in group)
            for group in groups
        )
        if query.projections:
            self.output = {
                item.alias or item.column: self._resolve(item.column) for item in query.projections
            }
        else:
            self.output = self._all_columns()
        needed = [item.column for group in self.groups for item in group]
        self._columns = {
            reference: tuple(
                dict.fromkeys(
                    [table.key]
                    + [
                        name.split(".", 1)[1]
                        for name in (*needed, *self.output.values())
                        if name.startswith(f"{reference}.")
                    ]
                )
            )
            for reference, table in self.tables.items()
        }

    def _resolve(self, column: str, *, on: bool = False) -> str:
        """Return ``reference.column``; a shared key name means the first table."""
        reference, _, name = column.rpartition(".")
        owners = [
            owner
            for owner, table in self.tables.items()
            if (not reference or owner == reference) and name in table.store.schema.column_names()
        ]
        if not owners:
            raise CatalogError(f"Unknown column {column!r}")
        shared_key = not on and all(self.tables[owner].key == name for owner in owners)
        if len(owners) > 1 and not shared_key:
            raise CatalogError(f"Ambiguous column {column!r}; add the table name")
        return f"{owners[0]}.{name}"

    def _all_columns(self) -> dict[str, str]:
        output: dict[str, str] = {}
        for table in self.tables.values():
            for name in table.store.schema.column_names():
                output.setdefault(name, self._resolve(name))
        return output

    def project(self, row: Record) -> Record:
        return {name: row[column] for name, column in self.output.items()}

    def _select(self, reference: str, condition: Predicate | None) -> dict[str, Record]:
        """Run one single-table SELECT, which uses a registered index when there is one."""
        table = self.tables[reference]
        query = ParsedQuery("SELECT", table.name, self._columns[reference])
        if condition is not None:
            column, op, value = condition.column.split(".", 1)[1], condition.op, condition.value
            if op == "=":
                query = replace(query, predicate_column=column, predicate_value=value)
            else:
                low, high = condition.low, condition.high
                if op in (">", ">="):
                    low = value
                elif op in ("<", "<="):
                    high = value
                query = replace(
                    query,
                    predicate_column=column,
                    predicate_op="range",
                    range_low=low,
                    range_high=high,
                    include_low=op != ">",
                    include_high=op != "<",
                )
        return {
            str(row[table.key]): {f"{reference}.{name}": value for name, value in row.items()}
            for row in self._executor.execute(query)
        }

    def matching_rows(self) -> dict[str, Record]:
        """Return every row that satisfies the statement, by primary key."""
        matches: dict[str, Record] = {}
        for group in self.groups:
            joined: dict[str, Record] | None = None
            for reference in self.tables:
                conditions = [c for c in group if c.column.startswith(f"{reference}.")]
                # The executor handles one condition per query and has no "not equal".
                usable = sorted(
                    (c for c in conditions if c.op != "!="),
                    key=lambda condition: condition.op != "=",
                )
                rows = _keep(self._select(reference, usable[0] if usable else None), conditions)
                joined = (
                    rows
                    if joined is None
                    else {key: joined[key] | rows[key] for key in joined if key in rows}
                )
            matches |= joined or {}
        return matches

    def lookup(self, key: str) -> Record | None:
        """Return one row if it exists in every table and satisfies the statement."""
        merged: Record = {}
        for reference, table in self.tables.items():
            condition = Predicate(f"{reference}.{table.key}", "=", key)
            row = self._select(reference, condition).get(key)
            if row is None:
                return None
            merged |= row
        found = {key: merged}
        return merged if any(_keep(found, group) for group in self.groups) else None


def _table(tables: Mapping[str, TableStore], name: str) -> _Table:
    store = tables.get(name)
    if store is None:
        raise CatalogError(f"Unknown table {name!r}")
    key = store.schema.primary_key
    kinds = {column.name: column.col_type for column in store.schema.columns}
    if key is None or kinds[key] != ColumnType.TEXT:
        raise CatalogError(f"Hybrid search needs a TEXT primary key on table {name!r}")
    return _Table(name, key, store)


def _keep(rows: dict[str, Record], conditions: Sequence[Predicate]) -> dict[str, Record]:
    """Keep the rows that satisfy all conditions, using the engine's vectorized filter."""
    if not rows or not conditions:
        return rows
    columns = list(dict.fromkeys(condition.column for condition in conditions))
    keyed = [{**{name: row[name] for name in columns}, "": key} for key, row in rows.items()]
    batch = ColumnBatch.from_records(keyed, [*columns, ""])
    return {
        str(key): rows[str(key)]
        for kept in VectorizedFilter([batch], conditions)
        for key in kept.columns[""]
    }


class HybridSearchExecutor:
    """Find the k most similar vectors whose rows satisfy a SQL statement.

    Pre-filtering runs the SQL first. In exact mode it then scores only the matching
    vectors. Post-filtering ranks vectors first and looks up each row by primary key until
    k rows pass, so the tables need an index on their primary keys to be fast.

    ANN mode reads ``nprobe`` clusters and doubles that number until it has k results or
    has read every cluster. It returns k rows whenever k rows match, but they are the
    nearest ones only among the clusters it read. The ANN index must be up to date.

    Pass the same tables that are registered with the query executor.
    """

    def __init__(
        self,
        executor: QueryExecutor,
        tables: Mapping[str, TableStore],
        exact: ExactVectorIndex,
        ann: IVFFlatIndex | None = None,
    ) -> None:
        if ann is not None and ann.store is not exact.store:
            raise ValueError("The exact and ANN indexes must share one VectorStore")
        self._executor = executor
        self._tables = dict(tables)
        for name, store in self._tables.items():
            executor.register_table(name, store)
        self._exact = exact
        self._ann = ann

    def search(
        self,
        statement: str,
        query_vector: Sequence[float],
        *,
        k: int = 5,
        index_mode: IndexMode | str = IndexMode.EXACT,
        strategy: FilterStrategy | str = FilterStrategy.PRE,
        metric: DistanceMetric = DistanceMetric.COSINE,
        nprobe: int = 4,
    ) -> list[HybridHit]:
        """Return up to k matching rows, best first; equal scores are ordered by id."""
        return self.search_with_stats(
            statement,
            query_vector,
            k=k,
            index_mode=index_mode,
            strategy=strategy,
            metric=metric,
            nprobe=nprobe,
        )[0]

    def search_with_stats(
        self,
        statement: str,
        query_vector: Sequence[float],
        *,
        k: int = 5,
        index_mode: IndexMode | str = IndexMode.EXACT,
        strategy: FilterStrategy | str = FilterStrategy.PRE,
        metric: DistanceMetric = DistanceMetric.COSINE,
        nprobe: int = 4,
    ) -> tuple[list[HybridHit], HybridStats]:
        """Search and also report how much work was done."""
        if type(k) is not int or k <= 0:
            raise ValueError("k must be a positive integer")
        if type(nprobe) is not int or nprobe <= 0:
            raise ValueError("nprobe must be a positive integer")
        mode, strategy = IndexMode(index_mode), FilterStrategy(strategy)
        metric = DistanceMetric(metric)
        condition = _Filter(self._executor, self._tables, statement)

        matches = condition.matching_rows() if strategy == FilterStrategy.PRE else None
        matched = None if matches is None else len(matches)
        # Cached, because each wider ANN round ranks the earlier rows again.
        lookup: _Lookup = functools.cache(condition.lookup) if matches is None else matches.get
        wanted = k if matches is None else min(k, len(matches))

        used_nprobe = None
        if mode == IndexMode.ANN:
            if self._ann is None:
                raise ValueError("index_mode 'ann' needs an ANN index")
            clusters = max(1, self._ann.cluster_count)
            used_nprobe = min(nprobe, clusters)
            while True:
                # Reading vectors is the main cost, so take everything the clusters hold.
                ranked = self._ann.search(
                    query_vector, k=self._size(), nprobe=used_nprobe, metric=metric
                )
                hits, checked = _take(ranked, lookup, k)
                if len(hits) >= wanted or used_nprobe >= clusters:
                    break
                used_nprobe = min(used_nprobe * 2, clusters)
        elif matches is None:
            ranked = self._exact.search(query_vector, k=self._size(), metric=metric)
            hits, checked = _take(ranked, lookup, k)
        else:
            hits, checked = _take(self._score(matches, query_vector, k, metric), lookup, k)
        return (
            [HybridHit(hit.item_id, hit.score, condition.project(row)) for hit, row in hits],
            HybridStats(matched, checked, used_nprobe),
        )

    def _size(self) -> int:
        return max(1, self._exact.store.count())

    def _score(
        self,
        keys: Mapping[str, Record],
        query_vector: Sequence[float],
        k: int,
        metric: DistanceMetric,
    ) -> list[SearchHit]:
        """Rank only the given vectors, with the exact index's scoring and tie rules."""
        store = self._exact.store
        # Check the query even when there is nothing to score.
        cosine_similarity(query_vector, [0.0] * store.dimension)
        records = (store.get(key) for key in keys)
        descending = metric == DistanceMetric.COSINE
        score = cosine_similarity if descending else euclidean_distance
        scored = (
            SearchHit(record.item_id, score(query_vector, record.vector), record.metadata)
            for record in records
            if record is not None
        )
        return heapq.nsmallest(
            k, scored, key=lambda hit: (-hit.score if descending else hit.score, hit.item_id)
        )


def _take(
    ranked: Sequence[SearchHit], lookup: _Lookup, k: int
) -> tuple[list[tuple[SearchHit, Record]], int]:
    """Walk the ranking until k rows pass; also return how many were checked."""
    hits: list[tuple[SearchHit, Record]] = []
    checked = 0
    for hit in ranked:
        if len(hits) == k:
            break
        checked += 1
        row = lookup(hit.item_id)
        if row is not None:
            hits.append((hit, row))
    return hits, checked


__all__ = [
    "FilterStrategy",
    "HybridHit",
    "HybridSearchExecutor",
    "HybridStats",
    "IndexMode",
]
