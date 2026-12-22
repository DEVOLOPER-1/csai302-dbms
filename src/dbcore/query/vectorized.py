"""Pull-based column batches; scans use TableStore's real projected-page path."""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass
from operator import eq, ge, gt, le, lt, ne

from dbcore.errors import CatalogError
from dbcore.query.parser import AggregateExpr, Predicate, ScalarExpr
from dbcore.storage.table import TableStore
from dbcore.types import Record, Value


@dataclass
class ColumnBatch:
    """A columnar chunk; zero-column batches still retain their row count."""

    columns: dict[str, list[Value]]
    row_count: int

    def __post_init__(self) -> None:
        if type(self.row_count) is not int or self.row_count < 0:
            raise ValueError("row_count must be nonnegative")
        if any(len(vector) != self.row_count for vector in self.columns.values()):
            raise ValueError("Every column must match row_count")

    @classmethod
    def from_records(cls, records: Iterable[Record], columns: Sequence[str]) -> ColumnBatch:
        names = list(columns)
        if len(names) != len(set(names)):
            raise ValueError("Repeated batch column")
        vectors: dict[str, list[Value]] = {name: [] for name in names}
        count = 0
        for row in records:
            for name in names:
                vectors[name].append(row[name])
            count += 1
        return cls(vectors, count)

    def to_records(self) -> list[Record]:
        return [{name: col[i] for name, col in self.columns.items()} for i in range(self.row_count)]

    def take(self, indices: list[int]) -> ColumnBatch:
        if any(type(i) is not int or not 0 <= i < self.row_count for i in indices):
            raise IndexError("Batch index out of range")
        return ColumnBatch(
            {n: [v[i] for i in indices] for n, v in self.columns.items()}, len(indices)
        )

    def slice_columns(self, columns: Sequence[str]) -> ColumnBatch:
        if len(columns) != len(set(columns)):
            raise ValueError("Repeated projection column")
        return ColumnBatch({name: self.columns[name] for name in columns}, self.row_count)


class VectorizedTableScan:
    def __init__(self, store: TableStore, columns: Sequence[str], batch_size: int = 1024) -> None:
        if type(batch_size) is not int or batch_size <= 0:
            raise ValueError("batch_size must be positive")
        self.store, self.columns, self.batch_size = store, tuple(columns), batch_size
        if len(self.columns) != len(set(self.columns)):
            raise ValueError("Repeated scan column")
        if set(self.columns) - set(store.schema.column_names()):
            raise CatalogError("Unknown scan column")

    def __iter__(self) -> Iterator[ColumnBatch]:
        rows: list[Record] = []
        for _, row in self.store.scan(columns=self.columns):
            rows.append(row)
            if len(rows) == self.batch_size:
                yield ColumnBatch.from_records(rows, self.columns)
                rows = []
        if rows:
            yield ColumnBatch.from_records(rows, self.columns)


def _matches(value: Value, p: Predicate) -> bool:
    if p.op not in {"=", "!=", "<", "<=", ">", ">=", "BETWEEN"}:
        raise ValueError(f"Unknown predicate {p.op}")
    operands = (p.low, p.high) if p.op == "BETWEEN" else (p.value,)
    if value is None or any(x is None for x in operands):
        return False

    # Python makes True == 1; SQL column typing must not inherit that accident.
    def compatible(other: Value) -> bool:
        if isinstance(value, bool) or isinstance(other, bool):
            return isinstance(value, bool) and isinstance(other, bool)
        if isinstance(value, (int, float)) and isinstance(other, (int, float)):
            return True
        return type(value) is type(other)

    if not all(compatible(x) for x in operands):
        raise CatalogError("Incompatible predicate types")

    def compare(other: Value) -> int:
        if isinstance(value, (int, float)) and isinstance(other, (int, float)):
            return (value > other) - (value < other)
        if isinstance(value, str) and isinstance(other, str):
            return (value > other) - (value < other)
        if isinstance(value, bytes) and isinstance(other, bytes):
            return (value > other) - (value < other)
        raise CatalogError("Unorderable predicate values")

    if p.op == "BETWEEN":
        return compare(p.low) >= 0 and compare(p.high) <= 0
    return {"=": eq, "!=": ne, "<": lt, "<=": le, ">": gt, ">=": ge}[p.op](compare(p.value), 0)


class VectorizedFilter:
    """AND predicates by default; explicit groups mean OR of AND groups."""

    def __init__(
        self,
        child: Iterable[ColumnBatch],
        predicates: Sequence[Predicate] = (),
        *,
        predicate_groups: Sequence[Sequence[Predicate]] | None = None,
    ) -> None:
        self.child = child
        self.groups = (
            tuple(tuple(g) for g in predicate_groups)
            if predicate_groups is not None
            else (tuple(predicates),)
        )

    def __iter__(self) -> Iterator[ColumnBatch]:
        for batch in self.child:
            selected: set[int] = set()
            for group in self.groups:
                mask = set(range(batch.row_count))
                for p in group:
                    vector = batch.columns[p.column]
                    mask = {i for i in mask if _matches(vector[i], p)}
                selected.update(mask)
            if selected:
                yield batch.take(sorted(selected))


class VectorizedProject:
    def __init__(self, child: Iterable[ColumnBatch], columns: Sequence[str]) -> None:
        self.child, self.columns = child, tuple(columns)

    def __iter__(self) -> Iterator[ColumnBatch]:
        for batch in self.child:
            yield batch.slice_columns(self.columns)


def _expression_vector(expr: ScalarExpr, batch: ColumnBatch) -> list[Value]:
    if expr.kind == "column":
        return batch.columns[expr.text]
    if expr.kind == "literal":
        return [expr.value] * batch.row_count
    if expr.left is None or expr.right is None or expr.kind not in {"+", "-", "*", "/"}:
        raise ValueError("Invalid arithmetic expression")
    left, right = _expression_vector(expr.left, batch), _expression_vector(expr.right, batch)
    result: list[Value] = []
    for a, b in zip(left, right, strict=True):
        if a is None or b is None:
            result.append(None)
            continue
        if not isinstance(a, (int, float)) or not isinstance(b, (int, float)):
            raise CatalogError("Arithmetic requires numeric columns")
        if isinstance(a, bool) or isinstance(b, bool):
            raise CatalogError("Boolean arithmetic is unsupported")
        if expr.kind == "+":
            value = a + b
        elif expr.kind == "-":
            value = a - b
        elif expr.kind == "*":
            value = a * b
        else:
            if b == 0:
                raise CatalogError("Division by zero")
            value = a / b
        result.append(value)
    return result


class VectorizedAggregate:
    """Blocking hash aggregation; memory scales with groups, not input rows.

    COUNT(column) skips NULL; SUM/AVG/MIN/MAX on no non-NULL inputs yield NULL.
    Empty global aggregation yields one row; empty grouped aggregation none.
    """

    def __init__(
        self,
        child: Iterable[ColumnBatch],
        group_by: Sequence[str],
        aggregates: Sequence[AggregateExpr],
        batch_size: int = 1024,
    ) -> None:
        if type(batch_size) is not int or batch_size <= 0:
            raise ValueError("batch_size must be positive")
        self.child, self.group_by, self.aggregates = child, tuple(group_by), tuple(aggregates)
        self.batch_size = batch_size
        names = [*self.group_by, *(a.output_name for a in self.aggregates)]
        if len(names) != len(set(names)):
            raise ValueError("Duplicate aggregate output names")
        for a in self.aggregates:
            if a.func not in {"COUNT", "SUM", "AVG", "MIN", "MAX"}:
                raise ValueError("Unknown aggregate")
            if a.column == "*" and a.func != "COUNT":
                raise ValueError("Only COUNT accepts *")

    def __iter__(self) -> Iterator[ColumnBatch]:
        # Each state holds [number of non-NULL values, running scalar].
        groups: dict[tuple[Value, ...], list[list[Value]]] = {}
        if not self.group_by:
            groups[()] = [[0, None] for _ in self.aggregates]
        for batch in self.child:
            inputs = [
                _expression_vector(a.expression, batch)
                if a.expression is not None
                else [1] * batch.row_count
                if a.column == "*"
                else batch.columns[a.column]
                for a in self.aggregates
            ]
            for i in range(batch.row_count):
                key = tuple(batch.columns[n][i] for n in self.group_by)
                states = groups.setdefault(key, [[0, None] for _ in self.aggregates])
                for a, state, vector in zip(self.aggregates, states, inputs, strict=True):
                    value = vector[i]
                    if value is None:
                        continue
                    count = state[0]
                    assert isinstance(count, int)
                    state[0] = count + 1
                    if a.func == "COUNT":
                        continue
                    old = state[1]
                    if a.func in {"SUM", "AVG"}:
                        if not isinstance(value, (int, float)) or isinstance(value, bool):
                            raise CatalogError("SUM/AVG require numeric values")
                        assert old is None or isinstance(old, (int, float))
                        state[1] = value if old is None else old + value
                    elif old is None:
                        state[1] = value
                    else:
                        try:
                            state[1] = min(old, value) if a.func == "MIN" else max(old, value)
                        except TypeError as exc:
                            raise CatalogError("Incompatible aggregate types") from exc
        names = [*self.group_by, *(a.output_name for a in self.aggregates)]
        rows: list[Record] = []
        for key, states in groups.items():
            row: Record = dict(zip(self.group_by, key, strict=True))
            for a, (count, total) in zip(self.aggregates, states, strict=True):
                assert isinstance(count, int)
                if a.func == "COUNT":
                    row[a.output_name] = count
                elif a.func == "AVG":
                    assert total is None or isinstance(total, (int, float))
                    row[a.output_name] = None if count == 0 or total is None else total / count
                else:
                    row[a.output_name] = total
            rows.append(row)
            if len(rows) == self.batch_size:
                yield ColumnBatch.from_records(rows, names)
                rows = []
        if rows:
            yield ColumnBatch.from_records(rows, names)
