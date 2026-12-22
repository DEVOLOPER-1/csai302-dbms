"""Physical join operators for dbcore record streams."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from functools import cmp_to_key
from typing import Literal

from dbcore.types import Record, Value

JoinType = Literal["INNER", "LEFT"]
JoinRows = Iterable[object] | Iterable[tuple[object, object]]


@dataclass
class JoinStats:
    algorithm: str
    left_rows: int
    right_rows: int
    output_rows: int
    comparisons: int
    hash_buckets: int = 0


def _bare_column(column: str) -> str:
    return column.rsplit(".", 1)[-1]


def _row_key(row: Mapping[str, Value], column: str) -> Value:
    if column in row:
        return row[column]
    bare = _bare_column(column)
    if bare in row:
        return row[bare]
    qualified = next((key for key in row if _bare_column(key) == bare), None)
    return row[qualified] if qualified is not None else None


def _materialize(rows: JoinRows) -> list[Record]:
    materialized: list[Record] = []
    for item in rows:
        if isinstance(item, Mapping):
            materialized.append(dict(item))
        elif isinstance(item, tuple) and len(item) == 2 and isinstance(item[1], Mapping):
            materialized.append(dict(item[1]))
        else:
            raise TypeError("join inputs must be iterables of Record or (RecordId, Record)")
    return materialized


def _right_column_name(
    name: str,
    left: Mapping[str, Value],
    right_prefix: str | None,
) -> str:
    if name not in left:
        return name
    return f"{right_prefix}.{name}" if right_prefix else f"right.{name}"


def _merge_rows(
    left: Mapping[str, Value],
    right: Mapping[str, Value] | None,
    left_key: str,
    right_key: str,
    right_prefix: str | None,
) -> Record:
    result = dict(left)
    if right is None:
        return result

    left_column = _bare_column(left_key)
    right_column = _bare_column(right_key)
    shared_key = left_column == right_column
    for name, value in right.items():
        if shared_key and name == right_column:
            continue
        result[_right_column_name(name, left, right_prefix)] = value
    return result


class _JoinOperator:
    algorithm = "Join"

    def __init__(
        self,
        left_rows: JoinRows | None = None,
        right_rows: JoinRows | None = None,
        left_key: str = "",
        right_key: str | None = None,
        join_type: str = "INNER",
        left_prefix: str | None = None,
        right_prefix: str | None = None,
        *,
        left: JoinRows | None = None,
        right: JoinRows | None = None,
    ) -> None:
        del left_prefix  # Preserved for API symmetry; right-side collisions use right_prefix.
        if left is not None:
            left_rows = left
        if right is not None:
            right_rows = right
        if left_rows is None or right_rows is None:
            raise TypeError("left_rows and right_rows are required")
        if not left_key:
            raise TypeError("left_key is required")

        self.left_rows = _materialize(left_rows)
        self.right_rows = _materialize(right_rows)
        self.left_key = left_key
        self.right_key = right_key or left_key
        normalized_join_type = join_type.upper()
        if normalized_join_type not in ("INNER", "LEFT"):
            raise ValueError("join_type must be 'INNER' or 'LEFT'")
        self.join_type = normalized_join_type
        self.right_prefix = right_prefix
        self.stats: JoinStats

    def execute(self) -> list[Record]:
        raise NotImplementedError

    def join(self) -> list[Record]:
        return self.execute()

    def __iter__(self) -> Iterator[Record]:
        return iter(self.execute())

    def __call__(self) -> list[Record]:
        return self.execute()

    def _right_none_template(self) -> dict[str, Value]:
        names: set[str] = set()
        for row in self.right_rows:
            for name in row:
                right_name = _right_column_name(
                    name,
                    {},
                    self.right_prefix,
                )
                names.add(right_name)
        left_column = _bare_column(self.left_key)
        right_column = _bare_column(self.right_key)
        if left_column == right_column:
            names.discard(right_column)
        return {name: None for name in sorted(names)}

    def _merge_left_unmatched(self, left: Mapping[str, Value]) -> Record:
        result = dict(left)
        left_column = _bare_column(self.left_key)
        right_column = _bare_column(self.right_key)
        shared_key = left_column == right_column
        names: set[str] = set()
        for right_row in self.right_rows:
            for name in right_row:
                if shared_key and name == right_column:
                    continue
                names.add(_right_column_name(name, left, self.right_prefix))
        for name in names:
            result[name] = None
        return result

    def _finish(
        self,
        output: list[Record],
        comparisons: int,
        hash_buckets: int = 0,
    ) -> list[Record]:
        self.stats = JoinStats(
            algorithm=self.algorithm,
            left_rows=len(self.left_rows),
            right_rows=len(self.right_rows),
            output_rows=len(output),
            comparisons=comparisons,
            hash_buckets=hash_buckets,
        )
        return output


class NestedLoopJoin(_JoinOperator):
    algorithm = "NestedLoopJoin"

    def execute(self) -> list[Record]:
        output: list[Record] = []
        comparisons = 0
        for left in self.left_rows:
            left_value = _row_key(left, self.left_key)
            matched = False
            if left_value is not None:
                for right in self.right_rows:
                    comparisons += 1
                    right_value = _row_key(right, self.right_key)
                    if right_value is not None and left_value == right_value:
                        output.append(
                            _merge_rows(
                                left,
                                right,
                                self.left_key,
                                self.right_key,
                                self.right_prefix,
                            )
                        )
                        matched = True
            if self.join_type == "LEFT" and not matched:
                output.append(self._merge_left_unmatched(left))
        return self._finish(output, comparisons)


class HashJoin(_JoinOperator):
    algorithm = "HashJoin"

    def execute(self) -> list[Record]:
        left = self.left_rows
        right = self.right_rows

        if len(left) <= len(right):
            build_rows = left
            probe_rows = right
            build_key = self.left_key
            probe_key = self.right_key
            build_is_left = True
        else:
            build_rows = right
            probe_rows = left
            build_key = self.right_key
            probe_key = self.left_key
            build_is_left = False

        buckets: dict[Value, list[Record]] = defaultdict(list)
        for row in build_rows:
            value = _row_key(row, build_key)
            if value is not None:
                buckets[value].append(row)

        output: list[Record] = []
        comparisons = 0
        if self.join_type == "LEFT":
            for left_row in left:
                left_value = _row_key(left_row, self.left_key)
                if left_value is None:
                    output.append(self._merge_left_unmatched(left_row))
                    continue
                if build_is_left:
                    right_matches = [
                        candidate
                        for candidate in right
                        if _row_key(candidate, self.right_key) == left_value
                    ]
                    comparisons += len(right_matches)
                    if right_matches:
                        for right_row in right_matches:
                            output.append(
                                _merge_rows(
                                    left_row,
                                    right_row,
                                    self.left_key,
                                    self.right_key,
                                    self.right_prefix,
                                )
                            )
                    else:
                        output.append(self._merge_left_unmatched(left_row))
                else:
                    right_matches = buckets.get(left_value, [])
                    comparisons += len(right_matches)
                    if right_matches:
                        for right_row in right_matches:
                            output.append(
                                _merge_rows(
                                    left_row,
                                    right_row,
                                    self.left_key,
                                    self.right_key,
                                    self.right_prefix,
                                )
                            )
                    else:
                        output.append(self._merge_left_unmatched(left_row))
            return self._finish(output, comparisons, hash_buckets=len(buckets))

        for probe_index, probe in enumerate(probe_rows):
            del probe_index
            value = _row_key(probe, probe_key)
            if value is None:
                continue
            matches = buckets.get(value, [])
            comparisons += len(matches)
            for build in matches:
                if build_is_left:
                    left_row = build
                    right_row = probe
                else:
                    left_row = probe
                    right_row = build
                output.append(
                    _merge_rows(
                        left_row,
                        right_row,
                        self.left_key,
                        self.right_key,
                        self.right_prefix,
                    )
                )

        return self._finish(output, comparisons, hash_buckets=len(buckets))


def _compare_join_values(left: Value, right: Value) -> int:
    if left is None or right is None:
        return -1 if left is None else 1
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
    if isinstance(left, bool) and isinstance(right, bool):
        return (left > right) - (left < right)
    rank = {type(None): 0, bool: 1, int: 2, float: 2, str: 3, bytes: 4}
    left_rank = rank.get(type(left), 5)
    right_rank = rank.get(type(right), 5)
    return (left_rank > right_rank) - (left_rank < right_rank)


class SortMergeJoin(_JoinOperator):
    algorithm = "SortMergeJoin"

    def execute(self) -> list[Record]:
        left_sorted = sorted(
            (row for row in self.left_rows if _row_key(row, self.left_key) is not None),
            key=cmp_to_key(
                lambda left, right: _compare_join_values(
                    _row_key(left, self.left_key),
                    _row_key(right, self.left_key),
                )
            ),
        )
        right_sorted = sorted(
            (row for row in self.right_rows if _row_key(row, self.right_key) is not None),
            key=cmp_to_key(
                lambda left, right: _compare_join_values(
                    _row_key(left, self.right_key),
                    _row_key(right, self.right_key),
                )
            ),
        )

        output: list[Record] = []
        comparisons = 0
        left_index = right_index = 0
        left_matches: dict[int, list[Record]] = defaultdict(list)
        while left_index < len(left_sorted) and right_index < len(right_sorted):
            left_row = left_sorted[left_index]
            right_row = right_sorted[right_index]
            left_value = _row_key(left_row, self.left_key)
            right_value = _row_key(right_row, self.right_key)
            comparison = _compare_join_values(left_value, right_value)
            comparisons += 1

            if comparison < 0:
                left_index += 1
            elif comparison > 0:
                right_index += 1
            else:
                left_run_end = left_index
                while (
                    left_run_end < len(left_sorted)
                    and _compare_join_values(
                        _row_key(left_sorted[left_run_end], self.left_key),
                        left_value,
                    )
                    == 0
                ):
                    left_run_end += 1

                right_run_end = right_index
                while (
                    right_run_end < len(right_sorted)
                    and _compare_join_values(
                        _row_key(right_sorted[right_run_end], self.right_key),
                        right_value,
                    )
                    == 0
                ):
                    right_run_end += 1

                for left_run_row in left_sorted[left_index:left_run_end]:
                    for right_run_row in right_sorted[right_index:right_run_end]:
                        left_matches[id(left_run_row)].append(right_run_row)
                left_index = left_run_end
                right_index = right_run_end

        if self.join_type == "LEFT":
            for left_row in self.left_rows:
                matches = left_matches.get(id(left_row), [])
                if matches:
                    for right_row in matches:
                        output.append(
                            _merge_rows(
                                left_row,
                                right_row,
                                self.left_key,
                                self.right_key,
                                self.right_prefix,
                            )
                        )
                else:
                    output.append(self._merge_left_unmatched(left_row))
        else:
            for left_row in left_sorted:
                for right_row in left_matches.get(id(left_row), []):
                    output.append(
                        _merge_rows(
                            left_row,
                            right_row,
                            self.left_key,
                            self.right_key,
                            self.right_prefix,
                        )
                    )
        return self._finish(output, comparisons)
