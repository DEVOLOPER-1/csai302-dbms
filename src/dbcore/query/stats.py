"""Table and column statistics for cost-based query optimization."""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any

from dbcore.storage.table import TableStore
from dbcore.types import PageId, Value

DEFAULT_EQUALITY_SELECTIVITY = 0.1
DEFAULT_RANGE_SELECTIVITY = 0.25


@dataclass(frozen=True)
class ColumnStats:
    """Summary statistics for a single column."""

    distinct_count: int
    null_count: int
    min_value: Value = None
    max_value: Value = None


@dataclass(frozen=True)
class TableStats:
    """Table-level statistics and selectivity estimators."""

    table_name: str
    row_count: int
    page_count: int
    columns: dict[str, ColumnStats] = field(default_factory=dict)

    def equality_selectivity(self, column: str) -> float:
        """Estimate fraction of rows matching ``column = value``."""
        if self.row_count <= 0:
            return 0.0
        col = self.columns.get(column)
        if col is None:
            return DEFAULT_EQUALITY_SELECTIVITY
        non_null_ratio = (self.row_count - col.null_count) / self.row_count
        if non_null_ratio <= 0.0:
            return 0.0
        return non_null_ratio / max(1, col.distinct_count)

    def range_selectivity(
        self,
        column: str,
        low: Value = None,
        high: Value = None,
    ) -> float:
        """Estimate fraction of rows matching a range predicate on ``column``."""
        if self.row_count <= 0:
            return 0.0
        col = self.columns.get(column)
        if col is None:
            return DEFAULT_RANGE_SELECTIVITY
        non_null_ratio = (self.row_count - col.null_count) / self.row_count
        if non_null_ratio <= 0.0:
            return 0.0

        min_v = _as_float(col.min_value)
        max_v = _as_float(col.max_value)
        lo_v = _as_float(col.min_value if low is None else low)
        hi_v = _as_float(col.max_value if high is None else high)
        if min_v is not None and max_v is not None and lo_v is not None and hi_v is not None:
            clamped_lo = max(min_v, lo_v)
            clamped_hi = min(max_v, hi_v)
            if clamped_hi < clamped_lo:
                return 0.0
            span = max_v - min_v
            if span <= 0.0:
                return non_null_ratio
            frac = (clamped_hi - clamped_lo) / span
            min_frac = 1.0 / self.row_count
            return non_null_ratio * min(1.0, max(min_frac, frac))

        return non_null_ratio * DEFAULT_RANGE_SELECTIVITY


def _as_float(value: Value) -> float | None:
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        result = float(value)
        if math.isfinite(result):
            return result
    return None


def _is_comparable(value: Value) -> bool:
    return value is not None and not (isinstance(value, float) and math.isnan(value))


def analyze_table(store: TableStore) -> TableStats:
    """Scan ``store`` once and compute exact table and column statistics."""
    col_names = store.schema.column_names()
    distinct: dict[str, set[Value]] = {name: set() for name in col_names}
    nulls: dict[str, int] = dict.fromkeys(col_names, 0)
    mins: dict[str, Any] = dict.fromkeys(col_names, None)
    maxs: dict[str, Any] = dict.fromkeys(col_names, None)

    row_count = 0
    seen_pages: set[PageId] = set()
    for record_id, row in store.scan():
        row_count += 1
        seen_pages.add(record_id.page_id)
        for name in col_names:
            val = row[name]
            if val is None:
                nulls[name] += 1
                continue
            if not _is_comparable(val):
                continue
            distinct[name].add(val)
            cur_min = mins[name]
            cur_max = maxs[name]
            if cur_min is None or val < cur_min:
                mins[name] = val
            if cur_max is None or val > cur_max:
                maxs[name] = val

    raw_pages = getattr(store, "page_ids", None)
    page_count = len(raw_pages) if raw_pages is not None else len(seen_pages)
    if row_count > 0 and page_count == 0:
        page_count = 1

    columns = {
        name: ColumnStats(
            distinct_count=len(distinct[name]),
            null_count=nulls[name],
            min_value=mins[name],
            max_value=maxs[name],
        )
        for name in col_names
    }
    return TableStats(
        table_name=store.schema.name,
        row_count=row_count,
        page_count=page_count,
        columns=columns,
    )
