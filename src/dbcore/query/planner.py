"""Cost model, physical plan nodes, and cost-based query optimizer."""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Literal

from dbcore.indexing.base import Index
from dbcore.indexing.selector import IndexSelector
from dbcore.query.parser import ParsedQuery
from dbcore.query.stats import TableStats
from dbcore.types import Value, WorkloadHint

JoinAlgorithm = Literal["NestedLoopJoin", "HashJoin", "SortMergeJoin"]
BuildSide = Literal["left", "right"]


@dataclass(frozen=True)
class CostEstimate:
    """Estimated I/O cost, CPU cost, total cost, and output cardinality."""

    io_cost: float
    cpu_cost: float
    total_cost: float
    est_rows: int


@dataclass(frozen=True)
class PlanNode:
    """Base type for physical execution plan tree nodes."""

    cost: CostEstimate = field(kw_only=True)
    alternatives_considered: list[tuple[str, float]] = field(default_factory=list, kw_only=True)

    @property
    def children(self) -> tuple[PlanNode, ...]:
        return ()


@dataclass(frozen=True)
class TableScanNode(PlanNode):
    table_name: str
    columns: tuple[str, ...]
    predicate: str | None = None


@dataclass(frozen=True)
class IndexScanNode(PlanNode):
    table_name: str
    index_kind: str
    column: str
    predicate_op: str
    columns: tuple[str, ...]
    predicate: str | None = None


@dataclass(frozen=True)
class FilterNode(PlanNode):
    child: PlanNode
    predicate: str

    @property
    def children(self) -> tuple[PlanNode, ...]:
        return (self.child,)


@dataclass(frozen=True)
class JoinNode(PlanNode):
    left: PlanNode
    right: PlanNode
    algorithm: JoinAlgorithm
    join_type: str
    left_key: str
    right_key: str
    build_side: BuildSide | None = None

    @property
    def children(self) -> tuple[PlanNode, ...]:
        return (self.left, self.right)


@dataclass(frozen=True)
class AggregateNode(PlanNode):
    child: PlanNode
    group_by: tuple[str, ...]
    aggregates: tuple[str, ...]

    @property
    def children(self) -> tuple[PlanNode, ...]:
        return (self.child,)


@dataclass(frozen=True)
class SortNode(PlanNode):
    child: PlanNode
    order_by: tuple[tuple[str, bool], ...]

    @property
    def children(self) -> tuple[PlanNode, ...]:
        return (self.child,)


@dataclass(frozen=True)
class LimitNode(PlanNode):
    child: PlanNode
    limit: int

    @property
    def children(self) -> tuple[PlanNode, ...]:
        return (self.child,)


@dataclass(frozen=True)
class CostModel:
    """Transparent I/O + CPU cost weights for scan, join, and post-processing plans."""

    PAGE_IO_WEIGHT: float = 10.0
    CPU_ROW_WEIGHT: float = 0.05
    HASH_BUILD_WEIGHT: float = 0.08
    HASH_SETUP_OVERHEAD: float = 10.0
    SORT_WEIGHT: float = 0.12
    NESTED_LOOP_THRESHOLD: int = 500

    def full_scan_cost(self, stats: TableStats) -> CostEstimate:
        io = stats.page_count * self.PAGE_IO_WEIGHT
        cpu = stats.row_count * self.CPU_ROW_WEIGHT
        return CostEstimate(
            io_cost=round(io, 3),
            cpu_cost=round(cpu, 3),
            total_cost=round(io + cpu, 3),
            est_rows=stats.row_count,
        )

    def index_scan_cost(self, est_rows: int, tree_height: int) -> CostEstimate:
        io = (max(1, tree_height) + est_rows) * self.PAGE_IO_WEIGHT
        cpu = est_rows * self.CPU_ROW_WEIGHT
        return CostEstimate(
            io_cost=round(io, 3),
            cpu_cost=round(cpu, 3),
            total_cost=round(io + cpu, 3),
            est_rows=est_rows,
        )

    def filter_cost(self, child: CostEstimate, est_rows: int) -> CostEstimate:
        cpu = child.cpu_cost + child.est_rows * self.CPU_ROW_WEIGHT
        io = child.io_cost
        return CostEstimate(
            io_cost=round(io, 3),
            cpu_cost=round(cpu, 3),
            total_cost=round(io + cpu, 3),
            est_rows=est_rows,
        )

    def nested_loop_join_cost(
        self, left: CostEstimate, right: CostEstimate, est_rows: int
    ) -> CostEstimate:
        io = left.io_cost + right.io_cost
        join_cpu = left.est_rows * right.est_rows * self.CPU_ROW_WEIGHT
        cpu = left.cpu_cost + right.cpu_cost + join_cpu
        return CostEstimate(
            io_cost=round(io, 3),
            cpu_cost=round(cpu, 3),
            total_cost=round(io + cpu, 3),
            est_rows=est_rows,
        )

    def hash_join_cost(
        self,
        left: CostEstimate,
        right: CostEstimate,
        est_rows: int,
        *,
        build_side: BuildSide,
    ) -> CostEstimate:
        build_rows = left.est_rows if build_side == "left" else right.est_rows
        probe_rows = right.est_rows if build_side == "left" else left.est_rows
        io = left.io_cost + right.io_cost
        join_cpu = (
            self.HASH_SETUP_OVERHEAD
            + build_rows * self.HASH_BUILD_WEIGHT
            + probe_rows * self.CPU_ROW_WEIGHT
        )
        cpu = left.cpu_cost + right.cpu_cost + join_cpu
        return CostEstimate(
            io_cost=round(io, 3),
            cpu_cost=round(cpu, 3),
            total_cost=round(io + cpu, 3),
            est_rows=est_rows,
        )

    def sort_merge_join_cost(
        self,
        left: CostEstimate,
        right: CostEstimate,
        est_rows: int,
        *,
        left_sorted: bool = False,
        right_sorted: bool = False,
    ) -> CostEstimate:
        io = left.io_cost + right.io_cost
        left_sort = 0.0 if left_sorted else _sort_work(left.est_rows, self.SORT_WEIGHT)
        right_sort = 0.0 if right_sorted else _sort_work(right.est_rows, self.SORT_WEIGHT)
        merge_cpu = (left.est_rows + right.est_rows) * self.CPU_ROW_WEIGHT
        cpu = left.cpu_cost + right.cpu_cost + left_sort + right_sort + merge_cpu
        return CostEstimate(
            io_cost=round(io, 3),
            cpu_cost=round(cpu, 3),
            total_cost=round(io + cpu, 3),
            est_rows=est_rows,
        )

    def aggregate_cost(self, child: CostEstimate, est_groups: int) -> CostEstimate:
        io = child.io_cost
        cpu = child.cpu_cost + child.est_rows * self.HASH_BUILD_WEIGHT
        return CostEstimate(
            io_cost=round(io, 3),
            cpu_cost=round(cpu, 3),
            total_cost=round(io + cpu, 3),
            est_rows=est_groups,
        )

    def sort_cost(self, child: CostEstimate) -> CostEstimate:
        io = child.io_cost
        cpu = child.cpu_cost + _sort_work(child.est_rows, self.SORT_WEIGHT)
        return CostEstimate(
            io_cost=round(io, 3),
            cpu_cost=round(cpu, 3),
            total_cost=round(io + cpu, 3),
            est_rows=child.est_rows,
        )

    def limit_cost(self, child: CostEstimate, limit: int) -> CostEstimate:
        est_rows = min(child.est_rows, max(0, limit))
        return CostEstimate(
            io_cost=child.io_cost,
            cpu_cost=child.cpu_cost,
            total_cost=child.total_cost,
            est_rows=est_rows,
        )


def _sort_work(rows: int, weight: float) -> float:
    if rows <= 1:
        return 0.0
    return rows * math.log2(rows) * weight


def _strip_table_prefix(column: str) -> str:
    return column.rsplit(".", 1)[-1]


def _format_predicate(
    column: str,
    predicate_op: str,
    predicate_value: Value,
    range_low: Value,
    range_high: Value,
    include_low: bool,
    include_high: bool,
) -> str:
    if predicate_op == "=":
        return f"{column} = {predicate_value!r}"
    parts: list[str] = []
    if range_low is not None:
        op = ">=" if include_low else ">"
        parts.append(f"{column} {op} {range_low!r}")
    if range_high is not None:
        op = "<=" if include_high else "<"
        parts.append(f"{column} {op} {range_high!r}")
    return " AND ".join(parts) if parts else f"{column} {predicate_op}"


class CostBasedOptimizer:
    """Select physical scan and join plans using TableStats and CostModel."""

    def __init__(
        self,
        *,
        cost_model: CostModel | None = None,
        selector: IndexSelector | None = None,
        workload: WorkloadHint = WorkloadHint.MIXED,
    ) -> None:
        self.cost_model = cost_model if cost_model is not None else CostModel()
        self.selector = selector if selector is not None else IndexSelector()
        self.workload = workload

    def plan_scan(
        self,
        stats: TableStats,
        *,
        columns: tuple[str, ...] = (),
        predicate_column: str | None = None,
        predicate_op: str = "=",
        predicate_value: Value = None,
        range_low: Value = None,
        range_high: Value = None,
        include_low: bool = True,
        include_high: bool = True,
        available_indexes: Mapping[str, Index] | None = None,
    ) -> PlanNode:
        """Choose between TableScan (+ Filter) and IndexScan for a single table."""
        full_cost = self.cost_model.full_scan_cost(stats)
        if predicate_column is None:
            return TableScanNode(
                table_name=stats.table_name,
                columns=columns,
                cost=full_cost,
            )

        bare_col = _strip_table_prefix(predicate_column)
        if predicate_op == "=":
            selectivity = stats.equality_selectivity(bare_col)
        else:
            selectivity = stats.range_selectivity(bare_col, range_low, range_high)

        if stats.row_count == 0 or selectivity <= 0.0:
            est_rows = 0
        else:
            est_rows = max(1, min(stats.row_count, round(stats.row_count * selectivity)))

        pred_text = _format_predicate(
            predicate_column,
            predicate_op,
            predicate_value,
            range_low,
            range_high,
            include_low,
            include_high,
        )
        full_filter_cost = self.cost_model.filter_cost(full_cost, est_rows)
        alternatives: list[tuple[str, float]] = [
            (f"FullScan({stats.table_name})", full_filter_cost.total_cost)
        ]

        if available_indexes:
            preferred = self.selector.select_index_type(
                self.workload,
                range_queries_required=(predicate_op == "range"),
            )
            index_kind = (
                preferred if preferred in available_indexes else next(iter(available_indexes))
            )
            index = available_indexes[index_kind]
            tree_height = getattr(index, "tree_height", None)
            if not isinstance(tree_height, int) or tree_height < 1:
                tree_height = max(1, math.ceil(math.log(max(stats.row_count, 2), 32)))
            idx_cost = self.cost_model.index_scan_cost(est_rows, tree_height)
            alternatives.append((f"IndexScan({index_kind}:{bare_col})", idx_cost.total_cost))

            if idx_cost.total_cost < full_filter_cost.total_cost:
                return IndexScanNode(
                    table_name=stats.table_name,
                    index_kind=index_kind,
                    column=bare_col,
                    predicate_op=predicate_op,
                    columns=columns,
                    cost=idx_cost,
                    predicate=pred_text,
                    alternatives_considered=alternatives,
                )

        return FilterNode(
            child=TableScanNode(
                table_name=stats.table_name,
                columns=columns,
                cost=full_cost,
            ),
            predicate=pred_text,
            cost=full_filter_cost,
            alternatives_considered=alternatives,
        )

    def plan_join(
        self,
        left: PlanNode,
        right: PlanNode,
        *,
        left_key: str,
        right_key: str,
        join_type: str = "INNER",
        left_stats: TableStats | None = None,
        right_stats: TableStats | None = None,
        left_sorted: bool = False,
        right_sorted: bool = False,
        order_by_join_key: bool = False,
    ) -> JoinNode:
        """Choose NestedLoopJoin, HashJoin (smaller build side), or SortMergeJoin."""
        n = left.cost.est_rows
        m = right.cost.est_rows
        est_rows = self._estimate_join_rows(
            n, m, left_key, right_key, join_type, left_stats, right_stats
        )

        nlj_cost = self.cost_model.nested_loop_join_cost(left.cost, right.cost, est_rows)
        build_side: BuildSide = "left" if n <= m else "right"
        hj_cost = self.cost_model.hash_join_cost(
            left.cost, right.cost, est_rows, build_side=build_side
        )
        smj_cost = self.cost_model.sort_merge_join_cost(
            left.cost,
            right.cost,
            est_rows,
            left_sorted=left_sorted,
            right_sorted=right_sorted,
        )

        alternatives: list[tuple[str, float]] = [
            ("NestedLoopJoin", nlj_cost.total_cost),
            (f"HashJoin(build={build_side})", hj_cost.total_cost),
            ("SortMergeJoin", smj_cost.total_cost),
        ]

        if (
            n * m <= self.cost_model.NESTED_LOOP_THRESHOLD
            and nlj_cost.total_cost <= hj_cost.total_cost
            and nlj_cost.total_cost <= smj_cost.total_cost
        ):
            return JoinNode(
                left=left,
                right=right,
                algorithm="NestedLoopJoin",
                join_type=join_type,
                left_key=left_key,
                right_key=right_key,
                cost=nlj_cost,
                alternatives_considered=alternatives,
            )

        if (
            order_by_join_key
            or (left_sorted and right_sorted)
            or (smj_cost.total_cost < hj_cost.total_cost)
        ):
            return JoinNode(
                left=left,
                right=right,
                algorithm="SortMergeJoin",
                join_type=join_type,
                left_key=left_key,
                right_key=right_key,
                cost=smj_cost,
                alternatives_considered=alternatives,
            )

        return JoinNode(
            left=left,
            right=right,
            algorithm="HashJoin",
            join_type=join_type,
            left_key=left_key,
            right_key=right_key,
            cost=hj_cost,
            build_side=build_side,
            alternatives_considered=alternatives,
        )

    @staticmethod
    def _estimate_join_rows(
        n: int,
        m: int,
        left_key: str,
        right_key: str,
        join_type: str,
        left_stats: TableStats | None,
        right_stats: TableStats | None,
    ) -> int:
        if n == 0:
            return 0
        if m == 0:
            return n if join_type.upper() == "LEFT" else 0
        left_col = _strip_table_prefix(left_key)
        right_col = _strip_table_prefix(right_key)
        left_distinct = (
            left_stats.columns[left_col].distinct_count
            if left_stats is not None and left_col in left_stats.columns
            else n
        )
        right_distinct = (
            right_stats.columns[right_col].distinct_count
            if right_stats is not None and right_col in right_stats.columns
            else m
        )
        denom = max(1, left_distinct, right_distinct)
        inner_est = max(1, round((n * m) / denom))
        if join_type.upper() == "LEFT":
            return max(n, inner_est)
        return inner_est

    def optimize(
        self,
        query: ParsedQuery,
        *,
        table_stats: Mapping[str, TableStats],
        indexes: Mapping[tuple[str, str], Mapping[str, Index]] | None = None,
    ) -> PlanNode:
        """Build a cost-optimized physical PlanNode tree for ``query``."""
        index_map = indexes or {}
        base_stats = table_stats[query.table_name]
        pred_col = query.predicate_column
        bare_pred_col = _strip_table_prefix(pred_col) if pred_col is not None else None
        available = (
            index_map.get((query.table_name, bare_pred_col), {})
            if bare_pred_col is not None
            else {}
        )
        plan = self.plan_scan(
            base_stats,
            columns=query.columns,
            predicate_column=pred_col,
            predicate_op=query.predicate_op,
            predicate_value=query.predicate_value,
            range_low=query.range_low,
            range_high=query.range_high,
            include_low=query.include_low,
            include_high=query.include_high,
            available_indexes=available,
        )

        # Optional M3 (#25) extended AST attributes handled via duck typing.
        order_by_raw: tuple[Any, ...] = tuple(getattr(query, "order_by", ()) or ())
        order_keys = [
            (
                _strip_table_prefix(spec.column if hasattr(spec, "column") else spec[0]),
                bool(spec.descending if hasattr(spec, "descending") else spec[1]),
            )
            for spec in order_by_raw
        ]
        order_satisfied_by_join = False

        joins: tuple[Any, ...] = tuple(getattr(query, "joins", ()) or ())
        for join in joins:
            right_table = join.table_name
            right_stats = table_stats[right_table]
            right_scan = self.plan_scan(right_stats)
            left_key = join.left_col
            right_key = join.right_col
            matches_order = (
                len(order_keys) == 1
                and not order_keys[0][1]
                and order_keys[0][0]
                in (_strip_table_prefix(left_key), _strip_table_prefix(right_key))
            )
            plan = self.plan_join(
                plan,
                right_scan,
                left_key=left_key,
                right_key=right_key,
                join_type=getattr(join, "join_type", "INNER"),
                left_stats=base_stats,
                right_stats=right_stats,
                order_by_join_key=matches_order,
            )
            if matches_order and plan.algorithm == "SortMergeJoin":
                order_satisfied_by_join = True

        group_by: tuple[str, ...] = tuple(getattr(query, "group_by", ()) or ())
        aggregates_raw: tuple[Any, ...] = tuple(getattr(query, "aggregates", ()) or ())
        if group_by or aggregates_raw:
            agg_labels = tuple(
                f"{a.func}({a.column})" if hasattr(a, "func") else str(a) for a in aggregates_raw
            )
            if group_by:
                est_groups = 1
                for col in group_by:
                    bare = _strip_table_prefix(col)
                    col_stat = base_stats.columns.get(bare)
                    if col_stat is not None:
                        est_groups *= max(1, col_stat.distinct_count)
                est_groups = min(plan.cost.est_rows, est_groups) if plan.cost.est_rows > 0 else 0
            else:
                est_groups = 1
            plan = AggregateNode(
                child=plan,
                group_by=group_by,
                aggregates=agg_labels,
                cost=self.cost_model.aggregate_cost(plan.cost, est_groups),
            )

        if order_keys and not order_satisfied_by_join:
            plan = SortNode(
                child=plan,
                order_by=tuple(order_keys),
                cost=self.cost_model.sort_cost(plan.cost),
            )

        if query.limit is not None:
            plan = LimitNode(
                child=plan,
                limit=query.limit,
                cost=self.cost_model.limit_cost(plan.cost, query.limit),
            )

        return plan
