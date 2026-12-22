"""ASCII tree and Mermaid flowchart formatters for physical query plans."""

from __future__ import annotations

from dbcore.query.planner import (
    AggregateNode,
    FilterNode,
    IndexScanNode,
    JoinNode,
    LimitNode,
    PlanNode,
    SortNode,
    TableScanNode,
)


def _describe_node(node: PlanNode) -> str:
    if isinstance(node, TableScanNode):
        detail = node.table_name
        if node.predicate:
            detail = f"{detail}, {node.predicate}"
        return f"TableScan ({detail})"
    if isinstance(node, IndexScanNode):
        detail = f"{node.table_name}.{node.column}, index={node.index_kind}"
        if node.predicate:
            detail = f"{detail}, {node.predicate}"
        return f"IndexScan ({detail})"
    if isinstance(node, FilterNode):
        return f"Filter ({node.predicate})"
    if isinstance(node, JoinNode):
        prefix = f"{node.join_type.upper()} " if node.join_type.upper() != "INNER" else ""
        detail = f"{node.left_key} = {node.right_key}"
        if node.build_side is not None:
            detail = f"{detail}, build={node.build_side}"
        return f"{prefix}{node.algorithm} ({detail})"
    if isinstance(node, AggregateNode):
        parts: list[str] = []
        if node.group_by:
            parts.append("group_by=" + ", ".join(node.group_by))
        if node.aggregates:
            parts.append("aggs=" + ", ".join(node.aggregates))
        return f"Aggregate ({'; '.join(parts)})"
    if isinstance(node, SortNode):
        keys = ", ".join(f"{col} {'DESC' if desc else 'ASC'}" for col, desc in node.order_by)
        return f"Sort ({keys})"
    if isinstance(node, LimitNode):
        return f"Limit (limit={node.limit})"
    return type(node).__name__


def _node_line(node: PlanNode) -> str:
    return (
        f"{_describe_node(node)} [est_rows={node.cost.est_rows}, cost={node.cost.total_cost:.2f}]"
    )


def format_plan_ascii(plan: PlanNode) -> str:
    """Render a deterministic indented ASCII tree with operator, rows, and cost."""
    lines = [_node_line(plan)]

    def _visit(node: PlanNode, prefix: str) -> None:
        children = node.children
        for idx, child in enumerate(children):
            is_last = idx == len(children) - 1
            branch = "└─ " if is_last else "├─ "
            lines.append(f"{prefix}{branch}{_node_line(child)}")
            _visit(child, prefix + ("   " if is_last else "│  "))

    _visit(plan, "")
    return "\n".join(lines)


def _mermaid_escape(text: str) -> str:
    return text.replace('"', "'")


def format_plan_mermaid(plan: PlanNode) -> str:
    """Render a deterministic Mermaid ``flowchart TD`` diagram of ``plan``."""
    lines = ["flowchart TD"]
    counter = 0

    def _visit(node: PlanNode) -> str:
        nonlocal counter
        node_id = f"n{counter}"
        counter += 1
        label = _mermaid_escape(_node_line(node))
        lines.append(f'    {node_id}["{label}"]')
        for child in node.children:
            child_id = _visit(child)
            lines.append(f"    {node_id} --> {child_id}")
        return node_id

    _visit(plan)
    return "\n".join(lines)
