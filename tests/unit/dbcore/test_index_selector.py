from __future__ import annotations

from dataclasses import FrozenInstanceError

import pytest

from dbcore.indexing.selector import IndexSelectionDecision, IndexSelector
from dbcore.types import WorkloadHint


@pytest.fixture
def selector() -> IndexSelector:
    return IndexSelector()


def _assert_valid_decision(
    decision: IndexSelectionDecision,
    expected_index: str,
) -> None:
    assert isinstance(decision, IndexSelectionDecision)
    assert decision.index_type == expected_index
    assert isinstance(decision.reason, str)
    assert len(decision.reason.strip()) > 0


def test_decision_is_immutable() -> None:
    decision = IndexSelectionDecision(index_type="bptree", reason="Point lookup")
    for field in ("index_type", "reason"):
        with pytest.raises(FrozenInstanceError):
            setattr(decision, field, "modified")


@pytest.mark.parametrize(
    ("workload", "range_queries_required", "expected"),
    [
        (WorkloadHint.READ_HEAVY, False, "bptree"),
        (WorkloadHint.READ_HEAVY, True, "bptree"),
        (WorkloadHint.RANGE_SCAN, False, "bptree"),
        (WorkloadHint.RANGE_SCAN, True, "bptree"),
        (WorkloadHint.WRITE_HEAVY, False, "lsm"),
        (WorkloadHint.WRITE_HEAVY, True, "bptree"),
        (WorkloadHint.MIXED, False, "bptree"),
        (WorkloadHint.MIXED, True, "bptree"),
    ],
)
def test_workload_hints_and_range_flag(
    selector: IndexSelector,
    workload: WorkloadHint,
    range_queries_required: bool,
    expected: str,
) -> None:
    assert len(WorkloadHint) == 4

    decision = selector.explain(
        workload,
        range_queries_required=range_queries_required,
    )
    _assert_valid_decision(decision, expected)

    selected = selector.select_index_type(
        workload,
        range_queries_required=range_queries_required,
    )
    assert selected == expected


@pytest.mark.parametrize(
    ("read_ratio", "write_ratio", "range_queries_required", "append_only", "expected"),
    [
        # Read-heavy and balanced workloads -> bptree
        (1.0, 0.0, False, False, "bptree"),
        (0.8, 0.2, False, False, "bptree"),
        (0.5, 0.5, False, False, "bptree"),
        (0.41, 0.59, False, False, "bptree"),
        # Write-heavy threshold boundary (write_ratio >= 0.6) -> lsm
        (0.4, 0.6, False, False, "lsm"),
        (0.2, 0.8, False, False, "lsm"),
        (0.0, 1.0, False, False, "lsm"),
        # Append-only ingestion without range scan requirement -> lsm
        (0.9, 0.1, False, True, "lsm"),
        (0.5, 0.5, False, True, "lsm"),
        # Range query requirement takes precedence -> bptree
        (0.2, 0.8, True, False, "bptree"),
        (0.9, 0.1, True, True, "bptree"),
        (0.1, 0.9, True, True, "bptree"),
    ],
)
def test_select_from_metrics_boundaries(
    selector: IndexSelector,
    read_ratio: float,
    write_ratio: float,
    range_queries_required: bool,
    append_only: bool,
    expected: str,
) -> None:
    decision = selector.select_from_metrics(
        read_ratio=read_ratio,
        write_ratio=write_ratio,
        range_queries_required=range_queries_required,
        append_only=append_only,
    )
    _assert_valid_decision(decision, expected)


@pytest.mark.parametrize(
    ("read_ratio", "write_ratio"),
    [
        (-0.1, 1.1),
        (1.1, -0.1),
        (-0.2, 0.5),
        (0.5, -0.2),
        (1.2, 0.0),
        (0.0, 1.2),
        (0.5, 0.4),
        (0.6, 0.6),
        (0.0, 0.0),
        (float("nan"), 0.5),
    ],
)
def test_select_from_metrics_invalid_ratios_raise(
    selector: IndexSelector,
    read_ratio: float,
    write_ratio: float,
) -> None:
    with pytest.raises(ValueError):
        selector.select_from_metrics(
            read_ratio=read_ratio,
            write_ratio=write_ratio,
        )
