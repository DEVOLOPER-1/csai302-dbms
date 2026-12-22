"""Correctness and parity tests for dbcore physical join operators."""

from __future__ import annotations

import csv
from collections.abc import Iterable, Mapping
from pathlib import Path

from hypothesis import given, settings
from hypothesis import strategies as st

from dbcore.query.joins import HashJoin, NestedLoopJoin, SortMergeJoin

ALGORITHMS = (NestedLoopJoin, HashJoin, SortMergeJoin)
REPO_ROOT = Path(__file__).resolve().parents[3]


def _canonical(rows: Iterable[Mapping[str, object]]) -> list[str]:
    return sorted(repr(row) for row in rows)


def test_empty_inputs_and_no_matches() -> None:
    left = [{"id": 1, "left": "a"}]
    right = [{"id": 2, "right": "b"}]
    for algorithm in ALGORITHMS:
        inner = algorithm(left, right, "id")
        assert inner.execute() == []
        assert inner.stats.output_rows == 0

        left_join = algorithm(left, [{"id": 2, "right": "b"}], "id", join_type="LEFT")
        assert left_join.execute() == [{"id": 1, "left": "a", "right": None}]


def test_many_to_many_duplicates_and_null_keys() -> None:
    left = [{"id": 1, "lv": "l1"}, {"id": 1, "lv": "l2"}, {"id": None, "lv": "ln"}]
    right = [{"id": 1, "rv": "r1"}, {"id": 1, "rv": "r2"}, {"id": None, "rv": "rn"}]
    for algorithm in ALGORITHMS:
        inner = algorithm(left, right, "id")
        assert len(inner.execute()) == 4
        left_join = algorithm(left, right, "id", join_type="LEFT")
        assert len(left_join.execute()) == 5


def test_collisions_keep_shared_key_and_disambiguate_other_columns() -> None:
    left = [{"id": 1, "name": "left"}]
    right = [{"id": 1, "name": "right"}]
    result = NestedLoopJoin(left, right, "id", right_prefix="labels").execute()
    assert result == [{"id": 1, "name": "left", "labels.name": "right"}]


@settings(max_examples=40)
@given(
    left=st.lists(
        st.fixed_dictionaries(
            {
                "id": st.one_of(st.none(), st.integers(min_value=-3, max_value=3)),
                "lv": st.integers(min_value=0, max_value=5),
            }
        ),
        max_size=12,
    ),
    right=st.lists(
        st.fixed_dictionaries(
            {
                "id": st.one_of(st.none(), st.integers(min_value=-3, max_value=3)),
                "rv": st.integers(min_value=0, max_value=5),
            }
        ),
        max_size=12,
    ),
)
def test_join_algorithms_have_inner_and_left_parity(
    left: list[dict[str, object]],
    right: list[dict[str, object]],
) -> None:
    for join_type in ("INNER", "LEFT"):
        outputs = [
            algorithm(left, right, "id", join_type=join_type).execute() for algorithm in ALGORITHMS
        ]
        assert all(_canonical(output) == _canonical(outputs[0]) for output in outputs)


def test_real_eva_ticket_join_parity() -> None:
    with (REPO_ROOT / "data/samples/tickets.csv").open(newline="", encoding="utf-8") as stream:
        tickets = list(csv.DictReader(stream))
    with (REPO_ROOT / "data/samples/tickets_labeled.csv").open(
        newline="", encoding="utf-8"
    ) as stream:
        labels = list(csv.DictReader(stream))

    for join_type, expected in (("INNER", 900), ("LEFT", 3000)):
        outputs = [
            algorithm(tickets, labels, "ticket_id", join_type=join_type).execute()
            for algorithm in ALGORITHMS
        ]
        assert len(outputs[0]) == expected
        assert all(_canonical(output) == _canonical(outputs[0]) for output in outputs)
