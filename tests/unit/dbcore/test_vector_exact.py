"""Exact vector index parity, persistence, and EVA fixture tests."""

from __future__ import annotations

import csv
import math
from pathlib import Path

from hypothesis import given, settings
from hypothesis import strategies as st

from dbcore.vector import (
    DistanceMetric,
    ExactVectorIndex,
    VectorStore,
    cosine_similarity,
    euclidean_distance,
)
from ticketdesk.knowledge import hashed_bow_vector

ROOT = Path(__file__).resolve().parents[3]


def _reference(
    store: VectorStore,
    query: list[float],
    k: int,
    metric: DistanceMetric,
) -> list[tuple[str, float]]:
    candidates = []
    for record in store.iter_vectors():
        score = (
            cosine_similarity(query, record.vector)
            if metric == DistanceMetric.COSINE
            else euclidean_distance(query, record.vector)
        )
        candidates.append((record.item_id, score))
    candidates.sort(
        key=lambda candidate: (
            -candidate[1] if metric == DistanceMetric.COSINE else candidate[1],
            candidate[0],
        )
    )
    return candidates[:k]


@settings(max_examples=40)
@given(
    values=st.lists(
        st.floats(
            min_value=-3.0,
            max_value=3.0,
            allow_nan=False,
            allow_infinity=False,
        ),
        min_size=1,
        max_size=8,
    ),
)
def test_cosine_zero_and_dimension(values: list[float]) -> None:
    dimension = len(values)
    assert cosine_similarity([0.0] * dimension, values) == 0.0
    try:
        euclidean_distance(values, values[:-1])
    except ValueError:
        pass
    else:
        if dimension > 1:
            raise AssertionError("dimension mismatch was not rejected")


def test_exact_parity_update_delete_filter_and_persistence(tmp_path: Path) -> None:
    store = VectorStore(tmp_path, 3)
    rows = [
        ("a", [1.0, 0.0, 0.0], {"group": "x"}),
        ("b", [1.0, 1.0, 0.0], {"group": "x"}),
        ("c", [0.0, 1.0, 0.0], {"group": "y"}),
        ("d", [0.0, 0.0, 0.0], {"group": "y"}),
    ]
    for item_id, vector, metadata in rows:
        store.upsert(item_id, vector, metadata)

    for metric in (DistanceMetric.COSINE, DistanceMetric.EUCLIDEAN):
        for k in (1, 3, 10):
            hits = ExactVectorIndex(store).search([1.0, 0.0, 0.0], k=k, metric=metric)
            reference = _reference(store, [1.0, 0.0, 0.0], k, metric)
            assert [(hit.item_id, hit.score) for hit in hits] == reference

    store.upsert("b", [0.0, 1.0, 0.0], {"group": "x"})
    assert store.get("b") is not None
    assert store.delete("b")
    assert store.get("b") is None
    assert "b" not in [hit.item_id for hit in ExactVectorIndex(store).search([1.0, 0.0, 0.0])]

    filtered = ExactVectorIndex(store).search(
        [1.0, 0.0, 0.0],
        k=5,
        filter_fn=lambda metadata: metadata.get("group") == "y",
    )
    assert {hit.item_id for hit in filtered} == {"c", "d"}

    store.close()
    reopened = VectorStore(tmp_path, 3)
    assert reopened.count() == 3
    assert ExactVectorIndex(reopened).search([1.0, 0.0, 0.0], k=3) == ExactVectorIndex(
        store
    ).search([1.0, 0.0, 0.0], k=3)


def test_validation(tmp_path: Path) -> None:
    store = VectorStore(tmp_path, 2)
    index = ExactVectorIndex(store)
    for invalid in (math.nan, math.inf, -math.inf):
        try:
            store.upsert("bad", [invalid, 1.0])
        except ValueError:
            pass
        else:
            raise AssertionError("non-finite vector was accepted")
    try:
        store.upsert("wrong", [1.0])
    except ValueError:
        pass
    else:
        raise AssertionError("dimension mismatch was accepted")
    for k in (0, -1):
        try:
            index.search([1.0, 1.0], k=k)
        except ValueError:
            pass
        else:
            raise AssertionError("invalid k was accepted")


def test_eva_articles_and_tickets(tmp_path: Path) -> None:
    store = VectorStore(tmp_path, 64)
    with (ROOT / "data/samples/kb_articles.jsonl").open(encoding="utf-8") as stream:
        articles = [line for line in (json_line.strip() for json_line in stream) if line]
    import json

    for line in articles:
        payload = json.loads(line)
        text = " ".join(
            (
                str(payload["title"]),
                str(payload["content"]),
                " ".join(str(tag) for tag in payload["tags"]),
            )
        )
        store.upsert(
            str(payload["article_id"]),
            hashed_bow_vector(text),
            {"category": payload["tags"][0]},
        )

    with (ROOT / "data/samples/tickets.csv").open(encoding="utf-8", newline="") as stream:
        tickets = list(csv.DictReader(stream))
    for ticket in tickets:
        text = " ".join(
            str(ticket.get(name, "")) for name in ("subject", "message", "product", "priority")
        )
        store.upsert(str(ticket["ticket_id"]), hashed_bow_vector(text), {"source": "ticket"})

    ticket = next(row for row in tickets if row["ticket_id"] == "T002701")
    query = hashed_bow_vector(
        " ".join(
            str(ticket.get(name, "")) for name in ("subject", "message", "product", "priority")
        )
    )
    index = ExactVectorIndex(store)
    hits = index.search(query, k=len(tickets))
    assert hits
    self_hits = [hit for hit in hits if hit.item_id == "T002701"]
    assert self_hits
    assert math.isclose(self_hits[0].score, 1.0, rel_tol=1e-6, abs_tol=1e-6)
