"""Exact top-k vector search over a persistent VectorStore."""

from __future__ import annotations

import heapq
import math
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from enum import StrEnum

from dbcore.types import Value
from dbcore.vector.store import VectorStore


class DistanceMetric(StrEnum):
    COSINE = "cosine"
    EUCLIDEAN = "euclidean"


@dataclass(frozen=True)
class SearchHit:
    item_id: str
    score: float
    metadata: dict[str, Value]


def cosine_similarity(left: Sequence[float], right: Sequence[float]) -> float:
    if len(left) != len(right):
        raise ValueError(f"vector dimension mismatch: got {len(left)} and {len(right)}")
    left_values = tuple(float(value) for value in left)
    right_values = tuple(float(value) for value in right)
    if not all(math.isfinite(value) for value in (*left_values, *right_values)):
        raise ValueError("vector values must be finite")
    left_norm = math.sqrt(math.fsum(value * value for value in left_values))
    right_norm = math.sqrt(math.fsum(value * value for value in right_values))
    if left_norm == 0.0 or right_norm == 0.0:
        return 0.0
    dot = math.fsum(a * b for a, b in zip(left_values, right_values, strict=True))
    return dot / (left_norm * right_norm)


def euclidean_distance(left: Sequence[float], right: Sequence[float]) -> float:
    if len(left) != len(right):
        raise ValueError(f"vector dimension mismatch: got {len(left)} and {len(right)}")
    left_values = tuple(float(value) for value in left)
    right_values = tuple(float(value) for value in right)
    if not all(math.isfinite(value) for value in (*left_values, *right_values)):
        raise ValueError("vector values must be finite")
    squared = math.fsum((a - b) * (a - b) for a, b in zip(left_values, right_values, strict=True))
    return math.sqrt(squared)


@dataclass(frozen=True)
class _HeapCandidate:
    item_id: str
    score: float
    higher_is_better: bool

    def is_better_than(self, other: _HeapCandidate) -> bool:
        if self.score != other.score:
            return self.score > other.score if self.higher_is_better else self.score < other.score
        return self.item_id < other.item_id

    def __lt__(self, other: _HeapCandidate) -> bool:
        # Root is the worst current candidate:
        # - cosine: lowest score, or largest item_id on a tie
        # - euclidean: largest distance, or largest item_id on a tie
        if self.score != other.score:
            if self.higher_is_better:
                return self.score < other.score
            return self.score > other.score
        return self.item_id > other.item_id


class ExactVectorIndex:
    """Exact full-scan top-k search over a VectorStore."""

    def __init__(self, store: VectorStore) -> None:
        self.store = store

    def search(
        self,
        query_vector: Sequence[float],
        *,
        k: int = 5,
        metric: DistanceMetric = DistanceMetric.COSINE,
        filter_fn: Callable[[dict[str, Value]], bool] | None = None,
    ) -> list[SearchHit]:
        if type(k) is not int or k <= 0:
            raise ValueError("k must be a positive integer")
        try:
            metric = DistanceMetric(metric)
        except ValueError as exc:
            raise ValueError(f"unsupported distance metric: {metric}") from exc
        query = tuple(float(value) for value in query_vector)
        if len(query) != self.store.dimension:
            raise ValueError(
                f"vector dimension mismatch: got {len(query)}, expected {self.store.dimension}"
            )
        if not all(math.isfinite(value) for value in query):
            raise ValueError("query vector values must be finite")

        higher_is_better = metric == DistanceMetric.COSINE
        heap: list[_HeapCandidate] = []
        hits: dict[str, SearchHit] = {}
        for record in self.store.iter_vectors():
            if filter_fn is not None and not filter_fn(record.metadata):
                continue
            score = (
                cosine_similarity(query, record.vector)
                if higher_is_better
                else euclidean_distance(query, record.vector)
            )
            candidate = _HeapCandidate(record.item_id, float(score), higher_is_better)
            hits[record.item_id] = SearchHit(record.item_id, float(score), record.metadata)
            if len(heap) < k:
                heapq.heappush(heap, candidate)
            elif candidate.is_better_than(heap[0]):
                heapq.heapreplace(heap, candidate)

        kept = sorted(
            heap,
            key=lambda candidate: (
                -candidate.score if higher_is_better else candidate.score,
                candidate.item_id,
            ),
        )
        return [hits[candidate.item_id] for candidate in kept]
