"""Persistent exact top-k vector search baseline."""

from dbcore.vector.exact import (
    DistanceMetric,
    ExactVectorIndex,
    SearchHit,
    cosine_similarity,
    euclidean_distance,
)
from dbcore.vector.store import VectorRecord, VectorStore

__all__ = [
    "DistanceMetric",
    "ExactVectorIndex",
    "SearchHit",
    "VectorRecord",
    "VectorStore",
    "cosine_similarity",
    "euclidean_distance",
]
