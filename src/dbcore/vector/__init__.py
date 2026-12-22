"""Persistent exact top-k vector search baseline."""

from dbcore.vector.ann import IVFFlatIndex, recall_at_k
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
    "IVFFlatIndex",
    "SearchHit",
    "VectorRecord",
    "VectorStore",
    "cosine_similarity",
    "euclidean_distance",
    "recall_at_k",
]
