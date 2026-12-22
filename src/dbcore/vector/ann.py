"""Persistent IVF-Flat approximate nearest-neighbor index built over dbcore VectorStore."""

from __future__ import annotations

import heapq
import json
import math
import os
import random
import struct
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from dbcore.storage.objects import ObjectStore
from dbcore.types import ObjectId, Value
from dbcore.vector.exact import (
    DistanceMetric,
    SearchHit,
    cosine_similarity,
    euclidean_distance,
)
from dbcore.vector.store import VectorRecord, VectorStore


@dataclass(frozen=True)
class _Candidate:
    item_id: str
    score: float
    higher_is_better: bool

    def is_better_than(self, other: _Candidate) -> bool:
        if self.score != other.score:
            return self.score > other.score if self.higher_is_better else self.score < other.score
        return self.item_id < other.item_id

    def __lt__(self, other: _Candidate) -> bool:
        if self.score != other.score:
            return self.score < other.score if self.higher_is_better else self.score > other.score
        return self.item_id > other.item_id


def recall_at_k(
    approx_hits: Sequence[SearchHit],
    exact_hits: Sequence[SearchHit],
) -> float:
    """Compute Recall@k comparing approximate hit IDs against exact top-k ground truth."""
    if not exact_hits:
        return 1.0
    exact_ids = {hit.item_id for hit in exact_hits}
    approx_ids = {hit.item_id for hit in approx_hits}
    return len(exact_ids & approx_ids) / len(exact_ids)


def _sq_dist(a: Sequence[float], b: Sequence[float]) -> float:
    return math.fsum((x - y) * (x - y) for x, y in zip(a, b, strict=True))


def _kmeans_cluster(
    vectors: list[tuple[float, ...]],
    nlist: int,
    *,
    seed: int,
    max_iters: int,
) -> tuple[list[tuple[float, ...]], list[int]]:
    """Run deterministic k-means++ initialization and Lloyd iterations."""
    if not vectors:
        return [], []
    k = min(nlist, len(vectors))
    dim = len(vectors[0])
    rng = random.Random(seed)

    # Deterministic k-means++ seeding.
    centroids: list[tuple[float, ...]] = [vectors[rng.randrange(len(vectors))]]
    while len(centroids) < k:
        dists = [min(_sq_dist(vec, c) for c in centroids) for vec in vectors]
        total = math.fsum(dists)
        if total <= 0.0:
            centroids.append(vectors[len(centroids) % len(vectors)])
            continue
        threshold = rng.random() * total
        acc = 0.0
        chosen = len(vectors) - 1
        for idx, d in enumerate(dists):
            acc += d
            if acc >= threshold:
                chosen = idx
                break
        centroids.append(vectors[chosen])

    assignments = [0] * len(vectors)
    for _ in range(max_iters):
        changed = False
        for i, vec in enumerate(vectors):
            best_c = min(range(k), key=lambda c: _sq_dist(vec, centroids[c]))
            if assignments[i] != best_c:
                assignments[i] = best_c
                changed = True

        sums = [[0.0] * dim for _ in range(k)]
        counts = [0] * k
        for vec, cid in zip(vectors, assignments, strict=True):
            counts[cid] += 1
            acc_vec = sums[cid]
            for d_idx, val in enumerate(vec):
                acc_vec[d_idx] += val

        for cid in range(k):
            if counts[cid] > 0:
                inv = 1.0 / counts[cid]
                centroids[cid] = tuple(val * inv for val in sums[cid])
        if not changed:
            break

    return centroids, assignments


class IVFFlatIndex:
    """Persistent IVF-Flat ANN index stored in dbcore ObjectStore over VectorStore."""

    def __init__(
        self,
        store: VectorStore,
        index_dir: Path | None = None,
        *,
        nlist: int = 16,
        seed: int = 302,
        max_iters: int = 15,
    ) -> None:
        if type(nlist) is not int or nlist <= 0:
            raise ValueError("nlist must be a positive integer")
        if type(max_iters) is not int or max_iters <= 0:
            raise ValueError("max_iters must be a positive integer")

        self.store = store
        self.index_dir = Path(index_dir) if index_dir is not None else store.data_dir / "ivf-index"
        self.index_dir.mkdir(parents=True, exist_ok=True)
        self.nlist = nlist
        self.seed = seed
        self.max_iters = max_iters

        self._manifest_path = self.index_dir / "ivf_manifest.json"
        self._objects = ObjectStore(self.index_dir / "object-store")
        self._centroids: list[tuple[float, ...]] = []
        self._postings: list[list[str]] = []
        self._item_cluster: dict[str, int] = {}
        self._centroids_oid: ObjectId | None = None
        self._postings_oid: ObjectId | None = None
        self._load()

    @property
    def cluster_count(self) -> int:
        """Number of active centroids in the built IVF index."""
        return len(self._centroids)

    def build(self) -> None:
        """Cluster all vectors in VectorStore into inverted posting lists and persist."""
        records = list(self.store.iter_vectors())
        if not records:
            self._centroids = []
            self._postings = []
            self._item_cluster = {}
            self._persist()
            return

        vectors = [rec.vector for rec in records]
        centroids, assignments = _kmeans_cluster(
            vectors,
            self.nlist,
            seed=self.seed,
            max_iters=self.max_iters,
        )
        postings: list[list[str]] = [[] for _ in range(len(centroids))]
        item_cluster: dict[str, int] = {}
        for rec, cid in zip(records, assignments, strict=True):
            postings[cid].append(rec.item_id)
            item_cluster[rec.item_id] = cid

        self._centroids = centroids
        self._postings = postings
        self._item_cluster = item_cluster
        self._persist()

    def rebuild_from_store(self) -> None:
        """Rebuild IVF clusters from durable VectorStore state after recovery."""
        self.build()

    def upsert(
        self,
        item_id: str,
        vector: Sequence[float],
        metadata: Mapping[str, Value] | None = None,
    ) -> VectorRecord:
        """Persist vector in VectorStore and update its inverted posting list."""
        record = self.store.upsert(item_id, vector, metadata)
        if not self._centroids:
            self._centroids = [record.vector]
            self._postings = [[record.item_id]]
            self._item_cluster = {record.item_id: 0}
        else:
            old_cid = self._item_cluster.get(record.item_id)
            new_cid = self._nearest_centroid(record.vector)
            if old_cid is not None and old_cid != new_cid:
                self._postings[old_cid] = [
                    existing for existing in self._postings[old_cid] if existing != record.item_id
                ]
            if record.item_id not in self._postings[new_cid]:
                self._postings[new_cid].append(record.item_id)
            self._item_cluster[record.item_id] = new_cid
        self._persist()
        return record

    def insert(
        self,
        item_id: str,
        vector: Sequence[float],
        metadata: Mapping[str, Value] | None = None,
    ) -> VectorRecord:
        """Insert or update a vector in both VectorStore and IVF postings."""
        return self.upsert(item_id, vector, metadata)

    def delete(self, item_id: str) -> bool:
        """Delete a vector from VectorStore and remove it from its posting list."""
        deleted = self.store.delete(item_id)
        old_cid = self._item_cluster.pop(item_id, None)
        if old_cid is not None and 0 <= old_cid < len(self._postings):
            self._postings[old_cid] = [
                existing for existing in self._postings[old_cid] if existing != item_id
            ]
            self._persist()
        return deleted

    def search(
        self,
        query_vector: Sequence[float],
        *,
        k: int = 5,
        nprobe: int = 4,
        metric: DistanceMetric = DistanceMetric.COSINE,
        filter_fn: Callable[[dict[str, Value]], bool] | None = None,
    ) -> list[SearchHit]:
        """Search the top nprobe nearest centroids and return approximate top-k hits."""
        if type(k) is not int or k <= 0:
            raise ValueError("k must be a positive integer")
        if type(nprobe) is not int or nprobe <= 0:
            raise ValueError("nprobe must be a positive integer")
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
        if not self._centroids:
            return []

        higher_is_better = metric == DistanceMetric.COSINE
        scored_centroids = [
            (
                cosine_similarity(query, centroid)
                if higher_is_better
                else euclidean_distance(query, centroid),
                cid,
            )
            for cid, centroid in enumerate(self._centroids)
        ]
        scored_centroids.sort(key=lambda pair: (-pair[0] if higher_is_better else pair[0], pair[1]))
        probed = [cid for _, cid in scored_centroids[: min(nprobe, len(self._centroids))]]

        heap: list[_Candidate] = []
        hits: dict[str, SearchHit] = {}
        for cid in probed:
            for item_id in self._postings[cid]:
                record = self.store.get(item_id)
                if record is None:
                    continue
                if filter_fn is not None and not filter_fn(record.metadata):
                    continue
                score = (
                    cosine_similarity(query, record.vector)
                    if higher_is_better
                    else euclidean_distance(query, record.vector)
                )
                candidate = _Candidate(record.item_id, float(score), higher_is_better)
                hits[record.item_id] = SearchHit(record.item_id, float(score), record.metadata)
                if len(heap) < k:
                    heapq.heappush(heap, candidate)
                elif candidate.is_better_than(heap[0]):
                    heapq.heapreplace(heap, candidate)

        kept = sorted(
            heap,
            key=lambda c: (-c.score if higher_is_better else c.score, c.item_id),
        )
        return [hits[c.item_id] for c in kept]

    def _nearest_centroid(self, vector: Sequence[float]) -> int:
        return min(range(len(self._centroids)), key=lambda c: _sq_dist(vector, self._centroids[c]))

    def _persist(self) -> None:
        dim = self.store.dimension
        flat: list[float] = []
        for centroid in self._centroids:
            flat.extend(centroid)
        centroid_bytes = struct.pack(f"<II{len(flat)}f", len(self._centroids), dim, *flat)
        postings_bytes = json.dumps(self._postings, separators=(",", ":")).encode("utf-8")

        new_c_oid = self._objects.put(centroid_bytes, content_type="application/x-dbcore-ivf-c")
        new_p_oid = self._objects.put(postings_bytes, content_type="application/x-dbcore-ivf-p")

        manifest = {
            "dimension": dim,
            "nlist": self.nlist,
            "seed": self.seed,
            "centroids_object_id": str(new_c_oid),
            "postings_object_id": str(new_p_oid),
        }
        data = (json.dumps(manifest, sort_keys=True) + "\n").encode("utf-8")
        tmp = self._manifest_path.with_name(f".{self._manifest_path.name}.{uuid.uuid4().hex}.tmp")
        try:
            with tmp.open("wb") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            tmp.replace(self._manifest_path)
        except BaseException:
            self._objects.delete(new_c_oid)
            self._objects.delete(new_p_oid)
            tmp.unlink(missing_ok=True)
            raise

        old_c, old_p = self._centroids_oid, self._postings_oid
        self._centroids_oid, self._postings_oid = new_c_oid, new_p_oid
        if old_c is not None and old_c != new_c_oid:
            self._objects.delete(old_c)
        if old_p is not None and old_p != new_p_oid:
            self._objects.delete(old_p)

    def _load(self) -> None:
        if not self._manifest_path.exists():
            return
        doc = json.loads(self._manifest_path.read_text(encoding="utf-8"))
        if int(doc["dimension"]) != self.store.dimension:
            raise ValueError(
                f"IVF manifest dimension mismatch: {doc['dimension']} != {self.store.dimension}"
            )
        c_oid = ObjectId(str(doc["centroids_object_id"]))
        p_oid = ObjectId(str(doc["postings_object_id"]))
        raw_c = self._objects.get(c_oid)
        raw_p = self._objects.get(p_oid)

        count, dim = struct.unpack_from("<II", raw_c, 0)
        values = struct.unpack_from(f"<{count * dim}f", raw_c, 8)
        self._centroids = [tuple(values[i * dim : (i + 1) * dim]) for i in range(count)]
        raw_postings = json.loads(raw_p.decode("utf-8"))
        self._postings = [[str(item) for item in bucket] for bucket in raw_postings]
        self._item_cluster = {
            item_id: cid for cid, bucket in enumerate(self._postings) for item_id in bucket
        }
        self._centroids_oid = c_oid
        self._postings_oid = p_oid


__all__ = ["IVFFlatIndex", "recall_at_k"]
