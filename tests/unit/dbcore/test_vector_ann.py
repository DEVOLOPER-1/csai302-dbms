"""Unit tests for local embedding pipeline and persistent IVF-Flat ANN index."""

from __future__ import annotations

import math
import random
from pathlib import Path

import pytest

from dbcore.vector import (
    DistanceMetric,
    ExactVectorIndex,
    IVFFlatIndex,
    VectorStore,
    recall_at_k,
)
from ticketdesk.knowledge.embeddings import (
    MODEL_NAME,
    embed_kb_articles,
    embed_tickets,
    load_embeddings,
    save_embeddings,
)

REPO_ROOT = Path(__file__).resolve().parents[3]


def _clustered_vectors(
    n_clusters: int = 8,
    per_cluster: int = 25,
    dim: int = 32,
    seed: int = 302,
) -> list[tuple[str, tuple[float, ...], dict[str, str]]]:
    rng = random.Random(seed)
    items: list[tuple[str, tuple[float, ...], dict[str, str]]] = []
    for c in range(n_clusters):
        center = [rng.uniform(-3.0, 3.0) for _ in range(dim)]
        for i in range(per_cluster):
            vec = tuple(val + rng.gauss(0.0, 0.15) for val in center)
            items.append((f"v-{c:02d}-{i:03d}", vec, {"cluster": f"c{c}"}))
    return items


def test_embedding_pipeline_provenance_and_roundtrip(tmp_path: Path) -> None:
    kb_path = REPO_ROOT / "data" / "samples" / "kb_articles.jsonl"
    kb_batch = embed_kb_articles(kb_path, dimension=64)
    assert kb_batch.model_name == MODEL_NAME
    assert kb_batch.dimension == 64
    assert kb_batch.source_dataset == str(kb_path)
    assert kb_batch.generated_at
    assert kb_batch.inference_ms >= 0.0
    assert len(kb_batch.items) == 160

    first_norm = math.sqrt(sum(v * v for v in kb_batch.items[0].vector))
    assert math.isclose(first_norm, 1.0, rel_tol=1e-5)

    saved_path = tmp_path / "kb_embeddings.json"
    save_embeddings(kb_batch, saved_path)
    reloaded = load_embeddings(saved_path)
    assert reloaded.model_name == kb_batch.model_name
    assert reloaded.dimension == kb_batch.dimension
    assert reloaded.inference_ms == kb_batch.inference_ms
    assert len(reloaded.items) == 160
    assert reloaded.items[0].record_id == kb_batch.items[0].record_id

    tickets_batch = embed_tickets(
        REPO_ROOT / "data" / "samples" / "tickets.csv", dimension=64, limit=50
    )
    assert len(tickets_batch.items) == 50
    assert tickets_batch.items[0].record_id == "T000001"


@pytest.mark.parametrize("metric", [DistanceMetric.COSINE, DistanceMetric.EUCLIDEAN])
def test_ivf_recall_at_10_vs_exact_index(tmp_path: Path, metric: DistanceMetric) -> None:
    dim = 32
    items = _clustered_vectors(n_clusters=8, per_cluster=25, dim=dim, seed=302)
    store = VectorStore(tmp_path / f"vec-{metric.value}", dimension=dim)
    for item_id, vec, meta in items:
        store.upsert(item_id, vec, meta)

    exact = ExactVectorIndex(store)
    ivf = IVFFlatIndex(store, nlist=8, seed=302)
    ivf.build()
    assert ivf.cluster_count == 8

    # Evaluate Recall@10 over 16 queries: tuned nprobe=3 >= 0.85, full nprobe=8 == 1.0.
    queries = [items[i][1] for i in range(0, len(items), 12)][:16]
    recalls_tuned: list[float] = []
    recalls_full: list[float] = []
    for query in queries:
        exact_hits = exact.search(query, k=10, metric=metric)
        tuned_hits = ivf.search(query, k=10, nprobe=3, metric=metric)
        full_hits = ivf.search(query, k=10, nprobe=8, metric=metric)
        recalls_tuned.append(recall_at_k(tuned_hits, exact_hits))
        recalls_full.append(recall_at_k(full_hits, exact_hits))

    mean_tuned = sum(recalls_tuned) / len(recalls_tuned)
    mean_full = sum(recalls_full) / len(recalls_full)
    assert mean_tuned >= 0.85
    assert mean_full == 1.0


def test_ivf_eva_kb_embeddings_search_and_filter(tmp_path: Path) -> None:
    kb_batch = embed_kb_articles(REPO_ROOT / "data" / "samples" / "kb_articles.jsonl", dimension=64)
    store = VectorStore(tmp_path / "kb-vec", dimension=64)
    for item in kb_batch.items:
        store.upsert(item.record_id, item.vector, item.metadata)

    exact = ExactVectorIndex(store)
    ivf = IVFFlatIndex(store, nlist=8, seed=302)
    ivf.build()

    query = kb_batch.items[0].vector
    exact_hits = exact.search(query, k=10, metric=DistanceMetric.COSINE)
    approx_hits = ivf.search(query, k=10, nprobe=4, metric=DistanceMetric.COSINE)
    assert recall_at_k(approx_hits, exact_hits) >= 0.85

    filtered = ivf.search(
        query,
        k=5,
        nprobe=8,
        metric=DistanceMetric.COSINE,
        filter_fn=lambda meta: meta.get("category") == kb_batch.items[0].metadata["category"],
    )
    assert filtered
    assert all(
        hit.metadata.get("category") == kb_batch.items[0].metadata["category"] for hit in filtered
    )


def test_ivf_insert_update_delete_and_restart_persistence(tmp_path: Path) -> None:
    dim = 16
    items = _clustered_vectors(n_clusters=4, per_cluster=15, dim=dim, seed=7)
    vec_dir = tmp_path / "persist-vec"
    store = VectorStore(vec_dir, dimension=dim)
    for item_id, vec, meta in items:
        store.upsert(item_id, vec, meta)

    ivf = IVFFlatIndex(store, nlist=4, seed=7)
    ivf.build()

    # Insert a new vector and verify it is immediately found at rank 1.
    new_vec = tuple(5.0 if i == 0 else 0.0 for i in range(dim))
    ivf.insert("new-item", new_vec, {"tag": "fresh"})
    hits = ivf.search(new_vec, k=1, nprobe=4, metric=DistanceMetric.EUCLIDEAN)
    assert hits[0].item_id == "new-item"

    # Update that vector to a completely different direction and verify it moves.
    moved_vec = tuple(5.0 if i == dim - 1 else 0.0 for i in range(dim))
    ivf.upsert("new-item", moved_vec, {"tag": "moved"})
    moved_hits = ivf.search(moved_vec, k=1, nprobe=4, metric=DistanceMetric.EUCLIDEAN)
    assert moved_hits[0].item_id == "new-item"
    assert moved_hits[0].metadata["tag"] == "moved"

    # Delete it and verify it disappears from search results.
    assert ivf.delete("new-item") is True
    assert ivf.delete("new-item") is False
    after_del = ivf.search(moved_vec, k=10, nprobe=4, metric=DistanceMetric.EUCLIDEAN)
    assert all(hit.item_id != "new-item" for hit in after_del)

    # Restart persistence: reopen VectorStore and IVFFlatIndex without calling build().
    query = items[0][1]
    before_restart = ivf.search(query, k=5, nprobe=2, metric=DistanceMetric.COSINE)

    reopened_store = VectorStore(vec_dir, dimension=dim)
    reopened_ivf = IVFFlatIndex(reopened_store, nlist=4, seed=7)
    assert reopened_ivf.cluster_count == 4
    after_restart = reopened_ivf.search(query, k=5, nprobe=2, metric=DistanceMetric.COSINE)
    assert after_restart == before_restart

    # External mutation to VectorStore (simulating crash recovery) repaired via rebuild_from_store.
    reopened_store.upsert("recovered-item", new_vec, {"tag": "recovered"})
    reopened_ivf.rebuild_from_store()
    rec_hits = reopened_ivf.search(new_vec, k=1, nprobe=4, metric=DistanceMetric.EUCLIDEAN)
    assert rec_hits[0].item_id == "recovered-item"
