"""Disclosed local text embedding pipeline isolating inference time from vector search."""

from __future__ import annotations

import csv
import hashlib
import json
import math
import re
import time
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from dbcore.types import Value
from ticketdesk.knowledge import load_kb_jsonl

MODEL_NAME = "hashed-ngram-tfidf-v1"
_TOKEN_RE = re.compile(r"[\w]+", re.UNICODE)


@dataclass(frozen=True)
class EmbeddedItem:
    """Single embedded record paired with source identifier and metadata."""

    record_id: str
    vector: tuple[float, ...]
    metadata: dict[str, Value]


@dataclass(frozen=True)
class EmbeddingBatch:
    """Embedding output bundle with provenance metadata and isolated inference timing."""

    model_name: str
    dimension: int
    source_dataset: str
    generated_at: str
    inference_ms: float
    items: tuple[EmbeddedItem, ...]


def _extract_features(text: str) -> list[str]:
    lowered = text.lower()
    words = _TOKEN_RE.findall(lowered)
    features: list[str] = []
    for word in words:
        features.append(f"w:{word}")
        if len(word) >= 3:
            for i in range(len(word) - 2):
                features.append(f"c3:{word[i : i + 3]}")
    for i in range(len(words) - 1):
        features.append(f"bi:{words[i]}_{words[i + 1]}")
    return features


def _hash_feature(feature: str, dimension: int) -> tuple[int, float]:
    digest = hashlib.blake2b(feature.encode("utf-8"), digest_size=8).digest()
    bucket = int.from_bytes(digest[:4], "little") % dimension
    sign = 1.0 if (digest[4] & 1) == 0 else -1.0
    return bucket, sign


def embed_texts(
    records: Sequence[tuple[str, str, Mapping[str, Value]]],
    *,
    dimension: int = 64,
    source_dataset: str = "in-memory",
) -> EmbeddingBatch:
    """Embed (record_id, text, metadata) tuples into L2-normalized float32-safe vectors."""
    if type(dimension) is not int or dimension <= 0:
        raise ValueError("dimension must be a positive integer")

    start = time.perf_counter()
    doc_features = [_extract_features(text) for _, text, _ in records]
    doc_freq: Counter[str] = Counter()
    for feats in doc_features:
        doc_freq.update(set(feats))

    total_docs = max(1, len(records))
    embedded: list[EmbeddedItem] = []

    for (record_id, _, metadata), feats in zip(records, doc_features, strict=True):
        vec = [0.0] * dimension
        counts = Counter(feats)
        for feat, tf in counts.items():
            idf = math.log((total_docs + 1.0) / (doc_freq[feat] + 1.0)) + 1.0
            weight = (1.0 + math.log(tf)) * idf
            bucket, sign = _hash_feature(feat, dimension)
            vec[bucket] += sign * weight

        norm = math.sqrt(math.fsum(v * v for v in vec))
        if norm > 0.0:
            vec = [v / norm for v in vec]
        embedded.append(
            EmbeddedItem(
                record_id=record_id,
                vector=tuple(vec),
                metadata=dict(metadata),
            )
        )

    elapsed_ms = round((time.perf_counter() - start) * 1000.0, 4)
    return EmbeddingBatch(
        model_name=MODEL_NAME,
        dimension=dimension,
        source_dataset=source_dataset,
        generated_at=datetime.now(UTC).isoformat(),
        inference_ms=elapsed_ms,
        items=tuple(embedded),
    )


def embed_kb_articles(jsonl_path: Path, *, dimension: int = 64) -> EmbeddingBatch:
    """Generate embeddings for knowledge-base articles in a JSONL file."""
    docs = load_kb_jsonl(jsonl_path)
    inputs: list[tuple[str, str, dict[str, Value]]] = []
    for doc in docs:
        text = f"{doc.title} {' '.join(doc.tags)} {doc.body_markdown}"
        inputs.append(
            (
                doc.doc_id,
                text,
                {
                    "title": doc.title,
                    "category": doc.category,
                    "tags": ",".join(doc.tags),
                },
            )
        )
    return embed_texts(inputs, dimension=dimension, source_dataset=str(jsonl_path))


def embed_tickets(
    csv_path: Path,
    *,
    dimension: int = 64,
    limit: int | None = None,
) -> EmbeddingBatch:
    """Generate embeddings for EVA support tickets in a CSV file."""
    inputs: list[tuple[str, str, dict[str, Value]]] = []
    with csv_path.open("r", encoding="utf-8", newline="") as handle:
        for idx, row in enumerate(csv.DictReader(handle)):
            if limit is not None and idx >= limit:
                break
            text = f"{row['subject']} {row['message']} {row['product']}"
            inputs.append(
                (
                    row["ticket_id"],
                    text,
                    {
                        "channel": row["channel"],
                        "language": row["language"],
                        "product": row["product"],
                        "priority": row["priority"],
                    },
                )
            )
    return embed_texts(inputs, dimension=dimension, source_dataset=str(csv_path))


def save_embeddings(batch: EmbeddingBatch, output_path: Path) -> None:
    """Persist an EmbeddingBatch and its provenance header to JSON."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "model_name": batch.model_name,
        "dimension": batch.dimension,
        "source_dataset": batch.source_dataset,
        "generated_at": batch.generated_at,
        "inference_ms": batch.inference_ms,
        "items": [
            {
                "record_id": item.record_id,
                "vector": list(item.vector),
                "metadata": dict(item.metadata),
            }
            for item in batch.items
        ],
    }
    output_path.write_text(json.dumps(payload, separators=(",", ":")) + "\n", encoding="utf-8")


def load_embeddings(input_path: Path) -> EmbeddingBatch:
    """Load a previously saved EmbeddingBatch from JSON."""
    raw = json.loads(input_path.read_text(encoding="utf-8"))
    items = tuple(
        EmbeddedItem(
            record_id=str(entry["record_id"]),
            vector=tuple(float(v) for v in entry["vector"]),
            metadata=dict(entry.get("metadata") or {}),
        )
        for entry in raw["items"]
    )
    return EmbeddingBatch(
        model_name=str(raw["model_name"]),
        dimension=int(raw["dimension"]),
        source_dataset=str(raw["source_dataset"]),
        generated_at=str(raw["generated_at"]),
        inference_ms=float(raw["inference_ms"]),
        items=items,
    )


__all__ = [
    "MODEL_NAME",
    "EmbeddedItem",
    "EmbeddingBatch",
    "embed_kb_articles",
    "embed_texts",
    "embed_tickets",
    "load_embeddings",
    "save_embeddings",
]
