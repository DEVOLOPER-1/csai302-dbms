"""Knowledge-base document loaders for markdown files and JSONL articles."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class KBDocument:
    """Parsed knowledge-base article ready for object or vector storage."""

    doc_id: str
    title: str
    category: str
    body_markdown: str
    source_path: Path
    tags: tuple[str, ...] = ()


def load_kb_directory(directory: Path) -> list[KBDocument]:
    """Load and parse markdown knowledge-base documents sorted by filename."""
    if not directory.exists():
        return []

    documents: list[KBDocument] = []
    for path in sorted(directory.glob("*.md")):
        if path.name.lower() == "readme.md":
            continue
        text = path.read_text(encoding="utf-8").strip()
        title, category = _extract_header_metadata(path.stem, text)
        documents.append(
            KBDocument(
                doc_id=path.stem,
                title=title,
                category=category,
                body_markdown=text,
                source_path=path,
                tags=(category,),
            )
        )
    return documents


def load_kb_jsonl(jsonl_path: Path) -> list[KBDocument]:
    """Load knowledge-base articles from a JSONL file such as data/samples/kb_articles.jsonl."""
    if not jsonl_path.exists():
        return []

    documents: list[KBDocument] = []
    with jsonl_path.open("r", encoding="utf-8") as handle:
        for line in handle:
            stripped = line.strip()
            if not stripped:
                continue
            payload = json.loads(stripped)
            raw_tags = payload.get("tags") or []
            tags = tuple(str(tag) for tag in raw_tags)
            category = tags[0] if tags else "general"
            doc_id = str(payload.get("article_id") or payload.get("doc_id") or "")
            documents.append(
                KBDocument(
                    doc_id=doc_id,
                    title=str(payload.get("title", "")),
                    category=category,
                    body_markdown=str(payload.get("content", "")),
                    source_path=jsonl_path,
                    tags=tags,
                )
            )
    return documents


def _extract_header_metadata(default_id: str, text: str) -> tuple[str, str]:
    title = default_id
    category = "general"
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("# "):
            title = stripped[2:].strip()
        elif stripped.lower().startswith("category:"):
            category = stripped.split(":", 1)[1].strip().lower()
    return title, category


def hashed_bow_vector(text: str, dimension: int = 64) -> tuple[float, ...]:
    """Create a deterministic hashed bag-of-words and n-gram float vector."""
    if type(dimension) is not int or dimension <= 0:
        raise ValueError("dimension must be a positive integer")
    tokens = re.findall(r"[^\W_]+", text.lower(), flags=re.UNICODE)
    features: list[str] = list(tokens)
    features.extend(f"{tokens[index]}_{tokens[index + 1]}" for index in range(len(tokens) - 1))
    vector = [0.0] * dimension
    for feature in features:
        digest = hashlib.sha256(feature.encode("utf-8")).digest()
        bucket = int.from_bytes(digest[:8], "big") % dimension
        vector[bucket] += 1.0
    norm = sum(value * value for value in vector) ** 0.5
    if norm:
        vector = [value / norm for value in vector]
    return tuple(vector)


hashed_ngram_vector = hashed_bow_vector
make_hashed_vector = hashed_bow_vector


__all__ = [
    "KBDocument",
    "hashed_bow_vector",
    "hashed_ngram_vector",
    "load_kb_directory",
    "load_kb_jsonl",
    "make_hashed_vector",
]
