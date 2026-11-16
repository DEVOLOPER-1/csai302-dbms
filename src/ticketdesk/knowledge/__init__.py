"""Knowledge-base document loader for markdown files in data/knowledge_base/."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class KBDocument:
    """Parsed markdown knowledge-base document ready for object or vector storage."""

    doc_id: str
    title: str
    category: str
    body_markdown: str
    source_path: Path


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


__all__ = ["KBDocument", "load_kb_directory"]
