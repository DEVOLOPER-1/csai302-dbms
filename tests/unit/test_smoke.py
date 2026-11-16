"""Smoke tests verifying package imports, protocol stubs, and EVA dataset loaders."""

from __future__ import annotations

import csv
from pathlib import Path

import dbcore
import ticketdesk
from dbcore.indexing import BPlusTreeIndex, Index, LSMTreeIndex
from dbcore.storage import (
    BufferPool,
    ColumnLayout,
    DiskManager,
    Layout,
    RowLayout,
)
from dbcore.storage.buffer.policies import FIFOPolicy, LRUPolicy, ReplacementPolicy
from ticketdesk.knowledge import load_kb_directory, load_kb_jsonl
from ticketdesk.schema import (
    ALL_SCHEMAS,
    EVA_PROFILE,
    GENERIC_PROFILE,
    TICKET_LABELS_SCHEMA,
    TICKETS_SCHEMA,
)

REPO_ROOT = Path(__file__).resolve().parents[2]


def test_package_imports_and_versions() -> None:
    assert dbcore.__version__ == "0.1.0"
    assert ticketdesk.__version__ == "0.1.0"
    assert len(ALL_SCHEMAS) == 6
    assert GENERIC_PROFILE.categories == EVA_PROFILE.categories


def test_extension_point_protocols_match_stubs(tmp_dbdata_dir: Path) -> None:
    lru = LRUPolicy(capacity=8)
    fifo = FIFOPolicy(capacity=8)
    assert isinstance(lru, ReplacementPolicy)
    assert isinstance(fifo, ReplacementPolicy)

    row = RowLayout()
    col = ColumnLayout()
    assert isinstance(row, Layout)
    assert isinstance(col, Layout)

    disk = DiskManager(tmp_dbdata_dir / "test.db")
    pool = BufferPool(disk, lru, capacity=8)
    bpt = BPlusTreeIndex(pool)
    lsm = LSMTreeIndex(tmp_dbdata_dir / "lsm")
    assert isinstance(bpt, Index)
    assert isinstance(lsm, Index)


def test_kb_loaders_and_sample_datasets() -> None:
    kb_dir = REPO_ROOT / "data" / "knowledge_base"
    md_docs = load_kb_directory(kb_dir)
    assert len(md_docs) >= 4
    assert all(doc.body_markdown for doc in md_docs)

    jsonl_docs = load_kb_jsonl(REPO_ROOT / "data" / "samples" / "kb_articles.jsonl")
    assert len(jsonl_docs) == 160
    assert jsonl_docs[0].doc_id == "A0001"
    assert len(jsonl_docs[0].tags) > 0

    tickets_path = REPO_ROOT / "data" / "samples" / "tickets.csv"
    labeled_path = REPO_ROOT / "data" / "samples" / "tickets_labeled.csv"
    with tickets_path.open("r", encoding="utf-8", newline="") as handle:
        ticket_reader = csv.DictReader(handle)
        assert tuple(ticket_reader.fieldnames or ()) == TICKETS_SCHEMA.column_names()
        assert sum(1 for _ in ticket_reader) == 3000

    with labeled_path.open("r", encoding="utf-8", newline="") as handle:
        labeled_reader = csv.DictReader(handle)
        assert tuple(labeled_reader.fieldnames or ()) == TICKET_LABELS_SCHEMA.column_names()
        assert sum(1 for _ in labeled_reader) == 900
