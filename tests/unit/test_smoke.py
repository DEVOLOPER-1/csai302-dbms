"""Smoke tests verifying package imports, protocol stubs, and sample data loaders."""

from __future__ import annotations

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
from ticketdesk.knowledge import load_kb_directory
from ticketdesk.schema import ALL_SCHEMAS, GENERIC_PROFILE


def test_package_imports_and_versions() -> None:
    assert dbcore.__version__ == "0.1.0"
    assert ticketdesk.__version__ == "0.1.0"
    assert len(ALL_SCHEMAS) == 6
    assert GENERIC_PROFILE.name == "generic"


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


def test_kb_loader() -> None:
    kb_dir = Path(__file__).resolve().parents[2] / "data" / "knowledge_base"
    docs = load_kb_directory(kb_dir)
    assert len(docs) >= 4
    assert all(doc.body_markdown for doc in docs)
