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
from ticketdesk.datagen import generate_synthetic_batch
from ticketdesk.knowledge import load_kb_directory
from ticketdesk.schema import ALL_SCHEMAS


def test_package_imports_and_versions() -> None:
    assert dbcore.__version__ == "0.1.0"
    assert ticketdesk.__version__ == "0.1.0"
    assert len(ALL_SCHEMAS) == 6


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


def test_synthetic_datagen_determinism_and_kb_loader() -> None:
    batch_a = generate_synthetic_batch(seed=302, ticket_count=20, customer_count=6, agent_count=3)
    batch_b = generate_synthetic_batch(seed=302, ticket_count=20, customer_count=6, agent_count=3)
    assert batch_a.tickets == batch_b.tickets
    assert batch_a.customers == batch_b.customers
    assert len(batch_a.tickets) == 20

    kb_dir = Path(__file__).resolve().parents[2] / "data" / "knowledge_base"
    docs = load_kb_directory(kb_dir)
    assert len(docs) >= 4
    assert all(doc.body_markdown for doc in docs)
