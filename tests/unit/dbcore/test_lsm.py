"""Unit, compaction, durability, and Hypothesis property tests for LSMTreeIndex."""

from __future__ import annotations

import csv
import tempfile
from collections import defaultdict
from pathlib import Path

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from hypothesis.stateful import Bundle, RuleBasedStateMachine, invariant, rule

from dbcore.errors import IndexKeyError
from dbcore.indexing import Index, LSMTreeIndex
from dbcore.types import PageId, RecordId, SlotId

REPO_ROOT = Path(__file__).resolve().parents[3]


def _rid(page: int, slot: int) -> RecordId:
    return RecordId(page_id=PageId(page), slot_id=SlotId(slot))


def test_lsm_matches_index_protocol(tmp_path: Path) -> None:
    index = LSMTreeIndex(tmp_path / "lsm")
    assert isinstance(index, Index)
    index.close()


def test_memtable_flush_and_multi_sstable_reads(tmp_path: Path) -> None:
    index = LSMTreeIndex(tmp_path / "lsm", memtable_limit=16, compaction_threshold=100)
    expected: dict[str, list[RecordId]] = {}

    with (REPO_ROOT / "data" / "samples" / "tickets.csv").open(
        "r", encoding="utf-8", newline=""
    ) as handle:
        reader = csv.DictReader(handle)
        for i, row in enumerate(reader):
            if i >= 220:
                break
            tid = row["ticket_id"]
            rid = _rid(i // 20, i % 20)
            index.insert(tid, rid)
            expected[tid] = [rid]

    assert index.sstable_count >= 10
    for tid, rids in expected.items():
        assert index.search(tid) == rids

    scanned = list(index.range_scan())
    assert scanned == sorted(
        ((tid, rids[0]) for tid, rids in expected.items()), key=lambda item: item[0]
    )
    index.close()


def test_duplicate_keys_and_partial_vs_full_delete(tmp_path: Path) -> None:
    index = LSMTreeIndex(tmp_path / "lsm", memtable_limit=4, compaction_threshold=20)
    r1 = _rid(1, 0)
    r2 = _rid(1, 1)
    r3 = _rid(2, 0)

    index.insert("high", r1)
    index.insert("high", r2)
    index.insert("high", r2)
    index.insert("high", r3)
    assert index.search("high") == [r1, r2, r3]

    assert index.delete("high", r2) is True
    assert index.delete("high", r2) is False
    assert index.search("high") == [r1, r3]

    assert index.delete("high") is True
    assert index.delete("high") is False
    assert index.search("high") == []
    index.close()


def test_tombstones_across_sstables_and_reinsertion(tmp_path: Path) -> None:
    index = LSMTreeIndex(tmp_path / "lsm", memtable_limit=2, compaction_threshold=20)
    old_rid = _rid(0, 1)
    new_rid = _rid(9, 4)

    index.insert("K10", old_rid)
    index.insert("K20", _rid(0, 2))
    assert index.sstable_count == 1

    assert index.delete("K10") is True
    assert index.search("K10") == []
    index.flush()
    assert index.search("K10") == []

    index.insert("K10", new_rid)
    assert index.search("K10") == [new_rid]
    assert list(index.range_scan("K10", "K20")) == [("K10", new_rid), ("K20", _rid(0, 2))]
    index.close()


def test_range_scan_bounds_and_sparse_blocks(tmp_path: Path) -> None:
    index = LSMTreeIndex(tmp_path / "lsm", memtable_limit=50, compaction_threshold=20)
    for key in range(0, 250, 2):
        index.insert(key, _rid(key, 0))
    index.flush()

    assert [k for k, _ in index.range_scan(10, 16)] == [10, 12, 14, 16]
    assert [k for k, _ in index.range_scan(10, 16, include_low=False)] == [12, 14, 16]
    assert [k for k, _ in index.range_scan(10, 16, include_high=False)] == [10, 12, 14]
    assert [k for k, _ in index.range_scan(10, 16, include_low=False, include_high=False)] == [
        12,
        14,
    ]
    assert [k for k, _ in index.range_scan(low=244)] == [244, 246, 248]
    assert [k for k, _ in index.range_scan(high=4)] == [0, 2, 4]
    assert list(index.range_scan(50, 10)) == []
    assert list(index.range_scan(10, 10, include_low=False)) == []
    assert index.search(13) == []
    assert index.search(248) == [_rid(248, 0)]
    index.close()


def test_compaction_shrinks_footprint_and_drops_tombstones(tmp_path: Path) -> None:
    index = LSMTreeIndex(tmp_path / "lsm", memtable_limit=16, compaction_threshold=50)
    for key in range(120):
        index.insert(key, _rid(key // 10, key % 10))
    index.flush()

    for key in range(96):
        assert index.delete(key) is True
    index.flush()

    assert index.sstable_count > 1
    size_before = index.disk_size_bytes()

    index.compact()
    assert index.sstable_count == 1
    assert index.disk_size_bytes() < size_before

    for key in range(96):
        assert index.search(key) == []
    for key in range(96, 120):
        assert index.search(key) == [_rid(key // 10, key % 10)]

    for key in range(96, 120):
        assert index.delete(key) is True
    index.flush()
    index.compact()
    assert index.sstable_count == 0
    assert list(index.range_scan()) == []
    index.close()


def test_restart_durability_sstables_and_wal(tmp_path: Path) -> None:
    lsm_dir = tmp_path / "lsm"
    index = LSMTreeIndex(lsm_dir, memtable_limit=10, compaction_threshold=10)

    for key in range(25):
        index.insert(key, _rid(key, 1))
    assert index.sstable_count == 2

    # Leave live inserts and a tombstone in the active MemTable + WAL only.
    assert index.delete(3) is True
    assert index.delete(22) is True
    index.insert(25, _rid(25, 1))
    index.insert(26, _rid(26, 1))
    index.close()

    reopened = LSMTreeIndex(lsm_dir, memtable_limit=10, compaction_threshold=10)
    assert reopened.search(3) == []
    assert reopened.search(22) == []
    assert reopened.search(25) == [_rid(25, 1)]
    assert reopened.search(26) == [_rid(26, 1)]

    expected_keys = [k for k in range(27) if k not in (3, 22)]
    assert [k for k, _ in reopened.range_scan()] == expected_keys

    reopened.insert(27, _rid(27, 1))
    assert reopened.search(27) == [_rid(27, 1)]
    reopened.close()


def test_key_types_and_validation_errors(tmp_path: Path) -> None:
    empty = LSMTreeIndex(tmp_path / "empty")
    assert empty.search("missing") == []
    assert list(empty.range_scan("a", "z")) == []
    assert empty.delete("missing") is False
    with pytest.raises(IndexKeyError):
        empty.insert(None, _rid(0, 0))
    with pytest.raises(IndexKeyError):
        empty.insert(float("nan"), _rid(0, 0))
    with pytest.raises(IndexKeyError):
        empty.delete(None)
    with pytest.raises(IndexKeyError):
        empty.range_scan(1, "z")
    empty.close()

    bytes_idx = LSMTreeIndex(tmp_path / "bytes", memtable_limit=2)
    bytes_idx.insert(b"\x00\x01", _rid(0, 0))
    bytes_idx.insert(b"\x00\xff", _rid(0, 1))
    bytes_idx.flush()
    assert bytes_idx.search(b"\x00\xff") == [_rid(0, 1)]
    with pytest.raises(IndexKeyError):
        bytes_idx.insert("text", _rid(1, 0))
    with pytest.raises(IndexKeyError):
        bytes_idx.search(123)
    bytes_idx.close()

    num_idx = LSMTreeIndex(tmp_path / "num", memtable_limit=2)
    num_idx.insert(1, _rid(0, 0))
    num_idx.insert(2.5, _rid(0, 1))
    num_idx.flush()
    assert num_idx.search(2.5) == [_rid(0, 1)]
    with pytest.raises(IndexKeyError):
        num_idx.insert(True, _rid(1, 0))
    num_idx.close()


class LSMStateMachine(RuleBasedStateMachine):
    """Stateful property test verifying LSMTreeIndex matches a sorted Python dict."""

    def __init__(self) -> None:
        super().__init__()
        self._tmpdir = tempfile.TemporaryDirectory()
        self.data_dir = Path(self._tmpdir.name) / "lsm"
        self.index = LSMTreeIndex(self.data_dir, memtable_limit=5, compaction_threshold=3)
        self.ref: dict[int, set[RecordId]] = defaultdict(set)

    keys = Bundle("keys")

    def teardown(self) -> None:
        self.index.close()
        self._tmpdir.cleanup()

    @rule(
        target=keys,
        key=st.integers(min_value=-50, max_value=50),
        page=st.integers(min_value=0, max_value=5),
        slot=st.integers(min_value=0, max_value=3),
    )
    def insert_pair(self, key: int, page: int, slot: int) -> int:
        rid = _rid(page, slot)
        self.index.insert(key, rid)
        self.ref[key].add(rid)
        return key

    @rule(
        key=keys,
        page=st.integers(min_value=0, max_value=5),
        slot=st.integers(min_value=0, max_value=3),
    )
    def delete_pair(self, key: int, page: int, slot: int) -> None:
        rid = _rid(page, slot)
        expected = rid in self.ref.get(key, set())
        assert self.index.delete(key, rid) is expected
        if expected:
            self.ref[key].discard(rid)
            if not self.ref[key]:
                del self.ref[key]

    @rule(key=keys)
    def delete_whole_key(self, key: int) -> None:
        expected = bool(self.ref.get(key))
        assert self.index.delete(key) is expected
        self.ref.pop(key, None)

    @rule(key=st.integers(min_value=-55, max_value=55))
    def check_search(self, key: int) -> None:
        expected = sorted(
            self.ref.get(key, set()),
            key=lambda rid: (int(rid.page_id), int(rid.slot_id)),
        )
        assert self.index.search(key) == expected

    @rule(
        low=st.one_of(st.none(), st.integers(min_value=-60, max_value=60)),
        high=st.one_of(st.none(), st.integers(min_value=-60, max_value=60)),
        include_low=st.booleans(),
        include_high=st.booleans(),
    )
    def check_range_scan(
        self,
        low: int | None,
        high: int | None,
        include_low: bool,
        include_high: bool,
    ) -> None:
        actual = list(
            self.index.range_scan(
                low,
                high,
                include_low=include_low,
                include_high=include_high,
            )
        )
        expected: list[tuple[int, RecordId]] = []
        for k in sorted(self.ref):
            if low is not None and (k < low or (k == low and not include_low)):
                continue
            if high is not None and (k > high or (k == high and not include_high)):
                continue
            rids = sorted(
                self.ref[k],
                key=lambda rid: (int(rid.page_id), int(rid.slot_id)),
            )
            for rid in rids:
                expected.append((k, rid))
        assert actual == expected

    @rule()
    def flush_index(self) -> None:
        self.index.flush()

    @rule()
    def compact_index(self) -> None:
        self.index.compact()

    @rule()
    def reopen_index(self) -> None:
        self.index.close()
        self.index = LSMTreeIndex(self.data_dir, memtable_limit=5, compaction_threshold=3)

    @invariant()
    def full_scan_matches_reference(self) -> None:
        actual = list(self.index.range_scan())
        expected = [
            (k, rid)
            for k in sorted(self.ref)
            for rid in sorted(
                self.ref[k],
                key=lambda rid: (int(rid.page_id), int(rid.slot_id)),
            )
        ]
        assert actual == expected


TestLSMStateful = LSMStateMachine.TestCase
TestLSMStateful.settings = settings(max_examples=100, stateful_step_count=40, deadline=None)


@st.composite
def _text_ops(draw: st.DrawFn) -> list[tuple[str, str, RecordId | None]]:
    ops: list[tuple[str, str, RecordId | None]] = []
    n = draw(st.integers(min_value=1, max_value=40))
    for _ in range(n):
        kind = draw(st.sampled_from(["insert", "insert", "delete_pair", "delete_key"]))
        key = draw(st.text(alphabet="abcd0123", min_size=1, max_size=4))
        rid = (
            _rid(draw(st.integers(0, 2)), draw(st.integers(0, 2))) if kind != "delete_key" else None
        )
        ops.append((kind, key, rid))
    return ops


@given(ops=_text_ops())
@settings(max_examples=100, deadline=None)
def test_lsm_text_operations_match_reference(
    ops: list[tuple[str, str, RecordId | None]],
) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        index = LSMTreeIndex(Path(tmp) / "lsm", memtable_limit=4, compaction_threshold=3)
        ref: dict[str, set[RecordId]] = defaultdict(set)
        for kind, key, rid in ops:
            if kind == "insert" and rid is not None:
                index.insert(key, rid)
                ref[key].add(rid)
            elif kind == "delete_pair" and rid is not None:
                expected = rid in ref.get(key, set())
                assert index.delete(key, rid) is expected
                ref[key].discard(rid)
                if not ref[key]:
                    del ref[key]
            elif kind == "delete_key":
                expected = bool(ref.get(key))
                assert index.delete(key) is expected
                ref.pop(key, None)

        expected_scan = [
            (k, r)
            for k in sorted(ref)
            for r in sorted(ref[k], key=lambda item: (int(item.page_id), int(item.slot_id)))
        ]
        assert list(index.range_scan()) == expected_scan
        index.close()
