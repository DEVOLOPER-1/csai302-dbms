"""Regression evidence for duplicate runs crossing LSM sparse-index checkpoints."""

from pathlib import Path

import pytest

from dbcore.indexing import LSMTreeIndex
from dbcore.types import PageId, RecordId, SlotId


def mapping(number: int) -> RecordId:
    return RecordId(PageId(number), SlotId(0))


@pytest.mark.parametrize("memtable_limit", [32, 1000])
def test_flushed_duplicate_runs_keep_all_records(tmp_path: Path, memtable_limit: int) -> None:
    index = LSMTreeIndex(tmp_path, memtable_limit=memtable_limit, compaction_threshold=3)
    for group, key in enumerate(["aaa", "middle", "zzz"]):
        for number in range(80):
            index.insert(key, mapping(group * 100 + number))
    index.flush()
    for key, start in [("aaa", 0), ("middle", 100), ("zzz", 200)]:
        expected = [mapping(start + number) for number in range(80)]
        assert index.search(key) == expected
        assert list(index.range_scan(key, key)) == [(key, record) for record in expected]
    assert len(list(index.range_scan(None, "middle"))) == 160
    assert len(list(index.range_scan("middle", None, include_low=False))) == 80
    index.close()
    with LSMTreeIndex(tmp_path) as reopened:
        assert len(reopened.search("middle")) == 80
        assert len(list(reopened.range_scan("middle", "middle"))) == 80


def test_older_duplicate_can_be_deleted_after_flush(tmp_path: Path) -> None:
    with LSMTreeIndex(tmp_path, memtable_limit=1000) as index:
        for number in range(80):
            index.insert("same", mapping(number))
        index.flush()
        assert index.delete("same", mapping(0))
        assert index.search("same") == [mapping(number) for number in range(1, 80)]
        assert index.delete("same")
        assert index.search("same") == []
    with LSMTreeIndex(tmp_path) as reopened:
        assert reopened.search("same") == []
