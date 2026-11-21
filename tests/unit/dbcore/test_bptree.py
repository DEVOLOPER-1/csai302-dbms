"""B+ Tree unit, real M1 persistence, and generated operation-sequence tests."""

from __future__ import annotations

import csv
import json
import random
import subprocess
import sys
import tempfile
from collections.abc import Generator
from contextlib import contextmanager
from itertools import islice
from operator import le, lt
from pathlib import Path
from unittest.mock import patch

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from dbcore.errors import BufferPoolFullError, IndexKeyError, PageCorruptedError
from dbcore.indexing import Index
from dbcore.indexing.bptree import BPlusTreeIndex
from dbcore.indexing.bptree.node import Key, Node
from dbcore.storage.buffer import BufferPool
from dbcore.storage.buffer.policies import FIFOPolicy, LRUPolicy
from dbcore.storage.disk import DiskManager
from dbcore.types import PageId, RecordId, SlotId, Value

ROOT = Path(__file__).resolve().parents[3]


def rid(number: int) -> RecordId:
    return RecordId(PageId(number // 10), SlotId(number % 10))


@contextmanager
def opened(
    folder: Path,
    *,
    order: int = 4,
    capacity: int = 3,
    page_size: int = 4096,
    policy: type[LRUPolicy] | type[FIFOPolicy] = LRUPolicy,
) -> Generator[tuple[BPlusTreeIndex, BufferPool]]:
    disk = DiskManager(folder / "tree.db", page_size=page_size)
    pool = BufferPool(disk, policy(capacity), capacity=capacity)
    try:
        yield BPlusTreeIndex(pool, order=order), pool
        pool.flush_all()
    finally:
        disk.close()


def unpinned(pool: BufferPool) -> None:
    assert all(frame.pin_count == 0 for frame in pool.frames.values())
    assert len(pool.frames) <= pool.capacity


def structure(tree: BPlusTreeIndex, *, occupancy: bool = True) -> None:
    """Independently check routing ranges, leaf depth, sibling links, and page ownership."""
    visited: set[PageId] = set()
    leaves: list[PageId] = []
    depths: set[int] = set()

    def walk(page: PageId, depth: int) -> list[Key]:
        assert page not in visited
        visited.add(page)
        node = tree._node(page)
        assert len(node.keys) <= tree.order
        assert len(node.encode()) <= tree.page_size
        assert node.keys == sorted(node.keys)
        if occupancy and page != tree.root_page_id:
            minimum = (tree.order + 1) // 2 if node.is_leaf else tree.order // 2
            assert len(node.keys) >= minimum
        if node.is_leaf:
            leaves.append(page)
            depths.add(depth)
            for head in node.overflow:
                for extra_page, _ in tree._chain(head):
                    assert extra_page not in visited
                    visited.add(extra_page)
            return list(node.keys)
        assert len(node.children) == len(node.keys) + 1
        child_keys = [walk(child, depth + 1) for child in node.children]
        for index, separator in enumerate(node.keys):
            assert child_keys[index] and child_keys[index + 1]
            assert lt(max(child_keys[index]), separator)
            assert le(separator, min(child_keys[index + 1]))
        return [key for keys in child_keys for key in keys]

    walk(tree.root_page_id, 1)
    assert depths == {tree.tree_height}
    for index, page in enumerate(leaves):
        expected_next = leaves[index + 1] if index + 1 < len(leaves) else None
        assert tree._node(page).next_leaf == expected_next
    assert tree.meta_page_id not in visited
    free = tree._free_head
    while free is not None:
        from dbcore.indexing.bptree.node import FREE, header

        assert free not in visited and free != tree.meta_page_id
        visited.add(free)
        kind, free, _ = header(tree._read(free))
        assert kind == FREE
    assert len(visited) + 1 == tree.buffer_pool.disk_manager.num_pages
    unpinned(tree.buffer_pool)


@pytest.mark.parametrize("ordering", ["ascending", "descending", "shuffled"])
@pytest.mark.parametrize("order", [4, 8])
def test_multilevel_splits(tmp_path: Path, ordering: str, order: int) -> None:
    keys = list(range(1100))
    if ordering == "descending":
        keys.reverse()
    elif ordering == "shuffled":
        random.Random(302).shuffle(keys)
    with opened(tmp_path, order=order) as (tree, pool):
        assert isinstance(tree, Index)
        for key in keys:
            tree.insert(key, rid(key))
        assert tree.tree_height > 2
        assert [tree.search(key) for key in range(1100)] == [[rid(key)] for key in range(1100)]
        assert list(tree.range_scan()) == [(key, rid(key)) for key in range(1100)]
        assert tree.search(-1) == []
        assert pool.evictions > 0
        structure(tree)


@pytest.mark.parametrize("policy", [LRUPolicy, FIFOPolicy])
def test_one_frame_buffer_and_early_generator_close(
    tmp_path: Path, policy: type[LRUPolicy]
) -> None:
    with opened(tmp_path, capacity=1, policy=policy) as (tree, pool):
        for key in range(200):
            tree.insert(key, rid(key))
        scan = tree.range_scan()
        assert isinstance(scan, Generator)
        assert next(scan) == (0, rid(0))
        unpinned(pool)
        scan.close()
        unpinned(pool)
        for key in range(200):
            assert tree.delete(key)
        assert tree.tree_height == 1
        assert list(tree.range_scan()) == []
        structure(tree)


def test_duplicate_keys_overflow_pages_and_idempotence(tmp_path: Path) -> None:
    with opened(tmp_path) as (tree, pool):
        for number in reversed(range(700)):
            tree.insert("high", rid(number))
        pages = pool.disk_manager.num_pages
        tree.insert("high", rid(350))
        assert pool.disk_manager.num_pages == pages
        assert tree.search("high") == [rid(number) for number in range(700)]
        assert list(tree.range_scan("high", "high")) == [("high", rid(n)) for n in range(700)]
        assert tree.delete("high", rid(350))
        assert not tree.delete("high", rid(350))
        assert len(tree.search("high")) == 699
        assert tree.delete("high")
        assert tree.search("high") == []
        assert not tree.delete("high")
        tree.insert("low", rid(1))
        assert pool.disk_manager.num_pages == pages
        structure(tree)


@pytest.mark.parametrize("include_low", [False, True])
@pytest.mark.parametrize("include_high", [False, True])
def test_range_boundaries(tmp_path: Path, include_low: bool, include_high: bool) -> None:
    with opened(tmp_path) as (tree, _):
        for key in range(20):
            tree.insert(key, rid(key))
        for low, high in [(None, None), (None, 5), (5, None), (5, 15), (5, 5), (15, 5), (-5, 30)]:
            expected = [
                (key, rid(key))
                for key in range(20)
                if (low is None or key > low or (include_low and key == low))
                and (high is None or key < high or (include_high and key == high))
            ]
            assert (
                list(tree.range_scan(low, high, include_low=include_low, include_high=include_high))
                == expected
            )


@pytest.mark.parametrize("ordering", ["ascending", "descending", "shuffled"])
def test_delete_rebalances_shrinks_root_and_reuses_pages(tmp_path: Path, ordering: str) -> None:
    keys = list(range(400))
    if ordering == "descending":
        keys.reverse()
    elif ordering == "shuffled":
        random.Random(7).shuffle(keys)
    with opened(tmp_path) as (tree, pool):
        for key in range(400):
            tree.insert(key, rid(key))
        pages = pool.disk_manager.num_pages
        live = set(range(400))
        for index, key in enumerate(keys):
            assert tree.delete(key, rid(key))
            live.remove(key)
            if index % 17 == 0:
                assert list(tree.range_scan()) == [(item, rid(item)) for item in sorted(live)]
                structure(tree)
        assert tree.tree_height == 1
        assert tree._node(tree.root_page_id) == Node(True)
        for key in range(400):
            tree.insert(key, rid(key))
        assert pool.disk_manager.num_pages == pages
        structure(tree)


def test_eva_restart_durability_and_persisted_order(tmp_path: Path) -> None:
    with (ROOT / "data/samples/tickets.csv").open(encoding="utf-8", newline="") as file:
        keys = [row["ticket_id"] for row in islice(csv.DictReader(file), 500)]
    with opened(tmp_path, order=8) as (tree, pool):
        for number, key in enumerate(keys):
            tree.insert(key, rid(number))
        for number in range(350):
            tree.insert(keys[0], rid(number + 1000))
        pool.flush_all()
        root, height = tree.root_page_id, tree.tree_height
    with opened(tmp_path, order=64) as (tree, pool):
        assert tree.order == 8 and tree.root_page_id == root and tree.tree_height == height
        for number, key in enumerate(keys):
            expected = (
                [rid(0)] + [rid(n + 1000) for n in range(350)] if number == 0 else [rid(number)]
            )
            assert tree.search(key) == expected
        for key in keys[::3]:
            assert tree.delete(key)
        structure(tree)
        pool.flush_all()
    with opened(tmp_path) as (tree, _):
        for number, key in enumerate(keys):
            assert tree.search(key) == ([] if number % 3 == 0 else [rid(number)])
        expected_scan = [(key, rid(number)) for number, key in enumerate(keys) if number % 3]
        assert list(tree.range_scan()) == sorted(expected_scan)
        structure(tree)


def test_actual_fresh_process_reopens_tree(tmp_path: Path) -> None:
    with opened(tmp_path) as (tree, _):
        for key in range(300):
            tree.insert(key, rid(key))
        for key in range(0, 300, 2):
            tree.delete(key)
    code = """
import sys
from operator import le, lt
from pathlib import Path
from dbcore.storage.disk import DiskManager
from dbcore.storage.buffer import BufferPool
from dbcore.storage.buffer.policies import LRUPolicy
from dbcore.indexing.bptree import BPlusTreeIndex
from dbcore.types import RecordId, PageId, SlotId
with DiskManager(Path(sys.argv[1])) as disk:
    pool = BufferPool(disk, LRUPolicy(2), capacity=2)
    tree = BPlusTreeIndex(pool)
    assert [key for key, _ in tree.range_scan()] == list(range(1, 300, 2))
    for key in range(1, 300, 2):
        assert tree.search(key) == [RecordId(PageId(key // 10), SlotId(key % 10))]
    print('fresh process verified 150 mappings')
"""
    result = subprocess.run(
        [sys.executable, "-c", code, str(tmp_path / "tree.db")],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "verified 150 mappings" in result.stdout


def test_metadata_does_not_overwrite_existing_pages_and_separate_indexes(tmp_path: Path) -> None:
    with DiskManager(tmp_path / "shared.db") as disk:
        page = disk.allocate_page()
        marker = b"table page".ljust(disk.page_size, b"\0")
        disk.write_page(page, marker)
        pool = BufferPool(disk, LRUPolicy(2), capacity=2)
        first = BPlusTreeIndex(pool, meta_path=tmp_path / "first.meta", order=4)
        second = BPlusTreeIndex(pool, meta_path=tmp_path / "second.meta", order=8)
        for key in range(100):
            first.insert(key, rid(key))
            second.insert(f"T{key:04}", rid(1000 + key))
        pool.flush_all()
        assert disk.read_page(page) == marker
    with DiskManager(tmp_path / "shared.db") as disk:
        pool = BufferPool(disk, LRUPolicy(2), capacity=2)
        first = BPlusTreeIndex(pool, meta_path=tmp_path / "first.meta")
        second = BPlusTreeIndex(pool, meta_path=tmp_path / "second.meta")
        assert first.search(42) == [rid(42)]
        assert second.search("T0042") == [rid(1042)]
        assert disk.read_page(PageId(0)) == marker
        unpinned(pool)


@pytest.mark.parametrize(
    "keys",
    [
        [-100, -1, 0, 1.5, 100, float("inf")],
        ["أ", "تذكرة", "طلب", "🧾", ""],
        [b"\x00", b"\xff", b"", b"raw\x80"],
        [True, False],
        [-(1 << 100), 0, 1 << 100],
    ],
)
def test_key_types_and_restart(tmp_path: Path, keys: list[Value]) -> None:
    with opened(tmp_path) as (tree, _):
        for number, key in enumerate(keys):
            tree.insert(key, rid(number))
        assert list(tree.range_scan()) == sorted(zip(keys, map(rid, range(len(keys))), strict=True))
    with opened(tmp_path) as (tree, _):
        for number, key in enumerate(keys):
            assert tree.search(key) == [rid(number)]


def test_numeric_equality_and_distinct_bool_family(tmp_path: Path) -> None:
    with opened(tmp_path) as (tree, _):
        tree.insert(1, rid(1))
        tree.insert(1.0, rid(2))
        assert tree.search(1.0) == [rid(1), rid(2)]
        with pytest.raises(IndexKeyError):
            tree.insert(True, rid(3))
        assert tree.delete(1.0, rid(1))
        assert tree.search(1) == [rid(2)]


@pytest.mark.parametrize("bad_key", [None, float("nan"), [], {"bad": 1}])
def test_invalid_keys_do_not_change_tree(tmp_path: Path, bad_key: Value) -> None:
    with opened(tmp_path) as (tree, pool):
        tree.insert(4, rid(4))
        for action in [
            lambda: tree.insert(bad_key, rid(0)),
            lambda: tree.search(bad_key),
            lambda: tree.delete(bad_key),
        ]:
            with pytest.raises(IndexKeyError):
                action()
        assert list(tree.range_scan()) == [(4, rid(4))]
        unpinned(pool)


def test_invalid_families_ranges_and_large_keys(tmp_path: Path) -> None:
    with opened(tmp_path) as (tree, pool):
        with pytest.raises(IndexKeyError):
            list(tree.range_scan(1, "incomparable"))
        with pytest.raises(IndexKeyError):
            tree.insert("x" * tree.page_size, rid(0))
        assert tree._family is None
        tree.insert("text", rid(1))
        for action in [
            lambda: tree.search(4),
            lambda: tree.delete(4),
            lambda: tree.insert(4, rid(4)),
            lambda: list(tree.range_scan(4)),
        ]:
            with pytest.raises(IndexKeyError):
                action()
        assert tree.search("text") == [rid(1)]
        unpinned(pool)


@pytest.mark.parametrize("bad_order", [0, 1, 2, -1, True, 3.5])
def test_invalid_order(tmp_path: Path, bad_order: int) -> None:
    with DiskManager(tmp_path / "invalid.db") as disk:
        pool = BufferPool(disk, LRUPolicy(1), capacity=1)
        with pytest.raises(ValueError):
            BPlusTreeIndex(pool, order=bad_order)
        assert disk.num_pages == 0


def test_byte_size_splits_and_variable_length_delete(tmp_path: Path) -> None:
    # Large nominal order forces byte capacity, rather than key count, to split nodes.
    keys = [f"{n:04}-" + "x" * (n % 5 * 20) for n in range(180)]
    with opened(tmp_path, order=64, page_size=512) as (tree, pool):
        random.Random(7).shuffle(keys)
        for number, key in enumerate(keys):
            tree.insert(key, rid(number))
        assert tree.tree_height > 2
        structure(tree, occupancy=False)
        for number, key in enumerate(keys):
            assert tree.search(key) == [rid(number)]
        live = dict(zip(keys, map(rid, range(len(keys))), strict=True))
        random.Random(42).shuffle(keys)
        for key in keys:
            assert tree.delete(key)
            del live[key]
            assert list(tree.range_scan()) == sorted(live.items())
            structure(tree, occupancy=False)
        assert tree.tree_height == 1
        unpinned(pool)


def test_pin_released_when_decode_raises(tmp_path: Path) -> None:
    with opened(tmp_path) as (tree, pool):
        tree.insert(1, rid(1))
        with (
            patch.object(Node, "decode", side_effect=PageCorruptedError("bad node")),
            pytest.raises(PageCorruptedError),
        ):
            tree.search(1)
        unpinned(pool)


def test_pinned_buffer_is_reported_without_leaking_pins(tmp_path: Path) -> None:
    with opened(tmp_path, capacity=1) as (tree, pool):
        frame = pool.fetch_page(tree.meta_page_id)
        assert len(frame) == pool.disk_manager.page_size
        try:
            with pytest.raises(BufferPoolFullError):
                tree.search(1)
        finally:
            pool.unpin_page(tree.meta_page_id)
        unpinned(pool)
        assert tree.search(1) == []


def test_invalid_rid_and_corrupt_metadata(tmp_path: Path) -> None:
    with opened(tmp_path) as (tree, pool):
        with pytest.raises(IndexKeyError):
            tree.insert(1, RecordId(PageId(-1), SlotId(0)))
        with pytest.raises(IndexKeyError):
            tree.insert(1, RecordId(PageId(0), SlotId(1 << 64)))
        unpinned(pool)
    locator = tmp_path / "tree.db.bptree.meta"
    locator.write_text(json.dumps({"format": "bad", "metadata_page": 0}))
    with DiskManager(tmp_path / "tree.db") as disk:
        pool = BufferPool(disk, LRUPolicy(1), capacity=1)
        with pytest.raises(PageCorruptedError):
            BPlusTreeIndex(pool)
        unpinned(pool)


operation = st.tuples(
    st.sampled_from(["insert", "delete_one", "delete_key", "search", "range"]),
    st.integers(-20, 20),
    st.integers(0, 9),
    st.integers(-25, 25),
    st.integers(-25, 25),
    st.booleans(),
    st.booleans(),
)


@settings(max_examples=100, deadline=None)
@given(operations=st.lists(operation, min_size=1, max_size=80))
def test_hypothesis_operations_match_reference(operations: list[tuple]) -> None:
    for family in ["int", "str"]:
        with tempfile.TemporaryDirectory() as directory:
            reference: dict = {}
            with opened(Path(directory)) as (tree, pool):

                def convert(number: int, key_family: str = family) -> int | str:
                    return number if key_family == "int" else f"key{number + 30:03}"

                for action, key_num, rid_num, low_num, high_num, inc_low, inc_high in operations:
                    key, record = convert(key_num), rid(rid_num)
                    if action == "insert":
                        tree.insert(key, record)
                        reference.setdefault(key, set()).add(record)
                    elif action == "delete_one":
                        expected = record in reference.get(key, set())
                        assert tree.delete(key, record) == expected
                        if expected:
                            reference[key].remove(record)
                            if not reference[key]:
                                del reference[key]
                    elif action == "delete_key":
                        expected = key in reference
                        assert tree.delete(key) == expected
                        reference.pop(key, None)
                    elif action == "search":
                        assert set(tree.search(key)) == reference.get(key, set())
                    else:
                        low, high = convert(low_num), convert(high_num)
                        expected_pairs = [
                            (k, r)
                            for k in sorted(reference)
                            if (k > low or (inc_low and k == low))
                            and (k < high or (inc_high and k == high))
                            for r in sorted(reference[k], key=lambda r: (r.page_id, r.slot_id))
                        ]
                        assert (
                            list(
                                tree.range_scan(
                                    low, high, include_low=inc_low, include_high=inc_high
                                )
                            )
                            == expected_pairs
                        )
                    expected_all = [
                        (k, r)
                        for k in sorted(reference)
                        for r in sorted(reference[k], key=lambda r: (r.page_id, r.slot_id))
                    ]
                    assert list(tree.range_scan()) == expected_all
                    structure(tree)
                pool.flush_all()
            with opened(Path(directory)) as (tree, _):
                assert list(tree.range_scan()) == expected_all
                structure(tree)


def test_minimum_page_size_and_exact_key_size_limit(tmp_path: Path) -> None:
    for size in (64, 116, 127):
        with DiskManager(tmp_path / f"small{size}.db", page_size=size) as disk:
            pool = BufferPool(disk, LRUPolicy(1), capacity=1)
            with pytest.raises(ValueError, match="128"):
                BPlusTreeIndex(pool)
            assert disk.num_pages == 0
    with opened(tmp_path, page_size=128) as (tree, pool):
        key = "x" * (tree.max_key_bytes - 5)
        tree.insert(key, rid(1))
        assert tree.search(key) == [rid(1)]
        with pytest.raises(IndexKeyError):
            tree.insert(key + "x", rid(2))
        assert list(tree.range_scan()) == [(key, rid(1))]
        unpinned(pool)
