"""Unit tests for buffer caching and LRU/FIFO replacement policies."""

from __future__ import annotations

from pathlib import Path

import pytest

from dbcore.errors import BufferPoolFullError
from dbcore.storage.buffer.policies import FIFOPolicy, LRUPolicy, ReplacementPolicy
from dbcore.storage.buffer.pool import BufferPool
from dbcore.storage.disk import DiskManager
from dbcore.types import PageId

P0 = PageId(0)
P1 = PageId(1)
P2 = PageId(2)


class FakeDiskManager(DiskManager):
    """Small in-memory disk; does not depend on the unfinished DiskManager."""

    def __init__(self, file_path: Path = Path("unused.db"), page_size: int = 16) -> None:
        self.file_path = file_path
        self.page_size = page_size
        self.pages: dict[PageId, bytes] = {PageId(i): bytes([i]) * page_size for i in range(3)}
        self.next_page_id = 3
        self.reads: list[PageId] = []
        self.writes: list[tuple[PageId, bytes]] = []
        self.allocations = 0
        self.syncs = 0
        self.fail_writes = False

    def read_page(self, page_id: PageId) -> bytes:
        self.reads.append(page_id)
        return self.pages[page_id]

    def write_page(self, page_id: PageId, data: bytes) -> None:
        if self.fail_writes:
            raise OSError("simulated disk write failure")
        self.writes.append((page_id, data))
        self.pages[page_id] = data

    def allocate_page(self) -> PageId:
        page_id = PageId(self.next_page_id)
        self.next_page_id += 1
        self.allocations += 1
        self.pages[page_id] = bytes(self.page_size)
        return page_id

    def sync(self) -> None:
        self.syncs += 1


def test_policies_match_protocol() -> None:
    assert isinstance(LRUPolicy(4), ReplacementPolicy)
    assert isinstance(FIFOPolicy(4), ReplacementPolicy)


def test_policy_behavior_and_size() -> None:
    lru = LRUPolicy(3)
    lru.record_access(P0)
    lru.record_access(P1)
    lru.record_access(P0)
    assert lru.size() == 2
    assert lru.evict() == P1
    lru.pin(P0)
    assert lru.size() == 0
    assert lru.evict() is None
    lru.unpin(P0)
    assert lru.evict() == P0
    lru.record_access(P2)
    lru.remove(P2)
    assert lru.size() == 0

    fifo = FIFOPolicy(3)
    fifo.record_access(P0)
    fifo.record_access(P1)
    fifo.record_access(P0)  # Repeated access must not change FIFO order.
    assert fifo.evict() == P0
    fifo.remove(P1)
    assert fifo.size() == 0


def test_fifo_remembers_admission_across_pin_cycles() -> None:
    fifo = FIFOPolicy(2)
    fifo.pin(P0)  # In BufferPool, pin happens before record_access on a miss.
    fifo.record_access(P0)
    fifo.pin(P1)
    fifo.record_access(P1)
    fifo.unpin(P1)
    fifo.unpin(P0)
    fifo.pin(P0)
    fifo.unpin(P0)
    assert fifo.size() == 2
    assert fifo.evict() == P0  # P0 was admitted first, even if unpinned last.
    assert fifo.evict() == P1
    assert fifo.evict() is None


@pytest.mark.parametrize(
    ("policy_type", "victim"),
    [(LRUPolicy, P1), (FIFOPolicy, P0)],
)
def test_lru_and_fifo_choose_different_victims(
    policy_type: type[LRUPolicy] | type[FIFOPolicy], victim: PageId
) -> None:
    disk = FakeDiskManager()
    pool = BufferPool(disk, policy_type(2), capacity=2)

    for page_id in (P0, P1, P0, P2):
        pool.fetch_page(page_id)
        pool.unpin_page(page_id)

    assert victim not in pool.frames
    assert P2 in pool.frames
    assert pool.cache_hits == 1
    assert pool.cache_misses == 3
    assert pool.evictions == 1
    assert pool.hit_ratio == pytest.approx(0.25)
    assert disk.reads == [P0, P1, P2]


@pytest.mark.parametrize("policy_type", [LRUPolicy, FIFOPolicy])
def test_all_pinned_pages_prevent_eviction(
    policy_type: type[LRUPolicy] | type[FIFOPolicy],
) -> None:
    disk = FakeDiskManager()
    pool = BufferPool(disk, policy_type(2), capacity=2)
    pool.fetch_page(P0)
    pool.fetch_page(P1)

    with pytest.raises(BufferPoolFullError):
        pool.fetch_page(P2)
    assert set(pool.frames) == {P0, P1}
    assert pool.evictions == 0
    assert pool.policy.size() == 0

    pool.unpin_page(P0)
    pool.fetch_page(P2)
    assert P0 not in pool.frames
    assert P1 in pool.frames
    assert pool.evictions == 1


def test_pin_count_and_dirty_flag_are_preserved_until_eviction() -> None:
    disk = FakeDiskManager()
    pool = BufferPool(disk, LRUPolicy(1), capacity=1)

    first_reader = pool.fetch_page(P0)
    second_reader = pool.fetch_page(P0)
    assert first_reader is second_reader
    first_reader[:4] = b"edit"
    pool.unpin_page(P0, is_dirty=True)
    assert pool.frames[P0].pin_count == 1
    assert pool.frames[P0].is_dirty
    assert pool.policy.size() == 0

    pool.unpin_page(P0, is_dirty=False)
    assert pool.frames[P0].is_dirty  # Second reader does not clear the dirty flag.
    assert pool.policy.size() == 1
    with pytest.raises(ValueError, match="already unpinned"):
        pool.unpin_page(P0)

    pool.fetch_page(P1)
    assert disk.pages[P0][:4] == b"edit"
    assert disk.writes == [(P0, bytes(first_reader))]
    assert pool.evictions == 1


def test_dirty_write_failure_keeps_page_cached() -> None:
    disk = FakeDiskManager()
    pool = BufferPool(disk, FIFOPolicy(1), capacity=1)
    page = pool.fetch_page(P0)
    page[0] = 99
    pool.unpin_page(P0, is_dirty=True)

    disk.fail_writes = True
    with pytest.raises(OSError, match="simulated"):
        pool.fetch_page(P1)
    assert P0 in pool.frames
    assert pool.frames[P0].is_dirty
    assert pool.evictions == 0
    assert pool.policy.size() == 1

    disk.fail_writes = False
    pool.fetch_page(P1)
    assert disk.pages[P0][0] == 99
    assert pool.evictions == 1


def test_flush_page_and_flush_all() -> None:
    disk = FakeDiskManager()
    pool = BufferPool(disk, LRUPolicy(2), capacity=2)
    pool.fetch_page(P0)[0] = 10
    pool.unpin_page(P0, is_dirty=True)
    pool.fetch_page(P1)[0] = 20
    pool.unpin_page(P1, is_dirty=True)

    pool.flush_page(P0)
    assert disk.pages[P0][0] == 10
    assert not pool.frames[P0].is_dirty
    assert pool.frames[P1].is_dirty
    assert len(disk.writes) == 1
    pool.flush_all()
    assert disk.pages[P1][0] == 20
    assert not pool.frames[P1].is_dirty
    assert len(disk.writes) == 2  # The clean P0 page is not written again.
    assert disk.syncs == 1


def test_new_page_is_zeroed_pinned_and_dirty() -> None:
    disk = FakeDiskManager(page_size=32)
    pool = BufferPool(disk, LRUPolicy(1), capacity=1)
    page_id, data = pool.new_page()
    assert len(data) == 32
    assert data == bytearray(32)
    assert pool.frames[page_id].pin_count == 1
    assert pool.frames[page_id].is_dirty
    assert pool.cache_hits == pool.cache_misses == 0

    with pytest.raises(BufferPoolFullError):
        pool.new_page()
    assert disk.allocations == 1  # A failed request must not allocate a disk page.

    data[0] = 7
    pool.unpin_page(page_id)  # New pages are dirty even when unpin says False.
    another_page_id, _ = pool.new_page()
    assert another_page_id != page_id
    assert disk.pages[page_id][0] == 7
    assert pool.evictions == 1


def test_empty_pool_ratio_and_bad_capacity() -> None:
    disk = FakeDiskManager()
    pool = BufferPool(disk, LRUPolicy(2))
    assert pool.capacity == 256
    assert pool.hit_ratio == 0.0
    with pytest.raises(ValueError, match="positive"):
        BufferPool(disk, LRUPolicy(0), capacity=0)
