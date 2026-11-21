"""Persistent page-backed B+ Tree with linked leaves and overflow posting pages."""

from __future__ import annotations

import json
import os
import tempfile
from collections.abc import Iterator
from pathlib import Path

from dbcore.errors import BufferPoolFullError, IndexKeyError, PageCorruptedError, StorageError
from dbcore.indexing.bptree.node import (
    FREE,
    HEADER,
    MAGIC,
    POINTER,
    RID,
    U32,
    Key,
    Node,
    compare,
    decode_postings,
    encode_key,
    encode_postings,
    header,
    key_family,
    position,
)
from dbcore.storage.buffer.pool import BufferPool
from dbcore.types import PageId, RecordId, Value

META_MAGIC = b"BPTMETA1"


class BPlusTreeIndex:
    """A single-writer index using M1 pages, with one metadata locator per tree.

    ``meta_path`` names a small locator file containing only the metadata page ID.
    The default is ``<disk-file>.bptree.meta``. Separate locators allow independent
    indexes in one disk file. Reopening restores the persisted order and root.
    Call ``buffer_pool.flush_all()`` before closing the disk manager. This class
    does not provide M4 transactions or crash recovery during an interrupted write.
    """

    def __init__(
        self, buffer_pool: BufferPool, *, order: int = 64, meta_path: Path | None = None
    ) -> None:
        if type(order) is not int or order < 3:
            raise ValueError("order must be an integer >= 3 (maximum keys per node)")
        self.buffer_pool = buffer_pool
        self.page_size = buffer_pool.disk_manager.page_size
        # Three worst-case leaf entries must fit, ensuring byte-based splits can
        # always leave nonempty siblings and promote an internal separator.
        self.max_key_bytes = (self.page_size - HEADER.size) // 3 - RID.size - POINTER.size
        if self.page_size < 128 or self.max_key_bytes < 9:
            raise ValueError("B+ Tree pages must be at least 128 bytes")
        self.meta_path = (
            Path(meta_path)
            if meta_path is not None
            else Path(str(buffer_pool.disk_manager.file_path) + ".bptree.meta")
        )
        self.order = order
        self.root_page_id = PageId(0)
        self.tree_height = 1
        self._family: str | None = None
        self._free_head: PageId | None = None
        if self.meta_path.exists():
            self._open()
        else:
            self.meta_page_id = self._new_raw()
            self.root_page_id = self._new_node(Node(True))
            self._save_metadata()
            self._write_locator()

    def _read(self, page_id: PageId) -> bytes:
        try:
            frame = self.buffer_pool.fetch_page(page_id)
        except BufferPoolFullError:
            raise
        except StorageError as exc:
            raise PageCorruptedError(f"Invalid B+ Tree page reference: {page_id}") from exc
        try:
            return bytes(frame)
        finally:
            self.buffer_pool.unpin_page(page_id)

    def _write(self, page_id: PageId, data: bytes) -> None:
        if len(data) > self.page_size:
            raise StorageError("B+ Tree page exceeds the configured page size")
        frame = self.buffer_pool.fetch_page(page_id)
        dirty = False
        try:
            frame[:] = data.ljust(self.page_size, b"\0")
            dirty = True
        finally:
            self.buffer_pool.unpin_page(page_id, is_dirty=dirty)

    def _new_raw(self) -> PageId:
        if self._free_head is not None:
            page_id = self._free_head
            kind, next_page, _ = header(self._read(page_id))
            if kind != FREE:
                raise PageCorruptedError("Invalid B+ Tree free-list page")
            self._free_head = next_page
            return page_id
        page_id, _ = self.buffer_pool.new_page()
        try:
            return page_id
        finally:
            self.buffer_pool.unpin_page(page_id, is_dirty=True)

    def _free(self, page_id: PageId) -> None:
        self._write(
            page_id, HEADER.pack(MAGIC, FREE, -1 if self._free_head is None else self._free_head, 0)
        )
        self._free_head = page_id

    def _node(self, page_id: PageId) -> Node:
        return Node.decode(self._read(page_id))

    def _new_node(self, node: Node) -> PageId:
        data = node.encode()
        if len(data) > self.page_size:
            raise StorageError("New B+ Tree node does not fit on one page")
        page_id = self._new_raw()
        self._write(page_id, data)
        return page_id

    def _write_locator(self) -> None:
        self.meta_path.parent.mkdir(parents=True, exist_ok=True)
        temp_name: str | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w", encoding="utf-8", dir=self.meta_path.parent, delete=False
            ) as file:
                temp_name = file.name
                json.dump({"format": "bptree-v1", "metadata_page": self.meta_page_id}, file)
                file.flush()
                os.fsync(file.fileno())
            os.replace(temp_name, self.meta_path)
        finally:
            if temp_name is not None:
                Path(temp_name).unlink(missing_ok=True)

    def _save_metadata(self) -> None:
        raw = json.dumps(
            {
                "root": self.root_page_id,
                "order": self.order,
                "height": self.tree_height,
                "family": self._family,
                "free": self._free_head,
            },
            separators=(",", ":"),
        ).encode("ascii")
        self._write(self.meta_page_id, META_MAGIC + U32.pack(len(raw)) + raw)

    def _open(self) -> None:
        try:
            locator = json.loads(self.meta_path.read_text(encoding="utf-8"))
            if locator["format"] != "bptree-v1" or type(locator["metadata_page"]) is not int:
                raise ValueError("invalid locator")
            self.meta_page_id = PageId(locator["metadata_page"])
            raw = self._read(self.meta_page_id)
            if raw[:8] != META_MAGIC:
                raise ValueError("invalid metadata magic")
            size = U32.unpack_from(raw, 8)[0]
            if size > len(raw) - 12:
                raise ValueError("invalid metadata size")
            meta = json.loads(raw[12 : 12 + size])
            if any(type(meta[name]) is not int for name in ("root", "order", "height")):
                raise ValueError("invalid metadata integers")
            if meta["root"] < 0 or meta["order"] < 3 or meta["height"] < 1:
                raise ValueError("invalid metadata values")
            if meta["family"] not in (None, "num", "str", "bytes", "bool"):
                raise ValueError("invalid key family")
            if meta["free"] is not None and (type(meta["free"]) is not int or meta["free"] < 0):
                raise ValueError("invalid free-list pointer")
            self.root_page_id = PageId(meta["root"])
            self.order = meta["order"]
            self.tree_height = meta["height"]
            self._family = meta["family"]
            self._free_head = None if meta["free"] is None else PageId(meta["free"])
            self._node(self.root_page_id)
        except (OSError, ValueError, KeyError, TypeError, OverflowError) as exc:
            raise PageCorruptedError("Cannot reopen B+ Tree metadata") from exc

    def _key(self, key: Value, *, expected: str | None = None) -> Key:
        family = key_family(key)
        if (self._family is not None and family != self._family) or (
            expected is not None and family != expected
        ):
            raise IndexKeyError("Key is incompatible with the index comparison family")
        assert key is not None
        if len(encode_key(key)) > self.max_key_bytes:
            raise IndexKeyError(
                f"Encoded key exceeds {self.max_key_bytes} bytes for this page size"
            )
        return key

    @staticmethod
    def _validate_rid(record_id: RecordId) -> None:
        if not isinstance(record_id, RecordId) or any(
            type(value) is not int or not 0 <= value < (1 << 64)
            for value in (record_id.page_id, record_id.slot_id)
        ):
            raise IndexKeyError("RecordId fields must be unsigned 64-bit integers")

    def _descend(self, key: Key | None) -> tuple[PageId, Node, list[tuple[PageId, int]]]:
        page_id = self.root_page_id
        path: list[tuple[PageId, int]] = []
        while True:
            node = self._node(page_id)
            if node.is_leaf:
                return page_id, node, path
            index = 0 if key is None else position(node.keys, key, right=True)
            path.append((page_id, index))
            page_id = node.children[index]

    def _chain(self, head: PageId | None) -> Iterator[tuple[PageId, list[RecordId]]]:
        seen: set[PageId] = set()
        while head is not None:
            if head in seen:
                raise PageCorruptedError("Cycle in B+ Tree posting list")
            seen.add(head)
            records, next_page = decode_postings(self._read(head))
            yield head, records
            head = next_page

    def _records(self, leaf: Node, index: int) -> list[RecordId]:
        records = [leaf.values[index]]
        for _, extra in self._chain(leaf.overflow[index]):
            records.extend(extra)
        return sorted(records, key=lambda rid: (rid.page_id, rid.slot_id))

    def _free_chain(self, head: PageId | None) -> None:
        # Read a page's successor before turning that page into a free-list entry.
        for page_id, _ in self._chain(head):
            self._free(page_id)

    def _set_records(self, leaf: Node, index: int, records: list[RecordId]) -> None:
        self._free_chain(leaf.overflow[index])
        leaf.values[index] = records[0]
        head: PageId | None = None
        capacity = (self.page_size - HEADER.size) // RID.size
        extra = records[1:]
        for end in range(len(extra), 0, -capacity):
            page_id = self._new_raw()
            self._write(page_id, encode_postings(extra[max(0, end - capacity) : end], head))
            head = page_id
        leaf.overflow[index] = head

    def _fits(self, node: Node) -> bool:
        return len(node.keys) <= self.order and len(node.encode()) <= self.page_size

    def _minimum_count(self, node: Node) -> int:
        return (self.order + 1) // 2 if node.is_leaf else self.order // 2

    def _save_or_split(self, page_id: PageId, node: Node) -> tuple[Key, PageId] | None:
        if self._fits(node):
            self._write(page_id, node.encode())
            return None
        candidates: list[tuple[tuple[int, int, int], Node, Key, Node]] = []
        for cut in range(1, len(node.keys) if node.is_leaf else len(node.keys) - 1):
            if node.is_leaf:
                left = Node(
                    True, node.keys[:cut], values=node.values[:cut], overflow=node.overflow[:cut]
                )
                right = Node(
                    True,
                    node.keys[cut:],
                    values=node.values[cut:],
                    overflow=node.overflow[cut:],
                    next_leaf=node.next_leaf,
                )
                separator = right.keys[0]
            else:
                left = Node(False, node.keys[:cut], children=node.children[: cut + 1])
                right = Node(False, node.keys[cut + 1 :], children=node.children[cut + 1 :])
                separator = node.keys[cut]
            if self._fits(left) and self._fits(right):
                deficit = max(0, self._minimum_count(left) - len(left.keys)) + max(
                    0, self._minimum_count(right) - len(right.keys)
                )
                score = (
                    deficit,
                    max(len(left.encode()), len(right.encode())),
                    abs(len(left.keys) - len(right.keys)),
                )
                candidates.append((score, left, separator, right))
        if not candidates:
            raise StorageError("Cannot split B+ Tree node within page limits")
        _, left, separator, right = min(candidates, key=lambda candidate: candidate[0])
        right_page = self._new_node(right)
        if node.is_leaf:
            left.next_leaf = right_page
        self._write(page_id, left.encode())
        return separator, right_page

    def _grow_root(self, split: tuple[Key, PageId]) -> None:
        separator, right = split
        self.root_page_id = self._new_node(
            Node(False, [separator], children=[self.root_page_id, right])
        )
        self.tree_height += 1

    def insert(self, key: Value, record_id: RecordId) -> None:
        """Insert a unique (key, RecordId) mapping; duplicate pairs are idempotent."""
        key = self._key(key)
        self._validate_rid(record_id)
        page_id, leaf, path = self._descend(key)
        index = position(leaf.keys, key)
        if index < len(leaf.keys) and compare(leaf.keys[index], key) == 0:
            records = self._records(leaf, index)
            if record_id in records:
                return
            records.append(record_id)
            records.sort(key=lambda rid: (rid.page_id, rid.slot_id))
            self._set_records(leaf, index, records)
        else:
            leaf.keys.insert(index, key)
            leaf.values.insert(index, record_id)
            leaf.overflow.insert(index, None)
        split = self._save_or_split(page_id, leaf)
        for parent_id, child_index in reversed(path):
            if split is None:
                break
            separator, right = split
            parent = self._node(parent_id)
            parent.keys.insert(child_index, separator)
            parent.children.insert(child_index + 1, right)
            split = self._save_or_split(parent_id, parent)
        if split is not None:
            self._grow_root(split)
        self._family = key_family(key)
        self._save_metadata()

    def search(self, key: Value) -> list[RecordId]:
        key = self._key(key)
        _, leaf, _ = self._descend(key)
        index = position(leaf.keys, key)
        if index == len(leaf.keys) or compare(leaf.keys[index], key) != 0:
            return []
        return self._records(leaf, index)

    def range_scan(
        self,
        low: Value | None = None,
        high: Value | None = None,
        *,
        include_low: bool = True,
        include_high: bool = True,
    ) -> Iterator[tuple[Value, RecordId]]:
        """Yield sorted keys and physical RecordIds; no page remains pinned at a yield."""
        low_key = None if low is None else self._key(low)
        high_key = (
            None
            if high is None
            else self._key(high, expected=key_family(low_key) if low_key is not None else None)
        )
        if low_key is not None and high_key is not None and compare(low_key, high_key) > 0:
            return
        page_id, leaf, _ = self._descend(low_key)
        seen: set[PageId] = set()
        while True:
            if page_id in seen:
                raise PageCorruptedError("Cycle in B+ Tree leaf chain")
            seen.add(page_id)
            for index, key in enumerate(leaf.keys):
                if low_key is not None:
                    comparison = compare(key, low_key)
                    if comparison < 0 or (comparison == 0 and not include_low):
                        continue
                if high_key is not None:
                    comparison = compare(key, high_key)
                    if comparison > 0 or (comparison == 0 and not include_high):
                        return
                for rid in self._records(leaf, index):
                    yield key, rid
            if leaf.next_leaf is None:
                return
            page_id = leaf.next_leaf
            leaf = self._node(page_id)
            if not leaf.is_leaf:
                raise PageCorruptedError("Leaf sibling is not a leaf")

    def _refresh(self, parent: Node) -> None:
        parent.keys = []
        for child in parent.children[1:]:
            node = self._node(child)
            while not node.is_leaf:
                node = self._node(node.children[0])
            if not node.keys:
                raise PageCorruptedError("Empty non-root subtree")
            parent.keys.append(node.keys[0])

    def _rebalance_child(self, parent: Node, index: int) -> None:
        child_id = parent.children[index]
        child = self._node(child_id)
        if len(child.keys) >= self._minimum_count(child) or len(parent.children) == 1:
            return
        for sibling_index in (index - 1, index + 1):
            if not 0 <= sibling_index < len(parent.children):
                continue
            sibling_id = parent.children[sibling_index]
            sibling = self._node(sibling_id)
            if len(sibling.keys) <= self._minimum_count(sibling):
                continue
            # Decode independent copies so a failed byte-size check leaves pages unchanged.
            donor, receiver = Node.decode(sibling.encode()), Node.decode(child.encode())
            if child.is_leaf:
                take = -1 if sibling_index < index else 0
                at = 0 if sibling_index < index else len(receiver.keys)
                receiver.keys.insert(at, donor.keys.pop(take))
                receiver.values.insert(at, donor.values.pop(take))
                receiver.overflow.insert(at, donor.overflow.pop(take))
            elif sibling_index < index:
                receiver.keys.insert(0, parent.keys[index - 1])
                receiver.children.insert(0, donor.children.pop())
                donor.keys.pop()
            else:
                receiver.keys.append(parent.keys[index])
                receiver.children.append(donor.children.pop(0))
                donor.keys.pop(0)
            if self._fits(receiver):
                self._write(child_id, receiver.encode())
                self._write(sibling_id, donor.encode())
                return
        for left_index in (index - 1, index):
            if not 0 <= left_index < len(parent.children) - 1:
                continue
            left_id, right_id = parent.children[left_index : left_index + 2]
            left, right = self._node(left_id), self._node(right_id)
            if left.is_leaf:
                merged = Node(
                    True,
                    left.keys + right.keys,
                    values=left.values + right.values,
                    overflow=left.overflow + right.overflow,
                    next_leaf=right.next_leaf,
                )
            else:
                merged = Node(
                    False,
                    left.keys + [parent.keys[left_index]] + right.keys,
                    children=left.children + right.children,
                )
            if self._fits(merged):
                self._write(left_id, merged.encode())
                self._free(right_id)
                del parent.children[left_index + 1]
                del parent.keys[left_index]
                return
        # Variable-length keys can fill a page before the count-based minimum.
        # Retain a valid underfull node when neither borrow nor merge fits in bytes.

    def delete(self, key: Value, record_id: RecordId | None = None) -> bool:
        """Remove one mapping or a complete key, borrowing/merging and shrinking the root."""
        key = self._key(key)
        if record_id is not None:
            self._validate_rid(record_id)
        page_id, leaf, path = self._descend(key)
        index = position(leaf.keys, key)
        if index == len(leaf.keys) or compare(leaf.keys[index], key) != 0:
            return False
        records = self._records(leaf, index)
        if record_id is not None:
            if record_id not in records:
                return False
            records.remove(record_id)
        if record_id is not None and records:
            self._set_records(leaf, index, records)
            self._write(page_id, leaf.encode())
            self._save_metadata()
            return True
        self._free_chain(leaf.overflow[index])
        del leaf.keys[index]
        del leaf.values[index]
        del leaf.overflow[index]
        self._write(page_id, leaf.encode())
        split: tuple[Key, PageId] | None = None
        for parent_id, child_index in reversed(path):
            parent = self._node(parent_id)
            if split is not None:
                separator, right = split
                parent.keys.insert(child_index, separator)
                parent.children.insert(child_index + 1, right)
            else:
                # A deleted subtree minimum must be reflected before internal rotations.
                if child_index > 0:
                    child = self._node(parent.children[child_index])
                    while not child.is_leaf:
                        child = self._node(child.children[0])
                    if child.keys:
                        parent.keys[child_index - 1] = child.keys[0]
                self._rebalance_child(parent, child_index)
            self._refresh(parent)
            # Replacing a short separator by a longer key can itself require a split.
            split = self._save_or_split(parent_id, parent)
        if split is not None:
            self._grow_root(split)
        root = self._node(self.root_page_id)
        while not root.is_leaf and not root.keys:
            old_root = self.root_page_id
            self.root_page_id = root.children[0]
            self.tree_height -= 1
            self._free(old_root)
            root = self._node(self.root_page_id)
        self._save_metadata()
        return True


__all__ = ["BPlusTreeIndex"]
