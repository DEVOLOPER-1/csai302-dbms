from __future__ import annotations

import hashlib
from pathlib import Path

import pytest

from dbcore.errors import ObjectNotFoundError, PageCorruptedError, StorageError
from dbcore.security import EncryptionHook, NoOpEncryptionHook, XorMaskEncryptionHook
from dbcore.storage.disk import DiskManager
from dbcore.storage.objects import ObjectStore
from dbcore.storage.page import SlottedPage
from dbcore.types import ObjectId, PageId, SlotId
from ticketdesk.knowledge import load_kb_directory, load_kb_jsonl


def test_object_store_put_get_delete_and_restart(tmp_path: Path) -> None:
    root = tmp_path / "objects"
    content = bytes(range(256)) * 80 + b"\x00\xff some binary attachment"
    store = ObjectStore(root)
    object_id = store.put(content, content_type="application/octet-stream")
    assert (root / "blobs" / f"{object_id}.bin").read_bytes() == content
    assert store.head(object_id) == {
        "object_id": str(object_id),
        "content_type": "application/octet-stream",
        "byte_length": len(content),
        "sha256": hashlib.sha256(content).hexdigest(),
    }

    # A new instance reads from disk, not the original in-memory object.
    reopened = ObjectStore(root)
    assert reopened.get(object_id) == content
    assert reopened.delete(object_id) is True
    assert reopened.delete(object_id) is False
    with pytest.raises(ObjectNotFoundError):
        reopened.get(object_id)


def test_same_payload_creates_independently_deletable_ids(tmp_path: Path) -> None:
    store = ObjectStore(tmp_path)
    first = store.put(b"same")
    second = store.put(b"same")
    assert first != second
    assert store.delete(first) is True
    assert store.get(second) == b"same"


def test_empty_and_unicode_blobs_round_trip(tmp_path: Path) -> None:
    store = ObjectStore(tmp_path)
    for payload in (b"", "عميل يطلب المساعدة".encode()):
        object_id = store.put(payload, content_type="text/plain")
        assert store.get(object_id) == payload


def test_all_real_eva_knowledge_base_documents_round_trip(tmp_path: Path) -> None:
    repo_root = Path(__file__).resolve().parents[3]
    sample_docs = load_kb_jsonl(repo_root / "data" / "samples" / "kb_articles.jsonl")
    markdown_docs = load_kb_directory(repo_root / "data" / "knowledge_base")
    assert len(sample_docs) == 160
    assert len(markdown_docs) == 4

    store = ObjectStore(tmp_path)
    saved: list[tuple[ObjectId, bytes]] = []
    for document in [*sample_docs, *markdown_docs]:
        original = document.body_markdown.encode("utf-8")
        object_id = store.put(original, content_type="text/markdown; charset=utf-8")
        saved.append((object_id, original))

    reopened = ObjectStore(tmp_path)
    assert len(saved) == 164
    for object_id, expected in saved:
        assert reopened.get(object_id) == expected
        assert reopened.head(object_id)["byte_length"] == len(expected)


def test_corrupted_blob_is_detected(tmp_path: Path) -> None:
    store = ObjectStore(tmp_path)
    object_id = store.put(b"something important")
    path = tmp_path / "blobs" / f"{object_id}.bin"
    corrupted = bytearray(path.read_bytes())
    corrupted[3] ^= 0xFF
    path.write_bytes(corrupted)
    with pytest.raises(StorageError, match="corrupted"):
        store.get(object_id)


def test_missing_metadata_or_blob_is_not_found(tmp_path: Path) -> None:
    store = ObjectStore(tmp_path)
    object_id = store.put(b"data")
    (tmp_path / "meta" / f"{object_id}.json").unlink()
    with pytest.raises(ObjectNotFoundError):
        store.get(object_id)
    assert store.delete(object_id) is True
    assert store.delete(object_id) is False


def test_invalid_object_id_cannot_escape_root(tmp_path: Path) -> None:
    store = ObjectStore(tmp_path)
    with pytest.raises(ObjectNotFoundError):
        store.get(ObjectId("../../file"))


def test_noop_and_xor_hooks_satisfy_protocol() -> None:
    noop = NoOpEncryptionHook()
    xor = XorMaskEncryptionHook(b"csai302-test-key")
    assert isinstance(noop, EncryptionHook)
    assert isinstance(xor, EncryptionHook)
    raw = bytes(range(256)) * 18
    assert noop.encrypt_page(PageId(1), raw) == raw
    assert noop.decrypt_page(PageId(1), raw) == raw
    assert xor.encrypt_page(PageId(1), raw) != raw
    assert len(xor.encrypt_page(PageId(1), raw)) == len(raw)
    assert xor.decrypt_page(PageId(1), xor.encrypt_page(PageId(1), raw)) == raw
    assert xor.encrypt_page(PageId(1), raw) != xor.encrypt_page(PageId(2), raw)
    with pytest.raises(ValueError):
        XorMaskEncryptionHook(b"")


def test_encrypted_object_store_round_trip_and_wrong_key(tmp_path: Path) -> None:
    text = "مرحبا Hello".encode() * 400
    hook = XorMaskEncryptionHook(b"csai302-test-key")
    store = ObjectStore(tmp_path, encryption_hook=hook)
    object_id = store.put(text, content_type="text/plain")
    raw = (tmp_path / "blobs" / f"{object_id}.bin").read_bytes()
    assert raw != text
    assert text[:15] not in raw
    assert ObjectStore(tmp_path, encryption_hook=hook).get(object_id) == text
    with pytest.raises(StorageError, match="decrypted incorrectly"):
        ObjectStore(tmp_path, encryption_hook=XorMaskEncryptionHook(b"wrong-key")).get(object_id)


def test_encrypted_disk_manager_round_trip_slotted_page_and_restart(tmp_path: Path) -> None:
    db_path = tmp_path / "pages.db"
    hook = XorMaskEncryptionHook(b"csai302-test-key")
    marker = b"customer-ticket-confidential-marker"
    page = SlottedPage(PageId(0))
    page.insert_slot(marker)
    plaintext = page.write()

    with DiskManager(db_path, encryption_hook=hook) as disk:
        page_id = disk.allocate_page()
        assert page_id == PageId(0)
        assert disk.read_page(page_id) == bytes(4096)
        disk.write_page(page_id, plaintext)
        disk.sync()

    raw = db_path.read_bytes()
    assert len(raw) == 4096
    assert raw != plaintext
    assert marker not in raw

    with DiskManager(db_path, encryption_hook=hook) as reopened:
        recovered = reopened.read_page(PageId(0))
        assert recovered == plaintext
        assert SlottedPage.read(recovered).get_slot(SlotId(0)) == marker

    with (
        DiskManager(db_path, encryption_hook=XorMaskEncryptionHook(b"wrong-key")) as wrong,
        pytest.raises(PageCorruptedError),
    ):
        SlottedPage.read(wrong.read_page(PageId(0)))


def test_disk_manager_noop_keeps_plaintext_and_default_behavior(tmp_path: Path) -> None:
    for hook, filename in ((None, "default.db"), (NoOpEncryptionHook(), "noop.db")):
        path = tmp_path / filename
        with DiskManager(path, encryption_hook=hook) as disk:
            page_id = disk.allocate_page()
            payload = b"sensitive-example" + b"\x00" * (4096 - len(b"sensitive-example"))
            disk.write_page(page_id, payload)
            assert disk.read_page(page_id) == payload
        assert path.read_bytes() == payload


class _WrongLengthHook:
    def encrypt_page(self, page_id: PageId, plaintext: bytes) -> bytes:
        return b"short"

    def decrypt_page(self, page_id: PageId, ciphertext: bytes) -> bytes:
        return b"short"


def test_disk_manager_rejects_length_changing_hook(tmp_path: Path) -> None:
    with DiskManager(tmp_path / "wrong.db", encryption_hook=_WrongLengthHook()) as disk:
        with pytest.raises(StorageError, match="preserve page size"):
            disk.allocate_page()
        assert disk.num_pages == 0


def test_object_store_rejects_length_changing_hook(tmp_path: Path) -> None:
    store = ObjectStore(tmp_path, encryption_hook=_WrongLengthHook())
    with pytest.raises(StorageError, match="changed object byte length"):
        store.put(b"test")
