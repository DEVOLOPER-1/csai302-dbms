"""Persistent fixed-dimensional float32 vector storage."""

from __future__ import annotations

import base64
import json
import math
import os
import struct
import uuid
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from dbcore.storage.objects import ObjectStore
from dbcore.types import ObjectId, Value


@dataclass(frozen=True)
class VectorRecord:
    """One persisted vector and its application metadata."""

    item_id: str
    vector: tuple[float, ...]
    metadata: dict[str, Value]

    def __init__(
        self,
        item_id: str | None = None,
        vector: Sequence[float] | None = None,
        metadata: Mapping[str, Value] | None = None,
        *,
        record_id: str | None = None,
    ) -> None:
        resolved_id = record_id if record_id is not None else item_id
        if resolved_id is None:
            raise ValueError("record_id is required")
        if vector is None:
            raise ValueError("vector is required")
        object.__setattr__(self, "item_id", str(resolved_id))
        object.__setattr__(self, "vector", tuple(float(value) for value in vector))
        object.__setattr__(self, "metadata", dict(metadata or {}))

    @property
    def record_id(self) -> str:
        return self.item_id


def _pack_metadata(metadata: Mapping[str, Value]) -> dict[str, Any]:
    packed: dict[str, Any] = {}
    for name, value in metadata.items():
        if isinstance(value, bytes):
            packed[name] = {"__dbcore_bytes__": base64.b64encode(value).decode("ascii")}
        else:
            packed[name] = value
    return packed


def _unpack_metadata(metadata: Mapping[str, Any]) -> dict[str, Value]:
    restored: dict[str, Value] = {}
    for name, value in metadata.items():
        if (
            isinstance(value, dict)
            and set(value) == {"__dbcore_bytes__"}
            and isinstance(value["__dbcore_bytes__"], str)
        ):
            restored[name] = base64.b64decode(value["__dbcore_bytes__"])
        elif value is None or isinstance(value, (int, float, str, bool)):
            restored[name] = value
        else:
            raise ValueError(f"unsupported vector metadata value for {name!r}")
    return restored


class VectorStore:
    """Persist float32 vectors and metadata using dbcore ObjectStore."""

    def __init__(self, data_dir: Path, dimension: int) -> None:
        if type(dimension) is not int or dimension <= 0:
            raise ValueError("dimension must be a positive integer")
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.dimension = dimension
        self._manifest_path = self.data_dir / "vectors.json"
        self._objects = ObjectStore(self.data_dir / "object-store")
        self._records: dict[str, tuple[ObjectId, dict[str, Value]]] = {}
        self._load()

    def _load(self) -> None:
        if not self._manifest_path.exists():
            self._write_manifest()
            return
        try:
            document = json.loads(self._manifest_path.read_text(encoding="utf-8"))
        except (OSError, ValueError, json.JSONDecodeError) as exc:
            raise ValueError("invalid vector manifest") from exc
        if not isinstance(document, dict):
            raise ValueError("invalid vector manifest")
        stored_dimension = document.get("dimension")
        if stored_dimension != self.dimension:
            raise ValueError(
                f"vector store dimension mismatch: manifest={stored_dimension}, "
                f"requested={self.dimension}"
            )
        raw_records = document.get("records")
        if not isinstance(raw_records, dict):
            raise ValueError("invalid vector manifest records")
        loaded: dict[str, tuple[ObjectId, dict[str, Value]]] = {}
        for item_id, entry in raw_records.items():
            if not isinstance(item_id, str) or not isinstance(entry, dict):
                raise ValueError("invalid vector manifest record")
            object_id = entry.get("object_id")
            metadata = entry.get("metadata")
            if not isinstance(object_id, str) or not isinstance(metadata, dict):
                raise ValueError("invalid vector manifest record")
            loaded[item_id] = (
                ObjectId(object_id),
                _unpack_metadata(metadata),
            )
            try:
                self._objects.head(ObjectId(object_id))
            except Exception as exc:
                raise ValueError(f"missing vector object for {item_id!r}") from exc
        self._records = loaded

    def _write_manifest(self) -> None:
        document = {
            "dimension": self.dimension,
            "records": {
                item_id: {
                    "object_id": str(object_id),
                    "metadata": _pack_metadata(metadata),
                }
                for item_id, (object_id, metadata) in sorted(self._records.items())
            },
        }
        data = (json.dumps(document, ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8")
        temporary = self._manifest_path.with_name(
            f".{self._manifest_path.name}.{uuid.uuid4().hex}.tmp"
        )
        try:
            with temporary.open("wb") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            temporary.replace(self._manifest_path)
        finally:
            temporary.unlink(missing_ok=True)

    def _validate_vector(self, vector: Sequence[float]) -> tuple[float, ...]:
        if len(vector) != self.dimension:
            raise ValueError(
                f"vector dimension mismatch: got {len(vector)}, expected {self.dimension}"
            )
        converted = tuple(float(value) for value in vector)
        if not all(math.isfinite(value) for value in converted):
            raise ValueError("vector values must be finite")
        try:
            packed = struct.pack(f"<{self.dimension}f", *converted)
        except (OverflowError, struct.error) as exc:
            raise ValueError("vector values must be representable as float32") from exc
        float32_values = struct.unpack(f"<{self.dimension}f", packed)
        if not all(math.isfinite(value) for value in float32_values):
            raise ValueError("vector values must be representable as finite float32 values")
        return float32_values

    def upsert(
        self,
        item_id: str,
        vector: Sequence[float],
        metadata: Mapping[str, Value] | None = None,
    ) -> VectorRecord:
        if not isinstance(item_id, str) or not item_id:
            raise ValueError("item_id must be a non-empty string")
        values = self._validate_vector(vector)
        clean_metadata = dict(metadata or {})
        packed = struct.pack(f"<{self.dimension}f", *values)
        new_object_id = self._objects.put(packed, content_type="application/x-dbcore-f32-vector")
        old = self._records.get(item_id)
        self._records[item_id] = (new_object_id, clean_metadata)
        try:
            self._write_manifest()
        except BaseException:
            self._objects.delete(new_object_id)
            if old is None:
                self._records.pop(item_id, None)
            else:
                self._records[item_id] = old
            raise
        if old is not None:
            self._objects.delete(old[0])
        return VectorRecord(item_id, values, clean_metadata)

    def get(self, item_id: str) -> VectorRecord | None:
        entry = self._records.get(item_id)
        if entry is None:
            return None
        object_id, metadata = entry
        data = self._objects.get(object_id)
        if len(data) != self.dimension * 4:
            raise ValueError(f"corrupt vector data for {item_id!r}")
        values = struct.unpack(f"<{self.dimension}f", data)
        return VectorRecord(item_id, values, metadata)

    def delete(self, item_id: str) -> bool:
        entry = self._records.pop(item_id, None)
        if entry is None:
            return False
        try:
            self._write_manifest()
        except BaseException:
            self._records[item_id] = entry
            raise
        self._objects.delete(entry[0])
        return True

    def iter_vectors(self) -> Iterator[VectorRecord]:
        for item_id in sorted(self._records):
            record = self.get(item_id)
            if record is not None:
                yield record

    def __iter__(self) -> Iterator[VectorRecord]:
        return self.iter_vectors()

    def count(self) -> int:
        return len(self._records)

    def close(self) -> None:
        """No in-memory buffers remain to close."""
        return None
