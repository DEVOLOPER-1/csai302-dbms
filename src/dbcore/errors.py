"""Exception hierarchy for dbcore."""

from __future__ import annotations


class DbCoreError(Exception):
    """Base exception for all dbcore engine errors."""


class StorageError(DbCoreError):
    """Base exception for page, disk, buffer pool, and object storage failures."""


class PageCorruptedError(StorageError):
    """Raised when a page header, checksum, or slot directory is invalid."""


class BufferPoolFullError(StorageError):
    """Raised when all buffer frames are pinned and no page can be evicted."""


class ObjectNotFoundError(StorageError):
    """Raised when a requested blob object identifier does not exist."""


class CatalogError(DbCoreError):
    """Raised for invalid or missing table and column metadata."""


class IndexKeyError(DbCoreError):
    """Raised on invalid index keys or lookup errors."""


class QuerySyntaxError(DbCoreError):
    """Raised when a SQL-like query cannot be parsed."""
