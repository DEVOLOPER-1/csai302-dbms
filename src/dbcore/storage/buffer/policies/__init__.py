"""Buffer pool replacement policies package (Milestone M1)."""

from __future__ import annotations

from dbcore.storage.buffer.policies.base import ReplacementPolicy
from dbcore.storage.buffer.policies.fifo import FIFOPolicy
from dbcore.storage.buffer.policies.lru import LRUPolicy

__all__ = ["FIFOPolicy", "LRUPolicy", "ReplacementPolicy"]
