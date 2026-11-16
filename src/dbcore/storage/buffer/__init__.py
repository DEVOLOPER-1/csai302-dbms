"""Buffer pool management package (Milestone M1)."""

from __future__ import annotations

from dbcore.storage.buffer.policies import FIFOPolicy, LRUPolicy, ReplacementPolicy
from dbcore.storage.buffer.pool import BufferPool

__all__ = ["BufferPool", "FIFOPolicy", "LRUPolicy", "ReplacementPolicy"]
