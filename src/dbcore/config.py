"""Runtime configuration dataclasses for dbcore."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class StorageConfig:
    """Configuration for M1 and M2 storage engine components."""

    data_dir: Path = Path(".dbdata")
    page_size: int = 4096
    buffer_pool_pages: int = 256
    replacement_policy: str = "lru"
    default_layout: str = "row"
