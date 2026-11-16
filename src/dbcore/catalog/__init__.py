"""Catalog metadata package for table and column definitions (Milestones M1 and M2)."""

from __future__ import annotations

from dataclasses import dataclass

from dbcore.types import ColumnType


@dataclass(frozen=True)
class ColumnDef:
    """Definition of a single column inside a table schema."""

    name: str
    col_type: ColumnType
    nullable: bool = False


@dataclass(frozen=True)
class TableSchema:
    """Domain-neutral schema metadata for a stored table."""

    name: str
    columns: tuple[ColumnDef, ...]
    primary_key: str | None = None

    def column_names(self) -> tuple[str, ...]:
        """Return ordered column names for this table."""
        return tuple(col.name for col in self.columns)


__all__ = ["ColumnDef", "TableSchema"]
