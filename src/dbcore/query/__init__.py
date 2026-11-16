"""Minimal SQL-like query parser and indexed executor stubs (Milestone M2)."""

from __future__ import annotations

from dataclasses import dataclass

from dbcore.types import Record, Value


@dataclass(frozen=True)
class ParsedQuery:
    """Structured representation of a minimal SQL-like indexed query."""

    operation: str
    table_name: str
    columns: tuple[str, ...] = ()
    predicate_column: str | None = None
    predicate_value: Value = None


class QueryExecutor:
    """Executes minimal SQL-like indexed lookups and scans (Milestone M2, not built yet)."""

    def parse(self, statement: str) -> ParsedQuery:
        """Parse a SQL-like string into a ParsedQuery."""
        raise NotImplementedError("M2 query parser not built yet")

    def execute(self, query: ParsedQuery) -> list[Record]:
        """Execute a parsed query against M1 storage and M2 indexes."""
        raise NotImplementedError("M2 query executor not built yet")


__all__ = ["ParsedQuery", "QueryExecutor"]
