"""Table schemas and durable, domain-neutral table catalog metadata."""

from __future__ import annotations

import json
import os
import tempfile
from dataclasses import dataclass, field
from pathlib import Path

from dbcore.errors import CatalogError
from dbcore.types import ColumnType, PageId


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


@dataclass
class TableMetadata:
    """A table's schema, physical layout, and ordered list of owned pages."""

    schema: TableSchema
    layout_name: str
    page_ids: list[PageId] = field(default_factory=list)


class Catalog:
    """Register tables and save/load their metadata independently of page data."""

    def __init__(self) -> None:
        self.tables: dict[str, TableMetadata] = {}

    def register_table(
        self,
        schema: TableSchema,
        layout_name: str,
        page_ids: list[PageId] | None = None,
    ) -> TableMetadata:
        """Add or update a table, refusing incompatible schemas or layouts."""
        if layout_name not in {"row", "column"}:
            raise CatalogError(f"unknown table layout: {layout_name!r}")

        existing = self.tables.get(schema.name)
        if existing is not None:
            if existing.schema != schema or existing.layout_name != layout_name:
                raise CatalogError(f"incompatible existing metadata for table {schema.name!r}")
            if page_ids is not None:
                existing.page_ids = list(page_ids)
            return existing

        metadata = TableMetadata(
            schema=schema, layout_name=layout_name, page_ids=list(page_ids or [])
        )
        self.tables[schema.name] = metadata
        return metadata

    def get_table(self, name: str) -> TableMetadata:
        """Look up a registered table, or raise CatalogError if absent."""
        try:
            return self.tables[name]
        except KeyError as exc:
            raise CatalogError(f"table {name!r} does not exist") from exc

    def get_schema(self, name: str) -> TableSchema:
        """Look up the schema registered for a table."""
        return self.get_table(name).schema

    def save(self, path: Path) -> None:
        """Atomically persist table metadata as UTF-8 JSON at ``path``."""
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        document = {
            "tables": {
                name: {
                    "schema": {
                        "name": meta.schema.name,
                        "primary_key": meta.schema.primary_key,
                        "columns": [
                            {
                                "name": column.name,
                                "col_type": column.col_type.value,
                                "nullable": column.nullable,
                            }
                            for column in meta.schema.columns
                        ],
                    },
                    "layout_name": meta.layout_name,
                    "page_ids": list(meta.page_ids),
                }
                for name, meta in self.tables.items()
            }
        }

        temp_path: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w", encoding="utf-8", dir=path.parent, prefix=".catalog-", delete=False
            ) as stream:
                temp_path = Path(stream.name)
                json.dump(document, stream, indent=2, ensure_ascii=False)
                stream.write("\n")
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temp_path, path)
        finally:
            if temp_path is not None:
                temp_path.unlink(missing_ok=True)

    @classmethod
    def load(cls, path: Path) -> Catalog:
        """Load catalog metadata, or return an empty catalog for a new database."""
        path = Path(path)
        catalog = cls()
        if not path.exists():
            return catalog

        try:
            document = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(document, dict) or not isinstance(document.get("tables"), dict):
                raise ValueError("missing tables object")
            for name, metadata in document["tables"].items():
                schema_json = metadata["schema"]
                schema = TableSchema(
                    name=schema_json["name"],
                    columns=tuple(
                        ColumnDef(
                            name=column["name"],
                            col_type=ColumnType(column["col_type"]),
                            nullable=column["nullable"],
                        )
                        for column in schema_json["columns"]
                    ),
                    primary_key=schema_json["primary_key"],
                )
                if name != schema.name:
                    raise ValueError(f"mismatched table name {name!r}")
                page_ids = metadata["page_ids"]
                if not isinstance(page_ids, list) or any(
                    type(page_id) is not int or page_id < 0 for page_id in page_ids
                ):
                    raise ValueError(f"invalid page identifiers for table {name!r}")
                catalog.register_table(
                    schema,
                    metadata["layout_name"],
                    [PageId(page_id) for page_id in page_ids],
                )
        except (OSError, ValueError, KeyError, TypeError) as exc:
            raise CatalogError(f"cannot load catalog {path}: {exc}") from exc
        return catalog


__all__ = ["Catalog", "ColumnDef", "TableMetadata", "TableSchema"]
