"""Shared little-endian scalar codec for physical record layouts.

Layouts receive their schema from the caller; payloads do not embed catalog
metadata. Lengths and offsets use unsigned 32-bit integers. Strings are UTF-8.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from struct import Struct

from dbcore.catalog import ColumnDef, TableSchema
from dbcore.errors import CatalogError, PageCorruptedError
from dbcore.types import ColumnType, Value

U32 = Struct("<I")
I64 = Struct("<q")
F64 = Struct("<d")
BOOL = Struct("<?")
FIXED_SIZES = {ColumnType.INT: 8, ColumnType.FLOAT: 8, ColumnType.BOOL: 1}


def require_bytes(data: bytes, offset: int, size: int, end: int) -> None:
    """Reject a read extending outside its enclosing row or column."""
    if offset < 0 or size < 0 or offset + size > end or end > len(data):
        raise PageCorruptedError("layout payload is truncated or has invalid offsets")


def read_u32(data: bytes, offset: int, end: int | None = None) -> int:
    """Read one bounded directory or length entry."""
    require_bytes(data, offset, U32.size, len(data) if end is None else end)
    return U32.unpack_from(data, offset)[0]


def selected_columns(
    schema: TableSchema, columns: Sequence[str] | None
) -> tuple[tuple[int, ColumnDef], ...]:
    """Validate projections, preserving the requested column order."""
    by_name = {column.name: (index, column) for index, column in enumerate(schema.columns)}
    names = schema.column_names() if columns is None else columns
    try:
        return tuple(by_name[name] for name in names)
    except KeyError as exc:
        raise CatalogError(f"unknown column: {exc.args[0]}") from exc


def record_value(column: ColumnDef, record: Mapping[str, Value]) -> Value:
    """Treat an omitted nullable field as NULL; require all other fields."""
    value = record.get(column.name)
    if value is None and not column.nullable:
        raise CatalogError(f"column {column.name!r} is not nullable")
    return value


def encode_value(column: ColumnDef, value: Value) -> bytes:
    """Encode a non-null value, rejecting implicit string/bool coercions."""
    kind = column.col_type
    if kind == ColumnType.INT and type(value) is int:
        if not -(1 << 63) <= value < (1 << 63):
            raise CatalogError(f"integer out of signed 64-bit range: {column.name}")
        return I64.pack(value)
    if kind == ColumnType.FLOAT and type(value) in (int, float):
        try:
            return F64.pack(value)
        except (OverflowError, ValueError) as exc:
            raise CatalogError(f"invalid float: {column.name}") from exc
    if kind == ColumnType.BOOL and type(value) is bool:
        return BOOL.pack(value)
    if kind in (ColumnType.TEXT, ColumnType.TIMESTAMP) and isinstance(value, str):
        raw = value.encode("utf-8")
        return U32.pack(len(raw)) + raw
    if kind == ColumnType.BYTES and isinstance(value, bytes):
        return U32.pack(len(value)) + value
    raise CatalogError(f"invalid value type for {column.name!r}: expected {kind}")


def skip_value(column: ColumnDef, data: bytes, offset: int, end: int) -> int:
    """Skip a value without interpreting its bytes, including UTF-8 text."""
    size = FIXED_SIZES.get(column.col_type)
    if size is None:
        size = U32.size + read_u32(data, offset, end)
    require_bytes(data, offset, size, end)
    return offset + size


def decode_value(column: ColumnDef, data: bytes, offset: int, end: int) -> tuple[Value, int]:
    """Decode a scalar inside a bounded row or column region."""
    next_offset = skip_value(column, data, offset, end)
    kind = column.col_type
    if kind == ColumnType.INT:
        return I64.unpack_from(data, offset)[0], next_offset
    if kind == ColumnType.FLOAT:
        return F64.unpack_from(data, offset)[0], next_offset
    if kind == ColumnType.BOOL:
        if data[offset] not in (0, 1):
            raise PageCorruptedError("invalid boolean byte")
        return BOOL.unpack_from(data, offset)[0], next_offset
    raw = data[offset + U32.size : next_offset]
    if kind == ColumnType.BYTES:
        return raw, next_offset
    try:
        return raw.decode("utf-8"), next_offset
    except UnicodeDecodeError as exc:
        raise PageCorruptedError("invalid UTF-8 in layout payload") from exc


def validate_null(column: ColumnDef) -> None:
    """Reject NULL bits that conflict with the caller's schema."""
    if not column.nullable:
        raise PageCorruptedError(f"NULL in non-nullable column: {column.name}")


def validate_slot(row_count: int, slot_id: int) -> None:
    """Give invalid record positions a consistent public exception."""
    if slot_id < 0 or slot_id >= row_count:
        raise IndexError(f"slot {slot_id} is outside {row_count} records")
