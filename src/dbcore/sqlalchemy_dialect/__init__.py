"""SQLAlchemy dialect (``dbcore://``) and Alembic implementation for dbcore.

URLs follow the usual file convention: ``dbcore:///relative/dir`` and
``dbcore:////absolute/dir``. Statements outside the engine's grammar compile normally
and are rejected by the driver, so they start working as the query parser grows.
"""

from __future__ import annotations

from typing import Any

from alembic.ddl.impl import DefaultImpl
from sqlalchemy import types as sqltypes
from sqlalchemy.dialects import registry
from sqlalchemy.engine import URL, default
from sqlalchemy.exc import ArgumentError, CompileError, NoSuchTableError
from sqlalchemy.sql import compiler
from sqlalchemy.sql.elements import ColumnClause

from dbcore.catalog import TableSchema
from dbcore.dbapi.connection import Connection
from dbcore.types import ColumnType


class Timestamp(sqltypes.UserDefinedType[str]):
    """A TIMESTAMP column whose Python value is the stored ISO 8601 string."""

    cache_ok = True

    def get_col_spec(self, **kw: Any) -> str:
        return "TIMESTAMP"


_SQL_TYPES: dict[ColumnType, type[sqltypes.TypeEngine[Any]]] = {
    ColumnType.INT: sqltypes.Integer,
    ColumnType.FLOAT: sqltypes.Float,
    ColumnType.TEXT: sqltypes.Text,
    ColumnType.BYTES: sqltypes.LargeBinary,
    ColumnType.BOOL: sqltypes.Boolean,
    ColumnType.TIMESTAMP: Timestamp,
}


class DBCoreCompiler(compiler.SQLCompiler):
    """Render single-table SELECTs without the qualifiers and aliases dbcore lacks.

    Results are matched by position, so dropping an alias never changes which
    attribute a value reaches. Statements over several tables keep both.
    """

    def _single_table(self) -> bool:
        return bool(self.stack) and len(self.stack[-1]["correlate_froms"]) <= 1

    def visit_column(self, column: Any, *args: Any, include_table: bool = True, **kw: Any) -> str:
        return super().visit_column(
            column, *args, include_table=include_table and not self._single_table(), **kw
        )

    def visit_label(self, label: Any, *args: Any, **kw: Any) -> str:
        text = super().visit_label(label, *args, **kw)
        if isinstance(label.element, ColumnClause) and self._single_table():
            return text.partition(" AS ")[0]
        return text


class DBCoreTypeCompiler(compiler.GenericTypeCompiler):
    """Map SQLAlchemy types to dbcore types; TEXT is unbounded, so lengths are ignored."""

    def _text(self, type_: Any, **kw: Any) -> str:
        return "TEXT"

    def _int(self, type_: Any, **kw: Any) -> str:
        return "INT"

    def _float(self, type_: Any, **kw: Any) -> str:
        return "FLOAT"

    def _bytes(self, type_: Any, **kw: Any) -> str:
        return "BYTES"

    visit_CHAR = visit_NCHAR = visit_VARCHAR = visit_NVARCHAR = visit_CLOB = visit_TEXT = _text  # noqa: N815
    visit_INTEGER = visit_BIGINT = visit_SMALLINT = _int
    visit_FLOAT = visit_REAL = visit_DOUBLE = visit_DOUBLE_PRECISION = _float
    visit_BLOB = visit_BINARY = visit_VARBINARY = _bytes

    def visit_BOOLEAN(self, type_: Any, **kw: Any) -> str:  # noqa: N802
        return "BOOL"


class DBCoreIdentifierPreparer(compiler.IdentifierPreparer):
    """dbcore has no quoted identifiers: pass plain names through and refuse the rest."""

    def quote_identifier(self, value: str) -> str:
        if not (value.isascii() and value.isidentifier()):
            raise CompileError(f"dbcore does not support the identifier {value!r}")
        return value


class DBCoreDialect(default.DefaultDialect):
    """Route SQLAlchemy Core and ORM statements through ``dbcore.dbapi``."""

    name = "dbcore"
    driver = "dbapi"
    default_paramstyle = "qmark"
    supports_statement_cache = False
    supports_native_boolean = True
    supports_multivalues_insert = True
    supports_alter = False
    supports_default_values = False
    supports_sane_multi_rowcount = True
    postfetch_lastrowid = False
    max_identifier_length = 255

    statement_compiler = DBCoreCompiler
    type_compiler_cls = DBCoreTypeCompiler
    preparer = DBCoreIdentifierPreparer

    @classmethod
    def import_dbapi(cls) -> Any:
        from dbcore import dbapi

        return dbapi

    def create_connect_args(self, url: URL) -> Any:
        if url.host or url.username or url.port or url.query or not url.database:
            raise ArgumentError("Expected a URL of the form dbcore:///path/to/data_dir")
        return [], {"data_dir": url.database}

    def do_ping(self, dbapi_connection: Any) -> bool:
        return not dbapi_connection.closed

    @staticmethod
    def _driver_connection(connection: Any) -> Connection:
        return connection.connection.driver_connection

    def _schema(self, connection: Any, table_name: str, schema: str | None) -> TableSchema:
        found = (
            self._driver_connection(connection).table_schema(table_name) if schema is None else None
        )
        if found is None:
            raise NoSuchTableError(table_name)
        return found

    def has_table(
        self, connection: Any, table_name: str, schema: str | None = None, **kw: Any
    ) -> bool:
        return (
            schema is None
            and self._driver_connection(connection).table_schema(table_name) is not None
        )

    def get_table_names(self, connection: Any, schema: str | None = None, **kw: Any) -> list[str]:
        return self._driver_connection(connection).table_names() if schema is None else []

    def get_view_names(self, connection: Any, schema: str | None = None, **kw: Any) -> list[str]:
        return []

    def get_columns(
        self, connection: Any, table_name: str, schema: str | None = None, **kw: Any
    ) -> Any:
        return [
            {
                "name": column.name,
                "type": _SQL_TYPES[column.col_type](),
                "nullable": column.nullable,
                "default": None,
            }
            for column in self._schema(connection, table_name, schema).columns
        ]

    def get_pk_constraint(
        self, connection: Any, table_name: str, schema: str | None = None, **kw: Any
    ) -> Any:
        key = self._schema(connection, table_name, schema).primary_key
        return {"name": None, "constrained_columns": [key] if key else []}

    def _no_constraints(
        self, connection: Any, table_name: str, schema: str | None = None, **kw: Any
    ) -> Any:
        """The catalog stores none of these, but a missing table is still an error."""
        self._schema(connection, table_name, schema)
        return []

    get_foreign_keys = _no_constraints
    get_indexes = _no_constraints
    get_unique_constraints = _no_constraints
    get_check_constraints = _no_constraints


class DBCoreImpl(DefaultImpl):
    """Let Alembic migrate ``dbcore://`` databases; CREATE TABLE can be rolled back."""

    __dialect__ = "dbcore"
    transactional_ddl = True


registry.register("dbcore", "dbcore.sqlalchemy_dialect", "DBCoreDialect")
registry.register("dbcore.dbapi", "dbcore.sqlalchemy_dialect", "DBCoreDialect")

__all__ = ["DBCoreDialect", "DBCoreImpl", "Timestamp"]
