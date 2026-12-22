"""Tokenizing, parameter binding, and the driver's CREATE TABLE / INSERT grammar.

Placeholders are recognized only as whole tokens, so parameter text is never scanned
for SQL. INSERT receives bound values as typed objects. Queries are delegated to the
engine's text parser, so their values are rendered back as escaped, typed literals.
"""

from __future__ import annotations

import math
import re
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass

from dbcore.catalog import ColumnDef, TableSchema
from dbcore.dbapi.exceptions import DataError, NotSupportedError, ProgrammingError
from dbcore.types import ColumnType, Value

type Parameters = Sequence[Value] | Mapping[str, Value]

_TOKEN = re.compile(
    r"(?P<space>\s+)|(?P<string>'(?:''|[^'])*')|(?P<comment>--|/\*)|"
    r"(?P<number>(?:\d+\.\d*|\.\d+|\d+)(?:[eE][+-]?\d+)?)|"
    r"(?P<identifier>[A-Za-z_][A-Za-z0-9_]*)|"
    r"(?P<qmark>\?)|(?P<named>:[A-Za-z_][A-Za-z0-9_]*)|"
    r"(?P<quote>['\"`])|(?P<symbol>.)",
    re.DOTALL,
)
_TYPES = {
    "INT": ColumnType.INT,
    "INTEGER": ColumnType.INT,
    "FLOAT": ColumnType.FLOAT,
    "TEXT": ColumnType.TEXT,
    "BYTES": ColumnType.BYTES,
    "BOOL": ColumnType.BOOL,
    "BOOLEAN": ColumnType.BOOL,
    "TIMESTAMP": ColumnType.TIMESTAMP,
}
_UNSUPPORTED_CLAUSES = {"FOREIGN", "REFERENCES", "UNIQUE", "CHECK", "DEFAULT", "COLLATE"}


@dataclass(frozen=True)
class Token:
    """One lexical token; ``value`` is set only on ``kind == "value"`` (a bound parameter)."""

    kind: str
    text: str
    value: Value = None


@dataclass(frozen=True)
class CreateTable:
    schema: TableSchema
    if_not_exists: bool


@dataclass(frozen=True)
class Insert:
    table_name: str
    columns: tuple[str, ...] | None
    rows: tuple[tuple[Value, ...], ...]


def tokenize(operation: str) -> list[Token]:
    """Split one statement, keeping whitespace; reject comments and extra statements."""
    if not isinstance(operation, str):
        raise ProgrammingError("SQL statement must be a string")
    tokens: list[Token] = []
    ended = False
    for match in _TOKEN.finditer(operation):
        kind = match.lastgroup or ""
        if kind == "comment":
            raise ProgrammingError(f"SQL comments are not supported (offset {match.start()})")
        if kind == "quote":
            raise ProgrammingError(
                f"Unclosed or unsupported quote at offset {match.start()}; "
                "bind values with parameters"
            )
        if ended and kind != "space":
            raise ProgrammingError("Only one SQL statement may be executed at a time")
        if match.group() == ";":
            ended = True
        else:
            tokens.append(Token(kind, match.group()))
    if all(token.kind == "space" for token in tokens):
        raise ProgrammingError("SQL statement is empty")
    return tokens


def _plain(value: object) -> Value:
    """Reduce supported scalars to exact built-in types, so subclasses cannot misbehave."""
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, str):
        return str.__str__(value)
    if isinstance(value, int):
        return int(value)
    if isinstance(value, float):
        return float(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    raise ProgrammingError(f"Unsupported parameter type {type(value).__name__!r}")


def bind(tokens: Sequence[Token], parameters: Parameters | None) -> list[Token]:
    """Replace ``?`` or ``:name`` tokens with typed value tokens."""
    if isinstance(parameters, (str, bytes)) or not (
        parameters is None or isinstance(parameters, (Sequence, Mapping))
    ):
        raise ProgrammingError("Parameters must be a sequence or a mapping")
    kinds = {token.kind for token in tokens if token.kind in ("qmark", "named")}
    if len(kinds) > 1:
        raise ProgrammingError("Cannot mix '?' and ':name' placeholders")
    if "named" in kinds:
        if not isinstance(parameters, Mapping):
            raise ProgrammingError("':name' placeholders require a mapping of parameters")
        bound = []
        for token in tokens:
            if token.kind == "named":
                name = token.text[1:]
                if name not in parameters:
                    raise ProgrammingError(f"Missing value for parameter {name!r}")
                token = Token("value", token.text, _plain(parameters[name]))
            bound.append(token)
        return bound
    if isinstance(parameters, Mapping):
        if parameters or kinds:
            raise ProgrammingError("A mapping of parameters requires ':name' placeholders")
        parameters = ()
    values = list(parameters or ())
    expected = sum(token.kind == "qmark" for token in tokens)
    if len(values) != expected:
        raise ProgrammingError(f"Statement takes {expected} parameter(s), got {len(values)}")
    remaining = iter(values)
    return [
        Token("value", token.text, _plain(next(remaining))) if token.kind == "qmark" else token
        for token in tokens
    ]


def _literal(value: Value) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    if isinstance(value, bytes):
        raise NotSupportedError("BYTES values cannot be used in queries")
    if isinstance(value, float) and not math.isfinite(value):
        raise DataError("Query parameters must be finite numbers")
    try:
        return repr(value)
    except ValueError as exc:
        raise DataError("Integer parameter is too large") from exc


def render(tokens: Sequence[Token]) -> str:
    """Rebuild query text; bound values become padded, escaped literals."""
    return "".join(
        f" {_literal(token.value)} " if token.kind == "value" else token.text for token in tokens
    )


def verb(tokens: Sequence[Token]) -> str:
    """Return the uppercased first word of the statement."""
    return next(token.text for token in tokens if token.kind != "space").upper()


class _Parser:
    def __init__(self, tokens: Sequence[Token]) -> None:
        self.tokens = [token for token in tokens if token.kind != "space"]
        self.tokens.append(Token("end", "end of statement"))
        self.index = 0

    @property
    def token(self) -> Token:
        return self.tokens[self.index]

    def accept(self, *words: str) -> bool:
        """Consume consecutive keywords or symbols, all or nothing."""
        following = self.tokens[self.index : self.index + len(words)]
        if len(following) == len(words) and all(
            token.kind in ("identifier", "symbol") and token.text.upper() == word
            for token, word in zip(following, words, strict=True)
        ):
            self.index += len(words)
            return True
        return False

    def expect(self, *words: str) -> None:
        if not self.accept(*words):
            self.fail(" ".join(words))

    def fail(self, expected: str) -> None:
        if self.token.kind == "identifier" and self.token.text.upper() in _UNSUPPORTED_CLAUSES:
            raise NotSupportedError(f"{self.token.text.upper()} is not supported")
        raise ProgrammingError(f"Expected {expected}, found {self.token.text!r}")

    def identifier(self) -> str:
        token = self.token
        if token.kind != "identifier":
            self.fail("an identifier")
        self.index += 1
        return token.text

    def value(self) -> Value:
        sign = -1 if self.accept("-") else 1
        signed = sign == -1 or self.accept("+")
        token = self.token
        self.index += 1
        if token.kind == "number":
            try:
                if token.text.isdigit():
                    return sign * int(token.text)
            except ValueError as exc:
                raise DataError("Integer literal is too large") from exc
            return sign * float(token.text)
        if not signed:
            if token.kind == "value":
                return token.value
            if token.kind == "string":
                return token.text[1:-1].replace("''", "'")
            constants: dict[str, Value] = {"NULL": None, "TRUE": True, "FALSE": False}
            if token.kind == "identifier" and token.text.upper() in constants:
                return constants[token.text.upper()]
        self.index -= 1
        self.fail("a value")
        raise AssertionError("unreachable")

    def items(self) -> Iterator[None]:
        """Iterate over a parenthesized, comma-separated, nonempty list."""
        self.expect("(")
        yield
        while self.accept(","):
            yield
        self.expect(")")

    def end(self) -> None:
        if self.token.kind != "end":
            self.fail("end of statement")


def parse_create(tokens: Sequence[Token]) -> CreateTable:
    """Parse CREATE TABLE with typed columns, NOT NULL, and one primary-key column."""
    parser = _Parser(tokens)
    parser.expect("CREATE")
    if not parser.accept("TABLE"):
        raise NotSupportedError("Only CREATE TABLE is supported")
    if_not_exists = parser.accept("IF", "NOT", "EXISTS")
    table = parser.identifier()
    columns: list[ColumnDef] = []
    keys: list[str] = []
    for _ in parser.items():
        named = parser.accept("CONSTRAINT")
        if named:
            parser.identifier()
        if parser.accept("PRIMARY", "KEY"):
            for _ in parser.items():
                keys.append(parser.identifier())
            continue
        if named or parser.token.text.upper() in _UNSUPPORTED_CLAUSES:
            parser.fail("PRIMARY KEY")
        name = parser.identifier()
        type_name = parser.identifier()
        if type_name.upper() not in _TYPES:
            raise NotSupportedError(f"Unsupported column type {type_name!r}")
        nullable = True
        while True:
            if parser.accept("NOT", "NULL"):
                nullable = False
            elif parser.accept("PRIMARY", "KEY"):
                keys.append(name)
            elif not parser.accept("NULL"):
                break
        columns.append(ColumnDef(name, _TYPES[type_name.upper()], nullable))
    parser.end()
    names = [column.name for column in columns]
    if not columns or len(set(names)) != len(names):
        raise ProgrammingError(f"Table {table!r} needs uniquely named columns")
    if len(keys) > 1:
        raise NotSupportedError("Only a single primary-key column is supported")
    if keys and keys[0] not in names:
        raise ProgrammingError(f"Unknown primary-key column {keys[0]!r}")
    return CreateTable(
        TableSchema(
            table,
            tuple(
                ColumnDef(column.name, column.col_type, column.nullable and column.name not in keys)
                for column in columns
            ),
            keys[0] if keys else None,
        ),
        if_not_exists,
    )


def parse_insert(tokens: Sequence[Token]) -> Insert:
    """Parse INSERT INTO table [(columns)] VALUES (...)[, (...)]."""
    parser = _Parser(tokens)
    parser.expect("INSERT")
    parser.expect("INTO")
    table = parser.identifier()
    columns: tuple[str, ...] | None = None
    if parser.token.text == "(":
        columns = tuple(parser.identifier() for _ in parser.items())
        if len(set(columns)) != len(columns):
            raise ProgrammingError("INSERT names a column more than once")
    parser.expect("VALUES")
    rows = [tuple(parser.value() for _ in parser.items())]
    while parser.accept(","):
        rows.append(tuple(parser.value() for _ in parser.items()))
    parser.end()
    return Insert(table, columns, tuple(rows))
