"""Bounded single-table SELECT grammar with typed literals and no code evaluation."""

from __future__ import annotations

import math
import re
from dataclasses import dataclass

from dbcore.errors import QuerySyntaxError
from dbcore.types import Value


@dataclass(frozen=True)
class ParsedQuery:
    """Backward-compatible SELECT AST; an empty columns tuple means SELECT *."""

    operation: str
    table_name: str
    columns: tuple[str, ...] = ()
    predicate_column: str | None = None
    predicate_value: Value = None
    predicate_op: str = "="
    range_low: Value = None
    range_high: Value = None
    include_low: bool = True
    include_high: bool = True
    limit: int | None = None


@dataclass(frozen=True)
class _Token:
    kind: str
    text: str
    offset: int


_TOKEN = re.compile(
    r"(?P<space>\s+)|(?P<string>'(?:''|[^'])*')|"
    r"(?P<number>[+-]?(?:\d+\.\d*|\.\d+|\d+)(?:[eE][+-]?\d+)?)|"
    r"(?P<identifier>[A-Za-z_][A-Za-z0-9_]*)|"
    r"(?P<operator>>=|<=|=|>|<)|(?P<symbol>[*,;])"
)
_RESERVED = {
    "SELECT",
    "FROM",
    "WHERE",
    "AND",
    "BETWEEN",
    "LIMIT",
    "JOIN",
    "OR",
    "ORDER",
    "BY",
    "GROUP",
    "HAVING",
    "UNION",
    "AS",
    "TRUE",
    "FALSE",
    "NULL",
}


class _Parser:
    def __init__(self, statement: str) -> None:
        if not isinstance(statement, str):
            raise QuerySyntaxError("Statement must be a string")
        self.tokens: list[_Token] = []
        offset = 0
        while offset < len(statement):
            match = _TOKEN.match(statement, offset)
            if match is None:
                raise QuerySyntaxError(
                    f"Unsupported character or unclosed quote at offset {offset}"
                )
            kind = match.lastgroup
            assert kind is not None
            if kind != "space":
                self.tokens.append(_Token(kind, match.group(), offset))
            offset = match.end()
        self.tokens.append(_Token("end", "", offset))
        self.index = 0

    @property
    def token(self) -> _Token:
        return self.tokens[self.index]

    def accept(self, text: str) -> bool:
        token = self.token
        if token.kind in ("identifier", "operator", "symbol") and token.text.upper() == text:
            self.index += 1
            return True
        return False

    def expect(self, text: str) -> None:
        if not self.accept(text):
            raise QuerySyntaxError(f"Expected {text} at offset {self.token.offset}")

    def identifier(self) -> str:
        token = self.token
        if token.kind != "identifier" or token.text.upper() in _RESERVED:
            raise QuerySyntaxError(f"Expected an identifier at offset {token.offset}")
        self.index += 1
        return token.text

    def literal(self) -> Value:
        token = self.token
        if token.kind == "string":
            self.index += 1
            return token.text[1:-1].replace("''", "'")
        if token.kind == "identifier" and token.text.upper() in ("TRUE", "FALSE"):
            self.index += 1
            return token.text.upper() == "TRUE"
        if token.kind == "number":
            self.index += 1
            try:
                if not any(char in token.text for char in ".eE"):
                    return int(token.text)
                value = float(token.text)
                if math.isfinite(value):
                    return value
            except ValueError as exc:
                raise QuerySyntaxError("Invalid numeric literal") from exc
        raise QuerySyntaxError(
            f"Expected a finite number, quoted string, or bool at {token.offset}"
        )

    def comparison(self) -> tuple[str, Value]:
        if self.token.kind != "operator":
            raise QuerySyntaxError(f"Expected a comparison at offset {self.token.offset}")
        operator = self.token.text
        self.index += 1
        return operator, self.literal()

    def parse(self) -> ParsedQuery:
        self.expect("SELECT")
        columns: list[str] = []
        if not self.accept("*"):
            columns.append(self.identifier())
            while self.accept(","):
                columns.append(self.identifier())
            if len(set(columns)) != len(columns):
                raise QuerySyntaxError("Repeated projection columns are unsupported")
        self.expect("FROM")
        table = self.identifier()
        column: str | None = None
        value: Value = None
        operator = "="
        low: Value = None
        high: Value = None
        include_low = include_high = True
        if self.accept("WHERE"):
            column = self.identifier()
            if self.accept("BETWEEN"):
                low = self.literal()
                self.expect("AND")
                high = self.literal()
                operator = "range"
            else:
                first_op, value = self.comparison()
                if first_op != "=":
                    operator = "range"
                    bounds = [(first_op, value)]
                    value = None
                    if self.accept("AND"):
                        other = self.identifier()
                        if other != column:
                            raise QuerySyntaxError("Both bounds must filter the same column")
                        bounds.append(self.comparison())
                    directions: set[str] = set()
                    for bound_op, bound in bounds:
                        direction = "low" if bound_op in (">", ">=") else "high"
                        if bound_op == "=" or direction in directions:
                            raise QuerySyntaxError("Expected one lower and one upper bound")
                        directions.add(direction)
                        if direction == "low":
                            low, include_low = bound, bound_op == ">="
                        else:
                            high, include_high = bound, bound_op == "<="
        limit = None
        if self.accept("LIMIT"):
            if self.token.kind != "number" or not re.fullmatch(r"[0-9]+", self.token.text):
                raise QuerySyntaxError("LIMIT requires a nonnegative integer")
            try:
                limit = int(self.token.text)
            except ValueError as exc:
                raise QuerySyntaxError("Invalid LIMIT value") from exc
            self.index += 1
        self.accept(";")
        if self.token.kind != "end":
            raise QuerySyntaxError(f"Unexpected input at offset {self.token.offset}")
        return ParsedQuery(
            "SELECT",
            table,
            tuple(columns),
            column,
            value,
            operator,
            low,
            high,
            include_low,
            include_high,
            limit,
        )


def parse(statement: str) -> ParsedQuery:
    """Reject unsupported clauses and extra statements; quoted text remains inert."""
    return _Parser(statement).parse()
