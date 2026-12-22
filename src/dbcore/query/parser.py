"""Safe M2 and opt-in M3 SQL grammars with typed ASTs and no code evaluation."""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, field
from typing import Protocol

from dbcore.errors import QuerySyntaxError
from dbcore.types import Value


class JoinFields(Protocol):
    """Read-only join shape shared with the optimizer's structural AST clients."""

    @property
    def join_type(self) -> str: ...

    @property
    def table_name(self) -> str: ...

    @property
    def left_col(self) -> str: ...

    @property
    def right_col(self) -> str: ...


class OrderByFields(Protocol):
    """Read-only order key shape; concrete parsing returns OrderBySpec objects."""

    @property
    def column(self) -> str: ...

    @property
    def descending(self) -> bool: ...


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
    table_alias: str | None = field(default=None)
    joins: tuple[JoinFields, ...] = field(default=())
    predicates: tuple[Predicate, ...] = field(default=())
    predicate_groups: tuple[tuple[Predicate, ...], ...] = field(default=())
    group_by: tuple[str, ...] = field(default=())
    aggregates: tuple[AggregateExpr, ...] = field(default=())
    order_by: tuple[OrderByFields, ...] = field(default=())
    explain: bool = field(default=False)
    projections: tuple[ProjectionExpr, ...] = field(default=())
    select_items: tuple[ProjectionExpr | AggregateExpr, ...] = field(default=())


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


def parse(statement: str, *, extended: bool = False) -> ParsedQuery:
    """Reject unsupported clauses and extra statements; quoted text remains inert."""
    return parse_extended(statement) if extended else _Parser(statement).parse()


@dataclass(frozen=True)
class JoinClause:
    """Equijoin edge; qualified names are resolved by the M3 planner."""

    join_type: str
    table_name: str
    alias: str | None
    left_col: str
    right_col: str


JoinSpec = JoinClause


@dataclass(frozen=True)
class Predicate:
    """One comparison; NULL comparisons evaluate to UNKNOWN and fail WHERE."""

    column: str
    op: str
    value: Value = None
    low: Value = None
    high: Value = None


@dataclass(frozen=True)
class AggregateExpr:
    func: str
    column: str
    alias: str | None = None
    expression: ScalarExpr | None = None

    @property
    def output_name(self) -> str:
        return self.alias or f"{self.func}({self.column})"


@dataclass(frozen=True)
class ScalarExpr:
    """Safe arithmetic AST; identifier, literal, or binary + - * /."""

    kind: str
    text: str = ""
    value: Value = None
    left: ScalarExpr | None = None
    right: ScalarExpr | None = None

    def column_names(self) -> tuple[str, ...]:
        if self.kind == "column":
            return (self.text,)
        if self.left is None or self.right is None:
            return ()
        return tuple(dict.fromkeys((*self.left.column_names(), *self.right.column_names())))


@dataclass(frozen=True)
class OrderBySpec:
    column: str
    descending: bool = False


@dataclass(frozen=True)
class ProjectionExpr:
    column: str
    alias: str | None = None


_M3_TOKEN = re.compile(
    r"(?P<space>\s+)|(?P<string>'(?:''|[^'])*')|"
    r"(?P<number>(?:\d+\.\d*|\.\d+|\d+)(?:[eE][+-]?\d+)?)|"
    r"(?P<identifier>[A-Za-z_][A-Za-z0-9_]*)|"
    r"(?P<operator>>=|<=|!=|<>|=|>|<)|(?P<symbol>[*,;.()+/-])"
)
_M3_RESERVED = _RESERVED | {
    "EXPLAIN",
    "INNER",
    "LEFT",
    "OUTER",
    "ON",
    "ASC",
    "DESC",
    "COUNT",
    "SUM",
    "AVG",
    "MIN",
    "MAX",
    "DELETE",
    "DROP",
    "UPDATE",
    "INSERT",
    "RIGHT",
    "FULL",
    "CROSS",
    "DISTINCT",
    "DATE",
}


class _ExtendedParser(_Parser):
    """Bounded M3 grammar: OR of AND groups, equijoins, and column aggregates.

    Aggregate arithmetic uses a safe scalar AST. No function calls, subqueries,
    date arithmetic or code evaluation; effective TPC-H dates are literals.
    """

    def __init__(self, statement: str) -> None:
        if not isinstance(statement, str):
            raise QuerySyntaxError("Statement must be a string")
        self.tokens = []
        offset = 0
        while offset < len(statement):
            match = _M3_TOKEN.match(statement, offset)
            if match is None:
                raise QuerySyntaxError(f"Invalid SQL at offset {offset}")
            kind = match.lastgroup
            assert kind is not None
            if kind != "space":
                self.tokens.append(_Token(kind, match.group(), offset))
            offset = match.end()
        self.tokens.append(_Token("end", "", offset))
        self.index = 0

    def identifier(self) -> str:
        token = self.token
        if token.kind != "identifier" or token.text.upper() in _M3_RESERVED:
            raise QuerySyntaxError(f"Expected identifier at {token.offset}")
        self.index += 1
        return token.text

    def column(self) -> str:
        name = self.identifier()
        if self.accept("."):
            name += "." + self.identifier()
        return name

    def alias(self) -> str | None:
        return self.identifier() if self.accept("AS") else None

    def literal(self) -> Value:
        if self.accept("DATE"):
            if self.token.kind != "string":
                raise QuerySyntaxError("DATE requires a quoted ISO date")
            value = super().literal()
            if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
                raise QuerySyntaxError("DATE requires YYYY-MM-DD")
            from datetime import date

            try:
                date.fromisoformat(value)
            except ValueError as exc:
                raise QuerySyntaxError("Invalid DATE") from exc
            return value
        sign = -1 if self.accept("-") else 1
        positive = self.accept("+") if sign == 1 else False
        if sign == -1 or positive:
            if self.token.kind != "number":
                raise QuerySyntaxError("Sign requires a number")
            value = super().literal()
            assert isinstance(value, (int, float))
            return sign * value
        return super().literal()

    def expression(self, minimum: int = 0) -> ScalarExpr:
        if self.accept("("):
            left = self.expression()
            self.expect(")")
        elif self.token.kind == "number" or self.token.text in {"+", "-"}:
            left = ScalarExpr("literal", value=self.literal())
        else:
            left = ScalarExpr("column", self.column())
        while self.token.text in {"+", "-", "*", "/"}:
            op = self.token.text
            precedence = 2 if op in {"*", "/"} else 1
            if precedence < minimum:
                break
            self.index += 1
            left = ScalarExpr(op, left=left, right=self.expression(precedence + 1))
        return left

    def predicate(self) -> Predicate:
        column = self.column()
        if self.accept("BETWEEN"):
            low = self.literal()
            self.expect("AND")
            return Predicate(column, "BETWEEN", low=low, high=self.literal())
        op, value = self.comparison()
        return Predicate(column, "!=" if op == "<>" else op, value)

    def parse(self) -> ParsedQuery:
        explain = self.accept("EXPLAIN")
        self.expect("SELECT")
        projections: list[ProjectionExpr] = []
        aggregates: list[AggregateExpr] = []
        output_order: list[str] = []
        select_items: list[ProjectionExpr | AggregateExpr] = []
        star = self.accept("*")
        if not star:
            while True:
                func = self.token.text.upper()
                if func in {"COUNT", "SUM", "AVG", "MIN", "MAX"}:
                    self.index += 1
                    self.expect("(")
                    begin = self.index
                    if self.accept("*"):
                        col, expression = "*", None
                    else:
                        expression = self.expression()
                        col = " ".join(t.text for t in self.tokens[begin : self.index])
                        if expression.kind == "column":
                            col, expression = expression.text, None
                    self.expect(")")
                    if col == "*" and func != "COUNT":
                        raise QuerySyntaxError("Only COUNT accepts *")
                    agg = AggregateExpr(func, col, self.alias(), expression)
                    select_items.append(agg)
                    aggregates.append(agg)
                    output_order.append(agg.output_name)
                else:
                    col = self.column()
                    projection = ProjectionExpr(col, self.alias())
                    projections.append(projection)
                    select_items.append(projection)
                    output_order.append(projection.alias or col)
                if not self.accept(","):
                    break
            if len(output_order) != len(set(output_order)):
                raise QuerySyntaxError("Duplicate output names require distinct aliases")
        self.expect("FROM")
        table = self.identifier()
        alias = self.alias()
        joins: list[JoinClause] = []
        table_names = {alias or table}
        while self.token.text.upper() in {"JOIN", "INNER", "LEFT"}:
            kind = "LEFT" if self.accept("LEFT") else "INNER"
            if kind == "LEFT":
                self.accept("OUTER")
            else:
                self.accept("INNER")
            self.expect("JOIN")
            name = self.identifier()
            other_alias = self.alias()
            if (other_alias or name) in table_names:
                raise QuerySyntaxError("Repeated table reference requires a unique alias")
            table_names.add(other_alias or name)
            self.expect("ON")
            left = self.column()
            self.expect("=")
            joins.append(JoinClause(kind, name, other_alias, left, self.column()))
        groups: list[tuple[Predicate, ...]] = []
        if self.accept("WHERE"):
            group = [self.predicate()]
            while True:
                if self.accept("AND"):
                    group.append(self.predicate())
                elif self.accept("OR"):
                    groups.append(tuple(group))
                    group = [self.predicate()]
                else:
                    break
            groups.append(tuple(group))
        group_by: list[str] = []
        if self.accept("GROUP"):
            self.expect("BY")
            group_by.append(self.column())
            while self.accept(","):
                group_by.append(self.column())
            if len(group_by) != len(set(group_by)):
                raise QuerySyntaxError("Repeated grouping column")
        if (aggregates or group_by) and (
            star or any(p.column not in group_by for p in projections)
        ):
            raise QuerySyntaxError("Non-aggregate projections must appear in GROUP BY")
        orders: list[OrderBySpec] = []
        if self.accept("ORDER"):
            self.expect("BY")
            while True:
                name = self.column()
                descending = self.accept("DESC")
                if not descending:
                    self.accept("ASC")
                orders.append(OrderBySpec(name, descending))
                if not self.accept(","):
                    break
        limit = None
        if self.accept("LIMIT"):
            if self.token.kind != "number" or not re.fullmatch(r"[0-9]+", self.token.text):
                raise QuerySyntaxError("LIMIT requires a nonnegative integer")
            limit = int(self.token.text)
            self.index += 1
        self.accept(";")
        if self.token.kind != "end":
            raise QuerySyntaxError(f"Unexpected input at {self.token.offset}")
        return ParsedQuery(
            "SELECT",
            table,
            tuple(p.column for p in projections),
            predicate_op="m3",
            limit=limit,
            table_alias=alias,
            joins=tuple(joins),
            predicates=tuple(p for group in groups for p in group),
            predicate_groups=tuple(groups),
            group_by=tuple(group_by),
            aggregates=tuple(aggregates),
            order_by=tuple(orders),
            explain=explain,
            projections=tuple(projections),
            select_items=tuple(select_items),
        )


def parse_extended(statement: str) -> ParsedQuery:
    """Parse M3 SQL explicitly; parse() keeps the unchanged M2 executor contract.

    predicate_groups is disjunctive normal form: OR between groups, AND inside
    each group. BETWEEN consumes its own AND. Parenthesized WHERE expressions
    and implicit aliases are intentionally outside this bounded grammar.
    """
    return _ExtendedParser(statement).parse()
