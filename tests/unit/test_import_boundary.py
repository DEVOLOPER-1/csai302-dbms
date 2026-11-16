"""Enforce architectural import boundaries for the domain-neutral dbcore engine."""

from __future__ import annotations

import ast
from pathlib import Path

DBCORE_DIR = Path(__file__).resolve().parents[2] / "src" / "dbcore"
FORBIDDEN_PREFIXES = (
    "ticketdesk",
    "sqlite3",
    "duckdb",
    "psycopg",
    "psycopg2",
    "pymysql",
    "pymongo",
    "sqlalchemy",
)


def _imported_roots(file_path: Path) -> list[tuple[int, str]]:
    tree = ast.parse(file_path.read_text(encoding="utf-8"), filename=str(file_path))
    found: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                found.append((node.lineno, alias.name.split(".")[0]))
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            found.append((node.lineno, node.module.split(".")[0]))
    return found


def test_dbcore_has_no_forbidden_imports() -> None:
    violations: list[str] = []
    for py_file in sorted(DBCORE_DIR.rglob("*.py")):
        for lineno, root in _imported_roots(py_file):
            if root in FORBIDDEN_PREFIXES:
                rel = py_file.relative_to(DBCORE_DIR.parent)
                violations.append(f"{rel}:{lineno} imports forbidden module {root!r}")
    assert not violations, "Import boundary violation(s):\n" + "\n".join(violations)
