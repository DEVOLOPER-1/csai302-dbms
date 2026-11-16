"""Minimal CLI entry point for dbcore status reporting (Milestones M1 and M2)."""

from __future__ import annotations

import argparse
from collections.abc import Sequence

from dbcore import __version__


def main(argv: Sequence[str] | None = None) -> int:
    """Run the dbcore CLI."""
    parser = argparse.ArgumentParser(
        prog="dbcore",
        description="Custom DBMS engine CLI (scaffolding only for M1 and M2).",
    )
    parser.add_argument("--version", action="store_true", help="Print engine version and exit.")
    args = parser.parse_args(list(argv) if argv is not None else None)
    if args.version:
        print(f"dbcore {__version__}")
        return 0
    print(f"dbcore {__version__}: scaffolding initialized (M1 storage and M2 indexing not built).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
