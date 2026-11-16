"""Scan markdown documentation for banned filler phrases and style violations.

Prints warnings to stdout and exits 0 by default so CI does not fail on prose warnings.
Pass --strict to exit 1 when warnings are found.
"""

from __future__ import annotations

import argparse
import re
from pathlib import Path

BANNED_WORDS = (
    "pivotal",
    "crucial",
    "robust",
    "seamless",
    "comprehensive",
    "leverage",
    "delve",
    "tapestry",
    "landscape",
    "testament",
    "plays a key role",
    "rich",
    "powerful",
    "cutting-edge",
)

HEDGING_PATTERNS = (
    r"\bmay\b",
    r"\bcould potentially\b",
    r"\bit'?s worth noting\b",
)

BOILERPLATE_PATTERNS = (
    r"\bnot just\b.*\bbut\b",
    r"\bin summary\b",
    r"\bchallenges and future directions\b",
)

EMOJI_RE = re.compile(r"[\U0001F300-\U0001FAFF\u2600-\u27BF]")
EM_DASH = "\u2014"


def collect_markdown_files(root: Path) -> list[Path]:
    """Return README.md and markdown files under docs/, data/, and notebooks/."""
    files: list[Path] = []
    readme = root / "README.md"
    if readme.exists():
        files.append(readme)
    for subdir in ("docs", "data", "notebooks"):
        target = root / subdir
        if target.exists():
            for path in sorted(target.rglob("*.md")):
                if "knowledge_base" in path.parts:
                    continue
                files.append(path)
    return files


def check_file(path: Path) -> list[str]:
    """Return human-readable style warnings for a single markdown file."""
    warnings: list[str] = []
    text = path.read_text(encoding="utf-8")
    in_code_block = False
    bold_count = 0

    for lineno, line in enumerate(text.splitlines(), start=1):
        stripped = line.strip()
        if stripped.startswith("```"):
            in_code_block = not in_code_block
            continue
        if in_code_block:
            continue

        lowered = line.lower()
        for word in BANNED_WORDS:
            if re.search(rf"\b{re.escape(word)}\b", lowered):
                warnings.append(f"{path}:{lineno}: banned phrase '{word}'")

        for pattern in HEDGING_PATTERNS:
            if re.search(pattern, lowered):
                warnings.append(f"{path}:{lineno}: hedging pattern '{pattern}'")

        for pattern in BOILERPLATE_PATTERNS:
            if re.search(pattern, lowered):
                warnings.append(f"{path}:{lineno}: boilerplate pattern '{pattern}'")

        if EM_DASH in line:
            warnings.append(f"{path}:{lineno}: em dash found; prefer period or comma")

        if EMOJI_RE.search(line):
            warnings.append(f"{path}:{lineno}: emoji found")

        if re.match(r"^(?:\s{2,}|\t+)[-*+]\s", line):
            warnings.append(f"{path}:{lineno}: nested bullet exceeds one level")

        bold_count += len(re.findall(r"\*\*[^*]+\*\*", line))

    if bold_count > 2:
        warnings.append(f"{path}: bold formatting used {bold_count} times (limit is 2)")

    return warnings


def main() -> int:
    """Run style checks over repository markdown documentation."""
    parser = argparse.ArgumentParser(description="Check markdown documentation style.")
    parser.add_argument(
        "--strict",
        action="store_true",
        help="Exit non-zero if any style warning is found.",
    )
    args = parser.parse_args()

    root = Path(__file__).resolve().parents[1]
    all_warnings: list[str] = []
    for md_file in collect_markdown_files(root):
        all_warnings.extend(check_file(md_file.relative_to(root)))

    for warning in all_warnings:
        print(f"WARN: {warning}")

    if not all_warnings:
        print("Docs style check: 0 warnings.")
    else:
        print(f"Docs style check: {len(all_warnings)} warning(s).")

    return 1 if (args.strict and all_warnings) else 0


if __name__ == "__main__":
    raise SystemExit(main())
