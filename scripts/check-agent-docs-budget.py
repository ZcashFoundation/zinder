#!/usr/bin/env python3
"""Fail if AGENTS.md or CLAUDE.md exceeds the always-on instruction byte budget."""

import argparse
from pathlib import Path
import sys

DEFAULT_MAX_BYTES = 22_000
TARGET_FILES = ("AGENTS.md", "CLAUDE.md")


def check_budget(root: Path, max_bytes: int = DEFAULT_MAX_BYTES) -> list[str]:
    errors: list[str] = []
    for name in TARGET_FILES:
        path = root / name
        if not path.is_file():
            errors.append(f"{name}: missing required instruction file")
            continue
        size = path.stat().st_size
        if size > max_bytes:
            errors.append(
                f"{name}: {size} bytes exceeds budget of {max_bytes} bytes"
            )
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        type=Path,
        default=Path(__file__).resolve().parent.parent,
        help="Repository root directory",
    )
    parser.add_argument(
        "--max-bytes",
        type=int,
        default=DEFAULT_MAX_BYTES,
        help="Maximum allowed size in bytes per file",
    )
    args = parser.parse_args(argv)

    errors = check_budget(args.root, args.max_bytes)
    if errors:
        for error in errors:
            print(error, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
