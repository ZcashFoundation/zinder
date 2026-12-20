#!/usr/bin/env python3
"""Shared Rust source scanning helpers for repository hygiene scripts."""

from __future__ import annotations

from pathlib import Path
import re

REPOSITORY_ROOT = Path(__file__).resolve().parent.parent

SOURCE_ROOTS = ("crates", "services", "plugins")

FN_START_RE = re.compile(
    r"^\s*(?:pub(?:\([^)]*\))?\s+)?(?:const\s+)?(?:async\s+)?(?:unsafe\s+)?fn\s+([A-Za-z0-9_]+)\b"
)
CFG_ATTR_RE = re.compile(r"^#\[cfg\((.*)\)\]$")
WHERE_CLAUSE_RE = re.compile(r"\bwhere\b")


def is_test_file(rel_posix: str) -> bool:
    """Return True if `rel_posix` is a test file or sits under a `tests/` directory."""
    parts = rel_posix.split("/")
    if "tests" in parts:
        return True
    name = parts[-1]
    return name == "tests.rs" or name.endswith("_tests.rs")


def is_test_or_example_path(rel_posix: str) -> bool:
    """Return True if `rel_posix` belongs to tests, examples, benches, or testkit."""
    parts = rel_posix.split("/")
    if is_test_file(rel_posix):
        return True
    if "examples" in parts or "benches" in parts:
        return True
    return rel_posix.startswith("crates/zinder-testkit/")


def iter_production_rust_files(
    root: Path, roots: tuple[str, ...] = SOURCE_ROOTS
) -> list[Path]:
    """Yield sorted production `.rs` files under `roots`."""
    files: list[Path] = []
    for base in roots:
        base_dir = root / base
        if not base_dir.is_dir():
            continue
        for path in sorted(base_dir.rglob("*.rs")):
            rel = path.relative_to(root).as_posix()
            if not is_test_or_example_path(rel):
                files.append(path)
    return files


def strip_comment(line: str) -> str:
    """Strip a trailing `//` comment while ignoring `//` inside string literals."""
    in_str = False
    escaped = False
    for idx, ch in enumerate(line):
        if escaped:
            escaped = False
            continue
        if ch == "\\" and in_str:
            escaped = True
            continue
        if ch == '"':
            in_str = not in_str
            continue
        if not in_str and ch == "/" and idx + 1 < len(line) and line[idx + 1] == "/":
            return line[:idx]
    return line


def strip_comments_and_strings(line: str) -> str:
    """Return `line` with `//` comments and string/char literal contents blanked out.

    Used for counting delimiters (`{`, `}`, `(`, `)`, `[`, `]`) without being
    confused by delimiters inside string or character literals.
    """
    code = strip_comment(line)
    out: list[str] = []
    i = 0
    n = len(code)
    in_str = False
    escaped = False
    while i < n:
        ch = code[i]
        if in_str:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_str = False
                out.append('"')
            i += 1
            continue
        if ch == '"':
            in_str = True
            out.append('"')
            i += 1
            continue
        # Handle single-character literals such as `'{'` or `'\''` without
        # mistaking Rust lifetimes (`'a`, `'static`) for char literals.
        if ch == "'":
            if i + 2 < n and code[i + 1] != "\\" and code[i + 2] == "'":
                out.append("''")
                i += 3
                continue
            if i + 3 < n and code[i + 1] == "\\" and code[i + 3] == "'":
                out.append("''")
                i += 4
                continue
        out.append(ch)
        i += 1
    return "".join(out)


def _split_top_level_commas(expr: str) -> list[str]:
    parts: list[str] = []
    depth = 0
    start = 0
    for idx, ch in enumerate(expr):
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth = max(0, depth - 1)
        elif ch == "," and depth == 0:
            parts.append(expr[start:idx].strip())
            start = idx + 1
    tail = expr[start:].strip()
    if tail:
        parts.append(tail)
    return parts


def _is_test_only_cfg_expr(expr: str) -> bool:
    expr = expr.strip()
    if expr == "test":
        return True
    if expr.startswith("all(") and expr.endswith(")"):
        inner = expr[4:-1]
        return any(_is_test_only_cfg_expr(arg) for arg in _split_top_level_commas(inner))
    return False


def is_cfg_test_attr(stripped_line: str) -> bool:
    """Return True iff `stripped_line` is a test-only `#[cfg(...)]` attribute.

    Returns True for `#[cfg(test)]` and `#[cfg(all(..., test, ...))]`.
    Returns False for `#[cfg(not(test))]`, `#[cfg(any(test, ...))]`, and
    `#[cfg(all(not(test), ...))]`.
    """
    match = CFG_ATTR_RE.match(stripped_line)
    if not match:
        return False
    return _is_test_only_cfg_expr(match.group(1))


def production_lines(text: str) -> list[tuple[int, str]]:
    """Return `(line_no, line)` pairs outside `#[cfg(test)]` items/modules.

    Correctly handles:
    - `#[cfg(test)]` modules, functions, impls, structs, and enums
    - `;`-terminated items (`mod tests;`, `use ...;`, `const ...;`)
    - `,`-terminated struct fields, enum variants, tuple fields, and match arms
    - multi-line function signatures and `where` clauses before `{`
    - `#[cfg(not(test))]` and `#[cfg(any(test, ...))]`, which remain production
    """
    lines = text.splitlines()
    result: list[tuple[int, str]] = []
    state = "normal"  # "normal" | "waiting_for_item" | "in_item"
    brace_depth = 0
    paren_depth = 0
    bracket_depth = 0
    attr_bracket_depth = 0
    saw_open_brace = False
    in_where_clause = False

    for line_no, raw_line in enumerate(lines, 1):
        code = strip_comment(raw_line)
        stripped = code.strip()
        delims = strip_comments_and_strings(raw_line)

        if state == "in_item":
            opens = delims.count("{")
            closes = delims.count("}")
            paren_depth += delims.count("(") - delims.count(")")
            bracket_depth += delims.count("[") - delims.count("]")
            if opens > 0:
                saw_open_brace = True
            brace_depth += opens - closes
            if saw_open_brace:
                if brace_depth <= 0:
                    state = "normal"
                    brace_depth = 0
                    paren_depth = 0
                    bracket_depth = 0
                    saw_open_brace = False
                    in_where_clause = False
            else:
                if WHERE_CLAUSE_RE.search(delims):
                    in_where_clause = True
                if paren_depth <= 0 and bracket_depth <= 0:
                    if stripped.endswith(";") or (
                        not in_where_clause and stripped.endswith(",")
                    ):
                        state = "normal"
                        brace_depth = 0
                        paren_depth = 0
                        bracket_depth = 0
                        saw_open_brace = False
                        in_where_clause = False
            continue

        if state == "waiting_for_item":
            if stripped == "":
                continue
            if attr_bracket_depth > 0:
                attr_bracket_depth += delims.count("[") - delims.count("]")
                continue
            if stripped.startswith("#["):
                attr_bracket_depth = delims.count("[") - delims.count("]")
                continue

            opens = delims.count("{")
            closes = delims.count("}")
            paren_depth = delims.count("(") - delims.count(")")
            bracket_depth = delims.count("[") - delims.count("]")
            in_where_clause = bool(WHERE_CLAUSE_RE.search(delims))

            if opens > 0:
                brace_depth = opens - closes
                if brace_depth > 0:
                    state = "in_item"
                    saw_open_brace = True
                else:
                    state = "normal"
                    brace_depth = 0
                    paren_depth = 0
                    bracket_depth = 0
                    saw_open_brace = False
                    in_where_clause = False
                continue

            if paren_depth <= 0 and bracket_depth <= 0:
                if stripped.endswith(";") or (
                    not in_where_clause and stripped.endswith(",")
                ):
                    state = "normal"
                    paren_depth = 0
                    bracket_depth = 0
                    in_where_clause = False
                    continue

            state = "in_item"
            saw_open_brace = False
            brace_depth = 0
            continue

        if is_cfg_test_attr(stripped):
            state = "waiting_for_item"
            brace_depth = 0
            paren_depth = 0
            bracket_depth = 0
            attr_bracket_depth = 0
            saw_open_brace = False
            in_where_clause = False
            continue

        result.append((line_no, raw_line))

    return result


def extract_functions(text: str) -> list[tuple[str, int, list[tuple[int, str]]]]:
    """Extract `(fn_name, start_line, [(line_no, line), ...])` for Rust functions."""
    lines = [(idx + 1, line) for idx, line in enumerate(text.splitlines())]
    return extract_functions_from_lines(lines)


def extract_production_functions(
    text: str,
) -> list[tuple[str, int, list[tuple[int, str]]]]:
    """Extract `(fn_name, start_line, [(line_no, line), ...])` from production lines."""
    return extract_functions_from_lines(production_lines(text))


def extract_functions_from_lines(
    numbered_lines: list[tuple[int, str]],
) -> list[tuple[str, int, list[tuple[int, str]]]]:
    """Extract `(fn_name, start_line, [(line_no, line), ...])` from numbered lines."""
    functions: list[tuple[str, int, list[tuple[int, str]]]] = []
    i = 0
    total = len(numbered_lines)
    while i < total:
        line_no, raw_line = numbered_lines[i]
        match = FN_START_RE.match(strip_comment(raw_line))
        if not match:
            i += 1
            continue
        fn_name = match.group(1)
        start_line = line_no
        body: list[tuple[int, str]] = []
        depth = 0
        saw_open = False
        j = i
        while j < total:
            cur_no, cur_raw = numbered_lines[j]
            delims = strip_comments_and_strings(cur_raw)
            body.append((cur_no, cur_raw))
            opens = delims.count("{")
            closes = delims.count("}")
            if opens > 0:
                saw_open = True
            depth += opens - closes
            if not saw_open and strip_comment(cur_raw).strip().endswith(";"):
                break
            if saw_open and depth <= 0:
                break
            j += 1
        if saw_open:
            functions.append((fn_name, start_line, body))
        i = j + 1
    return functions
