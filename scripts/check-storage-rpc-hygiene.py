#!/usr/bin/env python3
"""Reject storage, blocking-pool, and role-execution test port regressions.

Rules enforced:
1. Reject non-test `try_catch_up` / `try_catch_up_with_primary` calls under
   `plugins/*/src/grpc/` outside an explicit allowlist pending follow-up work.
2. Flag `reason = "...dedicated OS thread..."` allow attributes in functions
   using `spawn_blocking` (or files using `spawn_blocking` without spawning an
   explicit `std::thread`) outside an explicit allowlist pending follow-up work.
3. Flag hardcoded default loopback ports (`9100`, `9102`, `9105`-`9111`,
   `9067`-`9070`) or omitted `[ops]` / `[ingest_control]` sections in
   role-execution tests and their ingest TOML config helpers.
"""

from __future__ import annotations

import argparse
from pathlib import Path
import re
import sys

REPOSITORY_ROOT = Path(__file__).resolve().parent.parent

# Legacy RPC catch-up sites (cleared after #1494).
RPC_TRY_CATCH_UP_ALLOWLIST: set[str] = set()

# Legacy misleading "dedicated OS thread" allow sites in spawn_blocking paths
# (cleared after #1491).
DEDICATED_OS_THREAD_ALLOWLIST: set[str] = set()

DEFAULT_LOOPBACK_PORTS = (
    "9100",
    "9102",
    "9105",
    "9106",
    "9107",
    "9108",
    "9109",
    "9110",
    "9111",
    "9067",
    "9068",
    "9069",
    "9070",
)
DEFAULT_PORT_RE = re.compile(
    r"127\.0\.0\.1:(?:" + "|".join(DEFAULT_LOOPBACK_PORTS) + r")\b"
)
TRY_CATCH_UP_RE = re.compile(r"\btry_catch_up(?:_with_primary)?\s*\(")
FN_START_RE = re.compile(
    r"^\s*(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?(?:unsafe\s+)?fn\s+([A-Za-z0-9_]+)\b"
)
ROLE_EXEC_RE = re.compile(
    r"\b(?:execute_ingest|run_ingest|zinder_ingest_command|zinder_role_tokio_command)\s*\("
)
NON_EXEC_CLI_FLAGS = ("--print-config", "--version", "--help", "healthcheck")


def is_test_file(rel_posix: str) -> bool:
    parts = rel_posix.split("/")
    if "tests" in parts:
        return True
    name = parts[-1]
    return name == "tests.rs" or name.endswith("_tests.rs")


def strip_comment(line: str) -> str:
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


def production_lines(text: str) -> list[tuple[int, str]]:
    """Return `(line_no, line)` pairs outside `#[cfg(test)]` items/modules."""
    lines = text.splitlines()
    result: list[tuple[int, str]] = []
    in_test_item = False
    waiting_for_test_body = False
    brace_depth = 0
    saw_open_brace = False

    for line_no, raw_line in enumerate(lines, 1):
        code = strip_comment(raw_line)
        stripped = code.strip()

        if in_test_item:
            opens = code.count("{")
            closes = code.count("}")
            if opens > 0:
                saw_open_brace = True
            brace_depth += opens - closes
            if saw_open_brace and brace_depth <= 0:
                in_test_item = False
                saw_open_brace = False
                brace_depth = 0
            continue

        if waiting_for_test_body:
            if stripped == "" or stripped.startswith("#["):
                continue
            if stripped.endswith(";") and "{" not in stripped:
                waiting_for_test_body = False
                continue
            opens = code.count("{")
            closes = code.count("}")
            if opens > 0:
                brace_depth = opens - closes
                waiting_for_test_body = False
                if brace_depth > 0:
                    in_test_item = True
                    saw_open_brace = True
                continue
            in_test_item = True
            saw_open_brace = False
            brace_depth = 0
            continue

        if re.match(r"^#\[cfg\((?:.*\b)?test(?:\b.*)?\)\]$", stripped):
            waiting_for_test_body = True
            continue

        result.append((line_no, raw_line))

    return result


def extract_functions(text: str) -> list[tuple[str, int, list[tuple[int, str]]]]:
    """Extract `(fn_name, start_line, [(line_no, line), ...])` for Rust functions."""
    lines = text.splitlines()
    functions: list[tuple[str, int, list[tuple[int, str]]]] = []
    i = 0
    total = len(lines)
    while i < total:
        match = FN_START_RE.match(strip_comment(lines[i]))
        if not match:
            i += 1
            continue
        fn_name = match.group(1)
        start_line = i + 1
        body: list[tuple[int, str]] = []
        depth = 0
        saw_open = False
        j = i
        while j < total:
            code = strip_comment(lines[j])
            body.append((j + 1, lines[j]))
            opens = code.count("{")
            closes = code.count("}")
            if opens > 0:
                saw_open = True
            depth += opens - closes
            if not saw_open and code.strip().endswith(";"):
                break
            if saw_open and depth <= 0:
                break
            j += 1
        if saw_open:
            functions.append((fn_name, start_line, body))
        i = j + 1
    return functions


def check_rpc_try_catch_up(root: Path) -> list[str]:
    errors: list[str] = []
    plugins_dir = root / "plugins"
    if not plugins_dir.is_dir():
        return errors

    seen: set[Path] = set()
    for grpc_dir in sorted(plugins_dir.glob("*/src/grpc")):
        if not grpc_dir.is_dir():
            continue
        for path in sorted(grpc_dir.rglob("*.rs")):
            if path in seen:
                continue
            seen.add(path)
            rel = path.relative_to(root).as_posix()
            if is_test_file(rel) or rel in RPC_TRY_CATCH_UP_ALLOWLIST:
                continue
            for line_no, raw_line in production_lines(path.read_text(encoding="utf-8")):
                if TRY_CATCH_UP_RE.search(strip_comment(raw_line)):
                    errors.append(
                        f"rpc-try-catch-up: {rel}:{line_no}: "
                        "do not call `try_catch_up` or `try_catch_up_with_primary` "
                        "on a gRPC request path"
                    )
    return errors


def check_dedicated_os_thread_reasons(root: Path) -> list[str]:
    errors: list[str] = []
    for base in ("crates", "services", "plugins", "tools"):
        base_dir = root / base
        if not base_dir.is_dir():
            continue
        for path in sorted(base_dir.rglob("*.rs")):
            rel = path.relative_to(root).as_posix()
            if rel in DEDICATED_OS_THREAD_ALLOWLIST:
                continue
            text = path.read_text(encoding="utf-8")
            if "dedicated os thread" not in text.lower():
                continue
            prod_text = "\n".join(
                strip_comment(line) for _, line in production_lines(text)
            )
            file_has_spawn_blocking = "spawn_blocking" in prod_text
            file_spawns_os_thread = (
                "std::thread::spawn" in prod_text
                or "std::thread::Builder" in prod_text
                or "thread::Builder" in prod_text
            )
            for fn_name, _start_line, body in extract_functions(text):
                code_lines = [(ln, strip_comment(line)) for ln, line in body]
                code_text = "\n".join(line for _, line in code_lines)
                if "dedicated os thread" not in code_text.lower():
                    continue
                fn_has_spawn_blocking = "spawn_blocking" in code_text
                fn_spawns_os_thread = (
                    "std::thread::spawn" in code_text
                    or "std::thread::Builder" in code_text
                    or "thread::Builder" in code_text
                )
                if fn_has_spawn_blocking or (
                    file_has_spawn_blocking
                    and not fn_spawns_os_thread
                    and not file_spawns_os_thread
                ):
                    for line_no, code_line in code_lines:
                        if "dedicated os thread" in code_line.lower():
                            errors.append(
                                f"spawn-blocking-dedicated-thread: {rel}:{line_no}: "
                                f"function `{fn_name}` claims \"dedicated OS thread\" "
                                "while running on `spawn_blocking`"
                            )
    return errors


def check_role_execution_test_ports(root: Path) -> list[str]:
    errors: list[str] = []
    for base in ("services", "plugins"):
        base_dir = root / base
        if not base_dir.is_dir():
            continue
        for path in sorted(base_dir.rglob("*.rs")):
            rel = path.relative_to(root).as_posix()
            text = path.read_text(encoding="utf-8")
            if not is_test_file(rel) and "#[cfg(test)]" not in text:
                continue

            functions = extract_functions(text)
            by_name = {
                fn_name: (start_line, body, "\n".join(line for _, line in body))
                for fn_name, start_line, body in functions
            }

            # Seed with functions that actually execute a role (not --print-config/--version/--help).
            role_exec_fns: set[str] = set()
            for fn_name, (_start_line, _body, body_text) in by_name.items():
                is_non_exec_cli = any(flag in body_text for flag in NON_EXEC_CLI_FLAGS)
                if ROLE_EXEC_RE.search(body_text) and not is_non_exec_cli:
                    role_exec_fns.add(fn_name)

            # Follow same-file helper calls transitively from role-execution tests.
            checked_fns = set(role_exec_fns)
            callers_of: dict[str, set[str]] = {name: set() for name in by_name}
            pending = list(role_exec_fns)
            while pending:
                caller = pending.pop()
                caller_text = by_name[caller][2]
                for candidate in by_name:
                    if candidate == caller:
                        continue
                    if re.search(rf"\b{re.escape(candidate)}\s*\(", caller_text):
                        callers_of[candidate].add(caller)
                        if candidate not in checked_fns:
                            checked_fns.add(candidate)
                            pending.append(candidate)

            for fn_name, start_line, body in functions:
                if fn_name not in checked_fns:
                    continue
                body_text = by_name[fn_name][2]

                for line_no, raw_line in body:
                    if DEFAULT_PORT_RE.search(raw_line):
                        errors.append(
                            f"test-role-ports: {rel}:{line_no}: "
                            f"role-execution test/helper `{fn_name}` hardcodes a "
                            "default loopback port; bind `127.0.0.1:0` or `\"none\"`"
                        )

                writes_ingest_toml = (
                    "[network]" in body_text
                    and "[storage]" in body_text
                    and "[ingest]" in body_text
                )
                if writes_ingest_toml:
                    combined_context = body_text + "\n" + "\n".join(
                        by_name[c][2] for c in callers_of.get(fn_name, ())
                    )
                    has_ingest_control = (
                        "[ingest_control]" in combined_context
                        or "ZINDER_INGEST_CONTROL__LISTEN_ADDR" in combined_context
                    )
                    has_ops = (
                        "[ops]" in combined_context
                        or "ZINDER_OPS__LISTEN_ADDR" in combined_context
                    )
                    if not has_ingest_control or not has_ops:
                        missing = []
                        if not has_ingest_control:
                            missing.append("[ingest_control]")
                        if not has_ops:
                            missing.append("[ops]")
                        errors.append(
                            f"test-role-ports: {rel}:{start_line}: "
                            f"ingest test config `{fn_name}` omits "
                            f"{' and '.join(missing)}; set `127.0.0.1:0` or `\"none\"`"
                        )
    return errors


def check(root: Path) -> list[str]:
    return (
        check_rpc_try_catch_up(root)
        + check_dedicated_os_thread_reasons(root)
        + check_role_execution_test_ports(root)
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        type=Path,
        default=REPOSITORY_ROOT,
        help="Workspace root to scan (defaults to repository root).",
    )
    args = parser.parse_args(argv)
    errors = check(args.root.resolve())
    for error in errors:
        print(error, file=sys.stderr)
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
