#!/usr/bin/env python3
"""Reject transport hygiene regressions in production Rust sources.

Rules enforced over non-test Rust code:
1. Reject `.send_compressed(` outside
   `crates/zinder-runtime/src/public_grpc_server/response_compression.rs` and
   generated protobuf modules (`crates/zinder-proto/generated/`).
2. Require `set_nodelay(true)` (or `disable_nagle(`) in files that call
   `TcpListener::bind` or `TcpStream::connect` outside an explicit allowlist.
3. Reject `serde_json::Value` in production `crates/zinder-source/src/` and
   `plugins/zinder-cipherscan/src/` outside an explicit allowlist of legacy
   sites pending follow-up refactors.
"""

from __future__ import annotations

import argparse
from pathlib import Path
import re
import sys

REPOSITORY_ROOT = Path(__file__).resolve().parent.parent

SOURCE_ROOTS = ("crates", "services", "plugins")

SEND_COMPRESSED_ALLOWED_FILES = {
    "crates/zinder-runtime/src/public_grpc_server/response_compression.rs",
}
SEND_COMPRESSED_ALLOWED_PREFIXES = (
    "crates/zinder-proto/generated/",
)

# Production files that bind or dial TCP sockets without calling
# `set_nodelay(true)` directly in the same file (for example, listeners passed
# into `public_grpc_server::serving`, `serve_http`, probe dials, or dev-only
# fixtures). Add new entries only with a concrete reason.
TCP_NODELAY_ALLOWLIST = {
    "crates/zinder-runtime/src/ops_endpoint.rs",
    "crates/zinder-source/src/zebra_ready_endpoint.rs",
    "plugins/zinder-cipherscan/src/runtime/mod.rs",
    "plugins/zinder-lightwalletd/src/runtime/listener.rs",
    "services/zinder-query/src/runtime/listener.rs",
    "services/zinder-wallet-projector/src/runtime/mod.rs",
    "services/zinder/src/darkside/mod.rs",
    "services/zinder/src/ops.rs",
    "services/zinder/src/supervisor.rs",
}

VALUE_CHECK_PREFIXES = (
    "crates/zinder-source/src/",
    "plugins/zinder-cipherscan/src/",
)

# Legacy production files that still reference `serde_json::Value` pending a
# sibling refactor PR. Do not add new files here.
SERDE_VALUE_ALLOWLIST = {
    "crates/zinder-source/src/zebra_json_rpc.rs",
    "plugins/zinder-cipherscan/src/lib.rs",
}

TCP_SOCKET_RE = re.compile(r"\bTcp(?:Listener::bind|Stream::connect)\b")
SERDE_VALUE_RE = re.compile(
    r"\bserde_json::Value\b|\buse\s+serde_json::[^;]*\bValue\b"
)


def is_test_or_example_path(rel_posix: str) -> bool:
    parts = rel_posix.split("/")
    if "tests" in parts or "examples" in parts or "benches" in parts:
        return True
    if rel_posix.startswith("crates/zinder-testkit/"):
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
            # Multi-line signature before `{` (for example `fn foo() -> ...`)
            in_test_item = True
            saw_open_brace = False
            brace_depth = 0
            continue

        if re.match(r"^#\[cfg\((?:.*\b)?test(?:\b.*)?\)\]$", stripped):
            waiting_for_test_body = True
            continue

        result.append((line_no, raw_line))

    return result


def iter_production_rust_files(root: Path) -> list[Path]:
    files: list[Path] = []
    for base in SOURCE_ROOTS:
        base_dir = root / base
        if not base_dir.is_dir():
            continue
        for path in sorted(base_dir.rglob("*.rs")):
            rel = path.relative_to(root).as_posix()
            if not is_test_or_example_path(rel):
                files.append(path)
    return files


def check(root: Path) -> list[str]:
    errors: list[str] = []
    for path in iter_production_rust_files(root):
        rel = path.relative_to(root).as_posix()
        prod = production_lines(path.read_text(encoding="utf-8"))
        prod_code = "\n".join(strip_comment(line) for _, line in prod)

        # Rule 1: .send_compressed(
        if rel not in SEND_COMPRESSED_ALLOWED_FILES and not rel.startswith(
            SEND_COMPRESSED_ALLOWED_PREFIXES
        ):
            for line_no, raw_line in prod:
                if ".send_compressed(" in strip_comment(raw_line):
                    errors.append(
                        f"transport-compression: {rel}:{line_no}: "
                        "non-test `.send_compressed(` is only permitted in "
                        "`crates/zinder-runtime/src/public_grpc_server/response_compression.rs`"
                    )

        # Rule 2: TCP_NODELAY on TcpListener::bind / TcpStream::connect
        if rel not in TCP_NODELAY_ALLOWLIST:
            has_nodelay = (
                "set_nodelay(true)" in prod_code or "disable_nagle(" in prod_code
            )
            if not has_nodelay:
                for line_no, raw_line in prod:
                    if TCP_SOCKET_RE.search(strip_comment(raw_line)):
                        errors.append(
                            f"tcp-nodelay: {rel}:{line_no}: "
                            "non-test `TcpListener::bind` or `TcpStream::connect` "
                            "must set `set_nodelay(true)` (or use `disable_nagle`)"
                        )

        # Rule 3: serde_json::Value in zinder-source and zinder-cipherscan
        if rel.startswith(VALUE_CHECK_PREFIXES) and rel not in SERDE_VALUE_ALLOWLIST:
            for line_no, raw_line in prod:
                if SERDE_VALUE_RE.search(strip_comment(raw_line)):
                    errors.append(
                        f"serde-json-value: {rel}:{line_no}: "
                        "avoid `serde_json::Value` in production source/cipherscan code; "
                        "use typed structs or streaming serde visitors"
                    )

    return errors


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
