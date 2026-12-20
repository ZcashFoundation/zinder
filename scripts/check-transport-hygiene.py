#!/usr/bin/env python3
"""Reject transport hygiene regressions in production Rust sources.

Rules enforced over non-test Rust code:
1. Reject `.send_compressed(` outside
   `crates/zinder-runtime/src/public_grpc_server/response_compression.rs` and
   generated protobuf modules (`crates/zinder-proto/generated/`).
2. Require `set_nodelay(true)` (or `disable_nagle(`) in files that call
   `TcpListener::bind`, `TcpStream::connect`, `TcpStream::connect_timeout`,
   `TcpListenerStream::new`, or zero-arg `.accept()` outside an explicit
   allowlist.
3. Enforce per-file line-count ratchets on `serde_json::Value` in production
   `crates/zinder-source/src/`, `plugins/zinder-cipherscan/src/`,
   `services/zinder-query/src/`, and `plugins/zinder-explorer-query/src/`.
4. Require `.set_rpc_middleware(` in files that construct `HttpClientBuilder`,
   and reject `.rpc_logger(` outside an explicit legacy ratchet.
5. Reject unbounded `.into_body().collect()` chains (without `Limited`) in
   production HTTP client / child scrape helpers outside an explicit ratchet.
"""

from __future__ import annotations

import argparse
from pathlib import Path
import re
import sys

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from _rust_hygiene import (  # noqa: E402
    REPOSITORY_ROOT,
    iter_production_rust_files,
    production_lines,
    strip_comment,
)

SEND_COMPRESSED_ALLOWED_FILES = {
    "crates/zinder-runtime/src/public_grpc_server/response_compression.rs",
}
SEND_COMPRESSED_ALLOWED_PREFIXES = (
    "crates/zinder-proto/generated/",
)

# Production files that bind, accept, or dial TCP sockets without calling
# `set_nodelay(true)` directly in the same file (for example, listeners passed
# into `public_grpc_server::serving`, `serve_http`, probe dials, or dev-only
# fixtures). Add new entries only with a concrete reason.
TCP_NODELAY_ALLOWLIST = {
    "crates/zinder-runtime/src/ops_endpoint.rs",
    "crates/zinder-runtime/src/ops_healthcheck.rs",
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
    "services/zinder-query/src/",
    "plugins/zinder-explorer-query/src/",
)

# Legacy production files that still reference `serde_json::Value`, ratcheted by
# production line count. Lower these numbers as sites migrate; never raise them
# or add new files.
SERDE_VALUE_MAX_LINES: dict[str, int] = {
    "crates/zinder-source/src/zebra_json_rpc.rs": 45,
    "plugins/zinder-cipherscan/src/lib.rs": 287,
    "services/zinder-query/src/lib.rs": 1,
}

# Temporary legacy `.rpc_logger(` ratchet pending transport cleanup.
RPC_LOGGER_MAX_LINES: dict[str, int] = {
    "crates/zinder-source/src/transport.rs": 1,
}

# Legacy unbounded `.into_body().collect()` ratchet pending `Limited` adoption.
UNBOUNDED_HTTP_BODY_MAX_CALLS: dict[str, int] = {
    "services/zinder/src/ops.rs": 1,
}

TCP_SOCKET_RE = re.compile(
    r"\b(?:Tcp(?:Listener::bind|Stream::connect(?:_timeout)?)|TcpListenerStream::new)\b"
    r"|\.accept\s*\(\s*\)"
)
SERDE_VALUE_IMPORT_RE = re.compile(r"\buse\s+serde_json::[^;]*\bValue\b")
SERDE_VALUE_QUALIFIED_RE = re.compile(r"\bserde_json::Value\b")
BARE_VALUE_RE = re.compile(r"\bValue\b")
HTTP_CLIENT_BUILDER_RE = re.compile(r"\bHttpClientBuilder::(?:default|new)\s*\(")
UNBOUNDED_BODY_COLLECT_RE = re.compile(r"\.into_body\s*\(\s*\)\s*\.collect\s*\(\s*\)")


def _count_serde_value_lines(prod: list[tuple[int, str]]) -> list[int]:
    code_lines = [(ln, strip_comment(line)) for ln, line in prod]
    imports_value = any(SERDE_VALUE_IMPORT_RE.search(code) for _, code in code_lines)
    if imports_value:
        return [
            ln
            for ln, code in code_lines
            if SERDE_VALUE_IMPORT_RE.search(code)
            or SERDE_VALUE_QUALIFIED_RE.search(code)
            or BARE_VALUE_RE.search(code)
        ]
    return [ln for ln, code in code_lines if SERDE_VALUE_QUALIFIED_RE.search(code)]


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

        # Rule 2: TCP_NODELAY on TCP bind / accept / connect / TcpListenerStream
        if rel not in TCP_NODELAY_ALLOWLIST:
            has_nodelay = (
                "set_nodelay(true)" in prod_code or "disable_nagle(" in prod_code
            )
            if not has_nodelay:
                for line_no, raw_line in prod:
                    if TCP_SOCKET_RE.search(strip_comment(raw_line)):
                        errors.append(
                            f"tcp-nodelay: {rel}:{line_no}: "
                            "non-test TCP listener/stream socket must set "
                            "`set_nodelay(true)` (or use `disable_nagle`)"
                        )

        # Rule 3: serde_json::Value line-count ratchet
        if rel.startswith(VALUE_CHECK_PREFIXES):
            hit_lines = _count_serde_value_lines(prod)
            max_allowed = SERDE_VALUE_MAX_LINES.get(rel, 0)
            if len(hit_lines) > max_allowed:
                first_line = hit_lines[0]
                if max_allowed == 0:
                    errors.append(
                        f"serde-json-value: {rel}:{first_line}: "
                        f"found {len(hit_lines)} `serde_json::Value` line(s) in "
                        "production code; use typed structs or streaming serde visitors"
                    )
                else:
                    errors.append(
                        f"serde-json-value: {rel}:{first_line}: "
                        f"found {len(hit_lines)} `serde_json::Value` line(s), "
                        f"exceeding ratchet of {max_allowed}"
                    )

        # Rule 4: HttpClientBuilder middleware and .rpc_logger(
        if HTTP_CLIENT_BUILDER_RE.search(prod_code) and ".set_rpc_middleware(" not in prod_code:
            for line_no, raw_line in prod:
                if HTTP_CLIENT_BUILDER_RE.search(strip_comment(raw_line)):
                    errors.append(
                        f"jsonrpsee-middleware: {rel}:{line_no}: "
                        "`HttpClientBuilder` must call `.set_rpc_middleware(` so the "
                        "default builder does not install `rpc_logger`"
                    )

        rpc_logger_lines = [
            line_no
            for line_no, raw_line in prod
            if ".rpc_logger(" in strip_comment(raw_line)
        ]
        max_rpc_logger = RPC_LOGGER_MAX_LINES.get(rel, 0)
        if len(rpc_logger_lines) > max_rpc_logger:
            errors.append(
                f"jsonrpsee-rpc-logger: {rel}:{rpc_logger_lines[0]}: "
                f"found {len(rpc_logger_lines)} `.rpc_logger(` call(s) "
                f"(ratchet: {max_rpc_logger}); `rpc_logger` serializes full RPC "
                "bodies even with tracing disabled"
            )

        # Rule 5: Unbounded `.into_body().collect()` in HTTP helpers
        body_collect_matches = list(UNBOUNDED_BODY_COLLECT_RE.finditer(prod_code))
        max_body_collect = UNBOUNDED_HTTP_BODY_MAX_CALLS.get(rel, 0)
        if len(body_collect_matches) > max_body_collect:
            first_offset = body_collect_matches[0].start()
            prod_idx = prod_code[:first_offset].count("\n")
            line_no = prod[prod_idx][0] if prod_idx < len(prod) else 1
            errors.append(
                f"unbounded-http-body: {rel}:{line_no}: "
                f"found {len(body_collect_matches)} unbounded `.into_body().collect()` "
                f"call(s) (ratchet: {max_body_collect}); wrap the body in "
                "`http_body_util::Limited::new` before collecting"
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
