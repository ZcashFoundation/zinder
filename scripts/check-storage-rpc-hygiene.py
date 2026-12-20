#!/usr/bin/env python3
"""Reject storage, blocking-pool, cache, and role-execution test port regressions.

Rules enforced:
1. Reject non-test `try_catch_up` / `try_catch_up_with_primary` calls under
   `plugins/*/src/grpc/` outside an explicit allowlist pending follow-up work.
2. Flag `reason = "...dedicated OS thread..."` allow attributes in functions
   using `spawn_blocking` (or files using `spawn_blocking` without spawning an
   explicit `std::thread`) outside an explicit allowlist pending follow-up work.
3. Flag hardcoded default loopback ports (`9100`, `9102`, `9105`-`9111`,
   `9067`-`9070`) or omitted `[ops]` / `[ingest_control]` sections in
   role-execution tests and their ingest TOML config helpers.
4. Enforce function-level ratchets on `ReadOptions::default()`, bare
   `iterator_cf`/`raw_iterator_cf`, and `IteratorMode::Start` scans missing
   `set_fill_cache(false)` or a named scan helper.
5. Flag `fn get` on `LruCache` structs that calls `.peek(` without `.promote(`
   outside an explicit legacy ratchet.
6. Require every `impl WalletTransitionRead` returning
   `prefers_batched_reads() == true` to override all 8 batched read methods.
7. Require plugin `RwLock<{BTreeMap,HashMap}<String, _>>` cache fields to
   reference a `MAX_*_ENTRIES` bound outside an explicit legacy ratchet.
8. Flag `try_reserve_exact` inside production `fn push` methods outside an
   explicit legacy ratchet.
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
    extract_functions,
    extract_production_functions,
    is_test_file,
    iter_production_rust_files,
    production_lines,
    strip_comment,
    strip_comments_and_strings,
)

# Legacy RPC catch-up sites (cleared after #1494).
RPC_TRY_CATCH_UP_ALLOWLIST: set[str] = set()

# Legacy misleading "dedicated OS thread" allow sites in spawn_blocking paths
# (cleared after #1491).
DEDICATED_OS_THREAD_ALLOWLIST: set[str] = set()

# Legacy function-level ratchet for `ReadOptions::default()` in production code.
READ_OPTIONS_DEFAULT_RATCHET: dict[tuple[str, str], int] = {
    ("crates/zinder-store/src/canonical_store/displaced_archive.rs", "read_displaced_page_entries"): 1,
    ("crates/zinder-store/src/canonical_store/displaced_archive.rs", "search_displaced_roots"): 1,
    ("crates/zinder-store/src/canonical_store/displaced_archive.rs", "validate_permanent_reorg_archive"): 1,
    ("crates/zinder-store/src/canonical_store/displaced_archive.rs", "reject_unknown_archive_keys"): 1,
    ("crates/zinder-store/src/canonical_store/displaced_archive.rs", "verify_expected_root_index_rows"): 1,
    ("crates/zinder-store/src/canonical_store/displaced_archive.rs", "count_and_validate_root_index_rows"): 1,
    ("crates/zinder-store/src/canonical_store/displaced_archive.rs", "validate_latest_event_rows"): 1,
    ("crates/zinder-store/src/canonical_store/displaced_archive.rs", "read_exact_db_row_with_cache"): 1,
    ("crates/zinder-store/src/canonical_store/displaced_archive.rs", "archive_has_any_row"): 1,
    ("crates/zinder-store/src/canonical_store/displaced_archive.rs", "first_displaced_block_hash_after_event"): 2,
    ("crates/zinder-store/src/canonical_store/displaced_archive.rs", "read_archive_state"): 1,
    ("crates/zinder-store/src/canonical_store/displaced_archive.rs", "read_exact_row"): 1,
    ("crates/zinder-store/src/canonical_store/publication.rs", "require_empty_family"): 1,
    ("crates/zinder-store/src/canonical_store/publication.rs", "scan_family"): 1,
    ("crates/zinder-store/src/canonical_store/publication.rs", "open_at_start"): 1,
    ("crates/zinder-store/src/canonical_store/publication.rs", "open_from_sequence_with_cache"): 1,
    ("crates/zinder-store/src/canonical_store/publication.rs", "read_family_row"): 1,
    ("crates/zinder-store/src/canonical_store/settled_segments/store_access.rs", "verified_read_options"): 1,
    ("crates/zinder-store/src/canonical_store/settled_segments/store_access.rs", "read_replay_step_split"): 1,
    ("crates/zinder-store/src/canonical_store/subtree_load.rs", "validate_persisted_subtree_root_family"): 2,
    ("crates/zinder-store/src/canonical_store/subtree_load.rs", "retained_block_hash"): 1,
    ("crates/zinder-store/src/canonical_store/tree_state_verification.rs", "verify_tree_state_checkpoints"): 1,
    ("crates/zinder-store/src/canonical_store/tree_state_verification.rs", "verify_checkpoint_batch"): 1,
    ("crates/zinder-store/src/canonical_store/tree_state_verification.rs", "read_checksummed"): 1,
    ("crates/zinder-wallet-rocksdb/src/store.rs", "address_prefix_read_options"): 1,
    ("crates/zinder-wallet-rocksdb/src/store.rs", "validation_read_options"): 1,
    ("plugins/zinder-explorer-views/src/store.rs", "read_options"): 1,
}

# Legacy function-level ratchet for bare `iterator_cf` / `raw_iterator_cf` calls
# in production code (prefer `iterator_cf_opt` / `raw_iterator_cf_opt` with
# explicit `ReadOptions`).
BARE_ITERATOR_CF_RATCHET: dict[tuple[str, str], int] = {
    ("crates/zinder-store/src/canonical_store/block_load.rs", "canonical_block_families_are_empty"): 1,
    ("crates/zinder-store/src/canonical_store/block_load.rs", "validate_persisted_tree_state_checkpoints"): 1,
    ("crates/zinder-store/src/canonical_store/mempool_lifecycle.rs", "validate_mempool_lifecycle_admission"): 2,
    ("crates/zinder-store/src/canonical_store/mempool_lifecycle.rs", "mempool_event_history"): 1,
    ("crates/zinder-store/src/canonical_store/publication.rs", "validate_trusted_fresh_family_boundaries"): 1,
    ("crates/zinder-store/src/canonical_store/reader.rs", "read_tree_state_checkpoint_row_at_or_before"): 1,
    ("crates/zinder-store/src/canonical_store/rocksdb.rs", "reset_restored_local_state"): 2,
    ("crates/zinder-store/src/canonical_store/settled_segments/store_access.rs", "read_unlinked_settled_segment_entries"): 1,
    ("crates/zinder-store/src/canonical_store/settled_segments/store_access.rs", "read_settled_segment_entries_after"): 1,
    ("crates/zinder-store/src/canonical_store/settled_segments/store_access.rs", "find_settled_segment_for_height"): 1,
    ("crates/zinder-store/src/canonical_store/settled_segments/store_access.rs", "read_sealed_tip"): 1,
    ("crates/zinder-store/src/canonical_store/spent_outputs.rs", "read_recorded_through"): 1,
    ("crates/zinder-store/src/canonical_store/subtree_load.rs", "load_subtree_roots"): 1,
    ("crates/zinder-store/src/canonical_store/subtree_load.rs", "load_complete_subtree_root_prefix"): 1,
    ("crates/zinder-store/src/canonical_store/tree_state_densification.rs", "stored_heights_through_end"): 1,
    ("crates/zinder-store/src/canonical_store/tree_state_densification.rs", "read"): 1,
    ("crates/zinder-store/src/family_backfill.rs", "fill"): 2,
    ("crates/zinder-store/src/family_backfill.rs", "count_rows"): 1,
    ("crates/zinder-wallet-rocksdb/src/rehearsal_step.rs", "fill_fresh_build"): 1,
    ("crates/zinder-wallet-rocksdb/src/store.rs", "load_block_hash_chunk"): 1,
    ("crates/zinder-wallet-rocksdb/src/transition.rs", "durable_undo_logical_bytes"): 1,
    ("plugins/zinder-explorer-views/src/store.rs", "prune_undo_index"): 1,
    ("plugins/zinder-explorer-views/src/store.rs", "page_consumer_range"): 1,
    ("plugins/zinder-explorer-views/src/store.rs", "visit_consumer_rows"): 1,
    ("plugins/zinder-explorer-views/src/store.rs", "visit_consumer_range"): 1,
    ("plugins/zinder-explorer-views/src/store.rs", "probe_existing_store_once"): 1,
    ("plugins/zinder-explorer-views/src/store.rs", "read_consumer_manifest"): 1,
}

# Legacy functions using `IteratorMode::Start` without `set_fill_cache(false)`
# or a named scan helper.
ITERATOR_START_CACHE_RATCHET: set[tuple[str, str]] = {
    ("crates/zinder-store/src/canonical_store/block_load.rs", "validate_persisted_tree_state_checkpoints"),
    ("crates/zinder-store/src/canonical_store/event_lifecycle.rs", "validate_projection_lifecycle_records"),
    ("crates/zinder-store/src/canonical_store/mempool_lifecycle.rs", "validate_mempool_lifecycle_admission"),
    ("crates/zinder-store/src/canonical_store/rocksdb.rs", "reset_restored_local_state"),
    ("crates/zinder-store/src/canonical_store/rocksdb.rs", "validate_open_store_control"),
    ("crates/zinder-store/src/canonical_store/settled_segments/store_access.rs", "read_unlinked_settled_segment_entries"),
    ("crates/zinder-store/src/canonical_store/settled_segments/store_access.rs", "read_settled_segment_entries_after"),
    ("crates/zinder-store/src/canonical_store/subtree_load.rs", "load_subtree_roots"),
    ("crates/zinder-store/src/canonical_store/subtree_load.rs", "load_complete_subtree_root_prefix"),
    ("crates/zinder-store/src/family_backfill.rs", "fill"),
    ("crates/zinder-store/src/family_backfill.rs", "count_rows"),
    ("crates/zinder-wallet-rocksdb/src/rehearsal_step.rs", "fill_fresh_build"),
    ("crates/zinder-wallet-rocksdb/src/store.rs", "decode_only_control"),
    ("crates/zinder-wallet-rocksdb/src/store.rs", "start"),
    ("crates/zinder-wallet-rocksdb/src/transition.rs", "durable_undo_logical_bytes"),
    ("plugins/zinder-explorer-views/src/store.rs", "first_consumer_key"),
    ("plugins/zinder-explorer-views/src/store.rs", "last_materialized_height_descending"),
    ("plugins/zinder-explorer-views/src/store.rs", "prune_undo_index"),
    ("plugins/zinder-explorer-views/src/store.rs", "visit_consumer_rows"),
}

# Legacy `LruCache` `fn get` calling `.peek(` without `.promote(`.
LRU_PEEK_IN_GET_RATCHET: set[tuple[str, str]] = {
    ("crates/zinder-postgres/src/reader_segments.rs", "get"),
}

# Legacy plugin `RwLock<{BTreeMap,HashMap}<String, _>>` cache fields lacking
# explicit `MAX_*_ENTRIES` bounds.
PLUGIN_STRING_CACHE_MAX_FIELDS: dict[str, int] = {
    "plugins/zinder-cipherscan/src/lib.rs": 5,
}

# Legacy `try_reserve_exact` inside `fn push`.
PUSH_TRY_RESERVE_EXACT_RATCHET: set[tuple[str, str]] = {
    ("crates/zinder-rocksdb-bulk-load/src/bulk_load/variable_value_sort.rs", "push"),
}

WALLET_TRANSITION_BATCH_METHODS = (
    "read_unspent_outputs",
    "read_unspent_outputs_by_address",
    "read_spent_outputs",
    "read_address_transactions",
    "read_address_balances",
    "read_reorg_undos",
    "inspect_reorg_undos",
    "read_block_hashes",
)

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
ROLE_EXEC_RE = re.compile(
    r"\b(?:execute_ingest|run_ingest|zinder_ingest_command|zinder_role_tokio_command)\s*\("
)
NON_EXEC_CLI_FLAGS = ("--print-config", "--version", "--help", "healthcheck")

READ_OPTIONS_DEFAULT_RE = re.compile(r"\bReadOptions::default\s*\(\s*\)")
BARE_ITERATOR_CF_RE = re.compile(r"\.(?:raw_)?iterator_cf\s*\(")
NAMED_SCAN_HELPER_RE = re.compile(
    r"\b(?:scan_read_options|validation_read_options|uncached_read_options"
    r"|no_cache_read_options|scan_options)\b"
)
PLUGIN_STRING_CACHE_RE = re.compile(
    r"RwLock\s*<\s*(?:BTreeMap|HashMap)\s*<\s*String\b"
)
MAX_ENTRIES_CONST_RE = re.compile(r"\bconst\s+(MAX_[A-Z0-9_]*ENTRIES)\b")
IMPL_WALLET_TRANSITION_READ_RE = re.compile(
    r"^\s*impl\b[^\n]*\bWalletTransitionRead\s+for\b"
)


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


def check_rocksdb_read_options(root: Path) -> list[str]:
    errors: list[str] = []
    for path in iter_production_rust_files(root):
        rel = path.relative_to(root).as_posix()
        text = path.read_text(encoding="utf-8")
        if (
            "ReadOptions::default" not in text
            and "iterator_cf" not in text
            and "IteratorMode::Start" not in text
        ):
            continue
        for fn_name, start_line, body in extract_production_functions(text):
            ro_hits = [
                ln for ln, line in body if READ_OPTIONS_DEFAULT_RE.search(strip_comment(line))
            ]
            max_ro = READ_OPTIONS_DEFAULT_RATCHET.get((rel, fn_name), 0)
            if len(ro_hits) > max_ro:
                errors.append(
                    f"rocksdb-read-options: {rel}:{ro_hits[0]}: "
                    f"function `{fn_name}` calls `ReadOptions::default()` "
                    f"{len(ro_hits)} time(s) (ratchet: {max_ro}); use a named "
                    "per-store read-options constructor"
                )

            iter_hits = [
                ln for ln, line in body if BARE_ITERATOR_CF_RE.search(strip_comment(line))
            ]
            max_iter = BARE_ITERATOR_CF_RATCHET.get((rel, fn_name), 0)
            if len(iter_hits) > max_iter:
                errors.append(
                    f"rocksdb-bare-iterator: {rel}:{iter_hits[0]}: "
                    f"function `{fn_name}` calls bare `iterator_cf`/`raw_iterator_cf` "
                    f"{len(iter_hits)} time(s) (ratchet: {max_iter}); pass explicit "
                    "`ReadOptions` via `iterator_cf_opt`/`raw_iterator_cf_opt`"
                )

            body_code = "\n".join(strip_comment(line) for _, line in body)
            if (
                "IteratorMode::Start" in body_code
                and "set_fill_cache(false)" not in body_code
                and not NAMED_SCAN_HELPER_RE.search(body_code)
                and (rel, fn_name) not in ITERATOR_START_CACHE_RATCHET
            ):
                errors.append(
                    f"rocksdb-scan-fill-cache: {rel}:{start_line}: "
                    f"function `{fn_name}` uses `IteratorMode::Start` without "
                    "`set_fill_cache(false)` or a named scan helper"
                )
    return errors


def check_lru_peek_in_get(root: Path) -> list[str]:
    errors: list[str] = []
    for path in iter_production_rust_files(root):
        rel = path.relative_to(root).as_posix()
        text = path.read_text(encoding="utf-8")
        if "LruCache" not in text or ".peek(" not in text:
            continue
        for fn_name, start_line, body in extract_production_functions(text):
            if fn_name != "get":
                continue
            body_code = "\n".join(strip_comment(line) for _, line in body)
            if (
                ".peek(" in body_code
                and ".promote(" not in body_code
                and (rel, fn_name) not in LRU_PEEK_IN_GET_RATCHET
            ):
                errors.append(
                    f"lru-peek-in-get: {rel}:{start_line}: "
                    "`fn get` on an `LruCache` struct calls `.peek(` without "
                    "`.promote(`; use `.get(` or promote on hit so eviction stays LRU"
                )
    return errors


def _extract_wallet_transition_impl_blocks(
    prod: list[tuple[int, str]],
) -> list[tuple[int, list[tuple[int, str]]]]:
    blocks: list[tuple[int, list[tuple[int, str]]]] = []
    i = 0
    total = len(prod)
    while i < total:
        line_no, raw_line = prod[i]
        if not IMPL_WALLET_TRANSITION_READ_RE.match(strip_comment(raw_line)):
            i += 1
            continue
        block: list[tuple[int, str]] = []
        depth = 0
        saw_open = False
        j = i
        while j < total:
            cur_no, cur_raw = prod[j]
            delims = strip_comments_and_strings(cur_raw)
            block.append((cur_no, cur_raw))
            opens = delims.count("{")
            closes = delims.count("}")
            if opens > 0:
                saw_open = True
            depth += opens - closes
            if saw_open and depth <= 0:
                break
            j += 1
        if saw_open:
            blocks.append((line_no, block))
        i = j + 1
    return blocks


def check_wallet_transition_batch_conformance(root: Path) -> list[str]:
    errors: list[str] = []
    for path in iter_production_rust_files(root):
        rel = path.relative_to(root).as_posix()
        text = path.read_text(encoding="utf-8")
        if "WalletTransitionRead" not in text:
            continue
        prod = production_lines(text)
        for start_line, block in _extract_wallet_transition_impl_blocks(prod):
            block_text = "\n".join(raw for _, raw in block)
            fns = {fn_name: body for fn_name, _, body in extract_functions(block_text)}
            prefers_body = fns.get("prefers_batched_reads")
            if prefers_body is None:
                continue
            prefers_code = "\n".join(strip_comment(line) for _, line in prefers_body)
            if not re.search(r"\btrue\b", prefers_code):
                continue
            missing = [m for m in WALLET_TRANSITION_BATCH_METHODS if m not in fns]
            if missing:
                errors.append(
                    f"wallet-transition-batch: {rel}:{start_line}: "
                    "`impl WalletTransitionRead` returns `prefers_batched_reads() == true` "
                    f"but does not override: {', '.join(missing)}"
                )
    return errors


def check_plugin_string_caches(root: Path) -> list[str]:
    errors: list[str] = []
    for path in iter_production_rust_files(root, roots=("plugins",)):
        rel = path.relative_to(root).as_posix()
        prod = production_lines(path.read_text(encoding="utf-8"))
        prod_code = "\n".join(strip_comment(line) for _, line in prod)
        hit_lines = [
            ln for ln, line in prod if PLUGIN_STRING_CACHE_RE.search(strip_comment(line))
        ]
        if not hit_lines:
            continue
        const_names = MAX_ENTRIES_CONST_RE.findall(prod_code)
        has_referenced_bound = any(
            len(re.findall(rf"\b{re.escape(name)}\b", prod_code)) >= 2
            for name in const_names
        )
        if has_referenced_bound:
            continue
        max_legacy = PLUGIN_STRING_CACHE_MAX_FIELDS.get(rel, 0)
        if len(hit_lines) > max_legacy:
            errors.append(
                f"plugin-unbounded-string-cache: {rel}:{hit_lines[0]}: "
                f"found {len(hit_lines)} `RwLock<BTreeMap/HashMap<String, _>>` "
                f"cache field(s) (ratchet: {max_legacy}) without a referenced "
                "`MAX_*_ENTRIES` ceiling"
            )
    return errors


def check_push_try_reserve_exact(root: Path) -> list[str]:
    errors: list[str] = []
    for path in iter_production_rust_files(root):
        rel = path.relative_to(root).as_posix()
        text = path.read_text(encoding="utf-8")
        if "try_reserve_exact" not in text:
            continue
        for fn_name, start_line, body in extract_production_functions(text):
            if fn_name != "push":
                continue
            body_code = "\n".join(strip_comment(line) for _, line in body)
            if (
                "try_reserve_exact" in body_code
                and (rel, fn_name) not in PUSH_TRY_RESERVE_EXACT_RATCHET
            ):
                errors.append(
                    f"push-try-reserve-exact: {rel}:{start_line}: "
                    "`fn push` calls `try_reserve_exact`, which risks quadratic "
                    "reallocation; use geometric growth with capacity-honest accounting"
                )
    return errors


def check(root: Path) -> list[str]:
    return (
        check_rpc_try_catch_up(root)
        + check_dedicated_os_thread_reasons(root)
        + check_role_execution_test_ports(root)
        + check_rocksdb_read_options(root)
        + check_lru_peek_in_get(root)
        + check_wallet_transition_batch_conformance(root)
        + check_plugin_string_caches(root)
        + check_push_try_reserve_exact(root)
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
