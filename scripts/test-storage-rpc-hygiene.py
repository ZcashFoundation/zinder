#!/usr/bin/env python3
"""Unit tests for `scripts/check-storage-rpc-hygiene.py`."""

from __future__ import annotations

import importlib.util
from pathlib import Path
import subprocess
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().with_name("check-storage-rpc-hygiene.py")
REPOSITORY = SCRIPT.parent.parent
SPEC = importlib.util.spec_from_file_location("check_storage_rpc_hygiene", SCRIPT)
hygiene = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(hygiene)


def write_file(root: Path, rel: str, content: str) -> None:
    target = root / rel
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(content, encoding="utf-8")


class StorageRpcHygieneTests(unittest.TestCase):
    def test_workspace_passes(self) -> None:
        self.assertEqual(hygiene.check(REPOSITORY), [])
        result = subprocess.run(
            ["python3", "-B", str(SCRIPT)],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_rejects_try_catch_up_in_plugin_grpc(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_file(
                root,
                "plugins/zinder-explorer-query/src/grpc/new_endpoint.rs",
                "fn handle(store: &Store) { let _ = store.try_catch_up(); }\n",
            )
            errors = hygiene.check(root)
            self.assertEqual(len(errors), 1)
            self.assertIn("rpc-try-catch-up:", errors[0])

    def test_allows_try_catch_up_in_grpc_tests(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_file(
                root,
                "plugins/zinder-explorer-query/src/grpc/new_endpoint.rs",
                "#[cfg(test)]\nmod tests {\n    fn t(s: &Store) { let _ = s.try_catch_up(); }\n}\n",
            )
            self.assertEqual(hygiene.check(root), [])

    def test_flags_dedicated_os_thread_allow_with_spawn_blocking(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_file(
                root,
                "services/zinder-ingest/src/new_worker.rs",
                "async fn run(handle: Handle) {\n"
                "    tokio::task::spawn_blocking(move || {\n"
                '        #[allow(clippy::disallowed_methods, reason = "runs on a dedicated OS thread")]\n'
                "        handle.block_on(async {});\n"
                "    });\n"
                "}\n",
            )
            errors = hygiene.check(root)
            self.assertEqual(len(errors), 1)
            self.assertIn("spawn-blocking-dedicated-thread:", errors[0])

    def test_allows_dedicated_os_thread_when_spawning_std_thread(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_file(
                root,
                "crates/zinder-runtime/src/new_worker.rs",
                "fn run(handle: Handle) {\n"
                "    std::thread::spawn(move || {\n"
                '        #[allow(clippy::disallowed_methods, reason = "runs on a dedicated OS thread")]\n'
                "        handle.block_on(async {});\n"
                "    });\n"
                "}\n",
            )
            self.assertEqual(hygiene.check(root), [])

    def test_flags_hardcoded_default_port_and_omitted_sections_in_role_tests(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_file(
                root,
                "services/zinder/tests/integration/role_exec.rs",
                "fn bad_helper() -> String {\n"
                '    "[network]\\n[storage]\\n[ingest]\\nlisten_addr = \\"127.0.0.1:9100\\"\\n".to_owned()\n'
                "}\n"
                "#[test]\n"
                "fn runs_ingest() {\n"
                "    let _cfg = bad_helper();\n"
                "    let _ = zinder_ingest_command().output();\n"
                "}\n",
            )
            errors = hygiene.check(root)
            self.assertEqual(len(errors), 2)
            self.assertTrue(any("hardcodes a default loopback port" in e for e in errors))
            self.assertTrue(any("omits [ingest_control] and [ops]" in e for e in errors))

    def test_accepts_ephemeral_ports_and_print_config_tests(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_file(
                root,
                "services/zinder/tests/integration/role_exec.rs",
                "fn good_helper() -> String {\n"
                '    "[network]\\n[storage]\\n[ingest]\\n[ingest_control]\\nlisten_addr = \\"127.0.0.1:0\\"\\n[ops]\\nlisten_addr = \\"none\\"\\n".to_owned()\n'
                "}\n"
                "#[test]\n"
                "fn runs_ingest() {\n"
                "    let _cfg = good_helper();\n"
                "    let _ = zinder_ingest_command().output();\n"
                "}\n"
                "fn print_config_defaults() {\n"
                '    let _ = zinder_ingest_command().args(["--print-config"]);\n'
                '    let _ = "127.0.0.1:9100";\n'
                "}\n",
            )
            self.assertEqual(hygiene.check(root), [])

    def test_rejects_new_read_options_default_bare_iterator_and_cached_start_scan(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_file(
                root,
                "crates/zinder-store/src/new_scan.rs",
                "fn bad_scan(db: &DB, cf: &CF) {\n"
                "    let _opts = ReadOptions::default();\n"
                "    let _it = db.iterator_cf(cf, IteratorMode::Start);\n"
                "}\n",
            )
            errors = hygiene.check(root)
            self.assertEqual(len(errors), 3)
            self.assertTrue(any("rocksdb-read-options:" in e for e in errors))
            self.assertTrue(any("rocksdb-bare-iterator:" in e for e in errors))
            self.assertTrue(any("rocksdb-scan-fill-cache:" in e for e in errors))

    def test_accepts_named_scan_helper_and_explicit_fill_cache_false(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_file(
                root,
                "crates/zinder-store/src/good_scan.rs",
                "fn good_scan(db: &DB, cf: &CF) {\n"
                "    let opts = scan_read_options();\n"
                "    let _it = db.iterator_cf_opt(cf, opts, IteratorMode::Start);\n"
                "}\n",
            )
            self.assertEqual(hygiene.check(root), [])

    def test_rejects_lru_peek_without_promote_in_get(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_file(
                root,
                "crates/zinder-runtime/src/bad_cache.rs",
                "struct BadCache { entries: LruCache<u64, Vec<u8>> }\n"
                "impl BadCache {\n"
                "    fn get(&self, key: &u64) -> Option<&Vec<u8>> {\n"
                "        self.entries.peek(key)\n"
                "    }\n"
                "}\n",
            )
            errors = hygiene.check(root)
            self.assertEqual(len(errors), 1)
            self.assertIn("lru-peek-in-get:", errors[0])

    def test_allows_lru_peek_with_promote_in_get(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_file(
                root,
                "crates/zinder-runtime/src/good_cache.rs",
                "struct GoodCache { entries: LruCache<u64, Vec<u8>> }\n"
                "impl GoodCache {\n"
                "    fn get(&mut self, key: &u64) -> Option<&Vec<u8>> {\n"
                "        if self.entries.peek(key).is_some() {\n"
                "            self.entries.promote(key);\n"
                "        }\n"
                "        self.entries.peek(key)\n"
                "    }\n"
                "}\n",
            )
            self.assertEqual(hygiene.check(root), [])

    def test_allows_lru_peek_before_promoting_get(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_file(
                root,
                "crates/zinder-runtime/src/expiring_cache.rs",
                "struct ExpiringCache { entries: LruCache<u64, Vec<u8>> }\n"
                "impl ExpiringCache {\n"
                "    fn get(&mut self, key: &u64) -> Option<&Vec<u8>> {\n"
                "        let expired = self.entries.peek(key).is_some_and(Vec::is_empty);\n"
                "        if expired {\n"
                "            self.entries.pop(key);\n"
                "            return None;\n"
                "        }\n"
                "        self.entries.get(key)\n"
                "    }\n"
                "}\n",
            )
            self.assertEqual(hygiene.check(root), [])

    def test_rejects_wallet_transition_batched_impl_missing_overrides(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_file(
                root,
                "crates/zinder-postgres/src/incomplete_transition.rs",
                "impl WalletTransitionRead for IncompleteReader {\n"
                "    fn prefers_batched_reads(&self) -> bool {\n"
                "        true\n"
                "    }\n"
                "    fn read_unspent_outputs(&self) {}\n"
                "}\n",
            )
            errors = hygiene.check(root)
            self.assertEqual(len(errors), 1)
            self.assertIn("wallet-transition-batch:", errors[0])
            self.assertIn("read_block_hashes", errors[0])

    def test_rejects_unbounded_plugin_string_cache_and_accepts_bounded(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_file(
                root,
                "plugins/zinder-cipherscan/src/unbounded.rs",
                "struct State {\n"
                "    cache: RwLock<BTreeMap<String, Vec<u8>>>,\n"
                "}\n",
            )
            write_file(
                root,
                "plugins/zinder-cipherscan/src/bounded.rs",
                "const MAX_PERIOD_ENTRIES: usize = 32;\n"
                "struct State {\n"
                "    cache: RwLock<HashMap<String, Vec<u8>>>,\n"
                "}\n"
                "fn insert(len: usize) -> bool { len < MAX_PERIOD_ENTRIES }\n",
            )
            errors = hygiene.check(root)
            self.assertEqual(len(errors), 1)
            self.assertIn("plugin-unbounded-string-cache:", errors[0])
            self.assertIn("unbounded.rs", errors[0])

    def test_rejects_try_reserve_exact_in_push(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_file(
                root,
                "crates/zinder-store/src/bad_buf.rs",
                "impl Buf {\n"
                "    fn push(&mut self, bytes: &[u8]) {\n"
                "        self.data.try_reserve_exact(bytes.len()).unwrap();\n"
                "    }\n"
                "}\n",
            )
            errors = hygiene.check(root)
            self.assertEqual(len(errors), 1)
            self.assertIn("push-try-reserve-exact:", errors[0])


if __name__ == "__main__":
    unittest.main()
