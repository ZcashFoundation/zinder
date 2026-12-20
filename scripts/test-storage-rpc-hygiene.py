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


if __name__ == "__main__":
    unittest.main()
