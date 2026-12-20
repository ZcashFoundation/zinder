#!/usr/bin/env python3
"""Unit tests for `scripts/check-transport-hygiene.py`."""

from __future__ import annotations

import importlib.util
from pathlib import Path
import subprocess
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().with_name("check-transport-hygiene.py")
REPOSITORY = SCRIPT.parent.parent
SPEC = importlib.util.spec_from_file_location("check_transport_hygiene", SCRIPT)
hygiene = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(hygiene)


def write_file(root: Path, rel: str, content: str) -> None:
    target = root / rel
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(content, encoding="utf-8")


class TransportHygieneTests(unittest.TestCase):
    def test_workspace_passes(self) -> None:
        self.assertEqual(hygiene.check(REPOSITORY), [])
        result = subprocess.run(
            ["python3", "-B", str(SCRIPT)],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_rejects_send_compressed_outside_allowlist(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_file(
                root,
                "plugins/zinder-lightwalletd/src/grpc.rs",
                "fn build(s: Server) { let _ = s.send_compressed(Gzip); }\n",
            )
            errors = hygiene.check(root)
            self.assertEqual(len(errors), 1)
            self.assertIn("transport-compression:", errors[0])

    def test_allows_send_compressed_in_response_compression_and_tests(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_file(
                root,
                "crates/zinder-runtime/src/public_grpc_server/response_compression.rs",
                "fn build(s: Server) { let _ = s.send_compressed(Gzip); }\n",
            )
            write_file(
                root,
                "crates/zinder-proto/generated/zinder.v1.chain.rs",
                "fn build(s: Server) { let _ = s.send_compressed(Gzip); }\n",
            )
            write_file(
                root,
                "plugins/zinder-lightwalletd/src/grpc.rs",
                "#[cfg(test)]\nmod tests {\n    fn t(s: Server) { let _ = s.send_compressed(Gzip); }\n}\n",
            )
            self.assertEqual(hygiene.check(root), [])

    def test_rejects_tcp_bind_or_connect_without_nodelay(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_file(
                root,
                "crates/zinder-runtime/src/custom_socket.rs",
                "async fn dial(addr: &str) { let _ = TcpStream::connect(addr).await; }\n",
            )
            errors = hygiene.check(root)
            self.assertEqual(len(errors), 1)
            self.assertIn("tcp-nodelay:", errors[0])

    def test_accepts_tcp_socket_with_nodelay(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_file(
                root,
                "crates/zinder-runtime/src/custom_socket.rs",
                "async fn dial(addr: &str) {\n"
                "    let s = TcpStream::connect(addr).await.unwrap();\n"
                "    let _ = s.set_nodelay(true);\n"
                "}\n",
            )
            self.assertEqual(hygiene.check(root), [])

    def test_rejects_serde_json_value_in_zinder_source_and_cipherscan(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_file(
                root,
                "crates/zinder-source/src/new_rpc.rs",
                "use serde_json::Value;\nfn parse(v: Value) {}\n",
            )
            write_file(
                root,
                "plugins/zinder-cipherscan/src/new_route.rs",
                "fn parse(v: serde_json::Value) {}\n",
            )
            errors = hygiene.check(root)
            self.assertEqual(len(errors), 2)
            self.assertTrue(all("serde-json-value:" in e for e in errors))

    def test_allows_serde_json_value_in_tests_and_comments(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_file(
                root,
                "crates/zinder-source/src/new_rpc.rs",
                "// Never use serde_json::Value in production.\n"
                "#[cfg(test)]\n"
                "mod tests {\n"
                "    use serde_json::Value;\n"
                "    fn fixture() -> Value { todo!() }\n"
                "}\n",
            )
            self.assertEqual(hygiene.check(root), [])


if __name__ == "__main__":
    unittest.main()
