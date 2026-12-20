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

    def test_rejects_tcp_bind_connect_accept_or_stream_without_nodelay(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_file(
                root,
                "crates/zinder-runtime/src/custom_socket.rs",
                "async fn dial(addr: &str) {\n"
                "    let _ = TcpStream::connect(addr).await;\n"
                "    let _ = TcpStream::connect_timeout(&addr, dur);\n"
                "    let _ = TcpListenerStream::new(listener);\n"
                "    let _ = listener.accept().await;\n"
                "}\n",
            )
            errors = hygiene.check(root)
            self.assertEqual(len(errors), 4)
            self.assertTrue(all("tcp-nodelay:" in e for e in errors))

    def test_accepts_tcp_socket_with_nodelay_and_ignores_non_socket_accept(self) -> None:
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
            write_file(
                root,
                "crates/zinder-client/src/continuity.rs",
                "fn check(c: &mut Continuity, link: Link) { let _ = c.accept(link); }\n",
            )
            self.assertEqual(hygiene.check(root), [])

    def test_rejects_serde_json_value_across_all_checked_prefixes(self) -> None:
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
            write_file(
                root,
                "services/zinder-query/src/new_handler.rs",
                "fn build() -> serde_json::Value { todo!() }\n",
            )
            write_file(
                root,
                "plugins/zinder-explorer-query/src/new_handler.rs",
                "fn build() -> serde_json::Value { todo!() }\n",
            )
            errors = hygiene.check(root)
            self.assertEqual(len(errors), 4)
            self.assertTrue(all("serde-json-value:" in e for e in errors))

    def test_enforces_serde_json_value_line_count_ratchet(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_file(
                root,
                "crates/zinder-source/src/zebra_json_rpc.rs",
                "".join(f"fn f{i}(v: serde_json::Value) {{}}\n" for i in range(46)),
            )
            errors = hygiene.check(root)
            self.assertEqual(len(errors), 1)
            self.assertIn("exceeding ratchet of 45", errors[0])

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

    def test_rejects_http_client_builder_without_middleware_and_rpc_logger(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_file(
                root,
                "crates/zinder-source/src/new_client.rs",
                "fn build() { let _ = HttpClientBuilder::default().build(\"http://127.0.0.1\"); }\n",
            )
            write_file(
                root,
                "crates/zinder-source/src/logged_client.rs",
                "fn build() {\n"
                "    let m = RpcServiceBuilder::new().rpc_logger(1024);\n"
                "    let _ = HttpClientBuilder::default().set_rpc_middleware(m);\n"
                "}\n",
            )
            errors = hygiene.check(root)
            self.assertEqual(len(errors), 2)
            self.assertTrue(any("jsonrpsee-middleware:" in e for e in errors))
            self.assertTrue(any("jsonrpsee-rpc-logger:" in e for e in errors))

    def test_rejects_unbounded_into_body_collect_outside_ratchet(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_file(
                root,
                "services/zinder/src/new_scrape.rs",
                "async fn scrape(resp: Response) {\n"
                "    let _ = resp\n"
                "        .into_body()\n"
                "        .collect()\n"
                "        .await;\n"
                "}\n",
            )
            errors = hygiene.check(root)
            self.assertEqual(len(errors), 1)
            self.assertIn("unbounded-http-body:", errors[0])

    def test_allows_limited_into_body_collect(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_file(
                root,
                "services/zinder/src/new_scrape.rs",
                "async fn scrape(resp: Response) {\n"
                "    let _ = Limited::new(resp.into_body(), 1024).collect().await;\n"
                "}\n",
            )
            self.assertEqual(hygiene.check(root), [])


if __name__ == "__main__":
    unittest.main()
