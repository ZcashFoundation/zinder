#!/usr/bin/env python3
"""Exercise the PIR replica startup and readiness checks without a network or Docker."""

import importlib.util
import json
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

SCRIPT = Path(__file__).resolve().parents[1] / "deploy/pir/replica.py"
spec = importlib.util.spec_from_file_location("replica", SCRIPT)
replica = importlib.util.module_from_spec(spec)
spec.loader.exec_module(replica)

PRODUCTS = ("enhance", "status", "transparent_history", "transaction_details", "receiver")


def respond(connection, body, status=200):
    response = connection.return_value.getresponse.return_value
    response.status = status
    response.read.return_value = json.dumps(body).encode()


class PirReplica(unittest.TestCase):
    def test_preflight_leaves_space_for_a_cold_copy_and_for_the_host(self):
        cpu = "avx avx2 bmi1 bmi2 f16c fma abm movbe xsave pclmulqdq"
        host = {
            "cpuinfo": cpu, "cpu.max": "1600000 100000",
            "meminfo": f"MemTotal: {128 * 1024**2} kB", "memory.max": str(112 * replica.GIB),
        }
        disk = SimpleNamespace(total=500_000_000_000, free=126 * replica.GIB)
        with (
            patch.object(Path, "read_text", lambda path: host[path.name]),
            patch.object(Path, "exists", return_value=True),
            patch.object(replica.subprocess, "check_output", return_value=b"0 /data") as usage,
            patch.object(replica.os, "sched_getaffinity", return_value=range(16)),
            patch.object(replica.os, "access", return_value=True),
            patch.object(replica.shutil, "disk_usage", return_value=disk),
            patch("builtins.print"),
        ):
            replica.check_host()
            for key, invalid, expected in (
                ("cpuinfo", cpu.replace("avx2", ""), "avx2"),
                ("cpu.max", "800000 100000", "vCPUs"),
                ("memory.max", "max", "memory limit"),
                ("memory.max", str(120 * replica.GIB), "outside that limit"),
            ):
                with patch.dict(host, {key: invalid}), self.assertRaisesRegex(SystemExit, expected):
                    replica.check_host()
            disk.free = 20 * replica.GIB
            with self.assertRaisesRegex(SystemExit, "126 GiB"):
                replica.check_host()
            usage.return_value = b"52428800 /data"
            with self.assertRaisesRegex(SystemExit, "76 GiB"):
                replica.check_host()
            usage.return_value = b"111149056 /data"
            replica.check_host()
            disk.free -= 1
            with self.assertRaisesRegex(SystemExit, "20 GiB"):
                replica.check_host()

    def test_probe_uses_the_replica_and_all_products(self):
        with patch.object(replica.socket, "gethostbyname", return_value="172.24.0.2"), \
                patch.object(replica.os, "execv") as launch:
            replica.run("probe")
            launch.assert_called_once_with(replica.PROBE, [
                replica.PROBE, "--server", "http://172.24.0.2:8090",
                "--products", ",".join(sorted(PRODUCTS)),
            ])

    @patch.object(replica, "HTTPConnection")
    def test_readiness_during_startup_names_the_listener(self, management):
        management.return_value.request.side_effect = ConnectionRefusedError()
        with self.assertRaisesRegex(SystemExit, "waiting for the query server to start"):
            replica.run("ready")

    @patch.object(replica, "cached_mib")
    @patch.object(replica, "HTTPConnection")
    def test_health_requires_every_product_running_but_not_ready(self, management, cached):
        loading = {"phase": "running", "ready": False}
        products = dict.fromkeys(PRODUCTS, loading)
        respond(management, {"ready": False, "products": products})
        with patch("builtins.print"):
            replica.run("alive")
        management.return_value.request.assert_called_with("GET", "/health")
        for name in PRODUCTS:
            for state in (None, "not a product", dict(loading, phase="failed"), dict(loading, phase="stopping")):
                with self.subTest(product=name, state=state):
                    changed = products.copy()
                    if state is None:
                        del changed[name]
                    else:
                        changed[name] = state
                    respond(management, {"ready": False, "products": changed})
                    with self.assertRaisesRegex(SystemExit, f"PIR is not running {name}\\."):
                        replica.run("alive")
        for report in ([], {}, {"products": []}):
            respond(management, report)
            with self.assertRaisesRegex(SystemExit, "no products"):
                replica.run("alive")
        for status in (503, 500, 404):
            respond(management, {"ready": True, "products": products}, status)
            with self.assertRaisesRegex(SystemExit, f"/health returned HTTP {status}"):
                replica.run("alive")
        response = management.return_value.getresponse.return_value
        response.status = 200
        response.read.return_value = b"{"
        with self.assertRaises(ValueError):
            replica.run("alive")
        response.read.return_value = b" " * (replica.METADATA_LIMIT + 1)
        with self.assertRaisesRegex(SystemExit, "exceeds 2 MiB"):
            replica.run("alive")
        management.return_value.request.side_effect = ConnectionRefusedError()
        with self.assertRaisesRegex(SystemExit, "not listening"):
            replica.run("alive")
        cached.assert_not_called()

    @patch.object(replica, "cached_mib", return_value=1250)
    @patch.object(replica, "HTTPConnection")
    def test_readiness_requires_every_product_running_and_ready(self, management, cached):
        running = {"phase": "running", "ready": True}
        products = dict.fromkeys(PRODUCTS, running)
        respond(management, {"ready": True, "products": products})
        with patch("builtins.print"):
            replica.run("ready")
        cached.assert_not_called()
        for name in PRODUCTS:
            for state in (None, dict(running, ready=False), dict(running, phase="failed")):
                with self.subTest(product=name, state=state):
                    changed = products.copy()
                    if state is None:
                        del changed[name]
                    else:
                        changed[name] = state
                    respond(management, {"ready": True, "products": changed})
                    phase = "failed for" if state and state["phase"] == "failed" else "waiting for"
                    with self.assertRaisesRegex(SystemExit, f"PIR {phase} {name}") as failure:
                        replica.run("ready")
                    self.assertEqual("1,250 MiB cached" in str(failure.exception), phase == "waiting for")
        for status, ready in ((503, True), (200, False)):
            respond(management, {"ready": ready, "products": products}, status)
            with self.assertRaises(SystemExit):
                replica.run("ready")
        cached.side_effect = replica.subprocess.CalledProcessError(1, ["du"])
        respond(management, {"ready": False, "products": products}, 503)
        with self.assertRaisesRegex(SystemExit, "PIR waiting for the query server$"):
            replica.run("ready")

    def test_assignment_covers_every_slot_of_the_combined_worker(self):
        config = json.loads(SCRIPT.with_name("query-server.json").read_text())
        settings = config["enhance"]["settings"]
        self.assertEqual(settings["role"], "combined")
        self.assertEqual(settings["sealed_shards"], 6)
        self.assertEqual(settings["synchronization"]["shards"], list(range(6)))

    def test_configuration_keeps_all_products_and_management_private(self):
        config = json.loads(SCRIPT.with_name("query-server.json").read_text())
        self.assertEqual(config["management_listen"], "127.0.0.1:18081")
        for product in PRODUCTS:
            self.assertTrue(config[product]["enabled"])
        history = config["transparent_history"]["settings"]
        self.assertTrue(history["full_holdings"])
        self.assertNotIn("archive_upstream", history)
        self.assertGreaterEqual(history["bootstrap_max_bytes"], 96 * replica.GIB)

    @patch.object(replica, "HTTPConnection")
    def test_start_uses_the_same_configuration_as_the_offline_check(self, connection):
        config = json.loads(SCRIPT.with_name("query-server.json").read_text())
        with (
            patch.object(replica, "check_host"),
            patch.object(replica.socket, "gethostbyname", return_value="172.24.0.2"),
            patch.object(Path, "read_text", return_value=json.dumps(config)),
            patch.object(Path, "write_text") as write,
            patch.object(replica.subprocess, "call", return_value=0) as check,
            patch.object(replica.os, "execv") as launch,
        ):
            replica.run("check")
            launch.assert_not_called()
            check.assert_called_once()
            config["public_listen"] = "172.24.0.2:8090"
            self.assertEqual(json.loads(write.call_args.args[0]), config)
            replica.run("start")
            self.assertEqual(write.call_count, 2)
            self.assertEqual(json.loads(write.call_args.args[0]), config)
            self.assertEqual(check.call_args.args[0], [*launch.call_args.args[1], "--check"])
            connection.assert_not_called()
            check.return_value = 1
            with self.assertRaises(SystemExit):
                replica.run("start")
            self.assertEqual(check.call_count, 3)
            launch.assert_called_once()


if __name__ == "__main__":
    unittest.main()
