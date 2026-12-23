#!/usr/bin/env python3
"""Offline unit tests for interrupted-zkool.py and partial_range_same_store_restart."""
import argparse
import importlib.util
import json
import sqlite3
import tempfile
import types
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent


def load_module():
    path = HERE / "interrupted-zkool.py"
    spec = importlib.util.spec_from_file_location("interrupted_zkool", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


M = load_module()
REVISION = "a" * 40
TIP_HASH = "12" * 32


class FakeAbort(RuntimeError):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code
        self.message = message


class FakeContext:
    def abort(self, code, message):
        raise FakeAbort(code, message)


class FakePb:
    class BlockID:
        def __init__(self, height, block_hash=b""):
            self.height = height
            self.hash = block_hash

        @classmethod
        def FromString(cls, raw):
            data = json.loads(raw.decode())
            return cls(data["height"], bytes.fromhex(data["hash"])[::-1])

    class LightdInfo:
        def __init__(self, commit, chain, height):
            self.gitCommit = commit
            self.chainName = chain
            self.blockHeight = height

        @classmethod
        def FromString(cls, raw):
            data = json.loads(raw.decode())
            return cls(data["commit"], data["chain"], data["height"])

    class BlockRange:
        def __init__(self, start, end):
            self.start = FakePb.BlockID(start)
            self.end = FakePb.BlockID(end)

        @classmethod
        def FromString(cls, raw):
            data = json.loads(raw.decode())
            return cls(data["start"], data["end"])


class FakeCompactPb:
    class CompactBlock:
        def __init__(self, height):
            self.height = height

        @classmethod
        def FromString(cls, raw):
            return cls(json.loads(raw.decode())["height"])


class FakeReader:
    def __init__(self, heights=None, *, tip=200, tip_hash=TIP_HASH, revision=REVISION,
                 network="test", live_failures=0):
        self.heights = heights
        self.tip = tip
        self.tip_hash = tip_hash
        self.revision = revision
        self.network = network
        self.live_failures = live_failures
        self.live_calls = 0

    def read(self, method, request):
        if method == "GetLatestBlock":
            self.live_calls += 1
            if self.live_failures > 0:
                self.live_failures -= 1
                raise ConnectionError("restarting")
            return iter((json.dumps({"height": self.tip, "hash": self.tip_hash}).encode(),))
        if method == "GetLightdInfo":
            return iter((json.dumps({
                "commit": self.revision, "chain": self.network, "height": self.tip,
            }).encode(),))
        if method == "GetBlockRange":
            req = json.loads(request.decode())
            seq = self.heights if self.heights is not None else range(req["start"], req["end"] + 1)
            return iter(tuple(json.dumps({"height": h}).encode() for h in seq))
        return iter((b"ok",))


def write_wallet_db(directory, txs, notes):
    with sqlite3.connect(directory / "zkool.db") as db:
        db.execute("CREATE TABLE IF NOT EXISTS transactions (txid BLOB, height INTEGER, value INTEGER)")
        db.execute("CREATE TABLE IF NOT EXISTS notes (pool INTEGER, height INTEGER, cmx BLOB, value INTEGER)")
        db.execute("DELETE FROM transactions")
        db.execute("DELETE FROM notes")
        db.executemany("INSERT INTO transactions VALUES (?, ?, ?)", txs)
        db.executemany("INSERT INTO notes VALUES (?, ?, ?, ?)", notes)


class FakeServer:
    def __init__(self):
        self.stopped = False

    def stop(self, _grace):
        self.stopped = True
        return types.SimpleNamespace(wait=lambda: None)


class RangeObserverTests(unittest.TestCase):
    def test_aborts_after_exact_prefix_and_passes_subsequent_ranges(self):
        reader = FakeReader()
        observer = M.RangeObserver(reader, interrupt_after=3, pb=FakePb,
                                   compact_pb=FakeCompactPb, unavailable_code="UNAVAILABLE")
        req = json.dumps({"start": 100, "end": 110}).encode()
        delivered = []
        with self.assertRaises(FakeAbort) as raised:
            for row in observer.handle("GetBlockRange", req, FakeContext()):
                delivered.append(json.loads(row.decode())["height"])
        self.assertEqual(raised.exception.code, "UNAVAILABLE")
        self.assertEqual(raised.exception.message, M.MARKER)
        self.assertEqual(delivered, [100, 101, 102])
        self.assertEqual(observer.fault, {"start": 100, "end": 110, "delivered": 3, "last_delivered": 102})

        resumed = [json.loads(row.decode())["height"]
                   for row in observer.handle("GetBlockRange",
                                              json.dumps({"start": 103, "end": 110}).encode(),
                                              FakeContext())]
        self.assertEqual(resumed, list(range(103, 111)))
        self.assertEqual(observer.range_requests, [[100, 110], [103, 110]])

    def test_rejects_nonconsecutive_compact_range(self):
        reader = FakeReader(heights=[100, 102, 103])
        observer = M.RangeObserver(reader, interrupt_after=2, pb=FakePb,
                                   compact_pb=FakeCompactPb, unavailable_code="UNAVAILABLE")
        req = json.dumps({"start": 100, "end": 103}).encode()
        with self.assertRaisesRegex(ValueError, "nonconsecutive fixture range"):
            list(observer.handle("GetBlockRange", req, FakeContext()))


class SameStoreRestartTests(unittest.TestCase):
    def test_restart_zinder_waits_for_readiness_and_verifies_same_stores(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = root / "stores"
            (store / "wallet").mkdir(parents=True)
            (store / "wallet" / "IDENTITY").write_text("store-id-1\n")
            out = root / "out"
            out.mkdir()
            fixture = {"network": "test", "tip": 200, "tip_hash": TIP_HASH}
            reader = FakeReader(live_failures=2)
            reader.live_failures = 0

            def fake_run(cmd, stdout, stderr, timeout):
                self.assertEqual(cmd, ["docker", "compose", "restart", "zinder"])
                reader.live_failures = 2
                stdout.write(b"restarted\n")
                return 0

            ticks = iter([0.0, 1.0, 2.0, 3.0, 4.0, 5.0])
            result = M.restart_zinder(
                ["docker", "compose", "restart", "zinder"], reader, fixture, REVISION, out,
                store_dir=store, run_cmd=fake_run, pb=FakePb,
                clock=lambda: next(ticks), sleep=lambda _s: None)
            self.assertTrue(result["restarted"])
            self.assertTrue(result["same_stores_verified"])
            self.assertTrue(result["store_identity_checked"])
            self.assertEqual(result["before_live"], result["after_live"])

    def test_restart_zinder_rejects_recreated_store_identity(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = root / "stores"
            (store / "wallet").mkdir(parents=True)
            (store / "wallet" / "IDENTITY").write_text("store-id-1\n")
            out = root / "out"
            out.mkdir()
            fixture = {"network": "test", "tip": 200, "tip_hash": TIP_HASH}
            reader = FakeReader()

            def fake_run(_cmd, _stdout, _stderr, _timeout):
                (store / "wallet" / "IDENTITY").write_text("store-id-2\n")
                return 0

            with self.assertRaisesRegex(ValueError, "store identity changed"):
                M.restart_zinder(["restart"], reader, fixture, REVISION, out,
                                 store_dir=store, run_cmd=fake_run, pb=FakePb, sleep=lambda _s: None)

    def test_restart_zinder_rejects_failed_command(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            fixture = {"network": "test", "tip": 200, "tip_hash": TIP_HASH}
            with self.assertRaisesRegex(ValueError, "exit 1"):
                M.restart_zinder(["restart"], FakeReader(), fixture, REVISION, out,
                                 run_cmd=lambda *_: 1, pb=FakePb)

    def test_partial_range_same_store_restart_converges_with_control(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            fixture = {"network": "test", "birthday": 100, "tip": 110, "tip_hash": TIP_HASH}
            args = argparse.Namespace(client=Path("/fake/zkool"), interrupt_after=4)
            reader = FakeReader(tip=110)
            txs = [(b"\x01" * 32, 105, 50_000)]
            notes = [(2, 105, b"\x02" * 32, 50_000)]
            events = []

            def run_scenario(fault):
                handler_box = {}

                def fake_serve(handler):
                    handler_box["handler"] = handler
                    return FakeServer(), 45678

                def fake_run(cmd, stdout, stderr, _timeout):
                    if "--output" in cmd:
                        trace_dir = Path(cmd[cmd.index("--output") + 1])
                        trace_dir.mkdir(parents=True, exist_ok=True)
                        (trace_dir / "connect.log").write_text("connect 127.0.0.1:45678\n")
                        inner = cmd[cmd.index("--") + 1:]
                    else:
                        trace_dir = None
                        inner = cmd
                    op = inner[2]
                    if op == "sync":
                        scratch = Path(inner[6])
                        events.append(("sync", fault))
                        delivered = []
                        try:
                            for row in handler_box["handler"](
                                "GetBlockRange",
                                json.dumps({"start": 100, "end": 110}).encode(),
                                FakeContext(),
                            ):
                                delivered.append(json.loads(row.decode())["height"])
                        except FakeAbort as abort:
                            stderr.write(abort.message.encode())
                            (scratch / "height.txt").write_text(str(delivered[-1]))
                            (trace_dir / "report.json").write_text(json.dumps({
                                "status": "passed", "fallback_used": False,
                                "command_exit": 1, "connections": ["127.0.0.1:45678"],
                            }))
                            return 1
                        (scratch / "height.txt").write_text(str(delivered[-1]))
                        write_wallet_db(scratch, txs, notes)
                        (trace_dir / "report.json").write_text(json.dumps({
                            "status": "passed", "fallback_used": False,
                            "command_exit": 0, "connections": ["127.0.0.1:45678"],
                        }))
                        return 0
                    if op == "resume":
                        scratch = Path(inner[4])
                        saved = int((scratch / "height.txt").read_text())
                        events.append(("resume", saved))
                        delivered = [
                            json.loads(row.decode())["height"]
                            for row in handler_box["handler"](
                                "GetBlockRange",
                                json.dumps({"start": saved + 1, "end": 110}).encode(),
                                FakeContext(),
                            )
                        ]
                        (scratch / "height.txt").write_text(str(delivered[-1]))
                        write_wallet_db(scratch, txs, notes)
                        (trace_dir / "report.json").write_text(json.dumps({
                            "status": "passed", "fallback_used": False,
                            "command_exit": 0, "connections": ["127.0.0.1:45678"],
                        }))
                        return 0
                    if op == "report":
                        scratch = Path(inner[3])
                        height = int((scratch / "height.txt").read_text())
                        payload = {"synced_height": height, "history_entries": 1,
                                   "received_notes": 1, "balance": {"ironwood": 50_000}}
                        stdout.write(json.dumps(payload).encode())
                        return 0
                    raise AssertionError(f"unexpected op {op}")

                def restart_hook(_out):
                    events.append(("restart",))
                    return {"restarted": True, "same_stores_verified": True, "command_exit": 0}

                return M.run_arm(
                    args, fixture, reader, root / ("interrupted" if fault else "control"),
                    fault, restart_hook=restart_hook if fault else None,
                    serve_fn=fake_serve, run_cmd=fake_run,
                    observer_kwargs={"pb": FakePb, "compact_pb": FakeCompactPb,
                                     "unavailable_code": "UNAVAILABLE"},
                )

            control = run_scenario(False)
            interrupted = run_scenario(True)
            self.assertEqual(control["wallet"], interrupted["wallet"])
            self.assertEqual(events, [
                ("sync", False),
                ("sync", True),
                ("restart",),
                ("resume", 103),
            ])
            assertions = M.build_assertions("partial_range_same_store_restart", control, interrupted)
            self.assertTrue(assertions["partial_range_delivered"])
            self.assertTrue(assertions["wallet_closed_and_persisted_prefix"])
            self.assertTrue(assertions["zinder_restarted_on_same_stores"])
            self.assertTrue(assertions["ledger_converged_with_control"])


if __name__ == "__main__":
    unittest.main()
