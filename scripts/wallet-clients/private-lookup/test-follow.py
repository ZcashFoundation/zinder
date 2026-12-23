#!/usr/bin/env python3
"""Exercise live Testnet publication rotation without network or Docker."""
from collections import Counter
import json
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import follow
import regtest

TXID = "ab" * 32
WATCH = {"script": "76a914" + "11" * 20 + "88ac", "events": [{"height": 100, "txid": TXID, "received": 5}],
         "display": None, "prefix": None}
CLEAN = {"grpc": {}, "refused": 0, "pir_get": 1, "history_queries": 1, "display_queries": 0}


def publication(generation, height, block_hash=None, read_from=None):
    return {"publication": {"generation": generation, "height": height, "hash": block_hash or str(height),
                            "read_from": read_from},
            "maps": {}, "restored": False, "reads": {"GetTransaction": 0}}


def interrupted(target, status="anchor_conflict", **calls):
    return {"height": target["height"], "hash": target["hash"], "wallet": {"status": status},
            "attempts": dict(CLEAN, **calls)}


def complete(target, **calls):
    state = {"received": [{"height": 100, "tx": follow.tx_digest(TXID), "value": 5}],
             "spent": [], "unspent": [{"value": 5}], "balance": 5}
    wallet = {"status": "complete", "covered_through": target["height"], "unresolved": 0,
              "state": state, "display": {"result": "absent_in_shard"}}
    return {"height": target["height"], "hash": target["hash"], "wallet": wallet,
            "attempts": dict(CLEAN, display_queries=1, **calls)}


def failed(stdout):
    return subprocess.CalledProcessError(1, "sync-live", output=stdout)


class Clock:
    """Advance only when the runner sleeps."""

    def __init__(self):
        self.now = 0.0

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


def verifier(infos, outcomes, generation=2, scans=None):
    """A runner whose publications, scans, and wallet cases are given."""
    def attempt(name, target):
        return outcomes[name, target["height"], target["hash"]]

    scans = scans or {}
    runner = Mock(previous={}, report={"superseded": [], "publications": []},
                  watches={"a": WATCH, "b": WATCH}, publication=Mock(side_effect=infos),
                  advance_scan=Mock(side_effect=lambda h: dict(height=h, hash=scans.get(h, str(h)), blocks=0)),
                  request=Mock(return_value={"state": "ready", "publication": {"generation": generation}}),
                  attempt=Mock(side_effect=attempt))
    runner.rotated = lambda generation: follow.LiveTestnet.rotated(runner, generation)
    return runner


class VerifyTests(unittest.TestCase):

    def test_rotation_retries_and_records_every_case_counter(self):
        old, new = publication(1, 100), publication(2, 101)
        first, second = {"height": 100, "hash": "100"}, {"height": 101, "hash": "101"}
        runner = verifier([old, new], {
            ("a", 100, "100"): (interrupted(first, history_queries=3), None),
            ("b", 100, "100"): (complete(first, history_queries=4), None),
            ("a", 101, "101"): (complete(second), None),
            ("b", 101, "101"): (complete(second), None),
        })
        follow.LiveTestnet.verify(runner, "rotation", ["a", "b"])
        [superseded] = runner.report["superseded"]
        self.assertEqual(superseded["publication"], old["publication"])
        self.assertEqual(superseded["cases"]["a"], {"status": "anchor_conflict",
                                                     "attempts": dict(CLEAN, history_queries=3)})
        self.assertEqual(superseded["cases"]["b"], {"status": "complete",
                                                     "attempts": dict(CLEAN, display_queries=1, history_queries=4)})
        self.assertEqual(runner.report["publications"][0]["publication"]["generation"], 2)
        runner.request.assert_called_once_with("status-live", None)

    def test_rotated_refused_case_is_fatal(self):
        old, new = publication(1, 100), publication(2, 101)
        first = {"height": 100, "hash": "100"}
        runner = verifier([old, new], {
            ("a", 100, "100"): (interrupted(first, refused=1), None),
            ("b", 100, "100"): (interrupted(first), None),
        })
        with self.assertRaisesRegex(RuntimeError, "a: unexpected wallet transport"):
            follow.LiveTestnet.verify(runner, "rotation", ["a", "b"])
        runner.request.assert_not_called()
        self.assertFalse(runner.report["superseded"])

    def test_interrupted_case_does_not_excuse_a_failed_sibling(self):
        old, new = publication(1, 100), publication(2, 101)
        first = {"height": 100, "hash": "100"}
        runner = verifier([old, new], {
            ("a", 100, "100"): (interrupted(first), None),
            ("b", 100, "100"): ({"error": "failed", "attempts": CLEAN}, failed("")),
        })
        with self.assertRaisesRegex(RuntimeError, "b: wallet probe failed"):
            follow.LiveTestnet.verify(runner, "rotation", ["a", "b"])
        runner.request.assert_not_called()
        self.assertFalse(runner.report["superseded"])

    def test_generic_failure_is_not_retried_after_rotation(self):
        for result in ({"error": "failed", "attempts": CLEAN}, None):
            with self.subTest(report=result is not None):
                runner = verifier([publication(1, 100), publication(2, 101)], {
                    ("a", 100, "100"): (result, failed("")),
                })
                with self.assertRaisesRegex(RuntimeError, "a: (wallet probe failed|missing wallet attempt report)"):
                    follow.LiveTestnet.verify(runner, "rotation", ["a"])
                runner.advance_scan.assert_called_once_with(100)
                runner.request.assert_not_called()

    def test_interruption_without_a_new_publication_is_fatal(self):
        first = {"height": 100, "hash": "100"}
        runner = verifier([publication(1, 100)], {
            ("a", 100, "100"): (interrupted(first, status="unavailable"), None),
        }, generation=1)
        with self.assertRaisesRegex(RuntimeError, "without a new publication"):
            follow.LiveTestnet.verify(runner, "stable", ["a"])
        self.assertFalse(runner.report["superseded"])

    def test_interrupted_case_cannot_return_a_stale_ledger(self):
        target = {"height": 100, "hash": "100"}
        for status in follow.INTERRUPTED:
            with self.subTest(status=status):
                stale = interrupted(target, status=status)
                stale["wallet"]["state"] = {"balance": 5}
                with self.assertRaisesRegex(RuntimeError, "stale ledger"):
                    follow.check_wallet("a", WATCH, stale, target, "complete")

    def test_failed_probe_keeps_only_its_redacted_counts(self):
        with tempfile.TemporaryDirectory() as directory:
            report = json.dumps({"error": "failed", "attempts": dict(CLEAN, refused=1)})
            runner = Mock(watches={"a": WATCH}, directory=Path(directory), scan=Path(directory, "wallet.pb"),
                          request=Mock(side_effect=failed(report + "\n")))
            result, failure = follow.LiveTestnet.attempt(runner, "a", {"height": 100, "hash": "100"})
            self.assertEqual(result, {"error": "failed", "attempts": dict(CLEAN, refused=1)})
            with self.assertRaisesRegex(RuntimeError, "a: unexpected wallet transport"):
                follow.audit("a", result, failure)
            runner.request.side_effect = failed("")
            with self.assertRaisesRegex(RuntimeError, "a: missing wallet attempt report"):
                follow.audit("a", *follow.LiveTestnet.attempt(runner, "a", {"height": 100, "hash": "100"}))


class StopTests(unittest.TestCase):
    def test_an_earlier_exit_cannot_count_as_the_requested_stop(self):
        for sig, status in ((signal.SIGTERM, 0), (signal.SIGKILL, 7), (signal.SIGKILL, -signal.SIGKILL)):
            script = "import time; time.sleep(10)" if status < 0 else f"raise SystemExit({status})"
            with self.subTest(status=status), subprocess.Popen([sys.executable, "-c", script]) as process:
                if status < 0:
                    process.kill()
                self.assertEqual(process.wait(timeout=5), status)
                runner = SimpleNamespace(process=process)
                with self.assertRaises(RuntimeError):
                    follow.LiveTestnet.stop(runner, sig)
                follow.LiveTestnet.stop(runner)

    def test_stop_checks_the_signal_and_the_final_status(self):
        for sig, status, accepted in ((signal.SIGTERM, 0, True), (signal.SIGKILL, -signal.SIGKILL, True),
                                      (signal.SIGTERM, -signal.SIGTERM, False), (signal.SIGKILL, 0, False)):
            with self.subTest(sig=sig, status=status):
                process = Mock(returncode=None)
                process.poll.return_value = None
                process.wait.return_value = status
                runner = SimpleNamespace(process=process)
                if accepted:
                    follow.LiveTestnet.stop(runner, sig)
                else:
                    with self.assertRaises(RuntimeError):
                        follow.LiveTestnet.stop(runner, sig)
                process.send_signal.assert_called_once_with(sig)
                self.assertIsNone(runner.process)

    def test_send_signal_can_discover_an_earlier_kill_after_poll(self):
        process = Mock(returncode=None)
        process.poll.return_value = None
        process.send_signal.side_effect = lambda _: setattr(process, "returncode", -signal.SIGKILL)
        process.wait.return_value = -signal.SIGKILL
        with self.assertRaises(RuntimeError):
            follow.LiveTestnet.stop(SimpleNamespace(process=process), signal.SIGKILL)

    def test_timeout_kills_and_reaps_the_publisher(self):
        process = Mock(returncode=None)
        process.poll.return_value = None
        process.wait.side_effect = [subprocess.TimeoutExpired("publisher", 30), -signal.SIGKILL]
        runner = SimpleNamespace(process=process)
        with self.assertRaises(subprocess.TimeoutExpired):
            follow.LiveTestnet.stop(runner)
        process.kill.assert_called_once()
        self.assertEqual(process.wait.call_count, 2)
        self.assertIsNone(runner.process)

    def test_final_stop_fails_a_successful_run_but_preserves_an_earlier_failure(self):
        for failure in (None, RuntimeError("wallet probe failed"), KeyboardInterrupt()):
            stopped = RuntimeError("unexpected publisher exit")
            runner = Mock(owner="fixture", exercise=Mock(side_effect=failure), stop=Mock(side_effect=stopped))
            with (
                self.subTest(failure=failure),
                patch.object(follow, "LiveTestnet", return_value=runner),
                patch.object(follow, "run", side_effect=["container", ""]) as docker,
            ):
                with self.assertRaises(type(failure or stopped)) as raised:
                    follow.follow(None, None, 0)
                self.assertIs(raised.exception, failure or stopped)
                runner.stop.assert_called()
                docker.assert_called_with("docker", "rm", "-f", "container")


class CheckpointTests(unittest.TestCase):
    def test_only_a_checkpoint_past_the_held_height_skips_the_gap_checks(self):
        for checkpoint in (None, 99, 100, 102):
            with self.subTest(checkpoint=checkpoint), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "publisher.sqlite"
                path.touch()
                first = {"checkpoint": checkpoint, "publication": {"height": max(99, checkpoint or 0)}}
                runner = Mock(watches={"spent": WATCH}, report={"failures": {}, "publications": [{"scan": {}}]},
                              start=Mock(return_value=first), advance_scan=Mock(return_value={"blocks": 1}))
                with patch.object(follow, "CHECKPOINT", path):
                    report = follow.LiveTestnet.exercise(runner, 0)
                resumed = checkpoint in (100, 102)
                self.assertIs(report["resumed_from_checkpoint"], resumed)
                self.assertEqual("behind" in report["failures"], not resumed)
                self.assertEqual(runner.start.call_args_list[0].kwargs, {"bootstrap_through": 99})
                phases = [c.args[0] for c in runner.verify.call_args_list]
                self.assertEqual(phases, ([] if resumed else ["before_spend"]) + ["caught_up", "restarted"])
                self.assertIs(runner.verify.call_args_list[0].kwargs["first"], first)
                self.assertTrue(path.exists())

    def test_a_missing_checkpoint_cannot_skip_the_held_height(self):
        runner = Mock(watches={"spent": WATCH}, report={},
                      start=Mock(return_value={"checkpoint": None, "publication": {"height": 100}}))
        with tempfile.TemporaryDirectory() as directory, patch.object(follow, "CHECKPOINT", Path(directory) / "db"):
            with self.assertRaisesRegex(RuntimeError, "skipped the one-block gap"):
                follow.LiveTestnet.exercise(runner, 0)
        runner.verify.assert_not_called()

    def test_a_restart_requires_a_committed_checkpoint(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(follow.subprocess, "Popen") as process:
            root = Path(directory)
            runner = SimpleNamespace(directory=root, binary="publisher", socket=root,
                                     publication=Mock(return_value={"checkpoint": None}))
            follow.LiveTestnet.start(runner, bootstrap_through=99)
            self.assertEqual(process.call_args.args[0][-2:], ["--bootstrap-through", "99"])
            with self.assertRaisesRegex(RuntimeError, "without its committed checkpoint"):
                follow.LiveTestnet.start(runner)
            self.assertNotIn("--bootstrap-through", process.call_args.args[0])


class PublicationTests(unittest.TestCase):
    def harness(self, lines, replies):
        runner = Mock(previous={}, request=Mock(side_effect=replies))
        runner.process.poll.return_value = None
        runner.log.read_text.side_effect = lines
        runner.rotated = lambda generation: follow.LiveTestnet.rotated(runner, generation)
        return runner

    @patch.object(follow.time, "sleep")
    def test_updating_after_the_log_advanced_waits_for_the_same_generation(self, _sleep):
        info = publication(2, 101)
        runner = self.harness([json.dumps(info) + "\n"] * 2, [
            {"state": "updating"},
            {"state": "ready", "publication": info["publication"], "maps": {"history": []}},
        ])
        result = follow.LiveTestnet.publication(runner, None, follow.time.monotonic() + 10)
        self.assertEqual(result["publication"], info["publication"])
        self.assertEqual([c.args[0] for c in runner.request.call_args_list], ["verify-live"] * 2)

    @patch.object(follow.time, "sleep")
    def test_interrupted_verification_waits_for_the_new_publication(self, _sleep):
        old, new = publication(1, 100), publication(2, 101)
        runner = self.harness([json.dumps(p) + "\n" for p in (old, new)], [
            {"state": "interrupted", "publication": old["publication"]},
            {"state": "updating"},
            {"state": "ready", "publication": new["publication"], "maps": {"history": []}},
        ])
        result = follow.LiveTestnet.publication(runner, None, follow.time.monotonic() + 10)
        self.assertEqual(result["publication"], new["publication"])
        self.assertEqual([c.args[0] for c in runner.request.call_args_list],
                         ["verify-live", "status-live", "verify-live"])

    def test_verification_failure_is_not_retried(self):
        info = publication(1, 100)
        failure = subprocess.CalledProcessError(1, "verify-live")
        runner = self.harness([json.dumps(info) + "\n"], [failure, {"state": "updating"}])
        with self.assertRaises(subprocess.CalledProcessError) as raised:
            follow.LiveTestnet.publication(runner, None, follow.time.monotonic() + 10)
        self.assertIs(raised.exception, failure)
        runner.request.assert_called_once()

    def test_interrupted_verification_without_rotation_is_fatal(self):
        info = publication(1, 100)
        runner = self.harness([json.dumps(info) + "\n"], [
            {"state": "interrupted", "publication": info["publication"]},
            {"state": "ready", "publication": info["publication"]},
        ])
        with self.assertRaisesRegex(RuntimeError, "without a new publication"):
            follow.LiveTestnet.publication(runner, None, follow.time.monotonic() + 10)


class BranchTests(unittest.TestCase):
    """The wallet scan reads block 100 as B. The publisher had published A."""

    def run_verify(self, clock, *updates):
        old = publication(1, 100, "A")

        def published():
            return [old] + [info for delay, info in updates if clock.now >= delay]

        scans = {99: "99", 100: "B", 103: "C"}
        outcomes = {("a", h, block): (complete({"height": h, "hash": block}), None)
                    for h, block in scans.items()}
        runner = verifier([], outcomes, scans=scans)
        runner.process.poll.return_value = None
        runner.log.read_text.side_effect = lambda: "".join(json.dumps(info) + "\n" for info in published())
        runner.request.side_effect = lambda action, _: dict(published()[-1], state="ready")
        runner.publication = lambda after, deadline: follow.LiveTestnet.publication(runner, after, deadline)
        runner.replaced = lambda published: follow.LiveTestnet.replaced(runner, published)
        with patch.object(follow, "time", SimpleNamespace(monotonic=clock.monotonic, sleep=clock.sleep)):
            follow.LiveTestnet.verify(runner, "advance", ["a"], first=old)
        return runner

    def test_delayed_same_height_or_higher_rebuild_is_superseded(self):
        for successor in (publication(2, 100, "B", read_from=100), publication(2, 103, "C", read_from=97)):
            with self.subTest(successor=successor["publication"]):
                clock = Clock()
                runner = self.run_verify(clock, (20, successor))
                [superseded] = runner.report["superseded"]
                self.assertEqual((superseded["publication"]["hash"], superseded["scan"]["hash"]), ("A", "B"))
                self.assertEqual(superseded["successor"], successor["publication"])
                self.assertEqual(runner.report["publications"][0]["publication"], successor["publication"])
                self.assertTrue(follow.POLL < clock.now <= 2 * follow.POLL)

    def test_only_a_rebuilt_range_covering_the_disputed_height_explains_a_mismatch(self):
        for updates in ([], [(0, publication(2, 101, "A2", read_from=101))],
                        [(0, publication(2, 99, read_from=99))], [(0, publication(2, 99))]):
            with self.subTest(updates=updates):
                clock = Clock()
                with self.assertRaisesRegex(RuntimeError, "different Testnet branches"):
                    self.run_verify(clock, *updates)
                self.assertEqual(clock.now, 2 * follow.POLL)

    def test_retry_skips_a_shorter_generation_that_overtook_the_replacement(self):
        replacement = publication(2, 100, "B", read_from=100)
        shorter = publication(3, 99, read_from=99)
        for final in (publication(4, 100, "B", read_from=100), publication(4, 103, "C", read_from=100)):
            with self.subTest(final=final["publication"]):
                runner = self.run_verify(Clock(), (1, replacement), (1, shorter), (40, final))
                self.assertEqual(runner.report["superseded"][0]["successor"], replacement["publication"])
                self.assertEqual(runner.report["publications"][0]["publication"], final["publication"])
                self.assertEqual([c.args[0] for c in runner.advance_scan.call_args_list],
                                 [100, final["publication"]["height"]])
                runner.attempt.assert_called_once()


class WrongNetworkDiagnosticTests(unittest.TestCase):
    def test_pir_check_command_mounts_host_binary_and_ca_bundle_ro(self):
        cmd = regtest.pir_check_command(
            ["docker", "run", "--network", "container:idx"],
            bin_dir=Path("/tmp/zinder-bin"),
            image="unused-image",
            runtime=regtest.RUNTIME,
            network="zcash-regtest",
        )
        self.assertIn("/tmp/zinder-bin/zinder:/zinder:ro", cmd)
        self.assertIn(f"{regtest.CA_BUNDLE}:{regtest.CA_BUNDLE}:ro", cmd)
        self.assertIn("--entrypoint", cmd)
        self.assertIn(regtest.RUNTIME, cmd)
        self.assertEqual(
            cmd[-9:],
            ["pir", "check", "--json", "--lightwalletd", "http://127.0.0.1:9067",
             "--server", "http://127.0.0.1:19090", "--network", "zcash-regtest"],
        )

    def test_pir_check_command_uses_image_directly_when_no_host_bin_dir(self):
        cmd = regtest.pir_check_command(
            ["docker", "run", "--network", "container:idx"],
            bin_dir=None,
            image="ghcr.io/zcashfoundation/zinder:test",
            runtime=regtest.RUNTIME,
            network="zcash-testnet",
        )
        self.assertIn("ghcr.io/zcashfoundation/zinder:test", cmd)
        self.assertNotIn("--entrypoint", cmd)
        self.assertNotIn(f"{regtest.CA_BUNDLE}:{regtest.CA_BUNDLE}:ro", cmd)
        self.assertEqual(cmd[-2:], ["--network", "zcash-testnet"])

    def test_evaluate_pir_check_accepts_expected_outcomes_and_rejects_client_setup(self):
        regtest_ok = json.dumps({
            "network": "zcash-regtest",
            "tip_height": 10010,
            "history": {"status": "current"},
            "display": {"status": "current"},
        })
        res = regtest.evaluate_pir_check("zcash-regtest", 0, regtest_ok, expected_height=10010)
        self.assertEqual(res["exit_code"], 0)
        self.assertEqual(res["report"]["history"]["status"], "current")

        mainnet_err = json.dumps({"error": "wrong_network", "message": "wrong chain"})
        res = regtest.evaluate_pir_check("zcash-mainnet", 1, mainnet_err, expected_height=10010)
        self.assertEqual(res["exit_code"], 1)
        self.assertEqual(res["report"]["error"], "wrong_network")

        testnet_err = json.dumps({
            "network": "zcash-testnet",
            "tip_height": 10010,
            "history": {"status": "wrong_network"},
            "display": {"status": "wrong_network"},
        })
        res = regtest.evaluate_pir_check("zcash-testnet", 1, testnet_err, expected_height=10010)
        self.assertEqual(res["exit_code"], 1)
        self.assertEqual(res["report"]["display"]["status"], "wrong_network")

        client_setup = json.dumps({"error": "client_setup", "message": "CA bundle missing"})
        for network in ("zcash-regtest", "zcash-mainnet", "zcash-testnet"):
            with self.subTest(network=network), self.assertRaisesRegex(RuntimeError, "client_setup"):
                regtest.evaluate_pir_check(network, 1, client_setup, expected_height=10010)

        with self.assertRaisesRegex(RuntimeError, "expected both PIR statuses wrong_network"):
            regtest.evaluate_pir_check("zcash-testnet", 1, json.dumps({
                "network": "zcash-testnet",
                "tip_height": 10010,
                "history": {"status": "wrong_network"},
                "display": {"status": "current"},
            }))

    def test_reconcile_wrong_network_counters(self):
        before_lwd = Counter({("GetLatestBlock", "ok"): 5})
        after_lwd = Counter({("GetLatestBlock", "ok"): 7, ("GetLightdInfo", "ok"): 3})
        before_native = Counter({"calls": 2, "blocks": 100, "transactions": 0})
        after_native = Counter(before_native)
        summary = regtest.reconcile_wrong_network_counters(
            before_lwd, after_lwd, before_native, after_native
        )
        self.assertEqual(
            summary["lightwalletd"],
            {"GetLatestBlock:ok": 2, "GetLightdInfo:ok": 3},
        )
        self.assertEqual(summary["native_index"], {})

        # Counter reset is rejected.
        with self.assertRaisesRegex(RuntimeError, "counters reset"):
            regtest.reconcile_wrong_network_counters(
                after_lwd, before_lwd, before_native, after_native
            )

        # Identifying fallback RPC is rejected.
        bad_lwd = Counter(after_lwd)
        bad_lwd[("GetTransaction", "ok")] += 1
        with self.assertRaisesRegex(RuntimeError, "unexpected identifying wallet RPC"):
            regtest.reconcile_wrong_network_counters(
                before_lwd, bad_lwd, before_native, after_native
            )

        # Missing expected counter is rejected.
        missing_lwd = Counter({("GetLatestBlock", "ok"): 6, ("GetLightdInfo", "ok"): 3})
        with self.assertRaisesRegex(RuntimeError, "unexpected lightwalletd method/status counts"):
            regtest.reconcile_wrong_network_counters(
                before_lwd, missing_lwd, before_native, after_native
            )

        # Unexpected native listener traffic is rejected.
        bad_native = Counter(after_native)
        bad_native["calls"] += 1
        with self.assertRaisesRegex(RuntimeError, "unexpected native listener traffic"):
            regtest.reconcile_wrong_network_counters(
                before_lwd, after_lwd, before_native, bad_native
            )

    def test_check_wrong_network_requires_passing_regtest_control_first(self):
        fixture = SimpleNamespace(
            anchor={"height": 10010, "hash": "ab" * 32},
            report={"cases": {}},
            request_status_counters=Mock(return_value=Counter()),
            native_ranges=Mock(return_value=Counter()),
            run_pir_check=Mock(return_value=(1, json.dumps({
                "network": "zcash-regtest",
                "tip_height": 10010,
                "history": {"status": "behind"},
                "display": {"status": "below_floor"},
            }))),
        )
        with self.assertRaisesRegex(RuntimeError, "expected exit 0"):
            regtest.Fixture.check_wrong_network(fixture)
        fixture.run_pir_check.assert_called_once_with("zcash-regtest")
        self.assertEqual(fixture.report["cases"], {})


if __name__ == "__main__":
    unittest.main()
