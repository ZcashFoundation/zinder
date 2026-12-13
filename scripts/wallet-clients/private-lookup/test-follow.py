#!/usr/bin/env python3
"""Exercise live Testnet publication rotation without network or Docker."""
import subprocess
import unittest
from unittest.mock import Mock

import follow


def publication(generation, height):
    return {"publication": {"generation": generation, "height": height, "hash": str(height)},
            "maps": {}, "restored": False, "reads": {"GetTransaction": 0}}


class VerifyTests(unittest.TestCase):
    def harness(self, infos, sync):
        return Mock(previous={}, report={"superseded": [], "publications": []},
                    publication=Mock(side_effect=infos),
                    advance_scan=Mock(side_effect=lambda h: {"height": h, "hash": str(h), "blocks": 0}),
                    request=Mock(return_value={"state": "ready", "publication": {"generation": 2}}), sync=sync)

    def test_stable_generation_error_propagates(self):
        info = publication(1, 100)
        runner = self.harness([info], Mock(side_effect=subprocess.CalledProcessError(1, "sync")))
        runner.request.return_value["publication"]["generation"] = 1
        with self.assertRaises(subprocess.CalledProcessError):
            follow.LiveTestnet.verify(runner, "stable", ["wallet"])
        runner.sync.assert_called_once()
        self.assertFalse(runner.report["superseded"])

    def test_changed_generation_retries_new_height_and_records_old_attempt(self):
        old, new = publication(1, 100), publication(2, 101)
        runner = self.harness([old, new], Mock(side_effect=[subprocess.CalledProcessError(1, "sync"), {"ok": True}]))
        result = follow.LiveTestnet.verify(runner, "rotation", ["wallet"])
        self.assertEqual(result["height"], 101)
        self.assertEqual([c.args[0] for c in runner.advance_scan.call_args_list], [100, 101])
        self.assertEqual(runner.report["superseded"][0]["publication"], old["publication"])
        self.assertEqual(runner.report["superseded"][0]["scan"]["height"], 100)
        self.assertEqual(runner.report["publications"][0]["publication"]["generation"], 2)

    def test_wallet_retries_interrupted_history_without_accepting_a_stale_ledger(self):
        old, new = publication(1, 100), publication(2, 101)
        attempts = {"grpc": {}, "refused": 0, "pir_get": 1, "display_queries": 0}
        for status in ("anchor_conflict", "unavailable"):
            with self.subTest(status=status):
                def sync(name, target, status=status):
                    if target["height"] == 100:
                        result = dict(target, wallet={"status": status}, attempts=attempts)
                        follow.check_wallet(name, {}, result, target, "complete")
                    return {"height": target["height"]}

                runner = self.harness([old, new], Mock(side_effect=sync))
                follow.LiveTestnet.verify(runner, "rotation", ["wallet"])
                self.assertEqual(len(runner.report["superseded"]), 1)
                self.assertEqual(runner.report["publications"][0]["cases"], {"wallet": {"height": 101}})

                stale = dict(height=100, hash="100", wallet={"status": status, "state": {"balance": 5}},
                             attempts=attempts)
                with self.assertRaisesRegex(RuntimeError, "stale ledger"):
                    follow.check_wallet("wallet", {}, stale, old["publication"], "complete")


if __name__ == "__main__":
    unittest.main()
