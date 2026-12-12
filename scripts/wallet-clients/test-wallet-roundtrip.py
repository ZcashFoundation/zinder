#!/usr/bin/env python3
"""Check retry, identity, and comparability rules without contacting a faucet or wallet."""
from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import runpy
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

M = runpy.run_path(str(Path(__file__).resolve().parents[1] / "run-wallet-roundtrip.py"))
Journal = M["Journal"]
RoundTrip = M["RoundTrip"]
TXID = "ab" * 32


class RoundTripTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "journal.json"
        self.j = Journal(self.path, {"network": "regtest"})

    def test_repeat_and_changed_intent(self):
        self.assertEqual(self.j.once("payment", {"amount": 1}, lambda: TXID), TXID)
        resumed = Journal(self.path, {"network": "regtest"})
        self.assertEqual(resumed.once("payment", {"amount": 1}, self.fail), TXID)
        with self.assertRaisesRegex(ValueError, "intent differs"):
            resumed.once("payment", {"amount": 2}, self.fail)
        with self.assertRaisesRegex(ValueError, "different clients"):
            Journal(self.path, {"network": "testnet"})

    def test_ambiguous_send_recovers_only_from_observed_transaction(self):
        def lost_reply():
            raise TimeoutError("response lost after submission")
        with self.assertRaises(TimeoutError):
            self.j.once("payment", {}, lost_reply)
        resumed = Journal(self.path, {"network": "regtest"})
        with self.assertRaisesRegex(ValueError, "outcome unknown"):
            resumed.once("payment", {}, self.fail, reconcile=lambda: None)
        self.assertEqual(resumed.once("payment", {}, self.fail, reconcile=lambda: TXID), TXID)
        self.assertTrue(resumed.data["operations"]["payment"]["recovered_from_wallets"])

    def test_caller_crash_after_faucet_commit_resumes_same_id_without_post(self):
        case = RoundTrip("testnet", {}, None, self.j, None, None, 1)
        address = "utest1example"
        posts = []
        def faucet(path, data=None):
            if path == "/network":
                return {"network": "testnet", "supported_address_kinds": ["unified"], "drip_zat": M["DRIP"]}
            if path == "/faucet-status":
                return {"network": "testnet", "cause": "ready"}
            if path == "/claim":
                posts.append(data)
                raise TimeoutError("server accepted; reply was lost")
            self.assertEqual(data, None)
            self.assertEqual(path, "/status/testnet/" + posts[0]["request_id"])
            return {**posts[0], "state": "confirmed", "txid": TXID}
        with patch.dict(case.fund_live.__globals__, faucet_api=faucet):
            with self.assertRaises(TimeoutError):
                case.fund_live(address)
            self.assertEqual(case.fund_live(address), TXID)
        self.assertEqual(len(posts), 1)

    def test_regtest_mining_target_is_fixed_before_rpc(self):
        height = [150]
        calls = []
        def rpc(_url, method, *params):
            if method == "getblockcount":
                return height[0]
            self.assertEqual(method, "generate")
            calls.append(params[0])
            height[0] += params[0]
            raise TimeoutError("mined; reply was lost")
        case = RoundTrip("regtest", {"node_rpc":"local"}, rpc, self.j, None, None, 1)
        with self.assertRaises(TimeoutError):
            case.mine_to("payment", 10)
        case.mine_to("payment", 10)
        self.assertEqual(calls, [10])
        case.regtest = False
        with self.assertRaisesRegex(ValueError, "requires Regtest"):
            case.mine_to("other", 10)

    def test_shield_intent_waits_for_wallet_to_scan_mature_coinbase(self):
        self.j.data["birthday_anchor"] = 150
        wallet = Mock()
        wallet.transparent_address.return_value = "tmFixture"
        wallet.shield.return_value = TXID
        wallet.snapshot.side_effect = [{"height": 250}, {"height": 251}]
        block_tx = {"txid": TXID, "vout": [{"scriptPubKey": {"address": "tmFixture"}}]}
        def node(_endpoint, method, *_args):
            return {"getblockcount": 251, "getblockhash": "block", "getblock": {"tx": [TXID]},
                    "getrawtransaction": block_tx}[method]
        case = RoundTrip("regtest", {"node_rpc": "local"}, node, self.j, wallet, None, 10)
        def poll(_label, ready):
            self.assertFalse(ready())
            self.assertNotIn("shield", self.j.data["operations"])
            wallet.shield.assert_not_called()
            self.assertTrue(ready())
        with patch.object(case, "wait", side_effect=poll) as wait, patch.object(case, "confirm"):
            self.assertEqual(case.fund_regtest(), TXID)
        wait.assert_called_once()
        wallet.shield.assert_called_once()

    def test_cleanup_failure_prevents_success_receipt_and_retries_safely(self):
        import roundtrip_fixture
        import roundtrip_wallets
        self.addCleanup(os.umask, os.umask(0o077))
        files = Path(self.directory.name)
        state, ready = files / "wallets", files / "ready"
        ready.write_text(json.dumps(dict(native_wallet_query="native", lightwalletd="compat", node_rpc="node")))
        argv = ["roundtrip", "testnet", "--ready", str(ready), "--revision", "a" * 40,
                "--zingo", str(ready), "--zallet-backend", str(ready), "--state", str(state),
                "--wallet-rpc-port", "32082"]
        wallet = Mock()
        wallet.close.side_effect = [TimeoutError("shutdown"), None]
        def run(trip):
            return {"inputs": trip.journal.data["config"]}
        with patch.object(sys, "argv", argv), patch.object(roundtrip_fixture, "rpc", return_value=150), \
                patch.object(roundtrip_fixture, "verify", return_value={"genesis": "anchor"}), \
                patch.object(roundtrip_wallets, "Zingo"), patch.object(roundtrip_wallets, "Zallet", return_value=wallet), \
                patch.object(RoundTrip, "run", run), redirect_stdout(io.StringIO()) as output:
            with self.assertRaisesRegex(TimeoutError, "shutdown"):
                M["main"]()
            self.assertFalse((state / "receipt.json").exists())
            self.assertEqual(output.getvalue(), "")
            M["main"]()
            self.assertTrue((state / "receipt.json").is_file())
            self.assertEqual(wallet.close.call_count, 2)
            (state / "zallet").mkdir(exist_ok=True)
            (state / "zallet/daemon.pid").write_text('{"pid": 123, "start_ticks": 42}')
            wallet.close.side_effect = TimeoutError("resumed shutdown")
            with patch.object(RoundTrip, "run", side_effect=AssertionError("payment replayed")), \
                    self.assertRaisesRegex(TimeoutError, "resumed shutdown"):
                M["main"]()

    def test_changed_wallet_binary_during_shutdown_withholds_the_receipt(self):
        import roundtrip_fixture
        import roundtrip_wallets
        self.addCleanup(os.umask, os.umask(0o077))
        files = Path(self.directory.name)
        state, ready, client = files / "wallets", files / "ready", files / "client"
        ready.write_text(json.dumps(dict(native_wallet_query="native", lightwalletd="compat", node_rpc="node")))
        client.write_bytes(b"initial client")
        argv = ["roundtrip", "testnet", "--ready", str(ready), "--revision", "a"*40,
                "--zingo", str(client), "--zallet-backend", str(ready), "--state", str(state),
                "--wallet-rpc-port", "32082"]
        native = Mock()
        native.close.side_effect = lambda: client.write_bytes(b"replacement")
        with patch.object(sys, "argv", argv), patch.object(roundtrip_fixture, "rpc", return_value=150), \
                patch.object(roundtrip_fixture, "verify", return_value={"genesis":"anchor"}), \
                patch.object(roundtrip_wallets, "Zingo"), patch.object(roundtrip_wallets, "Zallet", return_value=native), \
                patch.object(RoundTrip, "run", lambda trip: {"inputs":trip.journal.data["config"]}), \
                redirect_stdout(io.StringIO()), self.assertRaisesRegex(ValueError, "changed during"):
            M["main"]()
        self.assertFalse((state / "receipt.json").exists())

    def test_corrupt_wallet_history(self):
        with self.assertRaisesRegex(ValueError, "duplicate"):
            M["wallet_tx"]({"transactions":[{"txid":TXID}] * 2}, TXID)


if __name__ == "__main__":
    unittest.main()
