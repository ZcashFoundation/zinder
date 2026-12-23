#!/usr/bin/env python3
"""Check the devtool lightwalletd identity probe and its strict import gate.

The checks exercise comparison logic and receipt shape only. They never dial a
server; the live run records its own observations.
"""
import importlib.util
import unittest
from pathlib import Path

import coverage_counterparty_roles as roles

HERE = Path(__file__).resolve().parent


def load(name):
    path = HERE / (name + ".py")
    spec = importlib.util.spec_from_file_location(name.replace("-", "_"), path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


identity = load("lightwalletd-identity")
compare = load("compare-lightwalletd-endpoints")
roles_runner = load("payment-roles")

REVISION = "999d51ab835037a2466763ca1a1e7739a26b72c1"
STALE = "6b4e686b6b2e6b5e8d7e6f5a4b3c2d1e0f9a8b7c"
ANCHOR = "f8c105c0f6308acf628a6f74634c1ef90cd59e72aa7bf4ba3fea33b1ae1b4728"
OTHER = "ab" * 32
READY = {"zinder_commit": REVISION, "current_tip": 150, "current_hash": ANCHOR}


def observation(**changes):
    base = {
        "chain_name": "test",
        "build_git_commit": REVISION,
        "version": "0.22.0",
        "vendor": "Zinder",
        "sapling_activation_height": 1,
        "consensus_branch_id": "e9ff75a6",
        "upgrade_name": "",
        "lightwallet_protocol_version": "1.0",
        "served_height": 150,
        "served_tip_height": 150,
        "served_tip_hash": ANCHOR,
        "anchor_height": 150,
        "anchor_hash": ANCHOR,
    }
    base.update(changes)
    return base


def probe(**changes):
    record = identity.evaluate(observation(**changes), "test", REVISION, 150, ANCHOR)
    record.update({"scope": "live-probe", "endpoint": "http://127.0.0.1:24767",
                   "provenance": {"transport": "grpc", "payloads_recorded": False}})
    record.setdefault("phase", "before-admission")
    return record


class ProbeComparison(unittest.TestCase):
    def test_matching_observation_passes_every_check(self):
        record = probe()
        self.assertTrue(record["ok"])
        self.assertTrue(record["network_verified"])
        self.assertTrue(record["revision_verified"])
        self.assertTrue(record["anchor_verified"])
        self.assertEqual(record["anchor_hash"], ANCHOR)

    def test_stale_revision_is_rejected(self):
        record = identity.evaluate(observation(), "test", STALE, 150, ANCHOR)
        self.assertFalse(record["ok"])
        self.assertFalse(record["revision_verified"])
        self.assertTrue(record["network_verified"])
        self.assertTrue(record["anchor_verified"])

    def test_wrong_chain_name_is_rejected(self):
        record = identity.evaluate(observation(), "main", REVISION, 150, ANCHOR)
        self.assertFalse(record["ok"])
        self.assertFalse(record["network_verified"])
        self.assertTrue(record["revision_verified"])
        self.assertTrue(record["anchor_verified"])

    def test_shifted_anchor_is_rejected(self):
        record = identity.evaluate(observation(anchor_height=149, anchor_hash=OTHER),
                                   "test", REVISION, 150, ANCHOR)
        self.assertFalse(record["ok"])
        self.assertFalse(record["anchor_verified"])
        self.assertTrue(record["revision_verified"])
        self.assertTrue(record["network_verified"])

    def test_served_height_and_tip_hash_are_recorded(self):
        record = probe(served_height=380, served_tip_height=380,
                       served_tip_hash=OTHER)
        self.assertEqual(record["served_height"], 380)
        self.assertEqual(record["served_tip_hash"], OTHER)
        self.assertTrue(record["ok"])


class StrictImport(unittest.TestCase):
    def test_structured_identity_accepts_the_probe_record(self):
        roles.structured_identity(probe(), READY, "devtool", "lightwalletd")

    def test_structured_identity_rejects_a_stale_record(self):
        with self.assertRaises(ValueError):
            roles.structured_identity(probe(build_git_commit=STALE), READY,
                                      "devtool", "lightwalletd")

    def test_structured_identity_rejects_a_shifted_anchor(self):
        with self.assertRaises(ValueError):
            roles.structured_identity(probe(anchor_hash=OTHER), READY,
                                      "devtool", "lightwalletd")


class ReceiptShape(unittest.TestCase):
    def binding(self, bound=True, endpoint="127.0.0.1:24767"):
        return {"scope": "connect syscalls", "online_commands": 2, "traced_commands": 2,
                "bound": bound, "endpoint": endpoint, "reports": []}

    def wallet_view(self, height):
        return {"server_uri": "http://127.0.0.1:24767", "chain_name": "test",
                "chain_tip_height": height}

    def live(self):
        before = probe(phase="before-admission")
        after = probe(phase="after-use", served_height=380, served_tip_height=380)
        return {"before": before, "after": after, "endpoint": "http://127.0.0.1:24767",
                "negative_controls": [probe()],
                "wallet_commands": {"engine-pays": self.binding()},
                "wallet_identity": {
                    "engine-pays": {"before_admission": self.wallet_view(150),
                                    "after_use": self.wallet_view(380)}}}

    def test_scoped_record_carries_both_observations(self):
        evidence = roles_runner.endpoint_evidence("devtool", None, self.live())
        self.assertEqual(evidence["scope"], "live-probe-before-and-after")
        self.assertTrue(evidence["anchor_verified"])
        self.assertEqual(evidence["lightwalletd_server_info"]["phase"], "after-use")
        self.assertEqual(set(evidence["observations"]),
                         {"before_admission", "after_use"})
        self.assertEqual(evidence["wallet_server_info"]["engine-pays"]["after_use"]
                         ["chain_tip_height"], 380)
        self.assertFalse(evidence["provenance"]["scope"].startswith("driver"))

    def test_missing_after_probe_is_refused(self):
        live = self.live()
        live.pop("after")
        with self.assertRaises(ValueError):
            roles_runner.endpoint_evidence("devtool", None, live)

    def test_wallet_view_of_another_server_is_refused(self):
        live = self.live()
        live["wallet_identity"]["engine-pays"]["after_use"]["server_uri"] = \
            "http://127.0.0.1:24768"
        with self.assertRaises(ValueError):
            roles_runner.endpoint_evidence("devtool", None, live)

    def wallet(self, binding):
        return type("Wallet", (), {"endpoint_binding": lambda self: binding})()

    def test_wallet_binding_requires_every_command_traced(self):
        with self.assertRaises(ValueError):
            roles_runner.wallet_endpoint_binding(
                {"engine-pays": self.wallet(self_binding(False))})

    def test_wallet_binding_rejects_mixed_endpoints(self):
        with self.assertRaises(ValueError):
            roles_runner.wallet_endpoint_binding({
                "engine-pays": self.wallet(self_binding(True)),
                "engine-receives": self.wallet(self_binding(True, "127.0.0.1:24768"))})

    def test_wallet_binding_summarizes_bound_wallets(self):
        bound = roles_runner.wallet_endpoint_binding(
            {"engine-pays": self.wallet(self_binding(True))})
        self.assertTrue(bound["engine-pays"]["bound"])


def self_binding(bound, endpoint="127.0.0.1:24767"):
    return {"bound": bound, "endpoint": endpoint}


class _FakeRpcError(RuntimeError):
    def __init__(self, code_name, message=""):
        super().__init__(message or code_name)
        self._code = type("Code", (), {"name": code_name})()

    def code(self):
        return self._code


class OperatorComparison(unittest.TestCase):
    ENDPOINT_A = "http://127.0.0.1:24767"
    ENDPOINT_B = "http://127.0.0.1:24768"
    TARGET_HASH = "34" * 32
    CONFLICT_HASH = "56" * 32

    def _specs(self, *, rev_a=REVISION, rev_b=STALE, net_a="zcash-regtest", net_b="zcash-regtest"):
        return (
            {"label": "a", "endpoint": self.ENDPOINT_A, "expected_revision": rev_a,
             "fixture_network": net_a},
            {"label": "b", "endpoint": self.ENDPOINT_B, "expected_revision": rev_b,
             "fixture_network": net_b},
        )

    def _compare(self, observer, *, left=None, right=None, anchor_height=150, target_height=200):
        default_left, default_right = self._specs()
        return compare.compare_endpoints(
            left or default_left,
            right or default_right,
            expected_network="zcash-regtest",
            expected_chain="test",
            anchor_height=anchor_height,
            anchor_hash=ANCHOR,
            target_height=target_height,
            proto_dir=HERE,
            observer=observer,
        )

    def test_match(self):
        def observer(endpoint, height, _proto_dir, timeout=30):
            rev = REVISION if endpoint == self.ENDPOINT_A else STALE
            block_hash = ANCHOR if height == 150 else self.TARGET_HASH
            return observation(
                build_git_commit=rev,
                served_height=250 if endpoint == self.ENDPOINT_A else 260,
                served_tip_height=250 if endpoint == self.ENDPOINT_A else 260,
                served_tip_hash=OTHER,
                anchor_height=height,
                anchor_hash=block_hash,
            )

        result = self._compare(observer)
        self.assertEqual(result["outcome"], "match")
        self.assertEqual(result["reason"], "anchor_and_target_agreed")
        self.assertEqual(result["target_hash"], self.TARGET_HASH)
        self.assertTrue(result["endpoints"]["a"]["anchor"]["ok"])
        self.assertTrue(result["endpoints"]["b"]["anchor"]["ok"])
        # Non-loopback endpoints and equal anchor/target heights are rejected.
        bad_left, right = self._specs()
        bad_left["endpoint"] = "https://mainnet.example.com:9067"
        with self.assertRaises(ValueError):
            self._compare(observer, left=bad_left, right=right)
        with self.assertRaises(ValueError):
            self._compare(observer, anchor_height=150, target_height=150)

    def test_wrong_network(self):
        # 1. Wire chain name disagrees (main vs test).
        def wire_mismatch(endpoint, height, _proto_dir, timeout=30):
            chain = "main" if endpoint == self.ENDPOINT_B else "test"
            rev = REVISION if endpoint == self.ENDPOINT_A else STALE
            return observation(chain_name=chain, build_git_commit=rev,
                               served_height=250, served_tip_height=250,
                               anchor_height=height, anchor_hash=ANCHOR)

        res_wire = self._compare(wire_mismatch)
        self.assertEqual(res_wire["outcome"], "wrong_network")
        self.assertEqual(res_wire["reason"], "wire_chain_mismatch")

        # 2. Testnet and Regtest share wire name "test", distinguished by independent fixture identity.
        def shared_wire(endpoint, height, _proto_dir, timeout=30):
            rev = REVISION if endpoint == self.ENDPOINT_A else STALE
            return observation(chain_name="test", build_git_commit=rev,
                               served_height=250, served_tip_height=250,
                               anchor_height=height, anchor_hash=ANCHOR)

        left, right = self._specs(net_a="zcash-regtest", net_b="zcash-testnet")
        res_fixture = self._compare(shared_wire, left=left, right=right)
        self.assertEqual(res_fixture["outcome"], "wrong_network")
        self.assertEqual(res_fixture["reason"], "fixture_network_mismatch")

    def test_conflict(self):
        # 1. Failed anchor check precludes target match even if target hashes would agree.
        target_reads = []

        def anchor_conflict(endpoint, height, _proto_dir, timeout=30):
            if height == 200:
                target_reads.append(endpoint)
            rev = REVISION if endpoint == self.ENDPOINT_A else STALE
            block_hash = ANCHOR if endpoint == self.ENDPOINT_A else self.CONFLICT_HASH
            return observation(build_git_commit=rev, served_height=250, served_tip_height=250,
                               anchor_height=height, anchor_hash=block_hash if height == 150 else self.TARGET_HASH)

        res_anchor = self._compare(anchor_conflict)
        self.assertEqual(res_anchor["outcome"], "conflict")
        self.assertEqual(res_anchor["reason"], "anchor_hash_mismatch")
        self.assertEqual(res_anchor["conflict"]["kind"], "anchor")
        self.assertEqual(res_anchor["conflict"]["height"], 150)
        self.assertEqual(res_anchor["conflict"]["disagreeing_endpoints"], ["b"])

        # 2. Verified anchors with contradictory historical target hashes.
        def target_conflict(endpoint, height, _proto_dir, timeout=30):
            rev = REVISION if endpoint == self.ENDPOINT_A else STALE
            block_hash = ANCHOR if height == 150 else (
                self.TARGET_HASH if endpoint == self.ENDPOINT_A else self.CONFLICT_HASH
            )
            return observation(build_git_commit=rev, served_height=250, served_tip_height=250,
                               anchor_height=height, anchor_hash=block_hash)

        res_target = self._compare(target_conflict)
        self.assertEqual(res_target["outcome"], "conflict")
        self.assertEqual(res_target["reason"], "target_hash_mismatch")
        self.assertEqual(res_target["conflict"]["kind"], "target")
        self.assertEqual(res_target["conflict"]["height"], 200)
        self.assertEqual(res_target["conflict"]["observed_hashes"],
                         {"a": self.TARGET_HASH, "b": self.CONFLICT_HASH})

    def test_inconclusive(self):
        def base_ok(endpoint, height):
            rev = REVISION if endpoint == self.ENDPOINT_A else STALE
            return observation(build_git_commit=rev, served_height=250, served_tip_height=250,
                               anchor_height=height,
                               anchor_hash=ANCHOR if height == 150 else self.TARGET_HASH)

        cases = [
            ("timeout", lambda ep, h, *_, **__: (
                (_ for _ in ()).throw(_FakeRpcError("DEADLINE_EXCEEDED"))
                if ep == self.ENDPOINT_B and h == 150 else base_ok(ep, h)
            ), None),
            ("unavailable_block", lambda ep, h, *_, **__: (
                (_ for _ in ()).throw(_FakeRpcError("UNAVAILABLE"))
                if ep == self.ENDPOINT_B and h == 150 else base_ok(ep, h)
            ), None),
            ("lag", lambda ep, h, *_, **__: (
                observation(build_git_commit=STALE, served_height=180, served_tip_height=180,
                            anchor_height=h, anchor_hash=ANCHOR)
                if ep == self.ENDPOINT_B else base_ok(ep, h)
            ), None),
            ("missing_coverage", lambda ep, h, *_, **__: (
                (_ for _ in ()).throw(_FakeRpcError("NOT_FOUND"))
                if ep == self.ENDPOINT_B and h == 200 else base_ok(ep, h)
            ), None),
            ("ambiguous_identity", lambda ep, h, *_, **__: base_ok(ep, h),
             self._specs(net_a="zcash-regtest", net_b="test")),
            ("unexpected_build", lambda ep, h, *_, **__: (
                observation(build_git_commit="0" * 40, served_height=250, served_tip_height=250,
                            anchor_height=h, anchor_hash=ANCHOR)
                if ep == self.ENDPOINT_B else base_ok(ep, h)
            ), None),
            ("malformed_response", lambda ep, h, *_, **__: (
                observation(build_git_commit=STALE, served_height=250, served_tip_height=250,
                            anchor_height=h, anchor_hash="not-a-hex-hash")
                if ep == self.ENDPOINT_B else base_ok(ep, h)
            ), None),
        ]
        for expected_reason, observer, custom_specs in cases:
            with self.subTest(reason=expected_reason):
                left, right = custom_specs if custom_specs is not None else self._specs()
                res = self._compare(observer, left=left, right=right)
                self.assertEqual(res["outcome"], "inconclusive")
                self.assertEqual(res["reason"], expected_reason)


if __name__ == "__main__":
    unittest.main()
