#!/usr/bin/env python3
"""Compare two controlled loopback lightwalletd endpoints at an anchor and a historical target.

This opt-in wrapper sits beside `lightwalletd-identity.py` and reuses its
`observe` and `evaluate` functions without changing single-endpoint output,
full expected revision pins per Zinder build, or the plaintext loopback
restriction.

Callers must inspect the structured `outcome` and `reason` fields rather than
inferring agreement from exit status or equal tip heights. Agreement at two
sampled heights establishes neither operator independence nor permission to send
a payment.
"""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import re
import sys

HERE = Path(__file__).resolve().parent
COMMIT = re.compile(r"[0-9a-f]{40}")
KNOWN_NETWORKS = {"zcash-mainnet", "zcash-testnet", "zcash-regtest"}
WIRE_BY_NETWORK = {
    "zcash-mainnet": "main",
    "zcash-testnet": "test",
    "zcash-regtest": "test",
}


def _load_identity():
    path = HERE / "lightwalletd-identity.py"
    spec = importlib.util.spec_from_file_location("lightwalletd_identity", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


IDENTITY = _load_identity()
require = IDENTITY.require
loopback = IDENTITY.loopback
SHA256 = IDENTITY.SHA256


def _classify_exception(error, *, phase):
    """Map gRPC or validation failures to a structured inconclusive reason."""
    if isinstance(error, TimeoutError):
        return "timeout"
    code_fn = getattr(error, "code", None)
    if callable(code_fn):
        code = code_fn()
        code_name = getattr(code, "name", str(code))
        if code_name == "DEADLINE_EXCEEDED":
            return "timeout"
        if code_name in {"NOT_FOUND", "OUT_OF_RANGE"}:
            return "missing_coverage" if phase == "target" else "unavailable_block"
        if code_name in {"UNAVAILABLE", "UNIMPLEMENTED"}:
            return "unavailable_block"
        return "grpc_error"
    if isinstance(error, (ValueError, TypeError, KeyError)):
        return "malformed_response"
    return "unavailable_block"


def _validate_observation(observed, expected_block_height):
    """Check observation structure, heights, revision format, and hash encoding."""
    if not isinstance(observed, dict):
        return False, "observation is not a dictionary"
    for key in ("served_height", "served_tip_height", "anchor_height"):
        value = observed.get(key)
        if type(value) is not int or value < 0:
            return False, f"{key} is not a non-negative integer"
    if observed["anchor_height"] != expected_block_height:
        return False, "returned block height differs from requested height"
    for key in ("served_tip_hash", "anchor_hash"):
        value = observed.get(key)
        if not isinstance(value, str) or SHA256.fullmatch(value) is None:
            return False, f"{key} is not a 64-char lowercase hex digest"
    chain_name = observed.get("chain_name")
    if not isinstance(chain_name, str) or not chain_name:
        return False, "chain_name is missing"
    commit = observed.get("build_git_commit")
    if not isinstance(commit, str) or not commit:
        return False, "build_git_commit is missing"
    return True, None


def _check_fixture_network(fixture_network, expected_network):
    """Distinguish verified network, wrong network, and ambiguous fixture identity."""
    if not isinstance(fixture_network, str) or fixture_network not in KNOWN_NETWORKS:
        return "ambiguous", "fixture network identity is missing or ambiguous"
    if fixture_network != expected_network:
        return "wrong_network", f"fixture network {fixture_network!r} differs from {expected_network!r}"
    return "ok", None


def _observe_endpoint(spec, expected_network, expected_chain, anchor_height,
                      anchor_hash, target_height, proto_dir, timeout, observer):
    label = spec["label"]
    endpoint = loopback(spec["endpoint"])
    expected_revision = spec["expected_revision"]
    fixture_network = spec.get("fixture_network")
    record = {
        "label": label,
        "endpoint": endpoint,
        "expected_revision": expected_revision,
        "fixture_network": fixture_network,
        "anchor": None,
        "target": None,
        "error": None,
    }
    identity_status, identity_detail = _check_fixture_network(fixture_network, expected_network)
    record["fixture_identity_status"] = identity_status
    if identity_detail is not None:
        record["fixture_identity_detail"] = identity_detail

    try:
        anchor_obs = observer(endpoint, anchor_height, proto_dir, timeout=timeout)
    except Exception as error:  # Catch gRPC and validation failures from observe().
        record["error"] = {"phase": "anchor", "reason": _classify_exception(error, phase="anchor"),
                           "detail": f"{type(error).__name__}: {error}"}
        return record

    valid, detail = _validate_observation(anchor_obs, anchor_height)
    if not valid:
        record["error"] = {"phase": "anchor", "reason": "malformed_response", "detail": detail}
        return record

    try:
        anchor_eval = IDENTITY.evaluate(
            anchor_obs, expected_chain, expected_revision, anchor_height, anchor_hash
        )
    except Exception as error:
        record["error"] = {"phase": "anchor", "reason": "malformed_response",
                           "detail": f"{type(error).__name__}: {error}"}
        return record
    record["anchor"] = anchor_eval

    # Do not fetch target if anchor observation already failed network, build, or anchor checks.
    if identity_status != "ok" or not anchor_eval["ok"]:
        return record

    if (anchor_obs["served_height"] < target_height
            or anchor_obs["served_tip_height"] < target_height):
        record["error"] = {
            "phase": "target",
            "reason": "lag",
            "detail": (f"endpoint served tip {min(anchor_obs['served_height'], anchor_obs['served_tip_height'])} "
                       f"is below target height {target_height}"),
        }
        return record

    try:
        target_obs = observer(endpoint, target_height, proto_dir, timeout=timeout)
    except Exception as error:
        record["error"] = {"phase": "target", "reason": _classify_exception(error, phase="target"),
                           "detail": f"{type(error).__name__}: {error}"}
        return record

    valid, detail = _validate_observation(target_obs, target_height)
    if not valid:
        record["error"] = {"phase": "target", "reason": "malformed_response", "detail": detail}
        return record

    if target_obs["chain_name"] != expected_chain:
        record["target"] = target_obs
        record["error"] = {"phase": "target", "reason": "wrong_network",
                           "detail": f"wire chain changed to {target_obs['chain_name']!r}"}
        return record
    if target_obs["build_git_commit"] != expected_revision:
        record["target"] = target_obs
        record["error"] = {"phase": "target", "reason": "unexpected_build",
                           "detail": "build commit changed between anchor and target reads"}
        return record
    if (target_obs["served_height"] < target_height
            or target_obs["served_tip_height"] < target_height):
        record["target"] = target_obs
        record["error"] = {"phase": "target", "reason": "lag",
                           "detail": "endpoint tip fell below target height"}
        return record

    record["target"] = {
        "height": target_obs["anchor_height"],
        "hash": target_obs["anchor_hash"],
        "served_height": target_obs["served_height"],
        "served_tip_height": target_obs["served_tip_height"],
        "served_tip_hash": target_obs["served_tip_hash"],
    }
    return record


def compare_endpoints(left, right, *, expected_network, expected_chain,
                      anchor_height, anchor_hash, target_height,
                      proto_dir, timeout=30, observer=None):
    """Compare two controlled loopback endpoints at one anchor and one target height."""
    require(isinstance(expected_network, str) and expected_network in KNOWN_NETWORKS,
            "expected_network must be one of zcash-mainnet, zcash-testnet, or zcash-regtest")
    require(expected_chain == WIRE_BY_NETWORK[expected_network],
            "expected_chain disagrees with expected_network")
    require(type(anchor_height) is int and anchor_height > 0, "anchor_height must be a positive integer")
    require(type(target_height) is int and target_height > 0, "target_height must be a positive integer")
    require(target_height != anchor_height, "target_height must differ from anchor_height")
    require(isinstance(anchor_hash, str) and SHA256.fullmatch(anchor_hash) is not None,
            "anchor_hash must be a 64-char lowercase hex digest")
    for spec in (left, right):
        loopback(spec["endpoint"])
        rev = spec.get("expected_revision")
        require(isinstance(rev, str) and COMMIT.fullmatch(rev) is not None,
                f"{spec.get('label', 'endpoint')}: expected_revision must be a full 40-char commit")

    obs_fn = observer or IDENTITY.observe
    results = [
        _observe_endpoint(spec, expected_network, expected_chain, anchor_height,
                          anchor_hash, target_height, proto_dir, timeout, obs_fn)
        for spec in (left, right)
    ]
    endpoints = {row["label"]: row for row in results}
    base = {
        "schema_version": 1,
        "scope": "operator-comparison",
        "expected_network": expected_network,
        "expected_chain": expected_chain,
        "sampled_heights": {"anchor": anchor_height, "target": target_height},
        "anchor_hash": anchor_hash,
        "endpoints": endpoints,
        "conflict": None,
        "limits": [
            "Compares only the sampled anchor and historical target heights on two controlled loopback endpoints.",
            "Agreement at sampled heights establishes neither operator independence nor permission to send a payment.",
            "Read the structured outcome and reason fields; never infer agreement from exit status or equal tip heights.",
        ],
    }

    # 1. Wrong network (either independent fixture identity or wire chain name).
    for row in results:
        if row["fixture_identity_status"] == "wrong_network":
            base.update(outcome="wrong_network", reason="fixture_network_mismatch")
            return base
        if row["anchor"] is not None and not row["anchor"]["network_verified"]:
            base.update(outcome="wrong_network", reason="wire_chain_mismatch")
            return base
        if row["error"] and row["error"]["reason"] == "wrong_network":
            base.update(outcome="wrong_network", reason="wire_chain_mismatch")
            return base

    # 2. Ambiguous fixture identity (for example Testnet vs Regtest sharing wire name "test").
    for row in results:
        if row["fixture_identity_status"] == "ambiguous":
            base.update(outcome="inconclusive", reason="ambiguous_identity")
            return base

    # 3. Anchor observation errors (timeout, unavailable_block, malformed_response, grpc_error).
    for row in results:
        if row["error"] and row["error"]["phase"] == "anchor":
            base.update(outcome="inconclusive", reason=row["error"]["reason"])
            return base

    # 4. Unexpected Zinder build revision.
    for row in results:
        if not row["anchor"]["revision_verified"]:
            base.update(outcome="inconclusive", reason="unexpected_build")
            return base

    # 5. Anchor hash mismatch precludes any target match.
    failed_anchors = [row for row in results if not row["anchor"]["anchor_verified"]]
    if failed_anchors:
        base.update(
            outcome="conflict",
            reason="anchor_hash_mismatch",
            conflict={
                "kind": "anchor",
                "height": anchor_height,
                "expected_hash": anchor_hash,
                "disagreeing_endpoints": [row["label"] for row in failed_anchors],
                "observed_hashes": {row["label"]: row["anchor"]["anchor_hash"] for row in results},
            },
        )
        return base

    # 6. Target observation errors (lag, missing_coverage, timeout, unavailable_block, malformed, build).
    for row in results:
        if row["error"] and row["error"]["phase"] == "target":
            base.update(outcome="inconclusive", reason=row["error"]["reason"])
            return base

    # 7. Compare historical target hashes across both verified endpoints.
    left_hash = results[0]["target"]["hash"]
    right_hash = results[1]["target"]["hash"]
    if left_hash != right_hash:
        base.update(
            outcome="conflict",
            reason="target_hash_mismatch",
            conflict={
                "kind": "target",
                "height": target_height,
                "disagreeing_endpoints": [results[0]["label"], results[1]["label"]],
                "observed_hashes": {
                    results[0]["label"]: left_hash,
                    results[1]["label"]: right_hash,
                },
            },
        )
        return base

    base.update(outcome="match", reason="anchor_and_target_agreed", target_hash=left_hash)
    return base


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--proto-dir", required=True, type=Path)
    parser.add_argument("--endpoint-a", required=True, help="first loopback lightwalletd URL")
    parser.add_argument("--revision-a", required=True, help="expected full 40-char commit for endpoint A")
    parser.add_argument("--fixture-network-a", required=True,
                        help="independent fixture network identity for endpoint A")
    parser.add_argument("--label-a", default="endpoint-a")
    parser.add_argument("--endpoint-b", required=True, help="second loopback lightwalletd URL")
    parser.add_argument("--revision-b", required=True, help="expected full 40-char commit for endpoint B")
    parser.add_argument("--fixture-network-b", required=True,
                        help="independent fixture network identity for endpoint B")
    parser.add_argument("--label-b", default="endpoint-b")
    parser.add_argument("--expected-network", required=True,
                        help="expected independent network identity (zcash-mainnet, zcash-testnet, zcash-regtest)")
    parser.add_argument("--expected-chain",
                        help="expected BIP70 wire chain name (defaults from --expected-network)")
    parser.add_argument("--anchor-height", required=True, type=int)
    parser.add_argument("--anchor-hash", required=True)
    parser.add_argument("--target-height", required=True, type=int)
    parser.add_argument("--timeout", type=int, default=30)
    args = parser.parse_args()
    expected_chain = args.expected_chain or WIRE_BY_NETWORK.get(args.expected_network, "")
    result = compare_endpoints(
        {"label": args.label_a, "endpoint": args.endpoint_a,
         "expected_revision": args.revision_a, "fixture_network": args.fixture_network_a},
        {"label": args.label_b, "endpoint": args.endpoint_b,
         "expected_revision": args.revision_b, "fixture_network": args.fixture_network_b},
        expected_network=args.expected_network,
        expected_chain=expected_chain,
        anchor_height=args.anchor_height,
        anchor_hash=args.anchor_hash,
        target_height=args.target_height,
        proto_dir=args.proto_dir,
        timeout=args.timeout,
    )
    print(json.dumps(result, sort_keys=True))
    raise SystemExit(0 if result["outcome"] == "match" else 1)


if __name__ == "__main__":
    os.umask(0o077)
    main()
