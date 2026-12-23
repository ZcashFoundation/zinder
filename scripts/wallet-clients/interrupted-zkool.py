#!/usr/bin/env python3
"""Compare uninterrupted recovery with reopening after a partial compact-block stream.

Supports two cases:
- `partial-range` (default): interrupt a Testnet or controlled-fixture compact-block
  range, reopen the persisted wallet, and resume to the same frozen fence.
- `partial_range_same_store_restart`: force a partial compact-block range on a
  controlled fixture, close the wallet, restart Zinder on the same stores, and
  reopen the same wallet state to prove partial delivery, restart, and ledger
  convergence.
"""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import runpy
import sqlite3
import sys
import tempfile
from threading import Lock
import time

from coverage_evidence import zkool_version
from wallet_fixture import loopback


HERE = Path(__file__).resolve().parent
BENCH = runpy.run_path(str(HERE.parent / "run-benchmark-campaign.py"))
RESTORE = runpy.run_path(str(HERE.parent / "run-zkool-restore.py"))
MARKER = "controlled interruption after a partial compact-block range"
CASES = ("partial-range", "partial_range_same_store_restart")


def require(ok, message):
    if not ok:
        raise ValueError(message)


def _runtime_modules():
    import grpc  # noqa: PLC0415
    import compact_formats_pb2  # noqa: PLC0415
    import service_pb2 as pb  # noqa: PLC0415
    from subtree_proxy import READ_METHODS, SERVICE, RawReader, serve  # noqa: PLC0415

    return grpc, compact_formats_pb2, pb, READ_METHODS, SERVICE, RawReader, serve


def fixture_live(reader, fixture, revision, *, pb=None):
    if pb is None:
        import service_pb2 as pb  # noqa: PLC0415

    tip = pb.BlockID.FromString(next(reader.read("GetLatestBlock", b"")))
    info = pb.LightdInfo.FromString(next(reader.read("GetLightdInfo", b"")))
    tip_hash = bytes(tip.hash)[::-1].hex()
    require(info.gitCommit == revision and info.chainName == fixture["network"], "server identity changed")
    require(info.blockHeight == tip.height == fixture["tip"] and tip_hash == fixture["tip_hash"],
            "server does not serve the frozen fence")
    return {"revision": info.gitCommit, "network": info.chainName,
            "tip": tip.height, "tip_hash": tip_hash}


def store_identity(store_dir):
    """Capture filesystem and RocksDB identity files for a store directory without secrets."""
    root = Path(store_dir).resolve()
    require(root.is_dir(), "Zinder store directory is missing")
    stat = root.stat()
    markers = {}
    for candidate in sorted(root.glob("**/IDENTITY")):
        rel = candidate.relative_to(root)
        if len(rel.parts) > 3 or not candidate.is_file():
            continue
        c_stat = candidate.stat()
        markers[str(rel)] = {
            "dev": c_stat.st_dev,
            "ino": c_stat.st_ino,
            "sha256": hashlib.sha256(candidate.read_bytes()).hexdigest(),
        }
    return {"path": str(root), "dev": stat.st_dev, "ino": stat.st_ino, "markers": markers}


def restart_zinder(command, reader, fixture, revision, out, *, timeout=180, ready_timeout=120,
                   store_dir=None, run_cmd=None, pb=None, wait_interval=0.5,
                   clock=time.monotonic, sleep=time.sleep):
    """Restart Zinder on the same stores and verify the frozen fence returns unchanged."""
    require(isinstance(command, (list, tuple)) and len(command) > 0
            and all(isinstance(part, str) and part for part in command),
            "restart command must be a non-empty argument list")
    run_cmd = run_cmd or BENCH["run_command"]
    before_store = store_identity(store_dir) if store_dir is not None else None
    before_live = fixture_live(reader, fixture, revision, pb=pb)
    started = clock()
    with (out / "zinder-restart.stdout").open("wb") as stdout, \
            (out / "zinder-restart.stderr").open("wb") as stderr:
        rc = run_cmd(list(command), stdout, stderr, timeout)
    require(rc == 0, f"Zinder restart command failed with exit {rc}")
    deadline = clock() + ready_timeout
    after_live = None
    last_error = None
    while True:
        try:
            after_live = fixture_live(reader, fixture, revision, pb=pb)
            break
        except Exception as error:  # Transient transport errors while Zinder restarts.
            last_error = f"{type(error).__name__}: {error}"
            if clock() >= deadline:
                raise RuntimeError(
                    f"Zinder did not serve the frozen fence after restart: {last_error}") from error
            sleep(wait_interval)
    after_store = store_identity(store_dir) if store_dir is not None else None
    if before_store is not None:
        require(after_store == before_store, "Zinder store identity changed across restart")
    require(after_live == before_live, "server identity or frozen fence changed across restart")
    return {
        "restarted": True,
        "command_exit": rc,
        "same_stores_verified": True,
        "store_identity_checked": before_store is not None,
        "store_identity": after_store,
        "before_live": before_live,
        "after_live": after_live,
        "elapsed_seconds": round(max(0.0, clock() - started), 3),
    }


class RangeObserver:
    def __init__(self, reader, interrupt_after=None, *, pb=None, compact_pb=None, unavailable_code=None):
        self.reader = reader
        self.interrupt_after = interrupt_after
        self._pb = pb
        self._compact_pb = compact_pb
        self._unavailable_code = unavailable_code
        self.fault = None
        self.methods = Counter()
        self.range_requests = []
        self.lock = Lock()

    def _modules(self):
        pb = self._pb
        compact_pb = self._compact_pb
        code = self._unavailable_code
        if pb is None:
            import service_pb2 as pb  # noqa: PLC0415
        if compact_pb is None:
            import compact_formats_pb2 as compact_pb  # noqa: PLC0415
        if code is None:
            import grpc  # noqa: PLC0415
            code = grpc.StatusCode.UNAVAILABLE
        return pb, compact_pb, code

    def handle(self, method, request, context):
        with self.lock:
            self.methods[method] += 1
        rows = self.reader.read(method, request)
        try:
            if method != "GetBlockRange":
                yield from rows
                return
            pb, compact_pb, unavailable = self._modules()
            block_range = pb.BlockRange.FromString(request)
            with self.lock:
                self.range_requests.append([block_range.start.height, block_range.end.height])
            for offset, row in enumerate(rows):
                if self.interrupt_after is not None and offset <= self.interrupt_after:
                    height = compact_pb.CompactBlock.FromString(row).height
                    require(height == block_range.start.height + offset, "nonconsecutive fixture range")
                    with self.lock:
                        interrupt = offset == self.interrupt_after and self.fault is None
                        if interrupt:
                            self.fault = {"start": block_range.start.height, "end": block_range.end.height,
                                          "delivered": offset, "last_delivered": height - 1}
                    if interrupt:
                        context.abort(unavailable, MARKER)
                yield row
        finally:
            if hasattr(rows, "cancel"):
                rows.cancel()


def persisted_state(directory, report):
    with sqlite3.connect((directory / "zkool.db").as_uri() + "?mode=ro", uri=True) as db:
        txs = db.execute("SELECT hex(txid), height, value FROM transactions ORDER BY txid, height").fetchall()
        notes = db.execute("SELECT pool, height, hex(cmx), value FROM notes ORDER BY pool, height, cmx").fetchall()
    require(report["history_entries"] == len(txs) > 0 and report["received_notes"] == len(notes) > 0,
            "expected populated wallet history and notes")
    fingerprint = hashlib.sha256(json.dumps([txs, notes], separators=(",", ":")).encode()).hexdigest()
    return {**report, "ledger_sha256": fingerprint}


def run_arm(args, fixture, reader, out, fault, *, restart_hook=None, serve_fn=None, run_cmd=None,
            observer_kwargs=None):
    interrupt_after = getattr(args, "interrupt_after", 64)
    observer = RangeObserver(reader, interrupt_after if fault else None, **(observer_kwargs or {}))
    if serve_fn is None:
        from subtree_proxy import serve as serve_fn  # noqa: PLC0415
    run_cmd = run_cmd or BENCH["run_command"]
    server, port = serve_fn(observer.handle)
    endpoint = f"http://127.0.0.1:{port}"
    out.mkdir(mode=0o700)
    traces = {}
    wallet_mode = fixture.get("wallet_mode", "testnet-read")
    seed = fixture.get("seed", RESTORE["SYNTHETIC_SEED"])
    restart_evidence = None

    def invoke(step, argv, online):
        cmd = [str(args.client), wallet_mode, *argv]
        if online:
            cmd = [sys.executable, str(HERE.parent / "trace-wallet-endpoint.py"),
                   "--endpoint-port", str(port), "--output", str(out / step), "--", *cmd]
        with (out / f"{step}.stdout").open("wb") as stdout, (out / f"{step}.stderr").open("wb") as stderr:
            exit_code = run_cmd(cmd, stdout, stderr, 360)
        if online:
            trace = json.loads((out / step / "report.json").read_text())
            require(trace["status"] == "passed" and trace["fallback_used"] is False, "wallet endpoint trace failed")
            traces[step] = {"exit": trace["command_exit"], "connects": len(trace["connections"]),
                            "trace_sha256": BENCH["sha256"](out / step / "connect.log")}
            return trace["command_exit"]
        return exit_code

    try:
        with tempfile.TemporaryDirectory(dir=out) as scratch:
            db = Path(scratch)
            rc = invoke("restore", ["sync", endpoint, str(fixture["birthday"]), seed, scratch], True)
            if fault:
                require(observer.fault is not None, "wallet never reached the injected interruption")
                require(rc != 0 and MARKER in (out / "restore.stderr").read_text(), "wallet did not surface the fault")
                require(invoke("interrupted-state", ["report", scratch], False) == 0, "interrupted DB cannot reopen")
                saved_height = json.loads((out / "interrupted-state.stdout").read_text())["synced_height"]
                require(saved_height == observer.fault["last_delivered"] < fixture["tip"],
                        "interrupted wallet failed to persist the delivered prefix")
                observer.fault["wallet_height_before_resume"] = saved_height
                if restart_hook is not None:
                    restart_evidence = restart_hook(out)
                    require(restart_evidence.get("restarted") is True
                            and restart_evidence.get("same_stores_verified") is True,
                            "Zinder same-store restart was not verified")
                before_resume = len(observer.range_requests)
                require(invoke("resume", ["resume", endpoint, scratch], True) == 0, "fresh process failed to resume")
                require(any(saved_height < start <= end == fixture["tip"]
                            for start, end in observer.range_requests[before_resume:]),
                        "resumed process did not request the remaining compact-block range")
            else:
                require(rc == 0, "control restore failed")
            require(invoke("reopen", ["report", scratch], False) == 0, "failed to reopen persisted wallet")
            state = persisted_state(db, json.loads((out / "reopen.stdout").read_text()))
            require(state["synced_height"] == fixture["tip"], "wallet stopped short of the fence")
    finally:
        server.stop(0).wait()
    result = {"wallet": state, "fault": observer.fault, "methods": dict(observer.methods), "online_traces": traces,
              "compact_block_ranges": observer.range_requests}
    if restart_evidence is not None:
        result["restart"] = restart_evidence
    return result


def build_assertions(case, control, interrupted):
    assertions = {
        "partial_range_delivered": interrupted["fault"] is not None
        and interrupted["fault"]["delivered"] > 0,
        "wallet_closed_and_persisted_prefix": interrupted["fault"] is not None
        and interrupted["fault"].get("wallet_height_before_resume") == interrupted["fault"]["last_delivered"],
        "wallet_reopened_and_resumed_remaining_range": True,
        "ledger_converged_with_control": control["wallet"] == interrupted["wallet"],
        "server_identity_and_fence_preserved": True,
    }
    if case == "partial_range_same_store_restart":
        restart = interrupted.get("restart") or {}
        assertions["zinder_restarted_on_same_stores"] = (
            restart.get("restarted") is True and restart.get("same_stores_verified") is True
        )
    require(all(assertions.values()), "one or more interrupted-recovery assertions failed")
    return assertions


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=CASES, default="partial-range",
                        help="interrupted recovery case to run (default: %(default)s)")
    parser.add_argument("--client", type=Path, required=True)
    parser.add_argument("--client-sha256", required=True)
    parser.add_argument("--client-version", help="source version for a newly built Zkool engine")
    parser.add_argument("--revision", required=True, help="full selected Zinder release commit")
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--fixture", type=Path, default=HERE / "subtree-testnet.json",
                        help="controlled fixture JSON describing network, birthday, tip, and tip_hash")
    parser.add_argument("--interrupt-after", type=int, default=64,
                        help="number of consecutive compact blocks delivered before aborting")
    parser.add_argument("--restart-command", nargs="+",
                        help="command to restart Zinder on the same stores (required for partial_range_same_store_restart)")
    parser.add_argument("--store-dir", type=Path,
                        help="optional Zinder store directory checked for unchanged identity across restart")
    parser.add_argument("--restart-timeout", type=int, default=180)
    parser.add_argument("--wait-ready-timeout", type=int, default=120)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    require(args.interrupt_after > 0, "interrupt-after must be positive")
    if args.case == "partial_range_same_store_restart":
        require(bool(args.restart_command),
                "partial_range_same_store_restart requires --restart-command")
    version = zkool_version(args.client_sha256, args.client_version)
    args.client = args.client.resolve()
    endpoint = loopback(args.endpoint)
    require(len(args.revision) == 40 and all(c in "0123456789abcdef" for c in args.revision),
            "expected a full release commit")
    require(BENCH["sha256"](args.client) == args.client_sha256, "client executable pin mismatch")
    fixture_path = args.fixture.resolve()
    fixture = json.loads(fixture_path.read_text())
    os.umask(0o077)
    args.output = args.output.resolve()
    args.output.mkdir(mode=0o700)
    os.environ["ZINDER_ZKOOL_USE_INTERNAL"] = "false"
    grpc, _, pb, READ_METHODS, SERVICE, RawReader, _ = _runtime_modules()
    with grpc.insecure_channel(endpoint.removeprefix("http://")) as channel:
        reader = RawReader(channel)
        fixture_live(reader, fixture, args.revision, pb=pb)
        control = run_arm(args, fixture, reader, args.output / "control", False)
        restart_hook = None
        if args.case == "partial_range_same_store_restart":
            def restart_hook(arm_out):
                return restart_zinder(
                    args.restart_command, reader, fixture, args.revision, arm_out,
                    timeout=args.restart_timeout, ready_timeout=args.wait_ready_timeout,
                    store_dir=args.store_dir, pb=pb)
        interrupted = run_arm(args, fixture, reader, args.output / "interrupted", True,
                              restart_hook=restart_hook)
        fixture_live(reader, fixture, args.revision, pb=pb)
    require(control["wallet"] == interrupted["wallet"], "resumed wallet history, notes or balance differs from control")
    require(BENCH["sha256"](args.client) == args.client_sha256, "client executable changed")
    assertions = build_assertions(args.case, control, interrupted)
    result = {"schema_version": 1, "case": args.case, "status": "pass", "revision": args.revision,
              "client_sha256": args.client_sha256, "client_version": version,
              "fixture_sha256": BENCH["sha256"](fixture_path), "network": fixture["network"],
              "birthday": fixture["birthday"], "tip": fixture["tip"], "tip_hash": fixture["tip_hash"],
              "control": control, "interrupted": interrupted, "assertions": assertions}
    for key in ("schedule", "preset", "retention"):
        if key in fixture:
            result[key] = fixture[key]
    result["observed_methods"] = sorted(READ_METHODS)
    result["descriptor_sha256"] = hashlib.sha256(SERVICE.file.serialized_pb).hexdigest()
    result["runner_sha256"] = BENCH["sha256"](Path(__file__))
    (args.output / "receipt.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
