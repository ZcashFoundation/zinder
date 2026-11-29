#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
native="$repo_root/deploy/systemd/native"

# Check the shipped env file and the per-unit settings independently. A wildcard,
# non-loopback IP, hostname, or unknown value fails closed in this test.
python3 - "$native" <<'PY'
import pathlib
import re
import sys

native = pathlib.Path(sys.argv[1])
env = native / "zinder.env"
if "ZINDER_SECURITY__ALLOW_PUBLIC_BIND=false" not in env.read_text().splitlines():
    sys.exit("Native defaults must explicitly disable public binds")

ports = set()
for path in [env, *sorted(native.glob("*.service"))]:
    listeners = 0
    for line in path.read_text().splitlines():
        if line.lstrip().startswith("#"):
            continue
        for match in re.finditer(r"ZINDER_\w+__(LISTEN_ADDR|ALLOW_PUBLIC_BIND)=([^\s]*)", line):
            key, setting = match.groups()
            if key == "ALLOW_PUBLIC_BIND":
                if setting != "false":
                    sys.exit(f"{path.name}: public bind enabled")
                continue
            address, sep, port = setting.rpartition(":")
            if not sep or address not in ("127.0.0.1", "[::1]") or not port.isdecimal():
                sys.exit(f"{path.name}: expected a loopback socket in {setting!r}")
            if not 0 < int(port) <= 65535 or int(port) in ports:
                sys.exit(f"{path.name}: invalid or duplicate port {port}")
            ports.add(int(port))
            listeners += 1
    if listeners == 0:
        sys.exit(f"{path.name}: no explicit listener settings found")
print("Native systemd configuration uses distinct loopback listeners")
PY

# The Explorer's pre-start wait must end by elapsed time even when every
# materializer probe stalls for its full timeout. Run the unit's own command
# with a shorter deadline against a probe that always takes its 3 seconds.
python3 - "$native" <<'PY'
import pathlib
import re
import subprocess
import sys
import tempfile
import time

native = pathlib.Path(sys.argv[1])
probe_timeout_seconds = 3
unit_deadline_seconds = 120
test_deadline_seconds = 4


def setting(path, key):
    values = [line.split("=", 1)[1] for line in path.read_text().splitlines()
              if line.startswith(f"{key}=")]
    if len(values) != 1:
        sys.exit(f"{path.name}: expected exactly one {key}=")
    return values[0]


explorer = native / "zinder-native-explorer.service"
materializer_ops = setting(native / "zinder-native-materializer.service", "Environment")
materializer_addr = materializer_ops.removeprefix("ZINDER_OPS__LISTEN_ADDR=")
pre_start = setting(explorer, "ExecStartPre")
if setting(explorer, "TimeoutStartSec") != "infinity":
    sys.exit(f"{explorer.name}: TimeoutStartSec must not cut the pre-start wait or the readiness wait")
match = re.fullmatch(r"/bin/sh -c '(.*)'", pre_start)
if not match:
    sys.exit(f"{explorer.name}: ExecStartPre must be one /bin/sh -c command")
probe = f"/usr/local/bin/zinder healthcheck --ready --addr {materializer_addr}"
script = match.group(1).replace("$$", "$").replace("%%", "%")
if script.count(probe) != 1 or script.count(f"+ {unit_deadline_seconds}))") != 1:
    sys.exit(f"{explorer.name}: ExecStartPre must probe {materializer_addr} under a {unit_deadline_seconds}-second deadline")

with tempfile.TemporaryDirectory() as scratch:
    def run_with_probe(probe_body):
        stub = pathlib.Path(scratch) / "zinder"
        stub.write_text(f"#!/bin/sh\n{probe_body}\n")
        stub.chmod(0o755)
        bounded = script.replace("/usr/local/bin/zinder", str(stub)).replace(
            f"+ {unit_deadline_seconds}))", f"+ {test_deadline_seconds}))")
        started = time.monotonic()
        exit_code = subprocess.run(["/bin/sh", "-c", bounded], check=False).returncode
        return exit_code, time.monotonic() - started

    exit_code, elapsed = run_with_probe(f"sleep {probe_timeout_seconds}; exit 1")
    limit = test_deadline_seconds + probe_timeout_seconds + 1.5
    if exit_code != 0 or elapsed > limit:
        sys.exit(f"{explorer.name}: stalled probes held the pre-start wait {elapsed:.1f}s "
                 f"(exit {exit_code}); the bound is {limit:.1f}s")
    exit_code, elapsed = run_with_probe("exit 0")
    if exit_code != 0 or elapsed > 1:
        sys.exit(f"{explorer.name}: a ready materializer did not end the pre-start wait at once")
print("Native Explorer pre-start wait ends by elapsed time")
PY
