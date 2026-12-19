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

auth = {line for line in env.read_text().splitlines() if line.startswith("ZINDER_NODE__AUTH__")}
if auth != {"ZINDER_NODE__AUTH__METHOD=basic", "ZINDER_NODE__AUTH__USERNAME=zinder"}:
    sys.exit("Native Zebra defaults must use Basic authentication without a bundled password")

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

# The Explorer starts without waiting for the materializer and attaches the
# views once they exist, so its unit must neither order after nor wait on it.
python3 - "$native" <<'PY'
import pathlib
import sys

explorer = pathlib.Path(sys.argv[1]) / "zinder-native-explorer-query.service"
for line in explorer.read_text().splitlines():
    key, _, setting = line.partition("=")
    if key == "ExecStartPre":
        sys.exit(f"{explorer.name}: ExecStartPre must not hold the Explorer back")
    if key in ("After", "Requires", "BindsTo") and "zinder-native-explorer-materializer" in setting:
        sys.exit(f"{explorer.name}: {key}= must not tie the Explorer to the materializer")
print("Native Explorer starts without waiting for the materializer")
PY
