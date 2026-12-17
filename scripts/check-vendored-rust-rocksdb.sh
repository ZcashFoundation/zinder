#!/usr/bin/env bash
# Checks that the build uses vendor/rust-rocksdb, and that the copy is the
# crates.io rust-rocksdb release that vendor/README.md records, with only
# vendor/rust-rocksdb.patch applied.
#
# The root Cargo.toml must exclude the copy from the workspace and patch
# crates.io rust-rocksdb with it, by path alone, and no Cargo configuration
# file may patch or override the crate. Cargo.lock must hold exactly one
# rust-rocksdb package, at the recorded version, with no source or checksum,
# which is how Cargo locks a path package. The archive must have the recorded
# SHA-256, and its Cargo.toml, LICENSE, and src/ with that patch applied must
# match the copy exactly.
#
# Usage: scripts/check-vendored-rust-rocksdb.sh [--crate PATH]
#
# Without --crate, the script downloads the archive from crates.io.
set -euo pipefail

version=0.54.1
sha256=041b42ce3c02418e884427769f5ca4be74a33e9118d9f171c0016ab796bd075a
url="https://static.crates.io/crates/rust-rocksdb/rust-rocksdb-${version}.crate"
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

fail() {
  printf 'check-vendored-rust-rocksdb: %s\n' "$*" >&2
  exit 1
}

archive=""
case "$#:${1:-}" in
  0:) ;;
  2:--crate) archive="$2" ;;
  *) fail "usage: $0 [--crate PATH]" ;;
esac

python3 -I - "${root}" "${version}" <<'PY' || fail "the build does not use vendor/rust-rocksdb ${version}"
import sys
import tomllib
from pathlib import Path

root, version = Path(sys.argv[1]), sys.argv[2]
copy = "vendor/rust-rocksdb"
problems = []

manifest = tomllib.loads((root / "Cargo.toml").read_text())
if copy not in manifest.get("workspace", {}).get("exclude", []):
    problems.append(f"Cargo.toml does not exclude {copy} from the workspace")
for registry, entries in manifest.get("patch", {}).items():
    entry = entries.get("rust-rocksdb")
    if registry == "crates-io":
        if entry != {"path": copy}:
            problems.append(f'Cargo.toml [patch.crates-io] rust-rocksdb is {entry!r}, not {{ path = "{copy}" }}')
    elif entry is not None:
        problems.append(f"Cargo.toml [patch.{registry!r}] also patches rust-rocksdb")
if "crates-io" not in manifest.get("patch", {}):
    problems.append("Cargo.toml has no [patch.crates-io] table")

# A Cargo configuration file can patch or override a crate as well.
for name in (".cargo/config.toml", ".cargo/config"):
    config_path = root / name
    if config_path.is_file():
        config = tomllib.loads(config_path.read_text())
        if config.get("paths"):
            problems.append(f"{name} sets path overrides")
        if any("rust-rocksdb" in entries for entries in config.get("patch", {}).values()):
            problems.append(f"{name} patches rust-rocksdb")

lock = tomllib.loads((root / "Cargo.lock").read_text())
packages = [package for package in lock.get("package", []) if package.get("name") == "rust-rocksdb"]
if len(packages) != 1:
    problems.append(f"Cargo.lock holds {len(packages)} rust-rocksdb packages, not 1")
for package in packages:
    if package.get("version") != version:
        problems.append(f"Cargo.lock locks rust-rocksdb {package.get('version')}, not {version}")
    for field in ("source", "checksum"):
        if field in package:
            problems.append(f"Cargo.lock gives rust-rocksdb {package.get('version')} a {field}: {package[field]}")

for problem in problems:
    print(f"check-vendored-rust-rocksdb: {problem}", file=sys.stderr)
sys.exit(1 if problems else 0)
PY

work="$(mktemp -d)"
trap 'rm -rf "${work}"' EXIT
if [[ -z "${archive}" ]]; then
  archive="${work}/rust-rocksdb.crate"
  curl -fsSL --proto '=https' --tlsv1.2 -o "${archive}" "${url}"
fi
printf '%s  %s\n' "${sha256}" "${archive}" | sha256sum --check --quiet - \
  || fail "the archive is not rust-rocksdb ${version} from crates.io"

mkdir "${work}/archive" "${work}/expected"
tar -xzf "${archive}" -C "${work}/archive"
extracted="${work}/archive/rust-rocksdb-${version}"
cp -R "${extracted}/Cargo.toml" "${extracted}/LICENSE" "${extracted}/src" "${work}/expected/"
patch --batch --forward --fuzz=0 --no-backup-if-mismatch --quiet -p1 -d "${work}/expected" < "${root}/vendor/rust-rocksdb.patch" \
  || fail "vendor/rust-rocksdb.patch does not apply to the archive without fuzz"
diff -r "${work}/expected" "${root}/vendor/rust-rocksdb" \
  || fail "vendor/rust-rocksdb differs from the patched archive"
printf 'check-vendored-rust-rocksdb: ok\n'
