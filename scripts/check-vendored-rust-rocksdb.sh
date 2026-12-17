#!/usr/bin/env bash
# Checks that vendor/rust-rocksdb is the crates.io rust-rocksdb release that
# vendor/README.md records, with only vendor/rust-rocksdb.patch applied. The
# archive must have the recorded SHA-256, and its Cargo.toml, LICENSE, and
# src/ with that patch applied must match the copy exactly.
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
patch --batch --forward --quiet -p1 -d "${work}/expected" < "${root}/vendor/rust-rocksdb.patch" \
  || fail "vendor/rust-rocksdb.patch does not apply to the archive"
diff -r "${work}/expected" "${root}/vendor/rust-rocksdb" \
  || fail "vendor/rust-rocksdb differs from the patched archive"
printf 'check-vendored-rust-rocksdb: ok\n'
