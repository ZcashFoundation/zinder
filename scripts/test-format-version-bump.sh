#!/usr/bin/env bash
set -euo pipefail

repository_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
checker="$repository_root/scripts/check-format-version-bump.sh"
temporary_directory="$(mktemp -d "${TMPDIR:-/tmp}/zinder-format-version-lock-test.XXXXXX")"
trap 'rm -rf -- "$temporary_directory"' EXIT

fail() {
  echo >&2 "format-version-bump test failed: $*"
  exit 1
}

copy_tracked_tree() {
  local destination="$1"
  mkdir -p "$destination/scripts"
  cp "$repository_root/scripts/format-version.lock" "$destination/scripts/format-version.lock"
  local files=(
    "crates/zinder-segments/src/shielded/mod.rs"
    "crates/zinder-segments/src/supplement/mod.rs"
    "crates/zinder-segments/src/raw_block/mod.rs"
    "crates/zinder-segments/src/catalog/codec.rs"
    "crates/zinder-segments/src/catalog/mod.rs"
    "crates/zinder-store/src/schema_admission/header.rs"
    "crates/zinder-store/src/canonical_store/mod.rs"
    "crates/zinder-store/src/canonical_store/construction_manifest.rs"
    "crates/zinder-wallet-projection/src/lib.rs"
    "crates/zinder-wallet-rocksdb/src/store.rs"
    "crates/zinder-postgres/src/schema.rs"
    "crates/zinder-postgres/src/wallet_schema.rs"
    "services/zinder-wallet-projector/src/state_bundle.rs"
    "services/zinder-wallet-projector/src/recovery_archive.rs"
  )
  for rel in "${files[@]}"; do
    mkdir -p "$destination/$(dirname -- "$rel")"
    cp "$repository_root/$rel" "$destination/$rel"
  done
}

# 1. Repository tree must pass cleanly.
"$checker" || fail "live repository failed format version lock check"

# 2. Copied sandbox passes before any drift.
sandbox="$temporary_directory/sandbox"
copy_tracked_tree "$sandbox"
"$checker" --root "$sandbox" || fail "unmodified sandbox failed format version lock check"

# 3. Deliberate drift on a segment magic constant (ZSHRNG01 -> ZSHRNG99) must fail.
sed 's/ZSHRNG01/ZSHRNG99/' \
  "$sandbox/crates/zinder-segments/src/shielded/mod.rs" \
  > "$sandbox/crates/zinder-segments/src/shielded/mod.rs.new"
mv "$sandbox/crates/zinder-segments/src/shielded/mod.rs.new" \
  "$sandbox/crates/zinder-segments/src/shielded/mod.rs"
if output="$("$checker" --root "$sandbox" 2>&1)"; then
  fail "expected drift on SETTLED_SHIELDED_SEGMENT_MAGIC to fail"
fi
grep -Fq 'SETTLED_SHIELDED_SEGMENT_MAGIC' <<< "$output" \
  || fail "expected diagnostic to name SETTLED_SHIELDED_SEGMENT_MAGIC, got: $output"

# 4. Restoring the file passes again, and deliberate drift on a PostgreSQL schema constant must fail.
cp "$repository_root/crates/zinder-segments/src/shielded/mod.rs" \
  "$sandbox/crates/zinder-segments/src/shielded/mod.rs"
"$checker" --root "$sandbox" || fail "restored sandbox failed check"

sed 's/CANONICAL_SCHEMA_FORMAT_VERSION: i32 = 1;/CANONICAL_SCHEMA_FORMAT_VERSION: i32 = 2;/' \
  "$sandbox/crates/zinder-postgres/src/schema.rs" \
  > "$sandbox/crates/zinder-postgres/src/schema.rs.new"
mv "$sandbox/crates/zinder-postgres/src/schema.rs.new" \
  "$sandbox/crates/zinder-postgres/src/schema.rs"
if output="$("$checker" --root "$sandbox" 2>&1)"; then
  fail "expected drift on CANONICAL_SCHEMA_FORMAT_VERSION to fail"
fi
grep -Fq 'CANONICAL_SCHEMA_FORMAT_VERSION' <<< "$output" \
  || fail "expected diagnostic to name CANONICAL_SCHEMA_FORMAT_VERSION, got: $output"

# 5. Explicitly updating the lock via --write makes the bumped sandbox pass.
"$checker" --root "$sandbox" --write \
  || fail "expected --write to update the sandbox lock"
"$checker" --root "$sandbox" \
  || fail "expected sandbox to pass after explicit --write lock update"

# 6. Tampering with fingerprint_sha256 in the lock file must fail even when constants match.
sed 's/"fingerprint_sha256": "[^"]*"/"fingerprint_sha256": "0000000000000000000000000000000000000000000000000000000000000000"/' \
  "$sandbox/scripts/format-version.lock" \
  > "$sandbox/scripts/format-version.lock.new"
mv "$sandbox/scripts/format-version.lock.new" \
  "$sandbox/scripts/format-version.lock"
if output="$("$checker" --root "$sandbox" 2>&1)"; then
  fail "expected tampered fingerprint_sha256 to fail"
fi
grep -Fq 'fingerprint_sha256' <<< "$output" \
  || fail "expected diagnostic to name fingerprint_sha256, got: $output"
