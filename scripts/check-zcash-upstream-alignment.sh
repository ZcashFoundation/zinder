#!/usr/bin/env bash
set -euo pipefail

repository_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
cd "$repository_root"

# Each node runtime is pinned to one image, by digest, everywhere the live and
# parity lanes or their reference docs name it. Zebra is also pinned in the
# personal Compose bundle, the NU8 Regtest configuration, and the Regtest
# scripts. scripts/mainnet-fixture keeps its own pin, which its snapshots' state
# format fixes.
runtime_pin_files=(
  .github/workflows/live-tests.yml
  .github/workflows/parity-compat.yml
  docs/reference/lightwalletd-compatibility.md
  docs/runbooks/capturing-node-fixtures.md
  docs/runbooks/testing.md
)
zebra_only_pin_files=(
  deploy/personal/compose.yaml
  deploy/zebra/regtest-nu8.toml
  scripts/regtest-fixture.py
  scripts/rehearse-schema-migration.sh
)

# Fails unless the images FILES name together, matched by IMAGE_PATTERN, are
# exactly EXPECTED.
require_runtime_pins() {
  local node_name="$1" image_pattern="$2" expected="$3" found
  shift 3
  found="$(grep -hEo "$image_pattern" "$@" | sort -u)" || true
  found="${found:-none}"
  if [[ "$found" != "$expected" ]]; then
    echo >&2 "$node_name runtime pins in $* must be exactly: $expected; found: ${found//$'\n'/ }"
    exit 1
  fi
}

for file in "${runtime_pin_files[@]}" "${zebra_only_pin_files[@]}"; do
  require_runtime_pins Zebra \
    '(docker\.io/)?zfnd/zebra:[0-9A-Za-z._-]+(@sha256:[a-f0-9]{64})?' \
    'docker.io/zfnd/zebra:8.0.1@sha256:1b8419d93d1457eb21696d58d615ac1113ecab26c10208ce1768530408b609ad' \
    "$file"
done
require_runtime_pins Zakura \
  '(docker\.io/)?zakuracore/zakura:[0-9A-Za-z._-]+(@sha256:[a-f0-9]{64})?' \
  'docker.io/zakuracore/zakura:1.10.2@sha256:e5e128082b2eaadd486fdd76651e3ed18f2b4cafa9a4a5efa7c938eab698215f' \
  "${runtime_pin_files[@]}"

workspace_tree="$(cargo tree --workspace --locked --prefix none)"
zebra_tree="$(cargo tree -p zebra-chain --locked --prefix none)"

resolved_versions() {
  local package_name="$1"
  local tree="$2"

  awk -v package_name="$package_name" '
    $1 == package_name && $2 ~ /^v/ {
      version = $2
      sub(/^v/, "", version)
      print version
    }
  ' <<<"$tree" | sort -u
}

# The parser must be the zebra-chain release Zebra 8.0.1 uses.
expected_zebra_chain_version='20.0.0'
mapfile -t zebra_chain_versions < <(
  resolved_versions zebra-chain "$workspace_tree"
)
if [[
  "${#zebra_chain_versions[@]}" -ne 1 ||
  "${zebra_chain_versions[0]:-}" != "$expected_zebra_chain_version"
]]; then
  echo >&2 \
    "zebra-chain must resolve to exactly $expected_zebra_chain_version, the release Zebra 8.0.1 uses; found: ${zebra_chain_versions[*]:-none}"
  exit 1
fi

for package_name in \
  incrementalmerkletree \
  orchard \
  sapling-crypto \
  secp256k1 \
  zcash_address \
  zcash_primitives \
  zcash_protocol \
  zcash_script \
  zcash_transparent \
  zip32
do
  mapfile -t workspace_versions < <(
    resolved_versions "$package_name" "$workspace_tree"
  )
  mapfile -t zebra_versions < <(
    resolved_versions "$package_name" "$zebra_tree"
  )

  if [[ "${#workspace_versions[@]}" -ne 1 ]]; then
    echo >&2 \
      "$package_name must resolve exactly once across the workspace; found: ${workspace_versions[*]:-none}"
    exit 1
  fi
  if [[ "${#zebra_versions[@]}" -ne 1 ]]; then
    echo >&2 \
      "zebra-chain must resolve exactly one $package_name version; found: ${zebra_versions[*]:-none}"
    exit 1
  fi
  if [[ "${workspace_versions[0]}" != "${zebra_versions[0]}" ]]; then
    echo >&2 \
      "$package_name ${workspace_versions[0]} drifts from zebra-chain's ${zebra_versions[0]}"
    echo >&2 \
      "advance Zebra and the shared Zcash protocol dependency stack together"
    exit 1
  fi
done

# `zebra-chain` does not depend on `zcash_keys`, so the testkit signer pins the
# release that shares the stack above.
expected_zcash_keys_version='0.18.1'
mapfile -t zcash_keys_versions < <(resolved_versions zcash_keys "$workspace_tree")
if [[
  "${#zcash_keys_versions[@]}" -ne 1 ||
  "${zcash_keys_versions[0]:-}" != "$expected_zcash_keys_version"
]]; then
  echo >&2 \
    "zcash_keys must resolve to exactly $expected_zcash_keys_version; found: ${zcash_keys_versions[*]:-none}"
  exit 1
fi
