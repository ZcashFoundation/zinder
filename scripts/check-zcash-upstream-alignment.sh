#!/usr/bin/env bash
set -euo pipefail

repository_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
cd "$repository_root"

# Each node runtime is pinned to one image, by digest, everywhere the live and
# parity lanes or their reference docs name it. Zebra has two: the certified
# runtime, and the release candidate that speaks the draft NU8 encoding this
# build decodes. Only the NU8 Regtest job, its configuration, and the runbook
# that describes both lanes name the release candidate.
runtime_pin_files=(
  .github/workflows/live-tests.yml
  .github/workflows/parity-compat.yml
  docs/reference/lightwalletd-compatibility.md
  docs/runbooks/capturing-node-fixtures.md
  docs/runbooks/testing.md
)
certified_zebra_only_files=(
  .github/workflows/parity-compat.yml
  docs/reference/lightwalletd-compatibility.md
  docs/runbooks/capturing-node-fixtures.md
)
both_zebra_files=(
  .github/workflows/live-tests.yml
  docs/runbooks/testing.md
)
zebra_image_pattern='(docker\.io/)?zfnd/zebra:[0-9A-Za-z._-]+(@sha256:[a-f0-9]{64})?'
certified_zebra_image='docker.io/zfnd/zebra:7.3.0@sha256:c1c46dc115a080ac9c760da3d279038e5f108b58929c5c97c70c4a3a3ffc4d9e'
nu8_zebra_image='docker.io/zfnd/zebra:8.0.0-rc.1@sha256:804e56dc0380867ddd740e43789a72013762e74b765e9cfe293045527c538a10'

# Fails unless the images FILES name together, matched by IMAGE_PATTERN, are
# exactly EXPECTED, one image per line.
require_runtime_pins() {
  local node_name="$1" image_pattern="$2" expected found
  expected="$(sort -u <<<"$3")"
  shift 3
  found="$(grep -hEo "$image_pattern" "$@" | sort -u)" || true
  found="${found:-none}"
  if [[ "$found" != "$expected" ]]; then
    echo >&2 "$node_name runtime pins in $* must be exactly: ${expected//$'\n'/ }; found: ${found//$'\n'/ }"
    exit 1
  fi
}

# A file for the certified lanes may name no Zebra image, only the certified one.
for file in "${certified_zebra_only_files[@]}"; do
  if grep -qE "$zebra_image_pattern" "$file"; then
    require_runtime_pins Zebra "$zebra_image_pattern" "$certified_zebra_image" "$file"
  fi
done
for file in "${both_zebra_files[@]}"; do
  require_runtime_pins Zebra "$zebra_image_pattern" \
    "$certified_zebra_image"$'\n'"$nu8_zebra_image" "$file"
done
require_runtime_pins 'NU8 Regtest Zebra' "$zebra_image_pattern" "$nu8_zebra_image" \
  deploy/zebra/regtest-nu8.toml
require_runtime_pins Zakura \
  '(docker\.io/)?zakuracore/zakura:[0-9A-Za-z._-]+(@sha256:[a-f0-9]{64})?' \
  'docker.io/zakuracore/zakura:1.9.1@sha256:99e7b901dd61b0dc27fb2d418697a496f72a8a139d780540a738c3f4ce8553c6' \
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

# The parser must be the zebra-chain release Zebra 8.0.0-rc.1 uses.
expected_zebra_chain_version='19.0.0'
mapfile -t zebra_chain_versions < <(
  resolved_versions zebra-chain "$workspace_tree"
)
if [[
  "${#zebra_chain_versions[@]}" -ne 1 ||
  "${zebra_chain_versions[0]:-}" != "$expected_zebra_chain_version"
]]; then
  echo >&2 \
    "zebra-chain must resolve to exactly $expected_zebra_chain_version, the release Zebra 8.0.0-rc.1 uses; found: ${zebra_chain_versions[*]:-none}"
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
expected_zcash_keys_version='0.18.0-pre.1'
mapfile -t zcash_keys_versions < <(resolved_versions zcash_keys "$workspace_tree")
if [[
  "${#zcash_keys_versions[@]}" -ne 1 ||
  "${zcash_keys_versions[0]:-}" != "$expected_zcash_keys_version"
]]; then
  echo >&2 \
    "zcash_keys must resolve to exactly $expected_zcash_keys_version; found: ${zcash_keys_versions[*]:-none}"
  exit 1
fi
