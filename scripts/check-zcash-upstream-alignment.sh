#!/usr/bin/env bash
set -euo pipefail

repository_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
cd "$repository_root"

# Each certified node runtime must be pinned to exactly one image, by digest,
# everywhere the live and parity lanes or their reference docs name it.
runtime_pin_files=(
  .github/workflows/live-tests.yml
  .github/workflows/parity-compat.yml
  docs/reference/lightwalletd-compatibility.md
  docs/runbooks/capturing-node-fixtures.md
  docs/runbooks/testing.md
)

require_single_runtime_pin() {
  local node_name="$1"
  local expected_image="$2"
  local image_pattern="$3"
  local found_images

  mapfile -t found_images < <(
    grep -hEo "$image_pattern" "${runtime_pin_files[@]}" | sort -u
  )
  if [[
    "${#found_images[@]}" -ne 1 ||
    "${found_images[0]:-}" != "$expected_image"
  ]]; then
    echo >&2 \
      "$node_name runtime certification must use exactly $expected_image; found: ${found_images[*]:-none}"
    exit 1
  fi
}

require_single_runtime_pin Zebra \
  'docker.io/zfnd/zebra:7.3.0@sha256:c1c46dc115a080ac9c760da3d279038e5f108b58929c5c97c70c4a3a3ffc4d9e' \
  '(docker\.io/)?zfnd/zebra:[0-9A-Za-z._-]+(@sha256:[a-f0-9]{64})?'
require_single_runtime_pin Zakura \
  'docker.io/zakuracore/zakura:1.9.1@sha256:99e7b901dd61b0dc27fb2d418697a496f72a8a139d780540a738c3f4ce8553c6' \
  '(docker\.io/)?zakuracore/zakura:[0-9A-Za-z._-]+(@sha256:[a-f0-9]{64})?'

# Before pruning the NU8 pre-release subtree from the cohort check, verify on
# the all-target, all-feature graph that no workspace member other than
# `zinder-source` has a direct dependency edge (under any rename, target cfg,
# or feature) to the pre-release roots, and that no workspace member has a
# direct edge to any of the five transitive pre-release packages they pull in.
workspace_members="$(
  cargo tree --workspace --locked --target all --all-features --depth 0 --prefix none \
    | awk '$1 != "" { print $1 }' \
    | sort -u
)"

direct_workspace_dependents() {
  local package_spec="$1"
  cargo tree --workspace --locked --target all --all-features -i "$package_spec" --depth 1 --prefix depth \
    | awk '
      /^1/ {
        name = substr($1, 2)
        print name
      }
    ' \
    | sort -u \
    | comm -12 - <(printf '%s\n' "$workspace_members")
}

for prerelease_root in \
  zcash_primitives@0.32.0-pre.0 \
  zcash_protocol@0.12.0-pre.0
do
  mapfile -t direct_members < <(direct_workspace_dependents "$prerelease_root")
  if [[
    "${#direct_members[@]}" -ne 1 ||
    "${direct_members[0]:-}" != 'zinder-source'
  ]]; then
    echo >&2 \
      "$prerelease_root must have a direct workspace dependency only from zinder-source; found: ${direct_members[*]:-none}"
    exit 1
  fi
done

for prerelease_transitive in \
  orchard@0.17.0-pre.0 \
  sapling-crypto@0.10.0-pre.0 \
  zcash_encoding@0.6.0-pre.0 \
  zcash_script@0.7.0-pre.0 \
  zcash_transparent@0.13.0-pre.0
do
  mapfile -t direct_members < <(direct_workspace_dependents "$prerelease_transitive")
  if [[ "${#direct_members[@]}" -ne 0 ]]; then
    echo >&2 \
      "$prerelease_transitive must not be a direct dependency of any workspace member; found: ${direct_members[*]}"
    exit 1
  fi
done

# The published librustzcash NU8 pre-releases, which only
# `zinder_source::decode` uses, bring their own pre-release cohort (seven
# packages total) beside `zebra-chain 17.0.0`. Their types never reach the
# `zebra-chain` boundary, so after verifying direct-edge containment above, the
# cohort check prunes the two pre-release roots by exact version.
workspace_tree="$(
  cargo tree --workspace --locked --prefix none \
    --prune zcash_primitives@0.32.0-pre.0 --prune zcash_protocol@0.12.0-pre.0
)"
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

# The parser must be the zebra-chain release the certified Zebra image uses.
expected_zebra_chain_version='17.0.0'
mapfile -t zebra_chain_versions < <(
  resolved_versions zebra-chain "$workspace_tree"
)
if [[
  "${#zebra_chain_versions[@]}" -ne 1 ||
  "${zebra_chain_versions[0]:-}" != "$expected_zebra_chain_version"
]]; then
  echo >&2 \
    "zebra-chain must resolve to exactly $expected_zebra_chain_version, the release the certified Zebra image uses; found: ${zebra_chain_versions[*]:-none}"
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
