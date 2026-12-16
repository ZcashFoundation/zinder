#!/usr/bin/env bash
# Checks that the buildkit-cargo-cache key keeps the native `shared` family
# unscoped and gives every other cache scope a family that no other scope's
# restore prefix can match, and that the action derives every step from it.
# Literal `${...}` patterns below match action.yml text, not shell expansions.
# shellcheck disable=SC2016
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
action_dir="${root}/.github/actions/buildkit-cargo-cache"
rust_version="$(sed -n 's/^ARG RUST_VERSION=//p' "${root}/deploy/Dockerfile")"

fail() {
  printf 'test-buildkit-cargo-cache-key: %s\n' "$*" >&2
  exit 1
}

cache_output() {
  (cd "${root}" && python3 -I "${action_dir}/cache_key.py" "$@")
}

field() {
  sed -n "s/^$1=//p" <<< "$2"
}

shared_amd64="$(cache_output amd64 "${rust_version}" shared)"
shared_arm64="$(cache_output arm64 "${rust_version}" shared)"
portable_amd64="$(cache_output amd64 "${rust_version}" x86-64)"

hex_tail='[0-9a-f]{12}-[0-9a-f]{16}'
version_re="${rust_version//./\\.}"
grep -Eqx "key=v2-bk-cargo-amd64-${version_re}-${hex_tail}" <<< "${shared_amd64}" \
  || fail "shared amd64 key left the unscoped family: ${shared_amd64}"
grep -Eqx "key=v2-bk-cargo-arm64-${version_re}-${hex_tail}" <<< "${shared_arm64}" \
  || fail "shared arm64 key left the unscoped family: ${shared_arm64}"
grep -Eqx "key=v2-bk-cargo-amd64-x86-64-${version_re}-${hex_tail}" <<< "${portable_amd64}" \
  || fail "portable amd64 key is not scoped: ${portable_amd64}"

shared_key="$(field key "${shared_amd64}")"
shared_prefix="$(field restore-key "${shared_amd64}")"
portable_key="$(field key "${portable_amd64}")"
portable_prefix="$(field restore-key "${portable_amd64}")"

[[ "${shared_key}" == "${shared_prefix}"* ]] || fail "shared key is outside its restore prefix"
[[ "${portable_key}" == "${portable_prefix}"* ]] || fail "portable key is outside its restore prefix"
[[ "${portable_key}" != "${shared_prefix}"* ]] || fail "shared restore prefix matches the portable key"
[[ "${shared_key}" != "${portable_prefix}"* ]] || fail "portable restore prefix matches the shared key"
[[ "${shared_key#"${shared_prefix}"}" == "${portable_key#"${portable_prefix}"}" ]] \
  || fail "scopes hash different Cargo.lock inputs"
[[ "$(field scope "${portable_amd64}")" == "x86-64" ]] || fail "portable scope output is wrong"

expect_invalid_key() {
  if cache_output "$@" > /dev/null 2>&1; then
    fail "accepted invalid arguments: $*"
  fi
}
expect_invalid_key arm64 "$rust_version" x86-64
expect_invalid_key amd64 "$rust_version" release
expect_invalid_key amd64 "$rust_version" ''
expect_invalid_key amd64 stable shared
expect_invalid_key amd64 "$rust_version"

action="${action_dir}/action.yml"
[[ "$(grep -c 'inputs.cache-scope' "${action}")" -eq 1 ]] \
  || fail "only the key step may read inputs.cache-scope"
grep -Fq 'cache_key.py" "${CACHE_ARCH}" "${rust_version}" "${CACHE_SCOPE}"' "${action}" \
  || fail "the key step does not pass the scope to cache_key.py"
[[ "$(grep -c 'CACHE_SCOPE: ${{ steps.key.outputs.scope }}' "${action}")" -eq 2 ]] \
  || fail "seed and export must use the validated scope"
[[ "$(grep -c 'key: ${{ steps.key.outputs.key }}' "${action}")" -eq 3 ]] \
  || fail "restore, lookup, and save must use the derived key"
if [[ "$(grep -c 'restore-keys:' "${action}")" -ne 1 ]] \
  || ! grep -Fq 'restore-keys: ${{ steps.key.outputs.restore-key }}' "${action}"; then
  fail "restore must use only the derived restore prefix"
fi

printf 'test-buildkit-cargo-cache-key: ok\n'
