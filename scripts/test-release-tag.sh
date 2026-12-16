#!/usr/bin/env bash
set -euo pipefail

repository_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
validator="$repository_root/scripts/validate-release-tag.sh"
dependency_requirement_validator="$repository_root/scripts/check-sdk-dependency-requirement.sh"
workspace_metadata="$(
  cargo metadata \
    --format-version 1 \
    --no-deps \
    --manifest-path "$repository_root/Cargo.toml"
)"
workspace_version="$(
  jq -r '
      .workspace_members as $workspace_members
      | [
          .packages[]
          | select(.id as $id | $workspace_members | index($id))
          | .version
        ]
      | unique
      | if length == 1 then .[0] else error("workspace versions diverged") end
    ' <<< "$workspace_metadata"
)"

fail() {
  echo >&2 "release tag test failed: $*"
  exit 1
}

expect_rejected() {
  local candidate="$1"
  if bash "$validator" "$candidate" >/dev/null 2>&1; then
    fail "$candidate was admitted"
  fi
}

validation_output="$(bash "$validator" "v${workspace_version}")"
grep -Fqx "version=${workspace_version}" <<< "$validation_output" \
  || fail "validator did not emit the workspace version"

expected_stable=true
[[ "$workspace_version" != *-* ]] || expected_stable=false
grep -Fqx "stable=${expected_stable}" <<< "$validation_output" \
  || fail "validator emitted the wrong stable-release classification"

base_version="${workspace_version%%-*}"
IFS=. read -r major minor patch <<< "$base_version"
wrong_patch_version="${major}.${minor}.$((patch + 1))"

expect_rejected "$workspace_version"
expect_rejected "v${wrong_patch_version}"
expect_rejected "v${base_version}+build.1"
expect_rejected "v01.2.3"
expect_rejected "v1.02.3"
expect_rejected "v1.2.03"
expect_rejected "v1.2.3-01"
expect_rejected "v1.2"
expect_rejected "vlatest"

for release_tag in "v${base_version}-portable" "v${base_version}-rc.1-portable"; do
  if rejection="$(bash "$validator" "$release_tag" 2>&1)" \
    || [[ "$rejection" != *"the -portable suffix is reserved for OCI image tags"* ]]; then
    fail "$release_tag must be rejected as a reserved image tag"
  fi
done

long_tag="v1.2.3-$(printf 'a%.0s' {1..114})"
if rejection="$(bash "$validator" "$long_tag" 2>&1)" \
  || [[ "$rejection" != *"the portable OCI image tag exceeds 128 characters"* ]]; then
  fail "a release tag too long for its portable image tag was not rejected"
fi

sdk_policy="$repository_root/scripts/check-sdk-package-policy.sh"
expect_policy_rejected() {
  local description="$1"
  local expected_message="$2"
  local metadata_filter="$3"
  local rejection
  if rejection="$(
    bash "$sdk_policy" <(jq "$metadata_filter" <<< "$workspace_metadata") 2>&1
  )" || [[ "$rejection" != *"$expected_message"* ]]; then
    fail "SDK package policy admitted $description"
  fi
}

bash "$sdk_policy" <(printf '%s\n' "$workspace_metadata") \
  || fail "SDK package policy rejected the workspace metadata it was given"
expect_policy_rejected "an SDK crate that is not publishable" \
  "publishable catalog is" \
  '(.packages[] | select(.name == "zinder-client") | .publish) = []'
expect_policy_rejected "a publishable non-SDK crate" \
  "non-SDK crates are publishable: zinder-runtime" \
  '(.packages[] | select(.name == "zinder-runtime") | .publish) = null'

bash "$dependency_requirement_validator" \
  "0.6.0-rc.1" \
  zinder-proto \
  zinder-core \
  "^0.6.0-rc.1"
if bash "$dependency_requirement_validator" \
  "0.6.0-rc.1" \
  zinder-proto \
  zinder-core \
  "^0.6.0" >/dev/null 2>&1; then
  fail "a stable SDK dependency requirement admitted a prerelease workspace"
fi

registry_verifier="$repository_root/scripts/verify-published-sdk.sh"
[[ -x "$registry_verifier" ]] \
  || fail "registry-only SDK consumer verifier is not executable"
if "$registry_verifier" "$wrong_patch_version" >/dev/null 2>&1; then
  fail "registry-only SDK consumer verifier admitted a different version"
fi

crate_publication_job="$(
  awk '
    $0 == "  publish-sdk-crates:" { in_job = 1; next }
    in_job && /^  [a-zA-Z0-9_-]+:/ { exit }
    in_job { print }
  ' "$repository_root/.github/workflows/release.yml"
)"
[[ -n "$crate_publication_job" ]] \
  || fail "release workflow has no SDK publication job"
if grep -Fq 'needs.validate.outputs.stable' <<< "$crate_publication_job"; then
  fail "SDK publication is incorrectly restricted to stable tags"
fi
