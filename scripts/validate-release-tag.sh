#!/usr/bin/env bash
set -euo pipefail

fail() {
  echo >&2 "release tag rejected: $*"
  exit 1
}

if [[ $# -ne 1 ]]; then
  echo >&2 "usage: validate-release-tag.sh v<semver>"
  exit 2
fi

release_tag="$1"
[[ "$release_tag" == v* ]] || fail "tag must start with v"
[[ "$release_tag" != *-portable ]] || fail "the -portable suffix is reserved for OCI image tags"
portable_tag="${release_tag}-portable"
(( ${#portable_tag} <= 128 )) || fail "the portable OCI image tag exceeds 128 characters"
release_version="${release_tag#v}"

semver_pattern='^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-([0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*))?$'
[[ "$release_version" =~ $semver_pattern ]] \
  || fail "tag must be a complete SemVer version without build metadata"

prerelease="${BASH_REMATCH[5]:-}"
if [[ -n "$prerelease" ]]; then
  IFS=. read -r -a prerelease_identifiers <<< "$prerelease"
  for identifier in "${prerelease_identifiers[@]}"; do
    if [[ "$identifier" =~ ^[0-9]+$ \
      && ${#identifier} -gt 1 \
      && "$identifier" == 0* ]]; then
      fail "numeric prerelease identifiers must not contain leading zeroes"
    fi
  done
fi

repository_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
metadata="$(cargo metadata --format-version 1 --no-deps --manifest-path "$repository_root/Cargo.toml")"
first_party_packages="$(
  jq '
    .workspace_members as $workspace_members
    | [
        .packages[]
        | select(.id as $id | $workspace_members | index($id))
      ]
  ' <<< "$metadata"
)"

package_count="$(jq 'length' <<< "$first_party_packages")"
[[ "$package_count" -gt 0 ]] || fail "Cargo metadata contains no first-party packages"

mapfile -t workspace_versions < <(jq -r 'map(.version) | unique[]' <<< "$first_party_packages")
[[ ${#workspace_versions[@]} -eq 1 ]] \
  || fail "first-party packages do not share one product version: ${workspace_versions[*]}"
workspace_version="${workspace_versions[0]}"
[[ "$release_version" == "$workspace_version" ]] \
  || fail "tag version $release_version does not match workspace version $workspace_version"

while IFS= read -r manifest_path; do
  relative_manifest="${manifest_path#"$repository_root"/}"
  grep -Fqx 'version.workspace = true' "$manifest_path" \
    || fail "$relative_manifest does not inherit the workspace version"
done < <(jq -r '.[].manifest_path' <<< "$first_party_packages")

# The SDK policy owns the publishable crate catalog and rejects any other
# publishable workspace package.
bash "$repository_root/scripts/check-sdk-package-policy.sh" <(printf '%s\n' "$metadata") \
  || fail "public SDK package policy is not release-ready"

# 0.x releases were alpha builds, so the 1.0.0 betas are the recommended
# version until 1.0.0 ships. Later prereleases never become the default.
recommended=false
base_version="${release_version%%-*}"
if [[ "${base_version%%.*}" -ge 1 && ( -z "$prerelease" || "$base_version" == 1.0.0 ) ]]; then
  recommended=true
fi
printf 'version=%s\n' "$release_version"
printf 'recommended=%s\n' "$recommended"
