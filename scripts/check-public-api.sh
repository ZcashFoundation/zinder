#!/usr/bin/env bash
# Checks the public Rust API of the published crates against a base revision.
#
# cargo-semver-checks compares zinder-core, zinder-proto, and zinder-client
# with BASE_REV as a minor release, so any breaking change fails. A break
# passes only when the change declares it: a `.changes/unreleased/*.yaml`
# fragment added or changed since BASE_REV carries `Bump: major`.
#
# Install the pinned tool with `scripts/install-ci-tool.sh cargo-semver-checks`.
set -euo pipefail

[[ $# -eq 1 && -n "$1" ]] || {
  echo >&2 "usage: check-public-api.sh BASE_REV"
  exit 2
}
base_rev="$1"

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

# cargo-semver-checks exits 100 only for a completed check that found a
# breaking change. Every other failure is the tool's own and always fails.
breaking_change_status=100

status=0
# Unset CARGO_TARGET_DIR so cargo-semver-checks keeps the current and baseline
# rustdoc JSON outputs separate instead of reusing the same target/doc file.
env -u CARGO_TARGET_DIR cargo semver-checks --baseline-rev "$base_rev" --release-type minor --all-features \
  -p zinder-core -p zinder-proto -p zinder-client || status=$?
[[ "$status" -eq "$breaking_change_status" ]] || exit "$status"

declared=""
major_bump_pattern="[[:space:]]+Bump:[[:space:]]*[\"']?major[\"']?[[:space:]]*(#.*)?\$"
while IFS= read -r fragment; do
  [[ -f "$fragment" ]] || continue
  if grep -Eq "^${major_bump_pattern}" "$fragment" \
    && git diff -U0 "$base_rev" -- "$fragment" | grep -Eq "^\+${major_bump_pattern}"; then
    declared="$fragment"
    break
  fi
done < <(git diff --name-only --diff-filter=AM "$base_rev" -- '.changes/unreleased/*.yaml')

if [[ -n "$declared" ]]; then
  echo "public Rust API break declared by the major release note ${declared}"
  exit 0
fi

echo >&2 "check-public-api: the public Rust API changed incompatibly since ${base_rev}."
echo >&2 "Keep the API compatible, or declare the break with a .changes/unreleased fragment whose Bump is major."
exit 1
