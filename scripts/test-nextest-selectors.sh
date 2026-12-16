#!/usr/bin/env bash
# Verify each test predicate on its own, including exclusions inside a larger filter,
# and that every storage engine's read conformance cases reach the CI job that runs them.
#
# Set NEXTEST_ARCHIVE_FILE to list tests from a `cargo nextest archive` instead
# of building the workspace, or NEXTEST_EXTRACTED to the directory such an
# archive was already extracted to. The archive must come from this source tree,
# and neither cargo nor rustc needs to be installed.
set -euo pipefail

scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
extracted=${NEXTEST_EXTRACTED:-}
if [[ -z "$extracted" && -n "${NEXTEST_ARCHIVE_FILE:-}" ]]; then
  extracted=$scratch/archive
  mkdir "$extracted"
  cargo-nextest nextest list --archive-file "$NEXTEST_ARCHIVE_FILE" \
    --extract-to "$extracted" --workspace-remap "$PWD" \
    --list-type=binaries-only --message-format=json > /dev/null
fi
if [[ -n "$extracted" ]]; then
  nextest=(cargo-nextest nextest)
  reuse_build=(
    --cargo-metadata "$extracted/target/nextest/cargo-metadata.json"
    --binaries-metadata "$extracted/target/nextest/binaries-metadata.json"
    --target-dir-remap "$extracted/target"
    --workspace-remap "$PWD"
  )
else
  cargo metadata --locked --format-version=1 > "$scratch/cargo.json"
  cargo nextest list --locked --workspace \
    --list-type=binaries-only --message-format=json > "$scratch/binaries.json"
  nextest=(cargo nextest)
  reuse_build=(--cargo-metadata "$scratch/cargo.json" --binaries-metadata "$scratch/binaries.json")
fi

check_selectors() {
  local source=$1
  shift
  # Preserve regex predicates with parenthesized groups and escaped delimiters.
  sed '/^[[:space:]]*#/d' "$source" | grep -oE 'test\(/([^/\\]|\\.)*/\)|test\(([^)\\]|\\.)+\)' \
    | sort -u > "$scratch/selectors" || return 2
  local selector
  while IFS= read -r selector; do
    "${nextest[@]}" list "${reuse_build[@]}" \
      --run-ignored=all --message-format=oneline "$@" -E "$selector" > "$scratch/matches" || return 2
    if [[ ! -s "$scratch/matches" ]]; then
      echo "$source: no listed test matches $selector" >&2
      return 1
    fi
  done < "$scratch/selectors"
  printf '%s: verified %s nextest selectors\n' "$source" "$(wc -l < "$scratch/selectors")"
}

bogus='test(=__nonexistent_nextest_selector__)'
printf 'filter = "test(/^live::/) and not %s"\n' "$bogus" > "$scratch/regression.toml"
if check_selectors "$scratch/regression.toml" --ignore-default-filter 2> "$scratch/error"; then
  echo "Accepted an exclusion matching zero listed tests" >&2
  exit 1
fi
if ! grep -Fxq "$scratch/regression.toml: no listed test matches $bogus" "$scratch/error"; then
  cat "$scratch/error" >&2
  exit 1
fi

check_selectors .config/nextest.toml --ignore-default-filter
check_selectors .github/workflows/live-tests.yml --profile=ci-live
check_selectors .github/workflows/parity-compat.yml --profile=ci-live
check_selectors scripts/test-light-wallet-qualification.sh --profile=ci-live

# Every engine must register the shared read conformance cases, and each case
# must reach the job that runs its engine. Each lane is listed with the
# selection arguments of the `ci-pr` step that runs it.
conformance=scripts/check-read-conformance-selection.py
"${nextest[@]}" list "${reuse_build[@]}" --color=never --message-format=oneline \
  --run-ignored=all --ignore-default-filter > "$scratch/inventory"
for lane in ci ci-postgres; do
  python3 -B "$conformance" lane-args .github/workflows/ci-pr.yml "$lane" > "$scratch/$lane.args"
  lane_args=()
  while IFS= read -r -d '' argument; do
    lane_args+=("$argument")
  done < "$scratch/$lane.args"
  "${nextest[@]}" list "${reuse_build[@]}" --color=never --message-format=oneline "${lane_args[@]}" \
    > "$scratch/$lane"
done
check=(python3 -B "$conformance" check --suite-root services/zinder-query/tests/integration/read_conformance)
"${check[@]}" "$scratch/inventory" "$scratch/ci" "$scratch/ci-postgres"

# The same listings must fail without one PostgreSQL case, or with the
# zinder-query package filtered out of the PostgreSQL job.
expect_conformance_failure() {
  local expected=$1
  shift
  if "${check[@]}" "$@" > /dev/null 2> "$scratch/error"; then
    echo "Accepted read conformance listings without reporting: $expected" >&2
    exit 1
  fi
  if ! grep -Fxq "$expected" "$scratch/error"; then
    cat "$scratch/error" >&2
    exit 1
  fi
}
removed=$(grep -m1 -F '::read_conformance::postgres::canonical_cases::' "$scratch/ci-postgres")
grep -vFx "$removed" "$scratch/inventory" > "$scratch/inventory-without-case"
grep -vFx "$removed" "$scratch/ci-postgres" > "$scratch/ci-postgres-without-case"
expect_conformance_failure "No test for postgres::canonical_cases::${removed##*::}" \
  "$scratch/inventory-without-case" "$scratch/ci" "$scratch/ci-postgres-without-case"
grep -v '^zinder-query::' "$scratch/ci-postgres" > "$scratch/ci-postgres-without-query" || true
expect_conformance_failure "ci-postgres omits postgres::canonical_cases::${removed##*::}" \
  "$scratch/inventory" "$scratch/ci" "$scratch/ci-postgres-without-query"
