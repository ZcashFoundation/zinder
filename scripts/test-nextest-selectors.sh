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
  export NEXTEST_EXTRACTED="$extracted"
  nextest_list=("$PWD/.github/actions/extract-nextest/archived-nextest" list)
else
  cargo metadata --locked --format-version=1 > "$scratch/cargo.json"
  # List the all-features build, like the CI archive, so feature-gated tests exist.
  cargo nextest list --locked --workspace --all-features \
    --list-type=binaries-only --message-format=json > "$scratch/binaries.json"
  nextest_list=(cargo nextest list --cargo-metadata "$scratch/cargo.json" --binaries-metadata "$scratch/binaries.json")
fi

check_selectors() {
  local source=$1
  shift
  # Preserve regex predicates with parenthesized groups and escaped delimiters.
  sed '/^[[:space:]]*#/d' "$source" | grep -oE 'test\(/([^/\\]|\\.)*/\)|test\(([^)\\]|\\.)+\)' \
    | sort -u > "$scratch/selectors" || return 2
  local selector
  while IFS= read -r selector; do
    "${nextest_list[@]}" \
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
check_selectors scripts/run-postgres-standby-replay.sh --profile=ci-postgres

# Every engine must register the shared read conformance cases, and each case
# must reach the job that runs its engine. Each lane is listed with the
# selection arguments of the `ci-pr` step that runs it.
conformance=scripts/check-read-conformance-selection.py
"${nextest_list[@]}" --color=never --message-format=oneline \
  --run-ignored=all --ignore-default-filter > "$scratch/inventory"
for lane in ci ci-postgres; do
  python3 -B "$conformance" lane-args .github/workflows/ci-pr.yml "$lane" > "$scratch/$lane.args"
  lane_args=()
  while IFS= read -r -d '' argument; do
    lane_args+=("$argument")
  done < "$scratch/$lane.args"
  "${nextest_list[@]}" --color=never --message-format=oneline "${lane_args[@]}" \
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

# The PostgreSQL 18 step must also run the `zinder migrate` inspection tests,
# which exist only in the all-features build, and no other `zinder` test.
# One pass reads the whole listing: an early-exiting reader in a pipeline
# would end its writer with SIGPIPE, which pipefail reports as a failure.
migrate_prefix='zinder::acceptance integration::postgres::migrate::'
check_migrate_lane() {
  awk -v prefix="$migrate_prefix" '
    index($0, prefix) { migrate = 1; next }
    /^zinder::/ { other = 1 }
    END {
      if (!migrate) {
        print "ci-postgres runs no zinder migrate inspection test" > "/dev/stderr"
        exit 1
      }
      if (other) {
        print "ci-postgres runs zinder tests other than migrate inspection" > "/dev/stderr"
        exit 1
      }
    }' "$1"
}
check_migrate_lane "$scratch/ci-postgres"
printf 'ci-postgres: runs %s zinder migrate inspection tests\n' \
  "$(grep -Fc "$migrate_prefix" "$scratch/ci-postgres")"
grep -Fv "$migrate_prefix" "$scratch/ci-postgres" > "$scratch/ci-postgres-without-migrate" || true
printf '%s\n' 'zinder::acceptance integration::postgres::wallet_index_end_to_end' \
  >> "$scratch/ci-postgres-with-end-to-end"
cat "$scratch/ci-postgres" >> "$scratch/ci-postgres-with-end-to-end"
# A listing far larger than a pipe buffer is read in full: it is accepted
# with only migrate tests, and rejected when a forbidden test leads it.
awk -v prefix="$migrate_prefix" \
  'BEGIN { for (row = 0; row < 200000; row++) print prefix "case_" row }' \
  > "$scratch/ci-postgres-large"
check_migrate_lane "$scratch/ci-postgres-large"
printf '%s\n' 'zinder::acceptance integration::postgres::wallet_index_end_to_end' \
  > "$scratch/ci-postgres-large-with-end-to-end"
cat "$scratch/ci-postgres-large" >> "$scratch/ci-postgres-large-with-end-to-end"
if check_migrate_lane "$scratch/ci-postgres-large-with-end-to-end" 2> "$scratch/error"; then
  echo "Accepted a large ci-postgres listing led by another zinder test" >&2
  exit 1
fi
if ! grep -Fxq "ci-postgres runs zinder tests other than migrate inspection" "$scratch/error"; then
  cat "$scratch/error" >&2
  exit 1
fi
for listing in without-migrate with-end-to-end; do
  if check_migrate_lane "$scratch/ci-postgres-$listing" 2> /dev/null; then
    echo "Accepted a ci-postgres listing $listing" >&2
    exit 1
  fi
done
