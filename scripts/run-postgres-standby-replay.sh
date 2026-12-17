#!/usr/bin/env bash
# Run the PostgreSQL standby replay tests and fail unless both run.
#
# Usage: scripts/run-postgres-standby-replay.sh [NEXTEST ARGUMENTS...]
#
# ZINDER_TEST_POSTGRES_DATABASE_URL names the primary and
# ZINDER_TEST_POSTGRES_STANDBY_DATABASE_URL the same database on its streaming
# standby (see scripts/start-postgres-standby.sh). Without the standby URL the
# tests return without checking anything, so this script refuses to run unless
# both URLs are set and the `ci-postgres` profile selects exactly the two
# standby tests. With NEXTEST_EXTRACTED set it runs the extracted CI archive;
# otherwise it builds with `cargo nextest`, and extra arguments such as
# `--package zinder-postgres` reach both the listing and the run.
set -euo pipefail

for name in ZINDER_TEST_POSTGRES_DATABASE_URL ZINDER_TEST_POSTGRES_STANDBY_DATABASE_URL; do
  if [[ -z "${!name:-}" ]]; then
    echo "$name must be set; the standby replay tests skip without it" >&2
    exit 1
  fi
done

tests=(
  'zinder-postgres::acceptance integration::postgres_canonical_store::reader_refresh_requires_readmission_after_store_rebuilds'
  'zinder-postgres schema_inspection::concurrent_change_tests::standby_replay::a_ledger_rewrite_replayed_on_a_standby_is_never_read_as_empty'
)
filter='package(=zinder-postgres) & (test(=integration::postgres_canonical_store::reader_refresh_requires_readmission_after_store_rebuilds) | test(=schema_inspection::concurrent_change_tests::standby_replay::a_ledger_rewrite_replayed_on_a_standby_is_never_read_as_empty))'

if [[ -n "${NEXTEST_EXTRACTED:-}" ]]; then
  nextest=("$(dirname "$0")/../.github/actions/extract-nextest/archived-nextest")
else
  nextest=(cargo nextest)
fi
selection=(--profile=ci-postgres --run-ignored=all "$@" -E "$filter")

listed=$("${nextest[@]}" list --color=never --message-format=oneline "${selection[@]}")
expected=$(printf '%s\n' "${tests[@]}" | sort)
if [[ $(sort <<< "$listed") != "$expected" ]]; then
  printf 'expected the ci-postgres profile to select exactly:\n%s\nit selected:\n%s\n' \
    "$expected" "$listed" >&2
  exit 1
fi
"${nextest[@]}" run --no-tests=fail "${selection[@]}"
