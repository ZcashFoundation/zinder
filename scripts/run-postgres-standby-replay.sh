#!/usr/bin/env bash
# Run the PostgreSQL standby replay tests against a streaming standby that
# exists only for this run.
#
# Usage: scripts/run-postgres-standby-replay.sh CONTAINER PORT [NEXTEST ARGUMENTS...]
#
# CONTAINER runs an official `postgres` image as the primary on port 5432,
# with the image's default trust for local socket connections.
# ZINDER_TEST_POSTGRES_DATABASE_URL names that primary and
# ZINDER_TEST_POSTGRES_STANDBY_DATABASE_URL the same database on PORT inside
# the container, published to the host. Without the standby URL the tests
# return without checking anything, so the script refuses to start unless both
# URLs are set and the `ci-postgres` profile selects exactly the three standby
# tests.
#
# The script copies the primary with `pg_basebackup` into /tmp/zinder-standby
# in the container, refusing when that path already exists, and starts it with
# `max_standby_streaming_delay = 1s`. Whether the tests pass, fail, or the
# script is interrupted, it stops that standby, waits until the primary has no
# replication connection from it, and removes only the directory it created.
# Every `docker exec` is bounded on the host and inside the container.
#
# With NEXTEST_EXTRACTED set it runs the extracted CI archive; otherwise it
# builds with `cargo nextest`, and extra arguments such as
# `--package zinder-postgres` reach both the listing and the run.
set -euo pipefail

usage() {
  echo "usage: $0 CONTAINER PORT [NEXTEST ARGUMENTS...]" >&2
  echo "  PORT is the standby's port inside CONTAINER: 1-65535, not 5432" >&2
  exit 2
}

if [[ $# -lt 2 ]]; then
  usage
fi
container=$1
port=$2
shift 2
if [[ -z "$container" || "$container" =~ [[:space:]] || "$container" == -* ]]; then
  echo "CONTAINER must be a non-empty container name or ID" >&2
  usage
fi
if [[ ! "$port" =~ ^[1-9][0-9]{0,4}$ ]] || ((port > 65535 || port == 5432)); then
  echo "invalid standby PORT: '$port'" >&2
  usage
fi
for name in ZINDER_TEST_POSTGRES_DATABASE_URL ZINDER_TEST_POSTGRES_STANDBY_DATABASE_URL; do
  if [[ -z "${!name:-}" ]]; then
    echo "$name must be set; the standby replay tests skip without it" >&2
    exit 1
  fi
  if [[ "${!name}" =~ [[:space:]] ]]; then
    echo "$name must not contain whitespace" >&2
    exit 1
  fi
done

tests=(
  'zinder-postgres::acceptance integration::postgres_canonical_store::reader_refresh_requires_readmission_after_store_rebuilds'
  'zinder-postgres::acceptance integration::postgres_canonical_store::reader_snapshot_admission::a_standby_behind_the_opening_position_never_latches_a_refusal'
  'zinder-postgres schema_inspection::concurrent_change_tests::standby_replay::a_ledger_rewrite_replayed_on_a_standby_is_never_read_as_empty'
)
filter='package(=zinder-postgres) & (test(=integration::postgres_canonical_store::reader_refresh_requires_readmission_after_store_rebuilds) | test(=integration::postgres_canonical_store::reader_snapshot_admission::a_standby_behind_the_opening_position_never_latches_a_refusal) | test(=schema_inspection::concurrent_change_tests::standby_replay::a_ledger_rewrite_replayed_on_a_standby_is_never_read_as_empty))'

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

standby_root=/tmp/zinder-standby
pgdata=$standby_root/pgdata
server_log=$standby_root/server.log
# The primary reports the standby's and pg_basebackup's replication
# connections under this name, so cleanup can wait for exactly those.
application_name=zinder_standby_replay_$$
owned=0

# Run a command in the container as postgres, killed after SECONDS inside the
# container and shortly after on the host.
in_container() {
  local seconds=$1
  shift
  timeout --kill-after=5 $((seconds + 10)) \
    docker exec --user postgres --env PGCONNECT_TIMEOUT=5 "$container" \
    timeout --kill-after=5 "$seconds" "$@"
}

# Run one SQL statement over the container's socket on PORT and print the row.
sql_on() {
  # shellcheck disable=SC2016 # POSTGRES_USER and POSTGRES_DB expand inside the container.
  in_container 15 sh -c 'exec psql --no-psqlrc --host /var/run/postgresql --port "$1" \
    --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" --tuples-only --no-align \
    --set ON_ERROR_STOP=1 --command "$2"' sh "$1" "$2"
}

replication_connections() {
  sql_on 5432 "SELECT count(*) FROM pg_stat_replication WHERE application_name = '$application_name'"
}

# Stop the standby and confirm the primary released it. Returns nonzero when
# either cannot be confirmed, so the caller keeps the directory.
release_standby() {
  local state=0 deadline
  in_container 15 pg_ctl status --pgdata "$pgdata" > /dev/null 2>&1 || state=$?
  if ((state == 0)); then
    in_container 60 pg_ctl stop --pgdata "$pgdata" --mode fast --wait --timeout 45 > /dev/null ||
      in_container 30 pg_ctl stop --pgdata "$pgdata" --mode immediate --wait --timeout 20 > /dev/null ||
      true
    state=0
    in_container 15 pg_ctl status --pgdata "$pgdata" > /dev/null 2>&1 || state=$?
  fi
  # pg_ctl status exits 3 when no server runs and 4 when no data directory exists.
  if ((state != 3 && state != 4)); then
    echo "could not confirm the standby in $container stopped (pg_ctl status $state)" >&2
    return 1
  fi
  # A pg_basebackup cut off on the host keeps streaming until its own
  # timeout; end only the walsenders this run started.
  sql_on 5432 "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_replication WHERE application_name = '$application_name'" > /dev/null || true
  deadline=$((SECONDS + 30))
  until [[ $(replication_connections 2> /dev/null) == 0 ]]; do
    if ((SECONDS >= deadline)); then
      echo "the primary in $container still has replication connections from $application_name" >&2
      return 1
    fi
    sleep 1
  done
}

cleanup() {
  local status=$?
  set +e
  trap - EXIT INT TERM
  if ((owned)); then
    in_container 15 grep -h 'zinder inspection standby replay' "$server_log" 2> /dev/null |
      grep -v STATEMENT
    if ((status != 0)); then
      echo "last lines of the standby log:" >&2
      in_container 15 tail -n 50 "$server_log" >&2
    fi
    if release_standby && in_container 60 rm -rf "$standby_root"; then
      echo "standby in $container stopped, released by the primary, and removed"
    else
      echo "left $standby_root in $container in place" >&2
      ((status != 0)) || status=1
    fi
  fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# The image's first start runs a socket-only server and then restarts, so wait
# for the final server on TCP.
deadline=$((SECONDS + 60))
until in_container 10 pg_isready --quiet --timeout 5 --host 127.0.0.1 --port 5432; do
  if ((SECONDS >= deadline)); then
    echo "the primary in $container did not accept connections within 60 seconds" >&2
    exit 1
  fi
  sleep 1
done

# mkdir is the ownership claim: it fails rather than adopting an existing path.
created=0
# shellcheck disable=SC2016 # $1 expands inside the container.
in_container 15 sh -c '[ ! -e "$1" ] && [ ! -L "$1" ] || exit 3; exec mkdir -m 0700 "$1"' \
  sh "$standby_root" || created=$?
if ((created == 3)); then
  echo "$container already has $standby_root; refusing to reuse or remove it" >&2
  exit 1
elif ((created != 0)); then
  echo "could not create $standby_root in $container" >&2
  exit 1
fi
owned=1

# shellcheck disable=SC2016 # POSTGRES_USER expands inside the container.
in_container 300 sh -c 'PGAPPNAME="$2" exec pg_basebackup --host /var/run/postgresql --port 5432 \
  --username "$POSTGRES_USER" --no-password --checkpoint fast --wal-method stream \
  --write-recovery-conf --pgdata "$1"' sh "$pgdata" "$application_name"
in_container 75 pg_ctl start --pgdata "$pgdata" --log "$server_log" --wait --timeout 60 \
  --options "-p $port -c max_standby_streaming_delay=1s" > /dev/null

deadline=$((SECONDS + 60))
until [[ $(sql_on "$port" "SELECT pg_is_in_recovery() AND (SELECT status FROM pg_stat_wal_receiver) = 'streaming'" 2> /dev/null) == t ]]; do
  if ((SECONDS >= deadline)); then
    echo "the standby in $container did not stream within 60 seconds" >&2
    exit 1
  fi
  sleep 1
done
echo "standby streaming in $container on port $port with max_standby_streaming_delay = 1s"

"${nextest[@]}" run --no-tests=fail "${selection[@]}"
