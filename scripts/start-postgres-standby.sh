#!/usr/bin/env bash
# Start a streaming hot standby inside a running PostgreSQL container.
#
# Usage: scripts/start-postgres-standby.sh CONTAINER PORT
#
# CONTAINER runs an official `postgres` image as the primary on port 5432,
# with the image's default trust for local socket connections. The standby is
# a `pg_basebackup` of that primary in the container's /tmp. It listens on
# PORT inside the container, streams over the local socket, and cancels a query
# that blocks replay after `max_standby_streaming_delay = 1s`. Publish PORT
# from the container to reach the standby. Removing the container removes the
# standby, so run this only against a disposable container.
set -euo pipefail

if [[ $# -ne 2 || ! $2 =~ ^[0-9]+$ || $2 -eq 5432 ]]; then
  echo "usage: $0 CONTAINER PORT (PORT inside the container, not 5432)" >&2
  exit 2
fi
container=$1
port=$2
standby_dir=/tmp/zinder-standby

in_container() {
  docker exec --user postgres "$container" "$@"
}

# The image's first start runs a socket-only server and then restarts, so wait
# for the final server on TCP.
deadline=$((SECONDS + 60))
until in_container pg_isready --quiet --host 127.0.0.1 --port 5432; do
  if ((SECONDS >= deadline)); then
    echo "the primary in $container did not accept connections within 60 seconds" >&2
    exit 1
  fi
  sleep 1
done

if in_container test -e "$standby_dir"; then
  echo "$container already has a standby in $standby_dir" >&2
  exit 1
fi
# shellcheck disable=SC2016 # POSTGRES_USER expands inside the container.
timeout 300 docker exec --user postgres "$container" sh -c \
  'exec pg_basebackup --host /var/run/postgresql --port 5432 --username "$POSTGRES_USER" \
     --no-password --checkpoint fast --wal-method stream --write-recovery-conf \
     --pgdata "$1"' sh "$standby_dir"
in_container pg_ctl --pgdata "$standby_dir" --log "$standby_dir.log" --wait --timeout 60 \
  --options "-p $port -c max_standby_streaming_delay=1s" start > /dev/null

streaming() {
  # shellcheck disable=SC2016 # POSTGRES_USER and POSTGRES_DB expand inside the container.
  docker exec --user postgres "$container" sh -c \
    'exec psql --no-psqlrc --host /var/run/postgresql --port "$1" --username "$POSTGRES_USER" \
       --dbname "$POSTGRES_DB" --tuples-only --no-align --command "$2"' sh "$port" \
    "SELECT pg_is_in_recovery() AND (SELECT status FROM pg_stat_wal_receiver) = 'streaming'" \
    2> /dev/null
}
deadline=$((SECONDS + 60))
until [[ $(streaming) == t ]]; do
  if ((SECONDS >= deadline)); then
    echo "the standby in $container did not stream within 60 seconds; its log:" >&2
    in_container tail -n 50 "$standby_dir.log" >&2 || true
    exit 1
  fi
  sleep 1
done
echo "standby streaming in $container on port $port with max_standby_streaming_delay = 1s"
