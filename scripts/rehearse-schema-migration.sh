#!/usr/bin/env bash
# Upgrade a real canonical store and its wallet store from schema 1 to a
# sample schema 2, on RocksDB and on PostgreSQL, with the real `zinder` binary.
#
# Usage: scripts/rehearse-schema-migration.sh [rocksdb] [postgres]
#
# It builds `zinder` twice: as released, and with
# `--cfg zinder_migration_rehearsal`, which adds the sample step. It starts its
# own Zebra Regtest node and PostgreSQL server in Docker, and removes both at
# the end. For each engine it then:
#
#   1. builds and serves a store with the released binary;
#   2. starts the upgrade, kills it partway, and checks that the store refuses
#      every reader and writer;
#   3. starts the wallet's upgrade, kills it partway, and checks that nothing
#      serves or writes the wallet and that it is not rebuilt;
#   4. finishes both upgrades, checks each new row against the node, and
#      checks that every read from step 1 returns the same bytes;
#   5. follows new blocks and a reorg with the upgraded store;
#   6. checks that the released binary refuses the upgraded store.
#
# On RocksDB it then upgrades a second store under a separate released reader,
# and checks that the reader never returns a changed read.
#
# Needs docker, cargo, curl, grpcurl, jq, and psql, and ports 26067-26432 on
# loopback. Logs stay in .tmp/rehearsal.
set -euo pipefail
cd "$(dirname "$0")/.."

engines=("$@")
[[ ${#engines[@]} -gt 0 ]] || engines=(rocksdb postgres)
for engine in "${engines[@]}"; do
  [[ "$engine" == rocksdb || "$engine" == postgres ]] || { echo "unknown engine: $engine" >&2; exit 2; }
done

work=$PWD/.tmp/rehearsal
node=http://127.0.0.1:26232
ops=http://127.0.0.1:26100
index_ops=http://127.0.0.1:26105
compat=127.0.0.1:26067
proto=crates/zinder-proto/proto/compat/lightwalletd
miner=tmDpFafuBHKGUYmuwLsrxWJrwcnSyzEEtYx
zebra=zinder-rehearsal-zebra
postgres=zinder-rehearsal-postgres
old=$work/zinder-schema1
new=$work/zinder-schema2
pids=()

say() { printf '%s  %s\n' "$(date +%T)" "$*"; }
fail() { say "FAILED: $*" >&2; exit 1; }

stop_zinder() {
  local pid
  for pid in "${pids[@]}"; do kill "-$1" -- "-$pid" 2>/dev/null || true; done
  for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
  pids=()
}

all_running() {
  local pid
  for pid in "${pids[@]}"; do kill -0 "$pid" 2>/dev/null || return 1; done
}

cleanup() {
  stop_zinder KILL
  docker rm -f "$zebra" "$postgres" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# Waits up to $1 seconds for the remaining arguments to succeed.
await() {
  local deadline=$((SECONDS + $1))
  shift
  until "$@" >/dev/null 2>&1; do
    ((SECONDS < deadline)) || return 1
    sleep 0.2
  done
}

# Waits as `await` does, and gives up as soon as a zinder process exits.
await_running() {
  local seconds=$1
  shift
  await "$seconds" succeeds_or_stopped "$@" && all_running
}
succeeds_or_stopped() { "$@" || ! all_running; }

rpc() {
  curl -sf -H 'content-type: application/json' \
    -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"$1\",\"params\":$2}" "$node" |
    jq -c 'if .error then error(.error | tostring) else .result end'
}
node_tip() { rpc getblockcount '[]'; }

lwd() { grpcurl -plaintext -import-path "$proto" -proto service.proto -d "$2" "$compat" "cash.z.wallet.sdk.rpc.CompactTxStreamer/$1"; }
served_tip() { lwd GetLatestBlock '{}' | jq -r '.height // 0'; }
serves_node_tip() { [[ $(served_tip) == "$(node_tip)" ]]; }
ready() {
  curl -sf "$ops/readyz" && { [[ "$engine" == rocksdb ]] || curl -sf "$index_ops/readyz"; }
}

# Prints every row the sample step must hold, from the node itself.
node_rows() {
  local tip
  tip=$(node_tip)
  jq -nc --argjson tip "$tip" '[range(1; $tip + 1) | {jsonrpc: "2.0", id: ., method: "getblockheader", params: [tostring]}] | .[]' |
    while read -r call; do
      curl -sf -H 'content-type: application/json' -d "$call" "$node"
      echo
    done | jq -r '.result | "\(.height) \(.hash) \(.previousblockhash)"'
}

# Captures reads of the first $1 blocks through the public API.
capture_reads() {
  lwd GetBlockRange "{\"start\":{\"height\":1},\"end\":{\"height\":$1}}"
  for height in 1 10 139 140 "$1"; do lwd GetTreeState "{\"height\":$height}"; done
  lwd GetTaddressTransactions "{\"address\":\"$miner\",\"range\":{\"start\":{\"height\":1},\"end\":{\"height\":$1}}}"
}

# Runs the deployment with the binary $1, logging to $2: one process on
# RocksDB, and a writer process beside a reader process on PostgreSQL.
start_zinder() {
  local log=$work/$engine-$2.log
  if [[ "$engine" == rocksdb ]]; then
    setsid "$1" serve --preset explorer >"$log" 2>&1 &
    pids=("$!")
    return
  fi
  ZINDER_OPS__LISTEN_ADDR=127.0.0.1:26105 ZINDER_STORAGE__POSTGRES__WRITER_ID=rehearsal \
    ZINDER_STORAGE__POSTGRES__WRITE_URL=$write_url \
    setsid "$1" index --preset wallet >"$log" 2>&1 &
  pids=("$!")
  setsid "$1" serve --readers-only --preset light-wallet >"$work/$engine-$2-readers.log" 2>&1 &
  pids+=("$!")
}

status() { "$1" migrate status --json; }
step_rows() { status "$new" | jq -r '.journal.progress.completed_units // 0'; }
step_is_partway() { (($(step_rows) > 0)); }

# Runs the binary $1 and requires that it refuses the store, reporting $3,
# and never serves it.
refuses_to_serve() {
  start_zinder "$1" "$2"
  local deadline=$((SECONDS + 10))
  while ((SECONDS < deadline)); do
    if ready >/dev/null || lwd GetLatestBlock '{}' >/dev/null 2>&1; then
      fail "$2 served the store"
    fi
    sleep 0.5
  done
  stop_zinder KILL
  # A PostgreSQL reader waits for an unfinished step without logging it.
  grep -q "$3" "$work/$engine-$2.log" || fail "$2 did not report $3"
}

sql() { psql -X -q -A -t -v ON_ERROR_STOP=1 "$owner_url" -c "$1"; }

stored_rows() {
  if [[ "$engine" == postgres ]]; then
    sql "SELECT height || ' ' || h || ' ' || p FROM (SELECT height,
           (SELECT string_agg(lpad(to_hex(get_byte(block_hash, i)), 2, '0'), '' ORDER BY i DESC) FROM generate_series(0, 31) i) h,
           (SELECT string_agg(lpad(to_hex(get_byte(parent_hash, i)), 2, '0'), '' ORDER BY i DESC) FROM generate_series(0, 31) i) p
         FROM zinder_canonical.rehearsal_block_summary) r ORDER BY height"
    return
  fi
  ZINDER_REHEARSAL_STORE=$canonical ZINDER_REHEARSAL_ROWS=$work/dump.txt \
    RUSTFLAGS="--cfg zinder_migration_rehearsal" CARGO_TARGET_DIR=$PWD/target/rehearsal \
    cargo test -q -p zinder-store --lib -- --ignored --exact \
    canonical_store::rehearsal_step::tests::dump_summary_rows >"$work/dump.log" 2>&1 ||
    fail "could not read the upgraded store; see $work/dump.log"
  cat "$work/dump.txt"
}

check_rows() {
  stored_rows >"$work/$engine-rows-$1.txt"
  node_rows >"$work/$engine-node-$1.txt"
  cmp "$work/$engine-rows-$1.txt" "$work/$engine-node-$1.txt" || fail "the new rows differ from the node"
  say "every new row matches the node: $(wc -l <"$work/$engine-rows-$1.txt") rows ($1)"
}

configure() {
  data=$work/$engine-data
  rm -rf "$data"
  mkdir -p "$data"
  export ZINDER_NETWORK__NAME=zcash-regtest ZINDER_STORAGE__DATA_DIR=$data \
    ZINDER_NODE__JSON_RPC_ADDR=$node ZINDER_NODE__INDEXER_GRPC_ADDR=http://127.0.0.1:26155 \
    ZINDER_OPS__LISTEN_ADDR=127.0.0.1:26100 ZINDER_QUERY__LISTEN_ADDR=127.0.0.1:26101 \
    ZINDER_EXPLORER_QUERY__LISTEN_ADDR=127.0.0.1:26102 ZINDER_LIGHTWALLETD__LISTEN_ADDR=$compat
  if [[ "$engine" == rocksdb ]]; then
    export ZINDER_INGEST_CONTROL__LISTEN_ADDR=127.0.0.1:26103
    return
  fi
  local base=postgres://
  owner_url=${base}zinder_owner@127.0.0.1:26432/postgres
  psql -X -q -v ON_ERROR_STOP=1 "${base}postgres@127.0.0.1:26432/postgres" -c \
    "CREATE ROLE zinder_owner LOGIN; CREATE ROLE zinder_writer LOGIN; CREATE ROLE zinder_reader LOGIN;
     GRANT CREATE ON DATABASE postgres TO zinder_owner;"
  mkdir "$data/segments"
  export ZINDER_STORAGE__ENGINE=postgres ZINDER_STORAGE__POSTGRES__SSL_MODE=disable \
    ZINDER_STORAGE__SEGMENT_STORE__BACKEND=fs ZINDER_STORAGE__SEGMENT_STORE__PATH=$data/segments \
    ZINDER_STORAGE__POSTGRES__READ_URL=$owner_url
  write_url=$owner_url
}

# Hands the store from the owner that built it to roles that cannot change
# its schema.
restrict_postgres_roles() {
  stop_zinder TERM
  sql "GRANT USAGE ON SCHEMA zinder_canonical TO zinder_writer, zinder_reader;
       GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA zinder_canonical TO zinder_writer;
       REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON zinder_canonical.store_header_v1, zinder_canonical.schema_migrations_v1 FROM zinder_writer;
       GRANT SELECT ON ALL TABLES IN SCHEMA zinder_canonical TO zinder_reader;
       GRANT USAGE ON SCHEMA wallet TO zinder_writer, zinder_reader;
       GRANT SELECT ON ALL TABLES IN SCHEMA wallet TO zinder_reader;
       GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA wallet TO zinder_writer;
       REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON wallet.store_header_v1, wallet.schema_migrations_v1 FROM zinder_writer;"
  write_url=postgres://zinder_writer@127.0.0.1:26432/postgres
  export ZINDER_STORAGE__POSTGRES__READ_URL=postgres://zinder_reader@127.0.0.1:26432/postgres
  start_zinder "$old" 1-old-restricted
  await_running 90 ready || fail "the released binary did not serve with restricted roles"
  await_running 60 serves_node_tip || fail "the released binary did not reach the node's tip"
}

# The PostgreSQL wallet's projected tip and the number of its commits. A
# rebuild starts the count again.
wallet_tip() { sql "SELECT coalesce(max(source_tip_height), 0) FROM wallet.wallet_control"; }
wallet_commits() { sql "SELECT coalesce(max(writer_generation), 0) FROM wallet.wallet_control"; }
wallet_at_node_tip() { [[ $(wallet_tip) == "$(node_tip)" ]]; }

apply_postgres() { ZINDER_STORAGE__POSTGRES__MIGRATE_URL=$owner_url "$new" migrate apply; }
stored_tip() { sql "SELECT max(height) FROM zinder_canonical.block_header"; }

# Starts the upgrade, and kills it once it has copied some rows.
interrupt_upgrade() {
  if [[ "$engine" == rocksdb ]]; then
    stop_zinder TERM
    [[ $(status "$new" | jq -r .code) == MIGRATION_REQUIRED ]] || fail "the store does not ask for the upgrade"
    start_zinder "$new" 2-interrupted
    await_running 60 step_is_partway || fail "ingest did not start the upgrade"
    ! ready >/dev/null || fail "zinder was ready during the upgrade"
    stop_zinder KILL
    return
  fi
  # The released binary keeps running, as it would in a rolling deployment.
  [[ $(status "$new" | jq -r .code) == MIGRATION_REQUIRED ]] || fail "the store does not ask for the upgrade"
  ZINDER_STORAGE__POSTGRES__MIGRATE_URL=$owner_url setsid "$new" migrate apply >"$work/$engine-2-interrupted.log" 2>&1 &
  local owner_pid=$! tip
  await 60 step_is_partway || fail "the owner did not start the upgrade"
  kill -KILL -- "-$owner_pid"
  wait "$owner_pid" 2>/dev/null || true
  tip=$(stored_tip)
  rpc generate '[3]' >/dev/null
  await 30 fenced || fail "the released binary stayed ready after the owner fenced the store"
  sleep 3
  [[ $(stored_tip) == "$tip" ]] || fail "the released writer committed during the upgrade"
  say "the running released binary stopped serving, and its writer could not commit"
  stop_zinder KILL
}
# Lets the new binary finish the canonical step and start the wallet's, and
# kills it partway through the wallet's.
interrupt_wallet_upgrade() {
  start_zinder "$new" 3-wallet-interrupted
  await_running 60 wallet_step_logged 3-wallet-interrupted started || fail "the projector did not start the wallet step"
  sleep 3
  ! ready >/dev/null || fail "zinder was ready during the wallet step"
  stop_zinder KILL
  ! wallet_step_logged 3-wallet-interrupted finished || fail "the kill landed after the wallet step"
  [[ $(derived_stores) == "$derived_before" ]] || fail "the kill replaced a derived store"
  say "killed partway through the wallet step"
}
wallet_step_logged() { grep -q "wallet_schema_step_$2" "$work/$engine-$1.log"; }
# The run logged in $1 continued the wallet step from rows already copied.
wallet_step_resumed() {
  local copied
  copied=$(grep -m1 wallet_schema_step_started "$work/$engine-$1.log" | grep -o 'completed_rows=[0-9]*' | cut -d= -f2)
  ((${copied:-0} > 0)) && wallet_step_logged "$1" finished && say "the wallet step resumed after $copied rows"
}

# Finishes the canonical step, and kills the owner partway through the
# wallet's. The new binary's projector then waits and commits nothing; $1 is
# the wallet's commit count from before the upgrade.
interrupt_wallet_apply() {
  ZINDER_STORAGE__POSTGRES__MIGRATE_URL=$owner_url setsid "$new" migrate apply >"$work/$engine-3-wallet-interrupted.log" 2>&1 &
  local owner_pid=$! rows total
  await 120 wallet_step_is_partway || fail "the owner did not start the wallet step"
  kill -KILL -- "-$owner_pid"
  wait "$owner_pid" 2>/dev/null || true
  rows=$(wallet_step_rows)
  total=$(status "$new" | jq -r .wallet.journal.progress.total_units)
  ((rows > 0 && rows < total)) || fail "the kill did not land inside the wallet step: $rows of $total"
  status "$new" | jq -e '.store.schema == 2 and .wallet.code == "MIGRATION_IN_PROGRESS"' >/dev/null ||
    fail "the canonical store is not upgraded, or the wallet lost its journal"
  say "killed the wallet step after $rows of $total rows"
  start_zinder "$new" 3-new-during-wallet-step
  sleep 10
  all_running || fail "the new binary exited instead of waiting for the wallet step"
  ! curl -sf "$index_ops/readyz" >/dev/null || fail "the projector was ready during the wallet step"
  [[ $(wallet_commits) == "$1" ]] || fail "the projector committed during the wallet step"
  stop_zinder KILL
  say "the new binary waited for the wallet step, and its projector committed nothing"
}
wallet_step_rows() { status "$new" | jq -r '.wallet.journal.progress.completed_units // 0'; }
wallet_step_is_partway() { (($(wallet_step_rows) > 0)); }

# Every row the wallet step added, and every one the upgraded projector added
# after it, holds the node's block hash.
check_wallet_rows() {
  if [[ "$engine" == postgres ]]; then
    [[ $(sql "SELECT count(*) FROM (TABLE wallet.rehearsal_settled_block EXCEPT TABLE wallet.settled_block_hash) d") == 0 &&
       $(sql "SELECT count(*) FROM (TABLE wallet.settled_block_hash EXCEPT TABLE wallet.rehearsal_settled_block) d") == 0 ]] ||
      fail "the wallet's new rows differ from its own block hashes"
    sql "SELECT height || ' ' || (SELECT string_agg(lpad(to_hex(get_byte(block_hash, i)), 2, '0'), '' ORDER BY i DESC) FROM generate_series(0, 31) i)
         FROM wallet.rehearsal_settled_block WHERE height > 0 ORDER BY height" >"$work/wallet-rows.txt"
  else
    ZINDER_REHEARSAL_WALLET=$data/wallet ZINDER_REHEARSAL_WALLET_ROWS=$work/wallet-dump.txt \
      RUSTFLAGS="--cfg zinder_migration_rehearsal" CARGO_TARGET_DIR=$PWD/target/rehearsal \
      cargo test -q -p zinder-wallet-rocksdb --lib -- --ignored --exact \
      rehearsal_step::tests::dump_block_hash_copy_rows >"$work/wallet-dump.log" 2>&1 ||
      fail "the wallet's new rows differ from its own block hashes; see $work/wallet-dump.log"
    awk '$1 > 0 { hash = ""; for (i = length($2) - 1; i > 0; i -= 2) hash = hash substr($2, i, 2); print $1, hash }' \
      "$work/wallet-dump.txt" >"$work/wallet-rows.txt"
  fi
  # PostgreSQL keeps settled blocks only, so its rows stop below the tip.
  cut -d' ' -f1,2 "$work/$engine-node-final.txt" | head -n "$(wc -l <"$work/wallet-rows.txt")" >"$work/wallet-node.txt"
  if ! { [[ -s "$work/wallet-rows.txt" ]] && cmp "$work/wallet-rows.txt" "$work/wallet-node.txt"; }; then
    fail "the wallet's new rows differ from the node"
  fi
  say "every new wallet row matches the node: $(wc -l <"$work/wallet-rows.txt") rows"
}

# Both the released writer and the released reader stopped being ready.
fenced() { ! curl -sf "$ops/readyz" && ! curl -sf "$index_ops/readyz"; }

rehearse() {
  say "== $engine: build and serve with the released binary"
  configure
  if [[ "$engine" == postgres ]]; then
    ZINDER_STORAGE__POSTGRES__MIGRATE_URL=$owner_url "$old" migrate apply || fail "could not initialize the PostgreSQL schemas"
  fi
  start_zinder "$old" 1-old
  # Initial PostgreSQL catch-up replays ~1,000 live blocks through both debug
  # ingest and wallet-projector against durable PostgreSQL, which can take
  # over 120 seconds on GitHub Actions runners.
  await_running 300 ready || fail "the released binary did not become ready"
  await_running 60 serves_node_tip || fail "the released binary did not reach the node's tip"
  local commits=0
  if [[ "$engine" == postgres ]]; then
    restrict_postgres_roles
    rpc generate '[2]' >/dev/null
    await_running 60 wallet_at_node_tip || fail "the released projector did not follow the node"
    await_running 60 serves_node_tip || fail "the released reader did not follow the node"
    commits=$(wallet_commits)
  else
    canonical=$data/canonical
    [[ -f "$canonical/store-header.v1.bin" ]] || fail "missing canonical store header at $canonical"
  fi
  local tip derived_before rows total
  tip=$(served_tip)
  capture_reads "$tip" >"$work/$engine-reads-before.json"
  derived_before=$(derived_stores)

  say "== $engine: start the upgrade and kill it"
  interrupt_upgrade
  rows=$(step_rows)
  total=$(status "$new" | jq -r .journal.progress.total_units)
  ((rows > 0 && rows < total)) || fail "the kill did not land mid-step: $rows of $total"
  say "killed after $rows of $total rows"
  refuses_to_serve "$old" 3-old-during-upgrade STORE_NEWER_THAN_BINARY
  [[ $(status "$new" | jq -r .code) == MIGRATION_IN_PROGRESS ]] || fail "the store lost its journal"

  say "== $engine: finish the upgrade"
  if [[ "$engine" == postgres ]]; then
    refuses_to_serve "$new" 3-new-during-upgrade MIGRATION_IN_PROGRESS
    interrupt_wallet_apply "$commits"
    apply_postgres
  else interrupt_wallet_upgrade; fi
  start_zinder "$new" 4-new
  await_running 120 ready || fail "the new binary did not become ready"
  await_running 60 serves_node_tip || fail "the new binary did not reach the node's tip"
  status "$new" | jq -e '.outcome == "open" and .store.schema == 2 and .store.compat_floor == 2' >/dev/null ||
    fail "the store does not record schema 2"
  capture_reads "$tip" >"$work/$engine-reads-after.json"
  cmp "$work/$engine-reads-before.json" "$work/$engine-reads-after.json" || fail "a read changed"
  say "every earlier read returns the same bytes ($(wc -c <"$work/$engine-reads-after.json"))"
  [[ $(derived_stores) == "$derived_before" ]] || fail "a derived store was rebuilt"
  [[ "$engine" != rocksdb ]] || wallet_step_resumed 4-new || fail "the wallet step started again from its first row"

  say "== $engine: follow new blocks and a reorg"
  rpc generate '[20]' >/dev/null
  await_running 60 serves_node_tip || fail "the new binary did not follow new blocks"
  rpc invalidateblock "[$(rpc getblockhash "[$(($(node_tip) - 2))]")]" >/dev/null
  rpc generate '[6]' >/dev/null
  await_running 60 serves_node_tip || fail "the new binary did not follow the reorg"
  if [[ "$engine" == postgres ]]; then
    await_running 60 wallet_at_node_tip || fail "the new projector did not follow the reorg"
    (($(wallet_commits) > commits && commits > 0)) || fail "the wallet was rebuilt"
    [[ $(sql "SELECT identity, schema_version FROM wallet.store_header_v1") == "wallet|2" ]] || fail "the wallet header does not record schema 2"
    say "the upgraded wallet followed the upgraded store without a rebuild"
  fi
  stop_zinder TERM
  check_rows final
  check_wallet_rows

  say "== $engine: the released binary refuses the upgraded store"
  [[ $(status "$old" | jq -r .code) == STORE_NEWER_THAN_BINARY ]] || fail "the released binary accepts schema 2"
  refuses_to_serve "$old" 5-old-after-upgrade STORE_NEWER_THAN_BINARY
  say "PASSED: $engine"
}

# Upgrades a RocksDB store while a reader process of the released binary serves
# it, as in a split deployment where the writer restarts first.
upgrade_under_a_running_reader() {
  say "== rocksdb: upgrade the store under a running released reader"
  configure
  export ZINDER_INGEST_CONTROL__ADDR=http://127.0.0.1:26103 \
    ZINDER_INGEST_CONTROL__BEARER_TOKEN=rehearsal-control-token-for-loopback-only
  start_index "$old" 6-old-index
  local writer=$! tip partway=0
  setsid "$old" serve --readers-only --preset explorer >"$work/rocksdb-6-old-reader.log" 2>&1 &
  pids=("$writer" "$!")
  await_running 120 both_ready || fail "the released writer and reader did not become ready"
  await_running 60 serves_node_tip || fail "the released reader did not reach the node's tip"
  tip=$(served_tip)
  capture_reads "$tip" >"$work/rocksdb-reads-before.json"

  kill -TERM -- "-$writer"
  wait "$writer" 2>/dev/null || true
  start_index "$new" 6-new-index
  pids[0]=$!
  canonical=$data/canonical
  # Check reads while the canonical step is still in progress; once the new
  # writer finishes canonical schema 2 and opens ingest-control, the released
  # reader legitimately honors its post-reopen `canonical_tip_unconfirmed` gate.
  until [[ $(status "$new" | jq -r '.store.schema // 0') == 2 ]]; do
    all_running || fail "a process exited during the upgrade"
    if capture_reads "$tip" >"$work/rocksdb-reads-during.json"; then
      cmp "$work/rocksdb-reads-before.json" "$work/rocksdb-reads-during.json" || fail "a read changed during the upgrade"
      ! step_is_partway || partway=$((partway + 1))
    elif [[ $(status "$new" | jq -r '.store.schema // 0') != 2 ]]; then
      fail "the released reader refused a read during the upgrade"
    fi
  done
  ((partway > 0)) || fail "no read landed while the step was partway"
  say "the running reader returned the same bytes during the upgrade ($partway reads partway)"
  await_running 120 curl -sf "$index_ops/readyz" || fail "the upgraded writer did not become ready"

  rpc generate '[3]' >/dev/null
  await 30 reader_unready || fail "the released reader stayed ready behind the upgraded store"
  ! lwd GetLatestBlock '{}' >/dev/null 2>&1 || fail "the unready reader still answers"
  say "the released reader stopped serving once the store moved on"
  stop_zinder TERM
  say "PASSED: rocksdb under a running reader"
}
start_index() {
  ZINDER_OPS__LISTEN_ADDR=127.0.0.1:26105 setsid "$1" index --preset explorer >"$work/rocksdb-$2.log" 2>&1 &
}
both_ready() { curl -sf "$ops/readyz" && curl -sf "$index_ops/readyz"; }
reader_unready() { ! curl -sf "$ops/readyz"; }

# Identifies the wallet and view databases. A rebuild creates a new database
# with a new identity, and a step in place keeps the one it has.
derived_stores() {
  local header
  find "$data" -name store-header.v1.bin -not -path "$data/canonical/store-header.v1.bin" | sort |
    while read -r header; do
      printf '%s %s\n' "$(dirname "$header")" "$(cat "$(dirname "$header")/IDENTITY")"
    done
}

if [[ -z "${REHEARSAL_SKIP_BUILD:-}" ]]; then
  say "building the released and the rehearsal binaries"
  mkdir -p "$work"
  cargo build -q -p zinder
  cp target/debug/zinder "$old"
  RUSTFLAGS="--cfg zinder_migration_rehearsal" CARGO_TARGET_DIR=$PWD/target/rehearsal \
    cargo build -q -p zinder
  cp target/rehearsal/debug/zinder "$new"
fi

docker run -d --name "$zebra" -p 127.0.0.1:26232:39232 -p 127.0.0.1:26155:8155 \
  -v "$PWD/deploy/zebra/regtest.toml:/etc/zebrad/zebrad.toml:ro" \
  -e CONFIG_FILE_PATH=/etc/zebrad/zebrad.toml \
  -e ZEBRA_RPC__LISTEN_ADDR=0.0.0.0:39232 -e ZEBRA_RPC__INDEXER_LISTEN_ADDR=0.0.0.0:8155 \
  -e ZEBRA_RPC__ENABLE_COOKIE_AUTH=false -e ZEBRA_MINING__MINER_ADDRESS="$miner" \
  docker.io/zfnd/zebra:8.0.1@sha256:1b8419d93d1457eb21696d58d615ac1113ecab26c10208ce1768530408b609ad >/dev/null
docker run -d --name "$postgres" -p 127.0.0.1:26432:5432 \
  -e POSTGRES_HOST_AUTH_METHOD=trust \
  "${REHEARSAL_POSTGRES_IMAGE:-postgres:17.6-alpine@sha256:ef257d85f76e48da1c64832459b59fcaba1a4dac97bf5d7450c77753542eee94}" >/dev/null
await 60 psql -X -q -v ON_ERROR_STOP=1 postgres://postgres@127.0.0.1:26432/postgres -c 'SELECT 1' ||
  fail "postgres did not accept connections"
scripts/mine-live-regtest.sh "$node" 1500

for engine in "${engines[@]}"; do
  # A subshell keeps one engine's settings out of the next run.
  (trap 'stop_zinder KILL' EXIT; rehearse)
  [[ "$engine" != rocksdb ]] || (trap 'stop_zinder KILL' EXIT; upgrade_under_a_running_reader)
done
say "the schema migration rehearsal passed: ${engines[*]}"
