#!/usr/bin/env bash
set -euo pipefail

repository_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
verify_script="$repository_root/scripts/verify-nu8-regtest.sh"
fixture_root="$(mktemp -d "${TMPDIR:-/tmp}/zinder-verify-nu8.XXXXXX")"
trap 'rm -rf -- "$fixture_root"' EXIT

fail() {
  echo >&2 "verify-nu8-regtest test failed: $*"
  exit 1
}

linux_ephemeral_port_start=32768
port_count=14

documented_base=$(
  "$verify_script" --help | grep -A1 'VERIFY_NU8_PORT_BASE' | grep -o 'default: [0-9]*' | grep -o '[0-9]*$'
) || fail "--help does not document the VERIFY_NU8_PORT_BASE default"
script_base=$(sed -n 's/^port_base="${VERIFY_NU8_PORT_BASE:-\([0-9]*\)}"$/\1/p' "$verify_script")
[[ -n "$script_base" ]] || fail "the script no longer sets a numeric port_base default"
[[ "$documented_base" == "$script_base" ]] \
  || fail "--help documents port base $documented_base, the script uses $script_base"
((script_base >= 1024 && script_base + port_count <= linux_ephemeral_port_start)) \
  || fail "default ports $script_base to $((script_base + port_count - 1)) overlap Linux's ephemeral range"

extract_function() {
  local body
  body=$(sed -n -e "/^$1() {.*}\$/p" -e "/^$1() {\$/,/^}\$/p" "$verify_script")
  [[ -n "$body" ]] || fail "verify-nu8-regtest.sh no longer defines $1"
  printf '%s\n' "$body"
}
functions="$(extract_function stop_process)
$(extract_function cleanup)
$(extract_function postgres_did_not_start)
$(extract_function start_postgres_composition)"

# Runs start_postgres_composition against a Docker stub that keeps its
# containers in a file, then exits through the script's cleanup trap. MODE
# `run-fails` makes `docker run` leave a created container and fail.
start_and_exit() {
  local mode=$1
  (
    containers="$fixture_root/containers-$mode"
    : >"$containers"
    work="$fixture_root/work-$mode"
    mkdir -p "$work"
    postgres_wanted=1
    postgres_image=postgres:17.6-alpine
    postgres_port=31410
    pg_writer_ops_port=31411
    pg_compat_port=31412
    pg_reader_ops_port=31413
    zinder_bin=true
    zinder_pid="" pg_writer_pid="" pg_reader_pid="" pg_container="" postgres_active="" postgres_problem=""
    invalidated=()
    docker() {
      case "$1" in
        run)
          echo "$4" >>"$containers"
          [[ "$mode" != run-fails ]] || { echo >&2 "pull access denied for $postgres_image"; return 125; }
          ;;
        container) grep -qx "$3" "$containers" ;;
        rm) sed -i "/^$3\$/d" "$containers" ;;
        exec) return 0 ;;
        *) return 1 ;;
      esac
    }
    rpc() { return 1; }
    mismatch() { printf '%s %s\n' "$1" "$2" >>"$fixture_root/mismatches-$mode"; }
    eval "$functions"
    trap cleanup EXIT
    start_postgres_composition
    printf '%s' "$postgres_problem" >"$fixture_root/problem-$mode"
  )
}

for mode in run-fails runs; do
  start_and_exit "$mode" >/dev/null 2>&1 || fail "$mode: the composition start exited with status $?"
  [[ ! -s "$fixture_root/containers-$mode" ]] \
    || fail "$mode: container left behind: $(cat "$fixture_root/containers-$mode")"
done
grep -q 'docker run postgres:17.6-alpine failed: pull access denied' "$fixture_root/problem-run-fails" \
  || fail "a failed docker run did not report its error: $(cat "$fixture_root/problem-run-fails")"
[[ ! -s "$fixture_root/problem-runs" ]] \
  || fail "a successful start reported a problem: $(cat "$fixture_root/problem-runs")"
grep -q '^E5 the PostgreSQL light-wallet composition did not start: docker run' "$fixture_root/mismatches-run-fails" \
  || fail "a requested PostgreSQL composition that did not start did not fail E5"
[[ ! -s "$fixture_root/mismatches-runs" ]] \
  || fail "a successful start recorded a mismatch: $(cat "$fixture_root/mismatches-runs")"

# Zinder refuses unknown ZINDER_ variables, and every child inherits the
# script's environment, so the script reads only the node settings it shares
# with them.
if grep -n '${ZINDER_' "$verify_script" | grep -v '${ZINDER_NODE__'; then
  fail "the script reads a ZINDER_ variable of its own, which its Zinder children refuse"
fi

# Cleanup reconsiders the invalidated blocks, newest first, before it stops
# any process, so a process that cannot be signalled leaves none invalidated.
# The script runs with errexit, which a command on the left of || would turn
# off, so the subshell runs on its own.
cleanup_order=$(
  set +e
  (
    set -e
    invalidated=(a b c)
    zinder_pid=12345 pg_reader_pid="" pg_writer_pid="" pg_container=""
    kill() { [[ "$1" == -0 ]]; }
    sleep() { :; }
    rpc() { jq -r '.[0]' <<<"$2" >>"$fixture_root/reconsidered"; }
    eval "$(extract_function stop_process)"
    eval "$(extract_function cleanup)"
    trap cleanup EXIT
    exit 3
  ) 2>/dev/null
  echo "status $?"
  paste -sd' ' "$fixture_root/reconsidered" 2>/dev/null || true
)
[[ "$cleanup_order" == "status 3
c b a" ]] || fail "cleanup did not reconsider every block, newest first, before stopping processes: $cleanup_order"

# A block whose invalidation gets no answer may still be invalidated, so it is
# recorded for cleanup before the request.
recorded=$(
  set +e
  (
    set -e
    invalidated=()
    rpc() { return 1; }
    eval "$(extract_function invalidate)"
    trap 'echo "${invalidated[*]}"' EXIT
    invalidate h1
  )
  true
)
[[ "$recorded" == h1 ]] || fail "a block whose invalidation failed was not recorded for cleanup: $recorded"

# Zinder counts as ready only when the supervisor's /readyz reports itself
# ready, every required role is ready, and no role holds for an upgrade.
readiness() {
  (
    ops_port=1 zinder_pid=12345 answer=$1
    kill() { return 0; }
    curl() { printf '%s' "$answer"; }
    eval "$(extract_function readiness_problem)"
    readiness_problem
  )
}
role='{"role":"query","state":"ready","ready":true,"required":true}'
[[ -z "$(readiness "{\"status\":\"ready\",\"phase\":\"ready\",\"roles\":[$role]}")" ]] \
  || fail "a ready supervisor reported a readiness problem"
[[ "$(readiness '{"status":"not_ready","phase":"waiting_for_serving_listeners","roles":[]}')" \
  == "readiness: not_ready in waiting_for_serving_listeners; " ]] \
  || fail "a supervisor that is not ready passed readiness"
[[ -n "$(readiness "{\"status\":\"ready\",\"phase\":\"ready\",\"roles\":[${role%\}},\"cause\":\"upgrade_not_decodable\"}]}")" ]] \
  || fail "a role holding for an upgrade passed readiness"
[[ "$(readiness 'not json')" == "an unreadable /readyz answer: not json" ]] \
  || fail "an unreadable /readyz answer passed readiness"

# A request longer than one command-line argument may hold reaches the node.
stub_bin="$fixture_root/bin"
mkdir -p "$stub_bin"
cat >"$stub_bin/curl" <<'STUB'
#!/usr/bin/env bash
jq -c '{result: (.params[0] | length)}'
STUB
chmod +x "$stub_bin/curl"
long_parameter=$(printf '%*s' 200000 '' | tr ' ' 'a')
sent=$(
  PATH="$stub_bin:$PATH"
  rpc_addr=http://127.0.0.1:1/
  curl_auth=()
  eval "$(extract_function rpc)"
  rpc sendrawtransaction "[\"$long_parameter\"]" 2>/dev/null
) || true
[[ "$sent" == 200000 ]] || fail "rpc did not send a 200,000-character parameter (sent: ${sent:-nothing})"

# A gRPC request longer than one command-line argument may hold, such as a
# full batch of outpoints, reaches grpcurl on standard input.
cat >"$stub_bin/grpcurl" <<'STUB'
#!/usr/bin/env bash
[[ " $* " == *" -d @ "* ]] || exit 1
jq -c '.outpoints | length'
STUB
chmod +x "$stub_bin/grpcurl"
long_body=$(jq -nc '{outpoints: [range(0; 2000) | {transaction_id: ("0" * 64), output_index: .}]}')
sent=$(
  PATH="$stub_bin:$PATH"
  eval "$(extract_function grpc)"
  grpc 1 "$fixture_root" wallet.proto zinder.v1.wallet.WalletQuery/TransparentOutpointSpendStatus "$long_body" \
    2>/dev/null
) || true
[[ "$sent" == 2000 ]] || fail "grpc did not send a ${#long_body}-character body (sent: ${sent:-nothing})"

# Every post-quantum output the node chain has must appear in the Explorer
# answer; one the answer omits is a mismatch.
eval "$(extract_function post_quantum_detail_mismatches)"
expected="$fixture_root/expected.json"
echo '[{"key":"t:0","txid":"t","status":"unspent"},{"key":"t:1","txid":"t","status":"unspent"}]' >"$expected"
details="$fixture_root/details.jsonl"
echo '{"txid":"t","detail":{"postQuantumOutputs":[{"outputIndex":0},{"outputIndex":1}]}}' >"$details"
[[ -z "$(post_quantum_detail_mismatches "$expected" "$details")" ]] \
  || fail "matching post-quantum outputs reported a mismatch"
echo '{"txid":"t","detail":{"postQuantumOutputs":[{"outputIndex":0}]}}' >"$details"
grep -q '^t:1: ' <<<"$(post_quantum_detail_mismatches "$expected" "$details")" \
  || fail "an omitted post-quantum output was not reported"

# E12 expects every mempool capability without the node indexer, because
# ingest advertises its mempool names for either mempool source and
# WalletQuery advertises its own when ingest control does.
eval "$(extract_function check_capabilities)"
capability_mismatches() {
  local wallet_names=$1 ingest_names=$2
  (
    unset ZINDER_NODE__INDEXER_GRPC_ADDR
    work="$fixture_root/capabilities"
    mkdir -p "$work"
    server_info() { jq -nc --argjson names "$1" '{capabilities: $names, contractRevision: 18}'; }
    wallet() { jq -nc --argjson common "$(server_info "$wallet_names")" '{info: {common: $common}}'; }
    explorer() {
      jq -nc --argjson common "$(server_info '["explorer.search_v2",
        "explorer.transparent_address.activity_v3", "explorer.transparent_address.deltas_v2",
        "explorer.transaction.detail_v5"]')" '{info: {common: $common}}'
    }
    ingest_control() { jq -nc --argjson info "$(server_info "$ingest_names")" '{serverInfo: $info}'; }
    tally() { printf '%s' "$3"; }
    note() { :; }
    check_capabilities
  )
}
wallet_reads='["wallet.read.transaction_by_id_v3", "wallet.read.transparent_outpoint_spend_status_v2"]'
wallet_all='["wallet.read.transaction_by_id_v3", "wallet.read.transparent_outpoint_spend_status_v2",
  "wallet.snapshot.mempool_v4", "wallet.events.mempool_v3"]'
ingest_all='["ingest.control.mempool_snapshot_v4", "ingest.control.mempool_transaction_v3",
  "ingest.control.mempool_events_v3"]'
mismatches=$(capability_mismatches "$wallet_all" "$ingest_all")
[[ -z "$mismatches" ]] || fail "E12 reported a complete capability set: $mismatches"
mismatches=$(capability_mismatches "$wallet_reads" '[]')
grep -q '^WalletQuery does not advertise .*"wallet.events.mempool_v3"' <<<"$mismatches" \
  || fail "E12 accepted a WalletQuery without mempool capabilities: $mismatches"
grep -q '^IngestControl does not advertise .*"ingest.control.mempool_snapshot_v4"' <<<"$mismatches" \
  || fail "E12 accepted an IngestControl without mempool capabilities: $mismatches"

# A failed read is a failure, never an empty answer. A node that does not
# answer fails rpc, even inside a command substitution, where errexit is off.
cat >"$stub_bin/curl" <<'STUB'
#!/usr/bin/env bash
cat >/dev/null
echo >&2 "curl: (7) Failed to connect"
exit 7
STUB
if (
  PATH="$stub_bin:$PATH"
  rpc_addr=http://127.0.0.1:1/
  curl_auth=()
  eval "$(extract_function rpc)"
  # shellcheck disable=SC2034 # only the assignment's status matters
  answer=$(rpc getblockcount)
) 2>/dev/null; then
  fail "rpc reported success when the node did not answer"
fi

# An empty scriptPubKey reaches base64_map as "raw" with an empty payload,
# which converts to an empty string beside the other conversions.
base64_map_program=$(sed -n "/^base64_map_program='\$/,/^'\$/p" "$verify_script")
[[ -n "$base64_map_program" ]] || fail "verify-nu8-regtest.sh no longer defines base64_map_program"
converted=$(
  eval "$base64_map_program"
  eval "$(extract_function base64_map)"
  printf 'raw \nraw 00ff\nrev 0102\n' | base64_map
) || fail "base64_map failed on an empty raw payload"
jq -e '. == {"raw:": "", "raw:00ff": "AP8=", "rev:0102": "AgE="}' <<<"$converted" >/dev/null \
  || fail "base64_map converted an empty raw payload to: $converted"

# A node chain read that fails is not a chain without version 7 blocks.
if (
  work="$fixture_root/e8"
  mkdir -p "$work"
  activation=1
  rpc() { return 1; }
  eval "$(extract_function block_hash_at)"
  eval "$(extract_function base64_map)"
  eval "$(extract_function snapshot_node_chain)"
  eval "$(extract_function e8_replacement_height)"
  e8_replacement_height 3 >/dev/null
) 2>/dev/null; then
  fail "e8_replacement_height succeeded when the node chain read failed"
fi

# A transfer from a script input into a post-quantum output carries its
# script input in a mined compact block, but GetMempoolTx serves no part of it.
transfer_parts=$(
  work="$fixture_root/transfer-parts"
  mkdir -p "$work"
  rpc() {
    case "$1 $2" in
      'getblockhash [5]') echo '"00"' ;;
      'getblock ["00",0]') echo '"0a0b"' ;;
      'getblock ["00",2]')
        echo '{"height": 5, "hash": "00", "tx": [{"txid": "01", "version": 7, "hex": "aa",
          "vin": [{"txid": "02", "vout": 0}], "vout": [],
          "pqvout": [{"n": 0, "valueZat": 5, "format": 1, "scheme": 1, "commitment": "cc"}]}]}' ;;
      *) return 1 ;;
    esac
  }
  eval "$base64_map_program"
  eval "$(extract_function block_hash_at)"
  eval "$(extract_function base64_map)"
  eval "$(extract_function snapshot_node_chain)"
  snapshot_node_chain "$work/chain.jsonl" 5 5 && jq -c '.txs[0] | {compact, mempool_compact}' "$work/chain.jsonl"
)
[[ "$transfer_parts" == '{"compact":1,"mempool_compact":0}' ]] \
  || fail "a transfer from a script input into a post-quantum output counts its parts as $transfer_parts"

# E8 replaces blocks down to the newest one holding a version 7 transaction
# that GetMempoolTx serves, which a transfer from only script inputs into
# post-quantum outputs is not.
e8_height=$(
  work="$fixture_root/e8-mempool-compact"
  mkdir -p "$work"
  activation=1
  printf '%s\n' \
    '{"height":5,"txs":[{"txid":"c5"},{"txid":"a","version":7,"vin":[{"txid":"x","vout":0}],"pqvin":[],"compact":2,"mempool_compact":1}]}' \
    '{"height":6,"txs":[{"txid":"c6"},{"txid":"u","version":7,"vin":[{"txid":"y","vout":0}],"pqvin":[],"compact":1,"mempool_compact":0}]}' \
    >"$work/chain.jsonl"
  snapshot_node_chain() { cp "$work/chain.jsonl" "$1"; }
  eval "$(extract_function e8_replacement_height)"
  e8_replacement_height 6
)
[[ "$e8_height" == 5 ]] \
  || fail "E8 did not replace down to a version 7 transaction that GetMempoolTx serves: $e8_height"

# The mempool surfaces count as empty only when every listing answers; a
# CompactTxStreamer.GetMempoolTx that fails without output is not an empty
# mempool.
mempool_absent_with_failing_lightwalletd() {
  (
    timeout_secs=1
    work="$fixture_root/mempool-absent"
    mkdir -p "$work"
    all_pools='["TRANSPARENT"]'
    wallet() { echo '{"entries": []}'; }
    explorer() { echo '{"entries": []}'; }
    lightwalletd() { return 1; }
    eval "$(extract_function pages)"
    eval "$(extract_function read_mempool_surfaces)"
    eval "$(extract_function mempool_listing)"
    eval "$(extract_function wait_for_mempool)"
    echo '{"txid": "t", "txid_b64": "dA=="}' >"$fixture_root/pending.jsonl"
    wait_for_mempool absent "$fixture_root/pending.jsonl"
  ) 2>/dev/null
}
if mempool_absent_with_failing_lightwalletd; then
  fail "wait_for_mempool counted a failed GetMempoolTx as an empty mempool"
fi

# A pending version 7 transaction counts as listed only once every surface
# that E8 compares lists it, so a surface that lags behind
# WalletQuery.MempoolSnapshot is read again rather than failing E8.
mempool_present_reads=$(
  timeout_secs=30
  work="$fixture_root/mempool-present"
  mkdir -p "$work"
  all_pools='["TRANSPARENT"]'
  sleep() { :; }
  reads() { echo x >>"$work/$1-reads"; wc -l <"$work/$1-reads"; }
  wallet() { echo '{"entries": [{"transactionId": "t"}, {"transactionId": "s"}]}'; }
  explorer() {
    if (( $(reads activity) >= 3 )); then echo '{"entries": [{"transactionId": "t"}]}'; else echo '{"entries": []}'; fi
  }
  lightwalletd() { (( $(reads lightwalletd) < 2 )) || echo '{"txid": "dA=="}'; }
  eval "$(extract_function pages)"
  eval "$(extract_function read_mempool_surfaces)"
  eval "$(extract_function mempool_listing)"
  eval "$(extract_function wait_for_mempool)"
  printf '%s\n' '{"txid": "t", "txid_b64": "dA==", "version": 7, "compact": 1, "mempool_compact": 1}' \
    '{"txid": "s", "txid_b64": "cw==", "version": 4, "compact": 1, "mempool_compact": 1}' >"$work/pending.jsonl"
  wait_for_mempool present "$work/pending.jsonl" 2>/dev/null || echo "wait failed"
  wc -l <"$work/activity-reads"
)
[[ "$mempool_present_reads" == 3 ]] \
  || fail "wait_for_mempool present did not wait for every compared mempool surface: $mempool_present_reads"

# A pending version 7 transfer from a script input into post-quantum outputs
# has compact parts in a mined block, its script input, but none that
# CompactTxStreamer.GetMempoolTx serves, so neither the wait nor E8 expects
# GetMempoolTx to list it.
pending_input_only=$(
  timeout_secs=2
  work="$fixture_root/pending-input-only"
  mkdir -p "$work"
  all_pools='["TRANSPARENT"]'
  sleep() { :; }
  echo '{"txid":"u","txid_b64":"dQ==","hex_b64":"aGV4","version":7,"index":1,"vin":[{"txid":"p","vout":0}],
    "vout":[],"pqvin":[],"pqvout":[{"n":0}],"fee_delta":-1000,"compact":1,"mempool_compact":0}' \
    | jq -c . >"$work/resubmitted.jsonl"
  echo '{"u": {"fee": 0.00001}}' >"$work/node-mempool.json"
  wallet() { echo '{"entries": [{"transactionId": "u", "rawTransactionBytes": "aGV4", "compactTransactionData": {"feeZat": "1000"}}]}'; }
  explorer() {
    echo '{"entries": [{"transactionId": "u", "version": {"kind": "TRANSACTION_VERSION_KIND_V7"}, "paidFeeZat": "1000"}]}'
  }
  lightwalletd() { :; }
  read_transactions() {
    cat >/dev/null
    echo '{"u": {"native": {"location": {"inMempool": {"compactTransactionData": {"feeZat": "1000"}}}},
      "detail": {"location": {"inMempool": {}}, "paidFeeZat": "1000"}}}' >"$1"
  }
  tally() { [[ "$1" != E8 ]] || printf '%s %s\n%s' "$1" "$2" "$3"; }
  note() { :; }
  eval "$(sed -n "/^fee_definitions='\$/,/^'\$/p" "$verify_script")"
  eval "$(extract_function pages)"
  eval "$(extract_function read_mempool_surfaces)"
  eval "$(extract_function mempool_listing)"
  eval "$(extract_function wait_for_mempool)"
  eval "$(extract_function check_mempool_surfaces)"
  wait_for_mempool present "$work/resubmitted.jsonl" 2>/dev/null || echo "wait failed"
  check_mempool_surfaces "$work/node-mempool.json"
)
[[ "$pending_input_only" == "E8 5" ]] \
  || fail "a pending transfer with only script inputs was expected from GetMempoolTx: $pending_input_only"

# A chain longer than the 1,000 blocks one WalletQuery range request may cover
# is read in bounded requests, so every block is compared.
long_chain_tally=$(
  work="$fixture_root/long-chain"
  mkdir -p "$work"
  for ((height = 0; height <= 1001; height++)); do
    printf '{"height":%d,"hash":"h%d","raw_b64":"r%d","txs":[{"txid":"t%d"}]}\n' \
      "$height" "$height" "$height" "$height"
  done >"$work/chain.jsonl"
  wallet() {
    [[ "$2" =~ \"start_height\":([0-9]+),\"end_height\":([0-9]+) ]] || return 1
    local start=${BASH_REMATCH[1]} end=${BASH_REMATCH[2]} height
    ((end - start < 1000)) || { echo >&2 "BLOCK_RANGE_TOO_LARGE"; return 1; }
    for ((height = start; height <= end; height++)); do
      printf '{"fullBlock":{"height":%d,"blockHash":"h%d","parentBlockHash":"h%d","payloadBytes":"r%d"}}\n' \
        "$height" "$height" "$((height - 1))" "$height"
    done
  }
  explorer() {
    local height=${2//[^0-9]/}
    printf '{"summary":{"blockHash":"h%s"},"transactionIds":["t%s"]}\n' "$height" "$height"
  }
  tally() { printf '%s %s\n%s' "$1" "$2" "$3"; }
  eval "$(extract_function in_batches)"
  eval "$(extract_function wallet_range)"
  eval "$(extract_function wallet_block_range)"
  eval "$(extract_function compare_chain)"
  compare_chain E2 "$work/chain.jsonl"
)
[[ "$long_chain_tally" == "E2 2002" ]] \
  || fail "compare_chain did not read a 1,001-block chain in bounded requests: $(head -3 <<<"$long_chain_tally")"

# More post-quantum outpoints than the 1,024 one
# WalletQuery.TransparentOutpointSpendStatus request may name are read in
# bounded requests, each read again until it answers at the node tip, and
# compared in order. The outpoint list is also longer than one command-line
# argument may hold.
many_outpoints=$(
  work="$fixture_root/many-outpoints"
  mkdir -p "$work"
  timeout_secs=5
  : >"$work/requests"
  jq -n '[range(0; 1025) as $n | ($n | tostring | ("0" * (64 - length)) + .) as $t
    | {txid: $t, n: $n, key: "\($t):\($n)", status: "spent",
       spender: {txid: ("s" + $t[1:]), input: ($n % 7), height: (100 + $n), hash: ("h" + $t[1:])}}]' \
    >"$work/expected.json"
  node_tip() { echo "2000 tip"; }
  sleep() { :; }
  # The first read of each batch answers at an older tip with the wrong
  # statuses, so a batch compared without waiting for the tip mismatches.
  wallet() {
    local first stale=false
    first=$(jq '.outpoints[0].output_index' <<<"$2")
    jq '.outpoints | length' <<<"$2" >>"$work/requests"
    (($(jq '.outpoints | length' <<<"$2") <= 1024)) || { echo >&2 "TOO_MANY_OUTPOINTS"; return 1; }
    if [[ ! -e "$work/seen-$first" ]]; then
      : >"$work/seen-$first"
      stale=true
    fi
    jq -c --argjson stale "$stale" '{chainView: {chainEpoch: {visibleTip: (if $stale then {height: 1999, hash: "old"}
        else {height: 2000, hash: "tip"} end)}},
      entries: [.outpoints[] | .transaction_id as $t | .output_index as $n
        | if $stale then {unspent: {}} else {spentBy: {spendingTransactionId: ("s" + $t[1:]), inputIndex: ($n % 7),
            block: {height: (100 + $n), blockHash: ("h" + $t[1:])}, postQuantumInput: true}} end]}' <<<"$2"
  }
  eval "$(extract_function in_batches)"
  eval "$(extract_function outpoint_spend_statuses)"
  eval "$(extract_function outpoint_spend_status_batch)"
  eval "$(extract_function spend_status_mismatches)"
  outpoint_spend_statuses "$work/expected.json" >"$work/answers.json"
  printf '%s entries in %s\n' "$(jq length "$work/answers.json")" "$(paste -sd' ' "$work/requests")"
  spend_status_mismatches "$work/expected.json" "$work/answers.json" >"$work/mismatches" \
    || echo "the comparison failed"
  head -3 "$work/mismatches"
) || true
[[ "$many_outpoints" == "1025 entries in 1024 1024 1 1" ]] \
  || fail "1,025 outpoints were not read in fresh bounded requests and compared in order: $many_outpoints"

# An answer that never reaches the node tip is reported for every outpoint
# and every Explorer transaction detail, even when its statuses would match
# the node's.
stale_answers=$(
  work="$fixture_root/stale-answers"
  mkdir -p "$work"
  timeout_secs=0
  echo '[{"txid":"t","n":0,"key":"t:0","status":"unspent"},{"txid":"t","n":1,"key":"t:1","status":"unspent"}]' \
    >"$work/expected.json"
  node_tip() { echo "2000 tip"; }
  wallet() {
    jq -c '{chainView: {chainEpoch: {visibleTip: {height: 1999, hash: "old"}}}, entries: [.outpoints[] | {unspent: {}}]}' \
      <<<"$2"
  }
  explorer() {
    local tip='{"height": 2000, "hash": "tip"}' unavailable='[]'
    case "$2" in
      *'"t"'*) tip='{"height": 1999, "hash": "old"}' ;;
      *'"u"'*) unavailable='[{"fieldPath": "post_quantum_outputs.spent_by"}]' ;;
    esac
    jq -nc --argjson tip "$tip" --argjson u "$unavailable" \
      '{freshness: {chainView: {chainEpoch: {visibleTip: $tip}}, unavailable: $u},
        postQuantumOutputs: [{outputIndex: 0}, {outputIndex: 1}]}'
  }
  eval "$(extract_function in_batches)"
  eval "$(extract_function outpoint_spend_statuses)"
  eval "$(extract_function outpoint_spend_status_batch)"
  eval "$(extract_function spend_status_mismatches)"
  eval "$(extract_function post_quantum_detail)"
  eval "$(extract_function post_quantum_detail_mismatches)"
  outpoint_spend_statuses "$work/expected.json" >"$work/answers.json"
  spend_status_mismatches "$work/expected.json" "$work/answers.json" | grep -c notAtNodeTip || true
  jq -c '[("f", "u") as $t | .[] | .txid = $t | .key = "\($t):\(.n)"] + .' \
    "$work/expected.json" >"$work/details-expected.json"
  for txid in f t u; do post_quantum_detail "$txid"; done >"$work/details.jsonl"
  post_quantum_detail_mismatches "$work/details-expected.json" "$work/details.jsonl"
) || true
[[ "$stale_answers" == "2
t: ExplorerQuery.TransactionDetail answered at {\"height\":1999,\"hash\":\"old\"}, not at the node tip after 0s
u: ExplorerQuery.TransactionDetail reported spent_by unavailable after 0s" ]] \
  || fail "answers that never reached the node tip were not each reported: $stale_answers"

# A mempool larger than one WalletQuery.MempoolSnapshot page (1,024 entries)
# or one ExplorerQuery.MempoolActivity page (256) is read page by page.
mempool_pages=$(
  work="$fixture_root/mempool-pages"
  mkdir -p "$work"
  all_pools='["TRANSPARENT"]'
  # LIMIT BODY answers one page of a 1,300-transaction mempool.
  mempool_page() {
    local max from
    max=$(jq .max_entries <<<"$2")
    ((max <= $1)) || { echo >&2 "PAGE_TOO_LARGE"; return 1; }
    from=$(jq -r '.from_cursor // "0"' <<<"$2")
    jq -nc --argjson f "$from" --argjson m "$max" '([$f + $m, 1300] | min) as $end
      | {entries: [range($f; $end) | {transactionId: "t\(.)"}], nextCursor: (if $end < 1300 then "\($end)" else "" end)}'
  }
  wallet() { mempool_page 1024 "$2"; }
  explorer() { mempool_page 256 "$2"; }
  lightwalletd() { echo '{"txid": "dA=="}'; }
  eval "$(extract_function pages)"
  eval "$(extract_function read_mempool_surfaces)"
  read_mempool_surfaces "$work/mempool"
  jq -r '.entries | "\(length) \(map(.transactionId) | unique | length)"' "$work/mempool-snapshot.json" \
    "$work/mempool-activity.json" | paste -sd' '
)
[[ "$mempool_pages" == "1300 1300 1300 1300" ]] \
  || fail "a 1,300-transaction mempool was not read page by page: $mempool_pages"

# An address with more unspent outputs than one unary
# CompactTxStreamer.GetAddressUtxos answer holds is read page by page, each
# page starting at the height after the last one the previous page held.
utxo_pages=$(
  # Three outputs at each height from 1 to 5; a page holds at most four
  # outputs and only whole heights, as Zinder's unary answer does.
  lightwalletd_at() {
    local start max
    start=$(jq -r '.startHeight // 0 | tonumber' <<<"$3")
    max=$(jq .maxEntries <<<"$3")
    ((max <= 100000)) || { echo >&2 "MAX_ENTRIES_TOO_LARGE"; return 1; }
    jq -nc --argjson s "$start" '[range([$s, 1] | max; 6) as $h | range(0; 3) as $i
        | {txid: "t\($h)", index: $i, height: "\($h)"}] | {addressUtxos: (group_by(.height)[0] // [])}'
  }
  eval "$(extract_function pages)"
  eval "$(extract_function lightwalletd_address_utxos)"
  lightwalletd_address_utxos 0 taddr | jq -r 'map("\(.height)/\(.index)") | join(" ")'
)
[[ "$utxo_pages" == "1/0 1/1 1/2 2/0 2/1 2/2 3/0 3/1 3/2 4/0 4/1 4/2 5/0 5/1 5/2" ]] \
  || fail "GetAddressUtxos was not read page by page: $utxo_pages"

# The compact fee fields are uint32, so a version 7 fee of 2^32 zatoshis or
# more is absent from both compact surfaces, while Explorer serves the full fee.
e7_mined_mismatches() {
  local explorer_fee=$1
  (
    work="$fixture_root/e7-mined"
    mkdir -p "$work"
    echo '{"txid":"a","txid_b64":"YQ==","version":7,"index":1,"fee_delta":-4294967296,"compact":1}' \
      >"$work/v7-transactions.jsonl"
    echo '{"txid_b64":"YQ==","fee":null}' >"$work/native-compact.jsonl"
    echo '{"txid_b64":"YQ==","fee":0}' >"$work/lightwalletd-compact.jsonl"
    jq -nc --arg fee "$explorer_fee" '{a: {detail: {paidFeeZat: $fee}}}' >"$work/transaction-reads.json"
    eval "$(sed -n "/^fee_definitions='\$/,/^'\$/p" "$verify_script")"
    tally() { printf '%s' "$3"; }
    note() { :; }
    eval "$(extract_function check_e7_mined)"
    check_e7_mined
  )
}
mismatches=$(e7_mined_mismatches 4294967296)
[[ -z "$mismatches" ]] || fail "E7 rejected a fee outside the compact uint32 range: $mismatches"
grep -q '^a: ExplorerQuery.TransactionDetail paid_fee_zat 0, node fee 4294967296$' \
  <<<"$(e7_mined_mismatches 0)" || fail "E7 no longer compares Explorer's paid fee with the full fee"

# E4 compares only the post-quantum input values Explorer resolves, so a run
# where it resolves none fails.
e4_spent_values() {
  (
    work="$fixture_root/e4-spent-values-$1"
    mkdir -p "$work"
    echo '{"txid":"a","pqvin":[{"txid":"p","vout":0},{"txid":"p","vout":1}]}' >"$work/v7-transactions.jsonl"
    jq -nc --argjson value "$1" '{a: {detail: {postQuantumInputs: [{inputIndex: 0}, {inputIndex: 1, valueZat: $value}]}}}' \
      >"$work/transaction-reads.json"
    passed() { echo "passed $1"; }
    mismatch() { echo "mismatch $1 $2"; }
    note() { :; }
    eval "$(extract_function check_e4_spent_values)"
    check_e4_spent_values
  )
}
[[ "$(e4_spent_values '"5"')" == "passed E4" ]] || fail "E4 rejected a resolved post-quantum input value"
[[ "$(e4_spent_values null)" == "mismatch E4 ExplorerQuery.TransactionDetail resolves the spent value of none of 2 post-quantum inputs" ]] \
  || fail "E4 passed although Explorer resolved no post-quantum input value: $(e4_spent_values null)"

# A version 7 transaction that is not a coinbase states a fee, so a missing
# node fee bundle fails E7 even when every surface omits the fee as well.
no_fee_bundle=$(
  work="$fixture_root/e7-no-fee-bundle"
  mkdir -p "$work"
  echo '{"txid":"a","txid_b64":"YQ==","version":7,"index":1,"fee_delta":null,"compact":1}' \
    >"$work/v7-transactions.jsonl"
  echo '{"txid_b64":"YQ==","fee":null}' >"$work/native-compact.jsonl"
  echo '{"txid_b64":"YQ==","fee":0}' >"$work/lightwalletd-compact.jsonl"
  echo '{"a":{"detail":{}}}' >"$work/transaction-reads.json"
  eval "$(sed -n "/^fee_definitions='\$/,/^'\$/p" "$verify_script")"
  tally() { printf '%s %s\n%s' "$1" "$2" "$3"; }
  note() { :; }
  eval "$(extract_function check_e7_mined)"
  check_e7_mined
)
[[ "$no_fee_bundle" == "E7 4
a: the node reports no fee bundle for it" ]] || fail "E7 accepted a version 7 transaction without a node fee bundle: $no_fee_bundle"

# A transaction with only post-quantum parts has no compact parts, so a compact
# surface that lists it fails E11 even though its empty lists match the node.
e11_mismatches=$(
  work="$fixture_root/e11"
  mkdir -p "$work"
  activation=1
  snapshot="$work/chain.jsonl"
  echo '{"height":2,"txs":[{"txid":"c","txid_b64":"Yw==","index":1,"vin":[],"vout":[],
    "pqvin":[{"txid":"p","vout":0}],"pqvout":[],"ironwood":0,"compact":0}]}' | jq -c . >"$snapshot"
  echo '{"txid_b64":"Yw==","vin":[],"vout":[],"ironwood":0}' >"$work/lightwalletd-compact.jsonl"
  cp "$work/lightwalletd-compact.jsonl" "$work/native-compact.jsonl"
  tally() { printf '%s' "$3"; }
  passed() { :; }
  mismatch() { :; }
  note() { :; }
  documented_gap() { :; }
  eval "$(extract_function check_e11)"
  check_e11
)
grep -q '^c: CompactTxStreamer.GetBlockRange lists it without compact parts$' <<<"$e11_mismatches" \
  || fail "E11 accepted a GetBlockRange entry without compact parts: $e11_mismatches"
grep -q '^c: WalletQuery.CompactBlocksInRange lists it without compact parts$' <<<"$e11_mismatches" \
  || fail "E11 accepted a CompactBlocksInRange entry without compact parts: $e11_mismatches"

# Extracts the multi-line jq program assigned to NAME in the script.
extract_program() {
  local body
  body=$(sed -n "/^$1='\$/,/^'\$/p" "$verify_script")
  [[ -n "$body" ]] || fail "verify-nu8-regtest.sh no longer defines $1"
  printf '%s\n' "$body"
}

# E15 reads ExplorerQuery.DisplacedBlockHistory page by page, as grpcurl
# prints it with default values, and compares every archived block with the
# blocks the node served. DISPLACED_COINBASE_VALUE is the value the archive
# states for the first displaced block's script coinbase output.
displaced_blocks() {
  local mode=$1 displaced_coinbase_value=${2:-625000000}
  (
    work="$fixture_root/e15-$mode"
    mkdir -p "$work"
    capability='{"service":"ExplorerQuery","info":{"capabilities":["explorer.chain.displaced_block_history_v1"]}}'
    echo "$capability" >"$work/server-info.jsonl"
    node_block() {
      jq -nc --arg h "$1" --argjson height "$2" --argjson pq "$3" '{hash: $h, height: $height,
        txids: ["c\($h)"], coinbase: {vout: [{n: 0, value: 625000000, script: "76a9", address: "tmA",
          script_b64: "dqk="}], pqvout: (if $pq then [{n: 1, value: 1000, format: 0, scheme: 1,
          commitment: "cc", commitment_b64: "zA=="}] else [] end)}}'
    }
    final_block() {
      node_block "$@" | jq -c '{hash, height, txs: [.coinbase + {txid: .txids[0]}]}'
    }
    {
      node_block b5 5 false
      node_block b6 6 false
    } >"$work/final-seen.jsonl"
    {
      final_block b5 5 false
      final_block b6 6 false
    } >"$work/final.jsonl"
    cp "$work/final-seen.jsonl" "$work/node-blocks-seen.jsonl"
    if [[ "$mode" == populated ]]; then
      node_block a5 5 true >>"$work/node-blocks-seen.jsonl"
      node_block a6 6 false >>"$work/node-blocks-seen.jsonl"
    fi
    archived_block() {
      jq -nc --arg h "$1" --argjson height "$2" --argjson pq "$3" --arg value "$4" '{
        blockHeight: $height, blockHash: $h, previousBlockHash: "p", blockTimeUnixSeconds: "1",
        totalSizeBytes: "100", difficultyBits: 1, transactionIds: ["c\($h)"],
        coinbaseOutputs: [{outputIndex: 0, valueZat: $value, scriptPubKey: "dqk="}],
        displacementEventSequence: "3", displacementEpochId: "2", displacedAtMillis: "1000",
        postQuantumCoinbaseOutputs: (if $pq then [{outputIndex: 1, valueZat: "1000",
          lock: {format: 0, scheme: 1, commitment: "zA=="}}] else [] end)}'
    }
    counterpart() {
      jq -nc --arg h "$1" --argjson height "$2" '{blockHeight: $height, blockHash: $h,
        previousBlockHash: "p", blockTimeUnixSeconds: "1", totalSizeBytes: "100", difficultyBits: 1,
        transactionCount: 1, coinbaseOutputs: [{outputIndex: 0, valueZat: "625000000", scriptPubKey: "dqk="}],
        postQuantumCoinbaseOutputs: []}'
    }
    # The populated archive answers two pages of one entry each.
    explorer() {
      [[ "$1" == DisplacedBlockHistory ]] || return 1
      local cursor entries="[]" next="" more=false
      cursor=$(jq -r '.cursor // ""' <<<"$2")
      if [[ "$mode" == populated ]]; then
        if [[ -z "$cursor" ]]; then
          entries=$(jq -nc --argjson b "$(archived_block a5 5 true "$displaced_coinbase_value")" \
            --argjson c "$(counterpart b5 5)" '[{block: $b, currentCanonicalBlock: $c}]')
          next=Yw== more=true
        else
          entries=$(jq -nc --argjson b "$(archived_block a6 6 false 625000000)" \
            --argjson c "$(counterpart b6 6)" '[{block: $b, currentCanonicalBlock: $c}]')
        fi
      fi
      jq -n --argjson e "$entries" --arg n "$next" --argjson m "$more" '{freshness: {}, entries: $e,
        nextCursor: $n, hasMore: $m, totalCount: ($e | length | tostring), coverage: {}}'
    }
    tally() { printf '%s %s\n%s' "$1" "$2" "$3"; }
    mismatch() { printf 'mismatch %s %s\n' "$1" "$2"; }
    note() { :; }
    eval "$(extract_function pages)"
    eval "$(extract_program compare_displaced_program)"
    eval "$(extract_function check_displaced_blocks)"
    check_displaced_blocks "$work/final.jsonl"
  )
}
[[ "$(displaced_blocks populated)" == "E15 6" ]] \
  || fail "E15 did not pass two pages of archived blocks: $(displaced_blocks populated)"
[[ "$(displaced_blocks empty)" == "E15 2" ]] || fail "E15 did not pass an empty archive: $(displaced_blocks empty)"
grep -q '^displaced block a5 at 5: ExplorerQuery.DisplacedBlockHistory ' <<<"$(displaced_blocks populated 1)" \
  || fail "E15 accepted an archived coinbase that differs from the node's"

echo "verify-nu8-regtest checks passed"
