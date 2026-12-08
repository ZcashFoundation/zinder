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

# Zinder refuses unknown ZINDER_ variables, and every child inherits the
# script's environment, so the script reads only the node settings it shares
# with them.
if grep -n '${ZINDER_' "$verify_script" | grep -v '${ZINDER_NODE__'; then
  fail "the script reads a ZINDER_ variable of its own, which its Zinder children refuse"
fi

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

# Every post-quantum output the node chain has must appear in the Explorer
# answer; one the answer omits is a mismatch.
eval "$(extract_function post_quantum_detail_mismatches)"
expected='[{"key":"t:0","txid":"t","status":"unspent"},{"key":"t:1","txid":"t","status":"unspent"}]'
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

# The mempool surfaces count as empty only when every listing answers; a
# CompactTxStreamer.GetMempoolTx that fails without output is not an empty
# mempool.
mempool_absent_with_failing_lightwalletd() {
  (
    timeout_secs=1
    all_pools='["TRANSPARENT"]'
    wallet() { echo '{"entries": []}'; }
    explorer() { echo '{"entries": []}'; }
    lightwalletd() { return 1; }
    eval "$(extract_function mempool_listing)"
    eval "$(extract_function wait_for_mempool)"
    echo '{"txid": "t", "txid_b64": "dA=="}' >"$fixture_root/pending.jsonl"
    wait_for_mempool absent "$fixture_root/pending.jsonl"
  ) 2>/dev/null
}
if mempool_absent_with_failing_lightwalletd; then
  fail "wait_for_mempool counted a failed GetMempoolTx as an empty mempool"
fi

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
  eval "$(extract_function wallet_range)"
  eval "$(extract_function compare_chain)"
  compare_chain E2 "$work/chain.jsonl"
)
[[ "$long_chain_tally" == "E2 2002" ]] \
  || fail "compare_chain did not read a 1,001-block chain in bounded requests: $(head -3 <<<"$long_chain_tally")"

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

echo "verify-nu8-regtest checks passed"
