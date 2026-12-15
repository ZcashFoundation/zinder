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

# The jq definitions the checks share, as the script assigns them.
jq_definitions=$(sed -n -e "/^fee_definitions='\$/,/^'\$/p" -e "/^listing_definitions='\$/,/^'\$/p" "$verify_script")
[[ "$jq_definitions" == *listing_definitions=* ]] || fail "verify-nu8-regtest.sh no longer defines listing_definitions"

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
    curl() { [[ "$answer" != unanswered ]] || return 7; printf '%s' "$answer"; }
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
[[ "$(readiness unanswered)" == "no /readyz answer" ]] || fail "a failed /readyz request passed readiness"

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
  grpc 1 "$fixture_root" wallet.proto zinder.v1.wallet.WalletIndex/TransparentOutpointSpendStatus "$long_body" \
    2>/dev/null
) || true
[[ "$sent" == 2000 ]] || fail "grpc did not send a ${#long_body}-character body (sent: ${sent:-nothing})"

# A comparison that cannot read its answers prints one more mismatch line, so
# a failed or malformed answer fails its check instead of passing it. Every
# check below compares through it.
eval "$(extract_function compared)"
[[ "$(compared answers jq -rn '"a mismatch"')" == "a mismatch" ]] || fail "compared changed a comparison's lines"
[[ "$(compared answers jq -r .x <<<'not json' 2>/dev/null)" == "answers: the comparison could not read its answers" ]] \
  || fail "compared passed a comparison that could not read its answers"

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
echo '{"txid":"t","detail":{"postQuantumOutputs":[{"outputIndex":0},{"outputIndex":1},{"outputIndex":0}]}}' >"$details"
grep -q '^t:0: ExplorerQuery.TransactionDetail repeats a post-quantum output$' \
  <<<"$(post_quantum_detail_mismatches "$expected" "$details")" \
  || fail "a repeated post-quantum output was not reported"

# E12 expects every mempool capability without the node indexer, because
# ingest advertises its mempool names for either mempool source and
# ChainIndex advertises its own when ingest control does.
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
wallet_reads='["chain.read.transaction_by_id_v3", "wallet.read.transparent_outpoint_spend_status_v2"]'
wallet_all='["chain.read.transaction_by_id_v3", "wallet.read.transparent_outpoint_spend_status_v2",
  "chain.snapshot.mempool_v4", "chain.events.mempool_v3"]'
ingest_all='["ingest.control.mempool_snapshot_v4", "ingest.control.mempool_transaction_v3",
  "ingest.control.mempool_events_v3"]'
mismatches=$(capability_mismatches "$wallet_all" "$ingest_all")
[[ -z "$mismatches" ]] || fail "E12 reported a complete capability set: $mismatches"
mismatches=$(capability_mismatches "$wallet_reads" '[]')
grep -q '^ChainIndex does not advertise .*"chain.events.mempool_v3"' <<<"$mismatches" \
  || fail "E12 accepted a ChainIndex without mempool capabilities: $mismatches"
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
# script input in both mined compact blocks and GetMempoolTx.
transfer_parts() (
  local mode=$1
  work="$fixture_root/transfer-parts-$mode"
  mkdir -p "$work"
  rpc() {
    case "$1 $2" in
      'getblockhash [5]') echo '"00"' ;;
      'getblock ["00",0]') echo '"0a0b"' ;;
      'getblock ["00",2]')
        jq -nc --arg mode "$mode" '
          {height: 5, hash: "00", tx: [{txid: "01", version: 7, hex: "0700008020a38787",
            vin: [{txid: "02", vout: 0}], vout: [],
            valuePoolDeltas: [
              {bundleType: 5, bundleVariant: 0, valueZat: -1000},
              {bundleType: 5, bundleVariant: 1, valueZat: -1},
              {bundleType: 6, bundleVariant: 0, valueZat: -500000},
              {bundleType: 6, bundleVariant: 1, valueZat: 7},
              {bundleType: 4, bundleVariant: 0, valueZat: -2}],
            pqvout: [{n: 0, valueZat: 5, format: 1, scheme: 1, commitment: "cc"}]},
            {txid: "03", version: 7, hex: "0700008020a38787", vin: [{coinbase: "00"}],
              vout: [{n: 0, valueZat: 10, scriptPubKey: {hex: "76a9"}}],
              pqvout: [{n: 0, valueZat: 6, format: 0, scheme: 1, commitment: "dd"}]}]}
          | if $mode == "old-group" then .tx[0].hex = "07000080f7ffffff"
            elif $mode == "duplicate-fee" then .tx[0].valuePoolDeltas += [.tx[0].valuePoolDeltas[0]]
            elif $mode == "duplicate-nsm" then .tx[0].valuePoolDeltas += [.tx[0].valuePoolDeltas[2]]
            elif $mode == "positive-nsm" then .tx[0].valuePoolDeltas[2].valueZat = 1
            else . end' ;;
      *) return 1 ;;
    esac
  }
  eval "$base64_map_program"
  eval "$(extract_function block_hash_at)"
  eval "$(extract_function base64_map)"
  eval "$(extract_function snapshot_node_chain)"
  snapshot_node_chain "$work/chain.jsonl" 5 5 \
    && jq -c '.txs[] | {compact, script_input_count, fee_delta, nsm_delta, vout_scripts: [.vout[].script_b64]}' "$work/chain.jsonl"
)
parts=$(transfer_parts valid) || fail "the verifier rejected the ZIP 248 group ID, fee, and NSM delta"
[[ "$parts" == '{"compact":2,"script_input_count":1,"fee_delta":-1000,"nsm_delta":-500000,"vout_scripts":[]}
{"compact":2,"script_input_count":1,"fee_delta":null,"nsm_delta":null,"vout_scripts":["dqk="]}' ]] \
  || fail "the verifier misread the transfer's parts, ZIP 248 fee, or ZIP 233 NSM delta: $parts"
if transfer_parts old-group >"$fixture_root/old-group.log" 2>&1; then
  fail "the verifier accepted the former version 7 group ID"
fi
grep -Fq 'lacks the ZIP 248 group ID' "$fixture_root/old-group.log" || fail "missing old group ID refusal"
if transfer_parts duplicate-fee >"$fixture_root/duplicate-fee.log" 2>&1; then
  fail "the verifier accepted duplicate fee bundles"
fi
grep -Fq 'duplicate ZIP 248 fee bundle' "$fixture_root/duplicate-fee.log" || fail "missing duplicate fee refusal"
if transfer_parts duplicate-nsm >"$fixture_root/duplicate-nsm.log" 2>&1; then
  fail "the verifier accepted duplicate NSM bundles"
fi
grep -Fq 'duplicate ZIP 233 NSM bundle' "$fixture_root/duplicate-nsm.log" || fail "missing duplicate NSM refusal"
if transfer_parts positive-nsm >"$fixture_root/positive-nsm.log" 2>&1; then
  fail "the verifier accepted a positive NSM delta"
fi
grep -Fq 'positive ZIP 233 NSM delta' "$fixture_root/positive-nsm.log" || fail "missing positive NSM refusal"

# E8 replaces blocks down to the newest one holding a version 7 transaction
# that GetMempoolTx serves (including script-input-only and PQ transactions),
# skipping only a version 7 transaction with zero compact parts.
e8_height=$(
  work="$fixture_root/e8-mempool-compact"
  mkdir -p "$work"
  activation=1
  printf '%s\n' \
    '{"height":5,"txs":[{"txid":"c5"},{"txid":"a","version":7,"vin":[{"txid":"x","vout":0}],"pqvin":[],"compact":2}]}' \
    '{"height":6,"txs":[{"txid":"c6"},{"txid":"u","version":7,"vin":[],"pqvin":[],"compact":0}]}' \
    >"$work/chain.jsonl"
  snapshot_node_chain() { cp "$work/chain.jsonl" "$1"; }
  eval "$(extract_function e8_replacement_height)"
  e8_replacement_height 6
)
[[ "$e8_height" == 5 ]] \
  || fail "E8 did not replace down to a version 7 transaction that GetMempoolTx serves: $e8_height"
e8_script_input_only_height=$(
  work="$fixture_root/e8-script-input-only"
  mkdir -p "$work"
  activation=1
  printf '%s\n' \
    '{"height":5,"txs":[{"txid":"c5"},{"txid":"a","version":7,"vin":[{"txid":"x","vout":0}],"pqvin":[],"compact":2}]}' \
    '{"height":6,"txs":[{"txid":"c6"},{"txid":"u","version":7,"vin":[{"txid":"y","vout":0}],"vout":[],"pqvin":[],"compact":1}]}' \
    >"$work/chain.jsonl"
  snapshot_node_chain() { cp "$work/chain.jsonl" "$1"; }
  eval "$(extract_function e8_replacement_height)"
  e8_replacement_height 6
)
[[ "$e8_script_input_only_height" == 6 ]] \
  || fail "E8 did not recognize a script-input-only transaction as served by GetMempoolTx: $e8_script_input_only_height"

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
# ChainIndex.MempoolSnapshot is read again rather than failing E8.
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
  printf '%s\n' '{"txid": "t", "txid_b64": "dA==", "version": 7, "compact": 1}' \
    '{"txid": "s", "txid_b64": "cw==", "version": 4, "compact": 1}' >"$work/pending.jsonl"
  wait_for_mempool present "$work/pending.jsonl" 2>/dev/null || echo "wait failed"
  wc -l <"$work/activity-reads"
)
[[ "$mempool_present_reads" == 3 ]] \
  || fail "wait_for_mempool present did not wait for every compared mempool surface: $mempool_present_reads"

# A pending post-quantum-only version 7 transfer IS served with pqVin/pqVout
# under lightwallet-protocol v0.7.0, while a script-input-only transfer is
# listed with its vin; both pass E8 and E11.
pending_pq_only=$(
  timeout_secs=2
  work="$fixture_root/pending-pq-only"
  mkdir -p "$work"
  all_pools='["TRANSPARENT","PQ_TRANSPARENT"]'
  sleep() { :; }
  echo '{"txid":"u","txid_b64":"dQ==","hex_b64":"aGV4","version":7,"index":1,"vin":[],
    "vout":[],"pqvin":[{"txid":"p","txid_b64":"cA==","vout":0}],
    "pqvout":[{"n":0,"value":5,"format":0,"scheme":1,"commitment_b64":"Y2M="}],"fee_delta":-1000,"compact":2}' \
    | jq -c . >"$work/resubmitted.jsonl"
  echo '{"u": {"fee": 0.00001}}' >"$work/node-mempool.json"
  wallet() { echo '{"entries": [{"transactionId": "u", "rawTransactionBytes": "aGV4", "compactTransactionData": {"feeZat": "1000"}}]}'; }
  explorer() {
    echo '{"entries": [{"transactionId": "u", "version": {"kind": "TRANSACTION_VERSION_KIND_V7"}, "paidFeeZat": "1000"}]}'
  }
  lightwalletd() {
    echo '{"txid":"dQ==","fee":"1000","vin":[],"vout":[],"pqVin":[{"prevoutTxid":"cA==","prevoutIndex":0}],"pqVout":[{"value":"5","format":0,"scheme":1,"commitment":"Y2M=","index":0}]}'
  }
  read_transactions() {
    cat >/dev/null
    echo '{"u": {"native": {"location": {"inMempool": {"compactTransactionData": {"feeZat": "1000"}}}},
      "detail": {"location": {"inMempool": {}}, "paidFeeZat": "1000"}}}' >"$1"
  }
  tally() { [[ "$1" != E8 && "$1" != E11 ]] || printf '%s %s\n%s' "$1" "$2" "$3"; }
  note() { :; }
  eval "$jq_definitions"
  eval "$(extract_function pages)"
  eval "$(extract_function read_mempool_surfaces)"
  eval "$(extract_function mempool_listing)"
  eval "$(extract_function wait_for_mempool)"
  eval "$(extract_function check_mempool_surfaces)"
  wait_for_mempool present "$work/resubmitted.jsonl" 2>/dev/null || echo "wait failed"
  check_mempool_surfaces "$work/node-mempool.json"
)
[[ "$pending_pq_only" == "E8 5
E11 1" ]] \
  || fail "a pending post-quantum-only transfer failed GetMempoolTx verification: $pending_pq_only"

pending_input_only=$(
  timeout_secs=2
  work="$fixture_root/pending-input-only"
  mkdir -p "$work"
  all_pools='["TRANSPARENT"]'
  sleep() { :; }
  echo '{"txid":"u","txid_b64":"dQ==","hex_b64":"aGV4","version":7,"index":1,
    "vin":[{"txid":"p","txid_b64":"cA==","vout":0}],
    "vout":[],"pqvin":[],"pqvout":[],"fee_delta":-1000,"compact":1}' \
    | jq -c . >"$work/resubmitted.jsonl"
  echo '{"u": {"fee": 0.00001}}' >"$work/node-mempool.json"
  wallet() { echo '{"entries": [{"transactionId": "u", "rawTransactionBytes": "aGV4", "compactTransactionData": {"feeZat": "1000"}}]}'; }
  explorer() {
    echo '{"entries": [{"transactionId": "u", "version": {"kind": "TRANSACTION_VERSION_KIND_V7"}, "paidFeeZat": "1000"}]}'
  }
  lightwalletd() {
    echo '{"txid":"dQ==","fee":"1000","vin":[{"prevoutTxid":"cA==","prevoutIndex":0}],"vout":[],"pqVin":[],"pqVout":[]}'
  }
  read_transactions() {
    cat >/dev/null
    echo '{"u": {"native": {"location": {"inMempool": {"compactTransactionData": {"feeZat": "1000"}}}},
      "detail": {"location": {"inMempool": {}}, "paidFeeZat": "1000"}}}' >"$1"
  }
  tally() { [[ "$1" != E8 && "$1" != E11 ]] || printf '%s %s\n%s' "$1" "$2" "$3"; }
  note() { :; }
  eval "$jq_definitions"
  eval "$(extract_function pages)"
  eval "$(extract_function read_mempool_surfaces)"
  eval "$(extract_function mempool_listing)"
  eval "$(extract_function wait_for_mempool)"
  eval "$(extract_function check_mempool_surfaces)"
  wait_for_mempool present "$work/resubmitted.jsonl" 2>/dev/null || echo "wait failed"
  check_mempool_surfaces "$work/node-mempool.json"
)
[[ "$pending_input_only" == "E8 5
E11 1" ]] \
  || fail "a pending transfer with only script inputs failed GetMempoolTx verification: $pending_input_only"

# A chain longer than the 1,000 blocks one ChainIndex range request may cover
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
# WalletIndex.TransparentOutpointSpendStatus request may name are read in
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

# Reject an outpoint-status answer with an extra row, even when every
# requested row matches the node.
extra_outpoint=$(
  work="$fixture_root/extra-outpoint"
  mkdir -p "$work"
  timeout_secs=0
  echo '[{"txid":"t","n":0,"key":"t:0","status":"unspent"}]' >"$work/expected.json"
  node_tip() { echo "2000 tip"; }
  wallet() {
    echo '{"chainView":{"chainEpoch":{"visibleTip":{"height":2000,"hash":"tip"}}},"entries":[{"unspent":{}},{"unspent":{}}]}'
  }
  eval "$(extract_function in_batches)"
  eval "$(extract_function outpoint_spend_statuses)"
  eval "$(extract_function outpoint_spend_status_batch)"
  eval "$(extract_function spend_status_mismatches)"
  outpoint_spend_statuses "$work/expected.json" >"$work/answers.json"
  spend_status_mismatches "$work/expected.json" "$work/answers.json"
)
grep -q 'expectedEntries.*actualEntries' <<<"$extra_outpoint" \
  || fail "an extra outpoint-status row was not reported"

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

# A mempool larger than one ChainIndex.MempoolSnapshot page (1,024 entries)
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
  local explorer_fee=$1 repeated=${2:-}
  (
    work="$fixture_root/e7-mined"
    mkdir -p "$work"
    echo '{"txid":"a","txid_b64":"YQ==","version":7,"index":1,"fee_delta":-4294967296,"compact":1}' \
      >"$work/v7-transactions.jsonl"
    : >"$work/native-compact.jsonl"
    : >"$work/lightwalletd-compact.jsonl"
    # A repeated answer lists the transaction first with a fee it cannot have.
    if [[ -n "$repeated" ]]; then
      echo '{"txs":[{"txid_b64":"YQ==","fee":"7"}]}' >>"$work/native-compact.jsonl"
      echo '{"txs":[{"txid_b64":"YQ==","fee":7}]}' >>"$work/lightwalletd-compact.jsonl"
    fi
    echo '{"txs":[{"txid_b64":"YQ==","fee":null}]}' >>"$work/native-compact.jsonl"
    echo '{"txs":[{"txid_b64":"YQ==","fee":0}]}' >>"$work/lightwalletd-compact.jsonl"
    jq -nc --arg fee "$explorer_fee" '{a: {detail: {paidFeeZat: $fee}}}' >"$work/transaction-reads.json"
    eval "$jq_definitions"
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
[[ "$(e7_mined_mismatches 4294967296 repeated)" == "a: ChainIndex.CompactBlocksInRange lists it 2 times
a: CompactTxStreamer.GetBlockRange lists it 2 times" ]] \
  || fail "E7 compared one copy of a compact transaction listed twice: $(e7_mined_mismatches 4294967296 repeated)"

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

# ZIP 248 elides zero deltas, so a non-coinbase version 7 transaction with no
# fee bundle has fee 0. Every surface must report 0 (omitted fees fail), and a
# positive non-coinbase fee delta still fails E7.
e7_zero_fee_outcome() {
  local mode=$1
  (
    work="$fixture_root/e7-zero-fee-$mode"
    mkdir -p "$work"
    local fee_delta=null native_fee=0 lwd_fee=0 explorer_fee='"0"'
    case "$mode" in
      valid) ;;
      missing-explorer-fee) explorer_fee=null ;;
      missing-native-fee) native_fee=null ;;
      positive-delta) fee_delta=100 ;;
      *) fail "unknown e7_zero_fee_outcome mode: $mode" ;;
    esac
    jq -nc --argjson delta "$fee_delta" \
      '{txid:"a",txid_b64:"YQ==",version:7,index:1,fee_delta:$delta,compact:1}' \
      >"$work/v7-transactions.jsonl"
    jq -nc --argjson fee "$native_fee" '{txs:[{txid_b64:"YQ==",fee:$fee}]}' \
      >"$work/native-compact.jsonl"
    jq -nc --argjson fee "$lwd_fee" '{txs:[{txid_b64:"YQ==",fee:$fee}]}' \
      >"$work/lightwalletd-compact.jsonl"
    if [[ "$explorer_fee" == null ]]; then
      echo '{"a":{"detail":{}}}' >"$work/transaction-reads.json"
    else
      jq -nc --argjson fee "$explorer_fee" '{a:{detail:{paidFeeZat:$fee}}}' \
        >"$work/transaction-reads.json"
    fi
    eval "$jq_definitions"
    tally() { printf '%s %s\n%s' "$1" "$2" "$3"; }
    note() { :; }
    eval "$(extract_function check_e7_mined)"
    check_e7_mined
  )
}
[[ "$(e7_zero_fee_outcome valid)" == "E7 4" ]] \
  || fail "E7 rejected a zero-fee version 7 transaction without NSM: $(e7_zero_fee_outcome valid)"
grep -Fq 'a: ExplorerQuery.TransactionDetail paid_fee_zat null, node fee 0' \
  <<<"$(e7_zero_fee_outcome missing-explorer-fee)" \
  || fail "E7 accepted an omitted Explorer paid_fee_zat for a zero-fee transaction: $(e7_zero_fee_outcome missing-explorer-fee)"
grep -Fq 'a: ChainIndex.CompactBlocksInRange fee_zat null, node fee 0' \
  <<<"$(e7_zero_fee_outcome missing-native-fee)" \
  || fail "E7 accepted an omitted ChainIndex fee_zat for a zero-fee transaction: $(e7_zero_fee_outcome missing-native-fee)"
grep -Fq 'a: the node reports a positive fee delta 100' \
  <<<"$(e7_zero_fee_outcome positive-delta)" \
  || fail "E7 accepted a positive non-coinbase fee delta: $(e7_zero_fee_outcome positive-delta)"

# Pending mempool comparison treats a mined copy with an elided zero fee delta
# as fee 0 and fails if getrawmempool reports a nonzero fee.
mempool_zero_fee_outcome() {
  local node_fee=$1
  (
    work="$fixture_root/mempool-zero-fee-$node_fee"
    mkdir -p "$work"
    echo '{"txid":"u","txid_b64":"dQ==","version":7,"index":1,"hex_b64":"aGV4","fee_delta":null,"mempool_compact":0,"vout":[],"pqvout":[]}' \
      >"$work/resubmitted.jsonl"
    jq -nc --argjson fee "$node_fee" '{u: {fee: $fee}}' >"$work/node-mempool.json"
    all_pools='["TRANSPARENT"]'
    wallet() { echo '{"entries": [{"transactionId": "u", "rawTransactionBytes": "aGV4", "compactTransactionData": {"feeZat": "0"}}]}'; }
    explorer() {
      echo '{"entries": [{"transactionId": "u", "version": {"kind": "TRANSACTION_VERSION_KIND_V7"}, "paidFeeZat": "0"}]}'
    }
    lightwalletd() { :; }
    read_transactions() {
      cat >/dev/null
      echo '{"u": {"native": {"location": {"inMempool": {"compactTransactionData": {"feeZat": "0"}}}},
        "detail": {"location": {"inMempool": {}}, "paidFeeZat": "0"}}}' >"$1"
    }
    tally() { [[ "$1" != E7 ]] || printf '%s %s\n%s' "$1" "$2" "$3"; }
    note() { :; }
    eval "$jq_definitions"
    eval "$(extract_function pages)"
    eval "$(extract_function read_mempool_surfaces)"
    eval "$(extract_function check_mempool_surfaces)"
    check_mempool_surfaces "$work/node-mempool.json"
  )
}
[[ "$(mempool_zero_fee_outcome 0)" == "E7 5" ]] \
  || fail "mempool E7 rejected a zero-fee version 7 transaction with elided mined fee delta: $(mempool_zero_fee_outcome 0)"
grep -Fq 'u: node getrawmempool fee 1000, mined fee 0' \
  <<<"$(mempool_zero_fee_outcome 0.00001)" \
  || fail "mempool E7 accepted a mismatched getrawmempool fee against an elided mined fee delta: $(mempool_zero_fee_outcome 0.00001)"

# A transaction with only post-quantum parts has no compact parts, so a compact
# surface that lists it fails E11 even though its empty lists match the node.
e11_mismatches=$(
  work="$fixture_root/e11"
  mkdir -p "$work"
  activation=1
  snapshot="$work/chain.jsonl"
  echo '{"height":2,"hash":"h2","hash_b64":"aDI=","txs":[{"txid":"c","txid_b64":"Yw==","index":1,"vin":[],"vout":[],
    "pqvin":[{"txid":"p","vout":0}],"pqvout":[],"ironwood":0,"compact":0}]}' | jq -c . >"$snapshot"
  echo '{"height":2,"hash":"aDI=","txs":[{"txid_b64":"Yw==","vin":[],"vout":[],"ironwood":0}]}' \
    >"$work/lightwalletd-compact.jsonl"
  jq -c '.hash = "h2"' "$work/lightwalletd-compact.jsonl" >"$work/native-compact.jsonl"
  tally() { printf '%s' "$3"; }
  passed() { :; }
  mismatch() { :; }
  note() { :; }
  documented_gap() { :; }
  eval "$jq_definitions"
  eval "$(extract_function check_e11)"
  check_e11
)
grep -q '^c: CompactTxStreamer.GetBlockRange lists it without compact parts$' <<<"$e11_mismatches" \
  || fail "E11 accepted a GetBlockRange entry without compact parts: $e11_mismatches"
grep -q '^c: ChainIndex.CompactBlocksInRange lists it without compact parts$' <<<"$e11_mismatches" \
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
    if [[ "$mode" =~ ^(populated|repeated|redisplaced)$ ]]; then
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
    # The populated archive answers two pages of one entry each. The second
    # page also answers the first entry again under the same displacement
    # event when MODE is `repeated`, and under a later one when it is
    # `redisplaced`.
    explorer() {
      [[ "$1" == DisplacedBlockHistory && "$mode" != failing ]] || return 1
      local cursor entries="[]" next="" more=false first event
      cursor=$(jq -r '.cursor // ""' <<<"$2")
      if [[ "$mode" =~ ^(populated|repeated|redisplaced)$ ]]; then
        first=$(jq -nc --argjson b "$(archived_block a5 5 true "$displaced_coinbase_value")" \
          --argjson c "$(counterpart b5 5)" '{block: $b, currentCanonicalBlock: $c}')
        if [[ -z "$cursor" ]]; then
          entries="[$first]"
          next=Yw== more=true
        else
          entries=$(jq -nc --argjson b "$(archived_block a6 6 false 625000000)" \
            --argjson c "$(counterpart b6 6)" '[{block: $b, currentCanonicalBlock: $c}]')
          if [[ "$mode" != populated ]]; then
            event=3
            [[ "$mode" == repeated ]] || event=4
            entries=$(jq -c --argjson f "$first" --arg event "$event" \
              '[$f | .block.displacementEventSequence = $event] + .' <<<"$entries")
          fi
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
[[ "$(displaced_blocks redisplaced)" == "E15 8" ]] \
  || fail "E15 rejected a block displaced again by a later event: $(displaced_blocks redisplaced)"
grep -qx 'displaced block a5: ExplorerQuery.DisplacedBlockHistory lists it 2 times under displacement event 3' \
  <<<"$(displaced_blocks repeated)" \
  || fail "E15 accepted an archive entry listed twice: $(displaced_blocks repeated)"
grep -q '^displaced block a5 at 5: ExplorerQuery.DisplacedBlockHistory ' <<<"$(displaced_blocks populated 1)" \
  || fail "E15 accepted an archived coinbase that differs from the node's"
[[ "$(displaced_blocks failing)" == "mismatch E15 ExplorerQuery.DisplacedBlockHistory failed; see grpc-errors.log
E15 2" ]] || fail "E15 did not report an archive read that failed: $(displaced_blocks failing)"

# Records every outcome a check reports, one line each.
record_outcomes() {
  tally() { printf 'tally %s %s\n%s' "$1" "$2" "${3:+$3$'\n'}"; }
  passed() { printf 'passed %s\n' "$1"; }
  mismatch() { printf 'mismatch %s %s\n' "$1" "$2"; }
  note() { :; }
  documented_gap() { :; }
}

# Prints, from recorded outcomes on standard input, the mismatch lines that
# the tallies for ID report.
tallied() { awk -v id="$1" '/^(tally|passed|mismatch) /{on = ($1 == "tally" && $2 == id); next} on'; }

# A chain snapshot line as snapshot_node_chain writes it. TXS is a JSON array
# of partial transactions; each gets the fields the snapshot always carries.
snapshot_block() {
  jq -nc --argjson height "$1" --arg hash "$2" --argjson txs "$3" '{height: $height, hash: $hash,
    raw_b64: "cmF3", hash_b64: "aGFzaA==", txs: [$txs | to_entries[] | .key as $index | {index: $index,
      txid: "t\($height)\($index)", txid_b64: "dA==", version: 5, hex: "00", hex_b64: "AA==", vin: [],
      vout: [], pqvin: [], pqvout: [], fee_delta: null, ironwood: 0, shielded: 0} + .value
      | .script_input_count //= (.vin | length)
      | .compact = ((.vin | length) + (.vout | length) + (.pqvin | length) + (.pqvout | length) + .shielded + .ironwood)]}'
}

# E1 passes on a chain whose blocks after NU8 fund and spend a post-quantum
# coin in version 7 transactions, and fails on one without them.
e1_outcome() {
  (
    snapshot="$fixture_root/e1-$1.jsonl"
    activation=2
    snapshot_block 1 h1 '[{"version": 4}]' >"$snapshot"
    if [[ "$1" == populated ]]; then
      snapshot_block 2 h2 '[{"version": 7}, {"version": 7, "pqvout": [{"n": 0, "value": 5}]}]' >>"$snapshot"
      snapshot_block 3 h3 '[{"version": 7}, {"version": 7, "pqvin": [{"txid": "t21", "vout": 0}]}]' >>"$snapshot"
    else
      snapshot_block 2 h2 '[{"version": 5}]' >>"$snapshot"
    fi
    record_outcomes
    eval "$(extract_function check_e1)"
    check_e1
  )
}
[[ "$(e1_outcome populated)" == "passed E1" ]] || fail "E1 rejected a funded and spent post-quantum coin: $(e1_outcome populated)"
grep -q '^mismatch E1 the node chain after NU8 holds {"version_7":0,"pqvout":0,"pqvin":0,"nsm":0}' <<<"$(e1_outcome empty)" \
  || fail "E1 passed a chain without post-quantum coins: $(e1_outcome empty)"

# A block range or block detail read that fails is a mismatch for each block
# it leaves out, and the failed range read is reported as such.
unread_chain=$(
  work="$fixture_root/unread-chain"
  mkdir -p "$work"
  printf '{"height":1,"hash":"h1","raw_b64":"r1","txs":[{"txid":"t1"}]}\n' >"$work/chain.jsonl"
  wallet() { return 1; }
  explorer() { return 1; }
  record_outcomes
  for function in in_batches wallet_range wallet_block_range compare_chain; do
    eval "$(extract_function "$function")"
  done
  compare_chain E2 "$work/chain.jsonl"
)
[[ "$unread_chain" == "mismatch E2 ChainIndex.FullBlocksInRange from 1 to 1 failed; see grpc-errors.log
tally E2 2
height 1: ChainIndex.FullBlocksInRange omitted the block
height 1: ExplorerQuery.BlockDetail failed" ]] || fail "E2 did not report block reads that failed: $unread_chain"

# The mined compact surfaces are read from ChainIndex.CompactBlocksInRange
# and CompactTxStreamer.GetBlockRange as grpcurl prints them, and E11 compares
# them with the node chain: a script spend with post-quantum and Ironwood
# parts passes, and a chain with no transaction after NU8 fails only the
# check that some transaction holds both. Other modes change the block hash,
# move or reorder a transaction, or include an extra or repeated transaction.
e11_outcome() {
  local mode=$1
  (
    work="$fixture_root/e11-$mode"
    mkdir -p "$work"
    activation=2
    snapshot="$work/chain.jsonl"
    all_pools='["TRANSPARENT","PQ_TRANSPARENT"]'
    script='{"n": 0, "value": 3, "script": "76a9", "address": "tmA", "script_b64": "dqk="}'
    pqout='{"n": 1, "value": 5, "format": 0, "scheme": 1, "commitment_b64": "Y2M="}'
    pqonly='{"n": 0, "value": 9, "format": 0, "scheme": 1, "commitment_b64": "ZGQ="}'
    if [[ "$mode" != empty ]]; then
      snapshot_block 2 h2 "[{\"txid_b64\": \"Yw==\", \"version\": 7, \"vout\": [$script]},
        {\"txid_b64\": \"dA==\", \"version\": 7, \"vin\": [{\"txid\": \"70\", \"vout\": 1, \"txid_b64\": \"cA==\"}],
         \"vout\": [$script], \"pqvout\": [$pqout], \"ironwood\": 2},
        {\"txid_b64\": \"cHE=\", \"version\": 7, \"pqvin\": [{\"txid\": \"71\", \"vout\": 0, \"txid_b64\": \"cQ==\"}],
         \"pqvout\": [$pqonly]}]" >"$snapshot"
      snapshot_block 3 h3 '[]' | jq -c '.hash_b64 = "aDM="' >>"$snapshot"
    else
      : >"$snapshot"
    fi
    # shellcheck disable=SC2016 # a jq program, not a shell expansion
    served='def served:
      if $mode == "extra" then .[0].txs += [.[0].txs[0] | .txid_b64 = "ZQ=="]
      elif $mode == "duplicate" then .[0].txs += [.[0].txs[1]]
      elif $mode == "wrong-hash" then .[0] |= (.hash = "h9" | .hash_b64 = "aDk=")
      elif $mode == "wrong-block" then .[1].txs += [.[0].txs[1]] | del(.[0].txs[1])
      elif $mode == "reordered" then .[0].txs |= reverse
      else . end | .[];'
    wallet_range() {
      [[ "$1" == CompactBlocksInRange && "$mode" != failing ]] || return 1
      echo '{"header": {"chainEpoch": {}}}'
      [[ -s "$snapshot" ]] || return 0
      jq -sc --arg mode "$mode" "$served"'served | {item: {height, blockHash: .hash, previousBlockHash: "p", time: 1, chainMetadata: {},
        transactions: [.txs[] | {index: (.index | tostring), transactionId: .txid_b64, data: {feeZat: "0",
          saplingSpends: [], saplingOutputs: [], orchardActions: [],
          ironwoodActions: [range(0; .ironwood) | {nullifier: "", cmx: "", ephemeralKey: "", ciphertext: ""}],
          transparentInputs: [.vin[] | {previousTransactionId: .txid_b64, previousOutputIndex: .vout}],
          transparentOutputs: [.vout[] | {valueZat: (.value | tostring), scriptPubKey: .script_b64}],
          postQuantumInputs: (if $mode == "missing-pq" then [] else [.pqvin[] | {previousTransactionId: .txid_b64, previousOutputIndex: .vout}] end),
          postQuantumOutputs: (if $mode == "missing-pq" then [] else [.pqvout[] | {valueZat: (.value | tostring), format, scheme, commitment: .commitment_b64}] end)}}]}}' \
        "$snapshot"
    }
    lightwalletd() {
      [[ "$1" == GetBlockRange && "$mode" != failing ]] || return 1
      [[ -s "$snapshot" ]] || return 0
      jq -sc --arg mode "$mode" "$served"'served | {protoVersion: 1, height: (.height | tostring), hash: .hash_b64, prevHash: "", time: 1, header: "",
        vtx: [.txs[] | {index: (.index | tostring), txid: .txid_b64, fee: 0, spends: [], outputs: [], actions: [],
          vin: [.vin[] | {prevoutTxid: .txid_b64, prevoutIndex: .vout}],
          vout: [.vout[] | {value: (.value | tostring), scriptPubKey: .script_b64}],
          pqVin: (if $mode == "missing-pq" then [] else [.pqvin[] | {prevoutTxid: .txid_b64, prevoutIndex: .vout}] end),
          pqVout: (if $mode == "missing-pq" then [] else [.pqvout[] | {value: (.value | tostring), format, scheme, commitment: .commitment_b64, index: .n}] end),
          ironwoodActions: [range(0; .ironwood) | {nullifier: "", cmx: "", ephemeralKey: "", ciphertext: ""}]}],
        chainMetadata: {}}' "$snapshot"
    }
    record_outcomes
    eval "$(extract_function collect_compact_blocks)"
    eval "$jq_definitions"
    eval "$(extract_function check_e11)"
    collect_compact_blocks 3
    check_e11
  )
}
[[ "$(e11_outcome populated)" == "tally E11 25
passed E11" ]] || fail "E11 rejected compact blocks that match the node: $(e11_outcome populated)"
grep -Fq 'CompactTx.pqVin/pqVout' <<<"$(e11_outcome missing-pq | tallied E11)" \
  || fail "E11 accepted missing GetBlockRange PQ fields"
grep -Fq 'ChainIndex compact PQ data' <<<"$(e11_outcome missing-pq | tallied E11)" \
  || fail "E11 accepted missing ChainIndex PQ fields"
[[ "$(e11_outcome empty)" == "tally E11 0
mismatch E11 no transaction after NU8 holds both post-quantum parts and Ironwood actions" ]] \
  || fail "E11 did not report a chain without post-quantum and Ironwood parts: $(e11_outcome empty)"
for surface in ChainIndex.CompactBlocksInRange CompactTxStreamer.GetBlockRange; do
  for id in E7 E11; do
    grep -qx "mismatch $id $surface from 2 to 3 failed; see grpc-errors.log" <<<"$(e11_outcome failing)" \
      || fail "$id did not report a $surface read that failed: $(e11_outcome failing)"
  done
  grep -qx "$surface lists transaction ZQ== (base64), which the node did not mine from height 2" \
    <<<"$(e11_outcome extra | tallied E11)" || fail "E11 accepted a $surface transaction the node did not mine: $(e11_outcome extra)"
  grep -qx "t21: $surface lists it 2 times" <<<"$(e11_outcome duplicate | tallied E11)" \
    || fail "E11 accepted a $surface transaction listed twice: $(e11_outcome duplicate)"
  grep -Fq "height 2: $surface serves compact block 2 " <<<"$(e11_outcome wrong-hash | tallied E11)" \
    || fail "E11 accepted a wrong block hash from $surface"
  for mode in wrong-block reordered; do
    grep -Fqx "height 2: $surface ordered compact transaction IDs differ from node getblock" \
      <<<"$(e11_outcome "$mode" | tallied E11)" || fail "E11 accepted $mode from $surface"
  done
done

# Checks over transactions the node chain does not hold count nothing and
# report nothing, so their outcome depends only on the checks that do run.
empty_checks=$(
  work="$fixture_root/empty-checks"
  mkdir -p "$work"
  activation=2
  : >"$work/v7-transactions.jsonl"
  : >"$work/native-compact.jsonl"
  : >"$work/lightwalletd-compact.jsonl"
  : >"$work/resubmitted.jsonl"
  echo '{}' >"$work/transaction-reads.json"
  echo '{}' >"$work/node-mempool.json"
  snapshot="$work/chain.jsonl"
  snapshot_block 2 h2 '[{"version": 7}]' >"$snapshot"
  all_pools='["TRANSPARENT"]'
  wallet() { echo '{"entries": [], "nextCursor": ""}'; }
  explorer() { echo '{"entries": [], "nextCursor": ""}'; }
  lightwalletd() { :; }
  read_transactions() { cat >/dev/null; echo '{}' >"$1"; }
  snapshot_node_chain() { cp "$snapshot" "$1"; }
  record_outcomes
  eval "$jq_definitions"
  for function in check_e4 check_e4_spent_values check_e7_mined pages read_mempool_surfaces \
    check_mempool_surfaces e8_replacement_height; do
    eval "$(extract_function "$function")"
  done
  check_e4
  check_e4_spent_values
  check_e7_mined
  check_mempool_surfaces "$work/node-mempool.json"
  echo "replace from [$(e8_replacement_height 2)]"
)
[[ "$empty_checks" == "tally E4 0
tally E7 0
tally E8 0
tally E7 0
tally E11 0
replace from []" ]] || fail "checks over no transactions reported something: $empty_checks"

# Services that answer ServerInfo with nothing fail E12 for every name.
no_server_info=$(
  work="$fixture_root/no-server-info"
  mkdir -p "$work"
  wallet() { return 1; }
  explorer() { echo '{"info": {"common": {}}}'; }
  ingest_control() { echo '{}'; }
  record_outcomes
  eval "$(extract_function check_capabilities)"
  check_capabilities
)
for service in ChainIndex ExplorerQuery IngestControl; do
  grep -q "^mismatch E12 $service does not advertise" <<<"$no_server_info" \
    || grep -q "^$service does not advertise" <<<"$no_server_info" \
    || fail "E12 accepted a $service without capabilities: $no_server_info"
done
grep -qx 'ChainIndex.ServerInfo failed' <<<"$no_server_info" \
  || fail "E12 did not report a ChainIndex.ServerInfo read that failed: $no_server_info"

# The checks below share one node chain after NU8 activates at 2: block 2
# pays its coinbase to tmC and a script output to tmA and a post-quantum
# output, and block 3 spends all three into a new script output to tmA.
commitment=$(printf 'cc%.0s' {1..32})
commitment_b64=$(xxd -r -p <<<"$commitment" | base64 -w0)
address_chain() {
  snapshot_block 2 h2 "[{\"txid\": \"c2\", \"vout\": [{\"n\": 0, \"value\": 625, \"script\": \"76a9cc\",
      \"address\": \"tmC\", \"script_b64\": \"dqnM\"}]}, {\"txid\": \"a1\", \"version\": 7,
    \"vout\": [{\"n\": 0, \"value\": 10, \"script\": \"76a9\", \"address\": \"tmA\", \"script_b64\": \"dqk=\"}],
    \"pqvout\": [{\"n\": 1, \"value\": 5, \"format\": 0, \"scheme\": 1, \"commitment\": \"$commitment\",
      \"commitment_b64\": \"$commitment_b64\"}]}]" >"$1"
  snapshot_block 3 h3 '[{"txid": "c3"}, {"txid": "b1", "version": 7,
    "vin": [{"txid": "a1", "vout": 0}, {"txid": "c2", "vout": 0}],
    "pqvin": [{"txid": "a1", "vout": 1}],
    "vout": [{"n": 0, "value": 4, "script": "76a9", "address": "tmA", "script_b64": "dqk="}]}]' >>"$1"
}
address_programs="$(extract_program base64_map_program)
$(extract_program pq_lookup_program)
$(extract_function base64_map)
$(extract_function hex_to_base64)
$(extract_function sha256_base64)"

# The addresses to compare are the post-quantum key the chain pays, by its
# lookup string, and each script address that a transaction with post-quantum
# parts pays or spends from, once. A chain that pays no post-quantum key
# aborts the run.
collected_addresses() {
  (
    work="$fixture_root/addresses-$1"
    mkdir -p "$work"
    snapshot="$work/chain.jsonl"
    if [[ "$1" == populated ]]; then
      address_chain "$snapshot"
    else
      snapshot_block 2 h2 '[{"txid": "c2", "vout": [{"n": 0, "value": 1, "script": "76a9", "address": "tmA"}]}]' \
        >"$snapshot"
    fi
    abort() { echo "abort: $*"; exit 1; }
    eval "$address_programs"
    eval "$(extract_function collect_addresses)"
    collect_addresses
    cat "$work/addresses.jsonl"
  )
}
collected="$fixture_root/collected.jsonl"
collected_output=$(collected_addresses populated)
[[ "$(head -1 <<<"$collected_output")" == "addresses: 1 post-quantum, 2 script" ]] \
  || fail "collect_addresses did not name one post-quantum key and two script addresses: $collected_output"
tail -n +2 <<<"$collected_output" >"$collected"
expected_lock_hashes=$(python3 -I -c '
import base64, hashlib, sys
for preimage in sys.argv[1:]:
    print(base64.b64encode(hashlib.sha256(bytes.fromhex(preimage)).digest()).decode())
' "010001$commitment" 0076a9 0076a9cc | paste -sd' ')
[[ "$(jq -sr --arg c "$commitment_b64" '[(.[0] | .kind == "post_quantum" and (.address | startswith("turegtest1"))
    and .lock == {format: 0, scheme: 1, commitment: $c}), (.[1] | .address == "tmA" and .script_b64 == "dqk="),
    (.[2] | .address == "tmC" and .script_b64 == "dqnM"), length == 3] | all' "$collected")" == true ]] || fail "collect_addresses wrote other records: $(cat "$collected")"
[[ "$(jq -sr 'map(.lock_hash) | join(" ")' "$collected")" == "$expected_lock_hashes" ]] \
  || fail "collect_addresses computed other lock hashes than $expected_lock_hashes: $(cat "$collected")"
[[ "$(collected_addresses empty || true)" == "abort: the node chain pays no post-quantum key of format 0" ]] \
  || fail "collect_addresses accepted a chain without post-quantum keys: $(collected_addresses empty || true)"

# An address checkpoint compares each address's node answers with Zinder's
# native, Explorer, and lightwalletd answers, following every page of each
# paged method, then the spend status of each post-quantum outpoint. MODE
# `populated` serves the chain above, `empty` an address history with
# nothing in it, and `first-page` the chain above with an Explorer activity
# read that ends after its first page. `node-fails` and `zinder-fails` fail
# every node or native index read, and `malformed` serves an unspent output
# value that is not a number.
address_checkpoint() {
  local mode=$1
  (
    work="$fixture_root/checkpoint-$mode"
    mkdir -p "$work/checkpoints"
    activation=2 timeout_secs=0 postgres_active="" compat_port=1 checkpoint_count=0
    chain="$work/chain.jsonl"
    cp "$collected" "$work/addresses.jsonl"
    echo '{"height": 1, "hash": "h1", "tx": ["c1"]}' >"$work/node-blocks-below.jsonl"
    if [[ "$mode" == empty ]]; then
      snapshot_block 2 h2 '[{"txid": "c2"}]' >"$chain"
      snapshot_block 3 h3 '[{"txid": "c3"}]' >>"$chain"
    else
      address_chain "$chain"
    fi
    # What both sides hold for each address.
    jq -sc --arg mode "$mode" '{txid: "b1", height: 3, index: 1, hash: "h3"} as $spend
      | map({key: .address, value: (. as $record | if $mode == "empty" then
          {balance: 0, received: 0, utxos: [], history: []}
        elif .kind == "post_quantum" then
          {balance: 5, received: 10, utxos: [{txid: "b1", index: 1, value: 5, height: 3, hash: "h3"}],
            history: [{txid: "a1", height: 2, index: 1, hash: "h2"}, $spend]}
        elif .address == "tmC" then
          {balance: 0, received: 625, utxos: [], history: [{txid: "c2", height: 2, index: 0, hash: "h2"}, $spend]}
        else {balance: 4, received: 14, utxos: [{txid: "b1", index: 0, value: 4, height: 3, hash: "h3"}],
          history: [{txid: "a1", height: 2, index: 1, hash: "h2"}, $spend]} end
        | . + {record: $record})}) | from_entries' "$work/addresses.jsonl" \
      >"$work/truth.json"
    view='{"chainEpoch": {"visibleTip": {"height": 3, "hash": "h3"}}}'
    node_tip() { echo "3 h3"; }
    snapshot_node_chain() { cp "$chain" "$1"; }
    rpc() {
      [[ "$mode" != node-fails ]] || return 1
      jq -c --arg method "$1" --argjson params "$2" '.[$params[0].addresses[0]] as $t
        | if $method == "getaddressbalance" then {balance: $t.balance, received: $t.received}
          elif $method == "getaddressutxos" then [$t.utxos[] | {address: $t.record.address, txid,
            outputIndex: .index, script: ($t.record.script // ""), satoshis: .value, height}]
          else [$t.history[].txid] end' "$work/truth.json"
    }
    # The lock an output or summary carries, with the other field as
    # grpcurl prints it when unset.
    lock_fields='if .kind == "post_quantum" then {postQuantum: .lock, scriptPubKey: ""}
      else {scriptPubKey: .script_b64, postQuantum: null} end'
    wallet() {
      [[ "$mode" != zinder-fails ]] || return 1
      jq -c --arg method "$1" --arg mode "$mode" --argjson view "$view" --slurpfile truth "$work/truth.json" "
        def lock_fields: $lock_fields;"'
        $truth[0] as $by_address
        | if $method == "TransparentAddressBalances" then .addresses[0] as $s
            | ([$by_address[] | select(.record.address == $s.address or .record.lock_hash == $s.lock_hash)][0])
            | {chainView: $view, confirmedZat: (.balance | tostring)}
          elif $method == "TransparentAddressUnspentOutputs" then $by_address[.address.address] as $t
            | {header: $view}, ($t.utxos[] | {item: ({outpoint: {transactionId: .txid, outputIndex: .index},
                valueZat: (if $mode == "malformed" then "x" else .value | tostring end),
                blockHeight: .height, blockHash: .hash,
                lockHash: $t.record.lock_hash} + ($t.record | lock_fields))})
          elif $method == "TransparentAddressTxIdsInRange" then $by_address[.address.address] as $t
            | ((.from_cursor // "0") | tonumber) as $k
            | {header: $view}, ($t.history[$k] // empty | {item: {transactionId: .txid, blockHeight: .height,
                txIndexInBlock: .index, blockHash: .hash, cursor: "\($k + 1)"}})
          elif $method == "TransparentOutpointSpendStatus" then {chainView: $view, entries: [.outpoints[]
            | if .transaction_id == "a1" and .output_index == 1 then {spentBy: {spendingTransactionId: "b1",
                inputIndex: 0, block: {height: 3, blockHash: "h3"}, postQuantumInput: true}}
              else {notFound: {}} end]}
          else error("unexpected native index method \($method)") end' <<<"$2"
    }
    explorer() {
      jq -c --arg method "$1" --arg mode "$mode" --argjson view "$view" --slurpfile truth "$work/truth.json" "
        def lock_fields: $lock_fields;"'
        if $method == "TransparentAddressActivity" then $truth[0][.address.address] as $t
          | ((.from_cursor // "0") | tonumber) as $k
          | {freshness: {chainView: ($view + {materializedViews: {indexedHeight: 3}})},
             summary: ({balanceZat: ($t.balance | tostring), totalReceivedZat: ($t.received | tostring),
               totalSentZat: ($t.received - $t.balance | tostring),
               distinctTransactionCount: ($t.history | length | tostring)} + ($t.record | lock_fields)),
             entries: [$t.history[$k] // empty | {transactionId: .txid, blockHeight: .height}],
             nextCursor: (if $k + 1 < ($t.history | length) and $mode != "first-page" then "\($k + 1)"
               else "" end)}
        elif $method == "TransactionDetail" and .transaction_id == "a1" then {freshness: {chainView: $view},
          postQuantumOutputs: [{outputIndex: 1, valueZat: "5", spentBy: {spendingTransactionId: "b1",
            inputIndex: 0, spendingBlock: {height: 3, hash: "h3"}}}]}
        else error("unexpected ExplorerQuery.\($method)") end' <<<"$2"
    }
    lightwalletd_at() {
      jq -c --arg method "$2" --arg mode "$mode" --slurpfile truth "$work/truth.json" '
        $truth[0][.address // .addresses[0]] as $t | {a1: "oQ==", b1: "sQ=="} as $txid
        | [$t.utxos[] | {address: $t.record.address, txid: $txid[.txid], index, script: ($t.record.script_b64 // ""),
            pq: (if $mode == "pq-missing-lock" then null else $t.record.lock end),
            valueZat: (.value | tostring), height: (.height | tostring)}] as $utxos
        | if $method == "GetTaddressBalance" or $method == "GetTaddressBalanceStream" then
            {valueZat: ($t.balance | tostring)}
          elif $method == "GetAddressUtxos" then ((.startHeight // "0") | tonumber) as $from
            | {addressUtxos: [$utxos[] | select(.height | tonumber >= $from)]}
          elif $method == "GetAddressUtxosStream" then $utxos[]
          else $t.history[] | {data: "AA==", height: (.height | tostring)} end' <<<"$3"
    }
    record_outcomes
    eval "$address_programs"
    for function in refresh_node_view node_address native_history explorer_activity zinder_address \
      lightwalletd_address_utxos lightwalletd_address check_addresses check_spend_status post_quantum_detail \
      outpoint_spend_statuses outpoint_spend_status_batch spend_status_mismatches \
      post_quantum_detail_mismatches pages in_batches; do
      eval "$(extract_function "$function")"
    done
    eval "$(extract_program compare_address_program)"
    eval "$(extract_program compare_lightwalletd_program)"
    check_addresses E5 final
  )
}
checkpoint_summary="final at 3: 3 addresses compared; lightwalletd address reads: RocksDB 3, PostgreSQL 0"
[[ "$(address_checkpoint populated)" == "tally E5 6
tally E11 6
tally E5 6
tally E11 6
tally E5 6
tally E11 6
$checkpoint_summary
tally E4 1
tally E4 1
tally E4 1" ]] || fail "an address checkpoint rejected answers that match the node: $(address_checkpoint populated)"
[[ "$(address_checkpoint empty)" == "tally E5 6
tally E11 6
tally E5 6
tally E11 6
tally E5 6
tally E11 6
$checkpoint_summary
tally E4 0
tally E4 0
tally E4 0" ]] || fail "an address checkpoint rejected empty address histories: $(address_checkpoint empty)"
[[ "$(address_checkpoint pq-missing-lock | grep -c 'turegtest1.*: GetAddressUtxos.* or they differ$')" == 2 ]] \
  || fail "an address checkpoint accepted PQ outputs missing their lock: $(address_checkpoint pq-missing-lock)"
[[ "$(address_checkpoint first-page | grep -c ': ExplorerQuery.TransparentAddressActivity entries ')" == 3 ]] \
  || fail "an address checkpoint compared only the first Explorer activity page: $(address_checkpoint first-page)"
node_fails=$(address_checkpoint node-fails 2>/dev/null)
[[ "$(grep -c '^mismatch E5 final .*: a node address read failed, so its checks did not run$' <<<"$node_fails")" == 3 ]] \
  || fail "an address checkpoint passed node address reads that failed: $node_fails"
zinder_fails=$(address_checkpoint zinder-fails)
[[ "$(grep -c '^mismatch E5 final .*: a read failed after 0s: {}$' <<<"$zinder_fails")" == 3 ]] \
  || fail "an address checkpoint passed WalletIndex address reads that failed: $zinder_fails"
grep -q '^a1:1: WalletIndex.TransparentOutpointSpendStatus {"notAtNodeTip":null}, node: spent' <<<"$zinder_fails" \
  || fail "an address checkpoint passed a spend status read that failed: $zinder_fails"
grep -qx 'final tmA: the comparison could not read its answers' <<<"$(address_checkpoint malformed 2>/dev/null)" \
  || fail "an address checkpoint passed an answer it could not read: $(address_checkpoint malformed 2>/dev/null)"

# E4 compares each mined transaction with post-quantum parts as ChainIndex and
# ExplorerQuery serve it: here the funding and the spend of a post-quantum coin.
e4_populated=$(
  work="$fixture_root/e4-populated"
  mkdir -p "$work"
  snapshot="$work/chain.jsonl"
  address_chain "$snapshot"
  snapshot_block 4 h4 '[{"txid":"c4","version":7,"script_input_count":1,
    "pqvout":[{"n":0,"value":6,"format":0,"scheme":1,"commitment_b64":"Bw=="}]}]' >>"$snapshot"
  jq -c '.height as $h | .txs[] | select(.version == 7 or (.pqvin | length) + (.pqvout | length) > 0)
    | . + {height: $h}' "$snapshot" >"$work/v7-transactions.jsonl"
  jq -n --arg c "$commitment_b64" '{
    a1: {txid: "a1", native: {location: {mined: {location: {blockHeight: 2, txIndexInBlock: 1},
        rawTransactionBytes: "AA=="}}},
      detail: {facts: {counts: {transparentInputCount: 0, transparentOutputCount: 2}},
        transparentOutputs: [{outputIndex: 0, output: {valueZat: "10", scriptPubKey: "dqk="}}],
        postQuantumOutputs: [{outputIndex: 1, valueZat: "5", lock: {format: 0, scheme: 1, commitment: $c}}],
        postQuantumInputs: []}},
    b1: {txid: "b1", native: {location: {mined: {location: {blockHeight: 3, txIndexInBlock: 1},
        rawTransactionBytes: "AA=="}}},
      detail: {facts: {counts: {transparentInputCount: 3, transparentOutputCount: 1}},
        transparentOutputs: [{outputIndex: 0, output: {valueZat: "4", scriptPubKey: "dqk="}}],
        postQuantumOutputs: [],
        postQuantumInputs: [{inputIndex: 0, spentOutpoint: {transactionId: "a1", outputIndex: 1},
          valueZat: "5"}]}},
    c4: {txid: "c4", native: {location: {mined: {location: {blockHeight: 4, txIndexInBlock: 0},
        rawTransactionBytes: "AA=="}}},
      detail: {facts: {counts: {transparentInputCount: 1, transparentOutputCount: 1}},
        transparentOutputs: [],
        postQuantumOutputs: [{outputIndex: 0, valueZat: "6", lock: {format: 0, scheme: 1, commitment: "Bw=="}}],
        postQuantumInputs: []}}}' >"$work/transaction-reads.json"
  record_outcomes
  eval "$(extract_function check_e4)"
  eval "$(extract_function check_e4_spent_values)"
  check_e4
  check_e4_spent_values
)
[[ "$e4_populated" == "tally E4 18
passed E4" ]] || fail "E4 rejected a post-quantum funding and spend served as the node holds them: $e4_populated"

# A transaction read that fails leaves nothing to compare, which fails E4 for
# each transaction instead of passing it.
e4_unread=$(
  work="$fixture_root/e4-unread"
  mkdir -p "$work"
  snapshot="$work/chain.jsonl"
  address_chain "$snapshot"
  jq -c '.height as $h | .txs[] | select(.version == 7) | . + {height: $h}' "$snapshot" \
    >"$work/v7-transactions.jsonl"
  wallet() { return 1; }
  explorer() { return 1; }
  record_outcomes
  for function in read_transactions check_e4 check_e4_spent_values; do
    eval "$(extract_function "$function")"
  done
  jq -r .txid "$work/v7-transactions.jsonl" | read_transactions "$work/transaction-reads.json"
  check_e4
  check_e4_spent_values
)
[[ "$e4_unread" == "tally E4 12
a1: ChainIndex.Transaction does not report it mined
a1: ExplorerQuery.TransactionDetail failed
b1: ChainIndex.Transaction does not report it mined
b1: ExplorerQuery.TransactionDetail failed
mismatch E4 ExplorerQuery.TransactionDetail resolves the spent value of none of 1 post-quantum inputs" ]] \
  || fail "E4 did not report transaction reads that failed: $e4_unread"

# E6 joins reorganized outpoints to an existing checkpoint. The requested
# outpoint comes second in the checkpoint and first in the reorganized list.
reorganized_outcome() {
  local from=$1 want=$2 reported=${3:-$2} node_status=${4:-$2}
  (
    work="$fixture_root/e6-$from-$want-$reported-$node_status"
    mkdir -p "$work/checkpoint"
    activation=2 last_checkpoint="$work/checkpoint"
    snapshot_node_chain() { address_chain "$1"; }
    record_outcomes
    eval "$(extract_function reorganized_spends)"
    eval "$(extract_function check_reorganized_spends)"
    reorganized_spends "$from" >"$work/spends.json"
    jq -r '.[] | "\(.key) spent by \(.spender.txid) at \(.spender.height)"' "$work/spends.json"
    jq -nc --arg status "$node_status" '
      [{key: "extra:0", status: "unspent"},
        ({key: "a1:1", status: $status, spender: {txid: "b1", input: 0, height: 3, hash: "h3"}}
          | select($status != "missing"))]' >"$last_checkpoint/spend-expected.json"
    jq -nc --arg reported "$reported" '[{unspent: {}},
      (if $reported == "unspent" then {unspent: {}}
       elif $reported == "failing" then {notAtNodeTip: null}
       else {spentBy: {spendingTransactionId: "b1", inputIndex: 0, block: {height: 3, blockHash: "h3"},
           postQuantumInput: true}} end)]' >"$last_checkpoint/spend-answers.json"
    # shellcheck disable=SC2329 # the production check under test must not call this stub
    outpoint_spend_statuses() { fail "E6 requested the same spend status twice"; }
    check_reorganized_spends deep "$want" "$work/spends.json"
  )
}
for want in spent unspent; do
  [[ "$(reorganized_outcome 3 "$want")" == "a1:1 spent by b1 at 3
tally E6 1" ]] || fail "E6 rejected a coin $want as the node reports it: $(reorganized_outcome 3 "$want")"
done
[[ -z "$(reorganized_outcome 2 spent)" ]] \
  || fail "E6 checked a coin that no block below the replaced ones created: $(reorganized_outcome 2 spent)"
grep -q '^deep a1:1: WalletIndex.TransparentOutpointSpendStatus .*node: unspent again' \
  <<<"$(reorganized_outcome 3 unspent spent)" \
  || fail "E6 accepted a coin still spent after the replacement branch"
grep -q '^deep a1:1: the node reports spent' <<<"$(reorganized_outcome 3 unspent spent spent)" \
  || fail "E6 accepted a replacement branch that the node says still spends the coin"
grep -q '^deep a1:1: the checkpoint does not cover' <<<"$(reorganized_outcome 3 unspent unspent missing)" \
  || fail "E6 accepted a checkpoint missing the reorganized outpoint"
for want in spent unspent; do
  grep -q '^deep a1:1: WalletIndex.TransparentOutpointSpendStatus {"notAtNodeTip":null}' \
    <<<"$(reorganized_outcome 3 "$want" failing)" \
    || fail "E6 passed a spend status read that failed: $(reorganized_outcome 3 "$want" failing)"
done
if (
  work="$fixture_root/e6-unread" activation=2
  mkdir -p "$work"
  snapshot_node_chain() { return 1; }
  eval "$(extract_function reorganized_spends)"
  reorganized_spends 3 >/dev/null
); then
  fail "reorganized_spends reported spends from a node chain read that failed"
fi

# E8, E7, and E11 compare each pending version 7 transaction as every mempool
# surface lists it, including the fee the node reports for it. MODE `repeated`
# makes every surface list the transaction twice, first with a fee it cannot
# have, and `extra` makes every surface also list one the node does not hold.
pending_surfaces() {
  local mode=$1
  (
  work="$fixture_root/pending-surfaces-$mode"
  mkdir -p "$work"
  all_pools='["TRANSPARENT"]'
  jq -nc --arg mode "$mode" '{txid: "a1", txid_b64: "oQ==", version: 7, hex_b64: "AA==", height: 2,
    vin: [{txid: "p0", txid_b64: "cDA=", vout: 0}],
    vout: [{n: 0, value: 10, script_b64: "dqk="}],
    pqvin: [{txid: "p1", txid_b64: "cDE=", vout: 2}],
    pqvout: [{n: 1, value: 5, format: 0, scheme: 1, commitment_b64: "Y2M="}], compact: 4,
    fee_delta: -1000} | if $mode == "no-parts" then .vin = [] | .vout = [] | .pqvin = [] | .pqvout = [] | .compact = 0 else . end' \
    >"$work/resubmitted.jsonl"
  echo '{"a1": {"fee": 0.00001}}' >"$work/node-mempool.json"
  # Prints ENTRY, after a copy with a fee it cannot have when MODE is
  # `repeated`, and before an entry for TXID when MODE is `extra`.
  listed() {
    local entry=$1 txid=$2
    case "$mode" in
      repeated) jq -c 'if has("fee") then .fee = 7 elif has("paidFeeZat") then .paidFeeZat = "7"
        else .compactTransactionData.feeZat = "7" end' <<<"$entry" ;;
      extra) jq -c --arg t "$txid" 'if has("txid") then .txid = $t else .transactionId = $t end' <<<"$entry" ;;
    esac
    echo "$entry"
  }
  wallet() {
    [[ "$1" == MempoolSnapshot ]] || return 1
    listed '{"transactionId": "a1", "rawTransactionBytes": "AA==", "compactTransactionData": {"feeZat": "1000"}}' z9 \
      | jq -sc '{entries: ., nextCursor: ""}'
  }
  explorer() {
    [[ "$1" == MempoolActivity ]] || return 1
    listed '{"transactionId": "a1", "version": {"kind": "TRANSACTION_VERSION_KIND_V7"}, "paidFeeZat": "1000"}' z9 \
      | jq -sc '{entries: ., nextCursor: ""}'
  }
  lightwalletd() {
    [[ "$1" == GetMempoolTx ]] || return 1
    local entry='{"txid": "oQ==", "fee": 1000, "vin": [{"prevoutTxid": "cDA=", "prevoutIndex": 0}], "vout": [{"value": "10", "scriptPubKey": "dqk="}], "pqVin": [{"prevoutTxid": "cDE=", "prevoutIndex": 2}], "pqVout": [{"value": "5", "format": 0, "scheme": 1, "commitment": "Y2M=", "index": 1}]}'
    case "$mode" in
      no-parts) entry=$(jq -c '.vin = [] | .vout = [] | .pqVin = [] | .pqVout = []' <<<"$entry") ;;
      missing-vin) entry=$(jq -c '.vin = []' <<<"$entry") ;;
      wrong-vin) entry=$(jq -c '.vin = [{prevoutTxid: "eg==", prevoutIndex: 1}]' <<<"$entry") ;;
      wrong-pqvout) entry=$(jq -c '.pqVout = []' <<<"$entry") ;;
    esac
    listed "$entry" eg==
  }
  read_transactions() {
    cat >/dev/null
    jq -n '{a1: {txid: "a1", native: {location: {inMempool: {compactTransactionData: {feeZat: "1000"}}}},
      detail: {location: {inMempool: {}}, paidFeeZat: "1000"}}}' >"$1"
  }
  record_outcomes
  eval "$jq_definitions"
  for function in pages read_mempool_surfaces check_mempool_surfaces; do
    eval "$(extract_function "$function")"
  done
  check_mempool_surfaces "$work/node-mempool.json"
  )
}
[[ "$(pending_surfaces served)" == "tally E8 5
tally E7 6
tally E11 1" ]] || fail "the mempool checks rejected a pending transaction every surface serves: $(pending_surfaces served)"
pending_repeated=$(pending_surfaces repeated)
for line in "E8 a1: ChainIndex.MempoolSnapshot lists it 2 times" \
  "E8 a1: ExplorerQuery.MempoolActivity lists it 2 times" \
  "E8 a1: CompactTxStreamer.GetMempoolTx lists it 2 times" \
  "E7 a1: ChainIndex.MempoolSnapshot lists it 2 times" \
  "E7 a1: ExplorerQuery.MempoolActivity lists it 2 times" \
  "E7 a1: CompactTxStreamer.GetMempoolTx lists it 2 times" \
  "E11 a1: CompactTxStreamer.GetMempoolTx lists it 2 times"; do
  grep -qx "${line#* }" <<<"$(tallied "${line%% *}" <<<"$pending_repeated")" \
    || fail "the mempool checks compared one copy of a transaction a surface lists twice: $pending_repeated"
done
pending_extra=$(pending_surfaces extra)
for line in "ChainIndex.MempoolSnapshot lists z9" "ExplorerQuery.MempoolActivity lists z9" \
  "CompactTxStreamer.GetMempoolTx lists transaction eg== (base64)"; do
  grep -qx "$line, which the node mempool does not hold" <<<"$(tallied E8 <<<"$pending_extra")" \
    || fail "E8 accepted a pending transaction the node does not hold: $pending_extra"
done

grep -qx 'a1: CompactTxStreamer.GetMempoolTx lists it without compact parts' \
  <<<"$(pending_surfaces no-parts | tallied E11)" \
  || fail "E11 accepted a listed transaction with no compact parts"
grep -qx 'a1: pending CompactTx.vin has 0 inputs, node vin 1 and pqvin 1' \
  <<<"$(pending_surfaces missing-vin | tallied E11)" \
  || fail "E11 accepted a pending compact transaction missing transparent inputs"
grep -qx 'a1: pending CompactTx.vin has 1 inputs, node vin 1 and pqvin 1' \
  <<<"$(pending_surfaces wrong-vin | tallied E11)" \
  || fail "E11 accepted a pending compact transaction with mismatched transparent inputs"
grep -qx 'a1: pending CompactTx.pqVout has 0 outputs, node pqvout 1' \
  <<<"$(pending_surfaces wrong-pqvout | tallied E11)" \
  || fail "E11 accepted a pending compact transaction missing post-quantum outputs"

# A mempool surface read that fails is an E8 mismatch, not an empty mempool.
pending_unread=$(
  work="$fixture_root/pending-unread"
  mkdir -p "$work"
  all_pools='["TRANSPARENT"]'
  wallet() { return 1; }
  explorer() { return 1; }
  lightwalletd() { return 1; }
  record_outcomes
  for function in pages read_mempool_surfaces check_mempool_surfaces; do
    eval "$(extract_function "$function")"
  done
  check_mempool_surfaces "$work/node-mempool.json"
)
[[ "$pending_unread" == "mismatch E8 a mempool surface read failed while the resubmitted transactions were pending" ]] \
  || fail "the mempool checks passed mempool reads that failed: $pending_unread"

# After the next block mines the resubmitted transactions, each must be in the
# node's block and reported mined there by ChainIndex.Transaction. MODE
# `failing` fails every ChainIndex read, and `unmined` stands for a node block
# read that failed.
mined_again() {
  local mode=$1
  (
    work="$fixture_root/mined-again-$mode"
    mkdir -p "$work"
    printf '{"txid":"a1"}\n{"txid":"b1"}\n' >"$work/resubmitted.jsonl"
    wallet() {
      [[ "$1" == Transaction && "$mode" != failing ]] || return 1
      echo '{"location": {"mined": {"location": {"blockHeight": 5, "blockHash": "h5"}}}}'
    }
    eval "$(extract_function mined_again_mismatches)"
    mined_again_mismatches 5 h5 "$([[ "$mode" == unmined ]] || echo '["c5", "a1", "b1"]')"
  )
}
[[ -z "$(mined_again populated)" ]] || fail "E8 rejected transactions mined as the node holds them: $(mined_again populated)"
[[ "$(mined_again failing)" == "a1: ChainIndex.Transaction failed after mining
b1: ChainIndex.Transaction failed after mining" ]] \
  || fail "E8 passed ChainIndex.Transaction reads that failed: $(mined_again failing)"
[[ "$(mined_again unmined)" == "a1: the node did not mine it into block 5
b1: the node did not mine it into block 5" ]] || fail "E8 passed a node block read that failed: $(mined_again unmined)"

# E11 expects every PostgreSQL light-wallet address method to refuse a
# post-quantum lookup string. A successful answer fails.
refusal_outcome() {
  local refusal=$1
  (
    work="$fixture_root/refusals-$refusal"
    mkdir -p "$work"
    cp "$collected" "$work/addresses.jsonl"
    pg_compat_port=1 postgres_active=1
    lightwalletd_at() {
      [[ "$refusal" != unanswered ]] || { echo >&2 "Failed to dial target host"; return 1; }
      [[ "$refusal" == Unimplemented ]] || return 0
      printf 'ERROR:\n  Code: Unimplemented\n  Message: post-quantum lookup strings are not served\n' >&2
      return 66
    }
    record_outcomes
    eval "$(extract_function lightwalletd_status)"
    eval "$(extract_function check_lightwalletd_refusals)"
    check_lightwalletd_refusals
  )
}
[[ "$(refusal_outcome Unimplemented | grep -c '^passed E11$')" == 6 ]] \
  || fail "E11 did not accept six refusals: $(refusal_outcome Unimplemented)"
[[ "$(refusal_outcome OK | grep -c '^mismatch E11 PostgreSQL light-wallet Get.* turegtest1.*: status OK, expected Unimplemented$')" == 6 ]] \
  || fail "E11 accepted lightwalletd answers for a post-quantum lookup string: $(refusal_outcome OK)"
[[ "$(refusal_outcome unanswered | grep -c '^mismatch E11 PostgreSQL light-wallet Get.* turegtest1.*: status , expected Unimplemented$')" \
  == 6 ]] || fail "E11 accepted lightwalletd calls that got no answer: $(refusal_outcome unanswered)"

# E13 expects ExplorerQuery.Search to name each compared address as one
# transparent address with its lock hash.
search_outcome() {
  local answers=$1
  (
    work="$fixture_root/e13-$answers"
    mkdir -p "$work"
    if [[ "$answers" == none ]]; then : >"$work/addresses.jsonl"; else cp "$collected" "$work/addresses.jsonl"; fi
    explorer() {
      [[ "$1" == Search && "$answers" != failing ]] || return 1
      [[ "$answers" != malformed ]] || { echo 'not json'; return; }
      [[ "$answers" == populated ]] || { echo '{"candidates": []}'; return; }
      jq -c --arg q "$(jq -r .query <<<"$2")" 'select(.address == $q) | {candidates: [{transparentAddress: {
        canonicalForm: .address, lockHash: .lock_hash, isP2pkh: (.kind == "script"),
        postQuantum: (if .kind == "post_quantum" then .lock else null end)}}]}' "$work/addresses.jsonl"
    }
    record_outcomes
    eval "$(extract_function check_search)"
    check_search
  )
}
[[ "$(search_outcome populated)" == "tally E13 3" ]] \
  || fail "E13 rejected search answers that name each address: $(search_outcome populated)"
[[ "$(search_outcome none)" == "tally E13 0" ]] || fail "E13 reported a run without addresses: $(search_outcome none)"
[[ "$(search_outcome empty | grep -c 'ExplorerQuery.Search transparent_address candidates \[\], expected')" == 3 ]] \
  || fail "E13 accepted search answers without candidates: $(search_outcome empty)"
for answers in failing malformed; do
  [[ "$(search_outcome "$answers" 2>/dev/null | grep -c ': ExplorerQuery.Search failed; see grpc-errors.log$')" == 3 ]] \
    || fail "E13 passed $answers search reads: $(search_outcome "$answers" 2>/dev/null)"
done

# E14 compares the Cipherscan rich list, read page by page, and the transparent
# supply breakdown with the node's balances. Without a wallet endpoint that
# serves chain value pools, the breakdown is a documented gap and only the
# rich list is compared. MODE `populated` and `empty` answer every read;
# `rich-list-fails` fails the second rich-list page, `rich-list-malformed`
# answers the documented gap and a rich list that is not a page,
# `breakdown-unreadable` answers the breakdown with an HTML error page,
# `rich-list-repeated` ranks an address twice, first at a balance it does not
# hold, `breakdown-repeated` lists an address type twice, and `node-fails`
# fails the node's balance reads.
supply_outcome() {
  local mode=$1
  (
    work="$fixture_root/e14-$mode"
    mkdir -p "$work"
    timeout_secs=0
    chain="$work/chain.jsonl"
    node_pool=15
    if [[ "$mode" == empty || "$mode" == rich-list-malformed ]]; then
      snapshot_block 2 h2 '[{"txid": "c2"}]' >"$chain"
      node_pool=0
    else
      address_chain "$chain"
      snapshot_block 4 h4 '[{"txid": "c4", "vout": [{"n": 0, "value": 6, "script": "a914", "address": "t2B"}]}]' \
        >>"$chain"
    fi
    rpc() {
      case "$1" in
        getblockcount) echo 4 ;;
        getblockchaininfo)
          jq -nc --argjson pool "$node_pool" \
            '{valuePools: [{id: "sprout", chainValueZat: 0}, {id: "transparent", chainValueZat: $pool}]}' ;;
        getaddressbalance)
          [[ "$mode" != node-fails ]] || return 1
          jq -c '{balance: ({tmA: 4, t2B: 6}[.[0].addresses[0]] // 0)}' <<<"$2" ;;
        *) return 1 ;;
      esac
    }
    # Cipherscan answers an HTTP error with a body, which the script's curl
    # prints before it fails.
    cipherscan() {
      case "$mode $1" in
        "empty /api/supply/transparent-breakdown" | "rich-list-malformed /api/supply/transparent-breakdown")
          echo '{"code": "upstream_error", "error": "no endpoint serves chain.read.chain_value_pools_at_tip_v1"}'
          return 22 ;;
        "breakdown-unreadable /api/supply/transparent-breakdown")
          echo '<html>502 Bad Gateway</html>'
          return 22 ;;
        "breakdown-repeated /api/supply/transparent-breakdown")
          echo '{"coverage": {"rankingHeight": 4, "valuePoolHeight": 4}, "addressTypes": [
            {"type": "P2PKH", "addressCount": 1, "totalBalance": 0.00000004},
            {"type": "P2PKH", "addressCount": 2, "totalBalance": 0.00000009},
            {"type": "P2SH", "addressCount": 1, "totalBalance": 0.00000006},
            {"type": "PostQuantum", "addressCount": 0, "totalBalance": 0}],
            "transparentTotal": 0.00000015, "indexedStandardTotal": 0.0000001,
            "unattributedTransparent": 0.00000005}' ;;
        *" /api/supply/transparent-breakdown")
          local pool_height=4
          [[ "$mode" != pool-stale ]] || pool_height=3
          jq -c --argjson height "$pool_height" '.coverage.valuePoolHeight = $height' <<'JSON'
{"coverage": {"rankingHeight": 4, "valuePoolHeight": 4}, "addressTypes": [
            {"type": "P2PKH", "addressCount": 1, "totalBalance": 0.00000004},
            {"type": "P2SH", "addressCount": 1, "totalBalance": 0.00000006},
            {"type": "PostQuantum", "addressCount": 0, "totalBalance": 0}],
            "transparentTotal": 0.00000015, "indexedStandardTotal": 0.0000001,
            "unattributedTransparent": 0.00000005}
JSON
          ;;
        "empty /api/rich-list?limit=500&offset=0") echo '{"addresses": [], "pagination": {"hasNext": false}}' ;;
        "rich-list-malformed /api/rich-list?limit=500&offset=0") echo '{"error": "not ready"}' ;;
        "rich-list-fails /api/rich-list?limit=500&offset=500")
          echo '{"error": "internal"}'
          return 22 ;;
        *" /api/rich-list?limit=500&offset=0")
          echo '{"addresses": [{"address": "t2B", "balance": 0.00000006}], "pagination": {"hasNext": true}}' ;;
        "rich-list-repeated /api/rich-list?limit=500&offset=500")
          echo '{"addresses": [{"address": "tmA", "balance": 0.00000009}, {"address": "tmA", "balance": 0.00000004}],
            "pagination": {"hasNext": false}}' ;;
        *" /api/rich-list?limit=500&offset=500")
          echo '{"addresses": [{"address": "tmA", "balance": 0.00000004}], "pagination": {"hasNext": false}}' ;;
        *) return 1 ;;
      esac
    }
    record_outcomes
    documented_gap() { printf 'gap %s\n' "$1"; }
    eval "$address_programs"
    eval "$(sed -n "/^cipherscan_supply_definitions='\$/,/^'\$/p" "$verify_script")"
    eval "$jq_definitions"
    eval "$(sed -n '/^compare_rich_list_program=/,/^'"'"'$/p' "$verify_script")"
    eval "$(sed -n '/^compare_breakdown_program=/,/^'"'"'$/p' "$verify_script")"
    for function in node_paid_addresses fetch_rich_list rich_list_mismatches breakdown_at_tip await_breakdown \
      check_cipherscan_supply; do
      eval "$(extract_function "$function")"
    done
    check_cipherscan_supply "$chain"
  )
}
[[ "$(supply_outcome populated)" == "passed E14
tally E14 5
tally E14 6" ]] || fail "E14 rejected a supply that matches the node: $(supply_outcome populated)"
[[ "$(supply_outcome empty)" == "gap E14
tally E14 3" ]] || fail "E14 did not compare an empty rich list beside the documented gap: $(supply_outcome empty)"
[[ "$(supply_outcome rich-list-fails)" == "passed E14
tally E14 5
tmA: /api/rich-list leaves it out, node getaddressbalance 4
/api/rich-list offset 500 failed: {\"error\": \"internal\"}
tally E14 6" ]] || fail "E14 passed a rich-list page that failed: $(supply_outcome rich-list-fails)"
[[ "$(supply_outcome rich-list-malformed)" == "gap E14
tally E14 3
/api/rich-list offset 0 answered something other than a page: {\"error\": \"not ready\"}" ]] \
  || fail "E14 passed a rich-list answer that is not a page: $(supply_outcome rich-list-malformed)"
[[ "$(supply_outcome breakdown-unreadable 2>/dev/null)" == "mismatch E14 /api/supply/transparent-breakdown did not answer at the node tip 4: <html>502 Bad Gateway</html>
tally E14 5
tally E14 6
/api/supply/transparent-breakdown: the comparison could not read its answers" ]] \
  || fail "E14 passed a breakdown it could not read: $(supply_outcome breakdown-unreadable 2>/dev/null)"
grep -q '^mismatch E14 /api/supply/transparent-breakdown did not answer at the node tip 4:' \
  <<<"$(supply_outcome pool-stale)" || fail "E14 accepted a stale value-pool height beside current rankings"
grep -qx 'tmA: /api/rich-list ranks it 2 times' <<<"$(supply_outcome rich-list-repeated | tallied E14)" \
  || fail "E14 compared one copy of an address the rich list ranks twice: $(supply_outcome rich-list-repeated)"
grep -qx '/api/supply/transparent-breakdown lists the P2PKH type 2 times' \
  <<<"$(supply_outcome breakdown-repeated | tallied E14)" \
  || fail "E14 compared one copy of an address type the breakdown lists twice: $(supply_outcome breakdown-repeated)"
[[ "$(supply_outcome node-fails 2>/dev/null)" \
  == "mismatch E14 the node's address balances could not be read, so the supply checks did not run" ]] \
  || fail "E14 passed node balance reads that failed: $(supply_outcome node-fails 2>/dev/null)"

# Zinder must serve the node's network upgrade schedule; an empty schedule
# aborts the run, and so does a schedule read that fails on either side, even
# when both fail alike.
schedule_outcome() {
  local served=$1
  (
    work="$fixture_root/schedule-$served"
    mkdir -p "$work"
    rpc() {
      [[ "$served" != unanswered ]] || return 1
      echo '{"upgrades": {"5ba81b19": {"name": "Overwinter", "activationheight": 1, "status": "active"},
        "42e13092": {"name": "NU8", "activationheight": 2, "status": "active"}}}'
    }
    wallet() {
      [[ "$1" == NetworkUpgradeActivations && "$served" != zinder-fails && "$served" != unanswered ]] || return 1
      if [[ "$served" == populated ]]; then
        jq -nc --argjson nu8 $((16#42e13092)) --argjson overwinter $((16#5ba81b19)) '{activations: [
          {name: "NU8", consensusBranchId: $nu8, activationHeight: 2},
          {name: "Overwinter", consensusBranchId: $overwinter, activationHeight: 1}]}'
      else
        echo '{"activations": []}'
      fi
    }
    abort() { echo "abort: $*"; exit 1; }
    eval "$(extract_function check_activation_schedule)"
    check_activation_schedule
  )
}
grep -q '^Zinder and the node agree on the upgrade schedule: \[{"name":"Overwinter",' <<<"$(schedule_outcome populated)" \
  || fail "the schedule check rejected a matching schedule: $(schedule_outcome populated)"
grep -q '^abort: Zinder serves upgrade schedule \[\] but the node reports' <<<"$(schedule_outcome empty || true)" \
  || fail "the schedule check accepted an empty schedule: $(schedule_outcome empty || true)"
[[ "$(schedule_outcome zinder-fails || true)" == "abort: ChainIndex.NetworkUpgradeActivations failed; see grpc-errors.log" ]] \
  || fail "the schedule check accepted a schedule read that failed: $(schedule_outcome zinder-fails || true)"
[[ "$(schedule_outcome unanswered || true)" == "abort: the node's upgrade schedule could not be read" ]] \
  || fail "the schedule check accepted two schedule reads that failed: $(schedule_outcome unanswered || true)"

# Zinder reaches a tip only when ChainIndex, CompactTxStreamer, and
# ExplorerQuery all serve it and ExplorerQuery serves nothing above it.
tip_outcome() {
  local mode=$1
  (
    timeout_secs=${2:-1} zinder_pid=$$
    wallet() { [[ "$mode" != unanswered ]] || return 1; echo '{"visibleTipBlock": {"height": 3, "blockHash": "0a0b"}}'; }
    lightwalletd() { [[ "$mode" != unanswered ]] || return 1; echo '{"height": "3", "hash": "Cwo="}'; }
    explorer() {
      [[ "$mode" != unanswered ]] || return 1
      [[ "$(jq .block_height <<<"$2")" == 3 || "$mode" == ahead ]] || return 1
      echo '{"summary": {"height": 3, "blockHash": "0a0b"}}'
    }
    eval "$(extract_function hex_to_base64)"
    eval "$(extract_function wait_for_tip)"
    if wait_for_tip 3 0a0b 2>&1; then echo reached; fi
  )
}
[[ "$(tip_outcome served)" == reached ]] || fail "the tip wait did not accept a served tip: $(tip_outcome served)"
[[ "$(tip_outcome served 0)" == reached ]] \
  || fail "the tip wait expired before its first probe: $(tip_outcome served 0)"
[[ "$(tip_outcome unanswered)" == "Zinder did not serve tip 3 0a0b within 1s: ChainIndex=[] CompactTxStreamer=[] ExplorerQuery=[]" ]] \
  || fail "the tip wait accepted services that do not answer: $(tip_outcome unanswered)"
grep -q 'ExplorerQuery=\[0a0b, and a block at 4\]$' <<<"$(tip_outcome ahead)" \
  || fail "the tip wait accepted an Explorer that serves a block above the tip: $(tip_outcome ahead)"

# E16 checks mined version 7 transactions carrying a ZIP 233 NSM delta (bundle
# type 6, variant 0): exact mined bytes, v7 decoding, and paidFeeZat matching
# the fee bundle alone rather than folding in the NSM delta.
e16_outcome() {
  local mode=$1
  (
    work="$fixture_root/e16-$mode"
    mkdir -p "$work"
    declare -A not_run=()
    if [[ "$mode" == empty ]]; then
      echo '{"txid":"a","version":7,"index":1,"height":133,"hex_b64":"AA==","fee_delta":-10000,"nsm_delta":null}' \
        >"$work/v7-transactions.jsonl"
      echo '{}' >"$work/transaction-reads.json"
    else
      local fee_delta="-10000" paid_fee="10000"
      case "$mode" in
        populated) ;;
        fee-includes-nsm) paid_fee="510000" ;;
        zero-fee) fee_delta="null"; paid_fee="0" ;;
        zero-fee-includes-nsm) fee_delta="null"; paid_fee="500000" ;;
        zero-fee-omitted) fee_delta="null"; paid_fee="null" ;;
        positive-fee) fee_delta="100"; paid_fee="0" ;;
        missing-read) ;;
        *) fail "unknown e16_outcome mode: $mode" ;;
      esac
      jq -nc --argjson delta "$fee_delta" \
        '{txid:"a",version:7,index:1,height:133,hex_b64:"AA==",fee_delta:$delta,nsm_delta:-500000}' \
        >"$work/v7-transactions.jsonl"
      if [[ "$mode" == missing-read ]]; then
        echo '{"a": {"native": null, "detail": null}}' >"$work/transaction-reads.json"
      elif [[ "$paid_fee" == null ]]; then
        jq -nc '{a: {
          native: {location: {mined: {location: {blockHeight: 133, txIndexInBlock: 1}, rawTransactionBytes: "AA=="}}},
          detail: {facts: {version: {kind: "TRANSACTION_VERSION_KIND_V7"}}}
        }}' >"$work/transaction-reads.json"
      else
        jq -nc --arg fee "$paid_fee" '{a: {
          native: {location: {mined: {location: {blockHeight: 133, txIndexInBlock: 1}, rawTransactionBytes: "AA=="}}},
          detail: {facts: {version: {kind: "TRANSACTION_VERSION_KIND_V7"}}, paidFeeZat: $fee}
        }}' >"$work/transaction-reads.json"
      fi
    fi
    eval "$jq_definitions"
    tally() { printf 'tally %s %s\n%s' "$1" "$2" "$3"; }
    note() { printf 'note %s %s\n' "$1" "$2"; }
    eval "$(extract_function check_e16)"
    check_e16
    [[ -z "${not_run[E16]:-}" ]] || printf 'not_run E16 %s\n' "${not_run[E16]}"
  )
}
[[ "$(e16_outcome populated)" == "tally E16 4
note E16 1 ZIP 233 NSM transactions (500000 zat removed from circulation)" ]] \
  || fail "E16 rejected a valid ZIP 233 NSM transaction: $(e16_outcome populated)"
[[ "$(e16_outcome zero-fee)" == "tally E16 4
note E16 1 ZIP 233 NSM transactions (500000 zat removed from circulation)" ]] \
  || fail "E16 rejected a valid zero-fee ZIP 233 NSM transaction: $(e16_outcome zero-fee)"
grep -Fq 'a: ExplorerQuery.TransactionDetail paid_fee_zat 510000, node fee 10000 (nsm_delta -500000)' \
  <<<"$(e16_outcome fee-includes-nsm)" \
  || fail "E16 accepted a paid_fee_zat that folded in the NSM delta: $(e16_outcome fee-includes-nsm)"
grep -Fq 'a: ExplorerQuery.TransactionDetail paid_fee_zat 500000, node fee 0 (nsm_delta -500000)' \
  <<<"$(e16_outcome zero-fee-includes-nsm)" \
  || fail "E16 accepted a zero-fee NSM transaction whose paid_fee_zat folded in the NSM delta: $(e16_outcome zero-fee-includes-nsm)"
grep -Fq 'a: ExplorerQuery.TransactionDetail paid_fee_zat null, node fee 0 (nsm_delta -500000)' \
  <<<"$(e16_outcome zero-fee-omitted)" \
  || fail "E16 accepted a zero-fee NSM transaction with omitted paid_fee_zat: $(e16_outcome zero-fee-omitted)"
grep -Fq 'a: the node reports a positive fee delta 100' \
  <<<"$(e16_outcome positive-fee)" \
  || fail "E16 accepted a positive non-coinbase fee delta: $(e16_outcome positive-fee)"
grep -Fq 'a: ChainIndex.Transaction does not report it mined' <<<"$(e16_outcome missing-read)" \
  || fail "E16 accepted a missing ChainIndex.Transaction read: $(e16_outcome missing-read)"
grep -Fq 'a: ExplorerQuery.TransactionDetail failed' <<<"$(e16_outcome missing-read)" \
  || fail "E16 accepted a failed ExplorerQuery.TransactionDetail read: $(e16_outcome missing-read)"
[[ "$(e16_outcome empty)" == "not_run E16 the node chain holds no ZIP 233 NSM transaction" ]] \
  || fail "E16 did not mark an NSM-free chain as not run: $(e16_outcome empty)"

echo "verify-nu8-regtest checks passed"
