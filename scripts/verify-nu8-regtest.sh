#!/usr/bin/env bash
# Verifies a Zinder build against a running NU8 Regtest node, such as the one
# scripts/load-nu8-regtest-chain.sh loads.
#
# The script starts `zinder serve --preset explorer --full-blocks` from an
# empty data directory while the node sits below its NU8 activation, lets
# ingest follow the node across it one post-quantum block at a time, and
# compares Zinder's answers with the node's own JSON-RPC answers. It also runs
# the PostgreSQL light-wallet composition (`zinder index` and
# `zinder serve --readers-only`) against a throwaway PostgreSQL container in
# Docker and compares its node-forwarded address reads; E5 fails when that
# composition cannot start. At the final tip it checks the capability names
# and contract revision each native service advertises, ExplorerQuery.Search
# for every compared address, the Cipherscan rich list and transparent supply
# breakdown, and the displaced-block archive. The breakdown needs a wallet
# endpoint that serves chain value pools, which `zinder serve` does not run, so
# it is a documented gap there. It prints one line per expected outcome (E1 to
# E16), then each documented gap, and exits 1 when any outcome fails.
#
# The script changes the node's chain. It invalidates the blocks after NU8 and
# reconsiders them up to each block with post-quantum parts in turn, replaces
# the newest blocks that hold version 7 transactions and resubmits their
# transactions, replaces the newest blocks with a longer branch and then
# returns to them, and mines a few blocks. It reconsiders every block it
# invalidated before it exits. Use a disposable Regtest node whose chain funds
# and spends a post-quantum coin after NU8.
#
# Environment:
#   ZINDER_NODE__JSON_RPC_ADDR      node JSON-RPC URL on loopback (required)
#   ZINDER_NODE__INDEXER_GRPC_ADDR  plaintext node indexer URL (optional)
#   ZINDER_NODE__AUTH__METHOD       none (default), basic, or cookie, with
#                                   the matching ZINDER_NODE__AUTH__* fields
#   VERIFY_NU8_ZINDER_BIN           zinder binary (default: target/debug/zinder)
#   VERIFY_NU8_WORK_DIR             scratch directory, emptied first
#                                   (default: .tmp/verify-nu8-regtest)
#   VERIFY_NU8_PORT_BASE            first of fourteen free loopback ports
#                                   (default: 31400, below Linux's default
#                                   ephemeral range of 32768 to 60999, so
#                                   the script's own outgoing connections
#                                   cannot hold them)
#   VERIFY_NU8_TIMEOUT_SECS         longest wait for Zinder to reach a node
#                                   tip or mempool state (default: 180)
#   VERIFY_NU8_POSTGRES             1 (default) runs the PostgreSQL
#                                   light-wallet composition; 0 skips it
#   VERIFY_NU8_POSTGRES_IMAGE       PostgreSQL image for that composition
#                                   (default: postgres:17.6-alpine)
set -euo pipefail

if [[ "${1:-}" == -h || "${1:-}" == --help ]]; then
  sed -n '2,/^set -euo/p' "$0" | sed '$d; s/^# \{0,1\}//'
  exit 0
fi
[[ $# -eq 0 ]] || { echo >&2 "usage: $0 (configure with environment variables; see --help)"; exit 2; }

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
rpc_addr="${ZINDER_NODE__JSON_RPC_ADDR:?set ZINDER_NODE__JSON_RPC_ADDR to the NU8 Regtest node JSON-RPC URL}"
[[ "$rpc_addr" =~ ^http://(127\.0\.0\.1|localhost):[0-9]+/?$ ]] \
  || { echo >&2 "expected a loopback node URL, got $rpc_addr"; exit 2; }
zinder_bin="${VERIFY_NU8_ZINDER_BIN:-$repo_root/target/debug/zinder}"
work="${VERIFY_NU8_WORK_DIR:-$repo_root/.tmp/verify-nu8-regtest}"
port_base="${VERIFY_NU8_PORT_BASE:-31400}"
timeout_secs="${VERIFY_NU8_TIMEOUT_SECS:-180}"
postgres_wanted="${VERIFY_NU8_POSTGRES:-1}"
postgres_image="${VERIFY_NU8_POSTGRES_IMAGE:-postgres:17.6-alpine}"
proto="$repo_root/crates/zinder-proto/proto"
# Every compact pool, so CompactTxStreamer serves the transparent and
# post-quantum compact parts too.
all_pools='["TRANSPARENT","SAPLING","ORCHARD","IRONWOOD","PQ_TRANSPARENT"]'

for tool in curl jq grpcurl xxd base64 ss sha256sum python3; do
  command -v "$tool" >/dev/null \
    || { echo >&2 "$tool is required (install grpcurl with scripts/install-ci-tool.sh grpcurl)"; exit 2; }
done
[[ -x "$zinder_bin" ]] \
  || { echo >&2 "no zinder binary at $zinder_bin; run cargo build -p zinder or set VERIFY_NU8_ZINDER_BIN"; exit 2; }

# IngestControl enforces a bearer token. Zinder generates one for its own
# roles unless the operator sets it, so the script sets both IngestControl
# tokens to call IngestControl.ServerInfo itself.
random_token() { python3 -I -c 'import secrets; print(secrets.token_hex(32))'; }
ingest_control_token=$(random_token)
checkpoint_token=$(random_token)

ingest_port=$port_base
compat_port=$((port_base + 1))
query_port=$((port_base + 2))
explorer_port=$((port_base + 3))
cipherscan_port=$((port_base + 4))
ops_port=$((port_base + 8))
postgres_port=$((port_base + 10))
pg_writer_ops_port=$((port_base + 11))
pg_compat_port=$((port_base + 12))
pg_reader_ops_port=$((port_base + 13))
for port in "$ingest_port" "$compat_port" "$query_port" "$explorer_port" "$cipherscan_port" "$ops_port" \
  "$postgres_port" "$pg_writer_ops_port" "$pg_compat_port" "$pg_reader_ops_port"; do
  [[ -z "$(ss -ltnH "sport = :$port")" ]] \
    || { echo >&2 "port $port is in use; set VERIFY_NU8_PORT_BASE"; exit 2; }
done

marker="$work/.verify-nu8-regtest"
if [[ -d "$work" && -n "$(ls -A "$work")" && ! -e "$marker" ]]; then
  echo >&2 "refusing to empty $work, which this script did not create"
  exit 2
fi
rm -rf -- "${work:?}"
mkdir -p "$work/checkpoints"
touch "$marker"

curl_auth=()
case "${ZINDER_NODE__AUTH__METHOD:-none}" in
  none) ;;
  basic) curl_auth=(-u "${ZINDER_NODE__AUTH__USERNAME:?}:${ZINDER_NODE__AUTH__PASSWORD:?}") ;;
  cookie) curl_auth=(-u "$(cat "${ZINDER_NODE__AUTH__PATH:?}")") ;;
  *) echo >&2 "unsupported ZINDER_NODE__AUTH__METHOD"; exit 2 ;;
esac

# Converts hex to base64 for every "rev HEX" or "raw HEX" line on standard
# input and prints one JSON object keyed by "MODE:HEX". `rev` reverses the
# bytes first, which turns an RPC display-order hash into the protocol byte
# order of Zinder's byte fields. An empty HEX, such as an empty
# scriptPubKey, converts to an empty string.
base64_map_program='
import base64, json, sys
converted = {}
for line in sys.stdin:
    mode, _, text = line.rstrip("\n").partition(" ")
    data = bytes.fromhex(text)
    converted[mode + ":" + text] = base64.b64encode(data[::-1] if mode == "rev" else data).decode()
print(json.dumps(converted))
'

# Prints the post-quantum lookup string for each "SCHEME COMMITMENT_HEX" line
# on standard input: a ZIP 316 Revision 2 unified address holding one
# post-quantum receiver (typecode 0x04, the scheme byte, and the commitment),
# F4Jumbled and Bech32m-encoded under the HRP given as the first argument. The
# encoding is written here from the specifications rather than taken from
# Zinder; the node then confirms each string by answering for it.
pq_lookup_program='
import hashlib, sys
CHARSET = "qpzry9x8gf2tvdw0s3jn54khce6mua7l"
def polymod(values):
    generator = [0x3B6A57B2, 0x26508E6D, 0x1EA119FA, 0x3D4233DD, 0x2A1462B3]
    check = 1
    for value in values:
        top = check >> 25
        check = (check & 0x1FFFFFF) << 5 ^ value
        for bit in range(5):
            if (top >> bit) & 1:
                check ^= generator[bit]
    return check
def bech32m(hrp, payload):
    words, acc, bits = [], 0, 0
    for byte in payload:
        acc, bits = (acc << 8) | byte, bits + 8
        while bits >= 5:
            bits -= 5
            words.append((acc >> bits) & 31)
    if bits:
        words.append((acc << (5 - bits)) & 31)
    expanded = [ord(c) >> 5 for c in hrp] + [0] + [ord(c) & 31 for c in hrp]
    mod = polymod(expanded + words + [0] * 6) ^ 0x2BC830A3
    words += [(mod >> 5 * (5 - i)) & 31 for i in range(6)]
    return hrp + "1" + "".join(CHARSET[w] for w in words)
def xor(left, right):
    return bytes(a ^ b for a, b in zip(left, right))
def f4jumble(message):
    left_len = min(64, len(message) // 2)
    right_len = len(message) - left_len
    def h(i, u):
        return hashlib.blake2b(u, digest_size=left_len, person=b"UA_F4Jumble_H" + bytes([i, 0, 0])).digest()
    def g(i, u):
        out, j = b"", 0
        while len(out) < right_len:
            person = b"UA_F4Jumble_G" + bytes([i]) + j.to_bytes(2, "little")
            out, j = out + hashlib.blake2b(u, digest_size=64, person=person).digest(), j + 1
        return out[:right_len]
    a, b = message[:left_len], message[left_len:]
    x = xor(b, g(0, a))
    y = xor(a, h(0, x))
    d = xor(x, g(1, y))
    return xor(y, h(1, d)) + d
hrp = sys.argv[1]
for line in sys.stdin:
    scheme, commitment = line.split()
    receiver = bytes([0x04, 33, int(scheme)]) + bytes.fromhex(commitment)
    print(bech32m(hrp, f4jumble(receiver + hrp.encode().ljust(16, b"\0"))))
'

zinder_pid=""
pg_writer_pid=""
pg_reader_pid=""
pg_container=""
postgres_active=""
# Blocks this script invalidated and has not reconsidered yet, oldest first.
invalidated=()

# Stops process PID with SIGTERM, and with SIGKILL when it is still running
# 30 seconds later. A process that already exited is not an error.
stop_process() {
  local tries
  [[ -n "$1" ]] && kill -0 "$1" 2>/dev/null || return 0
  kill -TERM "$1" 2>/dev/null || true
  for ((tries = 0; tries < 30; tries++)); do
    kill -0 "$1" 2>/dev/null || break
    sleep 1
  done
  kill -KILL "$1" 2>/dev/null || true
  wait "$1" 2>/dev/null || true
}

# Restores the node first, so that a step that fails while stopping Zinder
# cannot leave blocks invalidated.
cleanup() {
  local status=$? index
  # A block invalidated later can sit on a branch an earlier one removed, so
  # reconsider them newest first.
  for ((index = ${#invalidated[@]} - 1; index >= 0; index--)); do
    rpc reconsiderblock "[\"${invalidated[index]}\"]" >/dev/null \
      || echo >&2 "could not reconsider block ${invalidated[index]}"
  done
  stop_process "$zinder_pid"
  stop_process "$pg_reader_pid"
  stop_process "$pg_writer_pid"
  if [[ -n "$pg_container" ]] && docker container inspect "$pg_container" >/dev/null 2>&1; then
    docker rm -f "$pg_container" >/dev/null 2>&1 || echo >&2 "could not remove container $pg_container"
  fi
  exit "$status"
}
trap cleanup EXIT

# Records the block before invalidating it, so cleanup reconsiders it even
# when the node applies the invalidation but its answer is lost.
invalidate() {
  invalidated+=("$1")
  rpc invalidateblock "[\"$1\"]" >/dev/null
}

reconsider() {
  local hash kept=()
  rpc reconsiderblock "[\"$1\"]" >/dev/null
  for hash in "${invalidated[@]}"; do
    [[ "$hash" == "$1" ]] || kept+=("$hash")
  done
  invalidated=("${kept[@]}")
}

# Calls a node JSON-RPC method and prints its compact JSON result. The request
# goes on standard input, because a transaction can be longer than one
# command-line argument may hold.
rpc() {
  local reply
  # Callers often run inside a command substitution, where errexit is off, so
  # a node that does not answer must fail here rather than print nothing.
  if ! reply=$(printf '{"jsonrpc":"2.0","id":1,"method":"%s","params":%s}' "$1" "${2:-[]}" \
    | curl -sS --max-time 120 "${curl_auth[@]}" -H 'content-type: application/json' \
      --data-binary @- "$rpc_addr") || [[ -z "$reply" ]]; then
    echo >&2 "node $1 failed: no answer from $rpc_addr"
    return 1
  fi
  if jq -e '(.error // null) != null' <<<"$reply" >/dev/null; then
    echo >&2 "node $1 failed: $(jq -c .error <<<"$reply")"
    return 1
  fi
  jq -c .result <<<"$reply"
}

# grpc PORT IMPORT_PATH PROTO METHOD BODY [HEADER]
# The body goes on standard input, because a batch of outpoints can be longer
# than one command-line argument may hold.
grpc() {
  local port=$1 import=$2 file=$3 method=$4 body=$5
  local -a header=()
  [[ -z "${6:-}" ]] || header=(-H "$6")
  grpcurl -plaintext -emit-defaults -max-time 60 -max-msg-sz 268435456 "${header[@]}" \
    -import-path "$import" -proto "$file" -d @ "127.0.0.1:$port" "$method" <<<"$body"
}

# Every request the script sends stays within the limit its method enforces,
# however long the node chain grows: a request that names blocks or outpoints
# goes out in batches (in_batches), and a paged method is read page by page
# (pages).

# in_batches SIZE FIRST LAST COMMAND [ARG...] runs COMMAND ARG... START END for
# each run of at most SIZE consecutive numbers from FIRST to LAST, in order.
# It runs every batch and fails if any failed.
in_batches() {
  local size=$1 first=$2 last=$3 start status=0
  shift 3
  for ((start = first; start <= last; start += size)); do
    "$@" "$start" $((start + size - 1 < last ? start + size - 1 : last)) || status=1
  done
  return "$status"
}

# pages FIELD NEXT BODY COMMAND [ARG...] reads every page of a paged method.
# It runs COMMAND ARG... BODY, then runs it again with FIELD in BODY set to the
# cursor that the jq filter NEXT finds in the page just read, until NEXT finds
# none. It prints each page's messages as one JSON array per line, and fails
# when a read fails or a page hands back the cursor that asked for it.
pages() {
  local field=$1 next=$2 body=$3 cursor="" previous page
  shift 3
  while :; do
    page=$("$@" "$(jq -c --arg f "$field" --arg c "$cursor" 'if $c == "" then . else .[$f] = $c end' \
      <<<"$body")" | jq -sc .) || return 1
    printf '%s\n' "$page"
    previous=$cursor
    cursor=$(jq -r "($next) // empty" <<<"$page")
    [[ -n "$cursor" ]] || return 0
    [[ "$cursor" != "$previous" ]] || { echo >&2 "$*: a page repeated its cursor $cursor"; return 1; }
  done
}

# wallet METHOD BODY calls METHOD on the native query listener: the
# transparent-address methods on WalletIndex, and every other method on
# ChainIndex.
wallet() {
  case "$1" in
    Transparent*)
      grpc "$query_port" "$proto" zinder/v1/wallet/wallet.proto "zinder.v1.wallet.WalletIndex/$1" "$2" ;;
    *) grpc "$query_port" "$proto" zinder/v1/chain/chain.proto "zinder.v1.chain.ChainIndex/$1" "$2" ;;
  esac
}
# wallet_range METHOD FROM TO streams a ChainIndex block range method from
# height FROM to TO in requests of at most 1,000 blocks, the longest range
# ChainIndex accepts.
wallet_range() { in_batches 1000 "$2" "$3" wallet_block_range "$1"; }
wallet_block_range() { wallet "$1" "{\"start_height\":$2,\"end_height\":$3}"; }
explorer() { grpc "$explorer_port" "$proto" zinder/v1/explorer/explorer.proto "zinder.v1.explorer.ExplorerQuery/$1" "$2"; }
ingest_control() {
  grpc "$ingest_port" "$proto" zinder/v1/ingest/ingest.proto "zinder.v1.ingest.IngestControl/$1" "$2" \
    "authorization: Bearer $ingest_control_token"
}
# An HTTP error status fails the request, and its body still prints.
cipherscan() { curl -sS --fail-with-body --max-time 60 "http://127.0.0.1:$cipherscan_port$1"; }
# lightwalletd PORT METHOD BODY
lightwalletd_at() {
  grpc "$1" "$proto/compat/lightwalletd" service.proto "cash.z.wallet.sdk.rpc.CompactTxStreamer/$2" "$3"
}
lightwalletd() { lightwalletd_at "$compat_port" "$@"; }

# Prints the gRPC status name of a lightwalletd call on PORT, such as OK or
# Unimplemented.
lightwalletd_status() {
  local output
  if output=$(lightwalletd_at "$1" "$2" "$3" 2>&1); then
    echo OK
  else
    sed -n 's/^ *Code: //p' <<<"$output" | head -1
  fi
}

block_hash_at() { rpc getblockhash "[$1]" | jq -r .; }

# Prints the node tip as "HEIGHT HASH".
node_tip() { rpc getblockchaininfo | jq -r '"\(.blocks) \(.bestblockhash)"'; }

hex_to_base64() {
  local hex=$2
  [[ $1 == rev ]] && hex=$(fold -w2 <<<"$hex" | tac | tr -d '\n')
  xxd -r -p <<<"$hex" | base64 -w0
}

base64_map() { python3 -I -c "$base64_map_program"; }

# Prints the base64 of SHA-256 over the hex preimage.
sha256_base64() { xxd -r -p <<<"$1" | sha256sum | cut -d' ' -f1 | xxd -r -p | base64 -w0; }

# Outcome bookkeeping. Every check passes or records a mismatch with its
# evidence; an outcome with no check is a failure, never a pass.
declare -A checks=() failures=() not_run=() notes=() gaps=()
outcome_ids=(E1 E2 E3 E4 E5 E6 E7 E8 E9 E10 E11 E12 E13 E14 E15 E16)
passed() { checks[$1]=$(( ${checks[$1]:-0} + ${2:-1} )); }
mismatch() {
  local id=$1
  shift
  checks[$id]=$(( ${checks[$id]:-0} + 1 ))
  failures[$id]=$(( ${failures[$id]:-0} + 1 ))
  printf '  %s mismatch: %s\n' "$id" "$*" | tee -a "$work/mismatches.log"
}
# Records each line of `lines` as a mismatch and the rest of `total` checks
# as passes.
tally() {
  local id=$1 total=$2 lines=$3 line count=0
  while IFS= read -r line; do
    [[ -n "$line" ]] || continue
    mismatch "$id" "$line"
    count=$((count + 1))
  done <<<"$lines"
  (( count >= total )) || passed "$id" $((total - count))
}
# compared CONTEXT COMMAND [ARG...] prints the mismatch lines that COMMAND
# prints, and one more when COMMAND fails. A comparison that cannot read its
# answers, such as jq given a failed or malformed one, then fails its check
# instead of printing nothing and passing it.
compared() {
  local context=$1
  shift
  "$@" || echo "$context: the comparison could not read its answers"
}
note() { notes[$1]="${notes[$1]:+${notes[$1]}; }$2"; }
# Records behavior the documentation states as a known limit. It never fails.
documented_gap() { gaps[$1]="${gaps[$1]:+${gaps[$1]}; }$2"; }
step() { printf '== %s\n' "$*"; }

report() {
  local id status=0
  step "outcomes"
  for id in "${outcome_ids[@]}"; do
    if (( ${failures[$id]:-0} > 0 )); then
      echo "$id fail: ${failures[$id]} of ${checks[$id]} checks failed${notes[$id]:+; ${notes[$id]}}"
      status=1
    elif (( ${checks[$id]:-0} > 0 )); then
      echo "$id pass: ${checks[$id]} checks${notes[$id]:+; ${notes[$id]}}"
    elif [[ -n "${not_run[$id]:-}" ]]; then
      echo "$id not run: ${not_run[$id]}"
    else
      echo "$id fail: no check ran"
      status=1
    fi
    [[ -z "${gaps[$id]:-}" ]] || echo "$id documented gap: ${gaps[$id]}"
  done
  echo "Zinder log: $work/zinder.log"
  return "$status"
}

abort() {
  echo >&2 "$*"
  report || true
  exit 1
}

# Waits until ChainIndex, CompactTxStreamer, and ExplorerQuery all serve the
# block HASH at HEIGHT as the tip, and the Explorer serves no block above it.
wait_for_tip() {
  local height=$1 hash=$2 deadline=$((SECONDS + timeout_secs))
  local wallet_tip="" lightwalletd_tip="" explorer_tip="" want_lightwalletd
  want_lightwalletd="$height $(hex_to_base64 rev "$hash")"
  # Probe before checking the deadline: SECONDS counts whole seconds, so a
  # short timeout can expire before the first probe runs.
  while :; do
    kill -0 "$zinder_pid" 2>/dev/null || { echo >&2 "zinder exited; see $work/zinder.log"; return 1; }
    wallet_tip=$(wallet VisibleTipBlock '{}' 2>/dev/null \
      | jq -r '"\(.visibleTipBlock.height) \(.visibleTipBlock.blockHash)"') || wallet_tip=""
    lightwalletd_tip=$(lightwalletd GetLatestBlock '{}' 2>/dev/null | jq -r '"\(.height) \(.hash)"') \
      || lightwalletd_tip=""
    explorer_tip=$(explorer BlockDetail "{\"block_height\":$height}" 2>/dev/null | jq -r .summary.blockHash) \
      || explorer_tip=""
    if explorer BlockDetail "{\"block_height\":$((height + 1))}" >/dev/null 2>&1; then
      explorer_tip="$explorer_tip, and a block at $((height + 1))"
    fi
    if [[ "$wallet_tip" == "$height $hash" && "$lightwalletd_tip" == "$want_lightwalletd" \
      && "$explorer_tip" == "$hash" ]]; then
      return 0
    fi
    (( SECONDS < deadline )) || break
    sleep 1
  done
  echo >&2 "Zinder did not serve tip $height $hash within ${timeout_secs}s:" \
    "ChainIndex=[$wallet_tip] CompactTxStreamer=[$lightwalletd_tip] ExplorerQuery=[$explorer_tip]"
  return 1
}

# Waits until the PostgreSQL light-wallet reader serves the block HASH at
# HEIGHT as its tip. A composition that falls behind is reported once under
# ID and left out of later checks.
wait_for_postgres_tip() {
  local id=$1 height=$2 hash=$3 want served="" deadline=$((SECONDS + timeout_secs))
  [[ -n "$postgres_active" ]] || return 1
  want="$height $(hex_to_base64 rev "$hash")"
  while (( SECONDS < deadline )); do
    if ! kill -0 "$pg_writer_pid" 2>/dev/null || ! kill -0 "$pg_reader_pid" 2>/dev/null; then
      served="a process exited; see $work/pg-index.log and $work/pg-serve.log"
      break
    fi
    served=$(lightwalletd_at "$pg_compat_port" GetLatestBlock '{}' 2>/dev/null \
      | jq -r '"\(.height) \(.hash)"') || served=""
    [[ "$served" != "$want" ]] || { passed "$id"; return 0; }
    sleep 1
  done
  mismatch "$id" "PostgreSQL light-wallet CompactTxStreamer.GetLatestBlock is [$served], node tip $height $hash; its later checks are skipped"
  postgres_active=""
  return 1
}

# Waits until Zinder serves the node's current tip; records a check for ID.
follow_node() {
  local id=$1 context=$2 height hash
  read -r height hash <<<"$(node_tip)"
  if wait_for_tip "$height" "$hash"; then
    passed "$id"
  else
    mismatch "$id" "$context: Zinder did not reach the node tip $height $hash"
  fi
  [[ -z "$postgres_active" ]] || wait_for_postgres_tip "$id" "$height" "$hash" || true
}

# Prints nothing while the supervisor runs and reports itself ready, every
# required role is ready, and no role reports an upgrade hold; otherwise
# prints what is wrong.
readiness_problem() {
  local ready
  kill -0 "$zinder_pid" 2>/dev/null || { echo "the zinder supervisor exited"; return; }
  ready=$(curl -sS --max-time 10 "http://127.0.0.1:$ops_port/readyz") || { echo "no /readyz answer"; return; }
  jq -r '(.roles // []) as $roles
    | if .status == "ready"
        and all($roles[]; (.ready or (.required | not)) and .cause != "upgrade_not_decodable") then empty
      else "readiness: \(.status) in \(.phase); " + ([$roles[] | "\(.role)=\(.state)/\(.cause // "none")"] | join(", "))
      end' <<<"$ready" 2>/dev/null || echo "an unreadable /readyz answer: $(head -c 300 <<<"$ready")"
}

# Passes when the readiness problem clears within ten seconds.
check_ready() {
  local problem attempt
  for attempt in 1 2 3 4 5 6 7 8 9 10; do
    problem=$(readiness_problem)
    [[ -n "$problem" ]] || { passed "$1"; return; }
    (( attempt == 10 )) || sleep 1
  done
  mismatch "$1" "$2: $problem"
}

start_zinder() {
  local -a settings=(
    ZINDER_NETWORK__NAME=zcash-regtest
    ZINDER_NODE__AUTH__METHOD="${ZINDER_NODE__AUTH__METHOD:-none}"
    ZINDER_INGEST_CONTROL__LISTEN_ADDR="127.0.0.1:$ingest_port"
    ZINDER_INGEST_CONTROL__ADDR="http://127.0.0.1:$ingest_port"
    ZINDER_INGEST_CONTROL__BEARER_TOKEN="$ingest_control_token"
    ZINDER_INGEST_CONTROL__CHECKPOINT_BEARER_TOKEN="$checkpoint_token"
    ZINDER_COMPAT__LISTEN_ADDR="127.0.0.1:$compat_port"
    ZINDER_COMPAT__STALE_TIP_LIMIT_MS=0
    ZINDER_QUERY__LISTEN_ADDR="127.0.0.1:$query_port"
    ZINDER_EXPLORER__LISTEN_ADDR="127.0.0.1:$explorer_port"
    ZINDER_EXPLORER__WALLET_QUERY_ENDPOINT="http://127.0.0.1:$query_port"
    ZINDER_CIPHERSCAN__LISTEN_ADDR="127.0.0.1:$cipherscan_port"
    ZINDER_CIPHERSCAN__EXPLORER_QUERY_ENDPOINT="http://127.0.0.1:$explorer_port"
    ZINDER_CIPHERSCAN__WALLET_QUERY_ENDPOINT="http://127.0.0.1:$query_port"
    ZINDER_OPS__LISTEN_ADDR="127.0.0.1:$ops_port"
    ZINDER_MATERIALIZER__MIN_FREE_BYTES=1073741824
  )
  env "${settings[@]}" "$zinder_bin" serve --preset explorer --full-blocks --data-dir "$work/data" \
    >"$work/zinder.log" 2>&1 &
  zinder_pid=$!
}

# Records why the requested PostgreSQL composition did not start. Its checks
# then never run, so E5 fails.
postgres_did_not_start() {
  postgres_problem=$1
  mismatch E5 "the PostgreSQL light-wallet composition did not start: $1"
}

# Starts a throwaway PostgreSQL container, the light-wallet writer
# (`zinder index`), and its stateless reader (`zinder serve --readers-only`).
# Sets `postgres_problem` to the reason when it does not.
start_postgres_composition() {
  local url attempt
  [[ "$postgres_wanted" == 1 ]] || { postgres_problem="VERIFY_NU8_POSTGRES=$postgres_wanted"; return; }
  command -v docker >/dev/null || { postgres_did_not_start "docker is not installed"; return; }
  pg_container="zinder-verify-nu8-postgres-$postgres_port"
  docker rm -f "$pg_container" >/dev/null 2>&1 || true
  if ! docker run -d --name "$pg_container" -e POSTGRES_USER=zinder -e POSTGRES_PASSWORD=zinder \
    -e POSTGRES_DB=zinder -p "127.0.0.1:$postgres_port:5432" "$postgres_image" >/dev/null 2>"$work/postgres.log"; then
    postgres_did_not_start "docker run $postgres_image failed: $(tr '\n' ' ' <"$work/postgres.log")"
    return
  fi
  # The image's first-run server listens only on a socket, so wait for TCP.
  for attempt in $(seq 1 60); do
    docker exec "$pg_container" pg_isready -h 127.0.0.1 -U zinder -d zinder >/dev/null 2>&1 && break
    (( attempt < 60 )) || { postgres_did_not_start "PostgreSQL did not accept connections within 60s"; return; }
    sleep 1
  done
  url="postgres://zinder:zinder@127.0.0.1:$postgres_port/zinder"
  local -a common=(
    ZINDER_NETWORK__NAME=zcash-regtest
    ZINDER_NODE__AUTH__METHOD="${ZINDER_NODE__AUTH__METHOD:-none}"
    ZINDER_STORAGE__ENGINE=postgres
    ZINDER_STORAGE__POSTGRES__SSL_MODE=disable
    ZINDER_STORAGE__SEGMENT_STORE__BACKEND=fs
    ZINDER_STORAGE__SEGMENT_STORE__PATH="$work/pg-segments"
  )
  mkdir -p "$work/pg-segments"
  env "${common[@]}" ZINDER_STORAGE__POSTGRES__WRITE_URL="$url" \
    ZINDER_OPS__LISTEN_ADDR="127.0.0.1:$pg_writer_ops_port" \
    "$zinder_bin" index --preset light-wallet --data-dir "$work/pg-index" >"$work/pg-index.log" 2>&1 &
  pg_writer_pid=$!
  env "${common[@]}" ZINDER_STORAGE__POSTGRES__READ_URL="$url" \
    ZINDER_COMPAT__LISTEN_ADDR="127.0.0.1:$pg_compat_port" ZINDER_COMPAT__STALE_TIP_LIMIT_MS=0 \
    ZINDER_OPS__LISTEN_ADDR="127.0.0.1:$pg_reader_ops_port" \
    "$zinder_bin" serve --readers-only --preset light-wallet --data-dir "$work/pg-serve" \
    >"$work/pg-serve.log" 2>&1 &
  pg_reader_pid=$!
  postgres_active=1
}

# Writes the node's blocks FROM to TO (default: genesis to the tip) to FILE,
# one JSON line per block, with every byte field Zinder serves converted to
# base64. `compact` counts the parts a compact transaction carries in both mined
# blocks and `CompactTxStreamer.GetMempoolTx`: script and post-quantum inputs
# and outputs, Sapling spends and outputs, and Orchard and Ironwood actions.
snapshot_node_chain() {
  local out=$1 from=${2:-0} to=${3:-} height hash block="$1.block"
  [[ -n "$to" ]] || to=$(rpc getblockcount) || return 1
  : >"$out"
  # Blocks and their maps can exceed the kernel's limit on one argument, so
  # they pass through files. Each read returns on failure, because callers
  # run this in a command substitution, where errexit is off.
  for ((height = from; height <= to; height++)); do
    hash=$(block_hash_at "$height") || return 1
    rpc getblock "[\"$hash\",0]" >"$block.raw" || return 1
    rpc getblock "[\"$hash\",2]" | jq -c '
      def fee_delta:
        [(.valuePoolDeltas // [])[] | select(.bundleType == 5 and .bundleVariant == 0) | .valueZat]
        | if length > 1 then error("duplicate ZIP 248 fee bundle") else .[0] end;
      def nsm_delta:
        [(.valuePoolDeltas // [])[] | select(.bundleType == 6 and .bundleVariant == 0) | .valueZat]
        | if length > 1 then error("duplicate ZIP 233 NSM bundle")
          elif length == 1 and .[0] > 0 then error("positive ZIP 233 NSM delta")
          else .[0] end;
      def transaction_hex:
        if .version == 7 and (.hex | ascii_downcase | startswith("0700008020a38787") | not)
        then error("version 7 transaction lacks the ZIP 248 group ID: \(.txid)")
        else .hex end;
      {height, hash, txs: [.tx | to_entries[] | .key as $index | .value | {
        index: $index, txid, version, hex: transaction_hex,
        script_input_count: ((.vin // []) | length),
        vin: [(.vin // [])[] | select(has("txid")) | {txid, vout}],
        vout: [(.vout // [])[] | {n, value: .valueZat, script: .scriptPubKey.hex,
          address: ((.scriptPubKey.addresses // [])[0])}],
        pqvin: [(.pqvin // [])[] | {txid, vout}],
        pqvout: [(.pqvout // [])[] | {n, value: .valueZat, format, scheme, commitment}],
        fee_delta: fee_delta,
        nsm_delta: nsm_delta,
        ironwood: ((.ironwood.actions // []) | length),
        shielded: (((.vShieldedSpend // []) | length) + ((.vShieldedOutput // []) | length)
          + ((.orchard.actions // []) | length))}
        | .compact = ((.vin | length) + (.vout | length) + (.pqvin | length) + (.pqvout | length)
            + .shielded + .ironwood)]}' >"$block.json" \
      || return 1
    { jq -r '"raw \(.)"' "$block.raw"; jq -r '"rev \(.hash)", (.txs[] | "rev \(.txid)", "raw \(.hex)",
        (.vin[] | "rev \(.txid)"), (.vout[] | "raw \(.script)"),
        (.pqvin[] | "rev \(.txid)"), (.pqvout[] | "raw \(.commitment)"))' \
        "$block.json"; } | base64_map >"$block.map" || return 1
    jq -c --slurpfile maps "$block.map" --slurpfile raws "$block.raw" '
      $maps[0] as $m
      | .raw_b64 = $m["raw:\($raws[0])"]
      | .hash_b64 = $m["rev:\(.hash)"]
      | .txs |= map(.txid_b64 = $m["rev:\(.txid)"] | .hex_b64 = $m["raw:\(.hex)"]
          | .vin |= map(.txid_b64 = $m["rev:\(.txid)"])
          | .vout |= map(.script_b64 = $m["raw:\(.script)"])
          | .pqvin |= map(.txid_b64 = $m["rev:\(.txid)"])
          | .pqvout |= map(.commitment_b64 = $m["raw:\(.commitment)"]))' "$block.json" >>"$out" \
      || return 1
  done
  rm -f "$block.raw" "$block.json" "$block.map"
  # Every block the node served, for the displaced-block archive check.
  jq -c '{hash, height, txids: [.txs[].txid], coinbase: (.txs[0] | {vout, pqvout})}' "$out" \
    >>"$work/node-blocks-seen.jsonl"
}

# Compares each block in SNAPSHOT above genesis with ChainIndex.FullBlocksInRange
# (hash and raw bytes) and ExplorerQuery.BlockDetail (hash and transaction IDs).
# Zinder stores genesis as the build predecessor, not as a block, so the
# genesis check is the parent hash of block 1.
compare_chain() {
  local id=$1 snapshot=$2 from to height lines total
  from=$(jq -s 'map(.height) | min | if . < 1 then 1 else . end' "$snapshot")
  to=$(jq -s 'map(.height) | max' "$snapshot")
  wallet_range FullBlocksInRange "$from" "$to" 2>>"$work/grpc-errors.log" \
    | jq -c 'select(.fullBlock != null) | .fullBlock
      | {height, hash: .blockHash, parent: .parentBlockHash, raw: .payloadBytes}' >"$work/full-blocks.jsonl" \
    || mismatch "$id" "ChainIndex.FullBlocksInRange from $from to $to failed; see grpc-errors.log"
  for ((height = from; height <= to; height++)); do
    explorer BlockDetail "{\"block_height\":$height}" \
      | jq -c --argjson h "$height" '{height: $h, hash: .summary.blockHash, txids: .transactionIds}' \
      || jq -nc --argjson h "$height" '{height: $h, error: true}'
  done >"$work/explorer-blocks.jsonl" 2>>"$work/grpc-errors.log"
  # shellcheck disable=SC2016 # a jq program, not a shell expansion
  lines=$(compared "blocks $from to $to" jq -rn --slurpfile node "$snapshot" \
    --slurpfile full "$work/full-blocks.jsonl" --slurpfile detail "$work/explorer-blocks.jsonl" \
    --argjson from "$from" '
    INDEX($full[]; .height) as $f | INDEX($detail[]; .height) as $d | INDEX($node[]; .height) as $n
    | $node[] | select(.height >= $from) | .height as $h | ($h | tostring) as $k | [.txs[].txid] as $ids
    | (if $f[$k] == null then "height \($h): ChainIndex.FullBlocksInRange omitted the block"
       elif $f[$k].hash != .hash then
         "height \($h): ChainIndex.FullBlocksInRange hash \($f[$k].hash), node getblock \(.hash)"
       elif $f[$k].raw != .raw_b64 then
         "height \($h): ChainIndex.FullBlocksInRange bytes differ from node getblock verbosity 0"
       elif $h == 1 and $n["0"] != null and $f[$k].parent != $n["0"].hash then
         "height 1: ChainIndex.FullBlocksInRange parent \($f[$k].parent), node genesis \($n["0"].hash)"
       else empty end),
      (if ($d[$k] // {error: true}).error then "height \($h): ExplorerQuery.BlockDetail failed"
       elif $d[$k].hash != .hash then
         "height \($h): ExplorerQuery.BlockDetail hash \($d[$k].hash), node getblock \(.hash)"
       elif $d[$k].txids != $ids then
         "height \($h): ExplorerQuery.BlockDetail transaction_ids \($d[$k].txids), node getblock tx \($ids)"
       else empty end)')
  total=$((2 * (to - from + 1)))
  tally "$id" "$total" "$lines"
}

# E1: the node schedules NU8 and its chain funds and spends a post-quantum coin.
check_e1() {
  local counts
  counts=$(jq -sc --argjson a "$activation" '[.[] | select(.height >= $a) | .txs[]] as $txs
    | {version_7: ([$txs[] | select(.version == 7 and .index > 0)] | length),
       pqvout: ([$txs[].pqvout[]] | length), pqvin: ([$txs[].pqvin[]] | length),
       nsm: ([$txs[] | select(.nsm_delta != null)] | length)}' "$snapshot")
  if jq -e '.version_7 > 0 and .pqvout > 0 and .pqvin > 0' <<<"$counts" >/dev/null; then
    passed E1
    note E1 "NU8 at $activation; $(jq -r '"\(.version_7) version 7 transactions, \(.pqvout) post-quantum outputs, \(.pqvin) post-quantum inputs, \(.nsm) ZIP 233 NSM transactions"' <<<"$counts")"
  else
    mismatch E1 "the node chain after NU8 holds $counts; expected a funded and spent post-quantum coin"
  fi
}

# Fails loudly when Zinder's upgrade schedule differs from the node's.
check_activation_schedule() {
  local node zinder
  node=$(rpc getblockchaininfo | jq -c '
    def hex2int: ascii_downcase | explode
      | reduce .[] as $c (0; . * 16 + (if $c >= 97 then $c - 87 else $c - 48 end));
    [.upgrades | to_entries[] | {name: .value.name, branch: (.key | hex2int), height: .value.activationheight}]
    | sort_by(.height, .name)') && [[ -n "$node" ]] || abort "the node's upgrade schedule could not be read"
  zinder=$(wallet NetworkUpgradeActivations '{}' 2>>"$work/grpc-errors.log" | jq -c '
    [.activations[] | {name, branch: .consensusBranchId, height: .activationHeight}] | sort_by(.height, .name)') \
    && [[ -n "$zinder" ]] || abort "ChainIndex.NetworkUpgradeActivations failed; see grpc-errors.log"
  if [[ "$node" != "$zinder" ]]; then
    abort "Zinder serves upgrade schedule $zinder but the node reports $node"
  fi
  echo "Zinder and the node agree on the upgrade schedule: $node"
}

# Writes the addresses to compare, one JSON line each: every post-quantum key
# a post-quantum output of the node chain pays, named by its lookup string,
# and every script address that a transaction with post-quantum parts pays or
# spends from. `lock_hash` follows the documented tagged hash: SHA-256 of 0x01,
# the format, the scheme, and the commitment, or of 0x00 and the script.
collect_addresses() {
  # Zinder runs on Regtest here. The node reports Regtest as chain `test`, so
  # the HRP cannot come from getblockchaininfo.
  local hrp=turegtest keys lookups scripts
  keys=$(jq -r '.txs[].pqvout[] | select(.format == 0) | "\(.scheme) \(.commitment)"' "$snapshot" | sort -u)
  [[ -n "$keys" ]] || abort "the node chain pays no post-quantum key of format 0"
  lookups=$(python3 -I -c "$pq_lookup_program" "$hrp" <<<"$keys")
  paste -d' ' <(echo "$keys") <(echo "$lookups") | while read -r scheme commitment lookup; do
    jq -nc --arg a "$lookup" --argjson s "$scheme" --arg c "$commitment" \
      --arg c64 "$(hex_to_base64 raw "$commitment")" \
      --arg h "$(sha256_base64 "0100$(printf '%02x' "$scheme")$commitment")" \
      '{address: $a, kind: "post_quantum", lock: {format: 0, scheme: $s, commitment: $c64},
        commitment_hex: $c, lock_hash: $h}'
  done >"$work/addresses.jsonl"
  scripts=$(jq -sc '[.[].txs[]] as $txs | INDEX($txs[]; .txid) as $by_id
    | [$txs[] | select((.pqvin | length) + (.pqvout | length) > 0)
       | (.vout[], (.vin[] | . as $in | $by_id[$in.txid].vout[] | select(.n == $in.vout)))
       | select(.address != null) | {address, script}] | unique' "$snapshot")
  jq -c '.[]' <<<"$scripts" | while read -r entry; do
    jq -c --arg h "$(sha256_base64 "00$(jq -r .script <<<"$entry")")" \
      '{address, kind: "script", script_b64: null, script, lock_hash: $h}' <<<"$entry"
  done >>"$work/addresses.jsonl"
  # Script bytes in base64 for the lock checks.
  jq -r 'select(.kind == "script") | "raw \(.script)"' "$work/addresses.jsonl" | base64_map >"$work/address-scripts.json"
  jq -c --slurpfile m "$work/address-scripts.json" \
    'if .kind == "script" then .script_b64 = $m[0]["raw:\(.script)"] else . end' "$work/addresses.jsonl" \
    >"$work/addresses.tmp" && mv "$work/addresses.tmp" "$work/addresses.jsonl"
  echo "addresses: $(jq -s '[.[] | select(.kind == "post_quantum")] | length' "$work/addresses.jsonl") post-quantum," \
    "$(jq -s '[.[] | select(.kind == "script")] | length' "$work/addresses.jsonl") script"
}

# Writes the node's view at its current tip to DIR: blocks from the NU8
# activation to the tip (as snapshot_node_chain writes them) and an index of
# every block hash and transaction location from height 1.
refresh_node_view() {
  local dir=$1
  mkdir -p "$dir"
  snapshot_node_chain "$dir/chain.jsonl" "$activation" || return 1
  jq -n --slurpfile below "$work/node-blocks-below.jsonl" --slurpfile above "$dir/chain.jsonl" '
    {heights: ([$below[], $above[]] | map({key: (.height | tostring), value: .hash}) | from_entries),
     txs: ([$below[] | .height as $h | .hash as $b | .tx | to_entries[]
             | {key: .value, value: {height: $h, index: .key, hash: $b}}]
           + [$above[] | .height as $h | .hash as $b | .txs[]
             | {key: .txid, value: {height: $h, index, hash: $b, hex_b64}}]) | from_entries}' >"$dir/index.json"
}

# Prints the node's answers for one address: getaddressbalance,
# getaddressutxos, and getaddresstxids, and getaddresstxids from FROM to TO.
# Answers pass between programs on pipes and in files, because a wide
# address's answers can exceed the kernel's limit on one argument.
node_address() {
  local address=$1 from=$2 to=$3 params
  params=$(jq -nc --arg a "$address" '[{addresses: [$a]}]')
  {
    rpc getaddressbalance "$params" || exit 1
    rpc getaddressutxos "$params" || exit 1
    rpc getaddresstxids "$params" || exit 1
    rpc getaddresstxids "$(jq -nc --arg a "$address" --argjson f "$from" --argjson t "$to" \
      '[{addresses: [$a], start: $f, end: $t}]')" || exit 1
  } | jq -sc '{balance: .[0].balance, received: .[0].received, txids: .[2], recent_txids: .[3],
      utxos: [.[1][] | {txid, index: .outputIndex, value: .satoshis, height, script}]}'
}

# Prints WalletIndex.TransparentAddressTxIdsInRange for SELECTOR up to END,
# following every page, with the tip of each page.
native_history() {
  local selector=$1 end=$2
  pages from_cursor '[.[] | .item // empty] | last | .cursor' \
    "$(jq -nc --argjson s "$selector" --argjson e "$end" '{address: $s, end_height: $e}')" \
    wallet TransparentAddressTxIdsInRange \
    | jq -sc '{tips: ([.[][] | .header // empty | .chainEpoch.visibleTip] | unique),
        items: [.[][] | .item // empty]}'
}

# Prints ExplorerQuery.TransparentAddressActivity for ADDRESS up to END,
# following every page.
explorer_activity() {
  local address=$1 end=$2
  pages from_cursor '.[0].nextCursor' \
    "$(jq -nc --arg a "$address" --argjson e "$end" '{address: {address: $a}, end_height: $e}')" \
    explorer TransparentAddressActivity \
    | jq -sc 'map(.[0]) | {tips: ([.[] | .freshness.chainView.chainEpoch.visibleTip] | unique),
        indexed: ([.[] | .freshness.chainView.materializedViews.indexedHeight] | unique),
        summary: .[0].summary, entries: [.[].entries[] | {transactionId, blockHeight}]}'
}

# Prints Zinder's native and Explorer answers for one address record.
zinder_address() {
  local record=$1 end=$2 address selector by_lock
  address=$(jq -r .address <<<"$record")
  selector=$(jq -c '{address}' <<<"$record")
  by_lock=$(jq -c '{lock_hash}' <<<"$record")
  {
    wallet TransparentAddressBalances "$(jq -nc --argjson s "$selector" '{addresses: [$s]}')" \
      | jq -c '{tip: .chainView.chainEpoch.visibleTip, value: (.confirmedZat | tonumber)}' || exit 1
    wallet TransparentAddressBalances "$(jq -nc --argjson s "$by_lock" '{addresses: [$s]}')" \
      | jq -c '{tip: .chainView.chainEpoch.visibleTip, value: (.confirmedZat | tonumber)}' || exit 1
    wallet TransparentAddressUnspentOutputs "$(jq -nc --argjson s "$selector" '{address: $s}')" \
      | jq -sc '{tips: [.[] | .header // empty | .chainEpoch.visibleTip], items: [.[] | .item // empty]}' \
      || exit 1
    native_history "$selector" "$end" || exit 1
    explorer_activity "$address" "$end" || exit 1
  } | jq -sc '{balance: .[0], by_lock: .[1], utxos: .[2], history: .[3], activity: .[4]}'
}

# Prints CompactTxStreamer.GetAddressUtxos on PORT for ADDRESS as one array.
# One unary answer holds at most 100,000 outputs and only whole heights, so
# each page asks for up to that many from the height after the last one the
# previous page held, until a page holds none.
lightwalletd_address_utxos() {
  local port=$1 address=$2
  pages startHeight '.[0].addressUtxos | if length == 0 then null else last.height | tonumber + 1 end' \
    "$(jq -nc --arg a "$address" '{addresses: [$a], maxEntries: 100000}')" \
    lightwalletd_at "$port" GetAddressUtxos \
    | jq -sc '[.[][].addressUtxos[]]'
}

# Prints a lightwalletd composition's answers for one address: both
# balance methods, both unspent-output methods, and both history methods from
# FROM to END.
lightwalletd_address() {
  local port=$1 address=$2 from=$3 end=$4 filter
  filter=$(jq -nc --arg a "$address" --argjson f "$from" --argjson e "$end" \
    '{address: $a, range: {start: {height: $f}, end: {height: $e}}}')
  {
    lightwalletd_at "$port" GetTaddressBalance "$(jq -nc --arg a "$address" '{addresses: [$a]}')" \
      | jq -c '.valueZat | tonumber' || exit 1
    lightwalletd_at "$port" GetTaddressBalanceStream "$(jq -nc --arg a "$address" '{address: $a}')" \
      | jq -c '.valueZat | tonumber' || exit 1
    lightwalletd_address_utxos "$port" "$address" || exit 1
    lightwalletd_at "$port" GetAddressUtxosStream "$(jq -nc --arg a "$address" '{addresses: [$a]}')" \
      | jq -sc . || exit 1
    lightwalletd_at "$port" GetTaddressTxids "$filter" | jq -sc . || exit 1
    lightwalletd_at "$port" GetTaddressTransactions "$filter" | jq -sc . || exit 1
  } | jq -sc '{balance: .[0], balance_stream: .[1], utxos: .[2], utxos_stream: .[3], txids: .[4],
      transactions: .[5]}'
}

# The jq program that compares one address's node answers ($node) with
# Zinder's native and Explorer answers ($zinder) for the record on input. It
# prints one line per mismatch; six checks.
# shellcheck disable=SC2016 # a jq program, not a shell expansion
compare_address_program='
  .address as $a | . as $r | $index.txs as $tx | $index.heights as $bh
  | (if .kind == "post_quantum" then {postQuantum: .lock} else {scriptPubKey: .script_b64} end) as $lock
  | ($node.utxos | map({txid, index, value, height, blockHash: $bh[.height | tostring],
      lockHash: $r.lock_hash} + $lock) | sort_by(.txid, .index)) as $want_utxos
  | ($zinder.utxos.items | map({txid: .outpoint.transactionId, index: .outpoint.outputIndex,
      value: (.valueZat | tonumber), height: .blockHeight, blockHash, lockHash}
      + (if .postQuantum then {postQuantum} else {scriptPubKey} end)) | sort_by(.txid, .index)) as $got_utxos
  | ($node.txids | map({txid: ., height: $tx[.].height, index: $tx[.].index, hash: $tx[.].hash})
      | sort_by(.height, .index)) as $want_history
  | ($zinder.history.items | map({txid: .transactionId, height: .blockHeight, index: .txIndexInBlock,
      hash: .blockHash})) as $got_history
  | $zinder.activity.summary as $s
  | ($node.txids | length) as $count
  | (if $zinder.balance.value != $node.balance then
       "\($a): WalletIndex.TransparentAddressBalances confirmed_zat \($zinder.balance.value), node getaddressbalance balance \($node.balance)"
     else empty end),
    (if $zinder.by_lock.value != $node.balance then
       "\($a): WalletIndex.TransparentAddressBalances by lock hash \($r.lock_hash) confirmed_zat \($zinder.by_lock.value), node getaddressbalance balance \($node.balance)"
     else empty end),
    (if $got_utxos != $want_utxos then
       "\($a): WalletIndex.TransparentAddressUnspentOutputs \($got_utxos | map("\(.txid):\(.index)=\(.value)@\(.height)")) differ from node getaddressutxos \($want_utxos | map("\(.txid):\(.index)=\(.value)@\(.height)")) or in block hash, lock, or lock hash"
     else empty end),
    (if $got_history != $want_history then
       "\($a): WalletIndex.TransparentAddressTxIdsInRange \($got_history | map("\(.txid)@\(.height)/\(.index)")), node getaddresstxids \($want_history | map("\(.txid)@\(.height)/\(.index)"))"
     else empty end),
    (if ($s.balanceZat | tonumber) != $node.balance
        or (($s.totalReceivedZat // "0") | tonumber) != $node.received
        or (($s.totalSentZat // "0") | tonumber) != ($node.received - $node.balance)
        or (($s.distinctTransactionCount // "0") | tonumber) != $count
        or ($count > 0 and ($s.totalReceivedZat == null or $s.distinctTransactionCount == null))
        or ($r.kind == "post_quantum" and $s.postQuantum != $r.lock)
        or ($r.kind == "script" and $s.scriptPubKey != $r.script_b64) then
       "\($a): ExplorerQuery.TransparentAddressActivity summary \($s), node balance \($node.balance), received \($node.received), \($count) transactions"
     else empty end),
    (($zinder.activity.entries | map({txid: .transactionId, height: .blockHeight}) | sort_by(.height, .txid))
       as $got | ($want_history | map({txid, height}) | sort_by(.height, .txid)) as $want
     | if $got != $want then
         "\($a): ExplorerQuery.TransparentAddressActivity entries \($got | map("\(.txid)@\(.height)")), node getaddresstxids \($want | map("\(.txid)@\(.height)"))"
       else empty end)
'

# The jq program that compares a lightwalletd composition's answers ($lwd)
# for one address with the node's ($node). Six checks.
# shellcheck disable=SC2016 # a jq program, not a shell expansion
compare_lightwalletd_program='
  .address as $a | .lock as $pq
  | ($node.utxos | map({txid: $m["rev:\(.txid)"], index, script: $m["raw:\(.script)"], pq: $pq, value, height})
      | sort_by(.height, .txid, .index)) as $want_utxos
  | def utxos: map({txid, index, script, pq, value: (.valueZat | tonumber), height: (.height | tonumber)})
      | sort_by(.height, .txid, .index);
    def raw: map({data, height: (.height | tonumber)}) | sort_by(.height, .data);
  ($node.recent_txids | map({data: $index.txs[.].hex_b64, height: $index.txs[.].height})
      | sort_by(.height, .data)) as $want_raw
  | (if $lwd.balance != $node.balance then
       "\($label) \($a): GetTaddressBalance \($lwd.balance), node getaddressbalance \($node.balance)" else empty end),
    (if $lwd.balance_stream != $node.balance then
       "\($label) \($a): GetTaddressBalanceStream \($lwd.balance_stream), node getaddressbalance \($node.balance)"
     else empty end),
    (($lwd.utxos | utxos) as $got | if $got != $want_utxos then
       "\($label) \($a): GetAddressUtxos lists \($got | length) outputs, node getaddressutxos \($want_utxos | length), or they differ"
     else empty end),
    (($lwd.utxos_stream | utxos) as $got | if $got != $want_utxos then
       "\($label) \($a): GetAddressUtxosStream lists \($got | length) outputs, node getaddressutxos \($want_utxos | length), or they differ"
     else empty end),
    (($lwd.txids | raw) as $got | if $got != $want_raw then
       "\($label) \($a): GetTaddressTxids returns \($got | length) transactions at \($got | map(.height)), node getaddresstxids \($want_raw | length) at \($want_raw | map(.height)), or their bytes differ"
     else empty end),
    (($lwd.transactions | raw) as $got | if $got != $want_raw then
       "\($label) \($a): GetTaddressTransactions returns \($got | length) transactions at \($got | map(.height)), node getaddresstxids \($want_raw | length) at \($want_raw | map(.height)), or their bytes differ"
     else empty end)
'

# Compares every address at the node's current tip. Native and Explorer reads
# count under ID, the PostgreSQL light-wallet reads under ID as well, and the
# RocksDB lightwalletd reads under E11. Zinder's answers are read again until
# each one reports the node's tip, then compared once.
check_addresses() {
  local id=$1 label=$2 dir tip hash tip_json record address kind lines deadline stale entry target port composition
  local count=0 lwd_count=0 pg_count=0
  local -a targets
  dir="$work/checkpoints/$label"
  read -r tip hash <<<"$(node_tip)"
  tip_json=$(jq -nc --argjson h "$tip" --arg b "$hash" '{height: $h, hash: $b}')
  refresh_node_view "$dir" || mismatch "$id" "$label: the node chain from $activation to $tip could not be read"
  [[ -z "$postgres_active" ]] || wait_for_postgres_tip "$id" "$tip" "$hash" || true
  : >"$dir/addresses.jsonl"
  while read -r record; do
    address=$(jq -r .address <<<"$record")
    kind=$(jq -r .kind <<<"$record")
    if ! node_address "$address" "$activation" "$tip" >"$dir/node.json"; then
      mismatch "$id" "$label $address: a node address read failed, so its checks did not run"
      continue
    fi
    deadline=$((SECONDS + timeout_secs))
    while :; do
      zinder_address "$record" "$tip" >"$dir/zinder.json" 2>>"$work/grpc-errors.log" \
        && [[ -s "$dir/zinder.json" ]] || echo '{}' >"$dir/zinder.json"
      stale=$(jq -r --argjson t "$tip_json" '
        if .balance == null or .activity == null then "a read failed"
        elif ([.balance.tip, .by_lock.tip] + .utxos.tips + .history.tips + .activity.tips | unique) != [$t]
          then "a read is not at the node tip"
        elif .activity.indexed != [$t.height] then "the Explorer view is not at the node tip"
        else empty end' "$dir/zinder.json")
      [[ -n "$stale" ]] || break
      (( SECONDS < deadline )) || break
      sleep 1
    done
    jq -c --slurpfile n "$dir/node.json" --slurpfile z "$dir/zinder.json" '{record: ., node: $n[0], zinder: $z[0]}' \
      <<<"$record" >>"$dir/addresses.jsonl"
    if [[ -n "$stale" ]]; then
      mismatch "$id" "$label $address: $stale after ${timeout_secs}s: $(head -c 2000 "$dir/zinder.json")"
      continue
    fi
    lines=$(compared "$label $address" jq -r --slurpfile n "$dir/node.json" --slurpfile z "$dir/zinder.json" \
      --slurpfile i "$dir/index.json" \
      "\$n[0] as \$node | \$z[0] as \$zinder | \$i[0] as \$index | $compare_address_program" <<<"$record")
    tally "$id" 6 "$lines"
    count=$((count + 1))
    if [[ "$kind" == post_quantum ]]; then
      jq -r --arg a "$address" 'if .balance > 0 then "funded \($a)" else empty end,
        if .received > .balance then "spent \($a)" else empty end' "$dir/node.json" >>"$work/address-states.txt"
      [[ "$label" == final ]] || continue
    fi
    jq -r '.utxos[] | "rev \(.txid)", "raw \(.script)"' "$dir/node.json" | base64_map >"$dir/map.json"
    targets=("E11 $compat_port RocksDB")
    if [[ "$kind" == script && -n "$postgres_active" ]]; then
      targets+=("$id $pg_compat_port PostgreSQL light-wallet")
    fi
    for entry in "${targets[@]}"; do
      read -r target port composition <<<"$entry"
      if ! lightwalletd_address "$port" "$address" "$activation" "$tip" >"$dir/lwd.json" \
          2>>"$work/grpc-errors.log"; then
        mismatch "$target" "$label $composition $address: a CompactTxStreamer address read failed; see grpc-errors.log"
        continue
      fi
      lines=$(compared "$label $composition $address" jq -r --slurpfile n "$dir/node.json" \
        --slurpfile l "$dir/lwd.json" --slurpfile maps "$dir/map.json" \
        --slurpfile i "$dir/index.json" --arg label "$label $composition" \
        "\$n[0] as \$node | \$l[0] as \$lwd | \$maps[0] as \$m | \$i[0] as \$index | $compare_lightwalletd_program" \
        <<<"$record")
      tally "$target" 6 "$lines"
      if [[ "$target" == E11 ]]; then lwd_count=$((lwd_count + 1)); else pg_count=$((pg_count + 1)); fi
    done
  done <"$work/addresses.jsonl"
  rm -f "$dir/node.json" "$dir/zinder.json" "$dir/lwd.json" "$dir/map.json"
  echo "$label at $tip: $count addresses compared; lightwalletd address reads: RocksDB $lwd_count, PostgreSQL $pg_count"
  check_spend_status "$([[ "$id" == E5 ]] && echo E4 || echo "$id")" "$label" "$dir"
  checkpoint_count=$((checkpoint_count + 1))
  last_checkpoint=$dir
}

# Compares the spend status of every post-quantum outpoint seen so far with
# the node's view in DIR: WalletIndex.TransparentOutpointSpendStatus for each
# outpoint, and the spent_by of each post-quantum output that
# ExplorerQuery.TransactionDetail lists. The node's answer is its
# getaddressutxos for the output's lookup string (unspent or spent) and the
# post-quantum input of its chain that names the outpoint (the spender).
check_spend_status() {
  local id=$1 label=$2 dir=$3 expected=$3/spend-expected.json lines total txid
  jq -c '.[] | {txid, n}' <<<"$(jq -sc '[.[].txs[] | .txid as $t | .pqvout[] | {txid: $t, n}]' "$dir/chain.jsonl")" \
    >>"$work/pq-outpoints.jsonl"
  sort -u "$work/pq-outpoints.jsonl" -o "$work/pq-outpoints.jsonl"
  jq -n --slurpfile chain "$dir/chain.jsonl" --slurpfile seen "$work/pq-outpoints.jsonl" \
    --slurpfile answers "$dir/addresses.jsonl" '
    [$chain[] | .height as $h | .hash as $b | .txs[] | .txid as $t
      | .pqvin | to_entries[] | {key: "\(.value.txid):\(.value.vout)",
        value: {txid: $t, input: .key, height: $h, hash: $b}}] | from_entries as $spends
    | [$chain[].txs[] | .txid] as $mined
    | [$answers[] | select(.record.kind == "post_quantum") | .node.utxos[] | "\(.txid):\(.index)"] as $unspent
    | [$seen[] | "\(.txid):\(.n)" as $k | .txid as $t | . + {key: $k,
        status: (if ($mined | index($t)) == null then "not_found"
                 elif ($unspent | index($k)) != null then "unspent" else "spent" end),
        spender: $spends[$k]}]' >"$expected"
  lines=$(compared "$label node spend statuses" jq -r '.[] | select((.status == "spent") != (.spender != null))
    | "\(.key): node getaddressutxos says \(.status), but its chain \(if .spender then "spends it in \(.spender.txid)" else "holds no input that spends it" end)"' \
    "$expected")
  tally "$id" "$(jq 'length' "$expected")" "$lines"
  outpoint_spend_statuses "$expected" >"$dir/spend-answers.json"
  lines=$(compared "$label WalletIndex.TransparentOutpointSpendStatus" \
    spend_status_mismatches "$expected" "$dir/spend-answers.json")
  tally "$id" "$(jq 'length' "$expected")" "$lines"
  # Explorer detail of every mined transaction with post-quantum outputs.
  for txid in $(jq -r '.[] | select(.status != "not_found") | .txid' "$expected" | sort -u); do
    post_quantum_detail "$txid"
  done >"$dir/details.jsonl"
  lines=$(compared "$label ExplorerQuery.TransactionDetail" \
    post_quantum_detail_mismatches "$expected" "$dir/details.jsonl")
  total=$(jq '[.[] | select(.status != "not_found")] | length' "$expected")
  tally "$id" "$total" "$lines"
  jq -c '.[]' "$expected" >"$dir/spend-status.jsonl"
}

# Prints {txid, detail} for TXID, where detail holds the post-quantum outputs
# that ExplorerQuery.TransactionDetail lists, read again until it answers at
# the node's tip with every spent_by known or timeout_secs pass. When no read
# does, detail holds only why the last read did not count.
post_quantum_detail() {
  local txid=$1 answer reason deadline=$((SECONDS + timeout_secs)) tip hash
  while :; do
    read -r tip hash <<<"$(node_tip)"
    answer=$(explorer TransactionDetail "{\"transaction_id\":\"$txid\"}" 2>>"$work/grpc-errors.log") \
      && [[ -n "$answer" ]] || answer='{}'
    reason=$(jq -r --argjson h "${tip:-null}" --arg b "${hash:-}" '
      .freshness.chainView.chainEpoch.visibleTip as $at
      | if .postQuantumOutputs == null then "failed or listed no post-quantum outputs"
        elif ($at | .height != $h or .hash != $b) then "answered at \($at), not at the node tip"
        elif any((.freshness.unavailable // [])[]; .fieldPath | test("spent_by")) then "reported spent_by unavailable"
        else empty end' <<<"$answer") || reason="answered with something other than JSON"
    [[ -n "$reason" ]] || break
    if (( SECONDS >= deadline )); then
      answer=$(jq -nc --arg r "$reason after ${timeout_secs}s" '{unanswered: $r}')
      break
    fi
    sleep 1
  done
  jq -c --arg t "$txid" '{txid: $t, detail: (if .unanswered then {unanswered} else {postQuantumOutputs} end)}' \
    <<<"$answer"
}

# Prints WalletIndex.TransparentOutpointSpendStatus's entry for each outpoint
# ({txid, n}) in the JSON array in FILE, as one array in the same order. A
# request names at most 1,024 outpoints, the most WalletIndex accepts.
outpoint_spend_statuses() {
  local count
  count=$(jq length "$1")
  { (( count == 0 )) || in_batches 1024 0 $((count - 1)) outpoint_spend_status_batch "$1"; } | jq -sc 'add // []'
}

# outpoint_spend_status_batch FILE FIRST LAST prints the entries for outpoints
# FIRST to LAST of FILE from one request, read again until it answers at the
# node's tip or timeout_secs pass. An outpoint the answer leaves out gets {}.
# When no read answers at the node's tip, each outpoint gets only the tip the
# last read answered at, so every one of them is reported.
outpoint_spend_status_batch() {
  local file=$1 first=$2 last=$3 request answer deadline tip hash at_tip=false
  request=$(jq -c --argjson f "$first" --argjson l "$last" \
    '{outpoints: [.[$f:$l + 1][] | {transaction_id: .txid, output_index: .n}]}' "$file")
  deadline=$((SECONDS + timeout_secs))
  while :; do
    read -r tip hash <<<"$(node_tip)"
    answer=$(wallet TransparentOutpointSpendStatus "$request" 2>>"$work/grpc-errors.log") || answer='{}'
    if jq -e --argjson h "${tip:-null}" --arg b "${hash:-}" \
      '.chainView.chainEpoch.visibleTip | .height == $h and .hash == $b' <<<"$answer" >/dev/null; then
      at_tip=true
      break
    fi
    (( SECONDS < deadline )) || break
    sleep 1
  done
  jq -c --argjson n $((last - first + 1)) --argjson at_tip "$at_tip" '[range(0; $n) as $i
    | if ($at_tip | not) then {notAtNodeTip: .chainView.chainEpoch.visibleTip}
      elif ((.entries // []) | length) != $n then {expectedEntries: $n, actualEntries: ((.entries // []) | length)}
      else .entries[$i] end]' \
    <<<"$answer"
}

# Prints one line for each outpoint in the JSON array in EXPECTED_FILE (the
# node's status of each) that the entry at the same position of the JSON array
# in ANSWERS_FILE (WalletIndex.TransparentOutpointSpendStatus) describes
# differently.
spend_status_mismatches() {
  jq -rn --slurpfile want "$1" --slurpfile got "$2" '
    [$want[0][] | {key, status, spender}] as $w | $got[0] as $g
    | range(0; $w | length) as $i | $w[$i] as $e | ($g[$i] // {}) as $z
    | if $e.status == "unspent" and $z.unspent == null then
        "\($e.key): WalletIndex.TransparentOutpointSpendStatus \($z), node: unspent"
      elif $e.status == "not_found" and $z.notFound == null then
        "\($e.key): WalletIndex.TransparentOutpointSpendStatus \($z), node: no mined transaction creates it"
      elif $e.status == "spent" and ($z.spentBy == null
          or $z.spentBy.spendingTransactionId != $e.spender.txid or $z.spentBy.inputIndex != $e.spender.input
          or $z.spentBy.block != {height: $e.spender.height, blockHash: $e.spender.hash}
          or $z.spentBy.postQuantumInput != true) then
        "\($e.key): WalletIndex.TransparentOutpointSpendStatus \($z), node: spent by post-quantum input \($e.spender.input) of \($e.spender.txid) at \($e.spender.height)"
      else empty end'
}

# Prints one line for each post-quantum output that the
# ExplorerQuery.TransactionDetail answers in DETAILS_FILE omit, add, or
# describe differently from the node's post-quantum outputs in the JSON array
# in EXPECTED_FILE, keyed by txid:index, and one for each transaction whose
# answer never counted.
post_quantum_detail_mismatches() {
  jq -rn --slurpfile want "$1" --slurpfile details "$2" '
    $want[0] as $want | INDEX($want[]; .key) as $w | $details[] | .txid as $t
    | if .detail.unanswered then "\($t): ExplorerQuery.TransactionDetail \(.detail.unanswered)"
      elif (.detail.postQuantumOutputs // null) == null then "\($t): ExplorerQuery.TransactionDetail failed or lists no post-quantum outputs"
      else [.detail.postQuantumOutputs[] | "\($t):\(.outputIndex)"] as $listed
      | [$want[] | select(.txid == $t and .status != "not_found")] as $expected
      | (if ($listed | length) != ($expected | length) then
           "\($t): ExplorerQuery.TransactionDetail lists \($listed | length) post-quantum outputs, expected \($expected | length)"
         else empty end),
        ($listed | group_by(.)[] | select(length > 1) | "\(.[0]): ExplorerQuery.TransactionDetail repeats a post-quantum output"),
        ($expected[] | select(.key | IN($listed[]) | not)
        | "\(.key): ExplorerQuery.TransactionDetail omits a post-quantum output the node chain has"),
        (.detail.postQuantumOutputs[] | "\($t):\(.outputIndex)" as $k | $w[$k] as $e
        | (.spentBy // null) as $z
        | if $e == null or $e.status == "not_found" then "\($k): ExplorerQuery.TransactionDetail lists a post-quantum output the node chain does not have"
          elif $e.status == "unspent" and $z != null then
            "\($k): ExplorerQuery.TransactionDetail spent_by \($z), node: unspent"
          elif $e.status == "spent" and ($z == null or $z.spendingTransactionId != $e.spender.txid
              or $z.inputIndex != $e.spender.input
              or $z.spendingBlock != {height: $e.spender.height, hash: $e.spender.hash}) then
            "\($k): ExplorerQuery.TransactionDetail spent_by \($z), node: post-quantum input \($e.spender.input) of \($e.spender.txid) at \($e.spender.height)"
          else empty end)
      end'
}

# Reads ChainIndex.Transaction and ExplorerQuery.TransactionDetail for each
# transaction ID on standard input and writes them to FILE, keyed by ID.
read_transactions() {
  local out=$1 txid
  while read -r txid; do
    wallet Transaction "{\"transaction_id\":\"$txid\"}" | jq -c --arg t "$txid" '{txid: $t, native: .}' \
      || jq -nc --arg t "$txid" '{txid: $t, native: null}'
    explorer TransactionDetail "{\"transaction_id\":\"$txid\"}" | jq -c --arg t "$txid" '{txid: $t, detail: .}' \
      || jq -nc --arg t "$txid" '{txid: $t, detail: null}'
  done 2>>"$work/grpc-errors.log" | jq -sc 'group_by(.txid) | map(add) | INDEX(.txid)' >"$out"
}

# E4: post-quantum transactions are served with the node's bytes, and the
# Explorer counts their post-quantum parts, lists their script outputs, and
# lists their post-quantum inputs and outputs as the node's pqvin and pqvout.
check_e4() {
  local lines total
  total=$(jq -s '[.[] | select((.pqvin | length) + (.pqvout | length) > 0)] | length * 6' \
    "$work/v7-transactions.jsonl")
  # shellcheck disable=SC2016 # a jq program, not a shell expansion
  lines=$(compared "mined post-quantum transactions" jq -rn --slurpfile txs "$work/v7-transactions.jsonl" \
    --slurpfile reads "$work/transaction-reads.json" --slurpfile chain "$snapshot" '
    $reads[0] as $r
    | ([$chain[].txs[] | .txid as $t | .pqvout[] | {key: "\($t):\(.n)", value: .value}] | from_entries) as $values
    | $txs[] | select((.pqvin | length) + (.pqvout | length) > 0) | . as $tx
    | ($r[.txid].native.location.mined // null) as $m | ($r[.txid].detail // null) as $d
    | (if $m == null then "\(.txid): ChainIndex.Transaction does not report it mined"
       elif $m.location.blockHeight != .height or $m.location.txIndexInBlock != .index then
         "\(.txid): ChainIndex.Transaction location \($m.location), node height \(.height) index \(.index)"
       else empty end),
      (if $m != null and $m.rawTransactionBytes != .hex_b64 then
         "\(.txid): ChainIndex.Transaction bytes differ from node getrawtransaction verbosity 0"
       else empty end),
      (if $d == null then "\(.txid): ExplorerQuery.TransactionDetail failed"
       elif $d.facts.counts.transparentInputCount != ($tx.script_input_count + ($tx.pqvin | length))
         or $d.facts.counts.transparentOutputCount != (($tx.vout | length) + ($tx.pqvout | length)) then
         "\(.txid): ExplorerQuery.TransactionDetail counts \($d.facts.counts | {transparentInputCount, transparentOutputCount}), node vin \($tx.script_input_count) + pqvin \($tx.pqvin | length), vout \($tx.vout | length) + pqvout \($tx.pqvout | length)"
       else empty end),
      (if $d != null and ([$d.transparentOutputs[] | {n: .outputIndex, value: (.output.valueZat | tonumber), script: .output.scriptPubKey}]
           != [$tx.vout[] | {n, value, script: .script_b64}]) then
         "\(.txid): ExplorerQuery.TransactionDetail script outputs \([$d.transparentOutputs[] | .outputIndex]), node vout n \([$tx.vout[].n]) (pqvout n \([$tx.pqvout[].n]))"
       else empty end),
      (if $d != null then
         ([$d.postQuantumOutputs[] | {n: .outputIndex, value: (.valueZat | tonumber), lock}]) as $got
         | ([$tx.pqvout[] | {n, value, lock: {format, scheme, commitment: .commitment_b64}}]) as $want
         | if $got != $want then
             "\(.txid): ExplorerQuery.TransactionDetail post_quantum_outputs \($got), node pqvout \($want)"
           else empty end
       else empty end),
      (if $d != null then
         ([$d.postQuantumInputs[] | {index: .inputIndex, txid: .spentOutpoint.transactionId,
            vout: .spentOutpoint.outputIndex, value: (.valueZat // null | if . == null then null else tonumber end)}]) as $got
         | ([$tx.pqvin | to_entries[] | {index: .key, txid: .value.txid, vout: .value.vout,
            value: $values["\(.value.txid):\(.value.vout)"]}]) as $want
         | if ($got | map(del(.value))) != ($want | map(del(.value)))
             or any(range(0; $got | length); $got[.].value != null and $got[.].value != $want[.].value) then
             "\(.txid): ExplorerQuery.TransactionDetail post_quantum_inputs \($got), node pqvin with spent values \($want)"
           else empty end
       else empty end)')
  tally E4 "$total" "$lines"
  note E4 "$((total / 6)) transactions with post-quantum parts, with their post-quantum inputs and outputs"
}

# E4: ExplorerQuery.TransactionDetail resolves the spent value of at least
# one post-quantum input, because check_e4 compares only the values it
# resolves.
check_e4_spent_values() {
  local inputs resolved
  inputs=$(jq -s '[.[].pqvin | length] | add // 0' "$work/v7-transactions.jsonl")
  (( inputs > 0 )) || return 0
  resolved=$(jq '[.[].detail.postQuantumInputs // [] | .[] | select(.valueZat != null)] | length' \
    "$work/transaction-reads.json")
  if (( resolved > 0 )); then
    passed E4
  else
    mismatch E4 "ExplorerQuery.TransactionDetail resolves the spent value of none of $inputs post-quantum inputs"
  fi
  note E4 "$resolved of $inputs post-quantum input values resolved"
}

# Reads the mined compact surfaces from the activation to the tip. A read that
# fails is a mismatch under E7 and E11, which compare them.
collect_compact_blocks() {
  local tip=$1 id
  wallet_range CompactBlocksInRange "$activation" "$tip" 2>>"$work/grpc-errors.log" \
    | jq -c 'select(.item != null) | .item
      | {height, hash: .blockHash, txs: [(.transactions // [])[]
      | {txid_b64: .transactionId, fee: .data.feeZat,
         vin: [.data.transparentInputs[] | {txid_b64: .previousTransactionId, vout: .previousOutputIndex}],
         vout: [.data.transparentOutputs[] | {value: (.valueZat | tonumber), script_b64: .scriptPubKey}],
         pqvin: [(.data.postQuantumInputs // [])[] | {txid_b64: .previousTransactionId, vout: .previousOutputIndex}],
         pqvout: [(.data.postQuantumOutputs // [])[] | {value: (.valueZat | tonumber), format, scheme, commitment_b64: .commitment}],
         ironwood: (.data.ironwoodActions | length)}]}' >"$work/native-compact.jsonl" \
    || for id in E7 E11; do
      mismatch "$id" "ChainIndex.CompactBlocksInRange from $activation to $tip failed; see grpc-errors.log"
    done
  lightwalletd GetBlockRange "{\"start\":{\"height\":$activation},\"end\":{\"height\":$tip},
      \"poolTypes\":$all_pools}" 2>>"$work/grpc-errors.log" \
    | jq -c '{height: (.height | tonumber), hash, txs: [(.vtx // [])[] | {txid_b64: .txid, fee,
        vin: [.vin[] | {txid_b64: .prevoutTxid, vout: .prevoutIndex}],
        vout: [.vout[] | {value: (.value | tonumber), script_b64: .scriptPubKey}],
        pqvin: [(.pqVin // [])[] | {txid_b64: .prevoutTxid, vout: .prevoutIndex}],
        pqvout: [(.pqVout // [])[] | {value: (.value | tonumber), format, scheme, commitment_b64: .commitment, index}],
        ironwood: (.ironwoodActions | length)}]}' >"$work/lightwalletd-compact.jsonl" \
    || for id in E7 E11; do
      mismatch "$id" "CompactTxStreamer.GetBlockRange from $activation to $tip failed; see grpc-errors.log"
    done
}

# Definitions the fee checks share: `zat` reads an optional uint64 string, and
# `compact_fee` maps a stated fee to the fee the compact surfaces serve. Their
# fee fields are uint32, so ingest leaves out a fee of 2^32 zatoshis or more:
# ChainIndex serves no fee_zat and CompactTxStreamer serves fee 0.
fee_definitions='
  def zat: if . == null then null else tonumber end;
  def compact_fee: if . != null and . < 4294967296 then . else null end;
'

# `by_id(f)` indexes the entries an answer lists by the ID that F reads. An ID
# the answer lists more than once maps to {listed: N} instead of one of its
# entries, so a check reports the repeat instead of comparing the last copy.
listing_definitions='
  def by_id(f): group_by(f) | map({key: (.[0] | f),
    value: (if length == 1 then .[0] else {listed: length} end)}) | from_entries;
'

# E7 (mined): each non-coinbase version 7 transaction's fee equals the negated
# fee bundle delta, or 0 when ZIP 248 elides a zero fee delta, at every mined
# fee surface, within the range a compact surface can serve. Both compact
# surfaces omit a transaction with no compact parts, such as one that only
# spends and creates post-quantum coins.
check_e7_mined() {
  local lines total
  total=$(jq -s '[.[] | select(.version == 7 and .index > 0)] | length * 4' "$work/v7-transactions.jsonl")
  # shellcheck disable=SC2016 # a jq program, not a shell expansion
  lines=$(compared "mined version 7 fees" jq -rn --slurpfile txs "$work/v7-transactions.jsonl" \
    --slurpfile reads "$work/transaction-reads.json" --slurpfile native "$work/native-compact.jsonl" \
    --slurpfile lwd "$work/lightwalletd-compact.jsonl" \
    "$fee_definitions$listing_definitions"'
    ([$native[].txs[]] | by_id(.txid_b64)) as $n | ([$lwd[].txs[]] | by_id(.txid_b64)) as $l | $reads[0] as $r
    | $txs[] | select(.version == 7 and .index > 0)
    | (-(.fee_delta // 0)) as $fee | ($fee | compact_fee) as $compact_fee
    | (if $fee < 0 then "\(.txid): the node reports a positive fee delta \(.fee_delta)" else empty end),
      (if $n[.txid_b64] == null then
         (if .compact > 0 then "\(.txid): ChainIndex.CompactBlocksInRange omits it" else empty end)
       elif $n[.txid_b64].listed then
         "\(.txid): ChainIndex.CompactBlocksInRange lists it \($n[.txid_b64].listed) times"
       elif ($n[.txid_b64].fee | zat) != $compact_fee then
         "\(.txid): ChainIndex.CompactBlocksInRange fee_zat \($n[.txid_b64].fee), node fee \($fee)"
       else empty end),
      (if $l[.txid_b64] == null then
         (if .compact > 0 then "\(.txid): CompactTxStreamer.GetBlockRange omits it" else empty end)
       elif $l[.txid_b64].listed then
         "\(.txid): CompactTxStreamer.GetBlockRange lists it \($l[.txid_b64].listed) times"
       elif ($l[.txid_b64].fee // 0) != ($compact_fee // 0) then
         "\(.txid): CompactTxStreamer.GetBlockRange fee \($l[.txid_b64].fee), node fee \($fee)"
       else empty end),
      (($r[.txid].detail.paidFeeZat // null | zat) as $paid
       | if $paid != $fee then
           "\(.txid): ExplorerQuery.TransactionDetail paid_fee_zat \($paid), node fee \($fee)"
         else empty end)')
  tally E7 "$total" "$lines"
  note E7 "$((total / 4)) mined version 7 transactions at three surfaces ($(jq -s \
    '[.[] | select(.version == 7 and .index > 0 and .compact == 0)] | length' "$work/v7-transactions.jsonl") without compact parts, so absent from both compact surfaces)"
}

# E11 (compact half): CompactTxStreamer and ChainIndex compact blocks list
# the node's script and post-quantum inputs and outputs and serve Ironwood
# actions in the same transactions. They serve the node's block identities
# and list every transaction with compact parts in consensus order.
check_e11() {
  local lines total both pq_notes
  total=$(jq -s --argjson a "$activation" '[.[] | select(.height >= $a)]
    | 2 * length + (7 * ([.[].txs[]] | length))' "$snapshot")
  # shellcheck disable=SC2016 # a jq program, not a shell expansion
  lines=$(compared "mined compact blocks" jq -rn --slurpfile node "$snapshot" \
    --slurpfile lwd "$work/lightwalletd-compact.jsonl" \
    --slurpfile native "$work/native-compact.jsonl" --argjson a "$activation" "$listing_definitions"'
    def compare_blocks($surface; $served; $expected):
      [$served, $expected] | transpose[] | .[0] as $got | .[1] as $want
      | if $want == null then "\($surface) serves an extra compact block at height \($got.height)"
        elif $got == null then "height \($want.height): \($surface) omits the compact block"
        elif $got.height != $want.height or $got.hash != $want.hash then
          "height \($want.height): \($surface) serves compact block \($got.height) \($got.hash), node hash \($want.hash)"
        elif [$got.txs[].txid_b64] != [$want.txs[] | select(.compact > 0) | .txid_b64] then
          "height \($want.height): \($surface) ordered compact transaction IDs differ from node getblock"
        else empty end;
    ([$lwd[].txs[]] | by_id(.txid_b64)) as $l | ([$native[].txs[]] | by_id(.txid_b64)) as $n
    | [$node[] | select(.height >= $a)] as $blocks
    | [$blocks[].txs[]] as $txs | INDEX($txs[]; .txid_b64) as $mined
    | compare_blocks("CompactTxStreamer.GetBlockRange"; $lwd; ($blocks | map(.hash = .hash_b64))),
      compare_blocks("ChainIndex.CompactBlocksInRange"; $native; $blocks),
      (["CompactTxStreamer.GetBlockRange", $l], ["ChainIndex.CompactBlocksInRange", $n]
       | .[0] as $surface | .[1] | keys[] | select($mined[.] == null)
       | "\($surface) lists transaction \(.) (base64), which the node did not mine from height \($a)"),
    ($txs[] | ($l[.txid_b64] // null) as $z | ($n[.txid_b64] // null) as $w
    | if $z == null then
        (if .compact > 0 then "\(.txid): CompactTxStreamer.GetBlockRange omits it" else empty end)
      elif $z.listed then
        "\(.txid): CompactTxStreamer.GetBlockRange lists it \($z.listed) times"
      elif .compact == 0 then
        "\(.txid): CompactTxStreamer.GetBlockRange lists it without compact parts"
      else
        (if $z.vout != [.vout[] | {value, script_b64}] then
           "\(.txid): CompactTx.vout has \($z.vout | length) outputs, node vout \(.vout | length) and pqvout \(.pqvout | length)"
         else empty end),
        (if $z.vin != [.vin[] | {txid_b64, vout}] then
           "\(.txid): CompactTx.vin has \($z.vin | length) inputs, node vin \(.vin | length) and pqvin \(.pqvin | length)"
         else empty end),
        (if $z.pqvin != [(.pqvin // [])[] | {txid_b64, vout}]
            or $z.pqvout != [(.pqvout // [])[] | {value, format, scheme, commitment_b64, index: .n}] then
           "\(.txid): CompactTx.pqVin/pqVout (\($z.pqvin | length) in, \($z.pqvout | length) out) differ from node (\(.pqvin | length) pqvin, \(.pqvout | length) pqvout)"
         else empty end),
        (if $z.ironwood != .ironwood then
           "\(.txid): CompactTx.ironwoodActions has \($z.ironwood), node ironwood actions \(.ironwood)"
         else empty end)
      end,
      if $w == null then
        (if .compact > 0 then "\(.txid): ChainIndex.CompactBlocksInRange omits it" else empty end)
      elif $w.listed then
        "\(.txid): ChainIndex.CompactBlocksInRange lists it \($w.listed) times"
      elif .compact == 0 then
        "\(.txid): ChainIndex.CompactBlocksInRange lists it without compact parts"
      else
        (if $w.vout != [.vout[] | {value, script_b64}] or $w.vin != [.vin[] | {txid_b64, vout}] then
           "\(.txid): ChainIndex compact data has \($w.vin | length) inputs and \($w.vout | length) outputs, node vin \(.vin | length) and pqvin \(.pqvin | length), vout \(.vout | length) and pqvout \(.pqvout | length)"
         else empty end),
        (if $w.pqvin != [(.pqvin // [])[] | {txid_b64, vout}]
            or $w.pqvout != [(.pqvout // [])[] | {value, format, scheme, commitment_b64}] then
           "\(.txid): ChainIndex compact PQ data (\($w.pqvin | length) in, \($w.pqvout | length) out) differs from node (\(.pqvin | length) pqvin, \(.pqvout | length) pqvout)"
         else empty end),
        (if $w.ironwood != .ironwood then
           "\(.txid): ChainIndex compact data has \($w.ironwood) Ironwood actions, node \(.ironwood)"
         else empty end)
      end)')
  tally E11 "$total" "$lines"
  both=$(jq -s --argjson a "$activation" '[.[] | select(.height >= $a) | .txs[]
    | select((.pqvin | length) + (.pqvout | length) > 0 and .ironwood > 0)] | length' "$snapshot")
  if (( both > 0 )); then
    passed E11
  else
    mismatch E11 "no transaction after NU8 holds both post-quantum parts and Ironwood actions"
  fi
  pq_notes=$(jq -sr --argjson a "$activation" '[.[] | select(.height >= $a) | .txs[]] as $t
    | "\([$t[].pqvout[]] | length) post-quantum outputs, \([$t[].pqvin[]] | length) post-quantum inputs, \([$t[] | select(((.pqvin | length) + (.pqvout | length)) > 0 and (.vin | length) + (.vout | length) + .shielded + .ironwood == 0)] | length) post-quantum-only transactions"' "$snapshot")
  note E11 "$both transactions with post-quantum parts and Ironwood actions; compact blocks match $pq_notes"
}

# PostgreSQL light-wallet refuses PQ addresses. At the final checkpoint
# check_addresses compares the same methods on RocksDB with the node's answers.
check_lightwalletd_refusals() {
  [[ -n "$postgres_active" ]] || return 0
  local address method body status total=0
  while read -r address; do
    for method in GetTaddressBalance GetTaddressBalanceStream GetAddressUtxos GetAddressUtxosStream \
      GetTaddressTxids GetTaddressTransactions; do
      case "$method" in
        GetTaddressBalance | GetAddressUtxos | GetAddressUtxosStream)
          body=$(jq -nc --arg a "$address" '{addresses: [$a]}') ;;
        GetTaddressBalanceStream) body=$(jq -nc --arg a "$address" '{address: $a}') ;;
        *) body=$(jq -nc --arg a "$address" '{address: $a, range: {start: {height: 1}}}') ;;
      esac
      status=$(lightwalletd_status "$pg_compat_port" "$method" "$body")
      total=$((total + 1))
      if [[ "$status" == Unimplemented ]]; then
        passed E11
      else
        mismatch E11 "PostgreSQL light-wallet $method $address: status $status, expected Unimplemented"
      fi
    done
  done < <(jq -r 'select(.kind == "post_quantum") | .address' "$work/addresses.jsonl")
  note E11 "$total PostgreSQL light-wallet calls with a post-quantum address refused"
}

# Reads every page of ChainIndex.MempoolSnapshot (up to 1,024 entries a
# page) and ExplorerQuery.MempoolActivity (up to 256), and the
# CompactTxStreamer.GetMempoolTx stream, into PREFIX-snapshot.json and
# PREFIX-activity.json (each {entries}) and PREFIX-lightwalletd.json (an array).
# It fails when any read fails, so a read that prints nothing never counts as
# an empty mempool.
read_mempool_surfaces() {
  local prefix=$1
  pages from_cursor '.[0].nextCursor' '{"max_entries":1024}' wallet MempoolSnapshot \
    | jq -sc '{entries: [.[][].entries[]]}' >"$prefix-snapshot.json" \
    && pages from_cursor '.[0].nextCursor' '{"max_entries":256}' explorer MempoolActivity \
    | jq -sc '{entries: [.[][].entries[]]}' >"$prefix-activity.json" \
    && lightwalletd GetMempoolTx "{\"poolTypes\":$all_pools}" | jq -sc . >"$prefix-lightwalletd.json"
}

# Writes the transaction IDs that ChainIndex.MempoolSnapshot,
# ExplorerQuery.MempoolActivity, and CompactTxStreamer.GetMempoolTx list to
# FILE, as one JSON object of three arrays.
mempool_listing() {
  local file=$1
  read_mempool_surfaces "$work/mempool-listing" || return 1
  jq -nc --slurpfile s "$work/mempool-listing-snapshot.json" --slurpfile a "$work/mempool-listing-activity.json" \
    --slurpfile l "$work/mempool-listing-lightwalletd.json" \
    '{snapshot: [$s[0].entries[].transactionId], activity: [$a[0].entries[].transactionId],
      lightwalletd: [$l[0][].txid]}' >"$file"
}

# Waits until every transaction in FILE is listed (`present`) by
# ChainIndex.MempoolSnapshot, and each version 7 one also by
# ExplorerQuery.MempoolActivity and, when it has parts GetMempoolTx serves, by
# CompactTxStreamer.GetMempoolTx; or until none of the three mempool surfaces
# lists any of them (`absent`).
wait_for_mempool() {
  local want=$1 file=$2 deadline=$((SECONDS + timeout_secs)) listing=$work/mempool-listing.json
  while (( SECONDS < deadline )); do
    rm -f "$listing"
    if mempool_listing "$listing" 2>/dev/null && jq -se --arg want "$want" --slurpfile m "$listing" '
        $m[0] as $m
        | if $want == "present" then all(.[]; .txid as $t | $m.snapshot | index($t))
            and all(.[] | select(.version == 7); .txid as $t | .txid_b64 as $b
              | ($m.activity | index($t)) != null and (.compact == 0 or ($m.lightwalletd | index($b)) != null))
          else all(.[]; .txid as $t | .txid_b64 as $b | ($m.snapshot | index($t)) == null
            and ($m.activity | index($t)) == null and ($m.lightwalletd | index($b)) == null) end' \
        "$file" >/dev/null; then
      return 0
    fi
    sleep 1
  done
  echo >&2 "mempool surfaces after ${timeout_secs}s: $(cat "$listing" 2>/dev/null || echo unavailable)"
  return 1
}

# Compares the mempool surfaces with the node for each resubmitted version 7
# transaction, including the fee it states, which every mempool fee surface
# now serves. Each surface must list a pending transaction once, and only one
# the node holds. MEMPOOL_FILE holds the node's `getrawmempool true` answer.
check_mempool_surfaces() {
  local mempool=$1 lines total listed
  if ! read_mempool_surfaces "$work/mempool"; then
    mismatch E8 "a mempool surface read failed while the resubmitted transactions were pending"
    return
  fi
  jq -r .txid "$work/resubmitted.jsonl" | read_transactions "$work/mempool-reads.json"
  total=$(jq -s '[.[] | select(.version == 7)] | length' "$work/resubmitted.jsonl")
  listed=$(jq -s --slurpfile lwd "$work/mempool-lightwalletd.json" \
    '[.[] | select(.version == 7) | .txid_b64 as $b | select([$lwd[0][].txid] | index($b))] | length' \
    "$work/resubmitted.jsonl")
  local -a inputs=(--slurpfile txs "$work/resubmitted.jsonl" --slurpfile snap "$work/mempool-snapshot.json"
    --slurpfile activity "$work/mempool-activity.json" --slurpfile lwd "$work/mempool-lightwalletd.json"
    --slurpfile reads "$work/mempool-reads.json")
  # shellcheck disable=SC2016 # a jq program, not a shell expansion
  local prelude="$fee_definitions$listing_definitions"'
    ($snap[0].entries | by_id(.transactionId)) as $s | ($activity[0].entries | by_id(.transactionId)) as $e
    | ($lwd[0] | by_id(.txid)) as $l | $reads[0] as $r | $txs[] | select(.version == 7)'
  # E8: each surface lists a pending transaction once, and only one the node
  # holds. GetMempoolTx names a transaction by its byte-order ID, which this
  # script maps to the node's ID only for the resubmitted transactions.
  # shellcheck disable=SC2016 # a jq program, not a shell expansion
  lines=$(compared "pending transaction listings" jq -rn "${inputs[@]}" --slurpfile mempool "$mempool" '
    ($mempool[0] | keys) as $pending | INDEX($txs[]; .txid_b64) as $by_b64
    | (["ChainIndex.MempoolSnapshot", [$snap[0].entries[].transactionId]],
       ["ExplorerQuery.MempoolActivity", [$activity[0].entries[].transactionId]],
       ["CompactTxStreamer.GetMempoolTx", [$lwd[0][].txid | $by_b64[.].txid // "transaction \(.) (base64)"]])
    | .[0] as $surface | .[1] | group_by(.)[]
    | if (.[0] | IN($pending[]) | not) then "\($surface) lists \(.[0]), which the node mempool does not hold"
      elif length > 1 then "\(.[0]): \($surface) lists it \(length) times"
      else empty end')
  # E8: served decoded, with the node's bytes, from every mempool surface. The
  # listing check above reports a transaction a surface lists more than once.
  # shellcheck disable=SC2016 # a jq program, not a shell expansion
  lines+=${lines:+$'\n'}$(compared "pending version 7 transactions" jq -rn "${inputs[@]}" "$prelude"'
    | (if $s[.txid] == null then "\(.txid): ChainIndex.MempoolSnapshot does not list it"
       elif $s[.txid].listed then empty
       elif $s[.txid].compactTransactionData == null then "\(.txid): ChainIndex.MempoolSnapshot entry is opaque"
       elif $s[.txid].rawTransactionBytes != .hex_b64 then "\(.txid): ChainIndex.MempoolSnapshot bytes differ from the node"
       else empty end),
      (if ($r[.txid].native.location.inMempool // null) == null then
         "\(.txid): ChainIndex.Transaction location \($r[.txid].native.location // "failed"), expected in_mempool"
       elif $r[.txid].native.location.inMempool.compactTransactionData == null then
         "\(.txid): ChainIndex.Transaction mempool entry is opaque"
       else empty end),
      (if $e[.txid] == null then "\(.txid): ExplorerQuery.MempoolActivity does not list it"
       elif $e[.txid].listed then empty
       elif $e[.txid].version.kind != "TRANSACTION_VERSION_KIND_V7" then
         "\(.txid): ExplorerQuery.MempoolActivity version \($e[.txid].version)"
       else empty end),
      (if ($r[.txid].detail.location.inMempool // null) == null then
         "\(.txid): ExplorerQuery.TransactionDetail does not report it in the mempool"
       else empty end),
      (if $l[.txid_b64] == null and .compact > 0 then
         "\(.txid): CompactTxStreamer.GetMempoolTx does not list it" else empty end)')
  tally E8 $((total * 5)) "$lines"
  # E7: the pending fee equals the fee `getrawmempool true` reports, which
  # equals the fee the mined copy stated.
  # shellcheck disable=SC2016 # a jq program, not a shell expansion
  lines=$(compared "pending version 7 fees" jq -rn "${inputs[@]}" --slurpfile mempool "$mempool" "$prelude"'
    | ($mempool[0][.txid].fee // null | if . == null then null else (. * 100000000 | round) end) as $fee
    | (-(.fee_delta // 0)) as $mined_fee
    | ($fee | compact_fee) as $compact_fee
    | (if $fee == null then "\(.txid): node getrawmempool reports no fee"
       elif $mined_fee < 0 then "\(.txid): the mined copy reports a positive fee delta \(.fee_delta)"
       elif $fee != $mined_fee then "\(.txid): node getrawmempool fee \($fee), mined fee \($mined_fee)"
       else empty end),
      (if $e[.txid].listed then "\(.txid): ExplorerQuery.MempoolActivity lists it \($e[.txid].listed) times"
       else ($e[.txid].paidFeeZat // null | zat) as $z | if $z != $fee then
         "\(.txid): ExplorerQuery.MempoolActivity paid_fee_zat \($z), node mempool fee \($fee)" else empty end end),
      (($r[.txid].detail.paidFeeZat // null | zat) as $z | if $z != $fee then
         "\(.txid): ExplorerQuery.TransactionDetail paid_fee_zat \($z), node mempool fee \($fee)" else empty end),
      (if $s[.txid].listed then "\(.txid): ChainIndex.MempoolSnapshot lists it \($s[.txid].listed) times"
       else ($s[.txid].compactTransactionData.feeZat // null | zat) as $z | if $z != $compact_fee then
         "\(.txid): ChainIndex.MempoolSnapshot fee_zat \($z), node mempool fee \($fee)" else empty end end),
      (($r[.txid].native.location.inMempool.compactTransactionData.feeZat // null | zat) as $z
       | if $z != $compact_fee then
           "\(.txid): ChainIndex.Transaction in_mempool fee_zat \($z), node mempool fee \($fee)" else empty end),
      (if $l[.txid_b64] == null then empty
       elif $l[.txid_b64].listed then "\(.txid): CompactTxStreamer.GetMempoolTx lists it \($l[.txid_b64].listed) times"
       else ($l[.txid_b64].fee // 0) as $z | if $z != ($compact_fee // 0) then
         "\(.txid): CompactTxStreamer.GetMempoolTx fee \($z), node mempool fee \($fee)" else empty end end)')
  tally E7 $((total * 5 + listed)) "$lines"
  note E7 "pending version 7 transactions: $total at five surfaces, $listed of them also listed by GetMempoolTx; every pending fee surface serves the stated fee"
  # E11: only transactions with compact parts are listed, and each pending
  # CompactTx matches the node's script and post-quantum inputs and outputs.
  # shellcheck disable=SC2016 # a jq program, not a shell expansion
  lines=$(compared "pending CompactTx inputs and outputs" jq -rn "${inputs[@]}" "$prelude"' | select($l[.txid_b64] != null)
    | if $l[.txid_b64].listed then "\(.txid): CompactTxStreamer.GetMempoolTx lists it \($l[.txid_b64].listed) times"
      elif .compact == 0 then "\(.txid): CompactTxStreamer.GetMempoolTx lists it without compact parts"
      else ([($l[.txid_b64].vin // [])[] | {txid_b64: .prevoutTxid, vout: (.prevoutIndex // 0)}]) as $vin
      | ([($l[.txid_b64].vout // [])[] | {value: (.value | tonumber), script_b64: .scriptPubKey}]) as $vout
      | ([($l[.txid_b64].pqVin // [])[] | {txid_b64: .prevoutTxid, vout: (.prevoutIndex // 0)}]) as $pqvin
      | ([($l[.txid_b64].pqVout // [])[] | {value: (.value | tonumber), format: (.format // 0), scheme: (.scheme // 0), commitment_b64: .commitment, index: (.index // 0)}]) as $pqvout
      | (if $vin != [(.vin // [])[] | {txid_b64, vout}] then
           "\(.txid): pending CompactTx.vin has \($vin | length) inputs, node vin \(.vin // [] | length) and pqvin \(.pqvin // [] | length)"
         else empty end),
        (if $vout != [(.vout // [])[] | {value, script_b64}] then
           "\(.txid): pending CompactTx.vout has \($vout | length) outputs, node vout \(.vout // [] | length) and pqvout \(.pqvout // [] | length)"
         else empty end),
        (if $pqvin != [(.pqvin // [])[] | {txid_b64, vout}] then
           "\(.txid): pending CompactTx.pqVin has \($pqvin | length) inputs, node pqvin \(.pqvin // [] | length)"
         else empty end),
        (if $pqvout != [(.pqvout // [])[] | {value, format, scheme, commitment_b64, index: .n}] then
           "\(.txid): pending CompactTx.pqVout has \($pqvout | length) outputs, node pqvout \(.pqvout // [] | length)"
         else empty end) end')
  tally E11 "$listed" "$lines"
}

# Prints the lowest height of the newest blocks to replace in E8: down to the
# newest block holding a non-coinbase version 7 transaction with parts
# GetMempoolTx serves, so GetMempoolTx lists one, and to the newest holding
# any non-coinbase version 7 transaction. When a transaction in those blocks
# spends another one, the node could not take both back into its mempool, so
# only the newest version 7 block is replaced.
e8_replacement_height() {
  local tip=$1 chain newest compact
  chain=$(snapshot_node_chain "$work/e8-candidates.jsonl" "$activation" "$tip" \
    && cat "$work/e8-candidates.jsonl") || return 1
  newest=$(jq -s '[.[] | select(any(.txs[1:][]; .version == 7)) | .height] | max // empty' <<<"$chain")
  compact=$(jq -s '[.[] | select(any(.txs[1:][]; .version == 7 and .compact > 0)) | .height] | max // empty' <<<"$chain")
  [[ -n "$newest" ]] || return 0
  if [[ -n "$compact" ]] && (( compact < newest )) && jq -se --argjson f "$compact" '
      [.[] | select(.height >= $f) | .txs[1:][]] as $txs | [$txs[].txid] as $ids
      | all($txs[]; all((.vin + .pqvin)[]; .txid as $p | ($ids | index($p)) == null))' <<<"$chain" >/dev/null; then
    echo "$compact"
  else
    echo "$newest"
  fi
}

# Prints one line for each resubmitted transaction that the node's block TIP,
# with hash HASH and the transaction IDs in the JSON array MINED, does not hold,
# or that ChainIndex.Transaction does not report mined there. A read that
# fails is such a line.
mined_again_mismatches() {
  local tip=$1 hash=$2 mined=$3 txid
  while read -r txid; do
    if ! jq -e --arg t "$txid" 'index($t)' <<<"$mined" >/dev/null 2>&1; then
      echo "$txid: the node did not mine it into block $tip"
      continue
    fi
    wallet Transaction "{\"transaction_id\":\"$txid\"}" 2>&1 | jq -r --arg t "$txid" --arg h "$hash" \
      --argjson height "$tip" '(.location.mined.location // null) as $m
      | if $m == null or $m.blockHeight != $height or $m.blockHash != $h then
          "\($t): ChainIndex.Transaction location \(.location // .), node mined it at \($height) \($h)"
        else empty end' 2>/dev/null || echo "$txid: ChainIndex.Transaction failed after mining"
  done < <(jq -r .txid "$work/resubmitted.jsonl")
}

# E8: the newest blocks holding non-coinbase version 7 transactions are
# replaced by empty blocks, their transactions are resubmitted and served from
# the mempool, and they leave the mempool when the next block mines them.
check_e8() {
  local tip hash height block_hash pending mempool mined lines
  read -r tip hash <<<"$(node_tip)"
  if ! height=$(e8_replacement_height "$tip"); then
    mismatch E8 "the node chain from NU8 to $tip could not be read"
    return
  fi
  if [[ -z "$height" ]]; then
    mismatch E8 "no block after NU8 holds a non-coinbase version 7 transaction"
    return
  fi
  block_hash=$(block_hash_at "$height")
  snapshot_node_chain "$work/e8-blocks.jsonl" "$height" "$tip" \
    || { mismatch E8 "the node blocks $height to $tip could not be read"; return; }
  jq -c '.height as $h | .txs[1:][] | . + {height: $h}' "$work/e8-blocks.jsonl" >"$work/resubmitted.jsonl"
  echo "replacing blocks $height to $tip with $((tip - height + 1)) new blocks and resubmitting their $(jq -s length "$work/resubmitted.jsonl") transactions"
  invalidate "$block_hash"
  pending=$(rpc getrawmempool)
  [[ "$pending" == "[]" ]] || note E8 "the node returned $pending to its mempool after invalidateblock"
  rpc generate "[$((tip - height + 1))]" >/dev/null
  follow_node E8 "after replacing blocks $height to $tip with new blocks"
  check_addresses E5 e8-replaced
  while read -r hex; do
    rpc sendrawtransaction "[\"$hex\"]" >/dev/null || mismatch E8 "the node refused a resubmitted transaction"
  done < <(jq -r .hex "$work/resubmitted.jsonl")
  mempool="$work/node-mempool.json"
  rpc getrawmempool '[true]' >"$mempool"
  echo "node mempool: $(jq -c 'keys' "$mempool")"
  if wait_for_mempool present "$work/resubmitted.jsonl"; then
    passed E8
    check_mempool_surfaces "$mempool"
  else
    mismatch E8 "the mempool surfaces did not list every resubmitted transaction within ${timeout_secs}s"
  fi

  rpc generate '[1]' >/dev/null
  read -r tip hash <<<"$(node_tip)"
  mined=$(rpc getblock "[\"$hash\",1]" | jq -c '.tx')
  if ! wait_for_tip "$tip" "$hash"; then
    mismatch E8 "Zinder did not reach block $tip, which mined the resubmitted transactions"
    return
  fi
  passed E8
  if wait_for_mempool absent "$work/resubmitted.jsonl"; then passed E8; else
    mismatch E8 "a mempool surface still lists a mined transaction after ${timeout_secs}s"; fi
  lines=$(mined_again_mismatches "$tip" "$hash" "$mined")
  tally E8 "$(jq -s length "$work/resubmitted.jsonl")" "$lines"
  [[ -z "$postgres_active" ]] || wait_for_postgres_tip E8 "$tip" "$hash" || true
  check_addresses E5 e8-mined
  # The original blocks' branch is now shorter, so reconsidering it leaves the
  # node where it is.
  reconsider "$block_hash"
  follow_node E8 "after reconsidering the original block $height"
  # Invalidate it again. Its blocks hold the resubmitted transactions, and as a
  # competing branch the node could build the E6 replacement blocks on it,
  # which would keep the spends E6 needs reorganized out.
  invalidate "$block_hash"
  note E8 "transactions of blocks $height to $((tip - 1)) resubmitted after replacing them: $(jq -s length "$work/resubmitted.jsonl"), mined again at $tip; the opaque-entry half is covered offline"
}

# Prints the post-quantum outpoints that blocks FROM to the tip spend and
# that a block below FROM created, with the input that spends each.
reorganized_spends() {
  local from=$1
  snapshot_node_chain "$work/reorg-range.jsonl" "$activation" || return 1
  jq -sc --argjson f "$from" '
    [.[] | select(.height < $f) | .txs[].txid] as $older
    | [.[] | select(.height >= $f) | .height as $h | .hash as $b | .txs[] | .txid as $t | .pqvin | to_entries[]
       | .value.txid as $p | select(($older | index($p)) != null)
       | {key: "\(.value.txid):\(.value.vout)", txid: .value.txid, n: .value.vout,
          spender: {txid: $t, input: .key, height: $h, hash: $b}}]' "$work/reorg-range.jsonl"
}

# Looks up each reorganized outpoint in the checkpoint's node and WalletIndex
# answers. The replacement must unspend it, and the original branch must
# restore its original spender.
check_reorganized_spends() {
  local label=$1 want=$2 spends=$3 lines
  [[ "$(jq length "$spends")" != 0 ]] || return 0
  # shellcheck disable=SC2016 # a jq program, not a shell expansion
  lines=$(compared "$label reorganized spends" jq -rn --slurpfile s "$spends" \
    --slurpfile node "$last_checkpoint/spend-expected.json" \
    --slurpfile answers "$last_checkpoint/spend-answers.json" --arg want "$want" --arg label "$label" '
    INDEX($node[0] | to_entries[]; .value.key) as $checkpoint
    | $s[0][] as $e | $checkpoint[$e.key] as $entry
    | if $entry == null then
        "\($label) \($e.key): the checkpoint does not cover this outpoint"
      elif $want == "unspent" and $entry.value.status != "unspent" then
        "\($label) \($e.key): the node reports \($entry.value.status), so the round does not restore the coin as unspent"
      elif $want == "spent" and ($entry.value.status != "spent" or $entry.value.spender != $e.spender) then
        "\($label) \($e.key): the node does not show the original spender \($e.spender.txid) at \($e.spender.height)"
      else
        ($answers[0][$entry.key] // {}) as $g
        | if $want == "unspent" and $g.unspent == null then
            "\($label) \($e.key): WalletIndex.TransparentOutpointSpendStatus \($g), node: unspent again"
          elif $want == "spent" and ($g.spentBy.spendingTransactionId != $e.spender.txid
            or $g.spentBy.inputIndex != $e.spender.input or $g.spentBy.postQuantumInput != true
            or $g.spentBy.block != {height: $e.spender.height, blockHash: $e.spender.hash}) then
            "\($label) \($e.key): WalletIndex.TransparentOutpointSpendStatus \($g), node: spent by \($e.spender.txid) at \($e.spender.height)"
          else empty end
      end')
  tally E6 "$(jq length "$spends")" "$lines"
}

# Replaces the newest DEPTH blocks with a longer branch, returns the node to
# the original blocks on what is then the shorter branch, and makes that
# branch the longer one again. Zinder must follow each switch to the node's
# tip with the node's blocks and address answers, ready and without a hold.
reorg_round() {
  local label=$1 depth=$2 tip tip_hash height original replacement now now_hash spends
  read -r tip tip_hash <<<"$(node_tip)"
  height=$((tip - depth + 1))
  original=$(block_hash_at "$height")
  spends="$work/reorg-$label-spends.json"
  if ! reorganized_spends "$height" >"$spends"; then
    mismatch E6 "$label: the node chain from $activation could not be read, so no spend is checked"
    echo '[]' >"$spends"
  fi
  echo "$label reorg: replacing blocks $height to $tip with $((depth + 1)) new blocks;" \
    "it reorganizes out the spend of $(jq -c 'map(.key)' "$spends")"
  if [[ "$label" == deep && "$(jq length "$spends")" == 0 ]]; then
    mismatch E6 "deep: blocks $height to $tip spend no post-quantum coin that an older block created"
  fi
  invalidate "$original"
  rpc generate "[$((depth + 1))]" >/dev/null
  follow_node E6 "$label, on the replacement branch"
  check_ready E6 "$label, on the replacement branch"
  snapshot_node_chain "$work/node-$label-replacement.jsonl" $((height - 1)) \
    || mismatch E6 "$label: the node chain on the replacement branch could not be read"
  compare_chain E6 "$work/node-$label-replacement.jsonl"
  check_addresses E6 "$label-replacement"
  check_reorganized_spends "$label, on the replacement branch" unspent "$spends"

  replacement=$(block_hash_at "$height")
  echo "$label reorg: returning to the original blocks $height to $tip"
  reconsider "$original"
  invalidate "$replacement"
  read -r now now_hash <<<"$(node_tip)"
  [[ "$now $now_hash" == "$tip $tip_hash" ]] \
    || mismatch E6 "$label: the node returned to $now $now_hash, not the original tip $tip $tip_hash"
  follow_node E6 "$label, back on the shorter original branch"
  check_ready E6 "$label, back on the original branch"
  snapshot_node_chain "$work/node-$label-original.jsonl" $((height - 1)) \
    || mismatch E6 "$label: the node chain on the original branch could not be read"
  compare_chain E6 "$work/node-$label-original.jsonl"
  check_addresses E6 "$label-original"
  check_reorganized_spends "$label, back on the original branch" spent "$spends"

  rpc generate '[2]' >/dev/null
  reconsider "$replacement"
  read -r now now_hash <<<"$(node_tip)"
  (( now == tip + 2 )) \
    || mismatch E6 "$label: after reconsidering the replacement branch the node is at $now, not $((tip + 2))"
  follow_node E6 "$label, after extending the original branch"
  check_addresses E6 "$label-extended"
  reorganized_spend_count=$((reorganized_spend_count + $(jq length "$spends")))
}

# E6: a one-block reorg and a deeper one that reorganizes out the newest block
# that spends a post-quantum coin, with every address compared at each step.
check_e6() {
  local tip hash height deep=""
  reorg_round shallow 1
  read -r tip hash <<<"$(node_tip)"
  for ((height = tip - 1; height >= activation; height--)); do
    if rpc getblock "[\"$(block_hash_at "$height")\",2]" \
        | jq -e '[.tx[] | (.pqvin // [])[]] | length > 0' >/dev/null; then
      deep=$((tip - height + 1))
      break
    fi
  done
  [[ -n "$deep" ]] || deep=3
  reorg_round deep "$deep"
  snapshot_node_chain "$work/node-chain-final.jsonl" || mismatch E6 "the final node chain could not be read"
  compare_chain E6 "$work/node-chain-final.jsonl"
  note E6 "reorgs of 1 and $deep blocks, each to a longer branch and back to a shorter one, with every address compared at each of the six steps; $reorganized_spend_count post-quantum coins unspent again while their spend was reorganized out and spent again on the original branch"
}

# E12: each native service advertises the capabilities whose bytes changed
# meaning with post-quantum keys under their new names, none of the names they
# replace, and contract revision 18 or later. Ingest advertises its mempool
# names whichever mempool source it reads, and ChainIndex advertises its
# mempool names when ingest control does, so every name is expected with or
# without the node indexer.
check_capabilities() {
  local lines
  {
    wallet ServerInfo '{}' | jq -c '{service: "ChainIndex", info: .info.common}' \
      || echo '{"service":"ChainIndex"}'
    explorer ServerInfo '{}' | jq -c '{service: "ExplorerQuery", info: .info.common}' \
      || echo '{"service":"ExplorerQuery"}'
    ingest_control ServerInfo '{}' | jq -c '{service: "IngestControl", info: .serverInfo}' \
      || echo '{"service":"IngestControl"}'
  } >"$work/server-info.jsonl" 2>>"$work/grpc-errors.log"
  # shellcheck disable=SC2016 # a jq program, not a shell expansion
  lines=$(compared ServerInfo jq -rn --slurpfile infos "$work/server-info.jsonl" '
    {ChainIndex: {
       current: ["chain.read.transaction_by_id_v3", "wallet.read.transparent_outpoint_spend_status_v2",
         "chain.snapshot.mempool_v4", "chain.events.mempool_v3"],
       retired: ["wallet.read.transaction_by_id_v2", "wallet.read.transparent_outpoint_spend_status_v1",
         "wallet.snapshot.mempool_v3", "wallet.events.mempool_v2"]},
     ExplorerQuery: {
       current: ["explorer.search_v2", "explorer.transparent_address.activity_v3",
         "explorer.transparent_address.deltas_v2", "explorer.transaction.detail_v5"],
       retired: ["explorer.search_v1", "explorer.transparent_address.activity_v2",
         "explorer.transparent_address.deltas_v1", "explorer.transaction.detail_v4"]},
     IngestControl: {
       current: ["ingest.control.mempool_snapshot_v4", "ingest.control.mempool_transaction_v3",
         "ingest.control.mempool_events_v3"],
       retired: ["ingest.control.mempool_snapshot_v3", "ingest.control.mempool_transaction_v2",
         "ingest.control.mempool_events_v2"]}} as $want
    | $infos[] | .service as $s | (.info.capabilities // []) as $has
    | (if .info == null then "\($s).ServerInfo failed"
       elif (.info.contractRevision // 0) < 18 then
         "\($s).ServerInfo contract_revision \(.info.contractRevision), expected 18 or later"
       else empty end),
      ($want[$s].current - $has | if length > 0 then "\($s) does not advertise \(.)" else empty end),
      ([$want[$s].retired[] | select(IN($has[]))]
        | if length > 0 then "\($s) still advertises the retired \(.)" else empty end)')
  tally E12 9 "$lines"
  note E12 "$(jq -sr 'map("\(.service) revision \(.info.contractRevision // "none")") | join(", ")' \
    "$work/server-info.jsonl")"
}

# E13: ExplorerQuery.Search names every compared address as one transparent
# address with its lock hash: a script address as P2PKH or not, and a
# post-quantum lookup string with its key.
check_search() {
  local record answer lines
  : >"$work/search.jsonl"
  while read -r record; do
    answer=$(explorer Search "$(jq -c '{query: .address}' <<<"$record")" 2>>"$work/grpc-errors.log" \
      | jq -c .) && [[ -n "$answer" ]] || answer='{"failed": true}'
    jq -c --argjson r "$record" '{record: $r, answer: .}' <<<"$answer" >>"$work/search.jsonl"
  done <"$work/addresses.jsonl"
  # shellcheck disable=SC2016 # a jq program, not a shell expansion
  lines=$(compared ExplorerQuery.Search jq -r '.record as $r
    | [(.answer.candidates // [])[] | .transparentAddress // empty
       | {canonicalForm, lockHash, isP2pkh, postQuantum}] as $got
    | [{canonicalForm: $r.address, lockHash: $r.lock_hash,
        isP2pkh: ($r.kind == "script" and ($r.address | startswith("tm"))),
        postQuantum: (if $r.kind == "post_quantum" then $r.lock else null end)}] as $want
    | if .answer.failed then "\($r.address): ExplorerQuery.Search failed; see grpc-errors.log"
      elif $got != $want then
        "\($r.address): ExplorerQuery.Search transparent_address candidates \($got), expected \($want)"
      else empty end' "$work/search.jsonl")
  tally E13 "$(jq -s length "$work/search.jsonl")" "$lines"
  note E13 "$(jq -s '[.[] | select(.record.kind == "post_quantum")] | length' "$work/search.jsonl") post-quantum and $(jq -s '[.[] | select(.record.kind == "script")] | length' "$work/search.jsonl") script addresses searched"
}

# Writes every address the node chain CHAIN pays to FILE, one JSON line each,
# with its type and the node's getaddressbalance balance: script addresses and
# post-quantum keys of format 0 by their lookup string. It fails when a balance
# read fails.
node_paid_addresses() {
  local chain=$1 out=$2 keys address balance
  keys=$(jq -r '.txs[].pqvout[] | select(.format == 0) | "\(.scheme) \(.commitment)"' "$chain" | sort -u)
  {
    jq -r '.txs[].vout[].address // empty' "$chain" | sort -u
    [[ -z "$keys" ]] || python3 -I -c "$pq_lookup_program" turegtest <<<"$keys"
  } | while read -r address; do
    balance=$(rpc getaddressbalance "$(jq -nc --arg a "$address" '[{addresses: [$a]}]')" | jq .balance) \
      && [[ -n "$balance" ]] || return 1
    jq -nc --arg a "$address" --argjson b "$balance" '{address: $a, balance: $b,
      type: (if ($a | startswith("turegtest1")) then "PostQuantum"
             elif ($a | startswith("t2")) then "P2SH" else "P2PKH" end)}'
  done >"$out"
}

# Definitions the Cipherscan supply comparisons share: `zat` converts a ZEC
# amount, and `funded` lists the node's addresses ($node) with a balance.
# shellcheck disable=SC2016 # a jq program, not a shell expansion
cipherscan_supply_definitions='
  def zat: if type == "number" then . * 100000000 | round else null end;
  def funded: [$node[] | select(.balance > 0)];
'

# The jq program that compares the Cipherscan rich-list pages ($pages) with the
# node's balances ($node). One check per funded address, then three. An
# address ranked more than once fails its check.
# shellcheck disable=SC2016 # a jq program, not a shell expansion
compare_rich_list_program="$cipherscan_supply_definitions$listing_definitions"'
  funded as $funded
  | [$pages[] | (.addresses // [])[] | {address, zat: (.balance | zat)}] as $ranked
  | ($ranked | by_id(.address)) as $by_address
  | ($funded[] | . as $f | $by_address[$f.address] as $got
     | if $got == null then "\($f.address): /api/rich-list leaves it out, node getaddressbalance \($f.balance)"
       elif $got.listed then "\($f.address): /api/rich-list ranks it \($got.listed) times"
       elif $got.zat != $f.balance then
         "\($f.address): /api/rich-list balance \($got.zat) zat, node getaddressbalance \($f.balance)"
       else empty end),
    ([$ranked[] | select(.address | IN($funded[].address) | not)]
      | if length > 0 then "/api/rich-list ranks \(.), which the node reports no balance for" else empty end),
    ([$pages[] | (.unavailable // [])[]]
      | if length > 0 then "/api/rich-list reports unavailable fields: \(.)" else empty end),
    ([$pages[] | .failed // empty] | if length > 0 then "/api/rich-list \(join("; "))" else empty end)
'

# The jq program that compares the Cipherscan transparent supply breakdown
# ($b[0]) with the node's balances ($node) and transparent pool ($pool). Six
# checks.
# shellcheck disable=SC2016 # a jq program, not a shell expansion
compare_breakdown_program="$cipherscan_supply_definitions"'
  $b[0] as $breakdown
  | funded as $funded
  | ($funded | map(.balance) | add // 0) as $classified
  | (["P2PKH", "P2SH", "PostQuantum"][] as $type
      | [$funded[] | select(.type == $type)] as $want
      | [($breakdown.addressTypes // [])[] | select(.type == $type)] as $listed | $listed[0] as $got
      | if $got == null then "/api/supply/transparent-breakdown lists no \($type) type"
        elif ($listed | length) > 1 then
          "/api/supply/transparent-breakdown lists the \($type) type \($listed | length) times"
        elif $got.addressCount != ($want | length) or ($got.totalBalance | zat) != ($want | map(.balance) | add // 0)
        then "/api/supply/transparent-breakdown \($type): \($got.addressCount) addresses holding \($got.totalBalance | zat) zat, node \($want | length) holding \($want | map(.balance) | add // 0)"
        else empty end),
    (if ($breakdown.transparentTotal | zat) != $pool then
       "/api/supply/transparent-breakdown transparentTotal \($breakdown.transparentTotal | zat) zat, node transparent pool \($pool)"
     else empty end),
    (if ($breakdown.indexedStandardTotal | zat) != $classified then
       "/api/supply/transparent-breakdown indexedStandardTotal \($breakdown.indexedStandardTotal | zat) zat, node balances add up to \($classified)"
     else empty end),
    ((if $pool == null then null else $pool - $classified end) as $rest
     | if ($breakdown.unattributedTransparent | zat) != $rest then
         "/api/supply/transparent-breakdown unattributedTransparent \($breakdown.unattributedTransparent | zat) zat, node pool minus balances \($rest)"
       else empty end)
'

# Writes every Cipherscan rich-list page to FILE, one JSON line each. A read
# that fails or answers something other than a page ends the list with a
# {failed} line, which the comparison reports.
fetch_rich_list() {
  local out=$1 offset=0 page
  : >"$out"
  while :; do
    if ! page=$(cipherscan "/api/rich-list?limit=500&offset=$offset" 2>>"$work/cipherscan/errors.log"); then
      jq -nc --arg p "offset $offset failed: $(head -c 300 <<<"$page")" '{failed: $p}' >>"$out"
      return
    fi
    if ! jq -ce 'select(type == "object" and (.addresses | type) == "array")' <<<"$page" >>"$out" 2>/dev/null; then
      jq -nc --arg p "offset $offset answered something other than a page: $(head -c 300 <<<"$page")" \
        '{failed: $p}' >>"$out"
      return
    fi
    jq -e '.pagination.hasNext == true' <<<"$page" >/dev/null || break
    offset=$((offset + 500))
  done
}

# Prints the rich-list mismatches against the node balances in DIR.
rich_list_mismatches() {
  jq -rn --slurpfile node "$1/node-balances.jsonl" --slurpfile pages "$1/rich-list.jsonl" \
    "$compare_rich_list_program"
}

breakdown_at_tip() {
  jq -e --argjson t "$2" '.coverage.rankingHeight == $t and .coverage.valuePoolHeight == $t' \
    "$1" >/dev/null 2>&1
}

# Reads /api/supply/transparent-breakdown into DIR until it answers at TIP or
# DEADLINE passes. Prints `gap` when it answers that no wallet endpoint serves
# chain value pools, which happens when the writer's node does not report them.
await_breakdown() {
  local dir=$1 tip=$2 deadline=$3
  while :; do
    cipherscan /api/supply/transparent-breakdown >"$dir/breakdown.json" 2>>"$dir/errors.log" || true
    breakdown_at_tip "$dir/breakdown.json" "$tip" && return
    if jq -e '.code == "upstream_error" and (.error | contains("chain.read.chain_value_pools_at_tip_v1"))' \
      "$dir/breakdown.json" >/dev/null 2>&1; then
      echo gap
      return
    fi
    (( SECONDS < deadline )) || return
    sleep 1
  done
}

# E14: at the node tip, the Cipherscan rich list ranks every address the node
# reports a balance for, post-quantum keys by their lookup string, at the
# node's balance, and the transparent supply breakdown counts each address
# type, the pool, and its unattributed rest as the node does. The breakdown
# needs a wallet endpoint that serves chain value pools; without one it is a
# documented gap, and the rich list, which reports no height, is read again
# until it matches the node or the deadline passes.
check_cipherscan_supply() {
  local chain=$1 dir="$work/cipherscan" tip pool deadline lines funded
  mkdir -p "$dir"
  tip=$(rpc getblockcount)
  if ! node_paid_addresses "$chain" "$dir/node-balances.jsonl"; then
    mismatch E14 "the node's address balances could not be read, so the supply checks did not run"
    return
  fi
  funded=$(jq -s '[.[] | select(.balance > 0)] | length' "$dir/node-balances.jsonl")
  pool=$(rpc getblockchaininfo | jq '[.valuePools[] | select(.id == "transparent")][0].chainValueZat')
  deadline=$((SECONDS + timeout_secs))
  if [[ "$(await_breakdown "$dir" "$tip" "$deadline")" == gap ]]; then
    documented_gap E14 "/api/supply/transparent-breakdown answers 502 because no wallet endpoint in this composition serves chain.read.chain_value_pools_at_tip_v1"
    while :; do
      fetch_rich_list "$dir/rich-list.jsonl"
      lines=$(compared /api/rich-list rich_list_mismatches "$dir")
      if [[ -z "$lines" ]] || (( SECONDS >= deadline )); then break; fi
      sleep 1
    done
    tally E14 $((funded + 3)) "$lines"
  else
    if breakdown_at_tip "$dir/breakdown.json" "$tip"; then
      passed E14
    else
      mismatch E14 "/api/supply/transparent-breakdown did not answer at the node tip $tip: $(head -c 500 "$dir/breakdown.json")"
    fi
    fetch_rich_list "$dir/rich-list.jsonl"
    lines=$(compared /api/rich-list rich_list_mismatches "$dir")
    tally E14 $((funded + 3)) "$lines"
    lines=$(compared /api/supply/transparent-breakdown jq -rn --slurpfile node "$dir/node-balances.jsonl" \
      --slurpfile b "$dir/breakdown.json" --argjson pool "$pool" "$compare_breakdown_program")
    tally E14 6 "$lines"
  fi
  note E14 "$(jq -sr '[.[] | select(.balance > 0)] | "\(length) funded addresses at the tip, \([.[] | select(.type == "PostQuantum")] | length) of them post-quantum holding \([.[] | select(.type == "PostQuantum") | .balance] | add // 0) zat"' "$dir/node-balances.jsonl"); node transparent pool $pool zat"
}

# The jq program that compares the displaced-block archive ($archived) with the
# blocks the node served ($seen) and its final chain ($final). Two checks per
# archived block, then one for completeness and one for the capability. The
# archive holds one entry per displacement, so a block displaced twice appears
# twice, but never twice under one displacement event.
# shellcheck disable=SC2016 # a jq program, not a shell expansion
compare_displaced_program='
  def script_outputs: [.vout[] | {outputIndex: .n, valueZat: (.value | tostring), scriptPubKey: .script_b64}];
  def post_quantum_outputs: [.pqvout[]
    | {outputIndex: .n, valueZat: (.value | tostring), lock: {format, scheme, commitment: .commitment_b64}}];
  def node_coinbase: .coinbase | {script: script_outputs, post_quantum: post_quantum_outputs};
  def archived_coinbase: {
    script: [(.coinbaseOutputs // [])[] | {outputIndex, valueZat, scriptPubKey}],
    post_quantum: [(.postQuantumCoinbaseOutputs // [])[] | {outputIndex, valueZat, lock}]};
  INDEX($seen[]; .hash) as $by_hash
  | INDEX($final[] | {hash, height, coinbase: (.txs[0] | {vout, pqvout})}; .height | tostring) as $by_height
  | [$final[].hash] as $best
  | ($archived[] | .block as $b | .currentCanonicalBlock as $c | $by_hash[$b.blockHash] as $n
     | (if $n == null then "displaced block \($b.blockHash): the node never served it"
        elif $b.blockHeight != $n.height or $b.transactionIds != $n.txids
          or ($b | archived_coinbase) != ($n | node_coinbase) then
          "displaced block \($b.blockHash) at \($n.height): ExplorerQuery.DisplacedBlockHistory \($b | {blockHeight, transactionIds} + archived_coinbase), node \($n | {height, txids} + node_coinbase)"
        else empty end),
       ($by_height[$b.blockHeight | tostring] as $now
        | if $now == null then "displaced block \($b.blockHash): the node has no block at \($b.blockHeight)"
          elif $c.blockHash != $now.hash or ($c | archived_coinbase) != ($now | node_coinbase) then
            "displaced block \($b.blockHash): current_canonical_block \($c | {blockHash} + archived_coinbase), node \($now | {hash} + node_coinbase)"
          else empty end)),
    ($archived | group_by([.block.displacementEventSequence, .block.blockHash])[] | select(length > 1)
      | "displaced block \(.[0].block.blockHash): ExplorerQuery.DisplacedBlockHistory lists it \(length) times under displacement event \(.[0].block.displacementEventSequence)"),
    (([$seen[].hash] | unique) - $best - [$archived[].block.blockHash]
      | if length > 0 then "the node left its best chain with \(.), which ExplorerQuery.DisplacedBlockHistory does not list"
        else empty end),
    ("explorer.chain.displaced_block_history_v1"
      | if IN($infos[] | select(.service == "ExplorerQuery") | (.info.capabilities // [])[]) then empty
        else "ExplorerQuery does not advertise \(.)" end)
'

# E15: ExplorerQuery.DisplacedBlockHistory archives every block that left the
# node's best chain, each with its transaction IDs and its script and
# post-quantum coinbase outputs as the node served them, beside the node's
# current block at that height. Run it after check_capabilities.
check_displaced_blocks() {
  local final=$1 lines count
  if ! pages cursor 'if .[0].hasMore then .[0].nextCursor else null end' '{"page_size":100}' \
      explorer DisplacedBlockHistory 2>>"$work/grpc-errors.log" \
      | jq -c '.[] | (.entries // [])[]' >"$work/displaced.jsonl"; then
    mismatch E15 "ExplorerQuery.DisplacedBlockHistory failed; see grpc-errors.log"
  fi
  count=$(jq -s length "$work/displaced.jsonl")
  lines=$(compared ExplorerQuery.DisplacedBlockHistory jq -rn --slurpfile seen "$work/node-blocks-seen.jsonl" \
    --slurpfile final "$final" \
    --slurpfile archived "$work/displaced.jsonl" --slurpfile infos "$work/server-info.jsonl" \
    "$compare_displaced_program")
  tally E15 $((2 * count + 2)) "$lines"
  note E15 "$count displaced blocks archived, $(jq -s '[.[].block.postQuantumCoinbaseOutputs // [] | .[]] | length' "$work/displaced.jsonl") post-quantum coinbase outputs among them"
}

# E16: mined version 7 transactions carrying a ZIP 233 NSM delta (bundle
# type 6, variant 0) are served with the node's raw bytes at their mined
# location, decode as version 7 in Explorer, and keep paid_fee_zat equal to
# the negated fee bundle delta (or 0 when ZIP 248 elides a zero fee delta)
# rather than folding in the NSM delta.
check_e16() {
  local count lines total_nsm
  count=$(jq -s '[.[] | select(.nsm_delta != null)] | length' "$work/v7-transactions.jsonl")
  if (( count == 0 )); then
    not_run[E16]="the node chain holds no ZIP 233 NSM transaction"
    return
  fi
  # shellcheck disable=SC2016 # a jq program, not a shell expansion
  lines=$(compared "mined ZIP 233 NSM transactions" jq -rn --slurpfile txs "$work/v7-transactions.jsonl" \
    --slurpfile reads "$work/transaction-reads.json" "$fee_definitions"'
    $reads[0] as $r
    | $txs[] | select(.nsm_delta != null)
    | ($r[.txid].native.location.mined // null) as $m | ($r[.txid].detail // null) as $d
    | (-(.fee_delta // 0)) as $fee
    | (if $m == null then "\(.txid): ChainIndex.Transaction does not report it mined"
       elif $m.location.blockHeight != .height or $m.location.txIndexInBlock != .index then
         "\(.txid): ChainIndex.Transaction location \($m.location), node height \(.height) index \(.index)"
       else empty end),
      (if $m != null and $m.rawTransactionBytes != .hex_b64 then
         "\(.txid): ChainIndex.Transaction bytes differ from node getrawtransaction verbosity 0"
       else empty end),
      (if $d == null then "\(.txid): ExplorerQuery.TransactionDetail failed"
       elif $d.facts.version.kind != "TRANSACTION_VERSION_KIND_V7" then
         "\(.txid): ExplorerQuery.TransactionDetail version \($d.facts.version)"
       else empty end),
      (if $d != null and .index > 0 then
         (($d.paidFeeZat // null | zat) as $paid
          | if $fee < 0 then "\(.txid): the node reports a positive fee delta \(.fee_delta)"
            elif $paid != $fee then
              "\(.txid): ExplorerQuery.TransactionDetail paid_fee_zat \($paid), node fee \($fee) (nsm_delta \(.nsm_delta))"
            else empty end)
       else empty end)')
  tally E16 $((count * 4)) "$lines"
  total_nsm=$(jq -s '[.[] | select(.nsm_delta != null) | -.nsm_delta] | add // 0' "$work/v7-transactions.jsonl")
  note E16 "$count ZIP 233 NSM transactions ($total_nsm zat removed from circulation)"
}

not_run[E9]="run the Zebra 8.0.1 and Zakura 1.10.2 live suites in the Testing runbook"
not_run[E10]="covered offline; the NU8 Regtest node schedules no upgrade this build cannot decode"
checkpoint_count=0
last_checkpoint=""
reorganized_spend_count=0

step "node $rpc_addr"
chain=$(rpc getblockchaininfo)
activation=$(jq -r '[.upgrades[] | select(.name == "NU8")][0].activationheight // empty' <<<"$chain")
[[ -n "$activation" ]] || abort "the node does not schedule NU8: $(jq -c '[.upgrades[].name]' <<<"$chain")"
read -r start_tip start_hash <<<"$(node_tip)"
echo "NU8 activates at $activation; node tip $start_tip $start_hash"
snapshot="$work/node-chain.jsonl"
snapshot_node_chain "$snapshot" || abort "the node chain could not be read"
check_e1
collect_addresses
# Blocks below NU8 never change during the run; index them once.
for ((height = 1; height < activation; height++)); do
  rpc getblock "[\"$height\",1]" | jq -c '{height, hash, tx}'
done >"$work/node-blocks-below.jsonl"

step "start Zinder below NU8"
# Rewind the node to below NU8 in stages: invalidate the block after each
# block with post-quantum parts, newest first, then the activation block, so
# reconsidering them oldest first stops the node after each such block. The
# chain holds such blocks, because collect_addresses found post-quantum keys.
mapfile -t stages < <(jq -sr --argjson a "$activation" --argjson t "$start_tip" '
  ([$a] + [.[] | select(.height >= $a and any(.txs[]; (.pqvin | length) + (.pqvout | length) > 0))
    | .height + 1 | select(. <= $t)]) | unique | reverse | .[]' "$snapshot")
for height in "${stages[@]}"; do
  invalidate "$(jq -r --argjson h "$height" 'select(.height == $h) | .hash' "$snapshot")"
done
read -r below_tip below_hash <<<"$(node_tip)"
echo "node rewound to $below_tip $below_hash; it will stop after each of $(( ${#stages[@]} )) stages"
start_zinder
postgres_problem=""
start_postgres_composition
wait_for_tip "$below_tip" "$below_hash" || abort "Zinder did not sync to the node below NU8"
check_activation_schedule
[[ -z "$postgres_active" ]] || wait_for_postgres_tip E3 "$below_tip" "$below_hash" || true

step "E3, E4, E5: follow across NU8, one post-quantum block at a time"
for ((index = ${#stages[@]} - 1; index >= 0; index--)); do
  reconsider "$(jq -r --argjson h "${stages[index]}" 'select(.height == $h) | .hash' "$snapshot")"
  read -r tip hash <<<"$(node_tip)"
  if wait_for_tip "$tip" "$hash"; then passed E3; else
    mismatch E3 "Zinder did not follow from $below_tip across NU8 at $activation to $tip $hash"
    abort "stopping: Zinder did not follow the node"
  fi
  [[ -z "$postgres_active" ]] || wait_for_postgres_tip E3 "$tip" "$hash" || true
  check_ready E3 "after reaching $tip"
  check_addresses E5 "staged-$tip"
done
read -r tip hash <<<"$(node_tip)"
[[ "$tip $hash" == "$start_tip $start_hash" ]] \
  || mismatch E3 "after the last stage the node is at $tip $hash, not its starting tip $start_tip $start_hash"

step "E2, E4, E7, E11, E16: mined chain"
compare_chain E2 "$snapshot"
note E2 "served blocks 1 to $tip and the genesis parent"
jq -c '.height as $h | .txs[] | select(.version == 7 or (.pqvin | length) + (.pqvout | length) > 0)
  | . + {height: $h}' "$snapshot" >"$work/v7-transactions.jsonl"
jq -r .txid "$work/v7-transactions.jsonl" | read_transactions "$work/transaction-reads.json"
collect_compact_blocks "$tip"
check_e4
check_e4_spent_values
check_e7_mined
check_e11
check_e16

step "E8: version 7 transactions in the mempool"
check_e8

step "E3: mine on top"
rpc generate '[2]' >/dev/null
follow_node E3 "after mining two blocks"
check_ready E3 "after mining"
note E3 "followed from $below_tip across NU8 at $activation in ${#stages[@]} stages, then mined blocks to $(rpc getblockcount)"

step "E6: reorgs"
check_e6

step "E5, E11: final addresses"
check_addresses E5 final
check_lightwalletd_refusals
if [[ -n "$postgres_active" ]]; then
  postgres_state="compared at every checkpoint"
elif [[ -n "$postgres_problem" ]]; then
  postgres_state="not run: $postgres_problem"
else
  postgres_state="compared until it fell behind the node"
fi
note E5 "$(jq -s '[.[] | select(.kind == "post_quantum")] | length' "$work/addresses.jsonl") post-quantum and $(jq -s '[.[] | select(.kind == "script")] | length' "$work/addresses.jsonl") script addresses at $checkpoint_count checkpoints; $(grep -c '^funded' <(sort -u "$work/address-states.txt")) post-quantum addresses checked while funded and $(grep -c '^spent' <(sort -u "$work/address-states.txt")) after a spend; PostgreSQL light-wallet forwarded script reads $postgres_state"

step "E12 to E15: capabilities, search, Cipherscan supply, and displaced blocks at the final tip"
check_capabilities
check_search
check_cipherscan_supply "$work/node-chain-final.jsonl"
check_displaced_blocks "$work/node-chain-final.jsonl"

report
