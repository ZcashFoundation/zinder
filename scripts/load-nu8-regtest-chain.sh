#!/usr/bin/env bash
# Loads the NU8 Regtest chain fixture into a fresh Regtest node.
#
#   scripts/load-nu8-regtest-chain.sh <node-rpc-url>
#
# Start the node with empty state on the fixture's upgrade schedule, such as
# deploy/zebra/regtest-nu8.toml, with cookie auth turned off and a miner
# address configured. The script refuses a node whose schedule or consensus
# branch IDs differ from the fixture's.
#
# The fixture is crates/zinder-testkit/fixtures/zakura-nu8-regtest-chain.json.
# Its blocks below NU8 are submitted as they are. Its block headers from NU8
# onward commit to an authorizing data root that predates the current version 7
# authorizing digest, so a node refuses those blocks. Their transactions still
# verify, so the script sends each block's transactions to the node's mempool
# and mines one block with `generate`, which keeps every transaction at its
# original height. The `print_nu8_fixture_transactions` example of
# zinder-testkit splits the blocks into transactions; the script runs it with
# `cargo run`, or runs the binary NU8_FIXTURE_TRANSACTIONS_BIN names. The
# script needs `curl` and `jq`.
#
# With NU8_FIXTURE_PENDING_LAST_BLOCK=1 the script sends the last fixture
# block's transactions to the mempool and leaves them pending instead of
# mining that block, so the node serves a mempool of version 7 transactions
# one block below the fixture tip. Mine one block to finish the fixture.
set -euo pipefail

if [[ $# -ne 1 ]]; then
  echo >&2 "usage: load-nu8-regtest-chain.sh <node-rpc-url>"
  exit 2
fi
rpc_url="$1"
repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
fixture="$repo_root/crates/zinder-testkit/fixtures/zakura-nu8-regtest-chain.json"

# Prints the result of a JSON-RPC call whose parameters arrive on standard
# input, or exits with the node's answer. Post-quantum transactions can exceed
# the kernel's limit on one command-line argument, so request bodies never
# pass through argv.
rpc_stdin() {
  local method="$1" response
  response="$(jq -c --arg method "$method" '{jsonrpc: "2.0", id: 1, method: $method, params: .}' \
    | curl -sS --max-time 120 -H 'content-type: application/json' --data-binary @- "$rpc_url")" || true
  if ! jq -e 'has("result") and .error == null' <<<"$response" >/dev/null 2>&1; then
    echo >&2 "node $method failed: ${response:-no response}"
    exit 1
  fi
  jq -c '.result' <<<"$response"
}

rpc() {
  rpc_stdin "$1" <<<"$2"
}

# Zebra answers RPC before it commits the genesis block, and getblockcount
# fails until it does.
for _ in $(seq 1 60); do
  if curl -s --max-time 5 -H 'content-type: application/json' \
    -d '{"jsonrpc":"2.0","id":1,"method":"getblockcount","params":[]}' "$rpc_url" \
    | jq -e '.result != null and .error == null' >/dev/null 2>&1; then
    break
  fi
  sleep 2
done
tip="$(rpc getblockcount '[]')"
if [[ "$tip" != 0 ]]; then
  echo >&2 "the node is at height $tip; start it with empty state"
  exit 1
fi

# The node reports each upgrade under its consensus branch ID.
node_schedule="$(rpc getblockchaininfo '[]' | jq -cS '
  [.upgrades | to_entries[] | {key: .value.name, value: {height: .value.activationheight, branch: .key}}]
  | from_entries')"
fixture_schedule="$(jq -cS '.branch_ids as $b
  | .activation_heights | with_entries(.value = {height: .value, branch: $b[.key]})' "$fixture")"
if [[ "$node_schedule" != "$fixture_schedule" ]]; then
  echo >&2 "the node schedules $node_schedule; the fixture needs $fixture_schedule"
  exit 1
fi

nu8="$(jq -r '.activation_heights.NU8' "$fixture")"
submitted=0
while IFS= read -r block_hex; do
  # submitblock answers null on success and a reason, such as "rejected",
  # when it refuses the block.
  reply="$(rpc_stdin submitblock <<<"[\"$block_hex\"]")"
  if [[ "$reply" != null ]]; then
    echo >&2 "the node refused fixture block $((submitted + 1)): $reply"
    exit 1
  fi
  submitted=$((submitted + 1))
done < <(jq -r --argjson nu8 "$nu8" \
  '.blocks[] | select(.height > 0 and .height < $nu8) | .raw_block_hex' "$fixture")
echo "submitted fixture blocks 1 to $submitted"

transactions="$(mktemp)"
trap 'rm -f -- "$transactions"' EXIT
if [[ -n "${NU8_FIXTURE_TRANSACTIONS_BIN:-}" ]]; then
  "$NU8_FIXTURE_TRANSACTIONS_BIN" >"$transactions"
else
  (cd "$repo_root" && cargo run --locked -q -p zinder-testkit --example print_nu8_fixture_transactions) \
    >"$transactions"
fi

pending_last_block="${NU8_FIXTURE_PENDING_LAST_BLOCK:-0}"
last_height="$(tail -n 1 "$transactions" | jq -r '.height')"
replayed=0
while IFS= read -r block; do
  height="$(jq -r '.height' <<<"$block")"
  sent="$(jq -c '.transactions[] | [.]' <<<"$block" | while IFS= read -r params; do
    rpc_stdin sendrawtransaction <<<"$params"
  done | jq -sc 'sort')"
  if [[ "$pending_last_block" == 1 && "$height" == "$last_height" ]]; then
    pending="$(rpc getrawmempool '[]' | jq -c 'sort')"
    if [[ "$pending" != "$sent" ]]; then
      echo >&2 "the mempool holds $pending, expected the pending block $height transactions $sent"
      exit 1
    fi
    echo "left the $(jq 'length' <<<"$sent") transactions of fixture block $height pending"
    break
  fi
  hash="$(rpc generate '[1]' | jq -r '.[0]')"
  mined="$(rpc getblock "[\"$hash\",1]")"
  if [[ "$(jq -r '.height' <<<"$mined")" != "$height" ]]; then
    echo >&2 "the node mined block $hash at height $(jq -r '.height' <<<"$mined"), expected $height"
    exit 1
  fi
  if [[ "$(jq -c '.tx[1:] | sort' <<<"$mined")" != "$sent" ]]; then
    echo >&2 "block $height mined $(jq -c '.tx[1:]' <<<"$mined"), expected the replayed $sent"
    exit 1
  fi
  replayed=$((replayed + $(jq 'length' <<<"$sent")))
done <"$transactions"
echo "replayed $replayed fixture transactions from NU8 at $nu8 to height $(rpc getblockcount '[]')"
