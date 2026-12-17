#!/usr/bin/env bash
# Builds fixed-fence Zinder stores at the Regtest node's current tip and
# starts ingest and the lightwalletd compat server for the parity-compat
# workflow.
#
#   REGTEST_NODE_RPC_URL=http://127.0.0.1:39232 scripts/start-parity-zinder.sh
#
# Run it from the repository root with the release `zinder` and
# `zinder-bench` binaries in target/release and the ZINDER_NODE__* node
# settings exported. It writes the stores and logs under .tmp/parity-* and
# .tmp/*.log, records the process IDs in .tmp/parity.pids, and serves compat
# on 127.0.0.1:9087 with its operations port on 9107. To move the fence,
# stop the processes in .tmp/parity.pids, delete the .tmp/parity-* stores,
# and run the script again.
set -euo pipefail

: "${REGTEST_NODE_RPC_URL:?set REGTEST_NODE_RPC_URL to the node JSON-RPC URL}"
# The binaries take the network from --network; the live tests' ZINDER_NETWORK
# would set it a second time.
unset ZINDER_NETWORK
mkdir -p .tmp
# Every canonical-store opener must state the same persisted raw-blob
# retention identity. Scope it to each process so unrelated commands keep
# their own defaults.
ZINDER_STORAGE__RAW_BLOB_POLICY=all ./target/release/zinder run ingest --network zcash-regtest \
  --storage-path .tmp/parity-store > .tmp/ingest.log 2>&1 &
echo "ingest=$!" > .tmp/parity.pids
tip=$(curl -sf -X POST -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"getblockcount","params":[]}' \
  "${REGTEST_NODE_RPC_URL}" | sed -E 's/.*"result":[[:space:]]*([0-9]+).*/\1/')
# Bring ingest to the mined tip. The one-shot benchmark wallet builder
# still opens its input as a primary, so stop only long enough to make
# that fixture, then restore the writer before compat starts. Compat
# itself authenticates against the live writer and owns secondaries
# only; it must never take a primary handle.
caught_up=""
for _ in $(seq 1 90); do
  if grep -qE " visible_tip_height=${tip}( |$)" .tmp/ingest.log; then
    caught_up=yes
    break
  fi
  sleep 2
done
if [ -z "${caught_up}" ]; then
  echo "ingest did not commit tip ${tip} in time; last ingest log lines:" >&2
  tail -n 30 .tmp/ingest.log >&2 || true
  exit 1
fi
echo "ingest caught up to tip ${tip}"
ingest_pid=$(sed -n 's/^ingest=//p' .tmp/parity.pids)
kill "${ingest_pid}"
wait "${ingest_pid}" || true
./target/release/zinder-bench rocksdb-wallet-rebuild \
  --network zcash-regtest \
  --json-rpc-addr "${REGTEST_NODE_RPC_URL}" \
  --raw-blob-retention all \
  --canonical-store .tmp/parity-store \
  --wallet-store .tmp/parity-wallet-store > .tmp/wallet-rebuild.json

ZINDER_STORAGE__RAW_BLOB_POLICY=all ./target/release/zinder run ingest --network zcash-regtest \
  --storage-path .tmp/parity-store > .tmp/ingest.log 2>&1 &
echo "ingest=$!" > .tmp/parity.pids
writer_restored=""
for _ in $(seq 1 90); do
  if grep -qE " visible_tip_height=${tip}( |$)" .tmp/ingest.log; then
    writer_restored=yes
    break
  fi
  sleep 2
done
if [ -z "${writer_restored}" ]; then
  echo "ingest did not restore tip ${tip} after wallet build; last ingest log lines:" >&2
  tail -n 30 .tmp/ingest.log >&2 || true
  exit 1
fi

# The mined Regtest timestamps predate the outage by years.
ZINDER_COMPAT__STALE_TIP_LIMIT_MS=0 ZINDER_STORAGE__RAW_BLOB_POLICY=all \
  ./target/release/zinder run compat-lightwalletd --network zcash-regtest \
  --canonical-primary-path .tmp/parity-store \
  --canonical-secondary-root .tmp/parity-secondary-compat-canonical \
  --wallet-primary-path .tmp/parity-wallet-store \
  --wallet-secondary-root .tmp/parity-secondary-compat-wallet \
  --listen-addr 127.0.0.1:9087 \
  --node-json-rpc-addr "${REGTEST_NODE_RPC_URL}" > .tmp/compat.log 2>&1 &
echo "compat=$!" >> .tmp/parity.pids
compat_ready=""
for _ in $(seq 1 30); do
  if curl -sf http://127.0.0.1:9107/readyz >/dev/null; then
    compat_ready=yes
    break
  fi
  sleep 1
done
if [ -z "${compat_ready}" ]; then
  echo "compat did not admit traffic in time; readiness response:" >&2
  curl -s http://127.0.0.1:9107/readyz >&2 || true
  echo >&2
  echo "last compat log lines:" >&2
  tail -n 50 .tmp/compat.log >&2 || true
  exit 1
fi
