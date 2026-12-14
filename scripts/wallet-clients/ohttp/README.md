# OHTTP Regtest checks

## Check the private readers

Use the [gateway profile](../../../deploy/profiles/ohttp-gateway.env) with one
PostgreSQL writer and two stateless `light-wallet` readers. The test starts a
fresh Zebra node and mines 1,100 blocks. It waits for the writer and both
readers at that height. A container at the gateway's reserved address must
resolve both readers and open TCP connections to their compatibility ports.
Connections to Zebra, PostgreSQL, and the readers' operations ports must fail.

Run from the repository root with Python 3.11 or later. The model tests run
without Docker.

```bash
python3 -B scripts/wallet-clients/ohttp/test_fleet.py
```

The opt-in test needs Linux with local Docker Engine, Compose v2, direct
access to Docker bridges, Bash, curl, jq, and iproute2. Fetch the pinned
images once. The test itself never pulls images or publishes host ports.

```bash
(
  cd scripts/wallet-clients/ohttp
  python3 -B -c 'import fleet as f, subprocess
for image in (f.ZINDER_IMAGE, f.NODE_IMAGE, f.POSTGRES_IMAGE):
    subprocess.run(["docker", "pull", image], check=True)'
)
ZINDER_TEST_FLEET=1 python3 -B scripts/wallet-clients/ohttp/test_fleet.py
```

Only the gateway's reserved IPv4 address receives the per-client range quota
exception. The process limits stay at their defaults. The fixture enables
delayed `Ping` calls and disables stale-tip rejection because mining stops
between checks. Keep both overrides confined to this isolated network.

The test checks cleanup on success and after an interrupted start. It uses
one PostgreSQL instance without TLS and a shared volume for segments. Its
results cover local reader isolation. Hosted storage latency, an independent
relay, and a released wallet require [separate qualification](../../../docs/reference/lightwalletd-compatibility.md#behind-an-oblivious-http-gateway).

## Build and test the streaming client

The probe runs as an example of the external
[ZODL client](https://github.com/zodl-inc/zodl-ohttp/tree/ecf9134b2db8178837fa82f246833d2191b82219/client).
It uses that library to seal requests, enforce the wallet byte limits, and
authenticate response chunks. It reports each complete gRPC message as it
arrives so the test can mine a block while a mempool stream is open.
If a later chunk fails, the report keeps the messages from earlier
authenticated chunks, even when they arrived in the same read. It records
the sealed bytes read and the partial timings without a final status.
Messages completed in one read share its arrival time. The total time
includes checking the authenticated end of the stream.

Use Python 3.12 or later and the repository's Rust toolchain on Linux. The
first build needs network access to download the pinned source archive and
Cargo dependencies. The build verifies the archive digest, uses the upstream
lockfiles, and keeps the gateway, relay simulator, and client outside the
Zinder workspace under `.tmp/ohttp/`. No wallet or Docker daemon is needed
for these checks.

```bash
python3 -B scripts/wallet-clients/ohttp/test_probe.py
python3 -B scripts/wallet-clients/ohttp/probe.py
```

The client only contacts the simulator named `relay` on the isolated network.
It fetches a plain key configuration there and never retries a request. This
setup cannot establish who operates a public relay or how a released wallet
verifies the gateway's signing key.

## Run the isolated route

Use the same Linux host and pinned images as the reader check. Install the
Python dependencies and pull the Redis and runtime images once. The command
builds the [streaming client](#build-and-test-the-streaming-client) and both
external services.

```bash
mkdir -p .tmp/ohttp
python3 -m venv .tmp/ohttp/venv
. .tmp/ohttp/venv/bin/activate
python -m pip install grpcio==1.78.0 protobuf==6.33.5 prometheus-client==0.23.1
(
  cd scripts/wallet-clients/ohttp
  python -B -c 'import subprocess, transport
for image in (transport.REDIS, transport.RUNTIME):
    subprocess.run(["docker", "pull", image], check=True)'
)
python -B -m unittest discover -s scripts/wallet-clients/ohttp
python -B scripts/wallet-clients/ohttp/regtest.py --output .tmp/ohttp/result.json
```

Choose a new output file for each run. A successful run exits zero and
writes `"outcome": "passed"` after teardown. On failure, check the last
stage and the counts in the JSON file. The result omits payloads, private
addresses, and keys. If mining fails, the command reports the miner's
exit status and suppresses node output that could contain payloads.

The client can reach only the relay simulator. Before the first request,
the fixture resolves the relay from the client container and waits for
its health endpoint. The client makes one attempt per request.

The gateway starts with an empty Redis cache and a separate replay
database on the same Redis server, with one replica. Only the gateway
side of this route joins the private reader network. The host checks both
readers directly against the same frozen Zebra tip.

The first calls compare the latest block, a 1,152-block range across
Ironwood activation, and the first Ironwood subtree with the readers and
Zebra. This short chain has too few notes to complete a subtree. The check
expects an empty stream and rejects an invented root. An unknown shielded
protocol and a 10,001-block range must both return `INVALID_ARGUMENT`.

The simulator must strip the synthetic address headers before the gateway
records the names of the incoming headers. After the relay stops, the
client must fail to fetch the key configuration. This checks the isolated
client's path. A released wallet needs its own interruption test.

The client checks the 20-second idle and 80-second total targets for the
range, including the first message and the final wait for authenticated
trailers. Each sealed response must stay below 256 MiB. These client times
include the relay. The gateway applies its own deadlines on the reader hop.

## Check hedging, deadlines, and reader privacy

With `RUST_LOG` unset, both readers must record fresh calls for five
outcomes. These cover successful block, tree state, and address balance
reads, an out-of-range block, and a missing transaction. The gateway
chooses a reader for each call. The check repeats only missing outcomes
with new parameters for up to 24 rounds.

The check scans each reader's default logs and metric labels before and
after the probes. It looks for the gateway and synthetic client addresses,
per-call identifiers, and every parameter used across all rounds. For
transaction IDs it checks hex and Rust debug byte arrays in both byte
orders. The pinned build commit and known histogram bounds are allowed
only on their own metrics and label keys. A deployed ingress, sampled
events, and exported spans need separate checks.

The fixture then pauses both disposable readers for one uncached
`GetTreeState` request. It releases them after the gateway starts a second
attempt. Each reader must count exactly one call. The reply must match
both direct answers before and after the hedge at the same chain tip.

An eight-second `Ping` must succeed within the gateway's ten-second
deadline. The listener must refuse a twelve-second `Ping` after nine
seconds. With a two-second client timeout, the refusal must arrive at
least 1.75 seconds after dispatch and before two seconds elapse. Both
refusals must return `UNAVAILABLE` and retry pushback. These delayed calls
require the isolated fixture's `Ping` override.

## Check broadcasts and the mempool

The command builds the two `zinder-testkit` signing examples with the
workspace lockfile. It uses only fresh Regtest coinbases and the public
test seed. No wallet credentials or external account are needed.

With the replay replica stopped, a send must return `UNAVAILABLE` without
reaching a reader. Reads must still succeed. When the replica catches up,
a fresh sealed request with the same transaction must reach one reader
and enter Zebra's mempool unchanged. Each `SendTransaction` with gRPC
status `OK` must finish in under 80 seconds at the client. This target
includes the relay and is separate from the gateway's upstream deadline.

After the stream delivers the pending transaction, the fixture waits
200 ms and checks that the gateway still has a subscriber and an open
upstream stream. It then mines a block containing the transaction. The
client must receive the authenticated end after mining and less than
2.5 seconds after the message, ahead of the three-second idle cutoff.
A new stream must deliver only the next transaction and pass the same
checks.

The final check funds one Ironwood note and mines one of two spends with
the same nullifier. The gateway gets the other spend first, so Zebra must
validate it. A second sealed request tests Zebra's cached rejection at the
same tip. Both replies must match the node's direct error codes and UTF-8
message bytes exactly. Resending the mined transaction must return `-27`.

The check mines an empty block to get a fresh rejection directly from
Zebra. Zebra can resubmit the rejected spend on a new tip and repopulate
its cache. Only an exact match for the cached rejection allows one more
empty block and direct check. The report retains codes and lengths and
omits the transaction and error text.

## Compare pooled and unpooled calls

Add `--load` to the [isolated route](#run-the-isolated-route) command to
run eight waves after the functional checks. Each wave starts a fresh
gateway and empty stores. The client sends 32 or 128 requests together,
with gateway connection pooling off and then on for each workload.

- Each `SendTransaction` carries a freshly sealed copy of the same small
  transaction mined earlier. Each copy must wait for the replay replica,
  reach one reader, and return the duplicate code `-27` in under 80 seconds.
  Late replies count toward the status and latency totals and fail the wave.
- Each `GetBlockRange` requests 1,000 blocks, starting one block later
  than the previous request. The gateway can combine overlapping reads.
  The probe counts messages and enforces the timing and size limits. The
  earlier functional check compares block contents.

The JSON `load` array reports client concurrency from dispatch through
completion, latency percentiles, sealed and gRPC bytes, inner statuses,
and changes in gateway and reader counters. The command keeps results
from all completed waves and fails if a wave misses its concurrency
target, loses a response, or fails a check. Compare refusals at each hop
with the [operator runbook](../../../docs/runbooks/oblivious-http-gateway.md#check-the-listener).
These small Regtest transactions and overlapping reads cannot establish
capacity for dense or disjoint ranges.
