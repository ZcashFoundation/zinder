<a id="serve-wallets-behind-an-oblivious-http-gateway"></a>

# Use Zinder behind an OHTTP gateway

<!-- description: Set up an Oblivious HTTP gateway and test the path from a wallet through a relay to Zinder. Check what each service can see. -->

Run Zinder as the lightwalletd backend for a separate Oblivious HTTP (OHTTP) gateway such as `zodl-ohttp`. The wallet sends encrypted requests through a relay. The gateway opens them and asks Zinder for data it needs. [Wallet privacy](../reference/wallet-privacy.md#sync-with-ohttp) explains what each service sees.

**Test your route before offering it to wallets.** Zinder served a [Testnet payment](../reference/lightwalletd-compatibility.md#live-testnet-payment-with-the-vizor-wallet-engine) through a simulated relay. Some [dense Mainnet ranges](../reference/lightwalletd-compatibility.md#mainnet-range-results) exceeded the client’s size limit. [Qualify your own route](#qualify-a-route) with independent operators and a released wallet.

## Before you start

- Run a deployment with the `wallet` or `light-wallet` preset, as
  [Deploying Zinder](deploying.md) describes.
- Connect the gateway to Zinder over a private network. The gateway's upstream
  client speaks cleartext HTTP/2 and never TLS.
- Find the addresses the gateway hosts connect from, as Zinder sees them. When
  a TCP proxy with PROXY protocol sits between them, Zinder sees the address
  the proxy's PROXY preface names.

## Apply the profile

[`deploy/profiles/ohttp-gateway.env`](../../deploy/profiles/ohttp-gateway.env)
holds the settings. Add them to the runtime env file of the process that
serves the compatibility listener: the `DEPLOY_ZINDER_ENV` file for Docker
Compose, or the environment file of a native or Kubernetes deployment.

1. Set `ZINDER_LIGHTWALLETD__LISTEN_ADDR` to a private address that only the gateway
   reaches. A private bind needs no `security.allow_public_bind`.

   In Compose, the `environment` block of `zinder-serve` in the base file
   sets the listener address and takes precedence over the env file, so leave
   `ZINDER_LIGHTWALLETD__LISTEN_ADDR` out of your env file. The base file publishes the
   listener on host loopback only. Also publish port `9067` on the host's
   private address with an override file, which keeps the loopback port.
   `zinder-index` owns the ports, because `zinder-serve` shares its network
   namespace:

   ```yaml
   services:
     zinder-index:
       ports:
         - "10.0.0.10:9067:9067" # the host's private address
   ```
2. Set `ZINDER_LIGHTWALLETD__RANGE_ADMISSION__TRUSTED_AGGREGATOR_CIDRS` to the
   gateway hosts' addresses, one `/32` or `/128` per host. Never include a
   proxy that also carries wallets directly. Every wallet behind that proxy
   would skip its own range quota.
3. Leave `ZINDER_LIGHTWALLETD__TLS__*` unset and keep
   `ZINDER_LIGHTWALLETD__TRUST_PROXY_CLIENT_ADDRESS=false`. Wallet TLS ends at the
   relay and the gateway, and the gateway sends no client address. Zinder
   refuses to start with the trusted-aggregator setting combined with either
   one.
4. Recreate the services that read the changed files. In Compose, run
   `docker compose up -d` with the same `--env-file` and `-f` arguments,
   including the override file. `zinder config print` then shows
   `trusted_aggregator_cidrs = "[REDACTED]"` under `[lightwalletd.range_admission]`.

## Pool gateway connections only with the trusted-aggregator setting

Every wallet behind a gateway reaches Zinder from the gateway's address.
`zodl-ohttp` reads its settings only from TOML files: a common file passed
with `--config` and a host file passed with `--host-config`, each with a
`[settings]` table. By default the gateway opens a new connection for each
call. With `lwd_connection_pool = true` in the host file, it sends every
wallet's calls over a few pooled connections instead.

Zinder allows each client connection `lightwalletd.range_admission.max_streams_per_client`
open `GetBlockRange` and `GetBlockRangeNullifiers` calls, as
[Wallet block-range admission](../reference/configuration.md#wallet-block-range-admission)
describes. One restoring Slipstream wallet opens six through a gateway. A
pooled connection would therefore refuse ranges that many wallets need
together.

The trusted-aggregator setting lifts that per-client limit for the gateway.
Its range calls then count only against the process-wide stream limit,
`lightwalletd.max_concurrent_block_range_streams`. The relay in front of the gateway
owns per-wallet limits. Do not set `lwd_connection_pool = true` unless the
setting names the gateway, or `max_streams_per_client` covers every wallet one
pooled connection carries.

## Stay inside the gateway's deadlines

[ADR-0025](../adrs/0025-oblivious-http-gateway-boundary.md) targets a
unary answer or refusal within 10 seconds, at most 20 seconds to the first
stream message and between messages, and completion within 80 seconds.
Measure through the final status. The gateway applies its timers to the
upstream call. A wallet also waits for the relay and for sealing.

| Upstream call | Default `zodl-ohttp` deadline |
| --- | --- |
| Ordinary unary | 10 seconds for the whole call (`lwd_unary_timeout_secs`) |
| Block ranges and other ordinary streams | 20 seconds for the response headers and each next frame (`lwd_stream_idle_secs`), 80 seconds total (`lwd_timeout_secs`) |
| `SendTransaction` | `lwd_send_timeout_secs` inherits the 80-second total. Check transaction status before resubmitting after a timeout. |
| Transparent-address methods | 80 seconds total, including the first complete answer. The 20-second gap applies to subsequent frames of a server stream. |
| `GetMempoolStream` | A long poll may end successfully after 25 seconds of initial silence or 3 seconds of silence after data, as well as on a new block. |

- The listener gives each unary method, including sends and address reads,
  up to 9 seconds to start its
  response, as [RPC wait budgets](../reference/lightwalletd-compatibility.md#rpc-wait-budgets)
  describes. A forwarded `grpc-timeout` can shorten that wait.
  A call that runs out of that time, such as a stalled
  `GetTransaction` mempool lookup, returns `UNAVAILABLE` with retry pushback
  before the gateway's 10-second deadline.
- The profile pins `ZINDER_LIGHTWALLETD__FORWARDED_READ_WAIT_MS` at its 8,000 ms
  default. A forwarded read that finds every node-call slot taken is refused
  with `UNAVAILABLE` inside the unary budget.
- A block-range request sends its response headers within the 3-second tip
  wait plus the 10-second stream-slot wait, inside the 20-second bound.
  Slipstream and the ZODL Swift SDK request at most 2,000 blocks per range
  over OHTTP. Count sealed bytes on the relay path. Keep each response
  below 256 MiB even when the client accepts a larger response.

## Classify read-only methods at the gateway

The gateway counts any method missing from the `read_routes` of its
`[hosts.lwd]` table as a write. Every `CompactTxStreamer` method Zinder serves
is free of side effects except `SendTransaction`, so list every other method.
The gateway replaces its default list with the one in the common file.
Include all the reads there.

```toml
[hosts.lwd]
read_routes = [
  "POST /cash.z.wallet.sdk.rpc.CompactTxStreamer/GetLatestBlock",
  "POST /cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlock",
  "POST /cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlockNullifiers",
  "POST /cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlockRange",
  "POST /cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlockRangeNullifiers",
  "POST /cash.z.wallet.sdk.rpc.CompactTxStreamer/GetTransaction",
  "POST /cash.z.wallet.sdk.rpc.CompactTxStreamer/GetTaddressTxids",
  "POST /cash.z.wallet.sdk.rpc.CompactTxStreamer/GetTaddressTransactions",
  "POST /cash.z.wallet.sdk.rpc.CompactTxStreamer/GetTaddressBalance",
  "POST /cash.z.wallet.sdk.rpc.CompactTxStreamer/GetTaddressBalanceStream",
  "POST /cash.z.wallet.sdk.rpc.CompactTxStreamer/GetMempoolTx",
  "POST /cash.z.wallet.sdk.rpc.CompactTxStreamer/GetMempoolStream",
  "POST /cash.z.wallet.sdk.rpc.CompactTxStreamer/GetTreeState",
  "POST /cash.z.wallet.sdk.rpc.CompactTxStreamer/GetLatestTreeState",
  "POST /cash.z.wallet.sdk.rpc.CompactTxStreamer/GetSubtreeRoots",
  "POST /cash.z.wallet.sdk.rpc.CompactTxStreamer/GetAddressUtxos",
  "POST /cash.z.wallet.sdk.rpc.CompactTxStreamer/GetAddressUtxosStream",
  "POST /cash.z.wallet.sdk.rpc.CompactTxStreamer/GetLightdInfo",
  "POST /cash.z.wallet.sdk.rpc.CompactTxStreamer/GetStandardFee",
  "POST /cash.z.wallet.sdk.rpc.CompactTxStreamer/Ping",
]
```

`Ping` is refused with `FAILED_PRECONDITION` unless `lightwalletd.ping_very_insecure`
is set.

`read_routes` classifies requests. The gateway defaults to zero required
replica acknowledgements for writes. To require one, configure a replica
of the gateway's security Redis and set `replay_write_wait_replicas = 1`
in the host file's `[settings]` table. The `replay_write_wait_ms` timeout
defaults to 100 ms.

With this setting and no replay peers, the gateway waits for the replica
to acknowledge the request digest before it forwards a write. If the wait
expires, the gateway returns `UNAVAILABLE` (grpc-status 14) without sending
the write to Zinder. Reads skip the wait. The gateway owns this check under
[ADR-0025 decision 6](../adrs/0025-oblivious-http-gateway-boundary.md#decision).

## Leave response compression off

Response compression is unusable on this path. The gateway asks for
`identity` responses and decodes only uncompressed ones, and ZODL Android
fails any call whose response names another encoding. Zinder compresses only
for a client that lists an encoding, so it never compresses for the gateway.
The profile keeps `lightwalletd.response_compression` at `none`, which spends no
CPU on it.

## Size the listener for the gateway

The gateway bounds the calls it sends to one backend.
`max_inflight_lwd` in the host file caps calls in flight per gateway process:
128 by default, and 32 in the `zodl-ohttp` characterisation fixture.
`max_inflight_lwd_heavy` caps
the heavy ones among them: a quarter by default, and 4 in the fixture. Heavy
calls are ranges above 100 blocks, `GetTransaction`, and transparent-address
and subtree queries. Shorter ranges use the general share. Hedged reads add
at most twice `lwd_hedge_max_inflight` (16 at most) calls. Add the limits of
every gateway process that reaches one Zinder reader. To spread a gateway
over several readers, follow
[Several readers behind the ZODL OHTTP gateway](../architecture/service-operations.md#several-readers-behind-the-zodl-ohttp-gateway).

| Gateway calls | Zinder limit | Fit with defaults |
| --- | --- | --- |
| Every `GetBlockRange` and `GetBlockRangeNullifiers`, short or long | `lightwalletd.max_concurrent_block_range_streams`: 100 streams, then 300 waiting up to 10 seconds | A gateway at 128 can open more than 100 ranges, and the rest wait for a slot. Raise the limit when waits or `wait_timeout` refusals rise |
| Reads Zinder forwards to the node: transaction bodies the store omits and, in light-wallet serving, transparent-address lookups | `lightwalletd.forwarded_read_max_concurrent`: 32 node calls, at most 24 for transaction bodies, 8 for UTXO and balance lookups, and 16 for history | A read past its kind's cap waits up to the profile's 8 seconds, then gets `UNAVAILABLE`. Raise the limit within the node's capacity when refusals rise |
| All of `max_inflight_lwd` | 32 receive slots per process for requests whose message is over 16 KiB and still arriving; smaller requests share a 32 MiB decode budget instead | Gateway reads are far smaller and take no slot, and the budget covers well over 1,000 of them at once. Only broadcasts of transactions over 16 KiB share the 32 slots |

The `perf::ohttp_gateway_capacity` test in `zinder-lightwalletd`
backs the table. It fills 32 and then 128 in-flight slots at once, a quarter
of them streaming 1,000-block ranges and the rest calling unary wallet
methods. It runs with one connection per call and with four pooled
connections, on one reader with four runtime workers, and fails on any
refusal, the receive limit's included. Run
`ZINDER_TEST_BENCH_REPORT_PATH=<file> cargo nextest run --profile=ci-perf -p zinder-lightwalletd -E 'test(/ohttp_gateway_capacity/)'`
to record the numbers on your own hardware.

Compare refusals for the same workload and limit. With the earlier receive
limit, the pooled mix saw up to 65 refusals in 832 calls (7.8%). A burst
of 128 small duplicate sends over separate connections saw none. Neither
test used an external gateway. In the
[development range tests](../reference/lightwalletd-compatibility.md#refusals-under-concurrency)
each client requested one dense range. The gateway refused some disjoint
reads before they reached a reader.

## Tune gateway admission for dense ranges

If `ohttp_lwd_shed_total{class="heavy"}` rises during concurrent restores
and readers have capacity to spare, try the following limits on one
`zodl-ohttp` 2.0.0 gateway first. Save the previous values. Set each key
once in the host file's existing `[settings]` table, keeping the endpoints
and replay policy intact.

```toml
max_inflight_lwd = 160
max_inflight_lwd_heavy = 128
```

Heavy calls can occupy at most 128 of the 160 slots. Other calls can use
the remaining 32. Keep the two-second permit wait. Run the gateway with
its usual `--config` and `--host-config` files, first with `--check-config`,
then with `--print-effective-config`. Confirm both limits before restarting.

In the [two-reader comparison](../reference/lightwalletd-compatibility.md#refusals-under-concurrency),
these limits eliminated the observed gateway refusals but increased tail
latency. Repeat the workload alongside ordinary wallet calls. Check each
reader's stream waits and refusals, especially if traffic is uneven or a
reader goes offline. If calls miss their deadlines or refusals shift to
the readers, restore the previous settings and restart the gateway.

## Check the listener

- `zinder_grpc_block_range_admission_refusals_total{reason="client_quota"}`
  stays at zero while the gateway syncs wallets. A rising count means the
  trusted-aggregator setting does not match the gateway's address.
- `zinder_grpc_request_receive_refusals_total` and
  `zinder_lightwalletd_block_range_stream_refusals_total` show the process-wide
  limits refusing calls. Lower the gateway's in-flight limits or raise the
  Zinder stream limit, as the table above describes.

For a gateway refusal, check `ohttp_lwd_shed_total` by class. The gateway
takes a heavy permit before a general permit for any upstream range over
`lwd_heavy_block_range` (100 blocks by default). Each class allows four
waiters per permit by default. When the queue fills or the wait reaches
`lwd_permit_wait_ms` (2,000 ms by default), the gateway can return
`UNAVAILABLE` without reaching Zinder.

Read the inner gRPC status. The gateway can record a block range as an HTTP
success before it starts streaming. It increments `ohttp_upstream_calls_total`
after cache lookup and request coalescing, before admission. This includes
refused attempts. Hedges, retries, and background tip checks can change the
number of calls readers see. Compare deltas over the same interval at both
layers.

[Metrics](../reference/metrics.md) describes the Zinder counters.

## Qualify a route

The [compatibility reference](../reference/lightwalletd-compatibility.md#behind-an-oblivious-http-gateway)
records the measured configurations and remaining limits. Repeat these checks
on the target deployment before claiming support for a wallet and route.

1. Run the [isolated Regtest check](../../scripts/wallet-clients/ohttp/README.md#run-the-isolated-route).
   Add `--load` to compare 32 and 128 calls with and without connection
   pooling. The relay simulator and gateway share one host.
2. Get operator approval for the live tests. Record the network, versions of
   all components, storage and reader topology, and effective settings.
   Verify the trusted ranges against the gateway addresses. Check that
   `zinder config print` redacts the ranges and shows disabled proxy address
   trust. Record the gateway's read routes, connection pooling, permits,
   wait limits, hedge delay, and replay replica policy.
3. Start with an empty response and block cache. Preserve replay protection.
   The gateway treats blocks 100 deep as final. Zinder can replace up to
   1,000 blocks. A fresh cache leaves deep reorganizations through a warm
   cache and reuse across backends untested.
4. On Testnet, restore and sync a funded test account in a released wallet
   configured to require private mode. Record its version and fallback
   policy. Verify that an independently operated relay reaches this gateway.
   Send once, observe the pending transaction, and check that mining closes
   the stream. Block access to every configured relay during a retry
   window. Monitor attempted connections and traffic on existing connections
   at the test network boundary. Keep the wallet's routing policy unchanged
   and block direct requests before they reach a public server. Confirm
   that the wallet reports failure without attempting a direct gRPC
   connection or reusing one. Restore the route and check transaction status
   before considering a resubmission.
5. On the target Mainnet deployment, use a release build. Request a dense
   10,000-block range in one call. Time dispatch to the first message, gaps
   between messages, and the last message to authenticated completion.
   Require each interval below 20 seconds, total time below 80 seconds,
   status OK, 10,000 blocks, and fewer than 268,435,456 sealed bytes. If the
   client stops at its byte limit, record a failure. Report shorter requests
   separately.
6. Verify that only the relay posts to the gateway and only the gateway
   opens h2c connections to Zinder. Check both hops for forwarded client
   identity. Check successful and refused calls against default listener
   logs and metric labels. Inspect ingress access logs, trace exports,
   and downstream sinks separately for addresses, request parameters, and
   identifiers that link the hops. Record access and retention policies.
   Keep only redacted observations.
