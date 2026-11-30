# Serve wallets behind an Oblivious HTTP gateway

ZODL wallets sync through an Oblivious HTTP (OHTTP) gateway by default. An
independent relay sees each wallet's network address but only sealed bytes.
The gateway, such as `zodl-ohttp`, opens each request and forwards it as
lightwalletd gRPC to one backend. This page makes Zinder's
lightwalletd-compatible listener that backend. Zinder runs no OHTTP itself.
[ADR-0025](../adrs/0025-oblivious-http-gateway-boundary.md) records the
boundary, and [Lightwalletd compatibility](../reference/lightwalletd-compatibility.md#behind-an-oblivious-http-gateway)
lists how the listener meets it. Zinder is not yet qualified behind a running
gateway.

## Before you start

- Run a deployment with the `wallet` or `light-wallet` preset, as
  [Deploying Zinder](deploying.md) describes. `compact-blocks` serving answers
  most wallet methods with `UNIMPLEMENTED`, so a gateway cannot sync wallets
  from it.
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

1. Set `ZINDER_COMPAT__LISTEN_ADDR` to a private address that only the gateway
   reaches. A private bind needs no `security.allow_public_bind`.

   In Compose, the base file sets the listener's address itself and
   publishes it on host loopback only. Also publish port `9067` on the
   host's private address with an override file, which keeps the loopback
   port. `zinder-index` owns the ports, because `zinder-serve` shares its
   network namespace:

   ```yaml
   services:
     zinder-index:
       ports:
         - "10.0.0.10:9067:9067" # the host's private address
   ```
2. Set `ZINDER_COMPAT__RANGE_ADMISSION__TRUSTED_AGGREGATOR_CIDRS` to the
   gateway hosts' addresses, one `/32` or `/128` per host. Never include a
   proxy that also carries wallets directly. Every wallet behind that proxy
   would skip its own range quota.
3. Leave `ZINDER_COMPAT__TLS__*` unset and keep
   `ZINDER_COMPAT__TRUST_PROXY_CLIENT_ADDRESS=false`. Wallet TLS ends at the
   relay and the gateway, and the gateway sends no client address. Zinder
   refuses to start with the trusted-aggregator setting combined with either
   one.
4. Recreate the services that read the changed files. In Compose, run
   `docker compose up -d` with the same `--env-file` and `-f` arguments,
   including the override file. `zinder config print` then shows
   `trusted_aggregator_cidrs = "[REDACTED]"` under `[compat.range_admission]`.

## Pool gateway connections only with the trusted-aggregator setting

Every wallet behind a gateway reaches Zinder from the gateway's address.
`zodl-ohttp` reads its settings only from TOML files: a common file passed
with `--config` and a host file passed with `--host-config`, each with a
`[settings]` table. By default the gateway opens a new connection for each
call. With `lwd_connection_pool = true` in the host file, it sends every
wallet's calls over a few pooled connections instead.

Zinder allows each client connection `compat.range_admission.max_streams_per_client`
open `GetBlockRange` and `GetBlockRangeNullifiers` calls, as
[Wallet block-range admission](../reference/configuration.md#wallet-block-range-admission)
describes. One restoring Slipstream wallet opens six through a gateway. A
pooled connection would therefore refuse ranges that many wallets need
together.

The trusted-aggregator setting lifts that per-client limit for the gateway.
Its range calls then count only against the process-wide stream limit,
`compat.max_concurrent_block_range_streams`. The relay in front of the gateway
owns per-wallet limits. Do not set `lwd_connection_pool = true` unless the
setting names the gateway, or `max_streams_per_client` covers every wallet one
pooled connection carries.

## Stay inside the gateway's deadlines

[ADR-0025](../adrs/0025-oblivious-http-gateway-boundary.md) sets the
backend's target: answer or refuse a unary call within 10 seconds, send each
stream message within 20 seconds of the last, and end a stream within 80
seconds. `zodl-ohttp` enforces those bounds by default, through
`lwd_unary_timeout_secs`, `lwd_stream_idle_secs`, and `lwd_timeout_secs`.
Some methods have timers of their own there. `SendTransaction` keeps the
80-second total, `GetMempoolStream` follows the gateway's long-poll settings,
and transparent-address methods get 80 seconds for their first answer. Zinder
honors the `grpc-timeout` the gateway forwards from the wallet.

- The listener gives each unary method up to 9 seconds to start its
  response, as [RPC wait budgets](../reference/lightwalletd-compatibility.md#rpc-wait-budgets)
  describes. A call that runs out of that time, such as a stalled
  `GetTransaction` mempool lookup, returns `UNAVAILABLE` with retry pushback
  before the gateway's 10-second deadline.
- The profile pins `ZINDER_COMPAT__FORWARDED_READ_WAIT_MS` at its 8,000 ms
  default. A forwarded read that finds every node-call slot taken is refused
  with `UNAVAILABLE` inside the unary budget.
- A block-range request sends its response headers within the 3-second tip
  wait plus the 10-second stream-slot wait, inside the 20-second bound.
  Whether a dense 10,000-block Mainnet range ends within 80 seconds is
  unmeasured. Slipstream and the ZODL Swift SDK request at most 2,000 blocks
  per range over OHTTP.

## Classify read-only methods at the gateway

The gateway holds any method missing from the `read_routes` of its
`[hosts.lwd]` table as a write until its replay store has replicated the
request. Every `CompactTxStreamer` method Zinder serves is free of side
effects except `SendTransaction`, so list every other method. A list replaces
the gateway's default, so put the whole list in the common file:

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

`Ping` is refused with `FAILED_PRECONDITION` unless `compat.ping_very_insecure`
is set.

## Leave response compression off

Response compression is unusable on this path. The gateway asks for
`identity` responses and decodes only uncompressed ones, and ZODL Android
fails any call whose response names another encoding. Zinder compresses only
for a client that lists an encoding, so it never compresses for the gateway.
The profile keeps `compat.response_compression` at `none`, which spends no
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
| Every `GetBlockRange` and `GetBlockRangeNullifiers`, short or long | `compat.max_concurrent_block_range_streams`: 100 streams, then 300 waiting up to 10 seconds | A gateway at 128 can open more than 100 ranges, and the rest wait for a slot. Raise the limit when waits or `wait_timeout` refusals rise |
| Reads Zinder forwards to the node: transaction bodies the store omits and, in light-wallet serving, transparent-address lookups | `compat.forwarded_read_max_concurrent`: 32 node calls, at most 24 for transaction bodies, 8 for UTXO and balance lookups, and 16 for history | A read past its kind's cap waits up to the profile's 8 seconds, then gets `UNAVAILABLE`. Raise the limit within the node's capacity when refusals rise |
| All of `max_inflight_lwd` | 32 receive slots per process for requests whose message is still arriving | 32 calls in flight cannot exceed them. 128 over pooled connections can |

The `perf::ohttp_gateway_capacity` test in `zinder-compat-lightwalletd`
backs the table. It fills 32 and then 128 in-flight slots at once, a quarter
of them streaming 1,000-block ranges and the rest calling unary wallet
methods. It runs with one connection per call and with four pooled
connections, on one reader with four runtime workers, and fails on any
refusal other than the receive limit's. Across repeated debug and release
runs on one shared host, which
[the pull request that added the test](https://github.com/ZcashFoundation/zinder/pull/921)
records:

- At 32 calls in flight, no call was refused.
- At 128 calls in flight with one connection per call, no call was refused.
- At 128 calls in flight over four pooled connections, the receive limit
  refused between none and 8% of calls with `UNAVAILABLE` and retry
  pushback, in the opening burst and later.
- Unary and range p99 stayed below one second in every run.

With `lwd_connection_pool = true`, keep the calls in flight from every gateway
process that pools connections to one reader at 32 or fewer, which the
receive limit always admits. Otherwise leave pooling off. Run
`ZINDER_TEST_BENCH_REPORT_PATH=<file> cargo nextest run --profile=ci-perf -p zinder-compat-lightwalletd -E 'test(/ohttp_gateway_capacity/)'`
to record the numbers on your own hardware.

## Check the listener

- `zinder_grpc_block_range_admission_refusals_total{reason="client_quota"}`
  stays at zero while the gateway syncs wallets. A rising count means the
  trusted-aggregator setting does not match the gateway's address.
- `zinder_grpc_request_receive_refusals_total` and
  `zinder_compat_block_range_stream_refusals_total` show the process-wide
  limits refusing calls. Lower the gateway's in-flight limits or raise the
  Zinder stream limit, as the table above describes.

[Metrics](../reference/metrics.md) describes each metric.
