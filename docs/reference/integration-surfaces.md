<a id="integration-surfaces"></a>

# Choose a client API

<!-- description: Try lightwalletd on Testnet, read a snapshot in Rust, or query a block explorer. Choose a protocol and endpoint for your application. -->

For an existing lightwalletd client, [read the latest Testnet block](public-endpoints.md#read-the-latest-block-on-testnet) on a public server. To track deposits or query an explorer, connect to a [self-hosted server](../runbooks/deploying.md).

<a id="choose-a-path"></a>

## Choose a protocol

| Your client | Use | Mainnet Compose port |
| --- | --- | --- |
| Lightwalletd wallet or SDK | [`CompactTxStreamer`](#lightwalletd-clients) | `9067` |
| App or backend that needs a consistent chain snapshot or resumable events | [`ChainIndex` and `WalletIndex`](#native-grpc-clients) or [`zinder-client` in Rust](#rust-applications) | `9102` |
| Explorer or analytics backend | [`ExplorerQuery` and `ChainIndex`](#explorer-and-analytics-backends) | `9068` and `9102` |
| Cipherscan frontend | [REST and WebSocket](../architecture/cipherscan-adapter.md) | `9070` |

Browsers can use [lightwalletd](#browser-wallets) and [native APIs](#browser-clients-for-the-native-apis) over gRPC-Web on the same ports. A [server-side wallet](#server-side-wallets) also needs a wallet library to scan notes and sign transactions.

<a id="endpoints"></a>

The ports above are local to the [two-container Compose deployment](../runbooks/deploying.md#processes-and-canonical-ports). Add 10000 on Testnet or 20000 on Regtest. The public servers and the personal wallet server offer lightwalletd only. For a native client, [try the Rust quickstart](#quickstart) or [send two requests with grpcurl](#native-grpc-clients).

<a id="choose-a-network"></a>

## Match your client to the server

Use Testnet for integration tests, Regtest for a private chain, and Mainnet for real funds. For wallet SDK tests without a node, [run Darkside](../runbooks/testing.md#run-darkside-in-wallet-sdk-ci) on a scripted chain.

<a id="generate-bindings-from-a-pinned-release"></a>

Use the Rust SDK or [generate bindings](generating-bindings.md) from the same release as the server. For native queries, check `ServerInfo` for the network, contract revision, and [capabilities](capabilities.md#native-index-capabilities) your app needs.

## Lightwalletd clients

On a local Zinder with default gRPC reflection, ask the server which network it serves. The public servers have reflection turned off. To call one, [pass the local protocol files to `grpcurl`](public-endpoints.md#read-the-latest-block-on-testnet).

```bash
grpcurl -plaintext -d '{}' 127.0.0.1:9067 \
  cash.z.wallet.sdk.rpc.CompactTxStreamer/GetLightdInfo
```

Check that `chainName` is `main` for Mainnet or `test` for Testnet. For [post-quantum payments](post-quantum.md), check the two post-quantum flags separately. See [lightwalletd compatibility](lightwalletd-compatibility.md#methods) for method behavior and [node outages](readiness.md#during-a-node-outage) for retry conditions.

### Browser wallets

After initializing WebZjs, read the Testnet tip from the Foundation’s public server. On a self-hosted server, [allow your app’s origin](../runbooks/exposing-over-tls.md#enable-browser-clients) first.

```javascript
const wallet = new WebWallet("test", "https://testnet.lwd.zfnd.org", 1, 1);
const tip = await wallet.get_latest_block();
```

Use a wallet or light-wallet endpoint for sync, which needs subtree roots and tree state as well as blocks. Browser clients can call unary and server-streaming RPCs. For transparent balances, use `GetTaddressBalance`, which takes the address list in one request.

WebZjs requests binary gRPC-Web by default. If your SDK supports binary server streaming, use `application/grpc-web+proto` for block ranges. Text mode base64-encodes the same frames, adding about a third to the response body before HTTP compression.

## Native gRPC clients

Use `ChainIndex` for blocks, events, mempool queries, and broadcasts. Use `WalletIndex` for transparent address history and to find out which transaction spent an output. The `wallet` preset serves both APIs on either storage engine. [Use RocksDB for production `WalletIndex` traffic](../features.md#deployment-profiles). On PostgreSQL, `light-wallet` serves only `ChainIndex` on the native port.

With a local native server, check the network and request ten compact blocks.

```bash
grpcurl -plaintext -d '{}' 127.0.0.1:9102 \
  zinder.v1.chain.ChainIndex/ServerInfo
grpcurl -plaintext -d '{"start_height": 1, "end_height": 10}' 127.0.0.1:9102 \
  zinder.v1.chain.ChainIndex/CompactBlocksInRange
```

Check `info.common.network` and `info.common.contractRevision` in the first reply. The second call returns one header for the snapshot, then ten items at heights 1 through 10.

The native listener also serves [gRPC health](readiness.md#grpc-health) and lists its available services through gRPC reflection.

## Rust applications

The `zinder-client` crate gives you typed access to [native queries](#native-grpc-clients). Use the native port even if the same host also serves lightwalletd.

### Quickstart

This program checks the server’s network and prints the chain tip from one snapshot. You need Rust 1.100 or later and a native server built from the same checkout. The personal Compose file and public servers expose only lightwalletd.

Start in the directory containing your `zinder` checkout. Use the local client so the example and server share the same protocol.

1. Create a project and add the client and an async runtime.

   ```bash
   cargo new zinder-quickstart
   cd zinder-quickstart
   cargo add zinder-client --path ../zinder/crates/zinder-client
   cargo add tokio --features macros,rt-multi-thread
   ```

2. Replace `src/main.rs` with this program.

   ```rust
   use std::env;
   use std::error::Error;

   use zinder_client::{ChainIndex, Network, RemoteChainIndex, RemoteOpenOptions};

   #[tokio::main]
   async fn main() -> Result<(), Box<dyn Error>> {
       let mut args = env::args().skip(1);
       let (Some(endpoint), Some(network_name)) = (args.next(), args.next()) else {
           return Err("usage: zinder-quickstart <endpoint> <mainnet|testnet|regtest>".into());
       };
       let network = match network_name.as_str() {
           "mainnet" => Network::ZcashMainnet,
           "testnet" => Network::ZcashTestnet,
           "regtest" => Network::ZcashRegtest,
           other => return Err(format!("unknown network: {other}").into()),
       };

       // No connection opens here. The first call below connects.
       let index = RemoteChainIndex::connect(RemoteOpenOptions { endpoint, network })?;

       // Fails with `IndexerError::NetworkMismatch` if the server is on another network.
       let info = index.server_info().await?;
       println!(
           "{} {} on {:?}, contract revision {}",
           info.service_name, info.service_version, info.network, info.contract_revision
       );

       // Every read through `snapshot` comes from this one chain epoch.
       let snapshot = index.snapshot().await?;
       let epoch = snapshot.chain_epoch();
       let tip = snapshot.visible_tip_block().await?;
       println!("chain epoch {}", epoch.id.value());
       println!("visible tip height {}", tip.height.value());
       println!("settled tip height {}", epoch.settled_tip_height.value());
       Ok(())
   }
   ```

3. Pass the address of your native listener and the network you expect. For a local `wallet` server on the [Testnet Compose ports](../runbooks/deploying.md#processes-and-canonical-ports), run this command.

   ```bash
   cargo run -- http://127.0.0.1:19102 testnet
   ```

   Check the network and contract revision in the first line. The epoch ID and both heights come from one snapshot.

   ```text
   query <version> on ZcashTestnet, contract revision 1
   chain epoch <epoch>
   visible tip height <visible-tip>
   settled tip height <settled-tip>
   ```

### Endpoint and network

The endpoint and the network are separate arguments, and the client checks that they agree. Pass the network the endpoint serves. When they differ, the first call fails before your program reads any chain data:

```text
Error: NetworkMismatch { expected: ZcashTestnet, actual: "zcash-mainnet" }
```

### TLS

The URL scheme selects the transport. An `http://` endpoint uses plaintext HTTP/2, which fits a Zinder on the same host or private network. An `https://` endpoint uses TLS, and the client verifies the server certificate against the operating system's trusted root certificates. Install your system's CA certificate package in a minimal container image. For a private trust store, see [Remote client settings](#remote-client-settings).

### Remote client settings

<details>
<summary>Connection timeouts, proxies, and retries</summary>

Before a wallet read that requires an advertised extension, the SDK allows up to 10 seconds for capability discovery. A timeout returns `IndexerError::ServiceUnavailable`.

Opening the TCP and TLS connection also has a 10-second limit. The client then sends an HTTP/2 PING every 20 seconds, even when idle, and drops a connection that does not answer within 10 seconds. A half-open connection therefore fails the call instead of hanging, and the next call reconnects. TCP keepalive is set to 60 seconds.

Use `RemoteChainIndex::connect_with_options` with `RemoteClientOptions` to
configure transport, retries, and call deadlines. `ExplorerIndex::connect_with_options`
takes the same options. The default uses system TLS roots for HTTPS, a direct
connection, one attempt per RPC, and a 60-second deadline per call.

- `with_tls_ca_pem` accepts a PEM bundle. `with_tls_ca_der` accepts a collection
  of DER certificates. Either replaces system roots.
- `with_tls_domain_name` overrides the verified server name and the HTTP/2
  authority host. The endpoint URI still determines where the client connects.
- `with_tls_spki_pin` requires a 32-byte SHA-256 digest of the server's leaf
  certificate `SubjectPublicKeyInfo` in DER form. The client also verifies the
  certificate chain and server name. All TLS overrides require HTTPS.
- `with_socks5_proxy` accepts an unauthenticated `socks5h://host:port` or
  `socks5://host:port` URI. Both send destination hostnames, including
  `.onion` addresses, to the proxy for resolution. Every reconnect uses the
  proxy. A named proxy can itself require local DNS.
- `with_read_retries` allows up to four attempts for an idempotent read RPC
  that fails with `RetryPolicy::RetryWithBackoff`. The client uses jittered
  exponential backoff or the server's `grpc-retry-pushback-ms` delay.
  Negative, malformed, duplicate, or greater-than-two-second pushback ends
  the retry sequence. A refusal with a pushback of `-1`, or with the
  `upgrade_not_decodable` readiness cause, reports
  `RetryPolicy::OperatorActionRequired`, because it fails until the
  deployment changes. Dropping the read future cancels pending retry waits.
  Range and history streams can retry their opening request. The caller
  handles failures after the stream opens and resumes event subscriptions
  from a cursor. Broadcast makes one attempt.
- `with_call_deadline` replaces the 60-second deadline on each read attempt,
  including a `server_info` read, and each stream opening, including event
  subscriptions. An attempt with no response by then, such as one to a server
  that accepted the call and never answered it, fails with
  `IndexerError::DeadlineExceeded` and `RetryPolicy::RetryWithBackoff`, so
  `with_read_retries` retries it. The deadline does not bound a stream after
  it opens, or a broadcast. A zero deadline fails when the handle is built.

For domain types, codecs, and `ChainIndex` without the native gRPC adapter,
depend on `zinder-client` with `default-features = false`. This configuration
builds for `wasm32-unknown-unknown` and leaves transport to the caller.

</details>

<a id="a-native-endpoint-is-not-a-lightwalletd-endpoint"></a>

### Beyond the quickstart

Use a snapshot when your app needs several answers from the same point in the chain. For example, look up a deposit and read its block before showing a confirmation count.

- [Follow new blocks and rewind after a fork](../architecture/wallet-data-plane.md#follow-blocks) to keep a local database in sync.
- [Verify a shielded scan](verified-scans.md) against a block hash your wallet trusts independently.
- [Check coverage](../architecture/wallet-data-plane.md#data-coverage) before requesting a range and [confirm the tip](../architecture/wallet-data-plane.md#confirm-a-tip-before-publishing) before publishing results.

<details>
<summary>Snapshot limits, range recovery, and capability checks</summary>

- `snapshot()` calls `VisibleTipBlock` and pins subsequent reads to the same block height and hash. A `ChainSnapshot<&I>` borrows the client. Use `OwnedChainSnapshot` for a cloneable, `'static` snapshot backed by an `Arc`.
- `compact_blocks_in_range` accepts any range inside retained history.
  - With `chain.read.wide_compact_block_range_v1`, the server streams the range in one call and reads settled blocks from later epochs. A long first sync can then outlive the window a pinned epoch stays readable, which is 60 seconds by default and at most 300 ([`query.epoch_pin_retention_seconds`](configuration.md#environment-variables)).
  - Without that capability, a request wider than 1,000 blocks fails closed with `IndexerError::FailedPrecondition`.
  - A range that stops after some blocks because its epoch changed or expired ends with `IndexerError::CompactRangeEpochUnavailable` (`RetryPolicy::RefreshChainEpoch`). A dropped connection ends it with `IndexerError::CompactRangeInterrupted`. Both carry the snapshot's settled tip as a settlement cutoff, not as the last block received, and `IndexerError::compact_range_settled_tip` returns it.
  - Keep the received blocks at or below the cutoff, discard the ones above it, and read every requested height you did not keep from a new snapshot, as [Resume a range on one branch](../architecture/wallet-data-plane.md#resume-a-range-on-one-branch) describes.
  - `compact_range_settled_tip` returns `None` when the range ended before its header, so it sent no blocks, and when the server broke the stream contract, including as the cause of a `CompactRangeInterrupted`. After a broken contract, discard the partial range or verify it independently.
- To check every capability your program needs when it connects, use `RemoteChainIndex::connect_and_preflight(options, required)`, or `connect_and_preflight_with_options` with the [settings above](#remote-client-settings). A server that falls short fails with one `IndexerError::IncompatibleServer` listing each missing capability and an unsupported contract revision. The handle checks each replacement channel it opens later the same way, so no call runs on a server that has lost a required capability. A handle from `connect` reports only the missing capability of the call that needs it, as `FailedPrecondition`.
- Before publishing output built through a tip, call `confirm_current(tip)`. It returns `TipConfirmation::Current`, valid until `CurrentTip::valid_until`, or `TipConfirmation::Withheld` with a `WithholdReason`. It needs `chain.read.block_id_by_selector_v1` and `chain.read.visible_tip_pin_v1`. [Confirm a tip before publishing](../architecture/wallet-data-plane.md#confirm-a-tip-before-publishing) gives each reason.
- A snapshot also scans and batches at its epoch:
  - `scan_compact_blocks` and `scan_compact_nullifiers` take a `CompactRangeQuery` with an optional pool filter. A start height above the end height scans in descending order. A block scan needs `chain.read.compact_block_range_v1`, and a nullifier scan needs `chain.read.compact_nullifier_range_v1` and shielded pools only. `scan_compact_nullifiers` and `full_blocks_in_range` stay bounded at 1,000 blocks per call.
  - `transparent_address_balances` and `transparent_addresses_unspent_outputs` take 1 to 256 addresses.
  - `transparent_outpoint_spend_status` takes any number of outpoints and sends them in requests of at most 1,024, all pinned to the first response's epoch.
- `ChainSnapshot::coverage()` returns the data coverage the server stated for the snapshot's epoch. Call `require(&[DataClass::CompactBlocks], range)` before a read that needs history from a height or an optional data class. It fails with a `CoverageError` that converts into `IndexerError::DataNotCovered`, including when the server stated no coverage. `ServerInfo::data_coverage` lists the classes the endpoint serves. See [Data coverage](../architecture/wallet-data-plane.md#data-coverage).
- `ServerInfo::compact_block_range_limit()` returns `BOUNDED_RANGE_MAX_BLOCKS` for bounded endpoints and `None` for wide ranges within retained history and through the visible tip.
- Check a capability with `ServerInfo::supports`, a `CapabilityDescriptor` trait method, so import the trait first.
- To require raw transaction bytes on `transaction_by_id`, require `Capability::TransactionBytes` (`chain.read.transaction_bytes_v1`) and read it from a fresh `ServerInfo` per request, because a store without bodies advertises it only while its node is a verified archive. See [Capabilities](capabilities.md).
- `server_info`, `standard_fee`, broadcast, chain events, and mempool reads need a live endpoint and are not pinned to a snapshot. Call them on the `ChainIndex` handle.
- Use the [retry policy](error-vocabulary.md#retry-dispositions) on an `IndexerError` to decide how to recover.
- The client checks the server's streams. A stream that breaks its contract, such as a repeated event cursor or a missing range header, fails with `IndexerError::MalformedResponse`. Reconnect from the last accepted cursor.

</details>

<details>
<summary>Handle a failed read in Rust</summary>

Match the retry policy to the recovery action. Keep a fallback arm because `RetryPolicy` is `#[non_exhaustive]`.

```rust
use zinder_client::{IndexerError, RetryPolicy};

fn next_step(error: &IndexerError) -> &'static str {
    match error.retry_policy() {
        RetryPolicy::RetryWithBackoff => "wait, then retry the read",
        RetryPolicy::RefreshChainEpoch => "take a new snapshot and restart the operation",
        RetryPolicy::RefreshMempoolSnapshot => "read a new mempool snapshot, then resubscribe",
        RetryPolicy::RestartFromEarliestRetained => "rebuild from the earliest retained event",
        RetryPolicy::Resnapshot => "rebuild followed state from a fresh snapshot",
        RetryPolicy::OperatorActionRequired | RetryPolicy::ClientError => "stop and report",
        _ => "report an unrecognized policy",
    }
}
```

</details>

To follow the chain, open a `ChainEvents` stream, store the cursor from each event, and resume from it after a disconnect. [Chain events](../architecture/chain-events.md#resume-with-a-cursor) describes the contract. Save the cursor bytes with the state the event updated, and pass them back when you reconnect:

```rust
use zinder_client::{ChainEventCursor, ChainIndex, EventStreamStart};

// While applying an event, save its cursor with your state:
let saved: Vec<u8> = event.cursor.as_bytes().to_vec();

// After a restart or disconnect, resume strictly after that event:
let start = EventStreamStart::AfterCursor(ChainEventCursor::from_bytes(saved));
let mut events = index.chain_events(start).await?;
```

To read the mempool, call `mempool_snapshot` with a `MempoolSnapshotRequest` and pass each page's `next_cursor` as `from_cursor` in the next request until it is `None`. Every page of one walk carries the same `events_resume_cursor`. Pass it to `mempool_events` as `EventStreamStart::AfterCursor` to receive `MempoolEvent::Added`, `Invalidated`, and `Mined`. When it is `None`, subscribe from `EventStreamStart::EarliestRetained`. Mempool events can arrive more than once, so apply them idempotently. An expired cursor returns `RetryPolicy::RefreshMempoolSnapshot`: discard partial pages and start again from a new snapshot.

The crate's examples in `crates/zinder-client/examples/`, `observe_transparent_address.rs` and `observe_mempool_to_confirmed.rs`, show the snapshot, subscribe, and reconnect pattern end to end. They reconnect with backoff but keep no cursor, so every reconnect or restart starts again from a new snapshot. Run one from a Zinder checkout against a running query endpoint. It takes the endpoint, the network as `zcash-mainnet`, `zcash-testnet`, or `zcash-regtest`, and a transparent address to watch: a P2PKH or P2SH address, or a post-quantum lookup string. This command uses the Compose Regtest port. Set `ADDRESS` to your own address first:

```bash
ADDRESS='your-transparent-address'
cargo run -p zinder-client --example observe_transparent_address -- \
    http://127.0.0.1:29102 zcash-regtest "$ADDRESS"
```

Run `observe_mempool_to_confirmed` the same way, with the same three arguments.

## Browser clients for the native APIs

Generate a gRPC-Web client from the `ChainIndex`, `WalletIndex`, or `ExplorerQuery` protobuf
definitions. Point it at the same HTTPS URL as native gRPC after the operator
[enables your site's origin](../runbooks/exposing-over-tls.md#enable-browser-clients).
Use binary or text gRPC-Web for unary RPCs. For server streams such as
ChainIndex's `CompactBlocksInRange` and `ChainEvents` or ExplorerQuery's
`RecentTransactions`, choose an encoding your client supports for streaming.
A gRPC-Web client that sends no `Origin` header, such as a server-side client,
needs no origin entry. The same listener also answers
`grpc.health.v1.Health/Check` over gRPC-Web. Reflection answers only native
HTTP/2 gRPC. See [Browser access](configuration.md#browser-access).

On settled `ChainEvents` streams, browsers can read the
`zinder-chain-event-family` response header. If ExplorerQuery requires a
bearer token, send it in the RPC's `authorization` metadata.

## Explorer and analytics backends

Use `ExplorerQuery` on `explorer-query` for derived views: block and transaction pages, address activity, search, fees, mempool summaries, and value-pool history. Use `ChainIndex` directly for canonical blocks, transactions, tree states, broadcast, and chain events. [Explorer plane](../architecture/explorer-plane.md) covers freshness and privacy refusals, and [Chain data catalog](chain-data-catalog.md) maps data to methods.

Explorer data has three access paths:

| Access path | What it supports |
| --- | --- |
| `zinder_client::ExplorerIndex` | The supported Rust SDK path. It refuses a read the endpoint does not advertise before sending it, pins reads to one chain epoch through `snapshot_at`, follows cursors with the `*_pages` streams, and decodes each response's chain epoch, writer-attested `ChainFreshness`, and `DataCoverage`. Responses keep the generated message. |
| The generated `ExplorerQuery` client | Low-level access to the wire contract, for other languages and for code that needs only the messages. The caller checks `ServerInfo` capabilities, sets `at_epoch_id`, loops over cursors, and decodes `freshness.chain_view` itself. |
| Cipherscan REST and WebSocket on `cipherscan` | Cipherscan's own routes and JSON shapes, kept for the Cipherscan frontend ([Cipherscan adapter](../architecture/cipherscan-adapter.md)). Use one of the paths above for anything else. |

Which reads a deployment serves depends on its storage engine:

- **RocksDB.** The `explorer` preset serves every `ExplorerQuery` read its views and `ChainIndex` support, and Cipherscan REST.
- **PostgreSQL.** The `explorer` preset runs `explorer-query` alone over the canonical store. It serves `ServerInfo`, `DisplacedBlockHistory`, and `DisplacedBlockDetail`, and no materialized-view, `ChainIndex`-composed, or Cipherscan reads.

`ExplorerQuery.ServerInfo` lists exactly the reads served now on either engine, and `ExplorerIndex` checks it for you. On both engines, a response that names a chain epoch carries the writer's freshness attestation, and the data coverage behind it when the Explorer or its `ChainIndex` reads exactly that epoch. A response without an attestation reads as `ChainFreshnessState::Unknown`, and coverage the Explorer did not state fails every check.

```rust
use zinder_client::explorer_messages::{BlockDetailRequest, block_detail_request};
use zinder_client::{
    BlockHeight, BlockHeightRange, ChainFreshnessState, DataClass, ExplorerIndex, Network,
    RemoteOpenOptions,
};

let explorer = ExplorerIndex::connect(RemoteOpenOptions {
    endpoint: "http://127.0.0.1:9068".to_owned(),
    network: Network::ZcashMainnet,
})?;
let block = explorer
    .block_detail(BlockDetailRequest {
        selector: Some(block_detail_request::Selector::BlockHeight(3_000_000)),
        at_epoch_id: None,
    })
    .await?;
let stale = block.freshness().state != ChainFreshnessState::Current;
let height = BlockHeight::new(3_000_000);
block
    .coverage()
    .require(&[DataClass::FullBlocks], BlockHeightRange::inclusive(height, height))?;
```

To read several answers from one chain state, call `explorer.snapshot_at(epoch)` with the epoch of an earlier response and read through the snapshot. Once the Explorer no longer retains the epoch, a snapshot read fails, and the error depends on the store that resolves the pin, as [Epoch pins](../architecture/explorer-plane.md#epoch-pins) lists. Reads resolved through `ChainIndex` fail with `IndexerError::ChainEpochPinUnavailable`. `block_transactions`, `block_production_series`, and `block_production_in_time_range` fail with `IndexerError::RemoteFailure` and the reason `ExplorerPreconditionUnsatisfied`. Take a new snapshot in either case. An Explorer behind a bearer token needs `ExplorerIndex::with_bearer_token`.

## Server-side wallets

Pair `zinder-client` with a wallet library. Zinder serves chain reads, chain events, mempool state, and broadcast. Your process keeps keys, trial decryption, note and account state, transaction building, and proving. Zinder never receives viewing or spending keys.

<a id="what-every-client-must-handle"></a>

## Before you ship

**Transport.** The native query listener, lightwalletd compatibility, and ExplorerQuery use
plaintext HTTP/2 (h2c) by default. Operators can enable built-in PEM TLS per
listener or terminate TLS at a proxy with private backends. Connect to the
public `https://` address. The native query listener can require a trusted TLS client
certificate. ExplorerQuery can require a shared bearer token, which clients
send as `authorization: Bearer <token>`. Use an edge proxy for lightwalletd
client authentication, Explorer client certificates, managed certificate
issuance, HTTP/3, and per-client request-rate limits.
[Public gRPC TLS](configuration.md#public-grpc-tls), [Exposing over TLS](../runbooks/exposing-over-tls.md).

**Readiness.** A runtime that is not ready rejects new requests with `UNAVAILABLE` and `SERVICE_NOT_READY`. Retry with backoff. A request that fails with `REORG_WINDOW_EXCEEDED` must wait until the writer confirms or replaces the stored tip. Stop creating spends against that server. [Readiness](readiness.md) lists the causes.

**Native capability discovery.** When connecting to a native endpoint, call `ServerInfo` and check the following.

1. `network` is exactly `zcash-mainnet`, `zcash-testnet`, or `zcash-regtest`, matching what you expect.
2. `contract_revision` meets your client’s minimum. The Rust client requires at least revision 1. This check alone does not establish which methods the server supports.
3. Every capability string your client depends on is present. Strings match exactly. [Capabilities](capabilities.md) lists them.

On `query`, a method whose capability is absent fails with `FAILED_PRECONDITION` and `ENDPOINT_CAPABILITY_UNAVAILABLE`. On `explorer-query`, a method whose backing store or `ChainIndex` endpoint is not configured fails with `FAILED_PRECONDITION` and `DEPENDENCY_NOT_CONFIGURED`. The `node` field describes the node that broadcasts transactions and can change while the server runs, so read it from a fresh `ServerInfo` instead of caching it.

**Message compression.** gRPC clients of `CompactTxStreamer`, `ChainIndex`, `WalletIndex`, and `ExplorerQuery` can send `gzip` or `zstd` requests. Each compressed request must fit the [request message limits](configuration.md#public-grpc-listeners). Responses are uncompressed unless the operator enables [response compression](configuration.md#response-compression) on the listener. On such a listener, a client that lists an enabled encoding in `grpc-accept-encoding` receives compressed responses. Read the `grpc-encoding` response header to see which codec the server chose.

**Errors.** Most native failures carry a `google.rpc.ErrorInfo` with `domain = "zinder.dev"` and a stable reason string. Branch on the reason, not the message. Some rejections carry only a gRPC status code. Listener overload returns `UNAVAILABLE` with [retry pushback metadata](error-vocabulary.md#retry-pushback). Malformed request fields, such as a missing block selector or an oversized repeated field, return `INVALID_ARGUMENT`. Handle a status without `ErrorInfo` by its code. [Error vocabulary](error-vocabulary.md) gives each reason's status code and retry rule.

**Consistent reads.** For related `ChainIndex` or `WalletIndex` calls, use a Rust snapshot or [pin the visible tip](../architecture/wallet-data-plane.md#how-reads-stay-consistent) with `at_visible_tip`. If a call fails with `CHAIN_EPOCH_PIN_UNAVAILABLE`, take a fresh snapshot and repeat the related reads.

**Streams.** Mark a range complete only after the final gRPC status is `OK`. If a [connection drops](error-vocabulary.md#when-a-stream-stops-early) during `FollowBlocks`, resume from the checkpoint you saved with the last update.

**Network upgrades.** Compare your wallet’s activation heights with the [schedule Zinder receives from the node](../architecture/wallet-data-plane.md#network-upgrade-schedule). Use the chain view from the same response to check which upgrades are active.
