# Use cases

This page maps each Zcash consumer pattern to the Zinder surface and deployment pieces it needs. For capability details, reliability guarantees, and deployment profiles, see [Features and roadmap](features.md).

In every pattern, Zinder serves public chain data from your configured node. Keys, trial decryption, shielded balances, transaction building, and signing stay in your application.

## At a glance

| Consumer | Zinder surface | Enabled by default | Pattern summary |
| --- | --- | --- | --- |
| Light wallet | `CompactTxStreamer` on `zinder-compat-lightwalletd` | Yes | Existing lightwalletd client with no protocol changes |
| Private light wallet | `CompactTxStreamer` on `zinder-compat-lightwalletd` behind a third-party OHTTP gateway | No (gateway operator) | ZODL wallets over `zodl-ohttp`; not yet qualified |
| Browser wallet or dashboard | gRPC-Web on `zinder-compat-lightwalletd`, `zinder-query`, or `zinder-explorer` | Yes (CORS via `cors_origins`) | Browser SDK (e.g., WebZjs) or generated gRPC-Web client over the same HTTPS endpoint |
| Native wallet or backend | `ChainIndex` and `WalletIndex` on `zinder-query`, or `zinder-client` | Yes | Multi-call epoch-pinned reads, typed retry policy, opt-in read retries, capability checks |
| Mobile wallet wake-up | `zinder-client` companion over `ChainEvents` | Planned | Coalesced public tip wake-ups for the wallet operator's push gateway |
| Payment or deposit tracker | `ChainEvents` + transparent queries on `zinder-query` | Yes | Resumable reorg-aware cursor + outpoint spend checks |
| Faucet or transaction sender | `BroadcastTransaction` + `Transaction` on `zinder-query` | Yes | Typed broadcast verdicts with multi-node failover |
| Block explorer | `ExplorerQuery` on `zinder-explorer` (plus optional `zinder-compat-cipherscan`) | Optional (`--preset explorer`) | Block, transaction, transparent address, search, and mempool queries, plus fee, flow, and ranking analytics |
| Multi-product operator | All of the above | Explorer optional | Several products sharing one canonical index |
| Wallet SDK CI | `zinder dev darkside` | Separate dev command | Scripted compact sync, reorgs, and broadcasts over gRPC or gRPC-Web with no node |

## Light wallets

Point an existing `CompactTxStreamer` wallet or SDK at `zinder-compat-lightwalletd`. No client code change is required.

- Choose the `wallet` preset for local transparent indexes or `light-wallet` for a smaller shielded-focused footprint ([Features and roadmap](features.md#deployment-profiles)).
- `Ping` stays disabled unless explicitly enabled for load testing, and `GetAddressUtxos` and transparent address history enforce Zinder-specific limits. See [Lightwalletd compatibility](reference/lightwalletd-compatibility.md).
- A named wallet release is supported once it passes end-to-end certification for the target network.
- To run a private endpoint for your own wallet, start the [personal-node Compose bundle](runbooks/deploying.md#personal-node-compose), which includes an archive Zebra node.
- To reach a self-hosted endpoint over Tor, run the reference Compose stack with its Tor overlay as a [Tor v3 onion service](runbooks/tor-onion-service.md).
- Wallets such as ZODL reach a backend privately through their own Oblivious HTTP gateway. Zinder serves that gateway as its backend and holds no gateway keys ([ADR-0025](adrs/0025-oblivious-http-gateway-boundary.md), [Behind an OHTTP gateway](reference/lightwalletd-compatibility.md#behind-an-oblivious-http-gateway)).

## Browser wallets

Point a browser SDK such as WebZjs at the same HTTPS URL native light wallets use, after adding your wallet's origin to `compat.cors_origins` on `zinder-compat-lightwalletd` ([Exposing over TLS](runbooks/exposing-over-tls.md#enable-browser-wallets)).

- Use a `wallet` or `light-wallet` endpoint so subtree roots and tree states are available alongside compact blocks.
- Prefer binary gRPC-Web (`application/grpc-web+proto`) for block ranges to avoid base64 payload expansion, and use `GetTaddressBalance` for unary transparent balances. See [Browser wallets](reference/integration-surfaces.md#browser-wallets).
- New browser wallets and dashboards can call `ChainIndex`, `WalletIndex`, or `ExplorerQuery` over gRPC-Web on the `zinder-query` and `zinder-explorer` listeners. See [Browser clients for the native APIs](reference/integration-surfaces.md#browser-clients-for-the-native-apis).

## Native wallets and backends

Build new wallets, SDKs, and server-side services on `ChainIndex` and `WalletIndex` (or the typed `zinder-client` Rust crate) rather than `CompactTxStreamer`:

1. Call `ServerInfo` on connect to confirm `network`, `contract_revision`, and required [capabilities](reference/capabilities.md).
2. Capture a chain snapshot (`snapshot()` / `at_visible_tip`) so block reads, tree states, and transparent queries agree on one chain epoch.
3. Branch on `google.rpc.ErrorInfo` reasons (or `IndexerError::retry_policy()` in Rust) instead of message text.

Beyond ascending block ranges, `ChainIndex` scans blocks newest first or by pool, streams only nullifiers, and returns the node's recommended fee, and `WalletIndex` answers batches of transparent addresses ([Wallet data plane](architecture/wallet-data-plane.md#methods)).

A server-side wallet pairs `zinder-client` with a wallet library such as `librustzcash` while keeping keys and scanning local. For private TLS roots, server key pinning, and SOCKS5, see [Remote client settings](reference/integration-surfaces.md#remote-client-settings). Start from the [Rust quickstart](reference/integration-surfaces.md#quickstart).

To test a wallet SDK against scripted sync, reorgs, and broadcasts without a node, use `zinder dev darkside` ([Run Darkside in wallet SDK CI](runbooks/testing.md#run-darkside-in-wallet-sdk-ci)).

## Mobile wallet wake-ups

The ratified silent wake-up design is a stateless `zinder-client` companion example outside `bin/zinder`. The bridge holds no device push tokens or viewing keys. It subscribes to `ChainEvents` with `live_tail` on every connection, without persisting or replaying cursors. Each webhook is a level-triggered signal to sync to the current tip. See [ADR-0013](adrs/0013-chain-event-streams.md) and [#698](https://github.com/ZcashFoundation/zinder/issues/698).

The bridge coalesces tip changes for 20–30 minutes by default, within Apple's guidance of about two to three background pushes per hour. It sends only public `(network, chain_epoch_id, visible_tip, settled_tip_height)` facts to the wallet operator's push gateway and signs the payload and timestamp with HMAC-SHA256. The operator's gateway manages device tokens and push delivery. Wallets jitter reconnects before syncing from their last durable state. [APNs background updates](https://developer.apple.com/documentation/usernotifications/pushing-background-updates-to-your-app).

## Payment and deposit tracking

Backends that credit deposits or reconcile settlements combine three native contracts:

- **`ChainEvents`:** Seed from a `ChainEventsResumePoint`, then persist the opaque `cursor` from every event, including `CursorAdvanced`, and pass it back on reconnect. Events are retained for 7 days by default. An expired cursor or a `STORE_REPLACED` refusal rebuilds from a new resume point. See [Chain events](architecture/chain-events.md).
- **Transparent queries:** Read, through `WalletIndex`, address UTXOs and balances for up to 256 addresses per batch, height-bounded transaction IDs, and mined spend status for up to 1,024 outpoints per call via `TransparentOutpointSpendStatus`.
- **Mempool:** Observe unconfirmed activity through mempool snapshots and events, and detect shielded deposits by scanning compact blocks with your own viewing keys.

See [Wallet data plane](architecture/wallet-data-plane.md) for range and epoch rules.

## Faucets and transaction senders

Build and sign transactions in your service, submit them with `BroadcastTransaction`, and confirm status with `Transaction`:

- `BroadcastTransaction` returns one of six typed outcomes (`accepted`, `duplicate`, `invalid_encoding`, `queued`, `rejected` with a reason, or `unknown`) and fails over across configured nodes on transport or consensus-branch failure. Do not resend after `accepted`, `duplicate`, or `queued`, and look the transaction up after `unknown` before you submit it again ([Broadcast](architecture/wallet-data-plane.md#broadcast)).
- `Transaction` reports mined, in-mempool, or proven-absent status at one snapshot. [Absence](architecture/wallet-data-plane.md#absence) describes how absence is judged against the mempool.

Block templates and mined-block submission stay on the node; miners and mining faucets call the node's JSON-RPC directly.

## Block explorers

Run with `--preset explorer` (or set `deployment.profile = "explorer"`) to start `zinder-materializer`, `zinder-explorer`, and `zinder-compat-cipherscan` alongside the wallet plane. The Explorer answers block, transaction, transparent address, search, and mempool queries, plus fee, flow, and ranking analytics.

- Displaced-block queries read the canonical store. Block, analytics, and history methods read the materializer's views, and search and mempool methods read `ChainIndex` ([Query families](architecture/explorer-plane.md#query-families)).
- A view-backed method is available only once its views have caught up. Check the capabilities in `ExplorerQuery.ServerInfo` before calling it.
- Explorer views live in a separate, rebuildable store and never block wallet serving.
- Shielded addresses return a typed privacy refusal; the Explorer never scans shielded data.
- `zinder-compat-cipherscan` fronts an unchanged Cipherscan UI ([Cipherscan adapter](architecture/cipherscan-adapter.md)).

See [Explorer plane](architecture/explorer-plane.md) for setup and method contracts.

## Multi-product operators

Run one Zinder deployment to serve lightwalletd wallets, browser wallets, native backends, payment trackers, and an optional explorer simultaneously. Separate reader processes share one canonical index on the host, observe the same chain epochs, and avoid operating a separate indexer per product.

To deploy, start with [Deploying Zinder](runbooks/deploying.md).
