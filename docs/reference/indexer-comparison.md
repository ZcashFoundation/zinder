<a id="zcash-indexer-comparison"></a>

# Compare Zcash indexers

<!-- description: Compare five Zcash wallet servers by what a wallet can scan, which requests reach the node, and how each server handles a node outage. -->

All five servers can store compact blocks and serve lightwalletd clients. To choose between them, start with the requests your wallet makes and the work you want your node to handle.

- **Wallet developers** can compare [privacy](#wallet-privacy), [scan verification](#verify-a-shielded-scan), [post-quantum payments](#post-quantum-addresses), and [spend detection](#lightwalletd-methods).
- **Operators** can compare [deployment options](#deployment-options), [local lookups](#what-can-each-server-answer-locally), [node outages](#when-the-validator-is-down), and [initial sync](#starting-an-index).

<div id="server-comparison">

<a id="at-a-glance-choosing-an-option"></a>
<a id="consumer-fit"></a>
<a id="which-server-fits"></a>
<a id="what-each-project-is"></a>
<a id="strengths-and-limits"></a>
<a id="interfaces"></a>
<a id="deployment-facts"></a>
<a id="what-only-zinder-offers"></a>
<a id="what-else-can-you-run"></a>

## Deployment options

| Server | What you can run |
| --- | --- |
| <a id="zinder"></a>[Zinder](../features.md) | Serve wallets, track deposits, and run an explorer on one RocksDB host. Across hosts, [share a chain or wallet index](../runbooks/shared-index.md#choose-a-preset) through PostgreSQL and object storage. |
| <a id="go-lightwalletd"></a>[Go lightwalletd](https://github.com/zcash/lightwalletd/blob/v0.7.0/README.md#block-cache) | Add a wallet server to a node that already indexes addresses. Keep a compact block cache on disk between restarts. |
| <a id="zaino"></a>[Zaino](https://github.com/umbriel-sys/zaino/blob/zainod-0.12.0/docs/architecture.md#indexes) | Choose which indexes to build. Serve wallet gRPC and a [subset of Zcash JSON-RPC](https://github.com/umbriel-sys/zaino/blob/zainod-0.12.0/docs/rpc_api.md#json-rpc) together. |
| <a id="zingod"></a>[Zingod](https://github.com/zingolabs/zingod/blob/v1.3.0/book/src/operators/configuration.md#overview) | Choose individual indexes and connect several trusted validators. The project [advises against production Mainnet use](https://github.com/zingolabs/zingod/blob/v1.3.0/packages/zingod/src/daemon.rs#L80). |
| <a id="ztreamer"></a>[ztreamer](https://github.com/zcashlabs/ztreamer/blob/v0.4.5/README.md#modes) | Run Zakura inside the wallet server or connect to a remote Zakura node. |

## Wallet privacy

A local address index can keep a lookup from reaching the node. The wallet server still sees the address. To keep it private from the server too, the wallet has to change what it sends.

| Wallet action | Who sees what |
| --- | --- |
| Ask for a transparent balance | The server sees the address. If it forwards the request, the node sees it too. |
| Scan `GetBlockRange` with the transparent pool selected | The server sees the block range and, on a direct connection, the wallet’s IP address. The address stays on the device. |
| Use [private information retrieval (PIR)](wallet-privacy.md#private-lookups-with-pir) | The lookup service can see a direct client’s IP address but can’t tell which record it requested. |
| Sync through [Oblivious HTTP (OHTTP)](wallet-privacy.md#sync-with-ohttp) | The relay sees the wallet’s IP address. The gateway sees the request, including any address in it. |

[Zinder](lightwalletd-compatibility.md#getblockrange-and-getblockrangenullifiers), [Go lightwalletd](https://github.com/zcash/lightwalletd/blob/v0.7.0/frontend/service.go#L499), [Zaino](https://github.com/umbriel-sys/zaino/blob/zainod-0.12.0/docs/rpc_api.md), and [Zingod](https://github.com/zingolabs/zingod/blob/v1.3.0/book/src/wallets/methods.md#transparent-addresses) support transparent range scans. [ztreamer](https://github.com/zcashlabs/ztreamer/blob/v0.4.5/README.md#protocol-compatibility) accepts transparent and (with `--pq-compact-support`) post-quantum transparent filters; it [streams compact blocks from its index and overlays transparent data from full blocks fetched on demand from the node](https://github.com/zcashlabs/ztreamer/blob/v0.4.5/crates/service/src/compact/blocks/mod.rs#L188-L216), and advises against transparent scans.

Zinder operators can [check a PIR service against their index](../runbooks/private-wallet-lookup.md) or [put a separate OHTTP gateway in front of lightwalletd](../runbooks/oblivious-http-gateway.md). Both options need wallet support and additional services. Changing the server URL alone enables neither.

## Verify a shielded scan

Start with a later block hash from a source you trust independently of the wallet server. What you can check depends on which proofs the server supplies.

| What to verify | What to request |
| --- | --- |
| Does the block belong to that chain? | Headers and history proofs from [Zaino](https://github.com/umbriel-sys/zaino/blob/zainod-0.12.0/docs/rpc_api.md#L39-L45) with its history tree index, or from [Zinder](../architecture/wallet-data-plane.md#verify-a-historical-tree-state) with proofs enabled. |
| Is the starting tree state correct? | Use Zinder’s native client to [verify a historical tree state](../architecture/wallet-data-plane.md#verify-a-historical-tree-state) before scanning. |
| Can the wallet trust the shielded payment and spend data? | [Authenticate the scan](verified-scans.md) with Zinder’s Rust client. The server must retain proofs and full blocks. |

Zinder exposes these checks through its native API. A lightwalletd connection alone can’t perform them. See [which blocks you can verify](verified-scans.md#which-blocks-can-you-verify).

## Post-quantum addresses

A wallet can scan for a post-quantum payment without revealing an address. Asking for a balance directly is a separate capability.

| Server | Compact scan | Direct address lookup |
| --- | --- | --- |
| [Zinder](post-quantum.md#choose-a-server-setup) | Yes | RocksDB `wallet` and `explorer` and PostgreSQL `wallet` answer from the wallet index. RocksDB `light-wallet` needs a compatible node. PostgreSQL `light-wallet` offers scans only. |
| [Go lightwalletd](https://github.com/zcash/lightwalletd/releases/tag/v0.7.0) | Yes | Depends on the node’s address support. |
| [Zaino](https://github.com/umbriel-sys/zaino/blob/zainod-0.12.0/docs/rpc_api.md#nu8-v7-transactions-and-pq-transparent-coins) | Yes | Yes |
| [Zingod](https://github.com/zingolabs/zingod/blob/v1.3.0/book/src/wallets/methods.md#transparent-addresses) | With the compact block index | With the address index, for ZIP 273 format 0. |
| [ztreamer](https://github.com/zcashlabs/ztreamer/blob/v0.4.5/crates/service/src/compact/mod.rs#L126-L132) | With `--pq-compact-support` (on demand from the node, off by default). | When [embedded](https://github.com/zcashlabs/ztreamer/blob/v0.4.5/crates/embedded/src/backend.rs#L257-L259) or [remote](https://github.com/zcashlabs/ztreamer/blob/v0.4.5/crates/remote/src/backend/state_backend.rs#L47-L49) Zakura keeps transparent indexes. |

[Check the endpoint](post-quantum.md#check-the-server-first) with `GetLightdInfo`. For scans, look for `pqCompactSupport` and request `PQ_TRANSPARENT`. Check `pqTransparentSupport` before sending an address.

## Lightwalletd methods

Wallets can use nullifiers to detect spends. For example, Zingo calls `GetBlockRangeNullifiers`. Check the exact method your client uses before choosing a server.

| Nullifier request | Servers that answer it |
| --- | --- |
| One block (`GetBlockNullifiers`) | [Zinder](lightwalletd-compatibility.md), [Go lightwalletd](https://github.com/zcash/lightwalletd/blob/v0.7.0/frontend/service.go#L462-L558), [Zaino](https://github.com/umbriel-sys/zaino/blob/zainod-0.12.0/docs/rpc_api.md#L24-L26), and [ztreamer](https://github.com/zcashlabs/ztreamer/blob/v0.4.5/crates/service/src/grpc.rs#L42-L61) |
| A range (`GetBlockRangeNullifiers`) | All five. [Zingod](https://github.com/zingolabs/zingod/blob/v1.3.0/book/src/wallets/methods.md#deprecated-and-unsupported) deprecates this method and recommends `GetBlockRange` with the shielded pools selected. |

<a id="chain-data"></a>

## What can each server answer locally?

Consider a wallet that first asks for a transparent balance and then opens a mined transaction. The server may answer the first request from its own index and still need the node for the second.

| Server | Transparent balance | Mined transaction bytes |
| --- | --- | --- |
| [Zinder](lightwalletd-compatibility.md#node-forwarded-reads) | Indexed by `wallet` on either engine and `explorer` on RocksDB. The `light-wallet` preset asks the node. | Local with [full blocks](../runbooks/deploying.md#retained-transaction-bodies). Otherwise, the node supplies the bytes. |
| [Go lightwalletd](https://github.com/zcash/lightwalletd/blob/v0.7.0/frontend/service.go#L670-L717) | [Node](https://github.com/zcash/lightwalletd/blob/v0.7.0/frontend/service.go#L864-L946) | Node |
| [Zaino](https://github.com/umbriel-sys/zaino/blob/zainod-0.12.0/docs/rpc_api.md#L7-L31) | The default [`lightclient` set](https://github.com/umbriel-sys/zaino/blob/zainod-0.12.0/docs/example_configs/zainod.toml#L75-L92) asks the node. Enable address history for local answers once coverage is complete. | Node |
| [Zingod](https://github.com/zingolabs/zingod/blob/v1.3.0/book/src/wallets/methods.md#transactions) | Local with the address index. Without it, the method is unavailable. | Validators first. Peer fallback needs peer support and the transaction location index. |
| [ztreamer](https://github.com/zcashlabs/ztreamer/blob/v0.4.5/crates/service/src/compact/mod.rs#L284-L303) | [Embedded](https://github.com/zcashlabs/ztreamer/blob/v0.4.5/crates/embedded/src/backend.rs#L294-L320) or [remote](https://github.com/zcashlabs/ztreamer/blob/v0.4.5/crates/remote/src/backend/state_backend.rs#L204-L214) Zakura | Finalized transactions from memory when cached ([64 MiB default](https://github.com/zcashlabs/ztreamer/blob/v0.4.5/crates/service/src/compact/cache/mod.rs#L30-L31)); [Zakura on cache miss](https://github.com/zcashlabs/ztreamer/blob/v0.4.5/crates/service/src/compact/mod.rs#L305-L317). |

To find which transaction spent an output, use [Zinder’s native wallet API](../architecture/wallet-data-plane.md#outpoint-spend-status) or [Zaino’s `getspentinfo`](https://github.com/umbriel-sys/zaino/blob/zainod-0.12.0/docs/rpc_api.md#L60).

<a id="operations"></a>

## When the validator is down

A wallet asks `GetLatestBlock` to decide whether it has caught up. A server can keep answering that call even after it loses contact with its node.

| Server | What the wallet gets | What to watch |
| --- | --- | --- |
| [Zinder](lightwalletd-compatibility.md#stale-tip) | The indexed tip, unless it’s too old and the node no longer confirms it. | The default 25 minutes measures the block’s age. An old block can be refused soon after an outage starts. |
| [Go lightwalletd](https://github.com/zcash/lightwalletd/blob/v0.7.0/frontend/service.go#L184-L203) | An error if the node call fails. | Cached blocks may still be available. |
| [Zaino](https://github.com/umbriel-sys/zaino/blob/zainod-0.12.0/packages/zainod/src/serve/grpc/lightwallet/reads.rs#L312-L318) | The local tip while the service is running. | `GetLightdInfo` needs the node. Repeated failures can [restart the indexer](https://github.com/umbriel-sys/zaino/blob/zainod-0.12.0/packages/zainod/src/lib.rs#L106-L134). |
| [Zingod](https://github.com/zingolabs/zingod/blob/v1.3.0/packages/zingod-grpc/src/routes/blocks.rs#L25-L29) | The tip its indexes can serve, without an age check. | [Readiness](https://github.com/zingolabs/zingod/blob/v1.3.0/book/src/operators/monitoring.md#states) can still return HTTP 200 with a recent tip and peer support enabled. Peer support defaults to off. |
| [ztreamer](https://github.com/zcashlabs/ztreamer/blob/v0.4.5/crates/service/src/compact/mod.rs#L212-L219) | The last visible tip, then `UNAVAILABLE`. | By default the tip expires [30 seconds after the last successful poll](https://github.com/zcashlabs/ztreamer/blob/v0.4.5/crates/sync/src/head/follower.rs#L25-L33). |

For automatic node failover, [Zingod](https://github.com/zingolabs/zingod/blob/v1.3.0/book/src/operators/configuration.md#overview) accepts multiple trusted validators. [Zinder](../architecture/chain-ingestion.md#node-endpoint-failover) can switch to a verified standby while building or updating the index and for broadcasts and fee requests with `wallet`. Its `light-wallet` preset accepts one node, and Explorer requests that need a node use the primary.

If the indexing process itself stops, Zinder can [hand off writes to a standby](../runbooks/shared-index.md#add-a-standby-writer) on PostgreSQL.

<a id="validator-requirements"></a>
<a id="zebra"></a>
<a id="zakura"></a>

## Choosing a node

[Zebra](https://github.com/ZcashFoundation/zebra/blob/v8.0.1/book/src/user/lightwalletd.md#experimental-serving-light-clients-directly-from-zebra) has an experimental lightwalletd listener. For [Zakura](https://github.com/zakura-core/zakura/releases/tag/v1.11.0), pair the node with a wallet server. Check [Mainnet support](../runbooks/upgrading-the-node.md#check-mainnet-support) or [Testnet compatibility](../runbooks/upgrading-the-node.md#public-testnet-after-nu8) before you sync.

### Starting an index

A new indexer needs history from a node or an import. When can a wallet start using it?

| Server | First start |
| --- | --- |
| [Zinder](../runbooks/initial-sync.md) | Build from an archive node and wait for `/readyz`. On RocksDB, a [signed snapshot pool](../runbooks/private-backups.md#bootstrap-from-a-public-snapshot-pool) supports resumable downloads. Your node must still supply historical blocks for verification. |
| [Go lightwalletd](https://github.com/zcash/lightwalletd/blob/v0.7.0/cmd/root.go#L374-L407) | The cache fills from height 0 in the background. [Uncached reads](https://github.com/zcash/lightwalletd/blob/v0.7.0/common/common.go#L638-L663) go to the node. |
| [Zaino](https://github.com/umbriel-sys/zaino/blob/zainod-0.12.0/docs/architecture.md#where-an-answer-comes-from) | Once recent blocks are available, the node fills gaps while Zaino builds the historical index. |
| [Zingod](https://github.com/zingolabs/zingod/blob/v1.3.0/book/src/operators/first-sync.md) | Can import index snapshots. During sync, wallets can use the height all enabled indexes have reached, even while readiness fails. |
| [ztreamer](https://github.com/zcashlabs/ztreamer/blob/v0.4.5/crates/daemon/src/launcher.rs#L89-L155) | Starts gRPC after catch-up. In remote mode, [importing into an empty index](https://github.com/zcashlabs/ztreamer/blob/v0.4.5/crates/daemon/src/replicate/mod.rs#L162-L173) requires an unpruned Zakura node. |

### On a pruned validator

After the first build, Zinder can follow a pruned node that [retains one reorg window below the settled tip](../architecture/chain-ingestion.md#what-ingest-checks-before-it-writes). [Zakura with pruning and checkpoint sync](https://github.com/zakura-core/zakura/blob/v1.11.0/crates/zakura-state/src/config.rs#L224-L230) drops indexes that `light-wallet` needs for transparent lookups.

<a id="measured-mainnet-workload-behavior-zebra-710-height-3593347"></a>

## Read the benchmarks

A wallet restore starts with an existing server. An index build starts with an empty store and usually a synced node. Time the node’s own sync separately.

The [wallet examples](https://zinder.zfnd.org/#performance) measure different tasks. The ZODL and Vizor tests simulated requests. Zkool scanned blocks with an empty account. Before promising a recovery time, [test the wallet release](../runbooks/deploying.md#which-wallets-an-endpoint-can-serve) with a funded account and the privacy settings your users rely on.

<a id="source-revisions"></a>

The linked sources describe specific implementations. Check the capabilities of the endpoint you plan to use before sending a wallet request.

</div>
