<a id="zcash-indexer-comparison"></a>

# Compare Zcash indexers

<!-- description: Compare five Zcash wallet servers. See what each stores locally, what happens when a node goes offline, and which privacy options wallets can use. -->

All five servers can store compact blocks. The difference matters when a wallet asks for more. Can it check a shielded scan? Does an address lookup go to the node? Can another server use the index you already built?

For a wallet, start with [privacy](#wallet-privacy), [verification](#verify-a-shielded-scan), or [post-quantum payments](#post-quantum-addresses). For a service, compare [local queries](#what-can-each-server-answer-locally), [node outages](#when-the-validator-is-down), and [deployment options](#what-else-can-you-run).

<a id="at-a-glance-choosing-an-option"></a>
<a id="consumer-fit"></a>
<a id="which-server-fits"></a>
<a id="what-each-project-is"></a>
<a id="strengths-and-limits"></a>
<a id="chain-data"></a>

## What can each server answer locally?

A server can answer a transparent balance query from a local address index or forward it to a node. Forwarding adds a dependency and reveals the requested address to that node.

| Wallet server | Compact blocks and transparent balances |
| --- | --- |
| <a id="zinder"></a>[Zinder](../features.md) | On RocksDB, [`wallet` and `explorer`](../features.md#deployment-profiles) keep transparent history locally. `light-wallet` forwards lookups. The PostgreSQL `wallet` preset serves native queries only. |
| <a id="go-lightwalletd"></a>[Go lightwalletd](https://github.com/zcash/lightwalletd/blob/v0.7.0/README.md#block-cache) | Caches compact blocks on disk. [Asks the node](https://github.com/zcash/lightwalletd/blob/v0.7.0/frontend/service.go#L914) for balances. |
| <a id="zaino"></a>[Zaino](https://github.com/umbriel-sys/zaino/blob/zainod-0.12.0/docs/architecture.md#indexes) | The `lightclient` set stores compact blocks. Choose `full` to [answer balance queries locally](https://github.com/umbriel-sys/zaino/blob/zainod-0.12.0/docs/rpc_api.md) too. |
| <a id="zingod"></a>[Zingod](https://github.com/zingolabs/zingod/releases/tag/v1.3.0) | Uses [separate indexes](https://github.com/zingolabs/zingod/blob/v1.3.0/book/src/wallets/methods.md#deprecated-and-unsupported) for compact blocks and addresses. Disabling an index disables its queries. |
| <a id="ztreamer"></a>[ztreamer](https://github.com/zcashlabs/ztreamer/blob/v0.3.1/crates/index/src/lib.rs) | Indexes compact blocks. Asks the [embedded](https://github.com/zcashlabs/ztreamer/blob/v0.3.1/crates/embedded/src/backend.rs#L206-L214) or [remote](https://github.com/zcashlabs/ztreamer/blob/v0.3.1/crates/remote/src/backend/state_backend.rs#L183-L192) Zakura node for balances. |

To [find the transaction that spent an output](../architecture/wallet-data-plane.md#outpoint-spend-status), use Zinder’s native wallet API. To keep full transaction bodies locally too, [enable `--full-blocks`](../runbooks/deploying.md#retained-transaction-bodies) before the first sync.

<a id="operations"></a>

## When the validator is down

- **Zinder** can [switch to a verified standby](../architecture/chain-ingestion.md#node-endpoint-failover) while building or updating the index. With `wallet`, broadcasts can use a standby too. [`light-wallet`](../runbooks/deploying.md#node-failover) accepts only one node. Explorer queries that need a node use the primary.
- **Zingod** can [switch between trusted validators](https://github.com/zingolabs/zingod/blob/v1.3.0/book/src/operators/configuration.md#overview). With [peer support](https://github.com/zingolabs/zingod/blob/v1.3.0/book/src/operators/monitoring.md#states) enabled, it can use a recent tip from peers when all validators are offline.

If all nodes go offline, Zinder can serve indexed history while its writer runs. By default, [lightwalletd tip requests fail](lightwalletd-compatibility.md#stale-tip) when the latest block Zinder serves is more than 25 minutes old and the node no longer confirms it as the chain tip. Broadcasts and forwarded lookups need a working node.

<a id="interfaces"></a>
<a id="deployment-facts"></a>
<a id="what-only-zinder-offers"></a>

## What else can you run?

- **Zinder** can [track deposits](../use-cases.md#payment-and-deposit-tracking) and [run a block explorer](../architecture/explorer-plane.md) alongside lightwalletd on one RocksDB host. To add lightwalletd servers without rebuilding the index, [share PostgreSQL and object storage](../runbooks/shared-index.md).
- **Zaino** serves [JSON-RPC alongside lightwalletd](https://github.com/umbriel-sys/zaino/blob/zainod-0.12.0/docs/rpc_api.md#json-rpc), including address history and spending transactions.
- **ztreamer** can [run Zakura inside the wallet server](https://github.com/zcashlabs/ztreamer/blob/v0.3.1/README.md#embedded). Check [node support](../runbooks/upgrading-the-node.md#check-mainnet-support) before choosing an embedded build.

## Verify a shielded scan

A wallet that verifies a starting tree still needs to check the data it scans for payments. Zaino offers [block headers and history proofs](https://github.com/umbriel-sys/zaino/blob/zainod-0.12.0/docs/rpc_api.md#L39-L45) with its history index. Zinder’s Rust client can [verify shielded scans for supported blocks](verified-scans.md#which-blocks-can-you-verify), including the encrypted fields a wallet uses to find payments. This requires an independently trusted later block and a native server configured for proofs and full blocks.

## Wallet privacy

[Zingod](https://github.com/zingolabs/zingod/blob/v1.3.0/book/src/wallets/methods.md#transparent-addresses) and [Zinder](lightwalletd-compatibility.md#getblockrange-and-getblockrangenullifiers) let wallets scan transparent data locally to avoid sending an address. A direct connection still reveals the wallet’s IP address.

With Zinder, you can [check a private lookup service](../runbooks/private-wallet-lookup.md) against the wallet server without sending an address. For sync, a separate [OHTTP gateway and relay](../runbooks/oblivious-http-gateway.md) can hide the wallet’s IP address from the server. [Check what your wallet supports](wallet-privacy.md) before choosing either route.

## Post-quantum addresses

To [scan for payments](post-quantum.md) without revealing an address, check `GetLightdInfo.pqCompactSupport` and request `PQ_TRANSPARENT`. For a direct lookup, check `pqTransparentSupport` separately.

- **Zinder** can answer from its local address index or forward lookups to a node that passes a support check. On [PostgreSQL](post-quantum.md#choose-a-server-setup), use a compact scan for post-quantum payments.
- [Go lightwalletd](https://github.com/zcash/lightwalletd/releases/tag/v0.7.0) checks its node for address support. [Zingod](https://github.com/zingolabs/zingod/releases/tag/v1.3.0) checks which indexes are enabled. Both also serve compact data.
- [Zaino](https://github.com/umbriel-sys/zaino/blob/zainod-0.12.0/docs/rpc_api.md#nu8-v7-transactions-and-pq-transparent-coins) supports both operations. [ztreamer](https://github.com/zcashlabs/ztreamer/blob/2f43358973aa4cc2b66e86bfe09238de4d82ec6b/README.md#protocol-compatibility) documents an optional compact mode that fetches the data from its node.

## Lightwalletd methods

Check the methods your wallet calls. For example, [Zingod](https://github.com/zingolabs/zingod/blob/v1.3.0/book/src/wallets/methods.md) serves `GetBlockRangeNullifiers` but returns `UNIMPLEMENTED` for `GetBlockNullifiers`. [Zinder](lightwalletd-compatibility.md) serves both. [ztreamer](https://github.com/zcashlabs/ztreamer/blob/v0.3.1/README.md#protocol-compatibility) omits transparent data from `GetBlock`.

<a id="validator-requirements"></a>
<a id="zebra"></a>
<a id="zakura"></a>

## Choosing a node

[Zebra](https://github.com/ZcashFoundation/zebra/blob/v8.0.1/book/src/user/lightwalletd.md#experimental-serving-light-clients-directly-from-zebra) has an experimental lightwalletd listener. For [Zakura](https://github.com/zakura-core/zakura/releases/tag/v1.10.2), pair the node with a wallet server. Check [Mainnet support](../runbooks/upgrading-the-node.md#check-mainnet-support) or [Testnet compatibility](../runbooks/upgrading-the-node.md#public-testnet-after-nu8) before you sync.

### On a pruned validator

To build from scratch, Zinder needs an archive node. Alternatively, start from a [signed snapshot](../runbooks/private-backups.md#verified-edge-snapshot-bootstrap-adr-0024) that Zinder checks against your node. [Zingod](https://github.com/zingolabs/zingod/blob/v1.3.0/book/src/operators/first-sync.md#index-snapshot) and [ztreamer](https://github.com/zcashlabs/ztreamer/blob/v0.3.1/README.md#remote) also support importing history.

Before pruning, check [recovery requirements](../architecture/chain-ingestion.md#what-ingest-checks-before-it-writes). [Zakura with pruning and checkpoint sync](https://github.com/zakura-core/zakura/blob/v1.10.2/crates/zakura-state/src/config.rs#L224-L230) drops indexes that `light-wallet` needs for transparent lookups.

<a id="measured-mainnet-workload-behavior-zebra-710-height-3593347"></a>

## Read the benchmarks

Use [wallet restores](https://perf.zinder.zfnd.org/#restore) to estimate recovery time and [index builds](https://perf.zinder.zfnd.org/data/build.csv) to plan deployment. Compare runs with matching nodes, hardware limits, cache state, and [test methods](https://perf.zinder.zfnd.org/#method). Builds from a synced node exclude its initial sync.

<a id="source-revisions"></a>

The linked project sources describe the behavior above. Check the capabilities of the endpoint you plan to use before sending a wallet request.
