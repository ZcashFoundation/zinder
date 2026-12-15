<a id="zcash-indexer-comparison"></a>

# Compare Zcash indexers

<!-- description: Compare five Zcash wallet servers. See what each stores locally, what happens when a node goes offline, and which privacy options wallets can use. -->

All five servers can store compact blocks. Zinder can also serve transparent address history, payment queries, and a block explorer from one index on a single host.

If you only need to [connect a wallet](public-endpoints.md), the Foundation runs public lightwalletd servers on Mainnet and Testnet.

<a id="at-a-glance-choosing-an-option"></a>
<a id="consumer-fit"></a>
<a id="which-server-fits"></a>
<a id="what-each-project-is"></a>
<a id="strengths-and-limits"></a>
<a id="chain-data"></a>

## What can each server answer locally?

If you need transparent balances while the node is offline, choose a server that keeps them locally.

| Wallet server | Compact blocks and transparent balances |
| --- | --- |
| <a id="zinder"></a>[Zinder v0.40.1](https://github.com/ZcashFoundation/zinder/releases/tag/v0.40.1) | All presets store [compact blocks](../architecture/wallet-data-plane.md#compact-blocks). [`wallet` and `explorer`](../features.md#deployment-profiles) answer balances locally. `light-wallet` asks the node. |
| <a id="go-lightwalletd"></a>[Go lightwalletd v0.6.3](https://github.com/zcash/lightwalletd/blob/v0.6.3/README.md#block-cache) | Caches compact blocks on disk. [Asks the node](https://github.com/zcash/lightwalletd/blob/v0.6.3/frontend/service.go#L725) for balances. |
| <a id="zaino"></a>[Zaino 0.11.0](https://github.com/umbriel-sys/zaino/blob/zainod-0.11.0/docs/architecture.md#indexes) | By default, Zaino stores compact blocks and [asks the node for balances](https://github.com/umbriel-sys/zaino/blob/zainod-0.11.0/docs/rpc_api.md). Use `full` for both locally. |
| <a id="zingod"></a>[Zingod v1.2.0](https://github.com/zingolabs/zingod/blob/v1.2.0/book/src/operators/zingod.toml#L162-L181) | Uses [separate indexes](https://github.com/zingolabs/zingod/blob/v1.2.0/packages/zingod-grpc/usage.md) for compact blocks and addresses. Disabling an index disables its queries. |
| <a id="ztreamer"></a>[ztreamer v0.3.1](https://github.com/zcashlabs/ztreamer/blob/v0.3.1/crates/index/src/lib.rs) | Indexes compact blocks. Asks the [embedded](https://github.com/zcashlabs/ztreamer/blob/v0.3.1/crates/embedded/src/backend.rs#L206-L214) or [remote](https://github.com/zcashlabs/ztreamer/blob/v0.3.1/crates/remote/src/backend/state_backend.rs#L183-L192) Zakura node for balances. |

To store full mined transactions in Zinder, [enable `--full-blocks`](../runbooks/deploying.md#retained-transaction-bodies) before the first sync.

<a id="operations"></a>

## When the validator is down

Zinder and Zingod can switch validators automatically when you configure more than one node.

- **Zinder** can [switch to a verified standby](../architecture/chain-ingestion.md#node-endpoint-failover) while building or updating the index. With `wallet`, broadcasts can use a standby too. [`light-wallet`](../runbooks/deploying.md#node-failover) accepts only one node. Explorer queries that need a node use the primary.
- **Zingod** can [switch between trusted validators](https://github.com/zingolabs/zingod/blob/v1.2.0/book/src/operators/configuration.md#overview). With [peer support](https://github.com/zingolabs/zingod/blob/v1.2.0/book/src/operators/monitoring.md#states) enabled, it can use a recent tip from peers when all validators are offline.

If all nodes go offline, Zinder can serve indexed history while its writer runs. By default, [lightwalletd tip requests fail](lightwalletd-compatibility.md#stale-tip) when the latest block Zinder serves is more than 25 minutes old and the node no longer confirms it as the chain tip. Broadcasts and forwarded lookups need a working node.

<a id="interfaces"></a>
<a id="deployment-facts"></a>
<a id="what-only-zinder-offers"></a>

## What else can you run?

- **Zaino** serves [JSON-RPC alongside lightwalletd](https://github.com/umbriel-sys/zaino/blob/zainod-0.11.0/docs/rpc_api.md).
- **ztreamer** can [run Zakura inside the wallet server](https://github.com/zcashlabs/ztreamer/blob/v0.3.1/README.md#embedded). The bundled version stops after [Mainnet block 3,678,627](../runbooks/upgrading-the-node.md#check-mainnet-support).
- **Zinder** can serve wallets, [track payments](../use-cases.md#payment-and-deposit-tracking), and [run an explorer](../architecture/explorer-plane.md) from one index. For light wallet deployments, it can [serve wallets across regions](../runbooks/deploying.md#stateless-readers-on-postgresql). On [`main`](integration-surfaces.md#match-your-client-to-the-server), apps can [resume after importing payments](../architecture/chain-events.md#start-from-a-snapshot) and [follow blocks through forks](../architecture/wallet-data-plane.md#follow-blocks).

## Wallet privacy

A wallet can [scan blocks locally](https://github.com/zingolabs/zingod/blob/v1.2.0/book/src/wallets/methods.md) to avoid sending a transparent address to the server.

- **Private information retrieval (PIR)** hides which record the wallet requests from a [separate lookup service](https://github.com/valargroup/wallet-pir). On `main`, [`zinder pir check`](../runbooks/private-wallet-lookup.md) checks whether the service covers the same chain as Zinder.
- **Oblivious HTTP (OHTTP)** hides the wallet’s IP address from the sync server. Zinder v0.40.1 worked behind a [gateway](../runbooks/oblivious-http-gateway.md) with a simulated relay. A public route still needs testing.

We found no equivalent pairing check or gateway test in the other releases’ documentation. [Check what your wallet supports](wallet-privacy.md) before choosing a service.

## Post-quantum addresses

A server can answer post-quantum address lookups even when its compact blocks omit those payments.

- [Zinder v0.40.1](lightwalletd-compatibility.md#post-quantum-addresses) supports lookups on RocksDB when the `wallet` preset reports `pqTransparentSupport`. Its compact blocks omit post-quantum inputs and outputs. The Foundation’s public servers support neither operation.
- [Zaino 0.12.0-pre.1](https://github.com/umbriel-sys/zaino/blob/zainod-0.12.0-pre.1/docs/rpc_api.md#nu8-v7-transactions-and-pq-transparent-coins) advertises both in its prerelease protocol.
- [ztreamer v0.4.3-nu8](https://github.com/zcashlabs/ztreamer/blob/v0.4.3-nu8/crates/service/src/compact/mod.rs#L230) advertises lookups with a compatible backend. [Later source](https://github.com/zcashlabs/ztreamer/blob/121360607b4a5a15a5bfff57fd558a1f10d9a80e/README.md#protocol-compatibility) adds optional compact data. Neither is in v0.3.1.

## Lightwalletd methods

Check the methods your wallet calls. For example, [Zingod](https://github.com/zingolabs/zingod/blob/v1.2.0/book/src/wallets/methods.md) serves `GetBlockRangeNullifiers` but returns `UNIMPLEMENTED` for `GetBlockNullifiers`. [Zinder](lightwalletd-compatibility.md) serves both. [ztreamer v0.3.1](https://github.com/zcashlabs/ztreamer/blob/v0.3.1/README.md#protocol-compatibility) omits transparent data from `GetBlock`.

<a id="validator-requirements"></a>
<a id="zebra"></a>
<a id="zakura"></a>

## Choosing a node

[Zebra](https://github.com/ZcashFoundation/zebra/blob/v8.0.0-rc.1/book/src/user/lightwalletd.md#experimental-serving-light-clients-directly-from-zebra) has an experimental lightwalletd listener. For [Zakura](https://github.com/zakura-core/zakura/releases/tag/v1.10.0), pair the node with a wallet server. Check [Mainnet support](../runbooks/upgrading-the-node.md#check-mainnet-support) or [Testnet compatibility](../runbooks/upgrading-the-node.md#public-testnet-after-nu8) before you sync.

### On a pruned validator

To build from scratch, Zinder needs an archive node. Alternatively, start from a [signed snapshot](../runbooks/private-backups.md#verified-edge-snapshot-bootstrap-adr-0024) that Zinder checks against your node. [Zingod](https://github.com/zingolabs/zingod/blob/v1.2.0/book/src/operators/first-sync.md#index-snapshot) and [ztreamer](https://github.com/zcashlabs/ztreamer/blob/v0.3.1/README.md#remote) also support importing history.

Before pruning, check [recovery requirements](../architecture/chain-ingestion.md#what-ingest-checks-before-it-writes). [Zakura with pruning and checkpoint sync](https://github.com/zakura-core/zakura/blob/v1.10.0/crates/zakura-state/src/config.rs#L224-L230) drops indexes that `light-wallet` needs for transparent lookups.

<a id="measured-mainnet-workload-behavior-zebra-710-height-3593347"></a>

## Read the benchmarks

Use [wallet restores](https://perf.zinder.zfnd.org/#restore) to estimate recovery time and [index builds](https://perf.zinder.zfnd.org/data/build.csv) to plan deployment. Compare runs with matching nodes, hardware limits, cache state, and [test methods](https://perf.zinder.zfnd.org/#method). Builds from a synced node exclude its initial sync.

<a id="source-revisions"></a>

Reviewed December 14, 2026. Project links identify the versions compared. Development features refer to [Zinder `main`](https://github.com/ZcashFoundation/zinder/tree/e15e4635fbf2a550f7c6e7ed9734720e996a3355).
