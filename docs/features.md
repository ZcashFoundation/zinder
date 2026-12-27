<a id="features-and-roadmap"></a>
<a id="what-can-i-use-today"></a>

# Why choose Zinder?

A wallet, a payment tracker, and a block explorer can share one Zcash index. When a customer asks about a deposit, your app can check the transaction and its block against the same snapshot, even as the chain advances.

The Zcash Foundation runs [public servers for wallets and apps](reference/public-endpoints.md). Use lightwalletd to sync an existing wallet or the native API to track deposits. [Run your own server](runbooks/deploying.md) for explorer analytics or to control where your requests go.

## Track payments as the chain changes

When you import past deposits, Zinder gives you a [place to resume](architecture/chain-events.md#start-from-a-snapshot) so you can pick up the blocks that arrived during the import. If a fork replaces blocks, a client [following the chain](architecture/wallet-data-plane.md#follow-blocks) learns where to rewind.

## Wallet privacy

Your wallet scans for shielded payments on your device. For transparent lookups, private information retrieval (PIR) can hide the address from the lookup service. For sync, Oblivious HTTP (OHTTP) can hide your IP address from the wallet server. [Each needs wallet support and a separate service](reference/wallet-privacy.md).

## Verify shielded scans

With a block hash from an independent source, a wallet can [check the shielded payment and spend data](reference/verified-scans.md) a server sends for earlier blocks. This catches changes that checking the starting tree alone would miss.

## Post-quantum payments

A wallet can [scan for post-quantum payments](reference/post-quantum.md) without sharing an address. For direct balance and history lookups, [check whether the server supports them](reference/post-quantum.md#choose-a-server-setup) before sending an address.

<a id="deployment-flexibility"></a>
<a id="packaging-options"></a>
<a id="supported-today-alpha"></a>
<a id="status-and-roadmap"></a>
<a id="work-in-progress"></a>
<a id="decided-and-planned-not-implemented-or-certified"></a>

## Deployment profiles

[On one host](runbooks/deploying.md), RocksDB keeps the index on local disk. To [share the index across hosts](runbooks/shared-index.md), use PostgreSQL and object storage. The APIs available with each preset depend on the storage engine.

| Preset | APIs you can serve |
| --- | --- |
| `light-wallet` | Lightwalletd on either engine. PostgreSQL also serves `ChainIndex`. |
| `wallet` (default) | Lightwalletd, `ChainIndex`, and `WalletIndex` on both engines. |
| `explorer` | RocksDB adds explorer queries, analytics, and Cipherscan to the `wallet` APIs. PostgreSQL serves only [selected explorer queries](reference/integration-surfaces.md#explorer-and-analytics-backends). |

With `light-wallet`, Zinder asks the node for transparent address history, and PostgreSQL `light-wallet` serves only compact scans for [post-quantum payments](reference/post-quantum.md#choose-a-server-setup). With `wallet`, Zinder indexes transparent and post-quantum address history itself on both engines.

For production workloads that need the wallet index, use RocksDB while [PostgreSQL performance testing](runbooks/shared-index.md#choose-a-preset) continues.

To start a new RocksDB server, you can [download a signed snapshot](runbooks/private-backups.md#bootstrap-from-a-public-snapshot-pool) and check it against your node. If the download stops, Zinder can reuse the files it already verified.

<a id="built-for-reliability-and-verification"></a>

<a id="what-if-the-node-goes-offline"></a>

## What happens during an outage?

Wallets can still fetch indexed blocks while the node restarts. Broadcasts and forwarded lookups need a working node. If the node can no longer confirm the latest block, [lightwalletd tip requests fail](reference/lightwalletd-compatibility.md#stale-tip) once that block is too old.

| What stopped | What can take over |
| --- | --- |
| The node that supplies blocks | A [standby node](runbooks/deploying.md#node-failover) can supply blocks and accept broadcasts with `wallet`. The `light-wallet` preset uses one node. |
| The process that writes the shared index | A [standby writer](runbooks/shared-index.md#add-a-standby-writer) can take over when the active writer releases its PostgreSQL lease or the lease expires. |

[Compare how other indexers handle an outage](reference/indexer-comparison.md#when-the-validator-is-down).

## Plan an upgrade

[Check the chain and wallet indexes](runbooks/upgrading-zinder.md) before taking a server offline. When you upgrade the chain index in place, payment apps can resume from their saved cursors as long as the events are still available.
