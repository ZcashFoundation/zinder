<a id="features-and-roadmap"></a>
<a id="what-can-i-use-today"></a>

# Why choose Zinder?

A wallet, a payment tracker, and a block explorer can share one Zcash index. When a customer asks about a deposit, your app can check the transaction and its block against the same snapshot, even as the chain advances.

[Connect a wallet](reference/public-endpoints.md) to use the public lightwalletd servers. Run Zinder yourself for native queries, proofs, or explorer analytics.

## Track payments as the chain changes

When you import past deposits, Zinder gives you a [place to resume](architecture/chain-events.md#start-from-a-snapshot) so you can pick up the blocks that arrived during the import. If a fork replaces blocks, a client [following the chain](architecture/wallet-data-plane.md#follow-blocks) learns where to rewind.

## Wallet privacy

Your wallet scans for shielded payments on your device. For transparent lookups, private information retrieval (PIR) can hide the address from the lookup service. For sync, Oblivious HTTP (OHTTP) can hide your IP address from the wallet server. [Each needs wallet support and a separate service](reference/wallet-privacy.md).

## Verify shielded scans

With a block hash from an independent source, a wallet can [check the shielded payment and spend data](reference/verified-scans.md) a server sends for earlier blocks. This catches changes that checking the starting tree alone would miss.

## Post-quantum payments

A wallet can [scan compact blocks for post-quantum payments](reference/post-quantum.md) without disclosing an address. If you want to look up a balance directly, check that the server supports address queries first.

<a id="deployment-flexibility"></a>
<a id="packaging-options"></a>
<a id="supported-today-alpha"></a>
<a id="status-and-roadmap"></a>
<a id="work-in-progress"></a>
<a id="decided-and-planned-not-implemented-or-certified"></a>

## Deployment profiles

[On one host](runbooks/deploying.md), RocksDB keeps the index on local disk. To [share the index across hosts](runbooks/shared-index.md), use PostgreSQL and object storage. The APIs available with each preset depend on the storage engine.

| Preset | RocksDB | PostgreSQL |
| --- | --- | --- |
| `light-wallet` | Lightwalletd with transparent lookups forwarded to the node | Lightwalletd and the native chain API |
| `wallet` (default) | Lightwalletd, native chain and wallet APIs, and local transparent history | Native chain and wallet APIs only |
| `explorer` | Everything in `wallet` plus explorer queries, analytics, and Cipherscan | A [subset of explorer queries](reference/integration-surfaces.md#explorer-and-analytics-backends) only |

**Use RocksDB for `WalletIndex` in production.** The PostgreSQL `wallet` preset serves native queries, but its wallet index [hasn’t passed the performance checks](adrs/0004-storage-and-deployment-topologies.md#decision). For a shared lightwalletd service, choose `light-wallet`.

<a id="built-for-reliability-and-verification"></a>

## What if the node goes offline?

While the writer runs, wallets can still fetch indexed blocks. A [verified standby](runbooks/deploying.md#node-failover) can supply new blocks and accept broadcasts with the `wallet` preset. The `light-wallet` preset accepts one node.

Without a working node, broadcasts and forwarded lookups stop. If the node can no longer confirm the latest block, [lightwalletd tip requests fail](reference/lightwalletd-compatibility.md#stale-tip) once that block is too old.

[Compare how other indexers handle an outage](reference/indexer-comparison.md#when-the-validator-is-down).

## Plan an upgrade

Before taking a server offline, [inspect the store with the new binary](runbooks/upgrading-zinder.md). The plan tells you whether the binary accepts the schema and who needs to act if an upgrade is required.
