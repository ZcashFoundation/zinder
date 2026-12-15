# Features and roadmap

<a id="what-can-i-use-today"></a>
<a id="why-choose-zinder"></a>

Use the [Foundation’s public servers](reference/public-endpoints.md) to sync a lightwalletd wallet on Mainnet or Testnet. Run Zinder yourself to serve wallets, track payments, and power a block explorer from one index.

## Track payments as the chain changes

While your app [imports past payments](architecture/chain-events.md#start-from-a-snapshot), new blocks can arrive. Zinder gives you a cursor so you can pick up from the next block without missing a deposit. If a fork replaces blocks, [`FollowBlocks`](architecture/wallet-data-plane.md#follow-blocks) tells your app where to rewind.

<a id="deployment-flexibility"></a>

## Deployment profiles

On one RocksDB host, [choose a preset](runbooks/deploying.md#step-1-choose-a-preset) based on the queries you need to serve.

| Preset | What it provides |
| --- | --- |
| `light-wallet` | Lightwalletd with transparent lookups forwarded to your node. |
| `wallet` (default) | Local transparent history and native wallet queries alongside lightwalletd. |
| `explorer` | Everything in `wallet` plus [search and analytics](architecture/explorer-plane.md) and a [Cipherscan adapter](architecture/cipherscan-adapter.md). |

For [post-quantum payments](reference/lightwalletd-compatibility.md#post-quantum-addresses), check `GetLightdInfo`. `light-wallet` and `wallet` can serve compact data when `pqCompactSupport` is true. Address lookups require `pqTransparentSupport` on a RocksDB wallet server.

By default, Zinder fetches mined transactions from the node and verifies them. Choose `--full-blocks` before the first sync to [store them locally](runbooks/deploying.md#mainnet-disk). Changing this setting later requires a rebuild.

<a id="packaging-options"></a>
<a id="supported-today-alpha"></a>

For multiple regions, [share one index](runbooks/deploying.md#stateless-readers-on-postgresql) across `light-wallet` readers using PostgreSQL and object storage. These readers also serve `ChainIndex`, including mempool queries.

## Wallet privacy

[Private information retrieval (PIR)](reference/wallet-privacy.md#private-lookups-with-pir) hides the requested address from the lookup service, while [Oblivious HTTP (OHTTP)](reference/wallet-privacy.md#sync-with-ohttp) hides your IP address from the wallet server. Both require wallet support and separate services. If a payment is missing, [check whether the PIR service has caught up](runbooks/private-wallet-lookup.md).

<a id="built-for-reliability-and-verification"></a>

## What if the node goes offline?

As long as the writer runs, wallets can fetch indexed blocks during a node outage. With `wallet`, a [verified standby](runbooks/deploying.md#node-failover) can supply new blocks and accept broadcasts. The `light-wallet` preset accepts only one node.

Broadcasts and forwarded lookups require a working node. By default, [lightwalletd tip requests fail](reference/lightwalletd-compatibility.md#stale-tip) when the latest block Zinder serves is more than 25 minutes old and the node no longer confirms it as the chain tip.

If Zinder cannot decode a network upgrade, it stops before that block, reports [`upgrade_hold`](reference/readiness.md#response-bodies), and refuses tip requests. Earlier history stays available.

## Verify shielded scans

Before scanning for shielded payments, your wallet can check the server’s data against a later block it trusts independently. The Rust SDK can verify both [the starting tree state](architecture/wallet-data-plane.md#verify-a-historical-tree-state) and [the payment and spend data in each block](architecture/wallet-data-plane.md#authenticate-a-shielded-scan).

Use a [native server configured to serve proofs](runbooks/deploying.md#wallet-verification) and check which proofs it offers. These checks aren’t available over lightwalletd.

<a id="status-and-roadmap"></a>
<a id="decided-and-planned-not-implemented-or-certified"></a>

## Work in progress

- **Privacy.** A funded wallet restore over PIR and a [public OHTTP route](runbooks/oblivious-http-gateway.md#qualify-a-route) still need testing.
- **PostgreSQL.** [Performance testing](adrs/0004-storage-and-deployment-topologies.md) continues. Support for `wallet` and `WalletIndex` is planned.
- **Initial sync.** An interrupted [first build](runbooks/initial-sync.md) still starts over from block 1.
