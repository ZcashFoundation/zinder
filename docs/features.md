# Features and roadmap

The Foundation’s public servers offer lightwalletd only. Run Zinder yourself to keep transparent address history locally, track payments, or add explorer queries to the same index.

## What can I use today?

| Where you connect | What you can use |
| --- | --- |
| [Foundation servers](reference/public-endpoints.md) | Lightwalletd on Mainnet and Testnet, including [browser wallets](reference/integration-surfaces.md#browser-wallets). |
| [Zinder v0.40.1](https://github.com/ZcashFoundation/zinder/releases/tag/v0.40.1) | All three presets below. The native wallet service is `WalletQuery`. |
| [Zinder v0.41.0 and source builds from `main`](reference/integration-surfaces.md#match-your-client-to-the-server) | `ChainIndex` and `WalletIndex` replace `WalletQuery`. Apps can [follow blocks through forks](architecture/wallet-data-plane.md#follow-blocks) and [resume after importing payments](architecture/chain-events.md#start-from-a-snapshot). |

**Moving from v0.40.1 to v0.41.0 or later requires a [fresh index](runbooks/deploying-on-a-vm.md#upgrade-restart-and-roll-back), updated native clients, and new event cursors.**

<a id="why-choose-zinder"></a>
<a id="deployment-flexibility"></a>

## Deployment profiles

On one RocksDB host, [choose a preset](runbooks/deploying.md#step-1-choose-a-preset) based on the queries you need to serve.

| Preset | What it provides |
| --- | --- |
| `light-wallet` | Lightwalletd with transparent lookups forwarded to your node. |
| `wallet` (default) | Local transparent history and native wallet queries alongside lightwalletd. |
| `explorer` | Everything in `wallet` plus [search and analytics](architecture/explorer-plane.md) and a [Cipherscan adapter](architecture/cipherscan-adapter.md). |

For [post-quantum transparent addresses](reference/lightwalletd-compatibility.md#post-quantum-addresses), use `wallet` and check `GetLightdInfo.pqTransparentSupport` before querying.

By default, Zinder fetches mined transactions from the node and verifies them. Choose `--full-blocks` before the first sync to [store them locally](runbooks/deploying.md#mainnet-disk). Changing this setting later requires a rebuild.

<a id="packaging-options"></a>
<a id="supported-today-alpha"></a>

For multiple regions, [share one index](runbooks/deploying.md#stateless-readers-on-postgresql) across `light-wallet` readers using PostgreSQL and object storage. As of v0.41.0, those readers also serve `ChainIndex`, including mempool queries.

## Wallet privacy

[Private information retrieval (PIR)](reference/wallet-privacy.md#private-lookups-with-pir) hides the requested address from the lookup service, while [Oblivious HTTP (OHTTP)](reference/wallet-privacy.md#sync-with-ohttp) hides your IP address from the wallet server. Both require wallet support and separate services.

<a id="built-for-reliability-and-verification"></a>

## What if the node goes offline?

As long as the writer runs, wallets can fetch indexed blocks during a node outage. With `wallet`, a [verified standby](runbooks/deploying.md#node-failover) can supply new blocks and accept broadcasts. The `light-wallet` preset accepts only one node.

Broadcasts and forwarded lookups require a working node. By default, [lightwalletd tip requests fail](reference/lightwalletd-compatibility.md#stale-tip) when the latest block Zinder serves is more than 25 minutes old and the node no longer confirms it as the chain tip.

If Zinder cannot decode a network upgrade, it stops before that block, reports [`upgrade_hold`](reference/readiness.md#response-bodies), and refuses tip requests. Earlier history stays available.

<a id="status-and-roadmap"></a>
<a id="decided-and-planned-not-implemented-or-certified"></a>

## Work in progress

- **Privacy.** As of v0.41.0, [`zinder pir check`](runbooks/private-wallet-lookup.md) checks coverage. A funded wallet restore over PIR and a [public OHTTP route](runbooks/oblivious-http-gateway.md#qualify-a-route) still need testing.
- **PostgreSQL.** [Performance testing](adrs/0004-storage-and-deployment-topologies.md) continues. Support for `wallet` and `WalletIndex` is planned.
- **Initial sync.** An interrupted [first build](runbooks/initial-sync.md) still starts over from block 1.
