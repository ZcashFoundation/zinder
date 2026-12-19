# Zinder

Zinder is the Zcash Foundation’s open-source indexer for [Zebra](https://github.com/ZcashFoundation/zebra) and [Zakura](https://github.com/zakura-core/zakura). One index can serve wallets, payment apps, and a block explorer on the same host. For a regional wallet service, [share an index across servers](docs/runbooks/shared-index.md) without rebuilding it in each region.

[Documentation](docs/README.md) · [Compare indexers](docs/reference/indexer-comparison.md) · [Performance](https://perf.zinder.zfnd.org/) · [Releases](https://github.com/ZcashFoundation/zinder/releases)

## Connect a wallet

The Foundation’s public servers offer lightwalletd only. In your wallet’s custom server field, paste the address for your network. If the wallet asks for a host and port separately, omit `https://`, use port `443`, and enable TLS.

| Network | Wallet server |
| --- | --- |
| Testnet | `https://testnet.lwd.zfnd.org` |
| Mainnet | `https://lwd.zfnd.org` |

To check Testnet without a wallet, run the following command.

```sh
curl -fsS https://testnet.lwd.zfnd.org/status
```

Look for `"network":"zcash-testnet"` and `"status":"ready"`. The [public endpoint guide](docs/reference/public-endpoints.md) shows how to read the latest block with a wallet RPC.

Your keys and shielded balance stay in your wallet. [What the server can see](docs/reference/wallet-privacy.md) depends on whether you use private information retrieval (PIR) or Oblivious HTTP (OHTTP).

## Run your own

Before you [start a local wallet server](docs/runbooks/deploying.md#personal-node-compose) with `zinder serve`, check that your archive Zebra node is synced and [supports your network](docs/runbooks/upgrading-the-node.md#check-mainnet-support).

**Check the Zebra image before starting a personal Compose server.** Release bundles through v0.44.0 pin Zebra 7.3.0, which stops after Mainnet block 3,676,768. [Choose a compatible node](docs/runbooks/upgrading-the-node.md#check-mainnet-support).

The `zinder` binary and [container image](deploy/README.md) both offer three presets on RocksDB.

| If you need | Choose |
| --- | --- |
| A server for a lightwalletd wallet or SDK | `light-wallet` forwards transparent address requests to its single node. |
| A backend that tracks payments or reads a consistent chain snapshot | `wallet` adds local transparent indexes and native queries. This is the default on RocksDB. |
| Block search, network statistics, or a Cipherscan frontend | `explorer` adds explorer queries, views, and the Cipherscan adapter on RocksDB. |

[Run your own server](docs/runbooks/deploying.md) for native or explorer APIs. If you need full blocks and transaction bodies locally, choose `--full-blocks` before the first sync to avoid rebuilding the index later.

> [!WARNING]
> **Zinder is in alpha.** Pin an exact release and check the [release notes](https://github.com/ZcashFoundation/zinder/releases) for each intervening version before upgrading. An upgrade can change APIs or require a new index.

## Build with Zinder

Use [`ChainIndex` for blocks and events and `WalletIndex` for transparent address queries](docs/reference/integration-surfaces.md#match-your-client-to-the-server).

- [Connect a client](docs/reference/integration-surfaces.md) using lightwalletd, gRPC-Web, the Rust client, or the [release protocol files](docs/reference/generating-bindings.md).
- [Verify shielded scans](docs/reference/verified-scans.md) against an independent checkpoint or [scan for post-quantum payments](docs/reference/post-quantum.md).
- [Track payments](docs/use-cases.md#payment-and-deposit-tracking) across restarts and chain reorganizations.
- [Test a wallet SDK](docs/runbooks/testing.md#run-darkside-in-wallet-sdk-ci) against a scripted chain with `zinder dev darkside`.
- [Explore the architecture](docs/architecture/overview.md) and [what keeps working if a node goes offline](docs/reference/indexer-comparison.md#when-the-validator-is-down).

## Contributing

Start with the [testing guide](docs/runbooks/testing.md), [development instructions](CLAUDE.md), and [release note requirements](.changes/README.md). The [scripts index](scripts/README.md) lists the build, benchmark, and release tools.
