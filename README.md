# Zinder

Zinder is the Zcash Foundation’s open-source indexer for [Zebra](https://github.com/ZcashFoundation/zebra) and [Zakura](https://github.com/zakura-core/zakura). One index can serve wallets, payment apps, and a block explorer on the same host. For a regional wallet service, [share an index across servers](docs/runbooks/shared-index.md) without rebuilding it in each region.

[Documentation](docs/README.md) · [Compare indexers](docs/reference/indexer-comparison.md) · [Performance](https://perf.zinder.zfnd.org/) · [Releases](https://github.com/ZcashFoundation/zinder/releases)

## Connect a wallet

Paste the lightwalletd address into your wallet’s custom server field. If it asks for a host and port separately, omit `https://`, use port `443`, and enable TLS. For `zinder-client` or native gRPC calls, use the native API address.

| Network | Lightwalletd | Native API |
| --- | --- | --- |
| Testnet | `https://testnet.lwd.zfnd.org` | `https://testnet.wallet.zfnd.org` |
| Mainnet | `https://lwd.zfnd.org` | `https://wallet.zfnd.org` |

To check the Testnet lightwalletd server without a wallet, run the following command.

```sh
curl -fsS https://testnet.lwd.zfnd.org/status
```

Look for `"network":"zcash-testnet"` and `"status":"ready"`. The [public endpoint guide](docs/reference/public-endpoints.md) shows how to read the latest block with a wallet RPC.

Your keys and shielded balance stay in your wallet. [What the server can see](docs/reference/wallet-privacy.md) depends on whether you use private information retrieval (PIR) or Oblivious HTTP (OHTTP).

## Run your own

[Run a personal wallet server](docs/runbooks/deploying.md#personal-node-compose) with Docker Compose to start Zebra and Zinder together, or point Zinder at a synced archive node. Check [which nodes can follow your network](docs/runbooks/upgrading-the-node.md#check-mainnet-support) before starting a sync.

The `zinder` binary and [container image](deploy/README.md) both offer three presets on RocksDB.

| If you need | Choose |
| --- | --- |
| A server for a lightwalletd wallet or SDK | `light-wallet` forwards transparent address requests to its single node. |
| A backend that tracks payments or reads a consistent chain snapshot | `wallet` adds local transparent indexes and native queries. This is the default on RocksDB. |
| Block search, network statistics, or a Cipherscan frontend | `explorer` adds explorer queries, views, and the Cipherscan adapter on RocksDB. |

[Compare the presets on PostgreSQL](docs/features.md#deployment-profiles) if you plan to run readers on several hosts. If you need full blocks and transaction bodies locally, choose `--full-blocks` before the first sync to avoid rebuilding the index later.

> [!WARNING]
> Pin an exact release. Before upgrading, check the [release notes](https://github.com/ZcashFoundation/zinder/releases) for client changes and [inspect your stores](docs/runbooks/upgrading-zinder.md) with the new binary.

## Build with Zinder

[Read the Testnet tip in Rust](docs/reference/integration-surfaces.md#quickstart) without running a node. Use `ChainIndex` for blocks and events and `WalletIndex` for transparent address queries.

- [Connect a client](docs/reference/integration-surfaces.md) using lightwalletd, gRPC-Web, the Rust client, or the [release protocol files](docs/reference/generating-bindings.md).
- [Verify shielded scans](docs/reference/verified-scans.md) against an independent checkpoint or [scan for post-quantum payments](docs/reference/post-quantum.md).
- [Track payments](docs/use-cases.md#payment-and-deposit-tracking) across restarts and chain reorganizations.
- [Test a wallet SDK](docs/runbooks/testing.md#run-darkside-in-wallet-sdk-ci) against a scripted chain with `zinder dev darkside`.
- [Explore the architecture](docs/architecture/overview.md) and [what keeps working if a node goes offline](docs/reference/indexer-comparison.md#when-the-validator-is-down).

## Contributing

Start with the [testing guide](docs/runbooks/testing.md), [development instructions](CLAUDE.md), and [release note requirements](.changes/README.md). The [scripts index](scripts/README.md) lists the build, benchmark, and release tools.
