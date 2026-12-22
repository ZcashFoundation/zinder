<a id="zinder"></a>
<h1>
  <a href="https://zinder.zfnd.org/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://zinder.zfnd.org/assets/zinder-lockup-dark.svg">
      <img src="https://zinder.zfnd.org/assets/zinder-lockup-light.svg" alt="Zinder" width="168">
    </picture>
  </a>
</h1>

Zinder is an open-source Zcash indexer that lets wallets, payment apps, and block explorers share one index. The Zcash Foundation runs public servers where you can try lightwalletd or Zinder’s native API without running a node.

[Website](https://zinder.zfnd.org/) · [Docs](https://zinder.zfnd.org/docs/) · [Compare indexers](https://zinder.zfnd.org/docs/reference/indexer-comparison.html) · [Performance](https://perf.zinder.zfnd.org/) · [Releases](https://github.com/ZcashFoundation/zinder/releases)

## Connect a wallet

If your wallet uses **lightwalletd**, paste the address for your network into its custom server field.

**Mainnet** `https://lwd.zfnd.org`<br>
**Testnet** `https://testnet.lwd.zfnd.org`

If your wallet asks for a host and port, omit `https://` and use port `443` with TLS.

You can also open [Testnet status](https://testnet.lwd.zfnd.org/status) in your browser. Check that `network` is `zcash-testnet` and `status` is `ready`.

<a id="build-with-zinder"></a>

## Build an app

Use the **native gRPC API** to check a deposit and its block against the same snapshot, even as new blocks arrive. Your app can [resume after a disconnect](https://zinder.zfnd.org/docs/use-cases.html#payment-and-deposit-tracking) and see where to rewind if a fork replaces blocks.

**Mainnet** `https://wallet.zfnd.org`<br>
**Testnet** `https://testnet.wallet.zfnd.org`

Use `ChainIndex` for blocks and events or `WalletIndex` for transparent address history. [Read the latest block with the Rust SDK](https://zinder.zfnd.org/docs/reference/integration-surfaces.html#quickstart) or [connect from a browser](https://zinder.zfnd.org/docs/reference/integration-surfaces.html#browser-clients-for-the-native-apis).

<details>
<summary>Fetch ten Testnet blocks</summary>

Install [grpcurl](https://github.com/fullstorydev/grpcurl#installation) and run the following command.

```sh
grpcurl -d '{"start_height": 1, "end_height": 10}' \
  testnet.wallet.zfnd.org:443 \
  zinder.v1.chain.ChainIndex/CompactBlocksInRange
```

You should see a snapshot header followed by blocks 1 through 10, one per message.

</details>

## Privacy and verification

With either API, your keys and shielded balance stay in your wallet. A direct connection reveals your IP address and any transparent addresses you look up.

- [Private information retrieval (PIR)](https://zinder.zfnd.org/docs/reference/wallet-privacy.html#private-lookups-with-pir) hides which address you look up. [Oblivious HTTP (OHTTP)](https://zinder.zfnd.org/docs/reference/wallet-privacy.html#sync-with-ohttp) hides your IP address from the wallet server. Both need wallet support and separate services.
- [Verify a shielded scan](https://zinder.zfnd.org/docs/reference/verified-scans.html) against a later block hash you trust independently. Check which proofs the server offers before starting.
- [Scan for post-quantum payments](https://zinder.zfnd.org/docs/reference/post-quantum.html) without sending an address to the server.

<a id="run-your-own"></a>

## Run your own server

Run Zinder alongside a [Zebra](https://github.com/ZcashFoundation/zebra) or [Zakura](https://github.com/zakura-core/zakura) archive node to control where your requests go. Explorer queries and analytics require your own server.

For a personal wallet server, [start Zebra and Zinder together with Docker Compose](https://zinder.zfnd.org/docs/runbooks/deploying.html#personal-node-compose). On Mainnet, allow at least 45 GB for Zinder in addition to the space Zebra needs.

| Setup | Storage and failover |
| --- | --- |
| [One host](https://zinder.zfnd.org/docs/runbooks/deploying.html) | Use RocksDB for production wallet indexes or full explorer analytics. The `wallet` preset can [switch to a standby node](https://zinder.zfnd.org/docs/runbooks/deploying.html#node-failover). |
| [Multiple hosts](https://zinder.zfnd.org/docs/runbooks/shared-index.html) | Share one index across regions with PostgreSQL and a private bucket. A standby writer can take over if the active writer stops. |

Before the first sync, [compare presets](https://zinder.zfnd.org/docs/features.html#deployment-profiles) and decide whether to [keep full blocks or serve wallet proofs](https://zinder.zfnd.org/docs/reference/configuration.html#retain-full-blocks). Changing either setting later requires a rebuild.

> [!WARNING]
> Pin an exact release. For a new server, [use v1.0.0-beta.0](https://zinder.zfnd.org/docs/runbooks/deploying.html#choose-a-release), not v0.44.0, which GitHub still marks as latest. Before upgrading, check the [release notes](https://github.com/ZcashFoundation/zinder/releases) for client changes and [inspect your stores](https://zinder.zfnd.org/docs/runbooks/upgrading-zinder.html) with the new binary.

## Contributing

Start with the [development instructions](CLAUDE.md), [testing guide](docs/runbooks/testing.md), and [release note requirements](.changes/README.md). To test a wallet SDK against a scripted chain, [run Darkside](docs/runbooks/testing.md#run-darkside-in-wallet-sdk-ci) with `zinder dev darkside`.

Zinder is available under the [MIT license](LICENSE).

To report a vulnerability, follow the [security policy](SECURITY.md) instead of opening an issue.
