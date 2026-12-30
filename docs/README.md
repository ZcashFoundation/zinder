<a id="zinder-documentation"></a>

# Get started with Zinder

Zinder serves wallets, payment apps, and explorers from one Zcash index. You can try it with a wallet or a Testnet request before running your own server.

<a id="start--evaluate"></a>
<a id="try-zinder"></a>
<a id="check-the-testnet-server"></a>

## Connect a wallet

[Choose a Mainnet or Testnet address](reference/public-endpoints.md#hosts) for a wallet that supports lightwalletd. Your keys stay on your device, but a direct connection reveals your IP address and the transparent addresses you look up.

[See what PIR and OHTTP can hide](reference/wallet-privacy.md) or [try a Testnet request](reference/public-endpoints.md#read-the-latest-block-on-testnet).

<a id="integrate-clients"></a>
<a id="build-an-application"></a>

## Build an app

[Fetch ten blocks on Testnet](reference/integration-surfaces.md#native-grpc-clients) or [read the tip in Rust](reference/integration-surfaces.md#quickstart) with the Foundation’s public native API. You can try both without running a node.

- **Wallets** can [verify a shielded scan](reference/verified-scans.md) or [scan for post-quantum payments](reference/post-quantum.md).
- **Payment apps** can [import deposits and keep up with new blocks](use-cases.md#payment-and-deposit-tracking).
- **Explorer developers** can [run their own server for block search and analytics](use-cases.md#block-explorers).

<a id="deploy--operate"></a>

## Run a server

[Start Zebra and Zinder together](runbooks/deploying.md#personal-node-compose) with Docker Compose, [compare turnkey and cloud options](runbooks/deploying.md#turnkey-and-cloud-deployments), or [check your existing node](runbooks/deploying.md#check-your-node) before the first sync. If you already run Go `lightwalletd`, follow [Migrate from lightwalletd](runbooks/migrating-from-lightwalletd.md). For a new RocksDB index, [choose between a full sync and a signed snapshot](runbooks/initial-sync.md#choose-a-starting-point).

To serve wallets across hosts, [share an index through PostgreSQL and a private bucket](runbooks/shared-index.md).

[Check readiness](reference/readiness.md) before connecting wallets. For an existing server, [plan an upgrade](runbooks/upgrading-zinder.md) before taking it offline.

<a id="reference"></a>
<a id="architecture-adrs--contribute"></a>
<a id="architecture-and-design-decisions"></a>
<a id="explore-further"></a>
<a id="contribute-and-maintainer-operations"></a>
<a id="keeping-the-documentation-useful"></a>

## More guides

[Explore Zinder’s features](features.md), [compare indexers](reference/indexer-comparison.md), or [follow a block through Zinder](architecture/overview.md).
