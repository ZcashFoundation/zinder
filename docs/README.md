<a id="zinder-documentation"></a>

# Get started with Zinder

[Connect your wallet](reference/public-endpoints.md#hosts) to the Zcash Foundation’s public lightwalletd servers without running a node. Before looking up a payment, [check what the server can see](reference/wallet-privacy.md).

<a id="start--evaluate"></a>
<a id="try-zinder"></a>

## Check the Testnet server

```sh
curl -fsS https://testnet.lwd.zfnd.org/status
```

Check that `network` is `zcash-testnet` and `status` is `ready` before you [read the latest block](reference/public-endpoints.md#read-the-latest-block-on-testnet). If the server is still catching up, [check the cause](reference/public-endpoints.md#check-server-status).

<a id="deploy--operate"></a>

## Run a server

- [Run a wallet server](runbooks/deploying.md#personal-node-compose) alongside a synced archive Zebra node.
- [Choose what to index](runbooks/deploying.md#step-1-choose-a-preset) for a wallet, app, or explorer.
- [Set up NGINX](runbooks/exposing-over-tls.md#production-proxy-setup) to serve wallets over TLS and limit requests per client.
- [Share a PostgreSQL index across regions](runbooks/deploying.md#stateless-readers-on-postgresql) for `light-wallet` servers.

Zinder is in alpha. Pin a release and check the [upgrade instructions](runbooks/deploying-on-a-vm.md#upgrade-restart-and-roll-back) before changing versions.

<a id="integrate-clients"></a>
<a id="build-an-application"></a>

## Build an app

On RocksDB, choose `wallet` for [payment tracking](architecture/chain-events.md) or `explorer` to add [explorer queries](architecture/explorer-plane.md).

The [Rust quickstart](reference/integration-surfaces.md#quickstart) targets the native APIs in v0.41.0 and on `main`. For v0.40.1, [use the matching client](reference/integration-surfaces.md#match-your-client-to-the-server).

<a id="reference"></a>
<a id="architecture-adrs--contribute"></a>
<a id="architecture-and-design-decisions"></a>
<a id="explore-further"></a>
<a id="contribute-and-maintainer-operations"></a>
<a id="keeping-the-documentation-useful"></a>

## More guides

[Compare indexers](reference/indexer-comparison.md), [choose an API by task](use-cases.md), check [feature availability](features.md), or explore the [architecture](architecture/overview.md).
