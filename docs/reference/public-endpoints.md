<a id="public-endpoints"></a>

<a id="connect-a-wallet"></a>

# Connect a wallet or app

<!-- description: Choose the Zcash Foundation’s public lightwalletd or native Zinder API on Mainnet or Testnet and check the connection. -->

The Zcash Foundation runs two public APIs on Mainnet and Testnet. Use the [lightwalletd address](#hosts) for a wallet’s custom server setting. If you’re building an app with `zinder-client` or calling `ChainIndex` or `WalletIndex`, use the [native address](#native-hosts) instead.

With either API, your keys stay on your device. A direct connection reveals your IP address and any transparent addresses you request. [See what PIR and OHTTP can hide](wallet-privacy.md).

<a id="hosts"></a>

<a id="choose-your-network"></a>

<a id="wallet-server-addresses"></a>

## Lightwalletd addresses

Paste the address for your network into your wallet’s custom server field.

**Mainnet**

<pre data-copy-label="Copy Mainnet address"><code class="language-text">https://lwd.zfnd.org</code></pre>

**Testnet**

<pre data-copy-label="Copy Testnet address"><code class="language-text">https://testnet.lwd.zfnd.org</code></pre>

If your wallet asks for a host and port, omit `https://`, use port `443`, and enable TLS. After connecting, check that your wallet shows the intended network and that its sync height is advancing or already current.

<a id="native-hosts"></a>

<a id="native-api-chainindex-and-walletindex"></a>

## Native API addresses

Connect over TLS on port `443`. Use `ChainIndex` for blocks and events or `WalletIndex` for transparent address history. [Try a native request on Testnet](#check-the-native-api).

**Mainnet**

<pre data-copy-label="Copy Mainnet native address"><code class="language-text">https://wallet.zfnd.org</code></pre>

**Testnet**

<pre data-copy-label="Copy Testnet native address"><code class="language-text">https://testnet.wallet.zfnd.org</code></pre>

To read all four server addresses from a program, use the [server list](https://zinder.zfnd.org/api/v1/servers.json). The [OpenAPI file](https://zinder.zfnd.org/openapi.json) describes the list and the status response. To read chain data, use gRPC or gRPC-Web.

<a id="confirm-what-a-host-runs"></a>

<a id="check-server-status"></a>

## Check lightwalletd status

Open [Testnet status](https://testnet.lwd.zfnd.org/status) in your browser or run this command.

```sh
curl -fsS https://testnet.lwd.zfnd.org/status
```

Check the JSON response for `network` set to `zcash-testnet` and `status` set to `ready`. The server returns HTTP 200 even while it catches up. If `status` is `not_ready`, check the `cause` field before retrying.

[Mainnet status](https://lwd.zfnd.org/status) reports `zcash-mainnet`. See [status fields](readiness.md#public-status) to check the version and block height.

### Read the latest block on Testnet

Install [grpcurl](https://github.com/fullstorydev/grpcurl#installation) and run this command from the root of a [Zinder checkout](https://github.com/ZcashFoundation/zinder). The command supplies the protocol files because the public lightwalletd servers disable gRPC reflection.

```sh
grpcurl -import-path crates/zinder-proto/proto/compat/lightwalletd \
  -proto service.proto -d '{}' testnet.lwd.zfnd.org:443 \
  cash.z.wallet.sdk.rpc.CompactTxStreamer/GetLatestBlock
```

The reply contains a block `height` and `hash`. The height may have advanced since your status check. To verify the network over gRPC, replace `GetLatestBlock` with `GetLightdInfo` and look for `chainName` set to `test`.

If `grpcurl` cannot find `service.proto`, check your working directory. You can also use the [protocol archive from a release](generating-bindings.md) and set `-import-path proto/compat/lightwalletd` from its extracted root.

## Check the native API

The native servers support gRPC reflection, so tools such as [grpcurl](https://github.com/fullstorydev/grpcurl#installation) can discover the API without local protocol files. An older tool may say that reflection is unimplemented. If yours does, give it the [protocol files](generating-bindings.md).

```sh
grpcurl -d '{}' testnet.wallet.zfnd.org:443 \
  zinder.v1.chain.ChainIndex/ServerInfo
```

In `info.common`, look for `network` set to `zcash-testnet` and `serviceName` set to `query`. Check `capabilities` before relying on an optional feature. For example, `chain.events.resume_point_v1` lets an app [import deposits without missing new blocks](../architecture/chain-events.md#start-from-a-snapshot).

### Check the server’s release

The same reply names the Zinder release in `serviceVersion`. Print it alone with `jq`.

```sh
grpcurl -d '{}' testnet.wallet.zfnd.org:443 \
  zinder.v1.chain.ChainIndex/ServerInfo | jq -r '.info.common.serviceVersion'
```

Add a `v` in front to get the release tag for [generating bindings](generating-bindings.md).

Next, [read the last ten blocks](integration-surfaces.md#read-the-last-ten-blocks) or [look up a transparent address](integration-surfaces.md#look-up-a-transparent-address). To write a client, start with [Rust](integration-surfaces.md#quickstart) or [Python](generating-bindings.md#read-blocks-in-python).

<a id="transports"></a>

## Supported connections

All four hosts accept gRPC and gRPC-Web over HTTPS on port `443`. Browser apps can connect from any origin. See [lightwalletd in the browser](integration-surfaces.md#browser-wallets) or [native gRPC-Web clients](integration-surfaces.md#browser-clients-for-the-native-apis). Use HTTP/2 unless the host advertises HTTP/3 with `Alt-Svc`.

For explorer queries, analytics, or Cipherscan, [run your own server](integration-surfaces.md#explorer-and-analytics-backends).

## Client guidance

- **Retry reads with backoff.** Wallets that share a public IP address also share rate limits. After `UNAVAILABLE`, increase the delay between attempts and [respect any minimum delay](error-vocabulary.md#retry-pushback) in `grpc-retry-pushback-ms`.
- **Check a transaction before resending it.** If `SendTransaction` fails or the connection closes, check the mempool and the chain before sending it again. A lost reply does not tell you whether the transaction went through.
- **Check the lightwalletd server before sending an address.** For [post-quantum payments](post-quantum.md), `GetLightdInfo` reports support for compact scans (`pqCompactSupport`) and address lookups (`pqTransparentSupport`) separately. See [what every client must handle](integration-surfaces.md#what-every-client-must-handle).
