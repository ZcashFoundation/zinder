<a id="public-endpoints"></a>

# Connect a wallet

<!-- description: Connect a wallet to the Zcash Foundation’s Mainnet or Testnet server. Get the server address and check that it’s ready to sync. -->

If your wallet lets you choose a lightwalletd server, you can connect to the Zcash Foundation’s public Zinder servers without running a node.

<a id="hosts"></a>

<a id="choose-your-network"></a>

## Wallet server addresses

Paste the address for your network into your wallet’s custom server field.

**Mainnet**

<pre data-copy-label="Copy Mainnet address"><code class="language-text">https://lwd.zfnd.org</code></pre>

**Testnet**

<pre data-copy-label="Copy Testnet address"><code class="language-text">https://testnet.lwd.zfnd.org</code></pre>

If your wallet asks for a host and port, omit `https://`, use port `443`, and enable TLS. After connecting, check that your wallet shows the intended network and that its sync height is advancing or already current.

<a id="native-hosts"></a>

### Native API (`ChainIndex` and `WalletIndex`)

Apps and backends that use `zinder-client` or the native gRPC API can connect directly to the Foundation’s public native endpoints on port `443` with TLS.

**Mainnet**

<pre data-copy-label="Copy Mainnet native address"><code class="language-text">https://wallet.zfnd.org</code></pre>

**Testnet**

<pre data-copy-label="Copy Testnet native address"><code class="language-text">https://testnet.wallet.zfnd.org</code></pre>

Your keys stay in your wallet. When you connect directly, the server sees your IP address and any transparent addresses you look up. [See what PIR and OHTTP can hide](wallet-privacy.md).

<a id="confirm-what-a-host-runs"></a>

## Check server status

Open [Testnet status](https://testnet.lwd.zfnd.org/status) in your browser or run this command.

```sh
curl -fsS https://testnet.lwd.zfnd.org/status
```

Check the JSON response for `network` set to `zcash-testnet` and `status` set to `ready`. The server returns HTTP 200 even while it catches up. If `status` is `not_ready`, check the `cause` field before retrying.

[Mainnet status](https://lwd.zfnd.org/status) reports `zcash-mainnet`. See [status fields](readiness.md#public-status) to check the version and block height.

## Read the latest block on Testnet

Install [grpcurl](https://github.com/fullstorydev/grpcurl#installation) and run this command from the root of a [Zinder checkout](https://github.com/ZcashFoundation/zinder). The command supplies the protocol files because the public servers disable gRPC reflection.

```sh
grpcurl -import-path crates/zinder-proto/proto/compat/lightwalletd \
  -proto service.proto -d '{}' testnet.lwd.zfnd.org:443 \
  cash.z.wallet.sdk.rpc.CompactTxStreamer/GetLatestBlock
```

The reply contains a block `height` and `hash`. The height may have advanced since your status check. To verify the network over gRPC, replace `GetLatestBlock` with `GetLightdInfo` and look for `chainName` set to `test`.

If `grpcurl` cannot find `service.proto`, check your working directory. You can also use the [protocol archive from a release](generating-bindings.md) and set `-import-path proto/compat/lightwalletd` from its extracted root.

On the native Testnet endpoint, gRPC reflection is enabled, so you can call `ServerInfo` without local protocol files.

```sh
grpcurl -d '{}' testnet.wallet.zfnd.org:443 \
  zinder.v1.chain.ChainIndex/ServerInfo
```

Look for `network` set to `zcash-testnet` and `serviceName` set to `query`.

<a id="transports"></a>

## Supported connections

Both `lwd.zfnd.org` and `testnet.lwd.zfnd.org` serve `CompactTxStreamer` over gRPC and [gRPC-Web](integration-surfaces.md#browser-wallets). Both `wallet.zfnd.org` and `testnet.wallet.zfnd.org` serve `ChainIndex` and `WalletIndex` over gRPC and [gRPC-Web](integration-surfaces.md#browser-clients-for-the-native-apis). All four hosts allow cross-origin gRPC-Web requests from any browser origin. Use HTTP/2 unless the host advertises HTTP/3 with `Alt-Svc`.

For an explorer, [run your own server](integration-surfaces.md#choose-a-protocol).

For [post-quantum payments](post-quantum.md), check `pqCompactSupport` before scanning blocks. Check `pqTransparentSupport` separately before sharing an address.

## Client guidance

- **Retry reads with backoff.** Wallets that share a public IP address also share rate limits. After `UNAVAILABLE`, increase the delay between attempts and [respect any minimum delay](error-vocabulary.md#retry-pushback) in `grpc-retry-pushback-ms`.
- **Check a transaction before resending it.** If `SendTransaction` fails or the connection closes, check the mempool and the chain before sending it again. A lost reply does not tell you whether the transaction went through.
- **Check what the server supports.** `GetLightdInfo` reports the chain and the lightwalletd protocol version. See [what every client must handle](integration-surfaces.md#what-every-client-must-handle).
