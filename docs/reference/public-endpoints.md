# Public endpoints

The Zcash Foundation runs public Zinder lightwalletd endpoints that any wallet can use. This page lists the hosts, their transports, and how clients should use them. It is for wallet and application developers. To run your own endpoint, see [Deploying Zinder](../runbooks/deploying.md).

## Hosts

Each host serves one Zcash network over HTTPS on port 443 with the `light-wallet` preset.

| Host | Network | Protocol |
| --- | --- | --- |
| `https://lwd.zfnd.org` | Mainnet | lightwalletd `CompactTxStreamer` |
| `https://testnet.lwd.zfnd.org` | Testnet | lightwalletd `CompactTxStreamer` |

Pick the network as [Choose a network](integration-surfaces.md#choose-a-network) describes. Each host reports its preset in `GET /status`; [Choose a preset](../runbooks/deploying.md#step-1-choose-a-preset) describes what each preset serves.

The Foundation does not host native `ChainIndex`, `WalletIndex`, or `ExplorerQuery` endpoints. To use `zinder-client`, run your own deployment with the `wallet` preset; for `ExplorerQuery` or Cipherscan REST, use the `explorer` preset. [Deploying Zinder](../runbooks/deploying.md) covers both.

The hosts run stateless readers on the `postgres` topology, as [Stateless readers on PostgreSQL](../runbooks/deploying.md#stateless-readers-on-postgresql) describes.

### Confirm what a host runs

Ask the host instead of relying on this page.

- `GET /status` on any host returns JSON with `version`, `git_commit`, `network`, `preset`, and the served tip heights. [Readiness](readiness.md#public-status) describes the fields.
- `GetLightdInfo` returns `version`, `gitCommit`, and `chainName`.

## Transports

Every host serves gRPC over TLS on port 443.

- **gRPC-Web** works on every host. Every host answers a browser preflight with `access-control-allow-origin: *`, so a browser application on any origin can call it. See [Browser wallets](integration-surfaces.md#browser-wallets) for client setup.
- **HTTP/3** is available on a host that advertises it with `Alt-Svc`. Other hosts use HTTP/2.

gRPC reflection is off on every host, so `grpcurl` and similar tools need local `.proto` files. [Generate bindings from a pinned release](integration-surfaces.md#generate-bindings-from-a-pinned-release) shows how to get them from the contract archive.

## Client guidance

- **Retry reads with backoff.** Per-client-IP limits at the edge answer `UNAVAILABLE`, and wallets behind one public IP address share them. When a response carries `grpc-retry-pushback-ms`, wait at least that long. See [retry pushback](error-vocabulary.md#retry-pushback).
- **Do not retry transaction submission automatically.** After a failed or interrupted `SendTransaction`, check whether the transaction reached the mempool or a block before you send it again.
- **Check the server before you depend on a method.** `GetLightdInfo` reports the chain and the lightwalletd protocol version. [Integration surfaces](integration-surfaces.md#what-every-client-must-handle) lists what every client must handle.
- **Use `GET /status` for monitoring.** The hosts do not expose `/healthz` or `/readyz`. [Readiness](readiness.md#public-status) describes the fields.
