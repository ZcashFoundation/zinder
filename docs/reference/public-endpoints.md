# Public endpoints

The Zcash Foundation runs public Zinder endpoints that any client can use. This page lists the hosts, their transports, what they do not serve, and how clients should use them. It is for wallet and application developers. To run your own endpoint, see [Deploying Zinder](../runbooks/deploying.md).

## Hosts

Each host serves one Zcash network and one service over HTTPS on port 443.

| Host | Network | Protocol |
| --- | --- | --- |
| `https://lwd.zfnd.org` | Mainnet | lightwalletd `CompactTxStreamer` |
| `https://testnet.lwd.zfnd.org` | Testnet | lightwalletd `CompactTxStreamer` |
| `https://zinder.zfnd.org` | Mainnet | Native `WalletQuery` (`zinder-client`) |
| `https://testnet.zinder.zfnd.org` | Testnet | Native `WalletQuery` (`zinder-client`) |
| `https://explorer.zinder.zfnd.org` | Mainnet | Native `ExplorerQuery`, Cipherscan-compatible REST under `/api/`, and a Cipherscan WebSocket at `/` |

Pick the network as [Choose a network](integration-surfaces.md#choose-a-network) describes. Each host reports its preset in `GET /status`; [Choose a preset](../runbooks/deploying.md#step-1-choose-a-preset) describes what each preset serves.

### Confirm what a host runs

Ask the host instead of relying on this page. What a host serves depends on its preset and view coverage.

- `GET /status` on any host returns JSON with `version`, `git_commit`, `network`, `preset`, and the served tip heights. [Readiness](readiness.md#public-status) describes the fields.
- `GetLightdInfo` on a lightwalletd host returns `version`, `gitCommit`, and `chainName`.
- `ServerInfo` on a native or Explorer host returns `service_version`, `network`, `contract_revision`, and the capability strings.

## Transports

Every host serves gRPC over TLS on port 443.

- **gRPC-Web** works on every host. Every host answers a browser preflight with `access-control-allow-origin: *`, so a browser application on any origin can call it. The Explorer host's `/api/*` REST routes send the same header. See [Browser clients for the native APIs](integration-surfaces.md#browser-clients-for-the-native-apis) and [Browser wallets](integration-surfaces.md#browser-wallets) for client setup.
- **HTTP/3** is available on a host that advertises it with `Alt-Svc`. Other hosts use HTTP/2.

## What the public hosts do not serve

Each host answers only its own service. A call to any other service on that host returns HTTP 404.

These also return HTTP 404 on every host:

- gRPC reflection, in both v1 and v1alpha.
- The `grpc.health.v1` health service.
- `/healthz`, `/readyz`, and `/metrics`.
- The lightwalletd `Ping` RPC, which a gRPC client reports as `UNIMPLEMENTED`.

Because reflection is off, `grpcurl` and other tools need local `.proto` files. [Generate bindings from a pinned release](integration-surfaces.md#generate-bindings-from-a-pinned-release) shows how to get them from the contract archive.

The Foundation does not run an Oblivious HTTP gateway or relay, or a Tor onion service. The [Oblivious HTTP](../runbooks/oblivious-http-gateway.md) and [Tor](../runbooks/tor-onion-service.md) runbooks describe setups you run yourself.

## Client guidance

- **Retry reads with backoff.** Per-client-IP limits at the edge answer `UNAVAILABLE`, and wallets behind one public IP address share them. When a response carries `grpc-retry-pushback-ms`, wait at least that long. See [retry pushback](error-vocabulary.md#retry-pushback).
- **Do not retry transaction submission automatically.** After a failed or interrupted `SendTransaction` or `BroadcastTransaction`, check whether the transaction reached the mempool or a block before you send it again.
- **Check capabilities before you depend on a method.** Call `ServerInfo` on connect, as [Integration surfaces](integration-surfaces.md#what-every-client-must-handle) describes. On the lightwalletd hosts, `GetLightdInfo` reports the chain and the lightwalletd protocol version.
- **Use `GET /status` for monitoring.** [Readiness](readiness.md#public-status) describes the fields.
