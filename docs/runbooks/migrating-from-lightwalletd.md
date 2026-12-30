# Migrate from lightwalletd to Zinder

<!-- description: Move wallets from Go lightwalletd to Zinder on the same Zebra or Zakura node with side-by-side verification, proxy rules, and a clean rollback path. -->

Use this guide to replace a Go `lightwalletd` server with Zinder while keeping your existing node running. You will sync Zinder side by side on separate ports, verify responses before moving wallet traffic, cut over your TLS endpoint (direct TLS on Zinder for a single host, or an edge proxy for scaled fleets), and keep `lightwalletd` available for rollback during a soak period.

## Choose a preset

Choose the preset and storage engine before the first sync. Changing `--full-blocks` or `ZINDER_STORAGE__LIGHT_CLIENT_PROOFS` later requires a rebuild.

| Setup | Preset and engine | When to choose it |
| --- | --- | --- |
| Drop-in replacement | `light-wallet` on RocksDB | Your wallets use `CompactTxStreamer` and your node can handle transparent address lookups. |
| Local transparent index | `wallet` (default) on RocksDB | You serve busy wallets, transparent histories, or the native `ChainIndex` and `WalletIndex` APIs without forwarding address scans to the node. |
| Multi-host fleet | `light-wallet` on PostgreSQL | You need stateless horizontal readers sharing one index through PostgreSQL and object storage ([Share an index](shared-index.md)). Keep production `WalletIndex` workloads on RocksDB while PostgreSQL `wallet` performance qualification continues ([ADR-0004 decision 7](../adrs/0004-storage-and-deployment-topologies.md#decision)). |

Review [disk and memory sizing](deploying.md#what-you-need) and [which wallets your endpoint can serve](deploying.md#which-wallets-an-endpoint-can-serve) before building the store.

## Translate lightwalletd flags to Zinder

Zinder is configured through CLI flags and `ZINDER_*` environment variables ([Configuration reference](../reference/configuration.md)). Set listener and node settings explicitly when replacing `lightwalletd` flags.

| `lightwalletd` flag | Zinder equivalent | Notes |
| --- | --- | --- |
| `--grpc-bind-addr` | `ZINDER_LIGHTWALLETD__LISTEN_ADDR` | Defaults to `127.0.0.1:9067`. In containers, use `[::]:9067` with `ZINDER_SECURITY__ALLOW_PUBLIC_BIND=true`. |
| `--http-bind-addr` | `ZINDER_OPS__LISTEN_ADDR` | Defaults to `127.0.0.1:9108` under `zinder serve`. Serves `/healthz`, `/readyz`, `/status`, and `/metrics`. |
| `--data-dir` | `--data-dir` or `ZINDER_STORAGE__DATA_DIR` | Use a fresh directory for Zinder. Do not point Zinder at a `lightwalletd` data directory. |
| `--zcash-conf-path`, RPC host/port/user/pass | `ZINDER_NODE__JSON_RPC_ADDR`, `ZINDER_NODE__AUTH__METHOD`, and auth fields | Use `basic` with `ZINDER_NODE__AUTH__USERNAME` and `ZINDER_NODE__AUTH__PASSWORD` for Zebra, or `cookie` with `ZINDER_NODE__AUTH__PATH` for Zakura. Add `ZINDER_NODE__INDEXER_GRPC_ADDR` to stream mempool updates. |
| `--tls-cert`, `--tls-key` | `ZINDER_LIGHTWALLETD__TLS__CERT_PATH`, `ZINDER_LIGHTWALLETD__TLS__KEY_PATH` | Default for single-host deployments ([Serve TLS directly](exposing-over-tls.md#serve-tls-directly)). Inline `*_PEM` variables are also supported. Use [NGINX](exposing-over-tls.md#production-proxy-setup) ([`deploy/lightwalletd.nginx.conf`](../../deploy/lightwalletd.nginx.conf)), Envoy Gateway API, or a Cloud LB (with [connection affinity](../architecture/service-operations.md#route-each-wallet-connection-to-one-reader) for multiple readers) when you need horizontal multi-reader scaling, per-IP edge rate limiting, or method filtering. |
| `--no-tls-very-insecure` | Omit TLS settings on loopback | Plaintext on a public or unspecified (`0.0.0.0` or `[::]`) address requires `ZINDER_SECURITY__ALLOW_PUBLIC_BIND=true`. Private and loopback binds work without it. |
| `--ping-very-insecure` | `ZINDER_LIGHTWALLETD__PING_VERY_INSECURE=true` | Disabled by default (`FAILED_PRECONDITION`). Enable only during load tests. |
| `--darkside-very-insecure` | `zinder dev darkside` | Isolated test subcommand, separate from `zinder serve` and `zinder index`. |
| `--log-file`, `--log-level` | `RUST_LOG` and structured stderr logs | Route container or systemd stderr to your log collector. |
| Redacted error / IP privacy settings | Enabled by default | Zinder never records client IP addresses and logs request parameters only at `debug` and `trace`. Keep your edge proxy logs to the same rule. |

## Build side by side on the same node

Keep `lightwalletd` serving wallets while Zinder builds its initial index against the same archive Zebra or Zakura node.

1. **Choose matching node authentication and preset.** For Zebra, use `deploy/profiles/mainnet/` or `deploy/profiles/testnet/` with `ZINDER_NODE__AUTH__METHOD=basic`, `ZINDER_NODE__AUTH__USERNAME=zinder`, and `ZINDER_NODE__AUTH__PASSWORD` matching Zebra’s `ZEBRA_RPC__RPC_USER` and `ZEBRA_RPC__RPC_PASSWORD_FILE` ([Connect to an existing Zebra node](deploying-on-a-vm.md#connect-to-an-existing-zebra-node)). The supplied Compose profiles default `ZINDER_DEPLOYMENT__PRESET` to `wallet`; edit `zinder.env` before the first sync if you want `light-wallet`. For Zakura, use `deploy/profiles/zakura-mainnet/` or `deploy/profiles/zakura-testnet/` and set `DEPLOY_NODE_COOKIE_VOLUME` to Zakura’s dedicated cookie volume name (never mount a node’s chain-state volume into Zinder).

   > **Warning:** If your Zebra node does not use HTTP Basic authentication yet, setting static credentials makes Zebra reject every unauthenticated RPC call with HTTP `401`, which cuts off the running Go `lightwalletd`. Before switching Zebra, set matching `rpcuser` and `rpcpassword` in `lightwalletd`’s `zcash.conf` (or pass `--rpchost`, `--rpcport`, `--rpcuser`, and `--rpcpassword`), restart Zebra and `lightwalletd` together in a brief maintenance window, and keep those credentials in place so rollback works immediately.
2. **Use distinct ports and data paths.** Go `lightwalletd` binds `9067` (gRPC) and `127.0.0.1:9068` (HTTP metrics) by default, and `deploy/docker-compose.yml` publishes `DEPLOY_EXPLORER_HOST_PORT` (`9068`) regardless of preset. During the shadow build, remap both `DEPLOY_COMPAT_HOST_PORT` (for example `19067`) and `DEPLOY_EXPLORER_HOST_PORT` (for example `19068`) in your `deploy.env`, or set `ZINDER_LIGHTWALLETD__LISTEN_ADDR` for native installs. Keep Zinder's data volume separate from `lightwalletd`.
3. **Optionally bootstrap from a verified snapshot.** To shorten the first RocksDB build, you can seed the chain index with [ADR-0024 verified snapshot bootstrap](private-backups.md#bootstrap-from-a-public-snapshot-pool) using `zinder snapshot bootstrap-from-snapshot` with `--availability-url` (or `--source`) and `--public-key`. Zinder still verifies anchors, subtree roots, and sampled historical blocks against your own node, and builds the wallet index locally if your preset needs it.
4. **Start Zinder and wait for sync.** Follow [Initial sync](initial-sync.md) until `/readyz` returns HTTP `200`. On RocksDB, do not restart the writer during the first build, because a restart discards the unfinished index.
5. **Confirm tree-state coverage (RocksDB only).** Before sending wallets to a RocksDB Zinder deployment, check that `zinder_ingest_tree_state_densification_complete` equals `1` on `/metrics` ([Tree-state coverage](deploying.md#tree-state-coverage)). In split Compose (`deploy/docker-compose.yml`), read that gauge from the writer at `http://127.0.0.1:9105/metrics` on Mainnet (or `http://127.0.0.1:19105/metrics` on Testnet); in single-process `zinder serve`, read it from `http://127.0.0.1:9108/metrics`. PostgreSQL does not run this pass.

## Run pre-cutover checks

Verify configuration, readiness, status, and gRPC parity against your running `lightwalletd` before changing proxy routing. Replace `127.0.0.1:9067` and `127.0.0.1:9108` in the host-side `curl` and `grpcurl` commands with your shadow ports if you overrode them. The reader ops port is `9108` for `zinder serve` and Mainnet Compose, `19108` for Testnet Compose, and `9107` for standalone `zinder run lightwalletd` (native systemd). For the Zebra Basic-auth profile, keep `ZINDER_NODE__AUTH__PASSWORD` exported (or pass your `/etc/zinder/deploy.env` copy).

```bash
# Validate runtime configuration inside the container (or run directly for native installs).
docker compose --env-file deploy/profiles/mainnet/deploy.env \
  -f deploy/docker-compose.yml exec zinder-serve zinder config validate --readers-only

# Check readiness and public status (use `zinder healthcheck --ready --addr 127.0.0.1:<ops-port>` for native installs).
docker compose --env-file deploy/profiles/mainnet/deploy.env \
  -f deploy/docker-compose.yml exec zinder-serve /usr/local/bin/zinder healthcheck --ready
curl -fsS http://127.0.0.1:9108/readyz
curl -fsS http://127.0.0.1:9108/status

# Compare CompactTxStreamer metadata with lightwalletd.
grpcurl -plaintext -d '{}' 127.0.0.1:9067 \
  cash.z.wallet.sdk.rpc.CompactTxStreamer/GetLightdInfo
```

Confirm that `chainName`, `consensusBranchId`, and `blockHeight` match your running `lightwalletd` and that `taddrSupport` is `true`. Then run a restore, receive, and send smoke test with each wallet release you support ([Which wallets an endpoint can serve](deploying.md#which-wallets-an-endpoint-can-serve)).

## Apply TLS and proxy cutover rules

On a single host, terminating TLS directly on Zinder is the default ([Serve TLS directly](exposing-over-tls.md#serve-tls-directly)).

When you place NGINX (`deploy/lightwalletd.nginx.conf`), Envoy Gateway API, or a Cloud LB in front of Zinder for horizontal multi-reader scaling, per-IP edge rate limiting, or method filtering, check these requirements before shifting public wallet traffic ([Exposing over TLS](exposing-over-tls.md)):

- **Per-connection HTTP/2 routing.** Route each wallet connection to one reader so multi-call comparisons do not see tips jump backwards across readers ([Service operations](../architecture/service-operations.md#route-each-wallet-connection-to-one-reader)). Separate RPCs can still observe newer tips as blocks advance. In PostgreSQL fleets, pair this with stateless `READ ONLY` readers and cache only digest-verified immutable settled segments, never mutable SQL reads ([ADR-0004 decision 6](../adrs/0004-storage-and-deployment-topologies.md#decision)).
- **HTTP/2 keepalive ping tolerance.** Configure the proxy to accept client pings every 15 seconds both while streams are open and while the connection is idle ([Allow client pings through the proxy](exposing-over-tls.md#allow-client-pings-through-the-proxy)).
- **Client-IP log redaction.** Disable access logs and suppress proxy error logs that carry client addresses. In NGINX (`deploy/lightwalletd.nginx.conf`), set `error_log /dev/null emerg;` alongside `access_log off;` (because NGINX error logs still record `client: <ip>`). Only enable `ZINDER_LIGHTWALLETD__TRUST_PROXY_CLIENT_ADDRESS=true` after confirming [listener isolation](exposing-over-tls.md#keep-wallets-apart-in-the-receive-limit) and header replacement on every route.
- **Method allowlist and readiness gating.** Forward only `GET /status` and the 20 `CompactTxStreamer` methods (blocking `Ping`), gate wallet calls on `HEAD /readyz` returning `2xx` (mapping failures to HTTP `503` without copying `HEAD` `content-length`), and keep `/readyz`, `/healthz`, `/metrics`, control ports, and gRPC reflection private.
- **Optional privacy frontends.** You can layer a [Tor onion service](tor-onion-service.md), an [Oblivious HTTP gateway](oblivious-http-gateway.md), or a [Mainnet PIR replica](private-wallet-lookup.md) beside or in front of Zinder.

## Cut over and roll back

1. **Direct TLS (single host):** stop `lightwalletd` from claiming port `443` (or remap its port), leave `ZINDER_LIGHTWALLETD__TRUST_PROXY_CLIENT_ADDRESS=false`, and configure TLS for your runtime as in [Expose port 443 and mount certificates](exposing-over-tls.md#expose-port-443-and-mount-certificates): for Docker Compose, add an override file publishing `"443:9067"` on `zinder-index` (mapping external `:443` to container port `9067`, distinct from the loopback host shadow port `DEPLOY_COMPAT_HOST_PORT`), mounting your reader PEM files read-only on `zinder-serve` (from `/etc/zinder/lightwalletd-tls`), and setting `ZINDER_LIGHTWALLETD__TLS__CERT_PATH` and `ZINDER_LIGHTWALLETD__TLS__KEY_PATH` in `zinder-serve`'s `environment:` (or in your `DEPLOY_ZINDER_ENV` file; for `deploy/personal/compose.yaml`, put all three on `zinder`); for native systemd, set `ZINDER_LIGHTWALLETD__LISTEN_ADDR=0.0.0.0:<port>` and both TLS paths in `/etc/zinder/native/zinder.env`, restart and verify the unit, and block direct external access to `<port>` while allowing connections whose original destination port was `443` (for example nftables `ct original proto-dst 443`) before redirecting `:443` (or use a `CAP_NET_BIND_SERVICE` drop-in to bind `:443` directly). **Reverse proxy or load balancer:** back up your working `lightwalletd` proxy configuration before editing it, point your proxy's gRPC upstream to Zinder's compatibility port (`9067` or your chosen shadow port) and its readiness probe to Zinder's reader ops port (`9108` for `zinder serve` and Mainnet Compose, `19108` for Testnet Compose, or `9107` for standalone `zinder run lightwalletd` under native systemd), then run your proxy config test and reload.
2. Run the external checks in [Verify from outside](exposing-over-tls.md#verify-from-outside) and watch `/readyz`, `zinder_readiness_served_epoch_age_seconds`, and error rates ([Metrics](../reference/metrics.md)).
3. For a reverse-proxy cutover, keep `lightwalletd` running during a soak window so open wallet streams drain and rollback remains immediate. In a direct-TLS cutover, releasing port `443` from `lightwalletd` closes its open `:443` connections immediately, so plan a brief reconnection window.
4. **To roll back:**
   - **Direct TLS:** remove the `:443` Compose override mapping or firewall redirect (or stop Zinder's `:443` listener) so port `443` is free, restore `lightwalletd` on port `443`, and verify `GetLightdInfo`.
   - **Reverse proxy:** if you enabled `ZINDER_LIGHTWALLETD__TRUST_PROXY_CLIENT_ADDRESS=true`, disable it first if the rollback proxy config omits header replacement. Then restore your complete pre-cutover `lightwalletd` proxy configuration (removing Zinder's `HEAD /readyz` gate and `/status` route, because Go `lightwalletd` exposes `/metrics` only and returns `404` on `/readyz`, which would turn every wallet call into `503`), validate, and reload.

   Zinder never writes to `lightwalletd`'s data directory or alters the node's chain state, so rollback does not require rebuilding either service.
5. Once the soak window passes, stop `lightwalletd` and remove its unused proxy upstream.
