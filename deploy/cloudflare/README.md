# Cloudflare Containers Stateless Lightwalletd

Deploys `zinder run lightwalletd` (`light-wallet` preset) inside a
Cloudflare Durable Object Container backed by shared PostgreSQL (`PgBouncer`
transaction pool, `ssl_mode = verify-full`), external S3/R2 settled `.zseg`
segments, and an upstream HTTPS NGINX reverse proxy to Zebra JSON-RPC.

> [!NOTE]
> This template runs `light-wallet` readers on the `postgres` topology
> ([ADR-0004](../../docs/adrs/0004-storage-and-deployment-topologies.md)). The
> Zcash Foundation runs its public endpoints on Google Cloud Run instead, as
> [Stateless readers on PostgreSQL](../../docs/runbooks/deploying.md#stateless-readers-on-postgresql)
> describes, so Foundation production does not exercise this template.

## Transport and Gateway Contract

Cloudflare Durable Object Container HTTP ingress (`getTcpPort(port).fetch(...)`)
forwards HTTP/1.1 requests cleanly, so `zinder-compat-lightwalletd` is exposed
with `ZINDER_LIGHTWALLETD__GRPC_WEB=true`, `ZINDER_LIGHTWALLETD__CORS_ORIGINS=*`, and
`ZINDER_LIGHTWALLETD__TRUST_CLIENT_ADDRESS_HEADER=true`, matching the
[public endpoint](../../docs/reference/public-endpoints.md) contract:

- **Public status route (`GET`/`HEAD /status`)** -> container TCP `9108` (`[ops]`).
  Internal `/healthz`, `/readyz`, and `/metrics` routes remain private (`404` on
  public ingress).
- **Explicit method allowlist (`OPTIONS` and `POST`)** -> checked first against
  internal `HEAD http://container/readyz` (`:9108`), then forwarded to container
  TCP `9067` (`[lightwalletd]`, gRPC-Web) with spoofed proxy headers stripped and
  `X-Zinder-Client-Address` set from `CF-Connecting-IP`:
  - `/grpc.health.v1.Health/Check`
  - `/cash.z.wallet.sdk.rpc.CompactTxStreamer/{GetLatestBlock,GetBlock,GetBlockNullifiers,GetBlockRange,GetBlockRangeNullifiers,GetTransaction,SendTransaction,GetTaddressTxids,GetTaddressTransactions,GetTaddressBalance,GetTaddressBalanceStream,GetMempoolTx,GetMempoolStream,GetTreeState,GetLatestTreeState,GetSubtreeRoots,GetAddressUtxos,GetAddressUtxosStream,GetLightdInfo,GetStandardFee}`
- **Unready or unlisted routes:** Unready containers return `503` for `OPTIONS`
  and trailers-only gRPC `UNAVAILABLE` (`grpc-status: 14`, plus
  `grpc-retry-pushback-ms: 250` on `Get*` read RPCs); `Ping`, `Health/Watch`,
  gRPC reflection, and unknown routes return `404`.
- **Upstream node RPC reverse proxy:** Use [nginx-zebra-rpc.conf](nginx-zebra-rpc.conf)
  (`docker.io/library/nginx:stable-alpine@sha256:caf4e1e032a20f9c3c5e28fc7f25ffd768ad8677b4975c54193075997b3a97e3`)
  to terminate TLS and HTTP Basic Auth in front of loopback Zebra JSON-RPC
  (`POST /` only).

Non-secret configuration lives under `vars` in [wrangler.jsonc](wrangler.jsonc).
`CONTAINER_LOCATION_HINT` (`enam` by default) and `CONTAINER_INSTANCE_NAME`
control Durable Object placement and rotation at the Worker layer without being
injected into `zinder run lightwalletd`. `env.mainnet` (`enam`),
`env.mainnet_eu` (`weur`), and `env.mainnet_apac` (`apac-se`) deploy regional
Mainnet Workers against regional PostgreSQL read replicas.
All credentials and private endpoints are injected at runtime via `wrangler secret put`:

- `ZINDER_STORAGE__POSTGRES__READ_URL` (`postgres://zinder_reader:...@host:6432/zinder_testnet`)
- `ZINDER_STORAGE__POSTGRES__SSL_ROOT_CERT_PEM` (Root CA PEM for `ssl_mode = verify-full`)
- `ZINDER_STORAGE__SEGMENT_STORE__ENDPOINT` (`https://<ACCOUNT_ID>.r2.cloudflarestorage.com`)
- `ZINDER_STORAGE__SEGMENT_STORE__ACCESS_KEY_ID`
- `ZINDER_STORAGE__SEGMENT_STORE__SECRET_ACCESS_KEY`
- `ZINDER_NODE__JSON_RPC_ADDR` (HTTPS NGINX proxy to upstream Zebra JSON-RPC)
- `ZINDER_NODE__AUTH__PASSWORD`

## Usage

```bash
cd deploy/cloudflare
bun install
bun x tsc --noEmit
bun x wrangler deploy --dry-run
bun x wrangler deploy --env mainnet --dry-run
bun x wrangler deploy --env mainnet_eu --dry-run
bun x wrangler deploy --env mainnet_apac --dry-run
```

Upload Worker secrets from files (without placing secret values in command-line arguments) and deploy:

```bash
cd deploy/cloudflare
bun x wrangler secret put ZINDER_STORAGE__POSTGRES__READ_URL < ../../.tmp/cf-secrets/pg_read_url
bun x wrangler secret put ZINDER_STORAGE__POSTGRES__SSL_ROOT_CERT_PEM < ../../.tmp/cf-secrets/pg_ca.crt
bun x wrangler secret put ZINDER_STORAGE__SEGMENT_STORE__ENDPOINT < ../../.tmp/cf-secrets/r2_endpoint
bun x wrangler secret put ZINDER_STORAGE__SEGMENT_STORE__ACCESS_KEY_ID < ../../.tmp/cf-secrets/r2_access_key_id
bun x wrangler secret put ZINDER_STORAGE__SEGMENT_STORE__SECRET_ACCESS_KEY < ../../.tmp/cf-secrets/r2_secret_access_key
bun x wrangler secret put ZINDER_NODE__JSON_RPC_ADDR < ../../.tmp/cf-secrets/zebra_json_rpc_addr
bun x wrangler secret put ZINDER_NODE__AUTH__PASSWORD < ../../.tmp/cf-secrets/zebra_rpc_pw
bun x wrangler deploy
```
