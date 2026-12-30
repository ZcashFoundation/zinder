# Deploying Zinder

Zinder ships as a single non-root distroless OCI image (`ghcr.io/zcashfoundation/zinder`, `USER 10001:10001`) built from [Dockerfile](Dockerfile) (`--target zinder`) and configured purely through CLI flags and `ZINDER_*` environment variables (no TOML config files are baked into the image or mounted by Compose).

See [Turnkey and cloud deployments](../docs/runbooks/deploying.md#turnkey-and-cloud-deployments) for Helm, [OpenTofu stacks](tofu/README.md) (`gcp-vm` and `gke-autopilot`), and regional cloud fleet options, or [Migrate from lightwalletd](../docs/runbooks/migrating-from-lightwalletd.md) when replacing an existing Go `lightwalletd` server.

## Presets and modes

Pass `--preset` or set `ZINDER_DEPLOYMENT__PRESET`. The following table shows the roles and Mainnet ports for a RocksDB deployment.

| Preset | Roles started | Ports |
| --- | --- | --- |
| `light-wallet` | `ingest` and `lightwalletd` | `9067` (lightwalletd), `9105`/`9108` (ops) |
| `wallet` (default) | `ingest`, `wallet-projector`, `query`, `lightwalletd` | `9067` (lightwalletd), `9102` (query), `9105`/`9108` (ops) |
| `explorer` | `wallet` roles + `explorer-materializer`, `explorer-query`, `cipherscan` | `9067`, `9068` (explorer-query), `9070` (cipherscan), `9102`, `9105`/`9108` |

Single-container deployments run `zinder serve --preset <preset>` (writer + readers supervised together). Two-container Compose deployments split writer lock ownership (`zinder index`) from readers (`zinder serve --readers-only`) over one shared `data` volume. `--readers-only` skips the writer roles: `ingest`, `wallet-projector`, and, under `explorer`, `explorer-materializer`.

With `storage.engine = "postgres"`, writers and readers share PostgreSQL and an S3-compatible bucket. Both `light-wallet` and `wallet` serve lightwalletd and `ChainIndex`. The `wallet` preset adds `WalletIndex`. The `explorer` preset serves a subset of explorer queries.

For production workloads that need the wallet index, [use RocksDB](../docs/features.md#deployment-profiles) while [PostgreSQL performance testing](../docs/runbooks/shared-index.md#choose-a-preset) continues.

## Personal-node Compose

[Start Zebra and Zinder together](../docs/runbooks/deploying.md#personal-node-compose) with [personal/compose.yaml](personal/compose.yaml). It runs an archive Zebra node with HTTP Basic authentication and its indexer gRPC listener enabled (`0.0.0.0:8155` by default), runs the `light-wallet` preset, limits Zinder to 8 GiB by default, sets `nofile` to `65536` on both services, and publishes both Zinder ports on loopback.

Generate a password once and export it as `ZINDER_NODE__AUTH__PASSWORD` before running Compose. Zebra reads the password from a Compose secret. Keep it for subsequent starts.

Before you start, check that the [Zebra image supports your network](../docs/runbooks/upgrading-the-node.md#check-mainnet-support). Use the Compose file and Zinder image from the same revision.

Releases also provide [native archives](../docs/adrs/0022-release-artifacts.md#decision)
for Apple Silicon, ARM64 Linux, optimized x86-64 Linux, and baseline x86-64 Linux.
Use the baseline archive for Linux CPUs without AVX2 or ADX.

## Docker Compose

1. Control tokens (`ingest.token` and `checkpoint.token`) are created automatically by `state-init` in two separate named Docker volumes (`control-ingest` and `control-checkpoint`) so `zinder-serve` never sees `checkpoint.token`. Set `DEPLOY_CONTROL_SECRETS_DIR` only if you want to bind-mount host-managed token files.
2. For Zebra Mainnet and Testnet, [set up HTTP Basic authentication](../docs/runbooks/deploying-on-a-vm.md#connect-to-an-existing-zebra-node) and export `ZINDER_NODE__AUTH__PASSWORD` from your secret manager with `deploy/profiles/mainnet/deploy.env` or `deploy/profiles/testnet/deploy.env`. Both services use the username `zinder`. The [Zakura profiles](../docs/runbooks/deploying-on-a-vm.md#attach-a-zakura-node) use a shared cookie volume.
3. Start the stack with the `deploy.env` file for your node and network. Use `config -q` to validate without printing credentials.

```bash
docker compose --env-file deploy/profiles/mainnet/deploy.env -f deploy/docker-compose.yml up -d
```

Optional profiles:

- Observability (`zinder-prometheus` and `zinder-grafana`): add `--profile observability`. Compose mounts [observability/prometheus.yml](observability/prometheus.yml) and provisions the Grafana dashboard [zinder-overview.json](../observability/grafana/dashboards/zinder-overview.json) as the home dashboard.

Compose loads the env file that `DEPLOY_INDEX_ENV` names into `zinder-index` only, for writer-only settings. It defaults to the empty [profiles/empty-index.env](profiles/empty-index.env).

To check the configuration of `zinder-serve`, run `zinder config print --readers-only` or `zinder config validate --readers-only` in that container. For the `zinder-index` writer, run `zinder index --print-config`. See [Inspect a runtime container](../docs/runbooks/deploying-on-a-vm.md#inspect-a-runtime-container).

Stop or restart the stack with the same `--env-file` and `-f` arguments. Check readiness via `curl -sf http://127.0.0.1:9108/readyz` (or `:19108` on testnet, `:29108` on regtest).

## Tor onion service

The [Tor overlay](docker-compose.tor.yml) adds a Tor v3 sidecar on the shared Zinder loopback. Follow [Serve wallets over Tor](../docs/runbooks/tor-onion-service.md) to configure access and verify the wallet endpoints, including [wallet connection patterns over Tor](../docs/runbooks/tor-onion-service.md#wallet-connection-patterns-over-tor).

## Private wallet queries

The [Mainnet PIR replica](pir/README.md) serves private queries from published data in a separate Compose project. To use an existing service, [check its coverage against Zinder](../docs/runbooks/private-wallet-lookup.md).

## Oblivious HTTP gateway backend

[profiles/ohttp-gateway.env](profiles/ohttp-gateway.env) holds the settings for a lightwalletd-compatible listener behind an Oblivious HTTP gateway such as `zodl-ohttp`. Add them to your runtime env file and follow [Serve wallets behind an Oblivious HTTP gateway](../docs/runbooks/oblivious-http-gateway.md), which links the [configuration reference](../docs/reference/configuration.md#wallet-block-range-admission).

## Kubernetes

[Configure Basic authentication on Zebra](../docs/runbooks/deploying-single-volume.md#connect-to-zebra) and create the `zinder-node-rpc` Secret with matching `username` and `password` keys. Follow [Deploy on Kubernetes](../docs/runbooks/deploying-single-volume.md#kubernetes-statefulset) to run [one RocksDB pod](kubernetes/statefulset.yaml) with a persistent volume at `/var/lib/zinder`.

For PostgreSQL, [run the schema owner Job and grant access](../docs/runbooks/shared-index.md#initialize-postgresql-as-the-schema-owner) before starting the writer and readers. Only [the Job](kubernetes/postgres-migrate-job.yaml) needs the `zinder-postgres-owner` Secret.

## Systemd

The GNU/Linux archives include the [native units and loopback environment
file](systemd/native/). On a host with systemd 254 or later, install them with
the archive's `bin/zinder` to run the wallet services directly on the host,
with optional Explorer and Cipherscan services. Follow the
[native systemd runbook](../docs/runbooks/deploying-on-a-vm.md#run-the-release-binary-without-docker).

[systemd/zinder.service](systemd/zinder.service) wraps the Compose topology on
Linux hosts using `/etc/zinder/deploy.env`. Set
`DEPLOY_ZINDER_ENV=/etc/zinder/zinder.env` for the shared runtime settings and
optionally `DEPLOY_INDEX_ENV=/etc/zinder/index.env` for writer-only settings.
Add `COMPOSE_PROFILES=observability` to `/etc/zinder/deploy.env` to include
Prometheus and Grafana.

## TLS and reverse proxy

For single-host deployments, terminating TLS directly on Zinder is the default;
see [Serve TLS directly](../docs/runbooks/exposing-over-tls.md#serve-tls-directly)
and [Public gRPC TLS](../docs/reference/configuration.md#public-grpc-tls).

Use the [single-reader NGINX configuration](lightwalletd.nginx.conf) for one
fixed upstream when you need per-IP call and stream limits, a 20-method
allowlist, and `HEAD /readyz` gating out of the box (exposing only listed
wallet methods and `GET /status`). Use a multi-reader NGINX fleet, Envoy
Gateway API, or a Cloud LB with
[connection affinity](../docs/architecture/service-operations.md#route-each-wallet-connection-to-one-reader)
for horizontal multi-reader scaling. Follow
[Exposing over TLS](../docs/runbooks/exposing-over-tls.md#production-proxy-setup)
before enabling trust in forwarded client addresses. Responses are uncompressed
unless you opt in; see [Response compression](../docs/reference/configuration.md#response-compression).

## Benchmark, Cloudflare, and test harnesses

Maintainer-only storage benchmarks, RocksDB lifecycle tests, live test topologies, and local observability stacks live under [bench/](bench/). See [storage-benchmark.md](storage-benchmark.md) and [rocksdb-storage-lifecycle.md](rocksdb-storage-lifecycle.md). A stateless Cloudflare Durable Object Container template for PostgreSQL + R2 `light-wallet` serving lives under [cloudflare/](cloudflare/README.md); [Stateless readers on PostgreSQL](../docs/runbooks/deploying.md#stateless-readers-on-postgresql) describes the topology.
