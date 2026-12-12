# Deploying Zinder

Zinder ships as a single non-root distroless OCI image (`ghcr.io/zcashfoundation/zinder`, `USER 10001:10001`) built from [Dockerfile](Dockerfile) (`--target zinder`) and configured purely through CLI flags and `ZINDER_*` environment variables (no TOML config files are baked into the image or mounted by Compose).

## Storage upgrades

Mount the persistent data directory at `/var/lib/zinder`. Keep the wallet
and view stores in subdirectories so their active pointers and replacement
generations stay on the volume. A mount directly at a wallet or view store
is refused. See [moving an existing store](../docs/runbooks/deploying-on-a-vm.md#side-by-side-wallet-rebuild-and-cutover).

RocksDB startup never runs a conversion. If a release requires a migration
or a runtime reports `MIGRATION_REQUIRED`, stop all writers and readers,
then run `zinder migrate apply` explicitly with the target release. Follow
the [VM](../docs/runbooks/deploying-on-a-vm.md#upgrade-restart-and-roll-back)
or [single-volume](../docs/runbooks/deploying-single-volume.md#migrate-the-volume)
instructions. A fresh volume needs no migration.

For PostgreSQL, add [docker-compose.postgres.yml](docker-compose.postgres.yml)
after the base Compose file. Only this overlay runs a migration job before
the writer. Set `DEPLOY_MIGRATE_ENV` to a private file containing
`ZINDER_STORAGE__POSTGRES__MIGRATE_URL`. Keep the owner URL out of the
writer and reader environments. See [PostgreSQL deployment](../docs/runbooks/deploying.md#stateless-readers-on-postgresql).

## Presets and modes

Pass `--preset <preset>` (`light-wallet`, `wallet` default, or `explorer`) or set `ZINDER_DEPLOYMENT__PROFILE`:

| Preset | Roles started | Ports |
| --- | --- | --- |
| `light-wallet` | `ingest`, `compat-lightwalletd` | `9067` (compat), `9105`/`9108` (ops) |
| `wallet` | `ingest`, `projector`, `query`, `compat-lightwalletd` | `9067` (compat), `9102` (query), `9105`/`9108` (ops) |
| `explorer` | `wallet` roles + `materializer`, `explorer`, `compat-cipherscan` | `9067`, `9068` (explorer), `9070` (cipherscan), `9102`, `9105`/`9108` |

Single-container deployments run `zinder serve --preset <preset>` (writer + readers supervised together). Two-container Compose deployments split writer lock ownership (`zinder index`) from readers (`zinder serve --readers-only`) over one shared `data` volume. `--readers-only` skips the writer roles: `ingest`, `projector`, and, under `explorer`, `materializer`.

With `storage.engine = "postgres"`, one `zinder index` writer and any number of stateless `zinder serve --readers-only` readers share managed PostgreSQL and an S3-compatible segment store instead of a volume. That topology serves the `light-wallet` preset; [Stateless readers on PostgreSQL](../docs/runbooks/deploying.md#stateless-readers-on-postgresql) describes it.

## Personal-node Compose

[personal/compose.yaml](personal/compose.yaml) runs a bundled archive Zebra node
alongside `zinder serve` with `ZINDER_DEPLOYMENT__PROFILE=light-wallet`. It
limits Zinder to 8 GiB by default, gives Zinder one persistent volume, and
publishes wallet and ops ports on host loopback. Download
`zinder-personal-compose.yaml` from the release, or
`zinder-personal-compose-portable.yaml` for x86-64 CPUs that lack the
optimized build's features. Both manifests pin Zinder and Zebra by digest.
Follow the
[personal-node runbook](../docs/runbooks/deploying.md#personal-node-compose)
to size, start, verify, and stop the stack.

Releases also provide [native archives](../docs/adrs/0022-release-artifacts.md#decision)
for Apple Silicon, ARM64 Linux, optimized x86-64 Linux, and baseline x86-64 Linux.
Use the baseline archive for Linux CPUs without AVX2 or ADX.

## Docker Compose

1. Create the required host control tokens in `${DEPLOY_CONTROL_SECRETS_DIR:-/etc/zinder/control-secrets}` (`ingest.token` and `checkpoint.token`).
2. Start the stack with the `deploy.env` file for your network and upstream node (which selects its matching `zinder.env` runtime file via `DEPLOY_ZINDER_ENV`):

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

## Oblivious HTTP gateway backend

[profiles/ohttp-gateway.env](profiles/ohttp-gateway.env) holds the settings for a lightwalletd-compatible listener behind an Oblivious HTTP gateway such as `zodl-ohttp`. Add them to your runtime env file and follow [Serve wallets behind an Oblivious HTTP gateway](../docs/runbooks/oblivious-http-gateway.md), which links the [configuration reference](../docs/reference/configuration.md#wallet-block-range-admission).

## Kubernetes

Create the `zinder-node-cookie` `Secret` before you apply [kubernetes/statefulset.yaml](kubernetes/statefulset.yaml) ([Deploy on Kubernetes](../docs/runbooks/deploying-single-volume.md#deploy-on-kubernetes-statefulset)). The manifest includes a `zinder-config` `ConfigMap` (`ZINDER_DEPLOYMENT__PROFILE=wallet`) and runs `zinder serve` in a single non-root `StatefulSet` (`UID 10001`, `fsGroup: 10001`, read-only root filesystem, ReadWriteOnce PVC at `/var/lib/zinder`, `startupProbe` and `livenessProbe` on `/healthz`, `readinessProbe` on `/readyz`).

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

## TLS reverse proxy

A public Zinder endpoint terminates TLS, enforces per-client request/stream limits, restricts routes to explicit service methods plus `GET /status`, and checks internal `/readyz` at an edge proxy such as NGINX (`nginx:stable-alpine`). See [compat-lightwalletd.Caddyfile](compat-lightwalletd.Caddyfile) and [Exposing over TLS](../docs/runbooks/exposing-over-tls.md) for the legacy Caddy loopback reference template.

Zinder can also terminate TLS itself; see [Public gRPC TLS](../docs/reference/configuration.md#public-grpc-tls). Responses are uncompressed unless you opt in; see [Response compression](../docs/reference/configuration.md#response-compression).

## Benchmark, Cloudflare, and test harnesses

Maintainer-only storage benchmarks, RocksDB lifecycle tests, live test topologies, and local observability stacks live under [bench/](bench/). See [storage-benchmark.md](storage-benchmark.md) and [rocksdb-storage-lifecycle.md](rocksdb-storage-lifecycle.md). A stateless Cloudflare Durable Object Container template for PostgreSQL + R2 `light-wallet` serving lives under [cloudflare/](cloudflare/README.md); [Stateless readers on PostgreSQL](../docs/runbooks/deploying.md#stateless-readers-on-postgresql) describes the topology.
