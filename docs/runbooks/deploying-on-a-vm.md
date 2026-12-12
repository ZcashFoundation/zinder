# Deploying on a VM

Deploy Zinder on a Linux VM with Docker Compose or [native systemd services](#run-the-release-binary-without-docker).
Read [Deploying Zinder](deploying.md) first for presets, host sizing, and ports.

## Before you start

- A Linux VM with Docker Engine and the Docker Compose v2 plugin, sized per [Size your host](deploying.md#what-you-need).
- An archive Zebra 7.3.0 or Zakura 1.9.1 node on the same Docker host, running as UID 10001 (image default) so Zinder containers can read its mode-0600 RPC `.cookie` volume. Do not override `user:` on the node or Zinder containers ([Runtime image](../architecture/service-operations.md#runtime-image)).
- A reverse proxy for TLS termination, client limits, and authentication ([Exposing over TLS](exposing-over-tls.md)).

## Install

### 1. Get Zinder at a release tag

```bash
sudo git clone https://github.com/ZcashFoundation/zinder.git /opt/zinder
sudo git -C /opt/zinder checkout vX.Y.Z
```

See [Releasing](releasing.md) to verify the signed release image and binary archive.

### 2. Prepare host control tokens

`deploy/docker-compose.yml` requires host control tokens in `${DEPLOY_CONTROL_SECRETS_DIR:-/etc/zinder/control-secrets}` (`ingest.token` and `checkpoint.token`). Initialize both before starting Compose:

```bash
sudo install -d -o root -g 10001 -m 0750 /etc/zinder/control-secrets
head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n' | sudo install -o root -g 10001 -m 0440 /dev/stdin /etc/zinder/control-secrets/ingest.token
head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n' | sudo install -o root -g 10001 -m 0440 /dev/stdin /etc/zinder/control-secrets/checkpoint.token
```

### 3. Write the environment files

Copy the `deploy.env` (host/Compose orchestration) and `zinder.env` (Zinder runtime configuration) pair matching your node and network to `/etc/zinder/`:

| Node | Mainnet | Testnet | Regtest |
| --- | --- | --- | --- |
| Zebra through Z3 | `deploy/profiles/mainnet/` | `deploy/profiles/testnet/` | `deploy/profiles/regtest/` |
| Zakura | `deploy/profiles/zakura-mainnet/` | `deploy/profiles/zakura-testnet/` | not provided |

```bash
sudo install -d -o root -g root -m 0755 /etc/zinder
sudo cp /opt/zinder/deploy/profiles/mainnet/deploy.env /etc/zinder/deploy.env
sudo cp /opt/zinder/deploy/profiles/mainnet/zinder.env /etc/zinder/zinder.env
sudo sed -i 's|^DEPLOY_ZINDER_ENV=.*|DEPLOY_ZINDER_ENV=/etc/zinder/zinder.env|' /etc/zinder/deploy.env
echo 'DEPLOY_VERSION=vX.Y.Z' | sudo tee -a /etc/zinder/deploy.env >/dev/null
```

Check these core variables in `/etc/zinder/deploy.env`:

| Variable | Meaning |
| --- | --- |
| `DEPLOY_NETWORK` | `mainnet`, `testnet`, or `regtest` (names the Compose project and volumes). |
| `DEPLOY_ZINDER_ENV` | Path to the shared runtime `zinder.env` loaded into both `zinder-index` and `zinder-serve`. |
| `DEPLOY_INDEX_ENV` | Optional path to a writer-only env file loaded only into `zinder-index` (for `ZINDER_NODE__INDEXER_TLS__*`, `ZINDER_NODE_FALLBACKS__*__INDEXER_TLS__*`, or `ZINDER_INGEST__SOURCE`). |
| `COMPOSE_PROFILES` | Optional Compose profiles (set `observability` for Prometheus + Grafana). |
| `DEPLOY_NODE_NETWORK` | Node's external Docker network. |
| `DEPLOY_NODE_COOKIE_VOLUME` | Node's external `.cookie` volume. |

Check these core variables in `/etc/zinder/zinder.env` (never put `DEPLOY_*` variables or empty `ZINDER_*=` placeholders in `zinder.env`, and never put writer-only `ZINDER_NODE__INDEXER_TLS__*` or `ZINDER_INGEST__SOURCE` keys in shared `zinder.env`):

| Variable | Meaning |
| --- | --- |
| `ZINDER_DEPLOYMENT__PROFILE` | Deployment profile: `light-wallet`, `wallet` (default), or `explorer`. |
| `ZINDER_NETWORK__NAME` | `zcash-mainnet`, `zcash-testnet`, or `zcash-regtest`. |
| `ZINDER_NODE__JSON_RPC_ADDR` | Node's JSON-RPC URL on that network. |
| `ZINDER_NODE__INDEXER_GRPC_ADDR` | Optional node indexer gRPC URL (omit or set `none` to poll mempool over JSON-RPC; empty `ZINDER_NODE__INDEXER_GRPC_ADDR=` is rejected). |

- **Profiles and raw-blob retention:** `deploy/profiles/*/zinder.env` sets `ZINDER_DEPLOYMENT__PROFILE=wallet` (`raw_blob_policy = "none"`), and `deploy/docker-compose.yml` passes `ZINDER_*` settings via `env_file:`. Set `ZINDER_DEPLOYMENT__PROFILE=light-wallet` for minimal shielded-only serving, `ZINDER_DEPLOYMENT__PROFILE=explorer` to add `zinder-materializer`, `ExplorerQuery`, and `zinder-compat-cipherscan`, and add `ZINDER_STORAGE__FULL_BLOCKS=true` (`raw_blob_policy = "all"`) to retain full raw block and transaction blobs. Changing persisted retention requires rebuilding on fresh volumes.
- **Streaming mempool & binary block fetch:** Set `ZEBRA_RPC__INDEXER_LISTEN_ADDR=0.0.0.0:8155` in Z3's `.env`, restart Z3, and set `ZINDER_NODE__INDEXER_GRPC_ADDR=http://zebra:8155` in `/etc/zinder/zinder.env` to stream mempool events with either `ingest.source`. To also fetch blocks over indexer gRPC on a node release that supports it ([Block fetch and mempool streaming](../reference/configuration.md#block-fetch-and-mempool-streaming)), put `ZINDER_INGEST__SOURCE=zebra-indexer-grpc` in writer-only `/etc/zinder/index.env` referenced by `DEPLOY_INDEX_ENV=/etc/zinder/index.env` in `/etc/zinder/deploy.env` (`zinder-serve` rejects writer-only ingest settings; for standalone binaries, export `ZINDER_INGEST__SOURCE=zebra-indexer-grpc` for `zinder index` / `zinder-ingest`).
- **High-concurrency Mainnet endpoints:** On 64+ GiB hosts, size `zinder-serve`'s memory ceiling above 32 GiB (`DEPLOY_SERVE_MEMORY_LIMIT`). See the [settled-segment sizing guidance](deploying.md#step-3-size-your-host).
- Leave `DEPLOY_VERSION` unset to build `:local` from the checkout instead of pulling the release image, or pin `ghcr.io/zcashfoundation/zinder@sha256:...` via `DEPLOY_IMAGE`.

### 4. Start the runtimes

```bash
cd /opt/zinder
docker compose --env-file /etc/zinder/deploy.env -f deploy/docker-compose.yml config -q
docker compose --env-file /etc/zinder/deploy.env -f deploy/docker-compose.yml pull
docker compose --env-file /etc/zinder/deploy.env -f deploy/docker-compose.yml up -d --no-build
```

If `DEPLOY_VERSION` is unset, skip `pull` and use `up -d --build` here and in later commands. Wait for `zinder-index` (`:9105/readyz`) and `zinder-serve` (`:9108/readyz`) to finish initial construction without restarting them; see [Initial sync](initial-sync.md).

### 5. Verify

Check `/readyz` (`9105` for `zinder-index`, `9108` for `zinder-serve` on Mainnet; `+10000` Testnet, `+20000` Regtest) and run the `ServerInfo` and `GetLightdInfo` smoke calls from steps 5–6 of the [quickstart](deploying.md#quickstart-with-docker-compose).

### 6. Supervise with systemd

Install the unit **after** the first sync finishes:

```bash
sudo cp /opt/zinder/deploy/systemd/zinder.service /etc/systemd/system/zinder.service
sudo systemctl daemon-reload
sudo systemctl enable --now zinder
sudo journalctl -u zinder.service -f
```

`deploy/systemd/zinder.service` runs `docker compose --env-file /etc/zinder/deploy.env -f docker-compose.yml up --no-build` with `Restart=on-failure` and tears down only on explicit `ExecStop` so failed restarts do not discard an active sync or build images unintentionally. `zinder.service` reads `COMPOSE_PROFILES` from `/etc/zinder/deploy.env` automatically (allowing optional profiles such as `observability` without modifying the unit); set `COMPOSE_FILE` in `/etc/zinder/deploy.env` or override `ExecStart=` and `ExecStop=` with `sudo systemctl edit zinder` when attaching a custom `-f /etc/zinder/docker-compose.override.yml` overlay.

### 7. Put TLS in front

Expose the wallet ports only through your reverse proxy as [Exposing over TLS](exposing-over-tls.md) describes.

## Before you take traffic

- Step 5 checks pass.
- External scan confirms only proxy port 443 answers; all Zinder gRPC, REST, ops, control, and observability ports remain unreachable from outside.
- Proxy routes only while `/readyz` returns `200` (or `grpc.health.v1.Health` reports `SERVING`).
- Monitoring alerts on readiness and `zinder_readiness_served_epoch_age_seconds` ([Metrics](../reference/metrics.md)).
- `zinder.service` is enabled.

## Attach a Zakura node

Start Zakura with:

- `ZAKURA_RPC__LISTEN_ADDR=0.0.0.0:8232` (Mainnet) or `0.0.0.0:18232` (Testnet).
- An external Docker network shared with Zinder where the node resolves as `zakura` (`DEPLOY_NODE_NETWORK`).
- `ZAKURA_RPC__COOKIE_DIR=/var/run/auth` on a dedicated named volume (`DEPLOY_NODE_COOKIE_VOLUME`; never mount Zakura's state volume into Zinder).
- An explicit `ZAKURA_NETWORK__ZAKURA__LISTEN_ADDR` (otherwise its QUIC listener binds `0.0.0.0:8234`).

Zakura refuses plaintext indexer listeners off loopback; see [Stream mempool events over indexer TLS](#stream-mempool-events-over-indexer-tls) to stream its mempool.

## Fail over to a second node

Ingest switches to a fallback node when `[node]` fails, and readers fail over broadcasts ([Node endpoint failover](../architecture/chain-ingestion.md#node-endpoint-failover)). Because `deploy/docker-compose.yml` loads `/etc/zinder/zinder.env` via `env_file:`, non-secret `ZINDER_NODE_FALLBACKS__*` settings added to `/etc/zinder/zinder.env` reach both `zinder-index` and `zinder-serve` automatically without editing Compose YAML:

```env
ZINDER_NODE_FALLBACKS__1__JSON_RPC_ADDR=http://zebra-backup:8232
ZINDER_NODE_FALLBACKS__1__AUTH__METHOD=basic
ZINDER_NODE_FALLBACKS__1__AUTH__USERNAME=rpcuser
ZINDER_NODE_FALLBACKS__1__AUTH__PASSWORD=rpcpass
ZINDER_NODE_FALLBACKS__1__BROADCAST_TIMEOUT_SECS=7
```

Put writer-only `ZINDER_NODE_FALLBACKS__1__INDEXER_TLS__*` secrets (and optionally `ZINDER_NODE_FALLBACKS__1__INDEXER_GRPC_ADDR`) in writer-only `/etc/zinder/index.env` referenced by `DEPLOY_INDEX_ENV=/etc/zinder/index.env` in `/etc/zinder/deploy.env` so `zinder-serve` never sees `INDEXER_TLS__*`. If the fallback node uses its own external Docker network or `.cookie` volume, attach that network or volume in `/etc/zinder/docker-compose.override.yml`, then recreate with both Compose files (omit `-f /etc/zinder/docker-compose.override.yml` if you do not use an override file):

```bash
cd /opt/zinder
docker compose --env-file /etc/zinder/deploy.env \
  -f deploy/docker-compose.yml \
  -f /etc/zinder/docker-compose.override.yml \
  up -d --no-build
```

Ingest `/readyz` reports `active_node.position`, and failovers log `node_endpoint_switched`.

## Stream mempool events over indexer TLS

When a node requires mutual TLS on its indexer gRPC port (such as Zakura off loopback), configure the node with `ZAKURA_RPC__INDEXER_LISTEN_ADDR=0.0.0.0:8230`, `ZAKURA_RPC__INDEXER_TLS__CERT_FILE`, `ZAKURA_RPC__INDEXER_TLS__KEY_FILE`, and `ZAKURA_RPC__INDEXER_TLS__CLIENT_CA_FILE` (with the server cert naming `zakura`).

Put the inline `ZINDER_NODE__INDEXER_TLS__*` PEM/SNI settings in a dedicated writer-only `/etc/zinder/index.env` (never in shared `/etc/zinder/zinder.env`, because `zinder serve --readers-only` rejects writer-only TLS secrets) and point `DEPLOY_INDEX_ENV=/etc/zinder/index.env` in `/etc/zinder/deploy.env` so Compose loads it only into `zinder-index`:

```env
ZINDER_NODE__INDEXER_GRPC_ADDR=https://zakura:8230
ZINDER_NODE__INDEXER_TLS__SERVER_NAME=zakura.internal
ZINDER_NODE__INDEXER_TLS__CA_CERT_PEM=...
ZINDER_NODE__INDEXER_TLS__CLIENT_CERT_PEM=...
ZINDER_NODE__INDEXER_TLS__CLIENT_KEY_PEM=...
```

If you prefer file-backed PEM paths (`*_PATH` readable by UID `10001`, reread on every indexer reconnect without restarting), mount `/etc/zinder/tls:/run/zinder-tls:ro` via `/etc/zinder/docker-compose.override.yml` and put the `*_PATH` variables in `/etc/zinder/index.env` or that override:

```yaml
services:
  zinder-index:
    environment:
      ZINDER_NODE__INDEXER_GRPC_ADDR: https://zakura:8230
      ZINDER_NODE__INDEXER_TLS__CA_CERT_PATH: /run/zinder-tls/ca.pem
      ZINDER_NODE__INDEXER_TLS__CLIENT_CERT_PATH: /run/zinder-tls/client.pem
      ZINDER_NODE__INDEXER_TLS__CLIENT_KEY_PATH: /run/zinder-tls/client-key.pem
    volumes:
      - /etc/zinder/tls:/run/zinder-tls:ro
```

Recreate with `-f deploy/docker-compose.yml -f /etc/zinder/docker-compose.override.yml` when using an override file (also in `zinder.service` overrides).

## Add the Explorer

Set `ZINDER_DEPLOYMENT__PROFILE=explorer` in `/etc/zinder/zinder.env` and update the Compose deployment:

```bash
cd /opt/zinder
docker compose --env-file /etc/zinder/deploy.env \
  -f deploy/docker-compose.yml up -d --no-build
```

`zinder-index` adds `zinder-materializer`, which builds the views, and `zinder-serve` adds `zinder-explorer` (`:9068`) and `zinder-compat-cipherscan` (`:9070`). Wallet roles never wait for the materializer, and `zinder-index` reports ready without it. The Explorer starts on its canonical methods and attaches the views within seconds of the materializer recording the view store's manifest. A view fault never makes it unready: it withdraws the view-backed methods and lists `materialized_view_catchup` under `degraded` on `/readyz`. Views live under `<data_dir>/canonical/materialized-views` and pause automatically on low free space ([Explorer plane](../architecture/explorer-plane.md#what-it-needs)). Canonical-only displaced-block RPCs (`DisplacedBlockHistory`, `DisplacedBlockDetail`) begin serving once `zinder-index` reaches canonical READY (restart `zinder-serve` if `zinder-explorer` started before canonical primary became READY); `BlockDetail`, block production, `BlockTransactions`, `CommitmentRootSearch`, and aggregate/search methods additionally depend on the materializer's catch-up/backfill coverage and `WalletQuery` readiness.

A missing view or a changed view schema needs no manual reset. The materializer rebuilds those views inside the container while matching views remain available. Check `ExplorerQuery.ServerInfo` for the return of the affected capabilities. Explorer follows a replacement generation on its next refresh without a restart. Check `freshness.unavailable` on [event responses](../architecture/explorer-plane.md#event-coverage) for gaps in retained history.

On `REBUILD_REQUIRED`, the materializer rebuilds a replacement container beside the original. Leave the existing directory and pointer in place. The Explorer serves canonical methods until the materializer has caught up to the canonical tip and switched the pointer. The `materialized_view_event_coverage_gap` warning means reorg incidents and mempool event counts can cover only retained events. Check the coverage of each backfill before using its results. [Retire old generations](#retire-old-generations) after verification.

For manual recovery after a terminal replay stop or a damaged canonical store, rebuild on a fresh path.

1. Record capabilities from `ExplorerQuery.ServerInfo`.
2. Stop `zinder-serve` and `zinder-index` (or restart cleanly after moving views). The moved views stay on the same volume until step 5. Keep free space on it above `materializer.min_free_bytes` (10 GiB by default), because the materializer pauses the rebuild below that floor.
3. Move `/var/lib/zinder/canonical/materialized-views`, its `.active` pointer, and any `.generation-*` siblings together to a recovery directory on the same volume.
4. Start `zinder-index` and `zinder-serve` (the materializer rebuilds the views while wallet serving continues).
5. Delete the moved directory once `ServerInfo` reports `lag_blocks: 0` and all expected capabilities, and the checks below pass.

`/readyz` stays ready while the views are withdrawn ([Explorer plane](../architecture/explorer-plane.md)), so check the Explorer itself before you delete anything:

- `ExplorerQuery.ServerInfo` advertises every view capability you recorded in step 1.
- `BlockProductionSeries` over a recent range returns populated rows.
- `BlockDetail` at an early height returns the block.

To roll back before step 5, stop both services, restore the moved directory and your earlier configuration, and redeploy the release you ran before.

### Recover views stopped on a transition

The materializer stops block replay, instead of guessing, when an interrupted multi-batch transition cannot continue or a view refuses a write that no retry can accept. Storage and canonical-read failures are not stops: replay retries them each pass.

| Error | Cause |
| --- | --- |
| `InterruptedTransitionReplaced` | A reorg replaced the block the interrupted transition last applied, or its target. |
| `InterruptedRollbackUnsupported` | The record is in a phase, or a record version, this release cannot continue, as after rolling back from a later release. |
| `TransitionRecordMismatch` | The record names a different transition than the one replay reaches next. |
| `ViewWriteRefused` | A view refused its input, such as a revert whose undo entry is missing or a row it cannot decode. |

You see `zinder_materialized_view_replay_stopped{reason}` at 1 on the materializer's `/metrics` (`transition_replaced`, `transition_unsupported`, or `view_write_refused`), one `materialized_view_replay_stopped` error log, and a `materialized_view_tailer_replay_failed` warning naming the stop reason on every later pass. The materializer stays ready; Explorer view-backed methods fail with `UNAVAILABLE`, their capabilities are unadvertised, and canonical and wallet serving keep running. The stop is terminal: replay never clears it, even when a later reorg restores the stopped branch. Rebuild the views with steps 1 to 5 above. The rebuild keeps no reorg incidents older than canonical event retention (`retention.chain_event_retention_hours`).

## Upgrade, restart, and roll back

RocksDB restarts never run migrations. The Compose writer waits for
`state-init` to prepare the volumes. A fresh installation and a compatible
upgrade need no conversion. If release notes require a migration or a
runtime reports `MIGRATION_REQUIRED`, stop the entire stack, including
standalone readers and the materializer. Keep a backup and reserve space
beside the store for changed column families.

With the target image pulled and the Compose stack stopped, run the
migration on the writer's volume. Keep the same environment and project
name so the job selects the writer's network and paths.

```bash
(
  set -e
  cd /opt/zinder
  for action in plan apply verify; do
    docker compose --env-file /etc/zinder/deploy.env -f deploy/docker-compose.yml \
      run --rm --no-deps zinder-index migrate "$action"
  done
)
```

With a native installation, stop `zinder-native.target` and use the target
binary as the store owner. Match the writer's network and data directory.
For example, on Mainnet with the default paths, run the following commands
and check each exit status before continuing.

```bash
export ZINDER_NETWORK__NAME=zcash-mainnet
zinder migrate status --json --data-dir /var/lib/zinder
zinder migrate plan --data-dir /var/lib/zinder
zinder migrate apply --data-dir /var/lib/zinder
zinder migrate verify --data-dir /var/lib/zinder
```

Restart only after verification succeeds. If interrupted, rerun `apply` or
use `abort` before publication. Keep the active pointer and its sibling
directories together. Never remove `.zinder-superseded` from a retained
generation in place. To roll back across a raised compatibility floor,
restore the pre-upgrade backup or copy the retained database and segments
to a fresh path without the retirement marker or active-set pointer. Verify
the restored copy with the matching binary before starting writers.
Run `prune` offline
after accepting the new generation. If a reader holds a retired generation,
stop that reader and retry. [Migration commands](../reference/configuration.md#storage-migrations)
describe each operation.

Every release declares an `**Upgrade class:**` line at the top of its release notes. A release's class describes compatibility against the release before it. When you skip releases, read the notes of every release up to and including the target, and complete the upgrade steps of each one in release order: a skipped release can require a migration or a rebuild that a later release does not repeat. The [upgrade classes](../../.changes/README.md#upgrade-classes) define each class and its rollback contract.

- **`compatible`:** Upgrade in place against the existing stores. Roll back by redeploying the previous release against the same stores.
- **Any other class:** Follow the upgrade and rollback steps in that release's notes before you start the new runtimes. They name the affected stores or projections and any command to run. Back up or keep the previous stores until the new release is serving.

Releases up to v0.38.0 use the earlier classes `projection-layout` and `canonical-layout`, which mean a rebuild from scratch of the named projection or of the canonical store in fresh empty paths ([Schema admission](../architecture/storage-backend.md#schema-admission)). Single-volume `rocksdb` hosts restart every runtime at each release, whatever the class.

1. Fetch tags, check out the release, and update `DEPLOY_VERSION` in `/etc/zinder/deploy.env`:

   ```bash
   sudo git -C /opt/zinder fetch --tags
   sudo git -C /opt/zinder checkout vX.Y.Z
   sudo sed -i 's/^DEPLOY_VERSION=.*/DEPLOY_VERSION=vX.Y.Z/' /etc/zinder/deploy.env
   ```

2. Pull the new image before restarting (add `-f /etc/zinder/docker-compose.override.yml` if you maintain an override file, or configure `COMPOSE_FILE` in `/etc/zinder/deploy.env`):

   ```bash
   cd /opt/zinder
   docker compose --env-file /etc/zinder/deploy.env -f deploy/docker-compose.yml pull
   ```

3. If the release requires a migration, stop the stack and complete the offline procedure above.

4. If the checked-out unit changed, reinstall `/opt/zinder/deploy/systemd/zinder.service` and reload systemd (`sudo cp /opt/zinder/deploy/systemd/zinder.service /etc/systemd/system/zinder.service && sudo systemctl daemon-reload`), keeping any `/etc/systemd/system/zinder.service.d/` drop-in aligned with your `/etc/zinder/docker-compose.override.yml`. Then restart `sudo systemctl restart zinder` (or restart `zinder-index` then `zinder-serve` cleanly; readers stop serving 5 minutes after `zinder-index` stops).

To roll back across releases on `rocksdb`, check every release you step back over. If all of them are `compatible`, redeploy the earlier release against the existing store. Otherwise follow the rollback steps in each release's notes, newest first, or start the earlier release against a store path you kept, restore a matching backup or snapshot, or rebuild the affected stores from empty in clean paths.

## Inspect a runtime container

The unified release image (`ghcr.io/zcashfoundation/zinder`) is distroless (no shell or `curl`). Invoke `zinder` directly with `docker compose exec`, or attach a read-only toolbox container:

```bash
cd /opt/zinder
docker compose --env-file /etc/zinder/deploy.env -f deploy/docker-compose.yml \
  exec zinder-serve zinder config print --readers-only
docker compose --env-file /etc/zinder/deploy.env -f deploy/docker-compose.yml \
  exec zinder-serve zinder config validate --readers-only
docker compose --env-file /etc/zinder/deploy.env -f deploy/docker-compose.yml \
  exec zinder-serve zinder healthcheck --ready
```

```bash
container="$(docker compose --env-file /etc/zinder/deploy.env \
  -f deploy/docker-compose.yml ps -q zinder-serve)"
docker run --rm -it \
  --network "container:${container}" --pid "container:${container}" \
  --volumes-from "${container}:ro" \
  busybox:1.37 sh
```

## Troubleshooting

| Symptom | Cause | Action |
| --- | --- | --- |
| Ingest logs `node_endpoints_unavailable` (`block 0 is not the configured network's genesis block`) | Node network mismatches `ZINDER_NETWORK__NAME`. | Point `ZINDER_NODE__JSON_RPC_ADDR` at the right network. |
| Ingest exits; `/readyz` showed `node_capability_missing` for `historical_block_bodies` | Node is pruned and no store exists yet. | Use an archive node to build the store. |
| Ingest stops advancing; `/readyz` shows `node_retained_history_insufficient` | The pruned node no longer retains block bodies from the store's recovery floor. | Point ingest at an archive node, or at a pruned node that retains more history. |
| Ingest `/readyz` reports `node_unavailable` while node answers | Node cookie not readable by UID 10001. | Run the node as UID 10001; do not set `user:` on Zinder containers. |
| Projector `/readyz` reports `wallet_transition_limit_exceeded` | Wallet update exceeds `max_transition_logical_bytes`. | Raise `ZINDER_PROJECTOR__FOLLOW__MAX_TRANSITION_LOGICAL_BYTES` and restart; see [Wallet transition exceeds its logical-byte limit](deploying-single-volume.md#wallet-transition-exceeds-its-logical-byte-limit). |
| Query and compat refuse with `REORG_WINDOW_EXCEEDED` | Reorg deeper than `1000` blocks parked ingest. | Verify chain health, then rebuild on empty paths (a restart parks again). |

## Private backups

See [Backups and Edge Snapshots](private-backups.md) for coherent `zinder backup` / `zinder-projector` backup/restore and `ADR-0024` verified edge-snapshot bootstrap (`zinder snapshot`).

## Side-by-side wallet rebuild and cutover

Mount the persistent parent directory, for example `/var/lib/zinder` with
`wallet.path = "/var/lib/zinder/wallet"`. A wallet or view store directly at
a mount root cannot safely publish a replacement beside it. If startup
refuses that layout, stop all roles and back up the store. Move the original
directory, any `.active` pointer, and all `.generation-*` siblings together
under a persistent parent. Check the old container's parent directory for
those files before removing the container. Configure the same paths for
writers and readers, then restart.

When wallet admission reports `REBUILD_REQUIRED`, the projector builds a sibling automatically. Leave room for both stores and keep `wallet.path` unchanged. The readers wait for a validated READY generation. Budget for temporary files as well. If the wallet volume falls below `projector.min_free_bytes` (10 GiB by default), construction pauses at a checkpoint and logs `wallet_build_volume_space_low`. Free space until at least 110% of the floor is available. The projector resumes automatically.

For an expired event cursor or other manual recovery, use a separate deployment while serving. Provision lane B on the same host reading the same canonical store with distinct `wallet.path`, secondary paths, and gRPC/ops ports. Wait for lane B `/readyz`, verify reads, switch the proxy upstream, then stop lane A after in-flight requests drain.

## Retire old generations

Verify reads and capture a matching [backup](private-backups.md) first. Stop the index and serving processes, including any standalone secondaries. Run `zinder migrate prune` with the writer's network, storage volume, and wallet path. This scans the full canonical history and removes rollback copies of all three stores. If a reader still holds a retired directory, stop it and rerun the command. Do not remove individual generation directories or active pointers by hand. Restart the writers and readers and check readiness.

## Run the release binary without Docker

Choose the [archive for your CPU and OS](../adrs/0022-release-artifacts.md#decision).
Use `x86_64-unknown-linux-gnu` on x86-64 Linux hosts without AVX2 or ADX.
The GNU/Linux archives require glibc 2.34 or later and `GLIBCXX_3.4.30`.
On Apple Silicon, choose `aarch64-apple-darwin`.
Verify with GitHub CLI 2.94+ and Cosign:

```bash
release=vX.Y.Z
platform=x86_64-v3-unknown-linux-gnu
archive="zinder-${release#v}-${platform}.tar.gz"
sbom="zinder-${release#v}-${platform}.spdx.json"

gh release download "$release" --repo ZcashFoundation/zinder \
  --pattern "$archive" --pattern "$sbom" \
  --pattern SHA256SUMS --pattern SHA256SUMS.sigstore.json &&
  cosign verify-blob --bundle SHA256SUMS.sigstore.json \
    --certificate-identity "https://github.com/ZcashFoundation/zinder/.github/workflows/release.yml@refs/tags/${release}" \
    --certificate-oidc-issuer https://token.actions.githubusercontent.com \
    SHA256SUMS &&
  checksums="$(awk -v archive="$archive" -v sbom="$sbom" '
    $2 == archive { print; archive_count++ }
    $2 == sbom { print; sbom_count++ }
    END { if (archive_count != 1 || sbom_count != 1) exit 1 }
  ' SHA256SUMS)" &&
  shasum -a 256 -c <<< "$checksums" &&
  tar -xzf "$archive"
```

On macOS, run the verified `bin/zinder` from the extracted directory.
### Install the GNU/Linux archive

Use a Linux host with systemd 254 or later and an archive Zebra or Zakura node
reachable from the VM.
Keep `/var/lib/zinder` on a single local filesystem sized for all primary and
secondary stores. Stop any existing Zinder deployment that uses the same ports
or data before starting the native services.

From the directory where you extracted the verified archive, run:

```bash
release_dir="zinder-${release#v}-${platform}"
sudo useradd --system --user-group --home-dir /var/lib/zinder \
  --no-create-home --shell /usr/sbin/nologin zinder
sudo install -o root -g root -m 0755 "$release_dir/bin/zinder" /usr/local/bin/zinder
sudo install -o root -g root -m 0644 "$release_dir"/systemd/*.service \
  "$release_dir"/systemd/*.target /etc/systemd/system/
sudo install -d -o root -g zinder -m 0750 /etc/zinder/native
sudo install -o root -g root -m 0600 "$release_dir/systemd/zinder.env" /etc/zinder/native/zinder.env
for token in ingest checkpoint; do
  openssl rand -hex 32 | sudo install -o root -g zinder -m 0440 \
    /dev/stdin "/etc/zinder/native/$token.token"
done
```

Run `sudoedit /etc/zinder/native/zinder.env`. Keep only `ZINDER_*` runtime
settings in this file. Set `ZINDER_NETWORK__NAME` and
`ZINDER_NODE__JSON_RPC_ADDR` for your node. The sample selects Mainnet and
reads its RPC cookie from `/etc/zinder/native/node.cookie`. Set
`ZINDER_NODE__AUTH__PATH` to a current cookie file readable by `zinder`
after every node restart. Keep it outside home directories and `/tmp` so
the service sandbox can access it. Alternatively, set
`ZINDER_NODE__AUTH__METHOD=basic`, remove the cookie path, and set
`ZINDER_NODE__AUTH__USERNAME` and `ZINDER_NODE__AUTH__PASSWORD` in the
root-only env file. See the [node configuration reference](../reference/configuration.md#environment-variables).

The services run as `zinder:zinder`. Systemd creates and grants write access
to `/var/lib/zinder`. Each reader derives a distinct RocksDB secondary path
under that directory. Keep the listener and control addresses on loopback.
Use a host reverse proxy for external wallet traffic, as described in
[Exposing over TLS](exposing-over-tls.md).

### Start and verify the wallet services

Validate the configuration first. `zinder config validate` checks every active role's configuration without opening stores. Run it as the `zinder` user with the same env file the units read:

```bash
sudo systemd-run --pipe --wait --quiet -p User=zinder \
  -p EnvironmentFile=/etc/zinder/native/zinder.env \
  /usr/local/bin/zinder config validate
```

Then start the target:

```bash
sudo systemctl daemon-reload
sudo systemctl enable zinder-native.target
sudo systemctl start --no-block zinder-native.target
sudo journalctl -u zinder-native-index.service -u zinder-native-projector.service -f
```

The target starts ingest, then the projector, then WalletQuery and
lightwalletd compatibility. Each dependent unit waits for its prerequisite's
`/readyz` to return HTTP 200. If a service exits before it is ready, systemd
keeps the dependent units waiting during the automatic retry. The first sync
can take hours. While a service is syncing, systemd shows it as `activating`.
Check progress using [Initial sync](initial-sync.md).

```bash
systemctl status 'zinder-native-*'
for port in 9105 9110 9106 9107; do
  /usr/local/bin/zinder healthcheck --ready --addr "127.0.0.1:$port"
done
grpcurl -plaintext -d '{}' 127.0.0.1:9102 zinder.v1.wallet.WalletQuery/ServerInfo
grpcurl -plaintext -d '{}' 127.0.0.1:9067 cash.z.wallet.sdk.rpc.CompactTxStreamer/GetLightdInfo
```

### Add Explorer and Cipherscan

Stop `zinder-native.target`, set `ZINDER_DEPLOYMENT__PROFILE=explorer` in
`/etc/zinder/native/zinder.env`, and enable the extra services before starting
the target again:

```bash
sudo systemctl enable zinder-native-materializer.service zinder-native-explorer.service zinder-native-compat-cipherscan.service
sudo systemctl start --no-block zinder-native.target
```

`zinder-native-materializer.service` builds the views (ops on `127.0.0.1:9111`), ExplorerQuery listens on `127.0.0.1:9068`, and Cipherscan on `127.0.0.1:9070`.
Check the `/readyz` endpoints of the Explorer (`9069`), Cipherscan (`9108`),
and materializer (`9111`):

```bash
for port in 9069 9108 9111; do
  /usr/local/bin/zinder healthcheck --ready --addr "127.0.0.1:$port"
done
```

Check Explorer's `ServerInfo` for available capabilities while views backfill.
See [Explorer plane](../architecture/explorer-plane.md#what-it-needs) for
storage and coverage requirements.

No service waits for the materializer. The Explorer starts on its canonical
methods and attaches the views once the materializer has recorded the view
store's manifest.

The materializer runs in its own cgroup, but the shipped unit sets no memory
limit, so an out-of-memory condition on the host can still reach the other
services. To contain it, add a drop-in with `sudo systemctl edit
zinder-native-materializer.service`:

```ini
[Service]
MemoryHigh=3G
MemoryMax=4G
```

The materializer's memory governor takes `MemoryHigh` as its budget and pauses
replay before the limit. Size both from what the host can spare: the spend
caches use up to about 375 MB each for replay and for a ranking build, and the
view store's RocksDB caches come on top. After the first build, watch
`zinder_materialized_view_replay_memory_budget_bytes` and the unit's memory use
and adjust.

### Restart, stop, and upgrade the native services

Use `sudo systemctl restart --no-block zinder-native.target` to apply env
changes to the full deployment. To stop the deployment and keep it disabled
at boot, run `sudo systemctl disable --now zinder-native.target`.

For an upgrade, verify the new archive and check each intervening release's
upgrade class using [Upgrade, restart, and roll back](#upgrade-restart-and-roll-back).
Stop the target, install the new binary and units using the commands above,
and run `sudo systemctl daemon-reload` before starting the target. Keep your
existing account, env file, and tokens. Follow the applicable store upgrade
instructions before reusing or replacing data.
