# Deploying on a VM

Deploy Zinder on a Linux VM with Docker Compose or [native systemd services](#run-the-release-binary-without-docker).
Read [Deploying Zinder](deploying.md) first for presets, host sizing, ports, and [turnkey and cloud deployments](deploying.md#turnkey-and-cloud-deployments). If you are replacing Go `lightwalletd`, follow [Migrate from lightwalletd](migrating-from-lightwalletd.md). If you don’t have a node yet, [start Zebra and Zinder together](deploying.md#start-zebra-and-zinder-together) instead.

## Before you start

- A Linux VM with Docker Compose, sized for [your workload](deploying.md#what-you-need).
- A synced archive node on the same Docker network. Check [Mainnet support](upgrading-the-node.md#check-mainnet-support) or [Testnet compatibility](upgrading-the-node.md#public-testnet-after-nu8).
- [Built-in TLS](exposing-over-tls.md#serve-tls-directly) on Zinder for a single-host endpoint, or an edge proxy (NGINX, Envoy Gateway API, or a Cloud LB, with [connection affinity](../architecture/service-operations.md#route-each-wallet-connection-to-one-reader) for multiple readers) if you need per-IP edge rate limiting, method filtering, or horizontal multi-reader scaling.

### Connect to an existing Zebra node

The Mainnet and Testnet profiles use HTTP Basic authentication. Set the RPC username to `zinder` and [mount a password file in Zebra](deploying-single-volume.md#connect-to-zebra). Use port `8232` on Mainnet or `18232` on Testnet, and keep that port on the private network.

**If you already run Z3**, check which services read Zebra’s cookie before switching. Stock Z3 uses the cookie for other clients. Once Zebra uses a fixed password, it stops issuing cookies. Update those clients together or run a separate Zebra instance. Remove `DEPLOY_NODE_COOKIE_VOLUME` from the Zebra deployment and replace the old cookie settings in Zinder with the matching Basic credentials.

For [Zakura](#attach-a-zakura-node), use the dedicated Zakura profile. It still needs its own read-only cookie volume.

## Install

### 1. Get Zinder at a release tag

```bash
sudo git clone https://github.com/ZcashFoundation/zinder.git /opt/zinder
sudo git -C /opt/zinder checkout vX.Y.Z
```

See [Releasing](releasing.md) to verify the signed release image and binary archive.

### 2. Control tokens (automatic by default)

By default, `state-init` idempotently generates 32-byte hex `ingest.token` and `checkpoint.token` files inside two separate named Docker volumes (`control-ingest` and `control-checkpoint`) so `zinder-serve` never sees `checkpoint.token`. If you prefer host-managed files, create them in `/etc/zinder/control-secrets` using the commands in step 3 of the [Docker Compose quickstart](deploying.md#quickstart-with-docker-compose), then uncomment `DEPLOY_CONTROL_SECRETS_DIR=/etc/zinder/control-secrets` in `/etc/zinder/deploy.env` after copying it in step 3 below (keep existing tokens on upgrades).

### 3. Write the environment files

On a new host, copy the matching pair of files to `/etc/zinder/`. Compose reads `deploy.env` and both Zinder containers read `zinder.env`. On upgrades, edit your installed copies to preserve credentials and local settings.

| Node | Mainnet | Testnet | Regtest |
| --- | --- | --- | --- |
| Zebra (Basic auth) | `deploy/profiles/mainnet/` | `deploy/profiles/testnet/` | not provided |
| Zebra (no auth, isolated Regtest) | not provided | not provided | `deploy/profiles/regtest/` |
| Zakura (cookie auth) | `deploy/profiles/zakura-mainnet/` | `deploy/profiles/zakura-testnet/` | not provided |

```bash
sudo install -d -o root -g root -m 0755 /etc/zinder
sudo cp /opt/zinder/deploy/profiles/mainnet/deploy.env /etc/zinder/deploy.env
sudo install -m 0600 /opt/zinder/deploy/profiles/mainnet/zinder.env /etc/zinder/zinder.env
sudo sed -i 's|^DEPLOY_ZINDER_ENV=.*|DEPLOY_ZINDER_ENV=/etc/zinder/zinder.env|' /etc/zinder/deploy.env
echo 'DEPLOY_VERSION=vX.Y.Z' | sudo tee -a /etc/zinder/deploy.env >/dev/null
```

For Zebra Mainnet or Testnet, run `sudoedit /etc/zinder/zinder.env` and replace the password expression on the `ZINDER_NODE__AUTH__PASSWORD` line with the password you mounted in Zebra. Keep this copy readable only by root. The writer and readers both use it when systemd restarts the stack. For password rotation, update the file and Zebra’s secret, then recreate the containers. The `zakura-*` profiles use cookie authentication through `DEPLOY_NODE_COOKIE_VOLUME`, and `regtest` uses `none` auth; neither requires `ZINDER_NODE__AUTH__PASSWORD`.

Use `docker compose config -q` for validation. The full rendered configuration contains credentials.

Check these variables in `/etc/zinder/deploy.env`.

| Variable | Meaning |
| --- | --- |
| `DEPLOY_NETWORK` | `mainnet`, `testnet`, or `regtest` (names the Compose project and volumes). |
| `DEPLOY_ZINDER_ENV` | Path to the shared runtime `zinder.env` loaded into both `zinder-index` and `zinder-serve`. |
| `DEPLOY_INDEX_ENV` | Optional path to a writer-only env file loaded only into `zinder-index` (for `ZINDER_NODE__INDEXER_TLS__*`, `ZINDER_NODE_FALLBACKS__*__INDEXER_TLS__*`, or `ZINDER_INGEST__SOURCE`). |
| `COMPOSE_PROFILES` | Optional Compose profiles (set `observability` for Prometheus + Grafana). |
| `DEPLOY_NODE_NETWORK` | Node's external Docker network. |
| `DEPLOY_NODE_COOKIE_VOLUME` | Zakura only. The dedicated external cookie volume. |

Use `/etc/zinder/zinder.env` for settings shared by the writer and readers. Omit empty values and keep writer-only settings in `index.env`.

| Variable | Meaning |
| --- | --- |
| `ZINDER_DEPLOYMENT__PRESET` | Choose `light-wallet`, `wallet` (default), or `explorer`. |
| `ZINDER_NETWORK__NAME` | `zcash-mainnet`, `zcash-testnet`, or `zcash-regtest`. |
| `ZINDER_NODE__JSON_RPC_ADDR` | Node’s JSON-RPC URL on that network. |
| `ZINDER_NODE__AUTH__METHOD` | `basic` for Zebra Mainnet and Testnet, `cookie` for Zakura, and `none` for the isolated Z3 Regtest profile. |
| `ZINDER_NODE__INDEXER_GRPC_ADDR` | Optional node indexer gRPC URL (omit or set `none` to poll mempool over JSON-RPC; empty `ZINDER_NODE__INDEXER_GRPC_ADDR=` is rejected). |

- **Preset and storage.** The supplied profiles use `wallet`. Choose `light-wallet` to forward transparent lookups to the node, or `explorer` to add explorer queries, views, and Cipherscan. To keep full blocks and transaction bodies, set `ZINDER_STORAGE__FULL_BLOCKS=true` before the first sync. Changing retention requires fresh volumes.
- **Stream the mempool.** In Z3’s `.env`, set `ZEBRA_RPC__INDEXER_LISTEN_ADDR=0.0.0.0:8155` and restart Z3. Set `ZINDER_NODE__INDEXER_GRPC_ADDR=http://zebra:8155` in `/etc/zinder/zinder.env`. Keep the node listener private.
- **[Fetch blocks over gRPC](../reference/configuration.md#block-fetch-and-mempool-streaming).** Set `DEPLOY_INDEX_ENV=/etc/zinder/index.env` in `/etc/zinder/deploy.env` and add `ZINDER_INGEST__SOURCE=zebra-indexer-grpc` to that writer file. The reader rejects writer-only settings. In a native deployment, set the source only for `zinder index` or `zinder run ingest`.
- **High-concurrency Mainnet endpoints:** On 64+ GiB hosts, size `zinder-serve`'s memory ceiling above 32 GiB (`DEPLOY_SERVE_MEMORY_LIMIT`). See the [settled-segment sizing guidance](deploying.md#step-3-size-your-host).
- Leave `DEPLOY_VERSION` unset to build `:local` from the checkout instead of pulling the release image, or pin `ghcr.io/zcashfoundation/zinder@sha256:...` via `DEPLOY_IMAGE`.

### 4. Start the runtimes

Run the Compose commands below as root so Compose can read the protected environment file.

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

`deploy/systemd/zinder.service` runs `docker compose --env-file /etc/zinder/deploy.env -f docker-compose.yml up --no-build` with `Restart=on-failure` and tears down only on explicit `ExecStop` so failed restarts do not discard an active sync or build images unintentionally. `zinder.service` reads `COMPOSE_PROFILES` from `/etc/zinder/deploy.env` automatically (allowing optional profiles such as `observability` without modifying the unit). Because `ExecStart=` and `ExecStop=` pass `-f docker-compose.yml`, Compose ignores `COMPOSE_FILE` under systemd; to attach a custom overlay such as `/etc/zinder/docker-compose.override.yml` or `/etc/zinder/docker-compose.tls.yml`, add a systemd drop-in (`sudo systemctl edit zinder`) that resets both `ExecStart=` and `ExecStop=` to pass `-f docker-compose.yml -f /etc/zinder/<override>.yml`. Use `COMPOSE_FILE` only for manual `docker compose` commands run without `-f`.

### 7. Put TLS in front

For a single-host deployment, enable [built-in TLS](exposing-over-tls.md#serve-tls-directly) on Zinder using a Compose override that publishes `"443:9067"` on `zinder-index`, mounts your reader PEM files read-only on `zinder-serve` (from `/etc/zinder/lightwalletd-tls`, separate from writer-only indexer mTLS keys), and sets `ZINDER_LIGHTWALLETD__TLS__*`, plus a `zinder.service` drop-in passing `-f` on `ExecStart=` and `ExecStop=`. After installing the drop-in, run `sudo systemctl daemon-reload && sudo systemctl restart zinder.service` ([Expose port 443 and mount certificates](exposing-over-tls.md#expose-port-443-and-mount-certificates)). Add an edge proxy ([NGINX](exposing-over-tls.md#production-proxy-setup), Envoy Gateway API, or a Cloud LB with [connection affinity](../architecture/service-operations.md#route-each-wallet-connection-to-one-reader)) when you need horizontal multi-reader scaling, per-IP rate limiting, or method filtering.

## Before you take traffic

- Step 5 checks pass.
- External scan confirms only your public TLS port 443 answers; all private Zinder gRPC, REST, ops, control, and observability ports remain unreachable from outside.
- Readiness gating is active (in-process on direct TLS, or via proxy checks while `/readyz` returns `200` or `grpc.health.v1.Health` reports `SERVING`).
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

Ingest switches to a fallback node when `[node]` fails, and readers fail over broadcasts ([Node endpoint failover](../architecture/chain-ingestion.md#node-endpoint-failover)). Because `deploy/docker-compose.yml` loads `/etc/zinder/zinder.env` via `env_file:`, `ZINDER_NODE_FALLBACKS__*` settings added to `/etc/zinder/zinder.env` reach both `zinder-index` and `zinder-serve` automatically without editing Compose YAML:

```env
ZINDER_NODE_FALLBACKS__1__JSON_RPC_ADDR=http://zebra-backup:8232
ZINDER_NODE_FALLBACKS__1__AUTH__METHOD=basic
ZINDER_NODE_FALLBACKS__1__AUTH__USERNAME=zinder
ZINDER_NODE_FALLBACKS__1__BROADCAST_TIMEOUT_SECS=7
```

Set `ZINDER_NODE_FALLBACKS__1__AUTH__PASSWORD` in the same protected file to match the standby node.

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

Set `ZINDER_DEPLOYMENT__PRESET=explorer` in `/etc/zinder/zinder.env` and update the Compose deployment:

```bash
cd /opt/zinder
docker compose --env-file /etc/zinder/deploy.env \
  -f deploy/docker-compose.yml up -d --no-build
```

The `zinder-index` container runs `explorer-materializer` to build the views. The `zinder-serve` container runs `explorer-query` on port `9068` and `cipherscan` on `9070`. Wallets can sync before the views catch up.

Check [which methods need views](../architecture/explorer-plane.md#what-it-needs) before routing explorer traffic. If `/readyz` lists `materialized_view_catchup` under `degraded`, the explorer can still answer queries that use only the chain index. Check free space if the materializer stops advancing.

If the logs show `materializer_run_failed` with a schema error and `materialized_view_store_refused`, rebuild the views on a fresh path.

1. Record capabilities from `ExplorerQuery.ServerInfo`.
2. Stop `zinder-serve` and `zinder-index` (or restart cleanly after moving views). The moved views stay on the same volume until step 5. Keep free space on it above `explorer_materializer.min_free_bytes` (10 GiB by default), because the materializer pauses the rebuild below that floor.
3. Move `/var/lib/zinder/canonical/materialized-views` out of the canonical path on the same volume.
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

[Check the upgrade plan](upgrading-zinder.md) before restarting. Keep the previous binary, configuration, and matching stores together until you have verified the new deployment. On a single volume, all roles restart together.

1. Fetch tags, check out the release, and update `DEPLOY_VERSION` in `/etc/zinder/deploy.env`:

   ```bash
   sudo git -C /opt/zinder fetch --tags
   sudo git -C /opt/zinder checkout vX.Y.Z
   sudo sed -i 's/^DEPLOY_VERSION=.*/DEPLOY_VERSION=vX.Y.Z/' /etc/zinder/deploy.env
   ```

2. Pull the new image before restarting (pass `-f /etc/zinder/docker-compose.override.yml` if you maintain an override file; `COMPOSE_FILE` applies only when `-f` is omitted):

   ```bash
   cd /opt/zinder
   docker compose --env-file /etc/zinder/deploy.env -f deploy/docker-compose.yml pull
   ```

3. If the checked-out unit changed, reinstall `/opt/zinder/deploy/systemd/zinder.service` and reload systemd (`sudo cp /opt/zinder/deploy/systemd/zinder.service /etc/systemd/system/zinder.service && sudo systemctl daemon-reload`), keeping any `/etc/systemd/system/zinder.service.d/` drop-in aligned with your `/etc/zinder/docker-compose.override.yml`. Then restart `sudo systemctl restart zinder` (or restart `zinder-index` then `zinder-serve` cleanly; readers stop serving 5 minutes after `zinder-index` stops).

After the restart, [check background verification](deploying-single-volume.md#check-background-verification) on `zinder-index`. It can continue after the readers become ready.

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

See [Initial sync problems](initial-sync.md#problems) and
[Readiness causes](../reference/readiness.md#readiness-causes) for startup,
schema, retention, and reorg-halt errors. For VM-specific checks:

| Symptom | Cause | Action |
| --- | --- | --- |
| `node_endpoints_unavailable` (`block 0 is not the configured network's genesis block`) | Node network mismatches `ZINDER_NETWORK__NAME`. | Point `ZINDER_NODE__JSON_RPC_ADDR` at the right network. |
| `node_unavailable` while the node answers | RPC credentials differ. | Check the username and password on both Zebra and Zinder. For Zakura, check that UID 10001 can read the shared cookie. |
| `wallet_transition_limit_exceeded` | Wallet update exceeds `max_transition_logical_bytes`. | Raise `ZINDER_WALLET_PROJECTOR__FOLLOW__MAX_TRANSITION_LOGICAL_BYTES` and restart ([guide](deploying-single-volume.md#wallet-transition-exceeds-its-logical-byte-limit)). |
| `REORG_WINDOW_EXCEEDED` | Reorg deeper than `1000` blocks parked ingest. | Verify chain health, then rebuild on empty paths (a restart parks again). |

## Private backups

Use [private backups](private-backups.md) to restore the chain and wallet stores together, or [bootstrap a new reader from a verified snapshot](private-backups.md#verified-edge-snapshot-bootstrap-adr-0024).

## Side-by-side wallet rebuild and cutover

When the projector requires a wallet rebuild (for example, an expired event cursor), never rebuild in place while serving. Provision lane B on the same host reading the same canonical store with distinct `wallet.path`, secondary paths, and gRPC/ops ports. Wait for lane B `/readyz`, verify reads, switch the proxy upstream, then stop lane A after in-flight requests drain.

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

Run `sudoedit /etc/zinder/native/zinder.env` and set `ZINDER_NETWORK__NAME` and `ZINDER_NODE__JSON_RPC_ADDR` for your node. The sample uses Basic authentication with username `zinder`. Add `ZINDER_NODE__AUTH__PASSWORD` with the same password as Zebra in this root-only file. For a different node, see [node authentication](../reference/configuration.md#primary-node).

The services run as `zinder:zinder`. Systemd creates and grants write access
to `/var/lib/zinder`. Each reader derives a distinct RocksDB secondary path
under that directory. Keep the control and operational addresses on loopback.
For external wallet traffic, enable [built-in TLS](exposing-over-tls.md#serve-tls-directly)
on Zinder or place a host reverse proxy in front, as described in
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
sudo journalctl -u zinder-native-ingest.service -u zinder-native-wallet-projector.service -f
```

The target starts ingest, then the projector, then the native query listener
and lightwalletd compatibility. Each dependent unit waits for its prerequisite's
`/readyz` to return HTTP 200. If a service exits before it is ready, systemd
keeps the dependent units waiting during the automatic retry. The first sync
can take hours. While a service is syncing, systemd shows it as `activating`.
Check progress using [Initial sync](initial-sync.md).

If the native check returns `UNIMPLEMENTED`, [check which services your endpoint offers](../reference/integration-surfaces.md#match-your-client-to-the-server).

```bash
systemctl status 'zinder-native-*'
for port in 9105 9110 9106 9107; do
  /usr/local/bin/zinder healthcheck --ready --addr "127.0.0.1:$port"
done
grpcurl -plaintext -d '{}' 127.0.0.1:9102 zinder.v1.chain.ChainIndex/ServerInfo
grpcurl -plaintext -d '{}' 127.0.0.1:9067 cash.z.wallet.sdk.rpc.CompactTxStreamer/GetLightdInfo
```

If you enabled built-in TLS on `zinder-native-lightwalletd.service`, replace the plaintext `127.0.0.1:9067` call above with a TLS probe against your published port `443` hostname as in [Verify from outside](exposing-over-tls.md#verify-from-outside).

### Add Explorer and Cipherscan

Stop `zinder-native.target`, set `ZINDER_DEPLOYMENT__PRESET=explorer` in
`/etc/zinder/native/zinder.env`, and enable the extra services before starting
the target again:

```bash
sudo systemctl enable zinder-native-explorer-materializer.service zinder-native-explorer-query.service zinder-native-cipherscan.service
sudo systemctl start --no-block zinder-native.target
```

`zinder-native-explorer-materializer.service` builds the views (ops on `127.0.0.1:9111`), ExplorerQuery listens on `127.0.0.1:9068`, and Cipherscan on `127.0.0.1:9070`.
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
zinder-native-explorer-materializer.service`:

```ini
[Service]
MemoryHigh=3G
MemoryMax=4G
```

The materializer's memory governor takes `MemoryHigh` as its budget and pauses
replay before the limit. Size both from what the host can spare: most of the
materializer's memory is the view store's RocksDB caches. After the first build, watch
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
