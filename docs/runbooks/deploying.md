<a id="deploying-zinder"></a>

# Deploy Zinder on one host

<!-- description: Start Zebra and Zinder together with Docker Compose or use a synced node. Choose a preset, plan disk space, and check when wallets can connect. -->

For a personal wallet, [run Zebra and Zinder together](#personal-node-compose) or [connect Zinder to a synced node](#start-zinder-with-an-existing-node). For a payment app or an explorer, [choose a preset](#step-1-choose-a-preset) before the first sync. To serve wallets from several hosts, [share an index](shared-index.md).

<a id="choose-a-profile"></a>
<a id="step-1-choose-a-preset"></a>

## Choose a preset

On one host, Zinder stores the index in RocksDB. Set `--preset` or `ZINDER_DEPLOYMENT__PRESET` to choose [which services to run](../reference/configuration.md#deployment-profiles).

| Preset | When to use it |
| --- | --- |
| `light-wallet` | Your wallets use lightwalletd and your node can handle transparent address lookups. |
| `wallet` (default) | You need local address history, the native wallet API, or a busy lightwalletd service. |
| `explorer` | You need everything in `wallet` plus explorer queries, analytics, and Cipherscan. |

Check [what your wallet needs](#which-wallets-an-endpoint-can-serve) and [plan disk space](#mainnet-disk) before the first sync. To serve mined transaction bodies locally, add `--full-blocks` now. Changing that setting later requires a rebuild.

### Wallet verification

A wallet can check a [historical tree state](../architecture/wallet-data-plane.md#verify-a-historical-tree-state) against a later block it trusts. Set `ZINDER_STORAGE__LIGHT_CLIENT_PROOFS=true` on the writer before indexing from genesis. For [authenticated shielded scans](../reference/verified-scans.md), enable `--full-blocks` as well.

Choose a preset that serves [`ChainIndex`](../reference/configuration.md#deployment-profiles). Changing either storage setting requires a rebuild.

## Choose a release

Use `v1.0.0-beta.4`. The 0.x releases were alpha builds, and their indexes can't be upgraded. If you still run one, [build a new index](initial-sync.md) with this release.

## Check your node

To build the index from the first block, use an archive node on the same network as Zinder. For Zakura, build without fast sync so the node can supply the commitment trees from before the last checkpoint.

To [start from a signed snapshot](private-backups.md#bootstrap-from-a-public-snapshot-pool), keep the archive node available for verification. A snapshot seeds the RocksDB chain index. Zinder still builds the wallet index if your preset needs it.

Check [how far your node can follow Mainnet](upgrading-the-node.md#check-mainnet-support) or [verify its Testnet block hashes](upgrading-the-node.md#public-testnet-after-nu8). A node that has stopped following the chain can still answer requests for older blocks.

<a id="personal-node-compose"></a>

<a id="run-a-personal-node-with-docker-compose"></a>

## Run a personal wallet server

Both options use the `light-wallet` preset. On Mainnet, allow at least [45 GB for Zinder](#mainnet-disk), plus [about 300 GB for Zebra](https://zebra.zfnd.org/user/requirements.html#disk-requirements).

### Start Zebra and Zinder together

Run your own Zebra node and wallet server on one computer. The release includes a Compose file for both, so there’s nothing to build. You need Docker Compose, `curl`, and OpenSSL. Zebra can use up to 4 GiB of memory, and Zinder up to 8 GiB.

If you already have volumes from this setup, [back up the node](upgrading-the-node.md#before-you-start) and [check the Zinder store](upgrading-zinder.md) before upgrading.

<a id="run-the-personal-server-on-testnet"></a>

1. **Choose a network.** Each one needs its own directory and keeps its own data.

   For Mainnet:

   ```bash
   mkdir -p "$HOME/zinder-personal" && cd "$HOME/zinder-personal"
   ```

   For Testnet:

   ```bash
   mkdir -p "$HOME/zinder-personal-testnet" && cd "$HOME/zinder-personal-testnet"
   ```

2. **Download the Compose file.** On an x86-64 CPU without the [required features](#private-or-standard-mainnet-vm), set `file` to `zinder-personal-compose-portable.yaml`. On macOS, use `shasum -a 256` in place of `sha256sum`.

   ```bash
   file=zinder-personal-compose.yaml
   release=https://github.com/ZcashFoundation/zinder/releases/download/v1.0.0-beta.4
   curl -fsSL -O "$release/$file" -O "$release/SHA256SUMS"
   sha256sum --check --ignore-missing SHA256SUMS && mv "$file" compose.yaml
   ```

   You should see the file name followed by `OK`. The file is now named `compose.yaml`.

   <details>
   <summary>Check the release signature with Cosign</summary>

   [Cosign](https://docs.sigstore.dev/cosign/system_config/installation/) can confirm that Zinder’s release workflow signed the checksums. Run this in the same shell and look for `Verified OK`.

   ```bash
   curl -fsSL -O "$release/SHA256SUMS.sigstore.json"
   cosign verify-blob --bundle SHA256SUMS.sigstore.json \
     --certificate-identity "https://github.com/ZcashFoundation/zinder/.github/workflows/release.yml@refs/tags/v1.0.0-beta.4" \
     --certificate-oidc-issuer https://token.actions.githubusercontent.com \
     SHA256SUMS
   ```

   </details>

3. **Create the RPC password.** Zinder uses it to connect to Zebra. Compose reads it from `.env`.

   ```bash
   [ -e .env ] || (umask 077 && echo "ZINDER_NODE__AUTH__PASSWORD=$(openssl rand -hex 32)" > .env)
   ```

4. **For Testnet only, add the network settings.** Skip this step on Mainnet.

   ```bash
   cat >> .env <<'EOF'
   ZEBRA_NETWORK__NETWORK=Testnet
   ZINDER_NETWORK__NAME=zcash-testnet
   EOF
   ```

5. **Start both services.** Both networks use ports `9067` and `9108`, so only one can run at a time. If the other is running, let it finish its first sync before you stop it.

   ```bash
   docker compose up -d
   docker compose ps
   ```

   Both services should show `healthy` within about a minute.

#### Wait for the sync before connecting a wallet

```bash
curl -i http://127.0.0.1:9108/readyz
```

Check that `network` matches the one you chose. HTTP 503 is normal during the first sync. Run the command again and look for a higher `current_height`.

Leave both services running until the first sync finishes. [Stopping early can discard the unfinished index](initial-sync.md#restarts-during-the-first-sync).

**HTTP 200 isn’t enough to connect a wallet.** Zinder can report `ready` while Zebra is still syncing. Compare `current_height` with `served_visible_tip_height` on the public [Mainnet](https://lwd.zfnd.org/status) or [Testnet](https://testnet.lwd.zfnd.org/status) server.

When the two are close, connect a wallet on this computer to `127.0.0.1:9067` without TLS. To connect another device, [set up TLS](exposing-over-tls.md) first.

#### Manage the server

Run these commands from the directory you created. Wait for the first sync to finish before you stop the server or change the password.

- To follow the logs, run `docker compose logs -f`.
- To stop both services and keep their data, run `docker compose down`.
- To change the password, edit `.env` and run `docker compose up -d --force-recreate`.

#### Build it from a checkout

To run unreleased code, use the Compose file in the repository.

**If you’ve run the release on the same network, stop it and back up both volumes first.** Both setups share them, and the release may not be able to open data that a [newer build has changed](upgrading-zinder.md#decide-what-to-do). To find the volumes, run `docker volume ls --filter name=zinder-personal`.

Run the commands below from the repository root. They use Mainnet. For Testnet, run this first:

```bash
export ZEBRA_NETWORK__NETWORK=Testnet ZINDER_NETWORK__NAME=zcash-testnet
```

Then build the image and start both services. The checkout Compose file uses HTTP Basic authentication, sets `nofile` to `65536` on both services, and enables Zebra’s indexer gRPC listener (`ZEBRA_RPC__INDEXER_LISTEN_ADDR` and `ZINDER_NODE__INDEXER_GRPC_ADDR`, defaulting to `0.0.0.0:8155` and `http://zebra:8155`):

```bash
mkdir -p "$HOME/.config/zinder"
password_file="$HOME/.config/zinder/personal-rpc"
if [ ! -e "$password_file" ]; then
  (umask 077 && openssl rand -hex 32 > "$password_file")
fi
ZINDER_NODE__AUTH__PASSWORD=$(cat "$password_file")
export ZINDER_NODE__AUTH__PASSWORD
export DEPLOY_IMAGE=zinder:personal DEPLOY_VERSION=local
docker build -f deploy/Dockerfile --target zinder -t "$DEPLOY_IMAGE" .
docker compose -f deploy/personal/compose.yaml up -d
```

Follow both services with `docker compose -f deploy/personal/compose.yaml logs -f`, then [wait for the sync](#wait-for-the-sync-before-connecting-a-wallet). To stop both services and keep their data, run `docker compose -f deploy/personal/compose.yaml down`.

In a new shell, load the same password, image, and network settings before running Compose commands. Ordinary container restarts reuse the configured credentials. To rotate the password, update the file, reload the variable, and recreate both containers with `up -d --force-recreate`.

### Start Zinder with an existing node

Use a synced archive Zebra node with transparent address indexes. Install the [release binary](deploying-on-a-vm.md#run-the-release-binary-without-docker) and put `zinder` on your path.

This example connects over loopback. [Configure Zebra for Basic authentication](deploying-single-volume.md#connect-to-zebra) and export the matching password as `ZINDER_NODE__AUTH__PASSWORD` from your secret manager.

```bash
export ZINDER_NETWORK__NAME=zcash-mainnet
export ZINDER_NODE__JSON_RPC_ADDR=http://127.0.0.1:8232
export ZINDER_NODE__AUTH__METHOD=basic
export ZINDER_NODE__AUTH__USERNAME=zinder
zinder serve --preset light-wallet --data-dir "$HOME/zinder-mainnet"
```

Zinder raises its own soft open-file limit to 65,536, or to the hard limit if that is lower. If `ulimit -Hn` reports less than 65,536, raise the hard limit for the account that runs Zinder, sign in again, and restart. Below 16,384, Zinder logs a warning at startup because it can stop with `Too many open files` on Mainnet or Testnet. On macOS, the kernel can set a lower maximum even when `ulimit -Hn` reports `unlimited`. Check it with `sysctl kern.maxfilesperproc`.

Leave `zinder serve` running and open another terminal for the check below. To stop the server later, press Ctrl+C in the first terminal. Use the same settings and directory to restart it.

### Check when wallets can connect

```bash
curl -i http://127.0.0.1:9108/readyz
```

- **HTTP 503** is expected during [initial sync](initial-sync.md). Leave the writer running so it keeps the unfinished build. If progress stops, check the [startup phase and role status](../reference/readiness.md#supervisor-endpoint-zinder-serve--zinder-index) and compare the reported heights with the node’s tip.
- **HTTP 200** with `status` set to `ready` means Zinder has caught up with your node. Once the node has also finished syncing, you can [check the network](../reference/integration-surfaces.md#lightwalletd-clients) and connect a local wallet to `127.0.0.1:9067` without TLS.

Both ports listen on this computer only. To serve another device, [set up TLS](exposing-over-tls.md) on the wallet port. Keep the operations port private.

### Connect a browser wallet

Set `ZINDER_LIGHTWALLETD__CORS_ORIGINS` to the wallet’s exact origin, including the port if it uses one, before starting Zinder. For example, run `export ZINDER_LIGHTWALLETD__CORS_ORIGINS=https://wallet.example.org` in the first terminal. Then [configure TLS and check the browser request](exposing-over-tls.md#enable-browser-clients).

<a id="choose-a-deployment"></a>

<a id="step-2-choose-how-to-run-it"></a>

## Choose how to run it

| You want to | Start here |
| --- | --- |
| Run a wallet server and its node on one computer | [Personal wallet server](#personal-node-compose) |
| Move from Go `lightwalletd` on an existing node | [Migrate from lightwalletd](migrating-from-lightwalletd.md) |
| Use an existing Zebra or Zakura node | [Testnet with Docker Compose](#quickstart-with-docker-compose) or [a Linux VM with systemd](deploying-on-a-vm.md) |
| Run one container with a persistent disk | [Single-volume container](deploying-single-volume.md) or [Kubernetes StatefulSet](deploying-single-volume.md#kubernetes-statefulset) |
| Run on Linux or Apple Silicon without Docker | [Standalone binary](deploying-on-a-vm.md#run-the-release-binary-without-docker) |
| Serve lightwalletd or native wallet queries across hosts | [PostgreSQL and object storage](shared-index.md#choose-a-preset) |

<a id="turnkey-and-cloud-deployments"></a>

## Turnkey and cloud deployments

Choose the deployment path that matches how you run nodes and scale readers:

- **One-command Docker Compose.** Use [Personal wallet server](#personal-node-compose) (`deploy/personal/compose.yaml`) to launch Zebra and Zinder together with HTTP Basic authentication and Zebra’s indexer gRPC listener enabled (`0.0.0.0:8155` by default). To attach to an existing node, use `deploy/docker-compose.yml` with the `mainnet` or `testnet` Zebra Basic-auth profiles (or `zakura-mainnet` and `zakura-testnet` for Zakura cookie auth; control tokens are generated automatically in named volumes). On a single host, terminate TLS directly on Zinder with a Compose override publishing `443:9067`, mounting your PEM files, and setting `ZINDER_LIGHTWALLETD__TLS__*` ([Serve TLS directly](exposing-over-tls.md#serve-tls-directly)). Add [NGINX](exposing-over-tls.md#production-proxy-setup) (`deploy/lightwalletd.nginx.conf`), Envoy Gateway API, or a Cloud LB (with [connection affinity](../architecture/service-operations.md#route-each-wallet-connection-to-one-reader) for multiple readers) when you need horizontal multi-reader scaling, per-IP edge rate limiting, or method filtering.
- **Kubernetes and GKE Autopilot (Helm).** Use the [`ZcashFoundation/zcash-stack`](https://github.com/ZcashFoundation/zcash-stack/tree/zf/charts/zcash-stack) Helm chart on the `zf` branch (which includes Zinder 1.0 support from [ZcashFoundation/zcash-stack#11](https://github.com/ZcashFoundation/zcash-stack/pull/11), alongside the standalone [Kubernetes StatefulSet](deploying-single-volume.md#kubernetes-statefulset) manifest). It supports deploying `zebra` alone, `zinder` alone against an existing node, separate `zebra` and `zinder` StatefulSets with Zebra HTTP Basic authentication, CSI `VolumeSnapshot` backups, and stateless PostgreSQL readers. It also includes GKE Autopilot sizing profiles with Gateway API and cert-manager.
- **Cloud fleet reference architecture.** For multi-region public serving without stateful reader disks, run one PostgreSQL writer uploading settled segments (`ZSHRNG01`, `ZSTSUP01`, and optional `ZSBLKB01`) to CDN-cached object storage, backed by regional stateless readers on Google Cloud Run behind an external load balancer (or on [Cloudflare Containers](../../deploy/cloudflare/README.md) for browser clients over gRPC-Web, because Cloudflare Container edge ingress forwards HTTP/1.1 rather than native HTTP/2 gRPC). Manage GCP VM and GKE Autopilot infrastructure declaratively with the [OpenTofu stacks](../../deploy/tofu/README.md) (`deploy/tofu/gcp-vm/` and `deploy/tofu/gke-autopilot/`) and `mise`, using your own project IDs, hostnames, protected state backend, and secret stores (enable the GCP Secret Manager API for `gcp-vm`; `systemctl restart` refreshes rotated credentials and renewed certificates in place, while updating bootstrap configuration replaces the VM and preserves its persistent data disk).

<a id="cloud-and-serverless-boundaries"></a>
<a id="stateless-readers-on-postgresql"></a>

### Share the index across hosts

RocksDB readers need the same local filesystem as the writer. For readers on separate hosts, [set up PostgreSQL and a private bucket](shared-index.md). Check [which APIs each preset serves](../features.md#deployment-profiles) before choosing a storage engine.

<a id="what-you-need"></a>

<a id="step-3-size-your-host"></a>

## Size your host

Allow enough disk for **both** [the archive node](#check-your-node) and Zinder.

After the first build, a pruned node can work if it retains blocks from one reorg window below the settled tip. Zinder skips a node that lacks this history at startup until the next restart. If the active node prunes too far, `/readyz` reports `node_retained_history_insufficient` and indexing pauses. Restore the required history or [switch to another node](../reference/configuration.md#the-node-sections).

If neither Zinder nor the node retains a transaction body, Zinder cannot return it. See [the history checks](../architecture/chain-ingestion.md#what-ingest-checks-before-it-writes).

### Private or standard Mainnet VM

Start with 8 vCPUs, 32 GiB of RAM, and a local SSD. The default AMD64 build requires x86-64-v3, ADX, and PCLMULQDQ. On older CPUs, use the `-portable` image or the baseline GNU/Linux archive. Both images include the same ARM64 binary.

<details>
<summary>CPU features and memory limits</summary>

Check `cpu_baseline` and `required_cpu_features` in the archive’s `BUILD-INFO.json`. Optimized wallet accumulators can use AVX-512F/VL. [Smaller hosts](bulk-catchup-resource-tuning.md#first-sync-on-fewer-than-8-logical-cpus) take longer to sync.

In a split deployment, allow 14 to 24 GiB for `zinder-index` during construction and at least 4 GiB for `zinder-serve`. For a single-volume container, start with 8 to 16 GB. If you use Linux fs-verity for settled segments, enable the `verity` feature on ext4.

</details>

### Public high-concurrency Mainnet endpoint

Start with 8 to 16 vCPUs and at least 64 GiB of RAM. Raise `DEPLOY_SERVE_MEMORY_LIMIT` above 32 GiB for busy endpoints. Zinder has no built-in per-IP request-rate or new-connection limit, so place an [edge proxy](exposing-over-tls.md#production-proxy-setup) in front (with [connection affinity](../architecture/service-operations.md#route-each-wallet-connection-to-one-reader) for multiple readers) when you need per-IP limits or horizontal multi-reader scaling, and check [block-range admission](../reference/configuration.md#wallet-block-range-admission).

<details>
<summary>Memory pressure and mempool traffic</summary>

The Compose reader limit defaults to `8g`. On systemd, use `MemoryMax`. Budget for the page cache as well as RocksDB. If `wait_timeout` refusals rise as disks saturate, check [segment memory use](../reference/metrics.md#storage) and increase the budget for frequently read blocks.

The explorer materializer shares the writer’s memory limit. On Linux it tries to set `oom_score_adj` to 1000 so that the kernel stops it first under memory pressure. The supervisor can then restart it. If the host refuses the change, look for `materializer_oom_score_unchanged`. To cap the materializer separately, [run it in its own service](deploying-on-a-vm.md#add-explorer-and-cipherscan).

To avoid polling the entire mempool on every block, [stream mempool events](../reference/configuration.md#block-fetch-and-mempool-streaming) from a node that supports the indexer gRPC API.

</details>

### Mainnet disk

Allow space for the peak of the first build, including temporary files. These estimates exclude the node’s own data.

| Preset | Free space for Zinder |
| --- | ---: |
| `light-wallet` | At least 45 GB |
| `wallet` | At least 120 GB |
| `explorer` with `--full-blocks` | At least 500 GB as a planning estimate |

<details>
<summary>How to size separate volumes and account for temporary files</summary>

The [Zebra](https://perf.zinder.zfnd.org/data/build.csv) and [Zakura](https://perf.zinder.zfnd.org/data/zakura-build.csv) builds at Mainnet height 3,593,347 peaked at 34.36 GB for `light-wallet` and 92.98 GB for `wallet` across the two nodes. The estimates allow about 30% for growth and peaks between samples. These [measurements](https://perf.zinder.zfnd.org/#method) exclude builds with less sort memory or full blocks.

For `wallet` on separate volumes, allow at least 79 GB for the wallet store and its temporary files. The projector creates `<wallet path>.projection-load-staging` beside the wallet store and removes it when construction completes.

Mount the wallet volume at a parent directory and set `wallet.path` to a subdirectory of it, such as a volume at `/var/lib/zinder-wallet` with `wallet.path = "/var/lib/zinder-wallet/wallet"`. A build creates its lock and staging beside `wallet.path` and then renames the new wallet onto it, so all of them must be on the same volume. The projector refuses a `wallet.path` that is itself a mount point with `WalletPathIsMountPoint` and leaves it unchanged. On Linux it also refuses with `MountTableUnavailable` when it cannot read `/proc/self/mountinfo`.

For a new or empty volume, mount it at the parent directory and set `wallet.path` to a subdirectory that does not exist yet. Don’t create that subdirectory. The build creates it, and refuses an existing directory with `PathNotFresh`.

A READY wallet already at the mount point still opens, but it can’t be rebuilt in place. To move it into a subdirectory of the same volume:

1. Stop the wallet projector and the wallet readers, `zinder-query` and `zinder-lightwalletd`. With Compose, stop `zinder-serve` and `zinder-index`. With a single `zinder serve` process, stop it.
2. Unmount the volume from `wallet.path` and mount it at an empty directory that will be its parent, such as `/var/lib/zinder-wallet`.
3. On the volume, create a `wallet` directory and move every other entry into it, except `lost+found`. The move stays on one volume, so it renames files rather than copying them.
4. Set `wallet.path` to the subdirectory, such as `/var/lib/zinder-wallet/wallet`, then start the projector and the readers.

Sample disk use throughout the build. The [`wallet_projection_construction_complete`](../reference/metrics.md#structured-logs) event sums each sorter’s peak in `peak_temporary_file_bytes`. These peaks may occur at different times and exclude the stores and staged SST files. The `wallet_projector.build.max_temporary_file_bytes_per_sorter` limit applies to one sorter, and several can run at once.

</details>

### Testnet and Regtest baselines

| Network | Suggested container memory (`zinder-index` / `zinder-serve`) | First sync notes |
| --- | --- | --- |
| **Testnet** | `12g` / `4g` | Fits within a few hours on SSD/NVMe. |
| **Regtest** | `4g` / `2g` | Minutes from genesis. |

<a id="what-you-deploy"></a>

## Processes and canonical ports

In `deploy/docker-compose.yml`, `zinder-index` (`zinder index`) writes the canonical and wallet stores while `zinder-serve` (`zinder serve --readers-only`) supervises the reader processes sharing the same volume and network namespace (`network_mode: "service:zinder-index"`). In a single-volume PaaS or `StatefulSet`, `zinder serve` supervises both writers and readers together. See the [architecture overview](../architecture/overview.md) for data flow.

| Command | Mainnet port | What listens there |
| --- | --- | --- |
| `zinder serve` | `9108` | Health, readiness, and metrics for the server |
| `zinder index` | `9105` | Health, readiness, and metrics for the writer |
| `zinder run lightwalletd` | `9067` | Lightwalletd over gRPC and gRPC-Web for all RocksDB presets |
| `zinder run query` | `9102` | [Native gRPC](../reference/integration-surfaces.md#match-your-client-to-the-server) for `wallet` and `explorer` |
| `zinder run explorer-query` | `9068` | `ExplorerQuery` gRPC for `explorer` |
| `zinder run cipherscan` | `9070` | Cipherscan REST and WebSocket for `explorer` |

When running individual roles directly via `zinder run <role>`, per-role standalone ops defaults remain `9105` (`ingest`), `9110` (`wallet-projector`), `9106` (`query`), `9107` (`lightwalletd`), `9069` (`explorer-query`), `9108` (`cipherscan`), and `9111` (`explorer-materializer`). The serving gRPC ports also serve `grpc.health.v1.Health` ([gRPC health](../reference/readiness.md#grpc-health)).

These are the **Mainnet** ports. The network profiles for `deploy/docker-compose.yml` add `+10000` on Testnet (for example, `19067`, `19068`, `19070`, `19102`, `19105`, and `19108`) and `+20000` on Regtest, and bind all six published ports to host loopback (`127.0.0.1`) only.

Compose also exposes these internal/observability ports:

| Port | Use | Host publication |
| --- | --- | --- |
| 9100 | Ingest control API (projector and readers) | Loopback inside the shared container network only (same on all networks). |
| 9101 | Projector control API | Loopback inside the shared container network only (same on all networks). |
| 9095 | Prometheus (`--profile observability`) | Loopback (`19095` Testnet, `29095` Regtest). |
| 3002 | Grafana (`--profile observability`) | Loopback (`13002` Testnet, `23002` Regtest). |

<a id="quickstart-with-docker-compose"></a>

## Testnet Docker Compose quickstart

Use this path to connect Zinder to an **existing, synced Testnet node**. You need Docker Engine with Compose v2, Git, `curl`, and `grpcurl`.

If you don’t have a node, [start Zebra and Zinder together](#run-the-personal-server-on-testnet). To try the API alone, [query the public server](../reference/public-endpoints.md#read-the-latest-block-on-testnet).

1. **Check the node and network.** Verify that the node follows [public Testnet after NU8](upgrading-the-node.md#public-testnet-after-nu8) and that your Zinder release can decode its blocks. A node can report a tip on the wrong fork.

   The [Zebra Testnet profile](../../deploy/profiles/testnet/deploy.env) connects to `http://zebra:18232` on the `z3-testnet` network. [Set up Basic authentication](deploying-on-a-vm.md#connect-to-an-existing-zebra-node) with the username `zinder`. Export the matching password as `ZINDER_NODE__AUTH__PASSWORD` before running Compose. If you already use Z3, check its other clients before changing how Zebra authenticates them.

   ```bash
   docker network inspect z3-testnet --format '{{.Name}}'
   ```

   For Zakura, follow [Attach a Zakura node](deploying-on-a-vm.md#attach-a-zakura-node) instead. Use `deploy/profiles/zakura-testnet/deploy.env` for every Compose command below.

2. **Check out the matching Zinder release.** Replace `vX.Y.Z` here and in step 4 with the same tag.

   ```bash
   git clone https://github.com/ZcashFoundation/zinder.git
   cd zinder
   git checkout vX.Y.Z
   ```

3. **Control tokens (automatic by default).** When `DEPLOY_CONTROL_SECRETS_DIR` is unset, `state-init` idempotently generates 32-byte hex `ingest.token` and `checkpoint.token` files inside two separate named Docker volumes (`control-ingest` and `control-checkpoint`) so `zinder-serve` never sees `checkpoint.token`. If you prefer host-managed token files, create them and set `DEPLOY_CONTROL_SECRETS_DIR=/etc/zinder/control-secrets` in your `deploy.env`:

   ```bash
   sudo install -d -o root -g 10001 -m 0750 /etc/zinder/control-secrets
   head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n' | sudo install -o root -g 10001 -m 0440 /dev/stdin /etc/zinder/control-secrets/ingest.token
   head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n' | sudo install -o root -g 10001 -m 0440 /dev/stdin /etc/zinder/control-secrets/checkpoint.token
   ```

4. **Pull the signed image and start Zinder.** Add `-portable` to the tag for baseline x86-64. Keep `--no-build` to use the published image. The default preset is `wallet`. To change it, set `ZINDER_DEPLOYMENT__PRESET` in the matching `zinder.env`. The optional `--profile observability` adds Prometheus on `19095` and Grafana on `13002`.

   ```bash
   export DEPLOY_VERSION=vX.Y.Z
   docker compose --env-file deploy/profiles/testnet/deploy.env \
     -f deploy/docker-compose.yml pull
   docker compose --env-file deploy/profiles/testnet/deploy.env \
     -f deploy/docker-compose.yml up -d --no-build
   ```

   Compose runs `state-init` to set `/var/lib/zinder` ownership to `10001:10001`, then starts `zinder-index`. The index health check probes `/readyz`. Once the writers report ready, Compose starts the `zinder-serve` container, which runs `zinder serve --readers-only` with the same volume and network namespace. See [Initial sync](initial-sync.md#start-and-watch-the-sync) for the order in which the supervisor starts individual roles.

   The index health check allows 24 hours for first startup by default. Set `DEPLOY_INDEX_HEALTH_START_PERIOD` in the Compose env file if your build needs more time. If Compose exits because the index is still syncing, leave `zinder-index` running, wait for its `/readyz` to return HTTP 200, then rerun the same `up` command to start the readers.

5. Check `/healthz` and `/readyz` on `zinder-index` and `zinder-serve` (`{"status":"ready",...}` once serving, or HTTP 503 while syncing):

   ```bash
   curl -fsS http://127.0.0.1:19105/readyz   # zinder-index (ingest + projector)
   curl -fsS http://127.0.0.1:19108/readyz   # zinder-serve (readers)
   ```

6. **Check the wallet connection.** For every preset, confirm that `chainName` is `test` and `blockHeight` is close to your node’s tip.

   ```bash
   grpcurl -plaintext -d '{}' 127.0.0.1:19067 \
     cash.z.wallet.sdk.rpc.CompactTxStreamer/GetLightdInfo
   ```

   With `wallet` or `explorer`, also check the native service.

   ```bash
   grpcurl -plaintext -d '{}' 127.0.0.1:19102 \
     zinder.v1.chain.ChainIndex/ServerInfo
   ```

   Look for `zcash-testnet` in `info.common.network` and [check that your client supports the server’s contract revision](../reference/integration-surfaces.md#match-your-client-to-the-server).

### Build from source

To run an unreleased checkout instead of published images, leave `DEPLOY_VERSION` unset (export `DEPLOY_PASTA_ASM=0` only if building for an `x86-64-v3` CPU without `ADX` such as Haswell, plus `DEPLOY_X86_64_CPU_BASELINE=x86-64` for pre-Haswell CPUs without `AVX2`) and run:

```bash
docker compose --env-file deploy/profiles/testnet/deploy.env \
  -f deploy/docker-compose.yml up -d --build
```

## Which wallets an endpoint can serve

Start with the `wallet` preset and [history from block 1](#history-from-block-1). The table shows what to test before you [claim support for a wallet release](../reference/lightwalletd-compatibility.md#claim-boundary). If you run Zallet, enable full blocks before the first build.

| Wallet | What to check during a restore |
| --- | --- |
| ZODL | Test the Android and iOS releases separately. Slipstream reads subtree roots at startup and requests tree states at batch boundaries. Check [tree-state coverage](#tree-state-coverage) and [transparent UTXO streaming](../reference/lightwalletd-compatibility.md#getaddressutxos-and-getaddressutxosstream). |
| Vizor | Restore from a height between wallet checkpoints. Verify subtree roots and tree states, then test [private queries](private-wallet-lookup.md) separately from direct address lookups. |
| Zkool | Try an account with several transparent addresses. Discovery requests history for each address. Enable [full blocks](#retained-transaction-bodies) for local transaction details. Test hardware signing separately. |
| Zingo | Start one block before the wallet birthday and check `GetBlockRangeNullifiers` and transparent history. |
| Edge | Check unspent outputs and `GetTaddressTxids` with an address that has received and spent funds. |
| Wallets using librustzcash | Check that the wallet can rescan from NU6.3 activation when it needs to backfill Ironwood history. |
| Zallet | [Match the native API version](../reference/integration-surfaces.md#match-your-client-to-the-server). Zallet scans full blocks and rejects an index built without `--full-blocks`. |

### Serving mode

`wallet` serves transparent indexes locally; `light-wallet` forwards them to
the node. Both need a node for broadcasts and unretained transaction bodies
([node-forwarded reads](../reference/lightwalletd-compatibility.md#node-forwarded-reads)).

### History from block 1

Wallet-facing presets refuse stores that start above block 1 (including
checkpointed edge snapshots; see
[ADR-0014](../adrs/0014-consumer-neutral-wallet-data-plane.md) decision 3).
Rebuild from block 1 if a store lacks early history.

### Tree-state coverage

A restore can start between checkpoints. After `/readyz` returns HTTP 200, check how much of the chain has the tree states your wallet needs.

On RocksDB, read the [coverage gauge](../reference/metrics.md#following-the-chain) `zinder_ingest_tree_state_densification_complete` from `zinder serve` or, on a split deployment, `zinder index`.

| Gauge | Meaning |
| --- | --- |
| `1` | The pass confirmed the selected checkpoints in every complete batch through the last settled tip it checked. The default selects every block. A sparse selection still leaves gaps. |
| `0` | The check is running or has found work to do. [Check progress](../reference/metrics.md#following-the-chain) before sending wallets here. |
| Missing | Check the scrape, the writer logs, and the [checkpoint settings](../reference/configuration.md#tree-checkpoints). The series can be absent if the pass is disabled or cannot start. |

### Transparent reads

Use `wallet` for Zingo, Edge, Zkool, and Slipstream. With `light-wallet`, the node handles transparent lookups. Long address histories can reach the 60-second deadline and return `DEADLINE_EXCEEDED` ([ADR-0023](../adrs/0023-deployment-profiles.md) decision 4).

### Retained transaction bodies

Add `--full-blocks` before first sync to serve mined transaction bodies locally
instead of forwarding `GetTransaction` reads to `[node]` (changing retention
requires a rebuild).

### Node failover

`light-wallet` accepts exactly one `[node]` and rejects `[node_fallbacks.N]`.
Prefer `wallet` with `[node_fallbacks.N]` for high availability across
upgrades (see [Deploying on a VM](deploying-on-a-vm.md)).

## Before you expose it

For single-host deployments, configure [built-in PEM TLS](exposing-over-tls.md#serve-tls-directly) on Zinder. Put an edge proxy ([NGINX](exposing-over-tls.md#production-proxy-setup), Envoy Gateway API, or a Cloud LB, with [connection affinity](../architecture/service-operations.md#route-each-wallet-connection-to-one-reader) for multiple readers) in front when you need horizontal multi-reader scaling, per-IP edge rate limiting, method filtering, per-client authentication, or Cipherscan REST. Keep operational, control, and observability ports private. [Exposing over TLS](exposing-over-tls.md) and [Security boundary](../architecture/service-operations.md#security-boundary).

## What happens next

- Let the first build finish before restarting the writer. A restart discards the unfinished build.
- Follow construction progress and phases in [Initial sync](initial-sync.md) and `/readyz` causes in [Readiness](../reference/readiness.md).
- For production VM setup with systemd, failover nodes, indexer mTLS, or Explorer, continue to [Deploying on a VM](deploying-on-a-vm.md).
