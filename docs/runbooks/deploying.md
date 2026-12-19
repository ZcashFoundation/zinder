<a id="deploying-zinder"></a>

# Deploy Zinder on one host

<!-- description: Run a wallet server with a synced Zcash node. Choose a preset, check how much disk space you need, and verify that the server is ready. -->

If you already run an archive Zebra node, [start a personal wallet server](#personal-node-compose) on the same machine. For a payment app or an explorer, [choose a preset](#step-1-choose-a-preset) before the first sync. To serve wallets from several hosts, [share an index](shared-index.md).

**Check your node before you start.** Confirm that it [supports Mainnet](upgrading-the-node.md#check-mainnet-support) or [follows the correct Testnet chain](upgrading-the-node.md#public-testnet-after-nu8).

Zinder is in alpha. Pin an exact release, [match your client to the server](../reference/integration-surfaces.md#match-your-client-to-the-server), and [check the upgrade plan](upgrading-zinder.md) before upgrading.

<a id="personal-node-compose"></a>

<a id="run-a-personal-node-with-docker-compose"></a>

## Run a personal wallet server

Use `light-wallet` with a synced archive Zebra node that indexes transparent addresses. For Docker Compose with a separately managed node, follow [the VM guide](deploying-on-a-vm.md).

**Check the Zebra image in your Compose file.** Release bundles through v0.44.0 pin Zebra 7.3.0. Don’t start a new sync with it. It stops after [Mainnet block 3,676,768](upgrading-the-node.md#check-mainnet-support) and follows the wrong [Testnet chain after NU8](upgrading-the-node.md#public-testnet-after-nu8). If you already use it, keep your volumes and [check the node upgrade steps](upgrading-the-node.md) before restarting.

### Start Zinder with an existing node

Install the [release binary](deploying-on-a-vm.md#run-the-release-binary-without-docker) and put `zinder` on your path. Allow at least [45 GB for Zinder](#mainnet-disk) in addition to the node. This example uses Mainnet, Zebra’s local JSON-RPC port, and cookie authentication. Replace the cookie path with the path your node uses. Start with a new data directory.

```bash
export ZINDER_NETWORK__NAME=zcash-mainnet
export ZINDER_NODE__JSON_RPC_ADDR=http://127.0.0.1:8232
export ZINDER_NODE__AUTH__METHOD=cookie
export ZINDER_NODE__AUTH__PATH=/path/to/zebra/.cookie
zinder serve --preset light-wallet --data-dir "$HOME/zinder-mainnet"
```

In another terminal, check when the server is ready.

```bash
curl -i http://127.0.0.1:9108/readyz
```

- **HTTP 503** is expected during [initial sync](initial-sync.md). Leave the writer running. Restarting it discards the unfinished build. If progress stops, check `phase` and the node’s tip.
- **HTTP 200** with `status` set to `ready` means you can [check the network](../reference/integration-surfaces.md#lightwalletd-clients) and connect a local wallet to `127.0.0.1:9067` without TLS.

Both ports listen on this computer only. To serve another device, [set up TLS](exposing-over-tls.md) on the wallet port. Keep the operations port private. To stop the server, press Ctrl+C in the first terminal. Use the same settings and directory to restart it.

### Connect a browser wallet

Set `ZINDER_LIGHTWALLETD__CORS_ORIGINS` to the wallet’s exact origin, including the port if it uses one, before starting Zinder. For example, run `export ZINDER_LIGHTWALLETD__CORS_ORIGINS=https://wallet.example.org` in the first terminal. Then [configure TLS and check the browser request](exposing-over-tls.md#enable-browser-clients).

<a id="choose-a-profile"></a>
<a id="step-1-choose-a-preset"></a>

## Choose a preset

Set `--preset` on the command line or `ZINDER_DEPLOYMENT__PRESET` in the environment. Check [your wallet’s requirements](#which-wallets-an-endpoint-can-serve) before the first sync.

| On one host with RocksDB | What you get |
| --- | --- |
| `light-wallet` | The lightwalletd API. Zinder forwards transparent address requests to a node with address indexes. The [personal wallet server](#personal-node-compose) uses this preset. |
| `wallet` (default) | Lightwalletd, local transparent indexes, and the [native wallet API](../reference/integration-surfaces.md#match-your-client-to-the-server). |
| `explorer` | Everything in `wallet` plus `ExplorerQuery`, materialized views for analytics, and the Cipherscan adapter. Some queries need [the views to catch up](../architecture/explorer-plane.md). |

**Decide whether to keep full blocks before the first sync.** By default Zinder fetches mined transaction bodies from the node and checks them against the index. Add `--full-blocks` to store blocks and transaction bodies locally. Changing retention later requires a rebuild. See [disk requirements](#mainnet-disk) and [deployment settings](../reference/configuration.md#deployment-profiles).

Use the `wallet` preset for public Slipstream endpoints. See [UTXO streaming and tip consistency](../reference/lightwalletd-compatibility.md#getaddressutxos-and-getaddressutxosstream).

Follow [initial sync](initial-sync.md) to check progress and [tune the build](bulk-catchup-resource-tuning.md) for your hardware.

### Wallet verification

A wallet can check a [historical tree state](../architecture/wallet-data-plane.md#verify-a-historical-tree-state) against a later block it trusts. Set `ZINDER_STORAGE__LIGHT_CLIENT_PROOFS=true` on the writer before indexing from genesis. For [authenticated shielded scans](../reference/verified-scans.md), enable `--full-blocks` as well.

Choose a preset that serves [`ChainIndex`](../reference/configuration.md#deployment-profiles). Changing either storage setting requires a rebuild.

<a id="choose-a-deployment"></a>

<a id="step-2-choose-how-to-run-it"></a>

## Choose how to run it

| You want to | Start here |
| --- | --- |
| Run a wallet server on the same computer as your node | [Personal wallet server](#personal-node-compose) |
| Use an existing Zebra or Zakura node | [Testnet with Docker Compose](#quickstart-with-docker-compose) or [a Linux VM with systemd](deploying-on-a-vm.md) |
| Run one container with a persistent disk | [Single-volume container](deploying-single-volume.md) or [Kubernetes StatefulSet](deploying-single-volume.md#kubernetes-statefulset) |
| Run on Linux or Apple Silicon without Docker | [Standalone binary](deploying-on-a-vm.md#run-the-release-binary-without-docker) |
| Scale lightwalletd readers across hosts | [PostgreSQL and object storage](shared-index.md) |

<a id="cloud-and-serverless-boundaries"></a>
<a id="stateless-readers-on-postgresql"></a>

### Share the index across hosts

RocksDB readers need the same local filesystem as the writer. For readers on separate hosts, [set up PostgreSQL and a private bucket](shared-index.md). Check [which APIs each preset serves](../features.md#deployment-profiles) before choosing a storage engine.

<a id="what-you-need"></a>

<a id="step-3-size-your-host"></a>

## Size your host

The first build needs an archive node on the same network and enough disk for **both** the node and Zinder. Check [Mainnet support](upgrading-the-node.md#check-mainnet-support). For Zakura, build the node without fast sync. Fast sync omits the per-height commitment trees before the last checkpoint. For Testnet, [check the network upgrade first](upgrading-the-node.md#public-testnet-after-nu8).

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

Start with 8 to 16 vCPUs and at least 64 GiB of RAM. Raise `DEPLOY_SERVE_MEMORY_LIMIT` above 32 GiB for busy endpoints. Set request and connection limits at the [TLS proxy](exposing-over-tls.md) and check [block-range admission](../reference/configuration.md#wallet-block-range-admission).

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

1. Stop the wallet projector and the wallet readers, `zinder-query` and `zinder-lightwalletd`. With Compose, stop `zinder-serve` and `zinder-index`.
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

| Surface / Supervisor | Mode / Role | Mainnet port | Notes |
| --- | --- | --- | --- |
| `zinder serve` ops | Supervisor `/healthz`, `/readyz`, `/metrics` | `9108` | Default ops listener for `zinder serve` |
| `zinder index` ops | Writer supervisor `/healthz`, `/readyz`, `/metrics` | `9105` | Default ops listener for `zinder index` (and standalone `zinder-ingest`) |
| `zinder-lightwalletd` | lightwalletd `CompactTxStreamer` gRPC + gRPC-Web | `9067` | All presets |
| `zinder-query` | [Native gRPC](../reference/integration-surfaces.md#match-your-client-to-the-server) | `9102` | `wallet` and `explorer` presets |
| `zinder-explorer-query` | `ExplorerQuery` gRPC | `9068` | `explorer` preset |
| `zinder-cipherscan` | Cipherscan-compatible REST & WebSocket | `9070` | `explorer` preset |

When running individual roles directly via `zinder run <role>`, per-role standalone ops defaults remain `9105` (`ingest`), `9110` (`wallet-projector`), `9106` (`query`), `9107` (`lightwalletd`), `9069` (`explorer-query`), `9108` (`cipherscan`), and `9111` (`explorer-materializer`). The serving gRPC ports also serve `grpc.health.v1.Health` ([gRPC health](../reference/readiness.md#grpc-health)).

These are the **Mainnet** ports. The shipped Compose env files add `+10000` on Testnet (for example, `19067`, `19068`, `19070`, `19102`, `19105`, and `19108`) and `+20000` on Regtest, and bind all six published ports to host loopback (`127.0.0.1`) only.

Compose also exposes these internal/observability ports:

| Port | Use | Host publication |
| --- | --- | --- |
| 9100 | Ingest control API (projector and readers) | Loopback inside the shared container network only (same on all networks). |
| 9101 | Projector control API | Loopback inside the shared container network only (same on all networks). |
| 9095 | Prometheus (`--profile observability`) | Loopback (`19095` Testnet, `29095` Regtest). |
| 3002 | Grafana (`--profile observability`) | Loopback (`13002` Testnet, `23002` Regtest). |

<a id="quickstart-with-docker-compose"></a>

## Testnet Docker Compose quickstart

Use this path to connect Zinder to an **existing, synced Testnet node**. You need Docker Engine with Compose v2, Git, `curl`, and `grpcurl`. To try the API alone, [query the public server](../reference/public-endpoints.md#read-the-latest-block-on-testnet).

1. **Check the node and network.** Verify that the node follows [public Testnet after NU8](upgrading-the-node.md#public-testnet-after-nu8) and that your Zinder release can decode its blocks. A node can report a tip on the wrong fork.

   For Zebra, the [Testnet profile](../../deploy/profiles/testnet/deploy.env) expects the [Z3](https://github.com/ZcashFoundation/z3) network `z3-testnet`, the cookie volume `z3-testnet-cookie`, and RPC at `http://zebra:18232`. These commands check that the network and volume exist.

   ```bash
   docker network inspect z3-testnet --format '{{.Name}}'
   docker volume inspect z3-testnet-cookie --format '{{.Name}}'
   ```

   For Zakura, follow [Attach a Zakura node](deploying-on-a-vm.md#attach-a-zakura-node) instead. Use `deploy/profiles/zakura-testnet/deploy.env` for every Compose command below.

2. **Check out the matching Zinder release.** Replace `vX.Y.Z` here and in step 4 with the same tag.

   ```bash
   git clone https://github.com/ZcashFoundation/zinder.git
   cd zinder
   git checkout vX.Y.Z
   ```

3. **Create control tokens on a new host.** If the deployment already has tokens, keep them.

   ```bash
   sudo install -d -o root -g 10001 -m 0750 /etc/zinder/control-secrets
   head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n' | sudo install -o root -g 10001 -m 0440 /dev/stdin /etc/zinder/control-secrets/ingest.token
   head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n' | sudo install -o root -g 10001 -m 0440 /dev/stdin /etc/zinder/control-secrets/checkpoint.token
   ```

4. **Pull the signed image and start Zinder.** Add `-portable` to the tag for baseline x86-64. Keep `--no-build` to use the published image. The default profile is `wallet`. To change it, set `ZINDER_DEPLOYMENT__PRESET` in the matching `zinder.env`. The optional `--profile observability` adds Prometheus on `19095` and Grafana on `13002`.

   ```bash
   export DEPLOY_VERSION=vX.Y.Z
   docker compose --env-file deploy/profiles/testnet/deploy.env \
     -f deploy/docker-compose.yml pull
   docker compose --env-file deploy/profiles/testnet/deploy.env \
     -f deploy/docker-compose.yml up -d --no-build
   ```

   Compose runs `state-init` to set `/var/lib/zinder` ownership to `10001:10001`, then starts `zinder-index`. The index health check probes `/readyz`. Once the writers report ready, Compose starts `zinder-serve --readers-only` in the shared volume and network namespace. See [Initial sync](initial-sync.md#start-and-watch-the-sync) for the order in which the supervisor starts individual roles.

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

Use this table to choose what to test. Before advertising support, [verify the exact wallet release](../reference/lightwalletd-compatibility.md#claim-boundary) on your network, including first sync and restore. Zallet requires full blocks from the first build.

<details>
<summary>Which configuration to test with each wallet</summary>

| Wallet | Configuration to test | Wallet behavior behind it |
| --- | --- | --- |
| ZODL Android | `wallet`, [complete history](#history-from-block-1), [tree-state coverage](#tree-state-coverage) | Fetches subtree roots before it processes blocks and a tree state for each block batch (`CompactBlockProcessor.kt`). |
| ZODL iOS | Same as ZODL Android | Requests tree states at chunk boundaries through Slipstream (`scheduler.rs`) and fetches transactions to enhance them (`BlockEnhancer.swift`). |
| Slipstream | Same as ZODL Android | Reads subtree roots from index 0 on restore (`engine.rs`), and its follow passes refresh transparent UTXOs and history (`transparent.rs`, `enhance.rs`). |
| Vizor | Same as ZODL Android | Calls the same tree-state and subtree-root methods in its sync engine (`sync_engine/lwd.rs`). |
| Wallets built on librustzcash | `wallet` with complete history | Ironwood backfill requeues scanning from the NU6.3 activation (librustzcash issue 3176), so the endpoint needs history from block 1. |
| Zingo (zingolib) | `wallet` with complete history | Calls `GetBlockRangeNullifiers` (`fetch.rs`) and starts a first sync from the block before the wallet birthday (`sync.rs`). Its sync is transparent-heavy. |
| Edge | `wallet` | Reads UTXOs and `GetTaddressTxids` on its live path (`fetch.rs`). |
| Zkool | `wallet`, plus `--full-blocks` for Ledger signing | Sends one `GetTaddressTxids` per address during gap-limit discovery and calls `GetTransaction` (`lwd.rs`, `transparent.rs`). |
| Zallet | `wallet` with `--full-blocks` from the first build (hard requirement) | Scans full blocks through the native API (`steps.rs`) and refuses a store without them (`chain.rs`). [Match the native service version](../reference/integration-surfaces.md#match-your-client-to-the-server). |

The file names point into each wallet’s repository.

</details>

### Serving mode

Both presets read compact blocks, tree states, and subtree roots locally. `wallet` also indexes transparent addresses locally. `light-wallet` forwards those lookups to the node. Broadcasts still need a node, as do reads of transaction bodies you did not retain. See [which requests reach the node](../reference/lightwalletd-compatibility.md#node-forwarded-reads).

### History from block 1

A wallet-facing endpoint keeps all history from block 1, never a checkpoint start. A transaction at any height can spend an output created earlier, and wallets restore from old birthdays, so a store that starts later cannot answer them. On such a store, a `GetTransaction` mempool miss returns `FAILED_PRECONDITION`, and a request for a subtree root completed before the retained history returns `NOT_FOUND` unless the store was built with the complete root prefix. These errors end restores in Slipstream, ZODL, and Zingo.

Check the start of the history before serving wallets.

- Ingest rejects `ingest.run_overrides.checkpoint_height` and refuses an existing store whose history starts after block 1.
- The wallet-facing readers, `zinder-query` and `zinder-lightwalletd`, refuse to serve a store that starts later.
- Edge-snapshot bootstrap refuses a snapshot whose first retained block is above block 1. Bootstrap only from a snapshot whose history starts at block 1.

Following the chain cannot repair omitted history, so rebuild the store. [ADR-0014](../adrs/0014-consumer-neutral-wallet-data-plane.md) decision 3 records this contract. Only a hand-configured deployment with no preset can open a checkpointed store, and it is not wallet-facing.

### Tree-state coverage

Do not advertise the endpoint until `zinder_ingest_tree_state_densification_complete` is `1` and `/readyz` returns `200`. A reader reports ready while tree-state coverage is incomplete. Until the pass confirms coverage, a tree state at a height without a stored checkpoint can be rebuilt by replaying up to 99 blocks, and concurrent restores slow down sharply. [ADR-0016](../adrs/0016-wallet-serving-readiness.md) records the measurement.

- The gauge is `1` when every settled stride satisfies the configured checkpoint selection, which is every block by default. It does not show that a deployment configured for sparse checkpoints is dense.
- Scrape the gauge from the ingest `/metrics` endpoint, which is `zinder serve` in a single-volume deployment or `zinder index` in a split one.
- The gauge reads `0` until a confirmation scan finishes. The scan takes longest on a dense Mainnet store with no saved watermark.
- By default, the `wallet` preset stores a checkpoint at every height during construction, and the `explorer` preset constructs sparse checkpoints and fills them in the background, so expect a longer wait there.
- The gauge is absent when densification is disabled or when ingest control is not configured. [Metrics](../reference/metrics.md#following-the-chain) describes the series.

### Transparent reads

Zingo, Edge, Zkool, and Slipstream follow passes read transparent history and UTXOs. Use `wallet`, which answers these reads from the local wallet projection. `light-wallet` forwards them to one node, and a forwarded address-history request that runs past 60 seconds ends with `DEADLINE_EXCEEDED`. [ADR-0023](../adrs/0023-deployment-profiles.md) decision 4 records the measured cost on a busy address.

### Retained transaction bodies

Without `--full-blocks`, `wallet` and `light-wallet` fetch mined transaction bodies from the `[node]` for `GetTransaction`. `wallet` also fetches the bodies of address-history rows from it. Zkool Ledger signing and Zingo cover requests call `GetTransaction` often, so their requests wait for those forwarded reads. Add `--full-blocks` to serve these bodies locally. `light-wallet` still forwards its address methods. Retention is fixed when the store is built, so choose it before the first sync. A change needs a rebuild, as [Step 1](#choose-a-profile) explains.

### Node failover

`light-wallet` requires exactly one `[node]` and rejects `[node_fallbacks.N]`. Every forwarded read and every broadcast depends on that node, and each forwarded read first checks that the node's network-upgrade schedule matches the served one. For an endpoint that must stay available through a network upgrade such as NU7 activation, prefer `wallet` with `[node_fallbacks.N]`. It answers transparent reads locally and fails a broadcast over to the fallbacks. See [Deploying on a VM](deploying-on-a-vm.md) for the fallback settings.

## Before you expose it

Configure [built-in PEM TLS](../reference/configuration.md#public-grpc-tls)
or terminate TLS at your proxy before exposing a public gRPC listener. Use an
edge proxy for Cipherscan REST and per-client authentication, rate limits, and
connection limits. Keep operational, control, and observability ports private.
[Exposing over TLS](exposing-over-tls.md) and [Security boundary](../architecture/service-operations.md#security-boundary).

## What happens next

- Let the first build finish before restarting the writer. A restart discards the unfinished build.
- Follow construction progress and phases in [Initial sync](initial-sync.md) and `/readyz` causes in [Readiness](../reference/readiness.md).
- For production VM setup with systemd, failover nodes, indexer mTLS, or Explorer, continue to [Deploying on a VM](deploying-on-a-vm.md).
