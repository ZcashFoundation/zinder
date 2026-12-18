# Deploying Zinder

<!-- description: Run a wallet server with a synced Zcash node. Choose a preset, check how much disk space you need, and verify that the server is ready. -->

To connect a wallet without installing anything, [use a public server](../reference/public-endpoints.md). If you run a synced node, [start a local wallet server](#personal-node-compose). For an app or a hosted service, [choose a preset](#step-1-choose-a-preset).

**Check your node before you start.** Confirm that it [supports Mainnet](upgrading-the-node.md#check-mainnet-support) or [follows the correct Testnet chain](upgrading-the-node.md#public-testnet-after-nu8).

Zinder is in alpha. Pin an exact release, [match your client to the server](../reference/integration-surfaces.md#match-your-client-to-the-server), and [check whether you need a fresh index](deploying-on-a-vm.md#upgrade-restart-and-roll-back) before upgrading.

<a id="choose-a-profile"></a>

## Step 1: Choose a preset

Choose for the data your clients need. Set `--preset` on the command line or `ZINDER_DEPLOYMENT__PRESET` in the environment. Every preset indexes the chain from block 1. Check [your wallet’s requirements](#which-wallets-an-endpoint-can-serve) before the first sync.

| On one host with RocksDB | What you get |
| --- | --- |
| `light-wallet` | The lightwalletd API. Zinder forwards transparent address requests to a node with address indexes. The [personal wallet server](#personal-node-compose) uses this preset. |
| `wallet` (default) | Lightwalletd, local transparent indexes, and the [native wallet API](../reference/integration-surfaces.md#match-your-client-to-the-server). |
| `explorer` | Everything in `wallet` plus `ExplorerQuery`, materialized views for analytics, and the Cipherscan adapter. Some queries need [the views to catch up](../architecture/explorer-plane.md). |

The `light-wallet` preset also serves native `ChainIndex` queries on [PostgreSQL](#stateless-readers-on-postgresql). On RocksDB it serves only lightwalletd.

**Decide whether to keep full blocks before the first sync.** By default Zinder fetches mined transaction bodies from the node and checks them against the index. Add `--full-blocks` to store blocks and transaction bodies locally. Changing retention later requires a rebuild. See [disk requirements](#mainnet-disk) and [deployment settings](../reference/configuration.md#deployment-profiles).

Use the `wallet` preset for public Slipstream endpoints. See [UTXO streaming and tip consistency](../reference/lightwalletd-compatibility.md#getaddressutxos-and-getaddressutxosstream).

First sync time depends on writer cores, node throughput, and disk speed; see [Initial sync](initial-sync.md) and [Bulk catch-up resource tuning](bulk-catchup-resource-tuning.md).

### Wallet verification

A wallet can check a [historical tree state](../architecture/wallet-data-plane.md#verify-a-historical-tree-state) against a later block it trusts. Set `ZINDER_STORAGE__LIGHT_CLIENT_PROOFS=true` on the writer before indexing from genesis. To let wallets [verify shielded scans](../architecture/wallet-data-plane.md#authenticate-a-shielded-scan) too, also enable `--full-blocks` before the build.

Serve these requests through [`ChainIndex`](../reference/configuration.md#deployment-profiles) with `wallet` or `explorer` on RocksDB, or `light-wallet` on PostgreSQL. Changing either storage setting requires a rebuild.

<a id="choose-a-deployment"></a>

## Step 2: Choose how to run it

| You want to | Start here |
| --- | --- |
| Run a wallet server on the same computer as your node | [Personal wallet server](#personal-node-compose) |
| Use an existing Zebra or Zakura node | [Testnet with Docker Compose](#quickstart-with-docker-compose) or [a Linux VM with systemd](deploying-on-a-vm.md) |
| Run one container with a persistent disk | [Single-volume container](deploying-single-volume.md) or [Kubernetes StatefulSet](deploying-single-volume.md#kubernetes-statefulset) |
| Run on Linux or Apple Silicon without Docker | [Standalone binary](deploying-on-a-vm.md#run-the-release-binary-without-docker) |
| Scale lightwalletd readers across hosts | [PostgreSQL and object storage](#stateless-readers-on-postgresql) |

<a id="cloud-and-serverless-boundaries"></a>

### Cloud and serverless boundaries

A `rocksdb` deployment cannot spread readers across hosts. The shipped [deploy/kubernetes/statefulset.yaml](../../deploy/kubernetes/statefulset.yaml) runs `replicas: 1` against a single `ReadWriteOnce` PVC mounted at `/var/lib/zinder` with `fsGroup: 10001`, because writer primaries and RocksDB secondaries share one local POSIX filesystem. To run readers on several hosts, in a multi-replica Kubernetes `Deployment`, or on a diskless platform such as Google Cloud Run, use the `postgres` topology ([ADR-0004](../adrs/0004-storage-and-deployment-topologies.md)).

<a id="stateless-readers-on-postgresql"></a>

### Stateless readers on PostgreSQL

The Zcash Foundation runs its public `light-wallet` endpoints this way. The [PostgreSQL benchmark qualification](../adrs/0004-storage-and-deployment-topologies.md#decision) is still open. Check your own load and recovery requirements before sizing a fleet.

With `storage.engine = "postgres"` (`ZINDER_STORAGE__ENGINE=postgres`), readers keep no local state. You can replace and scale them one at a time. Rolling upgrades require compatible layouts. For a [canonical rebuild](../architecture/storage-backend.md#postgresql-engine), switch all readers and the writer together during a maintenance window.

A `postgres` deployment has these parts:

- **One writer:** `zinder index` with `ZINDER_STORAGE__POSTGRES__WRITE_URL`. A lease in the database fences the writer, so only one writer commits at a time.
- **Stateless readers:** `zinder serve --readers-only` with `ZINDER_STORAGE__POSTGRES__READ_URL`. Zinder refuses `zinder serve` without `--readers-only` on `postgres`.
- **PostgreSQL:** canonical rows, the live tail, mempool state, and published fees. Readers can read from a physical read replica; [Storage backend](../architecture/storage-backend.md#postgresql-engine) describes how readers admit a replica.
- **Settled-segment store:** immutable settled segments in S3-compatible object storage, such as Cloudflare R2 (`ZINDER_STORAGE__SEGMENT_STORE__*`). The writer uploads each segment before it commits the segment's catalog row, and readers verify every segment against that row.
- **Node:** the writer follows an archive node. Readers also need `ZINDER_NODE__JSON_RPC_ADDR`, because `light-wallet` readers send transactions and forward transparent address reads to the node.

To restart the writer immediately after an unclean stop, set
`ZINDER_STORAGE__POSTGRES__WRITER_ID=index-0` on `zinder index` and keep
that name across replacements. Give independent writers distinct names.
A process that starts with the same name can take the lease from a running
writer. Without a configured name, a restart may need to wait up to 30
seconds for the previous lease to expire.

If ingest logs `postgres_writer_reconnecting`, check connectivity to the
write endpoint. Leave ingest running while PostgreSQL recovers. Check that
`/readyz` recovers and that the visible tip advances when the node publishes
another block. If ingest exits with a lost fence, check for a competing
writer before restarting it. See [PostgreSQL engine](../architecture/storage-backend.md#postgresql-engine).

**Before restarting a writer**, confirm that a populated store still has its `store_metadata` row. If it is missing, keep the writer stopped and preserve the database.

If a fork exceeds the configured reorg window, PostgreSQL readers refuse requests and close affected streams with [`REORG_WINDOW_EXCEEDED`](../reference/error-vocabulary.md#failed_precondition). The halt survives a restart and ends when the writer confirms the stored tip or commits a valid replacement.

On PostgreSQL, [`light-wallet`](../reference/capabilities.md#capabilities-by-preset) serves lightwalletd and `ChainIndex`, including mempool queries. The `explorer` preset serves only canonical `ExplorerQuery` reads. Use RocksDB for `WalletIndex`, materialized views, or Cipherscan.

A reader can face a managed load balancer without a reverse proxy beside it. Bind `lightwalletd.listen_addr` to the platform's container port, which needs `security.allow_public_bind = true`, and have the platform send cleartext HTTP/2 to it (on Cloud Run, name the container port `h2c`). Set `lightwalletd.public_status = true` to serve `GET /status` on that port, `lightwalletd.grpc_reflection = false` to keep the schema undiscoverable, `lightwalletd.trust_proxy_client_address = true` when the load balancer replaces the `x-zinder-client-address` header, and `observability.wallet_rpc_log_sampling_rate` to log each call's gRPC outcome. [Public status and reflection](../reference/configuration.md#public-status-and-reflection) and [Wallet RPC logs](../reference/configuration.md#wallet-rpc-logs) describe them.

Route each wallet connection to one reader, as [Service operations](../architecture/service-operations.md#route-each-wallet-connection-to-one-reader) describes. `zinder backup` does not apply to `postgres`; back up with your database provider's backups and with versioning on the segment bucket. [Configuration](../reference/configuration.md) lists every `ZINDER_STORAGE__POSTGRES__*` and `ZINDER_STORAGE__SEGMENT_STORE__*` setting.

The Zcash Foundation's public endpoints ([Public endpoints](../reference/public-endpoints.md)) run this topology. Each network has one writer and `light-wallet` readers on Google Cloud Run in several regions. The writer and readers of a network use Cloud SQL for PostgreSQL 18, with a high-availability primary and read replicas, and a Cloudflare R2 segment bucket. Cloudflare Containers is another way to run the readers. The [deploy/cloudflare/README.md](../../deploy/cloudflare/README.md) template connects them to PostgreSQL through `PgBouncer` in transaction mode; Hyperdrive also works if its query caching is disabled on reader connections. The template forwards HTTP/1.1 and serves gRPC-Web only, so native gRPC clients such as lightwalletd SDKs and `grpcurl` cannot use it.

<a id="what-you-need"></a>

## Step 3: Size your host

The first build needs an archive node on the same network and enough disk for **both** the node and Zinder. Check [Mainnet support](upgrading-the-node.md#check-mainnet-support). For Zakura, build the node without fast sync. Fast sync omits the per-height commitment trees before the last checkpoint. For Testnet, [check the network upgrade first](upgrading-the-node.md#public-testnet-after-nu8).

After the first build, a pruned node can work if it retains blocks from one reorg window below the settled tip. Zinder skips a node that lacks this history at startup until the next restart. If the active node prunes too far, `/readyz` reports `node_retained_history_insufficient` and indexing pauses. Restore the required history or [switch to another node](../reference/configuration.md#the-node-sections).

If neither Zinder nor the node retains a transaction body, Zinder cannot return it. See [the history checks](../architecture/chain-ingestion.md#what-ingest-checks-before-it-writes).

### Private or standard Mainnet VM

- **CPU:** 8+ vCPUs on x86-64 or AArch64. The default AMD64 image requires x86-64-v3, ADX, and PCLMULQDQ. If your host lacks any of these, use `ghcr.io/zcashfoundation/zinder:vX.Y.Z-portable` or install the baseline GNU/Linux archive. Both image variants use the same ARM64 binary. Optimized wallet accumulators can use AVX-512F/VL when available. Each release archive's `BUILD-INFO.json` records its CPU baseline in `cpu_baseline` and the extra CPU features it requires in `required_cpu_features`. Hosts with fewer than 8 logical CPUs take longer to sync. See [First sync on fewer than 8 logical CPUs](bulk-catchup-resource-tuning.md#first-sync-on-fewer-than-8-logical-cpus).
- **RAM:** 32 GiB RAM. Give `zinder-index` enough memory for canonical + wallet construction (`14g`–`24g` on Mainnet), keep `4g`+ on `zinder-serve` for private endpoints (raise for high-concurrency range reads), and give single-volume containers (`zinder serve`) at least 8–16 GB.
- **Disk:** Fast local SSD/NVMe formatted **`ext4 -O verity`** (when protecting canonical settled segments with optional Linux fs-verity). Size the volume for the first build's peak, not for the finished stores. [Mainnet disk](#mainnet-disk) gives measured figures for `light-wallet` and `wallet` and a planning allowance for `explorer` with `--full-blocks`.

### Public high-concurrency Mainnet endpoint

- **CPU:** 8–16+ vCPUs on an x86-64 host that meets the optimized build requirements above, or AArch64. The optimized builds enable `pasta_curves/asm`, which speeds up Orchard Merkle hashing and canonical construction. To enable it when compiling directly with Cargo, pass `--features pasta_curves/asm`.
- **RAM:** **64+ GiB RAM** and size `zinder-serve`'s cgroup memory limit above **32 GiB** (`DEPLOY_SERVE_MEMORY_LIMIT`). Allow room for the active settled-segment working set and the rest of the process. If range-stream `wait_timeout` refusals rise alongside disk read saturation, check the [settled-segment memory gauges](../reference/metrics.md#storage) and raise the limit to accommodate the serving workload.
- **Node feed:** Set `ZINDER_NODE__INDEXER_GRPC_ADDR` in `zinder.env` (plus any `ZINDER_NODE__INDEXER_TLS__*` PEMs in writer-only `index.env` pointed to by `DEPLOY_INDEX_ENV`) to stream mempool events instead of polling the full mempool over JSON-RPC on every block. This works with either `ingest.source`. To also fetch blocks as binary protobufs, add `ZINDER_INGEST__SOURCE=zebra-indexer-grpc` to `index.env` on a node release that supports it ([Block fetch and mempool streaming](../reference/configuration.md#block-fetch-and-mempool-streaming)).
- **Edge proxy:** Apply per-client connection, request, and stream limits at the edge. You can terminate TLS there or enable [built-in PEM TLS](../reference/configuration.md#public-grpc-tls) on each public gRPC listener. Zinder can read client addresses from a trusted TCP proxy that sends PROXY protocol ([Forward client addresses from a TCP proxy](exposing-over-tls.md#forward-client-addresses-from-a-tcp-proxy)), and it applies its own per-client [block-range admission](../reference/configuration.md#wallet-block-range-admission). See [Exposing over TLS](exposing-over-tls.md).

The two-container Compose manifest defaults `DEPLOY_SERVE_MEMORY_LIMIT` to
`8g`. For a native systemd deployment, set the equivalent ceiling with
`MemoryMax`. Buffered reads of settled segments can charge the Linux page
cache to that limit even when RocksDB uses direct I/O. If the admitted corpus
exceeds the budget sampled at open, Zinder logs a warning and releases the
pages that one-pass scans, such as cold verification and canonical replay,
have read. Served range reads keep their pages, so a limit that holds the
ranges wallets reread serves them from memory.

Under the `explorer` preset, `zinder index` runs `zinder-materializer` in the
same container and memory limit as ingest and the projector. At startup the
materializer sets its own Linux `oom_score_adj` to 1000, so the kernel's
out-of-memory killer picks it before any other process in that container;
the supervisor then restarts it and the other roles keep running. Raising the
score needs no privilege. Where the host forbids the write, such as a
read-only `/proc`, the materializer logs `materializer_oom_score_unchanged`
and keeps the kernel's default choice. The score does not cap the
materializer's memory. To contain it, run it as its own service and give that
service a memory limit; the shipped native units set none, as
[Add Explorer and Cipherscan](deploying-on-a-vm.md#add-explorer-and-cipherscan)
describes.

### Mainnet disk

The first build needs more space than the finished stores. While the projector builds the wallet store, it writes temporary sort files to `<wallet path>.projection-load-staging`, a directory beside the wallet store on the same volume. It deletes them when construction completes. A build that stops before then starts again from scratch.

These measurements cover one cold build per preset and node with Zinder v0.40.0 at Mainnet height 3,593,347. Sizes are decimal gigabytes and exclude the node’s own disk. The peak includes temporary files. Actual usage can exceed the sampled peak. See the [Zebra results](https://perf.zinder.zfnd.org/data/build.csv), [Zakura results](https://perf.zinder.zfnd.org/data/zakura-build.csv), and [test conditions](https://perf.zinder.zfnd.org/#method).

| Preset | Peak with Zebra 7.3.0 | Peak with Zakura 1.9.1 | Finished stores |
| --- | ---: | ---: | ---: |
| `light-wallet` | 33.77 GB | 34.36 GB | 32.49 GB |
| `wallet` | 92.98 GB | 92.48 GB | 52.98 GB |

The finished `wallet` stores include 32.49 GB of canonical data and 20.49 GB of wallet data. Subtracting the finished canonical store from the highest peak leaves about 60.5 GB for the wallet store and its temporary files. If you put them on their own volume, allow at least **79 GB** of free space before starting.

- Before the first build starts, give the Zinder volume at least **120 GB** of free space for `wallet` and **45 GB** for `light-wallet`. These figures add about 30 percent to the highest measured peak, for chain growth and the sampling interval.
- The build consumes this space: the peak counts the stores and the temporary files together, so the volume needs no further free space on top of it. After the build, the space above the finished stores covers their growth with the chain, and the build peak grows with the chain too.
- To check the sort files on your own data, read `peak_temporary_file_bytes` from the projector's [`wallet_projection_construction_complete`](../reference/metrics.md#structured-logs) log event. It adds up each sorter's own peak, and the sorters need not peak at the same moment, so treat it as a conservative allowance for sort files rather than their share of the disk peak. It leaves out the stores and the SST files staged on the same volume, so do not subtract it from a measured peak to find store usage. To measure total use of the volume, sample its disk usage during the build.
- Do not size the volume from `wallet_projector.build.max_temporary_file_bytes_per_sorter`. That setting (192 GiB by default) stops a build when one sorter's temporary files would exceed it. It does not bound total disk use, because several sorters write temporary files at the same time, and the stores share the volume with them.
- Allow at least **500 GB** of free space for the `explorer` preset with `--full-blocks`, including temporary files and growth. This is a planning allowance, not a measurement. The full-blocks option (`storage.full_blocks = true`, `raw_blob_policy = "all"`) stores a single Zstd-compressed copy of full consensus blocks plus 40-byte transaction slice descriptors (`ZSBLKB01` + `live_tail_raw_block`).

Builds with less sort memory, and `--full-blocks` builds, have not been measured.

### Testnet and Regtest baselines

| Network | Suggested container memory (`zinder-index` / `zinder-serve`) | First sync notes |
| --- | --- | --- |
| **Testnet** | `12g` / `4g` | Fits within a few hours on SSD/NVMe. |
| **Regtest** | `4g` / `2g` | Minutes from genesis. |

<a id="personal-node-compose"></a>

<a id="run-a-personal-node-with-docker-compose"></a>

## Run a personal wallet server

If you already run a synced archive Zebra node, use the `light-wallet` preset to serve a wallet on the same computer. For Docker Compose with a separately managed node, follow [the VM guide](deploying-on-a-vm.md).

**Check the Zebra image in your Compose file.** Don’t start a new sync with Zebra 7.3.0. It stops after [Mainnet block 3,676,768](upgrading-the-node.md#check-mainnet-support) and follows the wrong [Testnet chain after NU8](upgrading-the-node.md#public-testnet-after-nu8). If you already use it, keep your volumes and [check the node upgrade steps](upgrading-the-node.md) before restarting.

### Start Zinder with an existing node

Install the [release binary](deploying-on-a-vm.md#run-the-release-binary-without-docker) and put `zinder` on your path. Allow at least [45 GB for Zinder](#mainnet-disk) in addition to the node. This example uses Mainnet, Zebra’s local JSON-RPC port, and cookie authentication. Replace the cookie path with the path your node uses. Start with a new data directory.

```bash
export ZINDER_NETWORK__NAME=zcash-mainnet
export ZINDER_NODE__JSON_RPC_ADDR=http://127.0.0.1:8232
export ZINDER_NODE__AUTH__METHOD=cookie
export ZINDER_NODE__AUTH__PATH=/path/to/zebra/.cookie
zinder serve --preset light-wallet --data-dir "$HOME/zinder-mainnet"
```

Leave the process running. In another terminal, check when the server is ready.

```bash
curl -i http://127.0.0.1:9108/readyz
```

HTTP 503 is expected during [initial sync](initial-sync.md). If progress stops, check `phase` and the node’s tip. Once you get HTTP 200 and `status` is `ready`, connect a local wallet to `127.0.0.1:9067` without TLS. [Check the network with `GetLightdInfo`](../reference/integration-surfaces.md#lightwalletd-clients).

Both ports listen on this computer only. To serve another device, [set up TLS](exposing-over-tls.md) on the wallet port. Keep the operations port private. To stop the server, press Ctrl+C in the first terminal. Use the same settings and directory to restart it.

### Connect a browser wallet

Set `ZINDER_LIGHTWALLETD__CORS_ORIGINS` to the wallet’s exact origin, including the port if it uses one, before starting Zinder. For example, run `export ZINDER_LIGHTWALLETD__CORS_ORIGINS=https://wallet.example.org` in the first terminal. Then [configure TLS and check the browser request](exposing-over-tls.md#enable-browser-clients).

<a id="what-you-deploy"></a>

## Processes and canonical ports

In `deploy/docker-compose.yml`, `zinder-index` (`zinder index`) writes the canonical and wallet stores while `zinder-serve` (`zinder serve --readers-only`) supervises the reader processes sharing the same volume and network namespace (`network_mode: "service:zinder-index"`). In a single-volume PaaS or `StatefulSet`, `zinder serve` supervises both writers and readers together. See the [architecture overview](../architecture/overview.md) for data flow.

| Surface / Supervisor | Mode / Role | Mainnet port | Notes |
| --- | --- | --- | --- |
| `zinder serve` ops | Supervisor `/healthz`, `/readyz`, `/metrics` | `9108` | Default ops listener for `zinder serve` |
| `zinder index` ops | Writer supervisor `/healthz`, `/readyz`, `/metrics` | `9105` | Default ops listener for `zinder index` (and standalone `zinder-ingest`) |
| `zinder-lightwalletd` | lightwalletd `CompactTxStreamer` gRPC + gRPC-Web | `9067` | All presets |
| `zinder-query` | [Native gRPC](../reference/integration-surfaces.md#match-your-client-to-the-server) | `9102` | `wallet` and `explorer` presets |
| `zinder-explorer` | `ExplorerQuery` gRPC | `9068` | `explorer` preset |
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

<a id="build-from-source"></a>

### Build from source

To run an unreleased checkout instead of published images, leave `DEPLOY_VERSION` unset (export `DEPLOY_PASTA_ASM=0` only if building for an `x86-64-v3` CPU without `ADX` such as Haswell, plus `DEPLOY_X86_64_CPU_BASELINE=x86-64` for pre-Haswell CPUs without `AVX2`) and run:

```bash
docker compose --env-file deploy/profiles/testnet/deploy.env \
  -f deploy/docker-compose.yml up -d --build
```

<a id="which-wallets-an-endpoint-can-serve"></a>

## Which wallets an endpoint can serve

Use this table to choose what to test. Before advertising support, [verify the exact wallet release](../reference/lightwalletd-compatibility.md#claim-boundary) on your network, including first sync and restore. Zallet requires full blocks from the first build.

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

The file names point into each wallet's repository.

### Serving mode

Both presets read compact blocks, tree states, and subtree roots locally. `wallet` also indexes transparent addresses locally. `light-wallet` forwards those lookups to the node. Broadcasts still need a node, as do reads of transaction bodies you did not retain. See [which requests reach the node](../reference/lightwalletd-compatibility.md#node-forwarded-reads).

<a id="history-from-block-1"></a>

### History from block 1

A wallet-facing endpoint keeps all history from block 1, never a checkpoint start. A transaction at any height can spend an output created earlier, and wallets restore from old birthdays, so a store that starts later cannot answer them. On such a store, a `GetTransaction` mempool miss returns `FAILED_PRECONDITION`, and a request for a subtree root completed before the retained history returns `NOT_FOUND` unless the store was built with the complete root prefix. These errors end restores in Slipstream, ZODL, and Zingo.

Every preset enforces this:

- Ingest rejects `ingest.run_overrides.checkpoint_height` and refuses an existing store whose history starts after block 1.
- The wallet-facing readers, `zinder-query` and `zinder-lightwalletd`, refuse to serve a store that starts later.
- Edge-snapshot bootstrap refuses a snapshot whose first retained block is above block 1. Bootstrap only from a snapshot whose history starts at block 1.

Following the chain cannot repair omitted history, so rebuild the store. [ADR-0014](../adrs/0014-consumer-neutral-wallet-data-plane.md) decision 3 records this contract. Only a hand-configured deployment with no preset can open a checkpointed store, and it is not wallet-facing.

<a id="tree-state-coverage"></a>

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

<a id="before-you-expose-it"></a>

## Before you expose it

Configure [built-in PEM TLS](../reference/configuration.md#public-grpc-tls)
or terminate TLS at your proxy before exposing a public gRPC listener. Use an
edge proxy for Cipherscan REST and per-client authentication, rate limits, and
connection limits. Keep operational, control, and observability ports private.
[Exposing over TLS](exposing-over-tls.md) and [Security boundary](../architecture/service-operations.md#security-boundary).

## What happens next

- Do not restart `zinder-index` (or `zinder-ingest` / `zinder-wallet-projector`) while stores are constructing; a restart discards the unfinished build and starts over.
- Follow construction progress and phases in [Initial sync](initial-sync.md) and `/readyz` causes in [Readiness](../reference/readiness.md).
- For production VM setup with systemd, failover nodes, indexer mTLS, or Explorer, continue to [Deploying on a VM](deploying-on-a-vm.md).
