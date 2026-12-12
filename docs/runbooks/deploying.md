# Deploying Zinder

This page takes an operator from an empty host to a running, verified Zinder deployment that serves wallets from your own Zcash node. It covers choosing a preset, choosing a runtime target (VM Compose, single-volume PaaS, Kubernetes `StatefulSet`, or stateless readers on PostgreSQL), host sizing, the canonical port matrix, and a zero-TOML Testnet Docker Compose quickstart.

Every deployment builds its stores from your node. The `rocksdb` topology keeps them on persistent storage on one host, including a single-replica Kubernetes `StatefulSet` on `ReadWriteOnce` storage, and serves every preset. The `postgres` topology keeps them in PostgreSQL and object storage, so `light-wallet` readers run as stateless containers ([Stateless readers on PostgreSQL](#stateless-readers-on-postgresql)). Pin an exact release tag. Before upgrading, read the release notes of the target release and of every release you skip.

<a id="choose-a-profile"></a>

## Step 1: Choose a preset

Select the deployment profile (`ZINDER_DEPLOYMENT__PROFILE=light-wallet|wallet|explorer` in `zinder.env`, or `--preset <light-wallet|wallet|explorer>` on direct CLI invocations) that matches what your clients read. Every preset builds complete canonical history from block 1 and rejects a checkpoint override. To see which wallets each preset can serve, read [Which wallets an endpoint can serve](#which-wallets-an-endpoint-can-serve) before you pick one.

| Preset (`deployment.profile`) | Roles run | Disk | Transaction bodies & transparent reads |
| --- | --- | --- | --- |
| **`wallet`** *(recommended production default)* | `zinder-ingest`, `zinder-projector`, `zinder-query`, `zinder-compat-lightwalletd` | Canonical store plus wallet store | Local transparent index (`wallet` store); verified mined transaction bodies forwarded from your primary `[node]` and cached. |
| **`light-wallet`** (`lightwalletd`) | `zinder-ingest`, `zinder-compat-lightwalletd` | Canonical store | No projector or `zinder-query`. Forwards transparent address reads and omitted transaction bodies to one archive node with transparent address indexes. |
| **`explorer`** | Everything in `wallet`, plus `zinder-materializer` (Explorer views), `zinder-explorer`, and `zinder-compat-cipherscan` | The `wallet` footprint plus the Explorer view store | Canonical-only displaced-block RPCs (`DisplacedBlockHistory`, `DisplacedBlockDetail`) read `RocksDbCanonicalSecondary` once canonical ingest is READY; `BlockDetail`, block-production, `BlockTransactions`, `CommitmentRootSearch`, fee/flow/ranking analytics, and Cipherscan routes additionally require materializer catch-up/backfill coverage and/or `WalletQuery`. |
| **Add `--full-blocks`** (`storage.full_blocks = true`) | Combinable with any preset above | Adds single-copy full consensus block storage (`ZSBLKB01` + `live_tail_raw_block`) | Sets `raw_blob_policy = "all"` to retain full serialized blocks and indexed transaction slices locally (`FullBlocksInRange` + local tx bodies). |

Raw block retention dominates the footprint, so plan storage for the `--full-blocks` setting before the first sync: changing retention on an existing canonical store requires a rebuild. `storage.raw_blob_policy` accepts `none` or `all`; enable `--full-blocks` (`storage.full_blocks = true`, which sets `raw_blob_policy = "all"`) to retain local raw transaction and block bytes. See [Deployment profiles](../reference/configuration.md#deployment-profiles) for setting conflicts and [ADR-0023](../adrs/0023-deployment-profiles.md) for the design contract.

Use the `wallet` preset for public Slipstream endpoints. See [UTXO streaming and tip consistency](../reference/lightwalletd-compatibility.md#getaddressutxos-and-getaddressutxosstream).

First sync time depends on writer cores, node throughput, and disk speed; see [Initial sync](initial-sync.md) and [Bulk catch-up resource tuning](bulk-catchup-resource-tuning.md).

<a id="choose-a-deployment"></a>

## Step 2: Choose how to run it

| Option | Status | Pick it when | Guide |
| --- | --- | --- | --- |
| **Docker Compose + systemd on a Linux VM** *(recommended production)* | Supported | You run a long-lived two-container deployment (`zinder-index` writer + `zinder-serve --readers-only`) on a VM you manage, or alongside a Z3/Zakura stack. | [Testnet quickstart](#quickstart-with-docker-compose) below; [Deploying on a VM](deploying-on-a-vm.md) and [deploy/README.md](../../deploy/README.md) |
| **Personal-node Compose** | Supported | You want a private light-wallet endpoint and a bundled Zebra node. | [Personal-node Compose](#personal-node-compose) |
| **Single-volume container (`ghcr.io/zcashfoundation/zinder`)** | Supported | Your PaaS attaches one persistent volume to one container (`zinder serve`), such as Railway. | [Deploying the single-volume container](deploying-single-volume.md) |
| **Kubernetes (`StatefulSet`)** | Supported *(Single-host RWO)* | You run single-replica pods on a cluster with a `ReadWriteOnce` `PersistentVolumeClaim` (`deploy/kubernetes/statefulset.yaml`, `fsGroup: 10001`). | [Kubernetes StatefulSet](deploying-single-volume.md#kubernetes-statefulset) |
| **Standalone `zinder` binary** | Supported | You run Zinder natively on Linux or Apple Silicon macOS. | [Run the release binary without Docker](deploying-on-a-vm.md#run-the-release-binary-without-docker) |
| **Stateless readers on PostgreSQL (Google Cloud Run, Cloudflare Containers with gRPC-Web only, Kubernetes `Deployment`)** | Supported *(`light-wallet` preset)* | You serve lightwalletd wallets from readers that scale and upgrade one at a time, over managed PostgreSQL and S3-compatible object storage. | [Stateless readers on PostgreSQL](#stateless-readers-on-postgresql) below |
| **Public Foundation endpoints** | Supported | You want to evaluate or integrate a client without operating an indexer. | [Public endpoints](../reference/public-endpoints.md) |

<a id="cloud-and-serverless-boundaries"></a>

### Cloud and serverless boundaries

A `rocksdb` deployment cannot spread readers across hosts. The shipped [deploy/kubernetes/statefulset.yaml](../../deploy/kubernetes/statefulset.yaml) runs `replicas: 1` against a single `ReadWriteOnce` PVC mounted at `/var/lib/zinder` with `fsGroup: 10001`, because writer primaries and RocksDB secondaries share one local POSIX filesystem. To run readers on several hosts, in a multi-replica Kubernetes `Deployment`, or on a diskless platform such as Google Cloud Run, use the `postgres` topology ([ADR-0004](../adrs/0004-storage-and-deployment-topologies.md)).

RocksDB deployments start without a migration job. If the release requires
an offline conversion or startup reports `MIGRATION_REQUIRED`, stop every
role and follow the [VM](deploying-on-a-vm.md#upgrade-restart-and-roll-back)
or [single-volume](deploying-single-volume.md#migrate-the-volume) procedure.

<a id="stateless-readers-on-postgresql"></a>

### Stateless readers on PostgreSQL

Before the first writer starts, choose a dedicated database and a fresh schema.
Use a schema owner separate from the writer and reader logins. The owner
needs permission to create the schema unless it already owns an empty one.
Have an administrator create the `zinder_writer` and `zinder_reader` NOLOGIN
roles in advance if the owner lacks `CREATEROLE`. These groups are shared
across the cluster, so use them only within one trust boundary.

1. Supply the owner's URL to a separate migration job as
   `ZINDER_STORAGE__POSTGRES__MIGRATE_URL`. Set `ZINDER_STORAGE__ENGINE=postgres`,
   `ZINDER_NETWORK__NAME`, and the same schema and TLS settings as the writer. Run
   `zinder migrate plan`, `zinder migrate apply`, then `zinder migrate verify`.
   Check the network and schema together if the command refuses a network
   mismatch.
   If the connection drops or the [client deadline](../reference/configuration.md#postgresql-statement-timeout)
   expires, rerun `apply`. The server may already have committed, and the
   ledger keeps the migration from running twice. A non-empty schema
   without the ledger requires a fresh build.
   Migration 1 removes the owner's default grants to `PUBLIC`, `zinder_reader`,
   and `zinder_writer` on this schema, its tables, and its sequences before
   granting the two groups their runtime access. It leaves the owner's
   default privileges for future objects unchanged.
2. As database administrator, restrict object creation and grant each login
   its group. Replace the database and login names in this example.
   Revoking temporary objects from `PUBLIC` affects all users of the database.

   ```sql
   REVOKE CREATE, TEMP ON DATABASE zinder FROM PUBLIC;
   REVOKE CREATE ON SCHEMA public FROM PUBLIC;
   GRANT zinder_writer TO index_login;
   GRANT zinder_reader TO serve_login;
   ```

3. Start the writer and readers without the owner URL. `zinder index`,
   `zinder serve`, and `zinder run <role>` refuse PostgreSQL connections with
   object creation, temporary object, or role administration privileges.
   Keep runtime logins separate from owners of the database, every non-system
   schema in it, and every relation in the Zinder schema.
   Zinder checks the login, the active role, and every role the login can
   assume with `SET ROLE`. A startup role override still permits `RESET ROLE`.
   Remove `REPLICATION` and `BYPASSRLS` from runtime logins. Remove direct
   and indirect memberships in roles with either attribute and in all
   predefined `pg_*` roles, including `pg_monitor` and `pg_signal_backend`.
   Admission checks [membership](https://www.postgresql.org/docs/18/functions-info.html#FUNCTIONS-INFO-ACCESS-TABLE)
   even when a grant disables both `INHERIT` and `SET`. Use a separate login
   for monitoring or benchmarks that require additional privileges.
   Remove memberships with `ADMIN OPTION` because they let the login grant
   itself access again. Check membership in owner roles even with
   `INHERIT FALSE`. Revoking `CREATE` alone leaves ownership rights intact.
   Readers need only `SELECT` on the tables. Only the migration owner can
   change the ledger or the schema version, compatibility floor, store
   identity, and migration journal. If startup reports excess data grants,
   check the URL, then revoke any extra grants to the login, its groups,
   and `PUBLIC`. Repeating `apply` on a current database leaves grants intact.
   Keep a database backup and matching segment objects for rollback.
   [Migration commands](../reference/configuration.md#storage-migrations)
   describe the checks.

For Docker Compose, the [PostgreSQL overlay](../../deploy/docker-compose.postgres.yml)
runs `zinder migrate apply` in a separate container before starting the
writer. Use it for the initial schema and online expand steps. Set
`DEPLOY_MIGRATE_ENV` to a private file containing only the owner URL setting,
`DEPLOY_INDEX_ENV` to the writer settings, and `DEPLOY_ZINDER_ENV` to the
shared `light-wallet` settings with the reader URL, schema, and TLS policy.
Prepare the login grants above before bringing up the stack. Use both files
for all Compose operations.

```bash
docker compose --env-file /etc/zinder/deploy.env \
  -f deploy/docker-compose.yml -f deploy/docker-compose.postgres.yml up -d
```

If startup exits with `POSTGRES_AUTHENTICATION_FAILED`, check the login,
password, and server authentication rules. For `POSTGRES_DATABASE_NOT_FOUND`,
check the database name in the connection URL. For `POSTGRES_CONNECT_DENIED`,
verify the login has `CONNECT` on that database. Correct the settings before
restarting. Zinder retries transient connection errors automatically.

With `storage.engine = "postgres"` (`ZINDER_STORAGE__ENGINE=postgres`), readers keep no local state. You can replace, scale, and upgrade them one at a time. A `postgres` deployment has these parts:

- **One writer:** `zinder index` with `ZINDER_STORAGE__POSTGRES__WRITE_URL`. A lease in the database fences the writer, so only one writer commits at a time.
- **Stateless readers:** `zinder serve --readers-only` with `ZINDER_STORAGE__POSTGRES__READ_URL`. Zinder refuses `zinder serve` without `--readers-only` on `postgres`.
- **PostgreSQL:** canonical rows, the live tail, mempool state, and published fees. Readers can read from a physical read replica; [Storage backend](../architecture/storage-backend.md#postgresql-engine) describes how readers admit a replica.
- **Settled-segment store:** immutable settled segments in S3-compatible object storage, such as Cloudflare R2 (`ZINDER_STORAGE__SEGMENT_STORE__*`). The writer uploads each segment before it commits the segment's catalog row, and readers verify every segment against that row.
- **Node:** the writer follows an archive node. Readers also need `ZINDER_NODE__JSON_RPC_ADDR`, because `light-wallet` readers send transactions and forward transparent address reads to the node.

The topology supports the `light-wallet` preset. Under the `explorer` preset it runs only `zinder-explorer` for canonical `ExplorerQuery` reads, without materialized views or Cipherscan. Zinder refuses the `wallet` preset on `postgres`, because the wallet projection runs only on `rocksdb`. Use `rocksdb` for the `wallet` preset and for the full `explorer` preset.

A reader can face a managed load balancer without a reverse proxy beside it. Bind `compat.listen_addr` to the platform's container port, which needs `security.allow_public_bind = true`, and have the platform send cleartext HTTP/2 to it (on Cloud Run, name the container port `h2c`). Set `compat.public_status = true` to serve `GET /status` on that port, `compat.grpc_reflection = false` to keep the schema undiscoverable, `compat.trust_proxy_client_address = true` when the load balancer replaces the `x-zinder-client-address` header, and `observability.wallet_rpc_log_sampling_rate` to log each call's gRPC outcome. [Public status and reflection](../reference/configuration.md#public-status-and-reflection) and [Wallet RPC logs](../reference/configuration.md#wallet-rpc-logs) describe them.

Route each wallet connection to one reader, as [Service operations](../architecture/service-operations.md#route-each-wallet-connection-to-one-reader) describes. `zinder backup` does not apply to `postgres`; back up with your database provider's backups and with versioning on the segment bucket. [Configuration](../reference/configuration.md) lists every `ZINDER_STORAGE__POSTGRES__*` and `ZINDER_STORAGE__SEGMENT_STORE__*` setting.

The Zcash Foundation's public endpoints ([Public endpoints](../reference/public-endpoints.md)) run this topology. Each network has one writer and `light-wallet` readers on Google Cloud Run in several regions. The writer and readers of a network use Cloud SQL for PostgreSQL 18, with a high-availability primary and read replicas, and a Cloudflare R2 segment bucket. Cloudflare Containers is another way to run the readers. The [deploy/cloudflare/README.md](../../deploy/cloudflare/README.md) template connects them to PostgreSQL through `PgBouncer` in transaction mode; Hyperdrive also works if its query caching is disabled on reader connections. The template forwards HTTP/1.1 and serves gRPC-Web only, so native gRPC clients such as lightwalletd SDKs and `grpcurl` cannot use it.

<a id="what-you-need"></a>

## Step 3: Size your host

You need an archive Zebra or Zakura node on the same network. Ingest reads every historical block to build its store, so it refuses a pruned node when no store exists. Once the store is built, `[node]` and any `[node_fallbacks.N]` can be pruned nodes that keep block bodies from one reorg window below the store's settled tip. A pruned endpoint short of that at startup stays excluded until ingest restarts. One that falls short while ingest follows it holds ingest: `/readyz` reports `node_retained_history_insufficient` and ingest commits nothing until the node covers the window again or you point ingest at another node. See [Chain ingestion](../architecture/chain-ingestion.md#what-ingest-checks-before-it-writes) and [Configuration](../reference/configuration.md#the-node-sections). A store without transaction bodies that only a pruned node backs cannot serve the bodies that node pruned. The certified node versions are **Zebra 7.3.0** and **Zakura 1.9.1**. For a Mainnet first sync, use a Zakura node that was not built with fast sync, because fast sync omits per-height commitment trees below its last checkpoint. Give the node its own disk on top of the Zinder storage below.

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
the supervisor then drops it and the other roles keep running. Raising the
score needs no privilege. Where the host forbids the write, such as a
read-only `/proc`, the materializer logs `materializer_oom_score_unchanged`
and keeps the kernel's default choice. The score does not cap the
materializer's memory. To contain it, run it as its own service and give that
service a memory limit; the shipped native units set none, as
[Add Explorer and Cipherscan](deploying-on-a-vm.md#add-explorer-and-cipherscan)
describes.

### Mainnet disk

The first build needs more space than the finished stores. While the projector builds the wallet store, it writes temporary sort files to `<wallet path>.projection-load-staging`, a directory beside the wallet store on the same volume. It deletes them when construction completes. A build that stops before then starts again from scratch.

The table shows the disk Zinder v0.37.0 used to build its RocksDB stores from an empty index to Mainnet height 3,593,347. The node had its own disk. The projector had 4 GiB of outpoint sort memory, its default under a container memory limit of 10 GiB or more. Sizes are decimal gigabytes. The peak comes from samples taken every 5 seconds, so the true peak can be slightly higher.

| Preset | Peak with Zebra 7.3.0 | Peak with Zakura 1.9.1 | Finished stores |
| --- | ---: | ---: | ---: |
| `light-wallet` | 34.32 GB | 34.27 GB | 32.49 GB |
| `wallet` | 88.29 GB | 91.93 GB | 52.98 GB |

The finished `wallet` stores are the 32.49 GB canonical store and the 20.49 GB wallet store. The wallet store and its temporary files used an estimated 59 GB at the peak: the highest measured peak minus the finished canonical store. If you put the wallet store on its own volume, give it at least **78 GB** of free space before the build starts, which adds the same margin as the figures below.

Plan the volume as follows:

- Before the first build starts, give the Zinder volume at least **120 GB** of free space for `wallet` and **45 GB** for `light-wallet`. These figures add about 30 percent to the highest measured peak, for chain growth and the sampling interval.
- The build consumes this space: the peak counts the stores and the temporary files together, so the volume needs no further free space on top of it. After the build, the space above the finished stores covers their growth with the chain, and the build peak grows with the chain too.
- To check the sort files on your own data, read `peak_temporary_file_bytes` from the projector's [`wallet_projection_construction_complete`](../reference/metrics.md#structured-logs) log event. It adds up each sorter's own peak, and the sorters need not peak at the same moment, so treat it as a conservative allowance for sort files rather than their share of the disk peak. It leaves out the stores and the SST files staged on the same volume, so do not subtract it from a measured peak to find store usage. To measure total use of the volume, sample its disk usage during the build.
- Do not size the volume from `projector.build.max_temporary_file_bytes_per_sorter`. That setting (192 GiB by default) stops a build when one sorter's temporary files would exceed it. It does not bound total disk use, because several sorters write temporary files at the same time, and the stores share the volume with them.
- Allow at least **500 GB** of free space for the `explorer` preset with `--full-blocks`, including temporary files and growth. This is a planning allowance, not a measurement. The full-blocks option (`storage.full_blocks = true`, `raw_blob_policy = "all"`) stores a single Zstd-compressed copy of full consensus blocks plus 40-byte transaction slice descriptors (`ZSBLKB01` + `live_tail_raw_block`).

Builds with less sort memory, and `--full-blocks` builds, have not been measured.

### Testnet and Regtest baselines

| Network | Suggested container memory (`zinder-index` / `zinder-serve`) | First sync notes |
| --- | --- | --- |
| **Testnet** | `12g` / `4g` | Fits within a few hours on SSD/NVMe. |
| **Regtest** | `4g` / `2g` | Minutes from genesis. |

## Personal-node Compose

Use Docker Engine with the Compose plugin on AMD64 or ARM64 Linux, or Docker
Desktop on Apple Silicon.
The bundle starts an archive Zebra node and `zinder serve` with `ZINDER_DEPLOYMENT__PROFILE=light-wallet`.
Give the stack at least 12 GiB of container memory plus headroom for the host
or Docker VM. The manifest caps Zebra at 4 GiB and Zinder at 8 GiB by default.
Use `DEPLOY_SERVE_MEMORY_LIMIT=4g` for a small Regtest stack. For Mainnet,
reserve the [Zinder disk space above](#choose-a-profile), plus initial-sync
headroom and [Zebra's separate disk budget](https://zebra.zfnd.org/user/requirements.html).

1. Choose a release that includes the manifest for your CPU. If your AMD64
   host lacks the [optimized CPU features](#private-or-standard-mainnet-vm),
   set `manifest=zinder-personal-compose-portable.yaml` in the commands below.
   Verify the downloaded asset with GitHub CLI before you start it.

   ```bash
   release=vX.Y.Z
   manifest=zinder-personal-compose.yaml
   gh release download "$release" --repo ZcashFoundation/zinder \
     --pattern "$manifest"
   gh release verify-asset "$release" "$manifest" \
     --repo ZcashFoundation/zinder
   ```

2. Start the bundle. The release manifest pins both images by digest.

   ```bash
   docker compose -f "$manifest" up -d
   ```

   The defaults use Mainnet and `http://zebra:8232`. For Testnet, export
   `ZINDER_NETWORK__NAME=zcash-testnet` and `ZEBRA_NETWORK__NETWORK=Testnet`
   before starting. Keep these variables set for subsequent commands. If the
   bundled node needs a different RPC service address, set
   `ZINDER_NODE__JSON_RPC_ADDR`. Zinder authenticates with the bundled
   node's cookie and generates its own internal control tokens. The two
   published host ports bind only to `127.0.0.1`. Keep the default loopback
   mappings when using a proxy.

3. Check progress and readiness. The container health check reports liveness
   while the node syncs and Zinder builds its canonical store.

   ```bash
   docker compose -f "$manifest" ps
   curl -fsS http://127.0.0.1:9108/readyz
   ```

   When readiness returns HTTP 200, point a local lightwalletd-compatible
   client at `127.0.0.1:9067`. For another device, follow
   [Exposing over TLS](exposing-over-tls.md) before publishing the wallet port.

4. Stop the bundle and keep its state. The Zinder store and Zebra chain state
   live in separate named volumes.

   ```bash
   docker compose -f "$manifest" down
   ```

<a id="what-you-deploy"></a>

## Processes and canonical ports

In `deploy/docker-compose.yml`, `zinder-index` (`zinder index`) writes the canonical and wallet stores while `zinder-serve` (`zinder serve --readers-only`) supervises the reader processes sharing the same volume and network namespace (`network_mode: "service:zinder-index"`). In a single-volume PaaS or `StatefulSet`, `zinder serve` supervises both writers and readers together. See the [architecture overview](../architecture/overview.md) for data flow.

| Surface / Supervisor | Mode / Role | Mainnet port | Notes |
| --- | --- | --- | --- |
| `zinder serve` ops | Supervisor `/healthz`, `/readyz`, `/metrics` | `9108` | Default ops listener for `zinder serve` |
| `zinder index` ops | Writer supervisor `/healthz`, `/readyz`, `/metrics` | `9105` | Default ops listener for `zinder index` (and standalone `zinder-ingest`) |
| `zinder-compat-lightwalletd` | lightwalletd `CompactTxStreamer` gRPC + gRPC-Web | `9067` | All presets |
| `zinder-query` | Native `WalletQuery` gRPC | `9102` | `wallet` and `explorer` presets |
| `zinder-explorer` | `ExplorerQuery` gRPC | `9068` | `explorer` preset |
| `zinder-compat-cipherscan` | Cipherscan-compatible REST & WebSocket | `9070` | `explorer` preset |

When running individual roles directly via `zinder run <role>`, per-role standalone ops defaults remain `9105` (`ingest`), `9110` (`projector`), `9106` (`query`), `9107` (`compat-lightwalletd`), `9069` (`explorer`), `9108` (`compat-cipherscan`), and `9111` (`materializer`). The serving gRPC ports also serve `grpc.health.v1.Health` ([gRPC health](../reference/readiness.md#grpc-health)).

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

This quickstart runs Zinder on Testnet beside a Zebra node from the [Z3 stack](https://github.com/ZcashFoundation/z3) with zero TOML configuration files, using Docker Engine, the Compose v2 plugin, `git`, `curl`, and `grpcurl`. For Zakura, use `deploy/profiles/zakura-testnet/deploy.env` and follow [Attach a Zakura node](deploying-on-a-vm.md#attach-a-zakura-node) for step 1.

1. Start a Zebra Testnet node with Z3 and wait until it is synced (this creates the `z3-testnet` Docker network and `z3-testnet-cookie` volume):

   ```bash
   Z3_NETWORK=testnet docker compose up -d
   ```

2. Check out a Zinder release tag:

   ```bash
   git clone https://github.com/ZcashFoundation/zinder.git
   cd zinder
   git checkout vX.Y.Z
   ```

3. Provision the required host control tokens (`ingest.token` and `checkpoint.token`):

   ```bash
   sudo install -d -o root -g 10001 -m 0750 /etc/zinder/control-secrets
   head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n' | sudo install -o root -g 10001 -m 0440 /dev/stdin /etc/zinder/control-secrets/ingest.token
   head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n' | sudo install -o root -g 10001 -m 0440 /dev/stdin /etc/zinder/control-secrets/checkpoint.token
   ```

4. Set `DEPLOY_VERSION` to your release tag, adding `-portable` for a baseline
   x86-64 host. Pull the signed image and start Zinder (select the runtime profile via `ZINDER_DEPLOYMENT__PROFILE=light-wallet|wallet|explorer` in `zinder.env`, defaulting to `wallet`; keep `--no-build` so Compose uses the published image; add `--profile observability` to also start Prometheus on `19095` and Grafana on `13002`):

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

6. Verify one native RPC and one lightwalletd RPC:

   ```bash
   grpcurl -plaintext -d '{}' 127.0.0.1:19102 \
     zinder.v1.wallet.WalletQuery/ServerInfo
   grpcurl -plaintext -d '{}' 127.0.0.1:19067 \
     cash.z.wallet.sdk.rpc.CompactTxStreamer/GetLightdInfo
   ```

   `ServerInfo` reports `network: "zcash-testnet"` and `zinder-query`; `GetLightdInfo` reports `chainName: "test"` and a `blockHeight` near your node's tip.

<a id="build-from-source"></a>

### Build from source

To run an unreleased checkout instead of published images, leave `DEPLOY_VERSION` unset (export `DEPLOY_PASTA_ASM=0` only if building for an `x86-64-v3` CPU without `ADX` such as Haswell, plus `DEPLOY_X86_64_CPU_BASELINE=x86-64` for pre-Haswell CPUs without `AVX2`) and run:

```bash
docker compose --env-file deploy/profiles/testnet/deploy.env \
  -f deploy/docker-compose.yml up -d --build
```

<a id="which-wallets-an-endpoint-can-serve"></a>

## Which wallets an endpoint can serve

A configuration can pass a smoke test and still fail a wallet's restore or first sync. Pick the configuration from the wallets you plan to advertise the endpoint to. `wallet` is the recommended configuration for every wallet below, and Zallet has a hard requirement for full blocks. [Lightwalletd compatibility](../reference/lightwalletd-compatibility.md) describes each method.

| Wallet | Configuration to advertise | Wallet behavior behind it |
| --- | --- | --- |
| ZODL Android | `wallet`, [complete history](#history-from-block-1), [tree-state coverage](#tree-state-coverage) | Fetches subtree roots before it processes blocks and a tree state for each block batch (`CompactBlockProcessor.kt`). |
| ZODL iOS | Same as ZODL Android | Requests tree states at chunk boundaries through Slipstream (`scheduler.rs`) and fetches transactions to enhance them (`BlockEnhancer.swift`). |
| Slipstream | Same as ZODL Android | Reads subtree roots from index 0 on restore (`engine.rs`), and its follow passes refresh transparent UTXOs and history (`transparent.rs`, `enhance.rs`). |
| Vizor | Same as ZODL Android | Calls the same tree-state and subtree-root methods in its sync engine (`sync_engine/lwd.rs`). |
| Wallets built on librustzcash | `wallet` with complete history | Ironwood backfill requeues scanning from the NU6.3 activation (librustzcash issue 3176), so the endpoint needs history from block 1. |
| Zingo (zingolib) | `wallet` with complete history | Calls `GetBlockRangeNullifiers` (`fetch.rs`) and starts a first sync from the block before the wallet birthday (`sync.rs`). Its sync is transparent-heavy. |
| Edge | `wallet` | Reads UTXOs and `GetTaddressTxids` on its live path (`fetch.rs`). |
| Zkool | `wallet`, plus `--full-blocks` for Ledger signing | Sends one `GetTaddressTxids` per address during gap-limit discovery and calls `GetTransaction` (`lwd.rs`, `transparent.rs`). |
| Zallet | `wallet` with `--full-blocks` from the first build (hard requirement) | Scans full blocks through native `WalletQuery` (`steps.rs`), and its backend preflight refuses a store without them (`chain.rs`). |

The file names point into each wallet's repository.

### Serving mode

`wallet` serves every lightwalletd method from the local canonical and wallet stores. `light-wallet` serves block reads, tree states, and subtree roots locally and forwards transparent address reads, omitted transaction bodies, broadcasts, and fee reads to `[node]`. See [Runtime serving selection](../reference/lightwalletd-compatibility.md#runtime-serving-selection).

<a id="history-from-block-1"></a>

### History from block 1

A wallet-facing endpoint keeps all history from block 1, never a checkpoint start. A transaction at any height can spend an output created earlier, and wallets restore from old birthdays, so a store that starts later cannot answer them. On such a store, a `GetTransaction` mempool miss returns `FAILED_PRECONDITION`, and a request for a subtree root completed before the retained history returns `NOT_FOUND` unless the store was built with the complete root prefix. These errors end restores in Slipstream, ZODL, and Zingo.

Every preset enforces this:

- Ingest rejects `ingest.run_overrides.checkpoint_height` and refuses an existing store whose history starts after block 1.
- The wallet-facing readers, `zinder-query` and `zinder-compat-lightwalletd`, refuse to serve a store that starts later.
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

- Do not restart `zinder-index` (or `zinder-ingest` / `zinder-projector`) while stores are constructing; a restart discards the unfinished build and starts over.
- Follow construction progress and phases in [Initial sync](initial-sync.md) and `/readyz` causes in [Readiness](../reference/readiness.md).
- For production VM setup with systemd, failover nodes, indexer mTLS, or Explorer, continue to [Deploying on a VM](deploying-on-a-vm.md).
