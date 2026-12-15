# Deploying the single-volume container & Kubernetes

Use this runbook when your platform attaches one persistent volume to one container or pod, such as Railway or a single-replica Kubernetes `StatefulSet`. The unified distroless image `ghcr.io/zcashfoundation/zinder` (`zinder serve`) supervises the role processes for the selected `--preset` (`light-wallet`, `wallet` default, or `explorer`), binds its operational HTTP endpoint at **T=0** on `:9108`, derives storage paths beneath `/var/lib/zinder`, and auto-generates private loopback control tokens. Read [Deploying Zinder](deploying.md) first for host sizing and preset tradeoffs.

> [!NOTE]
> **Key tradeoffs vs. the two-container VM Compose topology:**
> - **Shared cgroup memory:** Supervised child processes share one container/pod memory ceiling (minimum 8 GB for `wallet`; size 16+ GB if enabling `explorer` views or serving concurrent range clients).
> - **Restarts.** Restarting the container before the first index is published discards the unfinished build. On `main`, the supervisor can [restart some roles](../reference/readiness.md#supervisor-endpoint-zinder-serve--zinder-index) without interrupting the others.
> Zero-TOML configuration works identically inside `zinder serve` — configure `[node]` and `[network]` via `ZINDER_*` environment variables rather than editing a config file.

## Get the image

Public multi-arch (`amd64`, `arm64`) release images are published without credentials required. Pin an exact tag or digest:

```text
ghcr.io/zcashfoundation/zinder:vX.Y.Z
```

On AMD64 hosts that lack the [optimized CPU features](deploying.md#private-or-standard-mainnet-vm),
use `ghcr.io/zcashfoundation/zinder:vX.Y.Z-portable`.

To build an unreleased commit:

```bash
docker build -f deploy/Dockerfile --target zinder \
  -t "<registry>/zinder:$(git rev-parse --short HEAD)" .
```

This image runs as non-root UID/GID `10001:10001` on `gcr.io/distroless/cc-debian12:nonroot` with no shell or `curl`. Its `ENTRYPOINT` is `/usr/local/bin/zinder` (default `CMD ["serve"]`), and its image `HEALTHCHECK` invokes `/usr/local/bin/zinder healthcheck`. Give mounted volumes ownership `10001:10001` (or Kubernetes `fsGroup: 10001`).

## Configure the container

Attach one persistent volume at `/var/lib/zinder`, sized per [Size your host](deploying.md#step-3-size-your-host), with at least 8 GB of RAM. The platform memory limit also covers the page cache charged for settled-segment reads. Allow headroom for the other roles sharing the container.

### Required variables

| Variable | Value |
| --- | --- |
| `ZINDER_NETWORK__NAME` | `zcash-mainnet` or `zcash-testnet` |
| `ZINDER_NODE__JSON_RPC_ADDR` | Node JSON-RPC URL, e.g. `http://zebra.railway.internal:18232` |
| `ZINDER_NODE__AUTH__METHOD` | `cookie` (or `basic` / `none`) |
| `ZINDER_NODE__AUTH__COOKIE` | Inline `user:password` cookie string (or `ZINDER_NODE__AUTH__PATH` for mounted files) |

Set `ZINDER_OPS__LISTEN_ADDR=[::]:9108`, `ZINDER_QUERY__LISTEN_ADDR=[::]:9102`, `ZINDER_COMPAT__LISTEN_ADDR=[::]:9067`, and `ZINDER_SECURITY__ALLOW_PUBLIC_BIND=true` (plus `ZINDER_EXPLORER__LISTEN_ADDR=[::]:9068` and `ZINDER_CIPHERSCAN__LISTEN_ADDR=[::]:9070` for `--preset explorer`) when platform health probes or private networking reach listeners off container loopback.

### Optional variables

| Variable | Effect |
| --- | --- |
| `ZINDER_DEPLOYMENT__PROFILE` | Preset (`light-wallet`, `wallet` default, or `explorer`; also selectable via `--preset`). |
| `ZINDER_STORAGE__FULL_BLOCKS` | Set `true` (or pass `--full-blocks`) to retain all raw blocks and transactions locally (`raw_blob_policy = "all"`). |
| `ZINDER_STORAGE__DATA_DIR` | Root persistent storage directory (defaults to `/var/lib/zinder`), from which canonical, wallet, secondary, checkpoint, and explorer paths derive. |
| `ZINDER_NODE__INDEXER_GRPC_ADDR` | Optional node indexer gRPC URL (`http://...` or `https://...` for mTLS); falls back to JSON-RPC mempool polling when unset. |
| `ZINDER_INGEST__SOURCE` | `zebra-json-rpc` (default) or `zebra-indexer-grpc`. |
| `RUST_LOG` | Log filter (default `info`; unparseable values stop startup). |

On hosts with fewer than 8 logical CPUs, also check [First sync on fewer than 8 logical CPUs](bulk-catchup-resource-tuning.md#first-sync-on-fewer-than-8-logical-cpus). To retain local raw block and transaction bytes, pass `--full-blocks` (`ZINDER_STORAGE__FULL_BLOCKS=true`, which sets `raw_blob_policy = "all"`) on fresh storage.

### Indexer TLS

For mTLS (such as Zakura off loopback), set `ZINDER_NODE__INDEXER_GRPC_ADDR` to `https://...` and either mount PEM files (`*_PATH`) or pass multi-line inline PEM env vars (`*_PEM`) natively supported by Zinder:

| Item | Path variable | Inline PEM variable |
| --- | --- | --- |
| CA verifying node (omit for system roots) | `ZINDER_NODE__INDEXER_TLS__CA_CERT_PATH` | `ZINDER_NODE__INDEXER_TLS__CA_CERT_PEM` |
| Client certificate chain | `ZINDER_NODE__INDEXER_TLS__CLIENT_CERT_PATH` | `ZINDER_NODE__INDEXER_TLS__CLIENT_CERT_PEM` |
| Client private key | `ZINDER_NODE__INDEXER_TLS__CLIENT_KEY_PATH` | `ZINDER_NODE__INDEXER_TLS__CLIENT_KEY_PEM` |

Set `ZINDER_NODE__INDEXER_TLS__SERVER_NAME` if the node certificate names another host. Rotate inline PEM secrets by updating variables and redeploying.

### Fallback node endpoints

Configure fallbacks starting at position `1` ([node endpoint failover](../architecture/chain-ingestion.md#node-endpoint-failover)):

| Variable | Value |
| --- | --- |
| `ZINDER_NODE_FALLBACKS__1__JSON_RPC_ADDR` | `http://zakura.railway.internal:18232` |
| `ZINDER_NODE_FALLBACKS__1__AUTH__METHOD` | `cookie` |
| `ZINDER_NODE_FALLBACKS__1__AUTH__COOKIE` | Fallback node cookie |
| `ZINDER_NODE_FALLBACKS__1__INDEXER_GRPC_ADDR` | Fallback indexer gRPC URL |
| `ZINDER_NODE_FALLBACKS__1__BROADCAST_TIMEOUT_SECS` | `7` (not inherited from `[node]`) |

Indexer TLS variables follow the same prefix (for example, `ZINDER_NODE_FALLBACKS__1__INDEXER_TLS__CLIENT_KEY_PEM`).

## Ports

| Port | Serves | Reachable from |
| --- | --- | --- |
| `9067` | lightwalletd `CompactTxStreamer` gRPC (plaintext) | Platform/cluster private network |
| `9102` | [Native gRPC](../reference/integration-surfaces.md#match-your-client-to-the-server) (plaintext) | Platform/cluster private network |
| `9068` | `ExplorerQuery` gRPC (plaintext, `explorer` preset) | Platform/cluster private network |
| `9070` | Cipherscan REST adapter (`explorer` preset) | Platform/cluster private network |
| `9108` | Supervisor T=0 `/healthz`, `/readyz`, and aggregated `/metrics` | Private network + platform/cluster probes |
| `9100`, `9101` | Ingest and projector control | Container loopback only |

Never expose `9067`, `9102`, `9068`, `9070`, or `9108` directly to the public internet without TLS, limits, and auth in front ([Before you expose it](deploying.md#before-you-expose-it)).

## Deploy on Railway

1. Create a service from `ghcr.io/zcashfoundation/zinder:vX.Y.Z` (or a custom Dockerfile target `--target zinder`).
2. Attach a volume at `/var/lib/zinder` (ensure UID/GID `10001` ownership if Railway mounts as root, e.g. via volume permissions/init or `RAILWAY_RUN_UID=0` disabled where platform supports non-root volumes; check platform mount permissions).
3. Set `PORT=9108` and `RAILWAY_DEPLOYMENT_DRAINING_SECONDS=30` (`zinder serve` waits up to 20 seconds for graceful child drain on `SIGTERM`).
4. Set restart policy to **Always**.
5. Set health-check path to `/healthz`: `zinder serve` binds `:9108/healthz` at **T=0** (HTTP 200 immediately while stores build), so container startup succeeds even during multi-hour Mainnet syncs. Monitor `/readyz` on `:9108` separately before routing client traffic.

Clients reach `<service>.railway.internal:9067` and `:9102` over Railway private IPv6. Scrape aggregated Prometheus metrics from `127.0.0.1:9108/metrics` (or `<service>.railway.internal:9108/metrics`); see [Measure a wallet-serving deployment](serving-census.md).

<a id="kubernetes-statefulset"></a>

## Deploy on Kubernetes (`StatefulSet`)

Check the image before applying the example. It pins v0.37.1, which predates support for the current ZIP 248 version 7 format. For NU8, choose a [release](https://github.com/ZcashFoundation/zinder/releases) that understands the network upgrade and [check the node](upgrading-the-node.md). Moving from v0.37.1 across [v0.38.0](https://github.com/ZcashFoundation/zinder/releases/tag/v0.38.0) requires a fresh volume for the rebuilt index. Keep the old volume for rollback.

[deploy/kubernetes/statefulset.yaml](../../deploy/kubernetes/statefulset.yaml) packages the single-volume `zinder serve` pattern as a single-replica Kubernetes `StatefulSet` (`replicas: 1`) with a `zinder-config` `ConfigMap` and one headless `Service`. Create the `zinder-node-cookie` `Secret` before you apply it. The pod mounts it at `/var/run/auth`, so it needs a `.cookie` key that holds your node's cookie. The manifest also sets:

- **Storage & permissions:** `volumeClaimTemplates` requests a `ReadWriteOnce` `PersistentVolumeClaim` mounted at `/var/lib/zinder`, with pod `securityContext.fsGroup: 10001`, `runAsNonRoot: true`, `runAsUser: 10001`, and `runAsGroup: 10001` so the distroless non-root container owns its RocksDB stores cleanly.
- **T=0 probes:** `startupProbe` (`periodSeconds: 5`, `failureThreshold: 12`, up to 60 s to bind) and `livenessProbe` (`initialDelaySeconds: 10`, `periodSeconds: 30`, `failureThreshold: 3`) run `zinder healthcheck` against `/healthz` on `:9108`, while `readinessProbe` runs `zinder healthcheck --ready` against `/readyz` on `:9108` so Kubernetes `Service` endpoints admit wallet traffic only after `ingest`, `projector`, and serving listeners reach `ready`.
- **Single-replica constraint:** Keep `replicas: 1`. Because RocksDB secondaries share one local filesystem with their writers, you cannot scale `StatefulSet` replicas or convert to a stateless `Deployment` on `rocksdb`. For stateless readers, use the `postgres` topology ([Stateless readers on PostgreSQL](deploying.md#stateless-readers-on-postgresql)).

## What a fresh sync looks like

While building on empty `/var/lib/zinder`, `/healthz` answers HTTP 200 and `/readyz` reports `{"status":"not_ready","phase":"bootstrapping_canonical",...}` -> `"catching_up_wallet_projection"` -> `"waiting_for_serving_listeners"` -> `"ready"`. Under `explorer`, `ready` waits for neither the views nor the Explorer and Cipherscan listeners. The Explorer attaches the views once the materializer records the view store's manifest. Poll `:9108/readyz` (or exec `zinder healthcheck --ready`) to inspect per-role progress. See [Initial sync](initial-sync.md) for construction mechanics.

## Private backups

See [Backups and Edge Snapshots](private-backups.md) for coherent `zinder backup` capture, verification, and replacement on a fresh volume.

## Failure handling

`zinder serve` binds `/healthz` at T=0, monitors child processes and `/readyz`, and drains children for up to 20 seconds on `SIGTERM`. When a core role or the deployment's only reader exits unexpectedly, the supervisor **fails fast**: it drains the other roles and exits non-zero, so Railway or Kubernetes restarts the container cleanly.

Beside `zinder-query`, `zinder-compat-lightwalletd`, `zinder-explorer`, `zinder-compat-cipherscan`, and `zinder-materializer` fail alone ([Core and bundled roles](../architecture/overview.md#core-and-bundled-roles)). When one exits, the other roles keep serving and the supervisor restarts it, waiting 1 second and doubling the wait for each further failure in a row. A stopped role closes its listener until it restarts; a stopped materializer stops updating the views. `/readyz` returns HTTP 503 while lightwalletd compatibility restarts, because the platform routes `:9067` behind it, and stays ready while the other roles restart. After 5 restarts in a row, a role stays down and reports why in `/readyz`; lightwalletd compatibility instead drains every role so the platform restarts the container. Alert on `zinder_supervisor_role_ready` and `zinder_supervisor_role_restarts_total` for each role whose port the platform routes to.

| Symptom | Cause | Container behavior | Action |
| --- | --- | --- | --- |
| A core role or the only reader exits | Crash, invalid config, or `schema_mismatch` / `node_capability_missing` | Fail-fast drains siblings and exits non-zero | Inspect failing role log (`child role ... exited`). |
| Lightwalletd compatibility, the Explorer, Cipherscan, or the materializer exits beside `zinder-query` | Crash, invalid config, or a schema mismatch in that role | The other roles keep serving, and `/readyz` lists the role as `restarting` until the supervisor restarts it | Inspect its log (`supervised role stopped`). A transient fault needs no action. |
| A role that fails alone keeps failing | A fault that a restart does not clear | After 5 restarts in a row, `/readyz` lists it as `exited` with its last exit. Lightwalletd compatibility instead drains every role and exits non-zero | Inspect its log (`supervised role keeps failing`), fix the cause, and restart the container to start it again. |
| Ingest cannot reach node | Node outage | Readers keep serving stored data while ingest retries; `/readyz` reports `not_ready` on ingest / `degraded` on readers | Restore node (a restart cannot open ingest until a node answers). |
| Ingest reports `upstream_not_ready` | Node syncing | Keeps serving stored data indefinitely | Wait for node. |
| Readers refuse with `REORG_WINDOW_EXCEEDED` | Reorg deeper than `ZINDER_INGEST__REORG_WINDOW_BLOCKS` (default 1000) | Stays up serving typed refusal | Verify node chain, then rebuild on empty paths. |
| Ingest/readers report `canonical_store_damaged` | Checkpoint row failed verification (`tree_state_verification_mismatch`) | Stays up; readers refuse with `SERVICE_NOT_READY` | Rebuild canonical store. |
| Ingest logs `settled_segment_payload_verification_failed` | A background check failed | The writer can stay ready. Readers check unverified rows on first use. | [Check the affected stride and storage](#check-background-verification). |
| Projector reports `wallet_transition_limit_exceeded` | Oversized atomic wallet transition | Stays up, parked | See [below](#wallet-transition-exceeds-its-logical-byte-limit). |

### Check background verification

After an upgrade or restore, ingest can become ready while it [verifies settled segments](../architecture/storage-backend.md#admission-and-background-verification). Watch the writer's [deferred stride count](../reference/metrics.md#settled-segment-readers) on `/metrics`. Let the scan finish while the count falls. Repeated restarts can keep interrupting the same stride.

If the count stops falling or a check fails, look for these events in the ingest log.

- `settled_segment_payload_verification_not_started` reports a thread or directory error. Correct it and restart the writer to retry.
- `settled_segment_payload_verification_failed` identifies the affected height range. Save the error and check the volume for I/O errors. Leave `segments-verification-failed` in the canonical store so the next start checks unverified strides before serving.
- `settled_segment_payload_verification_failure_not_recorded` means ingest could not save the marker. Check free space and write permissions. If the last attempt fails (`retrying=false`), a restart can defer the failed stride again.

If the writer still refuses the data after you fix the storage problem, [restore a verified backup](private-backups.md#restore-on-an-empty-host) or rebuild on a fresh volume.

### Wallet transition exceeds its logical-byte limit

When a deep reorg or busy-address transition exceeds `projector.follow.max_transition_logical_bytes` (default `536870912`), the projector logs `wallet_projection_following_parked`, leaves the wallet unchanged, and reports `wallet_transition_limit_exceeded` (`required_bytes`, `configured_bytes`) on `/readyz`. Query and compat keep serving briefly, then return `SERVICE_NOT_READY`.

Recover by setting `ZINDER_PROJECTOR__FOLLOW__MAX_TRANSITION_LOGICAL_BYTES` well above `required_bytes` (at most `1073741824`) and redeploying, adding `1.5x` the added byte delta to container/pod RAM. If `required_bytes` exceeds `1073741824`, rebuild the wallet on a fresh volume and cut over.

## Serve the Explorer from the same volume

Pass `--preset explorer` (or set `ZINDER_DEPLOYMENT__PROFILE=explorer`) on `zinder serve` to add `zinder-materializer` (Explorer views), `zinder-explorer` (`ExplorerQuery` on `:9068`), and `zinder-compat-cipherscan` (`:9070`). Add RAM and disk beyond the 8 GB `wallet` minimum. To rebuild materialized views after a schema change, move `/var/lib/zinder/canonical/materialized-views` out of the canonical directory on the same volume and restart (`zinder-index` / `zinder serve`).

## Standalone canonical writer (`zinder index`)

To run the canonical (and optional projector) writers separately from `zinder serve --readers-only` on shared local storage, use `zinder index --preset <light-wallet|wallet|explorer>` (default ops listener `:9105`). `zinder index` shares the same distroless image and `ZINDER_*` / `*_PEM` environment schema.
