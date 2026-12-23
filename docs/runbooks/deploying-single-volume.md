<a id="deploying-the-single-volume-container--kubernetes"></a>

# Run Zinder in one container

Run `zinder serve` in one container on Railway or in a Kubernetes pod. All roles share one memory limit and one persistent volume. [Choose a preset and size your host](deploying.md#choose-a-preset) before the first sync.

**Let the first sync finish.** Restarting Zinder before it publishes the index [discards the unfinished build](initial-sync.md#restarts-during-the-first-sync). Once published, the index survives container restarts on the same volume.

To serve transaction bodies locally, set `ZINDER_STORAGE__FULL_BLOCKS=true` before the first sync. [Changing this setting](../reference/configuration.md#retain-full-blocks) requires a rebuild.

## Get the image

Pin the public `amd64` or `arm64` image to a release tag or digest. The image runs `zinder` directly and has no shell.

```text
ghcr.io/zcashfoundation/zinder:vX.Y.Z
```

On AMD64 hosts that lack the [optimized CPU features](deploying.md#private-or-standard-mainnet-vm),
use `ghcr.io/zcashfoundation/zinder:vX.Y.Z-portable`.

To build an unreleased commit, run this from the repository root.

```bash
docker build -f deploy/Dockerfile --target zinder \
  -t "<registry>/zinder:$(git rev-parse --short HEAD)" .
```

## Configure the container

Mount a persistent volume at `/var/lib/zinder` and give the container user (`10001:10001`) write access. Allow at least 8 GB of RAM for `wallet` and 16 GB for `explorer` or concurrent block downloads. On smaller hosts, check [first sync on fewer than 8 logical CPUs](bulk-catchup-resource-tuning.md#first-sync-on-fewer-than-8-logical-cpus).

### Connect to Zebra

Use **HTTP Basic authentication** for independently managed Zebra and Zinder containers. A fixed username and password let either service restart without requiring other clients to pick up a new cookie.

Keep Zebra’s JSON-RPC port private. Basic authentication sends the password with each request. Use a TLS proxy or an encrypted tunnel between hosts.

1. Store a generated password in your platform’s secret manager. Mount it read-only in Zebra at `/run/secrets/rpc_password`, without a trailing newline.
2. Set these [Zebra container variables](https://github.com/ZcashFoundation/zebra/blob/v8.0.1/book/src/user/docker.md#static-credentials) on the private network.

   ```text
   ZEBRA_RPC__LISTEN_ADDR=0.0.0.0:8232
   ZEBRA_RPC__RPC_USER=zinder
   ZEBRA_RPC__RPC_PASSWORD_FILE=/run/secrets/rpc_password
   ```

3. Inject the same password into Zinder as `ZINDER_NODE__AUTH__PASSWORD`. Set the following variables for Mainnet, replacing `zcash-node` with your node’s private service name.

   ```text
   ZINDER_NETWORK__NAME=zcash-mainnet
   ZINDER_NODE__JSON_RPC_ADDR=http://zcash-node:8232
   ZINDER_NODE__AUTH__METHOD=basic
   ZINDER_NODE__AUTH__USERNAME=zinder
   ```

If you switch an existing Zebra node to Basic authentication, update every client that uses its cookie. Zebra stops writing the cookie when you configure a fixed password. Remove `ZINDER_NODE__AUTH__PATH` and `ZINDER_NODE__AUTH__COOKIE` from Zinder before starting it.

### Configure listeners

For private network access from other containers or platform probes, set these variables on Zinder.

```text
ZINDER_SECURITY__ALLOW_PUBLIC_BIND=true
ZINDER_OPS__LISTEN_ADDR=[::]:9108
ZINDER_QUERY__LISTEN_ADDR=[::]:9102
ZINDER_LIGHTWALLETD__LISTEN_ADDR=[::]:9067
```

For `explorer`, also set `ZINDER_EXPLORER_QUERY__LISTEN_ADDR=[::]:9068` and `ZINDER_CIPHERSCAN__LISTEN_ADDR=[::]:9070`. See [environment variables](../reference/configuration.md#environment-variables) for other settings, including [indexer TLS and fallback nodes](../reference/configuration.md#the-node-sections).

## Ports

| Port | Serves | Reachable from |
| --- | --- | --- |
| `9067` | lightwalletd `CompactTxStreamer` gRPC (plaintext) | Platform/cluster private network |
| `9102` | [Native gRPC](../reference/integration-surfaces.md#match-your-client-to-the-server) (plaintext) | Platform/cluster private network |
| `9068` | `ExplorerQuery` gRPC (plaintext, `explorer` preset) | Platform/cluster private network |
| `9070` | Cipherscan REST adapter (`explorer` preset) | Platform/cluster private network |
| `9108` | Supervisor `/healthz`, `/readyz`, and aggregated `/metrics` | Private network + platform/cluster probes |
| `9100`, `9101` | Ingest and projector control | Container loopback only |

Keep the operations port private. Before exposing client ports, [set up TLS, access controls, and rate limits](deploying.md#before-you-expose-it).

## Deploy on Railway

1. Create a service from `ghcr.io/zcashfoundation/zinder:vX.Y.Z` (or a custom Dockerfile target `--target zinder`).
2. Attach the volume and [configure the container](#configure-the-container). Use a sealed variable for `ZINDER_NODE__AUTH__PASSWORD`.
3. Set `PORT=9108` and `RAILWAY_DEPLOYMENT_DRAINING_SECONDS=30` to allow time for a graceful shutdown.
4. Set the restart policy to **Always** and the health check path to `/healthz`. Wait for `/readyz` to return HTTP 200 before routing client traffic.

Clients reach `<service>.railway.internal:9067` and `:9102` over Railway private IPv6. Scrape aggregated Prometheus metrics from `127.0.0.1:9108/metrics` (or `<service>.railway.internal:9108/metrics`); see [Measure a wallet-serving deployment](serving-census.md).

<a id="kubernetes-statefulset"></a>

## Deploy on Kubernetes (`StatefulSet`)

The StatefulSet keeps RocksDB on one volume. For a shared PostgreSQL index, start with the [schema owner Job](shared-index.md#initialize-postgresql-as-the-schema-owner).

Check the image before applying the example. Replace its tag with a [release](https://github.com/ZcashFoundation/zinder/releases) that understands the active network upgrade, and [check the node](upgrading-the-node.md).

1. [Configure Zebra](#connect-to-zebra). In Zinder’s namespace, create a Secret named `zinder-node-rpc` with the same `username` and `password`. The pod reads both keys as environment variables.
2. In [the StatefulSet example](../../deploy/kubernetes/statefulset.yaml), set `ZINDER_NODE__JSON_RPC_ADDR` in `zinder-config` to your private RPC endpoint. Keep `replicas: 1` because all RocksDB roles share the pod’s volume.
3. Apply the manifest. The startup and liveness probes check `/healthz` during the initial sync. The readiness probe waits for `/readyz` before the Service sends client traffic to the pod.

When you rotate the password, update the Secret and restart Zebra and the Zinder pod to load the new value.

## What a fresh sync looks like

While building on empty `/var/lib/zinder`, `/healthz` answers HTTP 200 and `/readyz` reports `{"status":"not_ready","phase":"bootstrapping_canonical",...}` -> `"catching_up_wallet_projection"` -> `"waiting_for_serving_listeners"` -> `"ready"`. Under `explorer`, `ready` waits for neither the views nor the Explorer and Cipherscan listeners. The Explorer attaches the views once the materializer records the view store's manifest. Poll `:9108/readyz` (or exec `zinder healthcheck --ready`) to inspect per-role progress. See [Initial sync](initial-sync.md) for construction mechanics.

## Private backups

See [Backups and Edge Snapshots](private-backups.md) for coherent `zinder backup` capture, verification, and replacement on a fresh volume.

## Failure handling

For single-host `RocksDB` deployments under the `light-wallet` and `wallet` presets, `zinder serve` runs in a single OS process sharing one block cache and direct in-process epoch publication with zero secondary `RocksDB` instances. Under `light-wallet`, it opens only the canonical primary store; under `wallet`, it opens the canonical and wallet primary stores. It omits the loopback `IngestControl` and `zinder-query` (`127.0.0.1:9102`) hops by default, binding the native gRPC listener only when `ZINDER_QUERY__LISTEN_ADDR` is explicitly configured. When `ZINDER_INGEST_CONTROL__LISTEN_ADDR` or `ZINDER_PROJECTOR_CONTROL__LISTEN_ADDR` is explicitly set (for example, for online backups), `zinder serve` stays on the multi-process supervisor path. Core background tasks stop the process non-zero on unexpected failure, while optional capability tasks stay degraded without dropping wallet listener readiness.

For the `explorer` preset, `zinder index`, `zinder serve --readers-only`, and PostgreSQL deployments, `zinder serve` binds `/healthz` at T=0, monitors child processes and `/readyz`, and drains children for up to 20 seconds on `SIGTERM`. When a core role or the deployment's only reader exits unexpectedly, the supervisor **fails fast**: it drains the other roles and exits non-zero, so Railway or Kubernetes restarts the container cleanly.

Beside `zinder-query`, `zinder-lightwalletd`, `zinder-explorer-query`, `zinder-cipherscan`, and `zinder-explorer-views` fail alone ([Core and bundled roles](../architecture/overview.md#core-and-bundled-roles)). When one exits, the other roles keep serving and the supervisor restarts it, waiting 1 second and doubling the wait for each further failure in a row. A stopped role closes its listener until it restarts; a stopped materializer stops updating the views. `/readyz` returns HTTP 503 while lightwalletd compatibility restarts, because the platform routes `:9067` behind it, and stays ready while the other roles restart. After 5 restarts in a row, a role stays down and reports why in `/readyz`; lightwalletd compatibility instead drains every role so the platform restarts the container. Alert on `zinder_supervisor_role_ready` and `zinder_supervisor_role_restarts_total` for each role whose port the platform routes to.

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

When a deep reorg or busy-address transition exceeds `wallet_projector.follow.max_transition_logical_bytes` (default `536870912`), the projector logs `wallet_projection_following_parked`, leaves the wallet unchanged, and reports `wallet_transition_limit_exceeded` (`required_bytes`, `configured_bytes`) on `/readyz`. Query and compat keep serving briefly, then return `SERVICE_NOT_READY`.

Recover by setting `ZINDER_WALLET_PROJECTOR__FOLLOW__MAX_TRANSITION_LOGICAL_BYTES` well above `required_bytes` (at most `1073741824`) and redeploying, adding `1.5x` the added byte delta to container/pod RAM. If `required_bytes` exceeds `1073741824`, rebuild the wallet on a fresh volume and cut over.

## Serve the Explorer from the same volume

Pass `--preset explorer` (or set `ZINDER_DEPLOYMENT__PRESET=explorer`) on `zinder serve` to add `zinder-explorer-views` (Explorer views), `zinder-explorer-query` (`ExplorerQuery` on `:9068`), and `zinder-cipherscan` (`:9070`). Add RAM and disk beyond the 8 GB `wallet` minimum. To rebuild materialized views after a schema change, move `/var/lib/zinder/canonical/materialized-views` out of the canonical directory on the same volume and restart (`zinder-index` / `zinder serve`).

## Standalone canonical writer (`zinder index`)

To run the canonical (and optional projector) writers separately from `zinder serve --readers-only` on shared local storage, use `zinder index --preset <light-wallet|wallet|explorer>` (default ops listener `:9105`). `zinder index` shares the same distroless image and `ZINDER_*` / `*_PEM` environment schema.
