# Initial sync

<!-- description: Follow your first Zinder sync, check when wallets can connect, and find out how to recover if indexing stops. -->

Zinder first builds its chain index, then any additional stores your preset needs. A `light-wallet` server skips the wallet store. The `wallet` preset builds one to answer transparent address queries locally.

## Choose a starting point

| What you have | How to start |
| --- | --- |
| A synced archive node | [Build from genesis](#before-you-start). Use this path to [enable wallet proofs](deploying.md#wallet-verification). |
| A signed snapshot and a trusted publisher key | [Start a new RocksDB index from a snapshot](private-backups.md#bootstrap-from-a-public-snapshot-pool). Zinder checks it against your node, then follows the chain and builds any wallet index your preset needs. |
| A private backup of your server | [Restore both RocksDB stores](private-backups.md#restore-on-an-empty-host) and check client cursors before accepting traffic. |

**Let the first build finish.** Restarting a [local build](#restarts-during-the-first-sync) can discard unfinished indexing work. An interrupted snapshot pool download can resume.

## Before you start

- [Check your archive node](deploying.md#check-your-node) and wait for it to sync. If you [start Zebra and Zinder together](deploying.md#personal-node-compose), Zinder follows Zebra as it syncs.
- For a new RocksDB index, [size the host](deploying.md#what-you-need) and choose unused paths for `storage.path` and `wallet.path`. Let Zinder create the directories. The projector treats even an empty directory as an existing wallet store.
- On PostgreSQL, [prepare the bucket, initialize the schema, and grant access](shared-index.md#prepare-the-stores) before starting the writer.
- [Choose your preset](deploying.md#choose-a-profile), full block retention, and [wallet verification settings](deploying.md#wallet-verification) before starting.
- If you’re using a snapshot, complete the [bootstrap steps](private-backups.md) before starting the writer. Leave the resulting chain index in place.

## Start and watch the sync

1. Start [a local server](deploying.md#personal-node-compose), [a VM deployment](deploying-on-a-vm.md), or [a PostgreSQL writer](shared-index.md#start-one-writer).
2. With separate writers and readers, poll the writer’s `/readyz` on port `9105` for Mainnet while stores are building. Once the readers start, poll their `/readyz` on port `9108` and run the smoke calls in the [quickstart](deploying.md#quickstart-with-docker-compose). In a single `zinder serve` process, follow the whole startup on port `9108`. See [Readiness](../reference/readiness.md#readiness-causes) for every `/readyz` cause.

On RocksDB, `zinder serve` publishes the chain index first. With `wallet` and `explorer`, readers also wait for the wallet index. The `explorer-materializer` starts after the chain index opens and can build views while wallets sync. The explorer can answer [queries that use only the chain index](../architecture/explorer-plane.md) while it waits for the views.

In a split deployment, `zinder serve --readers-only` waits for the [stores its preset needs](../features.md#deployment-profiles). After a restart it can reuse published stores. Check `/readyz` before routing traffic. The startup log entry `phase=ready` only means the process has started.

## Phases

During the first sync, a reader can stay unready for hours. Check the writer’s progress before restarting anything.

| Phase | What to look for |
| --- | --- |
| Check the node | Ingest verifies the network, genesis block, archive access, and upgrade schedule. The writer reports `starting`. |
| Build the chain index | During `bulk_catchup`, `current_height` rises toward a [fixed target](../architecture/chain-ingestion.md#fresh-construction) one reorg window below the node tip. |
| Catch up to the node | Ingest adds the remaining blocks, including those mined during the build, and loads the mempool. `lag_blocks` falls as the writer catches up. |
| Build the wallet index | If the preset needs one, the projector indexes settled blocks and applies newer events. Its height approaches the chain index’s height. |
| Start serving | Readers check that their indexes agree before reporting `ready`. |

<details>
<summary>Check RocksDB build logs and metrics</summary>

- **Node checks.** Look for `phase=connect_node` and `phase=check_schema`.
- **Chain index.** Between `canonical_fresh_construction_started` and `canonical_fresh_construction_ready`, compare `zinder_ingest_construction_loaded_height` with `zinder_ingest_construction_target_height`. The `zinder_ingest_source_segment_connected_blocks_total` counter rises as ingest connects blocks.
- **Catch-up.** Watch `zinder_ingest_canonical_tip_height` rise and `zinder_ingest_canonical_lag_blocks` fall. The writer waits for the mempool and the configured lag threshold (one block by default).
- **Wallet index.** The projector opens the chain index and checks the writer’s status. It retries if the copy lags or the writer is unreachable. Temporary sort files grow in `<wallet>.projection-load-staging`. The `wallet_projection_construction_complete` log entry reports `build_seconds`.

See [metrics](../reference/metrics.md) and [resource tuning](bulk-catchup-resource-tuning.md) for sync lag, tree checkpoints, and memory limits.

</details>

## When each runtime becomes ready

Route wallet traffic only after `/readyz` returns `200` on `zinder-serve` (or all split reader `/readyz` endpoints) and smoke calls succeed ([Per-runtime readiness](../reference/readiness.md#per-runtime-readiness)). To expose traffic externally, follow [Exposing over TLS](exposing-over-tls.md).

## Restarts during the first sync

A local build starts over if it stops before Zinder publishes the store. [Snapshot pool downloads](private-backups.md#resume-an-interrupted-download) keep their own progress.

| When a RocksDB process stops | What happens on restart |
| --- | --- |
| While ingest loads blocks | Ingest discards the unfinished chain index and builds from genesis with a new target. |
| After ingest publishes the index but before it moves the files into place | Ingest installs the published store. |
| While the wallet projector builds | The projector keeps the chain index and rebuilds the wallet index. |
| After the stores are in place | Zinder reopens them and follows new blocks. |

Look for `canonical_unpublished_construction_restarted` or `wallet_projection_unpublished_build_discarded` to identify which build restarted.

During a running build, `ingest` can continue on a configured
`[node_fallbacks.N]` endpoint after retries for transport or node-not-ready
failures expire. Each standby must be ready, report `pruned: false`, use the same
network and activation table, and hold the fixed build-tip block. Check
`active_node.position` in ingest's `/readyz` and look for
`node_endpoint_switched` in its logs.

If ingest logs `node_endpoint_switch_unavailable` and exits, inspect
`node_endpoint_excluded` and `node_endpoint_skipped` for refusal reasons such
as `build_tip_mismatch` or `pruned`. Restore a qualifying node before restarting
ingest. Leave staging
directories under the writer's control while processes may be running. See
[Node endpoint failover](../architecture/chain-ingestion.md#node-endpoint-failover).

## Rebuild a refused wallet store

The `light-wallet` preset has no wallet projection to rebuild.

If Zinder refuses a wallet store, [check the plan for both stores](upgrading-zinder.md#read-the-plan).
Resolve any problem with the chain index first. When only the wallet needs
a rebuild, you can reuse the chain index.

| Operation | What the error identifies |
| --- | --- |
| A projector or reader opens a wallet at another schema | The error names the stored projection schema and the schemas this release accepts |
| A projector or reader opens a PostgreSQL wallet at a schema this release does not read | `this release does not read the wallet in schema 'wallet'` |
| A projector or reader opens a wallet built with another facts digest | The error names the stored facts digest version and the version carried by the canonical store |
| `zinder backup verify` or `zinder backup restore` checks a wallet at another schema | The error names the checkpoint schema and the schemas this release accepts |

To keep serving during the rebuild, follow the [side-by-side cutover procedure](deploying-on-a-vm.md#side-by-side-wallet-rebuild-and-cutover).

### Rebuild the wallet in place

These steps apply to RocksDB. On PostgreSQL, follow the [wallet schema and rebuild instructions](../architecture/storage-backend.md#postgresql-wallet-projection).

1. Verify a [backup](private-backups.md) with the old release. Drain traffic and stop every Zinder process in the deployment, including standalone `ingest` and `explorer-materializer` roles that do not open the wallet store. The new release restarts them, and a writer left running holds the RocksDB primary locks.
2. Move `wallet.path` aside for rollback. With `--data-dir`, the default path is `<data-dir>/wallet`. Leave the path absent. The projector treats even an empty directory as an existing store.
3. Start the new release with the same preset and storage settings. Use `zinder serve` for a single process. For split deployments, start `zinder index` before `zinder serve --readers-only`. The projector builds the wallet from the canonical store.
4. Before routing traffic, check that the readers return `200` on `/readyz`, confirm the expected block hash, and test a wallet read. Capture a new backup.

<a id="when-the-canonical-schema-changes"></a>

## Rebuild the chain index

[Check the upgrade plan](upgrading-zinder.md) before rebuilding. If the new binary can upgrade the chain index in place, keep the index and follow the steps for your storage engine.

A nonempty chain index without its required header reports `REBUILD_REQUIRED`. On RocksDB, a missing `construction_id` in `canonical-construction-manifest.v1.json` also requires a rebuild, even if the schema check succeeds. Startup verifies the [original manifest](../architecture/storage-backend.md#schema-admission) against the READY record, so editing the file won’t repair the store.

Keep the previous stores together for rollback. Choose [`storage.light_client_proofs`](../reference/configuration.md) before rebuilding. Build the chain index and its dependent projections in fresh directories or [new PostgreSQL schemas](shared-index.md#initialize-postgresql-as-the-schema-owner), then take a new backup.

To roll back across a canonical schema change, stop all Zinder
processes and restore the earlier release's compatible canonical store and
projections together. If you have no matching set, start the earlier release
with fresh paths for the canonical store, wallet projection, and any Explorer
materialized views so it can rebuild them together. You can keep the newer
stores in their own paths for a later upgrade.

## Problems

On RocksDB, `ingest` holds `<canonical>.build-lock` as long as it runs. The wallet projector holds `<wallet>.build-lock` while building the wallet store. **Leave both files in place.** The operating system releases the lock when the process exits, even though the file remains.

### The server is still starting

- **Compose waits for `zinder-index`.** Follow the writer’s `/readyz` on port `9105` for Mainnet. If Compose exits, follow the [recovery steps](deploying.md#quickstart-with-docker-compose).
- **A single container returns HTTP 503.** During `bootstrapping_canonical` or `catching_up_wallet_projection`, [check liveness](deploying-single-volume.md) with `/healthz` on port `9108` for Mainnet. Wait for `/readyz` before sending traffic.
- **A PostgreSQL writer reports `STORE_UNINITIALIZED`.** [Initialize the missing schema](shared-index.md#initialize-postgresql-as-the-schema-owner) using the writer’s preset, then grant access to the writer and readers.
- **Another build is in progress.** Check for a duplicate writer, schema operation, or projector using the same RocksDB path. Stop the duplicate process and leave the lock files alone.

### The node or index is behind

- **Missing `historical_block_bodies`.** Ingest needs an archive node that reports its storage mode. For missing tree states or subtrees on Zakura, use a node built without fast sync.
- **`replica_lagging` or `writer_status_unavailable` persists on RocksDB.** Check ingest health and make sure the projector and ingest use the same `ingest.token`.
- **`canonical_tip_unconfirmed`.** Restore the writer’s connection to the node so it can confirm the stored tip. Leave readers running.
- **`upstream_tip_regressed`.** [Check the height the node reports](../reference/readiness.md#when-the-node-rewinds) before counting confirmations.

### The build ran out of resources

- **Exit code 137.** Check whether the host killed the process for running out of memory. [Adjust the memory budget](bulk-catchup-resource-tuning.md) or raise the container limit if needed.
- **The projector reports a temporary file limit or a sorter that stopped early.** Check free space and `wallet_projector.build.max_temporary_file_bytes_per_sorter`. Unset the limit to use the 192 GiB default or raise it above the reported requirement.
- **The disk filled during the wallet build.** The chain index stays in place. [Free enough disk space](deploying.md#mainnet-disk) for the wallet build and its temporary files. On restart the projector removes the failed build’s temporary files and starts the wallet build again.
