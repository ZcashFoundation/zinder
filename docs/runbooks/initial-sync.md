# Initial sync

<!-- description: Follow your first Zinder sync, check when wallets can connect, and find out how to recover if indexing stops. -->

Zinder first builds its chain index, then any additional stores your preset needs. A `light-wallet` server skips the wallet store. The `wallet` preset builds one to answer transparent address queries locally.

**Let the first build finish.** A restart [discards unfinished work](#restarts-during-the-first-sync). Once Zinder publishes a store, it can reopen it after a restart.

## Before you start

- [Check your archive node](deploying.md#check-your-node) and wait for it to sync.
- On RocksDB, [size the host](deploying.md#what-you-need) and start with an empty or absent `storage.path`. Leave `wallet.path` absent. The projector treats even an empty directory as an existing wallet store.
- On PostgreSQL, [prepare the bucket, initialize the schema, and grant access](shared-index.md#prepare-the-stores) before starting the writer.
- [Choose your preset](deploying.md#choose-a-profile), full block retention, and [wallet verification settings](deploying.md#wallet-verification) before starting.

## Start and watch the sync

1. Start [a local server](deploying.md#personal-node-compose), [a VM deployment](deploying-on-a-vm.md), or [a PostgreSQL writer](shared-index.md#start-one-writer).
2. With separate writers and readers, poll the writer’s `/readyz` on port `9105` for Mainnet while stores are building. Once the readers start, poll their `/readyz` on port `9108` and run the smoke calls in the [quickstart](deploying.md#quickstart-with-docker-compose). In a single `zinder serve` process, follow the whole startup on port `9108`. See [Readiness](../reference/readiness.md#readiness-causes) for every `/readyz` cause.

On RocksDB, `zinder serve` publishes the chain index first. With `wallet` and `explorer`, readers also wait for the wallet index. The `explorer-materializer` starts after the chain index opens and can build views while wallets sync. The explorer can answer [queries that use only the chain index](../architecture/explorer-plane.md) while it waits for the views.

In a split deployment, `zinder serve --readers-only` waits for the [stores its preset needs](../features.md#deployment-profiles). After a restart it can reuse published stores. Check `/readyz` before routing traffic. The startup log entry `phase=ready` only means the process has started.

## Phases

| Phase | Runtime | What it does | `/readyz` while running | Progress signals |
| --- | --- | --- | --- | --- |
| Node checks | `ingest` | Verifies network, genesis block, archive capability, and upgrade table | `starting` | Logs `phase=connect_node`, `phase=check_schema` |
| Canonical construction | `ingest` | Fixes `target_height` one reorg window below the node tip ([why](../architecture/chain-ingestion.md#fresh-construction)) and loads blocks into `<canonical>.building` before publishing | `syncing`, `phase: "bulk_catchup"`, updating `current_height`, `target_height`, and shrinking `lag_blocks` | `zinder_ingest_construction_loaded_height` rises toward `zinder_ingest_construction_target_height`, `zinder_readiness_sync_lag_blocks` falls, `zinder_ingest_source_segment_connected_blocks_total` rises. Look for `canonical_fresh_construction_started` and `canonical_fresh_construction_ready` in the logs. |
| Canonical catch-up | `ingest` | Appends the remaining reorg window plus blocks mined during construction and loads mempool | `syncing` until lag ≤ `ingest.follow.lag_threshold_blocks` (1) and mempool hydrates | `zinder_ingest_canonical_tip_height` rises as `zinder_ingest_canonical_lag_blocks` falls |
| Wallet build start | `wallet-projector` | Opens the canonical secondary and verifies the writer fence | `syncing` (`replica_lagging` or `writer_status_unavailable` after fence timeout) | Retries automatically without exiting |
| Wallet construction | `wallet-projector` | Bulk-loads through the settled tip using cgroup-scaled sort memory. Temporary runs go in `<wallet>.projection-load-staging` | `syncing`, `target_height` set to canonical tip | The staging directory grows. At completion, `wallet_projection_construction_complete` reports `build_seconds`. |
| Wallet catch-up | `wallet-projector` | Refreshes the canonical secondary, applies the replay tail, and publishes READY with the authenticated cursor. Then follows retained events as they arrive | `syncing` until caught up to canonical tip | `current_height` approaches `target_height` |
| Serving admission | `query`, `lightwalletd` | Opens matching canonical/wallet secondaries and verifies chain alignment | `starting`, `replica_lagging`, `writer_status_unavailable`, or `canonical_tip_unconfirmed` | Readers return `ready` once admitted |

Under `wallet-serving` coverage with Explorer views off, ingest densifies tree-state checkpoints during construction (`every-block` by default, or `commitment-budget` when configured) so tree-state reads hit stored checkpoints immediately at `READY`. See [Bulk-catchup resource tuning](bulk-catchup-resource-tuning.md) for cgroup-scaled budgets and smaller-CPU options.

## When each runtime becomes ready

Route wallet traffic only after `/readyz` returns `200` on `zinder-serve` (or all split reader `/readyz` endpoints) and smoke calls succeed ([Per-runtime readiness](../reference/readiness.md#per-runtime-readiness)). To expose traffic externally, follow [Exposing over TLS](exposing-over-tls.md).

## Restarts during the first sync

Any restart (clean stop or crash/OOM) before publication discards unfinished staging and restarts that store's build from scratch:

| Stopped while | On restart |
| --- | --- |
| `ingest` is loading blocks | Deletes `<canonical>.building`, logs `canonical_unpublished_construction_restarted`, and rebuilds from genesis to a new target tip |
| `ingest` finished publication but hadn't moved the store into place | Installs the published store without rebuilding |
| `wallet-projector` is building | Keeps the published canonical store, discards `<wallet>` staging (`wallet_projection_unpublished_build_discarded`), and rebuilds the wallet store |
| Any runtime after its store is published | Reopens the published store and resumes following |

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

| Symptom | Cause | Action |
| --- | --- | --- |
| PostgreSQL writer reports `STORE_UNINITIALIZED` | The chain schema is missing or empty | Check the database and schema names. For a new index, [initialize the schema](shared-index.md#initialize-postgresql-as-the-schema-owner) with the writer’s preset. |
| Projector logs `postgres_wallet_schema_waiting` with `STORE_UNINITIALIZED` | The wallet schema is missing or empty | Check the wallet schema name. For a new wallet index, run `zinder migrate apply --preset wallet` as the owner and grant the [wallet roles](../architecture/storage-backend.md#wallet-schema-and-roles) access. |
| Ingest exits at startup; `/readyz` showed `node_capability_missing` for `historical_block_bodies` | Node is pruned or hides storage mode, and no store exists yet | Point ingest at an archive node |
| Ingest or projector restarts with exit code 137 | Out of memory (OOM) | Tune budgets or raise container ceiling in [Bulk-catchup resource tuning](bulk-catchup-resource-tuning.md) |
| Mainnet `docker compose up` waits for `zinder-index` | Canonical or wallet construction still in progress | Leave `zinder-index` running and follow `/readyz` on `:9105`. If Compose exits, follow the recovery step in the [quickstart](deploying.md#quickstart-with-docker-compose). |
| Single-volume container `/readyz` stays `503` during Mainnet build | Construction still in progress (`phase: "bootstrapping_canonical"` or `"catching_up_wallet_projection"`) | Point platform liveness probes at T=0 `/healthz` (`:9108`) and wait for `/readyz` (`:9108`) ([Deploying the single-volume container](deploying-single-volume.md)) |
| Construction stops with `capability_missing` on tree-state or subtree read | Zakura node built with fast sync | Use a non-fast-sync node |
| Projector exits with `wallet construction needs ... temporary bytes in one sorter` or `stopped a sorter whose input had not ended` | `wallet_projector.build.max_temporary_file_bytes_per_sorter` below required spill size | Unset to use default (192 GiB) or raise above reported figure and ensure free disk space |
| Projector fails with disk-full late in construction | Too little free space for the temporary sort files | The canonical store stays on disk, and the wallet build starts again from scratch. The projector deletes the failed build's temporary files when it restarts. Beside the canonical store, free the space [Mainnet disk](deploying.md#mainnet-disk) gives for a wallet store on its own volume, then restart |
| Ingest reports a canonical build already in progress | Another process holds the canonical path's build lock | Stop the duplicate writer or schema operation. Do not delete `<canonical>.build-lock` |
| Projector exits with `wallet projection build at ... is in progress` | Second projector using same wallet path | Stop the duplicate projector. Do not delete `<wallet>.build-lock` |
| Projector stays at `replica_lagging` or `writer_status_unavailable` | Secondary trailing or ingest control unreachable | Check ingest health and matching `ingest.token` |
| Readers stay at `canonical_tip_unconfirmed` | Ingest restarted and has not confirmed tip with node | Restore node connectivity; do not restart readers |
