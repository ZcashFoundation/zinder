# Initial sync

<!-- description: Follow your first Zinder sync, check when wallets can connect, and find out how to recover if indexing stops. -->

This runbook covers starting Zinder on empty storage: what each runtime builds, how to track construction progress on `/readyz` and `/metrics`, and how to recover if a build stops.

On an empty store, `zinder-ingest` builds the canonical store from genesis (or an edge snapshot; see [Backups and Edge Snapshots](private-backups.md)), `zinder-projector` derives the wallet store from it, and `zinder-query` and `zinder-compat-lightwalletd` start serving once both stores are published. Mainnet disk budgets are in [Size your host](deploying.md#what-you-need).

## Before you start

- Use a synced archive node. Check its [Mainnet support window](upgrading-the-node.md#check-mainnet-support). For Zakura, sync without fast sync so Zinder can read historical commitment trees. For [public Testnet after NU8](upgrading-the-node.md#public-testnet-after-nu8), confirm the node follows the canonical chain before indexing.
- `storage.path` (or `--data-dir` / `storage.data_dir`) is empty or absent, and `wallet.path` does not exist. The projector opens any existing `wallet.path`, even an empty directory, as a wallet store.
- Your `--preset` (`deployment.profile`) and `--full-blocks` (`storage.full_blocks` / `storage.raw_blob_policy`) match your intended configuration before starting (see [Step 1: Choose a preset](deploying.md#choose-a-profile)).

## Start and watch the sync

1. Run the start command from [Deploying Zinder](deploying.md#quickstart-with-docker-compose) or [Deploying on a VM](deploying-on-a-vm.md).
2. In Compose, poll the writer's `/readyz` on port `9105` for Mainnet while stores are building. Once the readers start, poll their `/readyz` on port `9108` and run the smoke calls in the [quickstart](deploying.md#quickstart-with-docker-compose). In a single `zinder serve` process, follow the whole startup on port `9108`. See [Readiness](../reference/readiness.md#readiness-causes) for every `/readyz` cause.

When `zinder serve` supervises writers, ingest publishes the canonical store and opens its control listener before the next writer starts. On the `explorer` preset, the materializer starts next and the projector right after it; nothing waits for the materializer to become ready. On the `wallet` and `explorer` presets, readers start once the wallet store is READY, which a restart finds at once and a first build reaches when the projector publishes it. A reader that starts behind the projector waits for it to catch up before it listens. The Explorer serves its canonical methods at once and attaches the view store once the materializer has recorded its manifest. The supervisor's `/readyz` never requires the materializer, nor the Explorer and Cipherscan when they run beside `zinder-query`. This order also applies to warm restarts. In split deployments, `zinder serve --readers-only` waits for the canonical store and, when the preset uses one, the wallet store to publish READY state before starting any reader.

A startup log line with `phase=ready` means startup wiring finished, not that `/readyz` is `200`.

## Phases

| Phase | Runtime | What it does | `/readyz` while running | Progress signals |
| --- | --- | --- | --- | --- |
| Node checks | `zinder-ingest` | Verifies network, genesis block, archive capability, and upgrade table | `starting` | Logs `phase=connect_node`, `phase=check_schema` |
| Canonical construction | `zinder-ingest` | Fixes `target_height` one reorg window below the node tip ([why](../architecture/chain-ingestion.md#fresh-construction)) and loads blocks into `<canonical>.building` before publishing | `syncing`, `phase: "bulk_catchup"`, updating `current_height`, `target_height`, and shrinking `lag_blocks` | `zinder_ingest_construction_loaded_height` rises toward `zinder_ingest_construction_target_height`, `zinder_readiness_sync_lag_blocks` falls, `zinder_ingest_source_segment_connected_blocks_total` rises; logs `canonical_fresh_construction_started` / `canonical_fresh_construction_ready` |
| Canonical catch-up | `zinder-ingest` | Appends the remaining reorg window plus blocks mined during construction and loads mempool | `syncing` until lag ≤ `ingest.follow.lag_threshold_blocks` (1) and mempool hydrates | `zinder_ingest_canonical_tip_height` rises; `zinder_ingest_canonical_lag_blocks` falls |
| Wallet build start | `zinder-projector` | Opens the canonical secondary and verifies the writer fence | `syncing` (`replica_lagging` or `writer_status_unavailable` after fence timeout) | Retries automatically without exiting |
| Wallet construction | `zinder-projector` | Bulk-loads through the settled tip using cgroup-scaled sort memory. Temporary runs go in `<wallet>.projection-load-staging` | `syncing`, `target_height` set to canonical tip | Staging directory grows; logs `wallet_projection_construction_complete` with `build_seconds` |
| Wallet catch-up | `zinder-projector` | Refreshes the canonical secondary, applies the replay tail, and publishes READY with the authenticated cursor. Then follows retained events as they arrive | `syncing` until caught up to canonical tip | `current_height` approaches `target_height` |
| Serving admission | `zinder-query`, `zinder-compat-lightwalletd` | Opens matching canonical/wallet secondaries and verifies chain alignment | `starting`, `replica_lagging`, `writer_status_unavailable`, or `canonical_tip_unconfirmed` | Readers return `ready` once admitted |

Under `wallet-serving` coverage with Explorer views off, ingest densifies tree-state checkpoints during construction (`every-block` by default, or `commitment-budget` when configured) so tree-state reads hit stored checkpoints immediately at `READY`. See [Bulk-catchup resource tuning](bulk-catchup-resource-tuning.md) for cgroup-scaled budgets and smaller-CPU options.

## When each runtime becomes ready

Route wallet traffic only after `/readyz` returns `200` on `zinder-serve` (or all split reader `/readyz` endpoints) and smoke calls succeed ([Per-runtime readiness](../reference/readiness.md#per-runtime-readiness)). To expose traffic externally, follow [Exposing over TLS](exposing-over-tls.md).

<a id="restarts-during-the-first-sync"></a>

## Restarts during the first sync

Any restart (clean stop or crash/OOM) before publication discards unfinished staging and restarts that store's build from scratch:

| Stopped while | On restart |
| --- | --- |
| `zinder-ingest` is loading blocks | Deletes `<canonical>.building`, logs `canonical_unpublished_construction_restarted`, and rebuilds from genesis to a new target tip |
| `zinder-ingest` finished publication but hadn't moved the store into place | Installs the published store without rebuilding |
| `zinder-projector` is building | Keeps the published canonical store, discards `<wallet>` staging (`wallet_projection_unpublished_build_discarded`), and rebuilds the wallet store |
| Any runtime after its store is published | Reopens the published store and resumes following |

During a running build, `zinder-ingest` can continue on a configured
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

<a id="rebuild-a-refused-wallet-store"></a>

## Rebuild a refused wallet store

On RocksDB, the `wallet` and `explorer` presets require wallet schema 6.
When upgrading from v0.42.0, rebuild the schema 5 wallet projection.
Keep the compatible schema 9 canonical store. Its facts digest remains at
version 5. The `light-wallet` preset has no wallet projection to rebuild.

Zinder refuses an incompatible wallet store without modifying it. If the
canonical store also fails [schema admission](../architecture/storage-backend.md#schema-admission),
rebuild it before rebuilding the wallet.

| Operation | Error message excerpt |
| --- | --- |
| A projector or reader opens a schema 5 wallet | `wallet store uses projection schema version 5, and this release reads only version 6` |
| A projector or reader opens a wallet built with facts digest version 2 | `wallet store was built against canonical facts digest version 2, and canonical stores carry version 5` |
| `zinder backup verify` or `zinder backup restore` checks a schema 5 wallet | `wallet checkpoint uses wallet schema version 5, and this release reads only version 6` |

To keep serving during the rebuild, follow the [side-by-side cutover procedure](deploying-on-a-vm.md#side-by-side-wallet-rebuild-and-cutover).

### Rebuild the wallet in place

1. Verify a [backup](private-backups.md) with the old release. Drain traffic and stop every Zinder process in the deployment, including standalone `zinder-ingest` and `zinder-materializer` roles that do not open the wallet store. The new release restarts them, and a writer left running holds the RocksDB primary locks.
2. Move `wallet.path` aside for rollback. With `--data-dir`, the default path is `<data-dir>/wallet`. Leave the path absent. The projector treats even an empty directory as an existing store.
3. Start the new release with the same preset and storage settings. Use `zinder serve` for a single process. For split deployments, start `zinder index` before `zinder serve --readers-only`. The projector builds a schema 6 wallet from the canonical store.
4. Before routing traffic, check that the readers return `200` on `/readyz`, confirm the expected block hash, and test a wallet read. Capture a new backup.

### Roll back to v0.42.0

v0.42.0 refuses schema 6 wallets. Drain traffic, stop the new processes,
and move the schema 6 wallet aside.
Restore the matching schema 5 wallet at `wallet.path` and restart v0.42.0.
If the saved wallet is unavailable or its cursor has expired, start
v0.42.0 with an absent `wallet.path` to rebuild from the compatible
canonical store. Repeat the readiness and read checks before routing
traffic back.

### When the canonical schema changes

When upgrading from v0.42.0, keep a compatible RocksDB canonical store at
schema 9. PostgreSQL changes from schema 12 to 13. Build a fresh PostgreSQL
canonical store and dependent projections in separate schemas, even with
proofs disabled. Keep the previous stores together for rollback.

For upgrades from earlier RocksDB versions, a canonical store older than
schema 9 also needs a fresh build. Choose
[`storage.light_client_proofs`](../reference/configuration.md) before a new
build. Capture a matching backup after rebuilding.

To roll back across a canonical schema change, stop all Zinder
processes and restore the earlier release's compatible canonical store and
projections together. If you have no matching set, start the earlier release
with fresh paths for the canonical store, wallet projection, and any Explorer
materialized views so it can rebuild them together. You can keep the newer
stores in their own paths for a later upgrade.

## Problems

The projector uses `<wallet>.build-lock` to hold exclusive access during construction. Remove any `projector.build_owner_hex` or `projector.lease_duration_seconds` settings from older configurations; the strict loader rejects them.

| Symptom | Cause | Action |
| --- | --- | --- |
| Ingest exits at startup; `/readyz` showed `node_capability_missing` for `historical_block_bodies` | Node is pruned or hides storage mode, and no store exists yet | Point ingest at an archive node |
| Ingest or projector restarts with exit code 137 | Out of memory (OOM) | Tune budgets or raise container ceiling in [Bulk-catchup resource tuning](bulk-catchup-resource-tuning.md) |
| Mainnet `docker compose up` waits for `zinder-index` | Canonical or wallet construction still in progress | Leave `zinder-index` running and follow `/readyz` on `:9105`. If Compose exits, follow the recovery step in the [quickstart](deploying.md#quickstart-with-docker-compose). |
| Single-volume container `/readyz` stays `503` during Mainnet build | Construction still in progress (`phase: "bootstrapping_canonical"` or `"catching_up_wallet_projection"`) | Point platform liveness probes at T=0 `/healthz` (`:9108`) and wait for `/readyz` (`:9108`) ([Deploying the single-volume container](deploying-single-volume.md)) |
| Construction stops with `capability_missing` on tree-state or subtree read | Zakura node built with fast sync | Use a non-fast-sync node |
| Projector exits with `wallet construction needs ... temporary bytes in one sorter` or `stopped a sorter whose input had not ended` | `projector.build.max_temporary_file_bytes_per_sorter` below required spill size | Unset to use default (192 GiB) or raise above reported figure and ensure free disk space |
| Projector fails with disk-full late in construction | Too little free space for the temporary sort files | The canonical store stays on disk, and the wallet build starts again from scratch. The projector deletes the failed build's temporary files when it restarts. Beside the canonical store, free the space [Mainnet disk](deploying.md#mainnet-disk) gives for a wallet store on its own volume, then restart |
| Projector exits with `wallet projection build at ... is in progress` | Second projector using same wallet path | Stop the duplicate projector; do not delete `<wallet>.build-lock` |
| Projector stays at `replica_lagging` or `writer_status_unavailable` | Secondary trailing or ingest control unreachable | Check ingest health and matching `ingest.token` |
| Readers stay at `canonical_tip_unconfirmed` | Ingest restarted and has not confirmed tip with node | Restore node connectivity; do not restart readers |
