# Initial sync

This runbook covers starting Zinder on empty storage: what each runtime builds, how to track construction progress on `/readyz` and `/metrics`, and how to recover if a build stops.

On an empty store, `zinder-ingest` builds the canonical store from genesis (or an edge snapshot; see [Backups and Edge Snapshots](private-backups.md)), `zinder-projector` derives the wallet store from it, and `zinder-query` and `zinder-compat-lightwalletd` start serving once both stores are published. Measured Mainnet sync times and disk budgets are in [Size your host](deploying.md#what-you-need).

## Before you start

- Your node is an archive Zebra 7.1.0 or non-fast-sync Zakura 1.9.0 on the target network and is fully synced.
- `storage.path` (or `--data-dir` / `storage.data_dir`) is empty or absent, and `wallet.path` does not exist. The projector opens any existing `wallet.path`, even an empty directory, as a wallet store.
- `ZINDER_PROJECTOR__BUILD_OWNER_HEX` (`projector.build_owner_hex`) is fixed across restarts (under `zinder serve` / unified `zinder`, omitting it auto-generates and persists `<wallet_path>.build-owner` automatically).
- Your `--preset` (`deployment.profile`) and `--full-blocks` (`storage.full_blocks` / `storage.raw_blob_policy`) match your intended configuration before starting (see [Step 1: Choose a preset](deploying.md#choose-a-profile)).

## Start and watch the sync

1. Run the start command from [Deploying Zinder](deploying.md#quickstart-with-docker-compose) or [Deploying on a VM](deploying-on-a-vm.md).
2. In Compose, poll the writer's `/readyz` on port `9105` for Mainnet while stores are building. Once the readers start, poll their `/readyz` on port `9108` and run the smoke calls in the [quickstart](deploying.md#quickstart-with-docker-compose). In a single `zinder serve` process, follow the whole startup on port `9108`. See [Readiness](../reference/readiness.md#readiness-causes) for every `/readyz` cause.

When `zinder serve` supervises writers, ingest publishes the canonical store and opens its control listener before the next writer starts. On the `explorer` preset, the materializer starts next, but nothing waits for it to become ready: the projector starts right after it. On the `wallet`, `wallet-archive`, and `explorer` presets, readers start when the projector first reports ready, after it opens a READY wallet store and catches up; the wallet readers never wait for the materializer. Only the Explorer waits on view work: it starts once the materializer has recorded the view store's manifest, the materializer has exited, or two minutes pass, and without an admitted view store it serves only its canonical methods until it restarts. The supervisor's `/readyz` never requires the materializer. This order also applies to warm restarts. In split deployments, `zinder serve --readers-only` waits for the canonical store and, when the preset uses one, the wallet store to publish READY state before starting any reader, and its Explorer applies the same two-minute view-store wait. A FENCED wallet store at `wallet.path` stops it with `the wallet store at ... is FENCED at settled height ...`, because no Zinder runtime advances a FENCED store; recover as in [Rebuild a refused wallet store](#rebuild-a-refused-wallet-store).

A startup log line with `phase=ready` means startup wiring finished, not that `/readyz` is `200`.

## Phases

| Phase | Runtime | What it does | `/readyz` while running | Progress signals |
| --- | --- | --- | --- | --- |
| Node checks | `zinder-ingest` | Verifies network, genesis block, archive capability, and upgrade table | `starting` | Logs `phase=connect_node`, `phase=check_schema` |
| Canonical construction | `zinder-ingest` | Fixes `target_height` one reorg window below the node tip ([why](../architecture/chain-ingestion.md#fresh-construction)) and loads blocks into `<canonical>.building` before publishing | `syncing`, `phase: "bulk_catchup"`, updating `current_height`, `target_height`, and shrinking `lag_blocks` | `zinder_ingest_construction_loaded_height` rises toward `zinder_ingest_construction_target_height`, `zinder_readiness_sync_lag_blocks` falls, `zinder_ingest_source_segment_connected_blocks_total` rises; logs `canonical_fresh_construction_started` / `canonical_fresh_construction_ready` |
| Canonical catch-up | `zinder-ingest` | Appends the remaining reorg window plus blocks mined during construction and loads mempool | `syncing` until lag ≤ `ingest.follow.lag_threshold_blocks` (1) and mempool hydrates | `zinder_ingest_canonical_tip_height` rises; `zinder_ingest_canonical_lag_blocks` falls |
| Wallet build start | `zinder-projector` | Opens canonical secondary, converges with writer fence, and takes build leases | `syncing` (`replica_lagging` or `writer_status_unavailable` after fence timeout) | Retries automatically without exiting |
| Wallet construction | `zinder-projector` | Builds wallet store from canonical store using cgroup-scaled sort memory, spilling to `<wallet>.projection-load-staging` | `syncing`, `target_height` set to canonical tip | Staging directory grows; logs `wallet_projection_construction_complete` with `build_seconds` |
| Wallet catch-up | `zinder-projector` | Applies canonical events committed during the build, then follows | `syncing` until caught up to canonical tip | `current_height` approaches `target_height` |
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

Releases after v0.30.0 read only wallet schema 3. They refuse a wallet store or wallet backup written under schema 2, and they refuse a FENCED wallet store, which records no canonical epoch or chain event. Nothing deletes the refused store. The refusals name their cause:

| Opened by | Message |
| --- | --- |
| Projector or reader opening a schema-2 `wallet.path` | `wallet store uses projection schema version 2, and this release reads only version 3; rebuild the wallet store from the canonical store` |
| `zinder backup verify` or `restore` of a schema-2 backup | `wallet checkpoint uses wallet schema version 2, and this release reads only version 3; rebuild the wallet store from the canonical store and capture a new state bundle` |
| Projector opening a FENCED `wallet.path` | `wallet RocksDB store ... is FENCED at settled height ...` |
| `zinder serve --readers-only` probing a FENCED `wallet.path` | `the wallet store at ... is FENCED at settled height ...` |

To rebuild:

1. Stop every process that opens the wallet store: `zinder serve` or `zinder index`, or the standalone `zinder-projector`, `zinder-query`, and `zinder-compat-lightwalletd`.
2. Move the `wallet.path` directory aside, or remove it; with `--data-dir`, that is its `wallet` directory. Do not leave an empty directory in its place: the projector opens any existing `wallet.path` as a wallet store and fails. Keep the canonical store and `<wallet>.build-owner`.
3. Start the writers. The projector builds a schema-3 wallet from the canonical store, as in the wallet construction phase above, and readers start once it is READY.
4. Capture a new backup ([Backups and Edge Snapshots](private-backups.md)). A schema-2 backup restores only with a release that reads schema 2.

Rolling back works the same way: a release that reads schema 2 refuses a schema-3 wallet store with the same message, naming version 3. Stop it, move the `wallet.path` directory aside or remove it, and start the earlier release to rebuild, or restore a schema-2 backup with that release. Moving the directory aside keeps the schema-3 store for a later upgrade.

## Problems

| Symptom | Cause | Action |
| --- | --- | --- |
| Ingest exits at startup; `/readyz` showed `node_capability_missing` for `historical_block_bodies` | Node is pruned or hides storage mode, and no store exists yet | Point ingest at an archive node |
| Ingest or projector restarts with exit code 137 | Out of memory (OOM) | Tune budgets or raise container ceiling in [Bulk-catchup resource tuning](bulk-catchup-resource-tuning.md) |
| Mainnet `docker compose up` waits for `zinder-index` | Canonical or wallet construction still in progress | Leave `zinder-index` running and follow `/readyz` on `:9105`. If Compose exits, follow the recovery step in the [quickstart](deploying.md#quickstart-with-docker-compose). |
| Single-volume container `/readyz` stays `503` during Mainnet build | Construction still in progress (`phase: "bootstrapping_canonical"` or `"catching_up_wallet_projection"`) | Point platform liveness probes at T=0 `/healthz` (`:9108`) and wait for `/readyz` (`:9108`) ([Deploying the single-volume container](deploying-single-volume.md)) |
| Construction stops with `capability_missing` on tree-state or subtree read | Zakura node built with fast sync | Use a non-fast-sync node |
| Projector exits with `wallet construction needs ... temporary bytes in one sorter` or `stopped a sorter whose input had not ended` | `projector.build.max_temporary_file_bytes_per_sorter` below required spill size | Unset to use default (192 GiB) or raise above reported figure and ensure free disk space |
| Projector fails with disk-full late in construction | Too little free space for sort spill files | Keep ~130 GB free on the volume when Mainnet wallet construction starts |
| Projector exits with `wallet projection build lease is held by owner ...` | `projector.build_owner_hex` changed mid-build | Restore original value or wait for lease expiry |
| Projector or `zinder-bench` exits with `wallet projection build lease expired at ... during <phase>` | The build stopped recording progress. Its lease expires no later than one lease duration after the later of its last recorded progress and its last finished phase, and can expire sooner. The flush and cold reopen before validation, the last drain of each SST writer, and the final fence check before publication record no progress, so the lease also expires when one of them outlasts about three quarters of it. Healthy replay, sorting, SST ingestion, and row validation renew the lease on their own. A build cannot interrupt a running step, so it reports a lost lease only once that step finishes its current work | Check the host for a stalled disk or a starved process, then start the build again. If the flush and cold reopen are the slow step, raise `projector.lease_duration_seconds`. `zinder-bench rocksdb-storage-lifecycle` and `rocksdb-wallet-rebuild` always take a 60-minute lease and have no option to change it; when that step outlasts their lease, build the wallet with `zinder-projector` instead |
| Projector exits with `canonical retention lease renewal failed during <phase>` | `zinder-ingest` refused the renewal, or did not answer it within two minutes at a phase boundary or before the leases expired. During a step, the projector retries an unanswered renewal while both leases last, each time after half the time left on them, at least five seconds and at most a quarter of `projector.lease_duration_seconds` later. Retries are at least five seconds apart, so an ingest that comes back only in the last seconds before the expiry can still miss the build | Check that ingest is running and reachable with a matching `ingest.token`, then restart the projector |
| Projector exits with `wallet projection build at ... is in progress` | Second projector using same wallet path | Stop the duplicate projector; do not delete `<wallet>.build-lock` |
| Projector stays at `replica_lagging` or `writer_status_unavailable` | Secondary trailing or ingest control unreachable | Check ingest health and matching `ingest.token` |
| Readers stay at `canonical_tip_unconfirmed` | Ingest restarted and has not confirmed tip with node | Restore node connectivity; do not restart readers |
