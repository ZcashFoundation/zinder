# Metrics and logs

Start with [signals worth alerting on](#signals-worth-alerting-on) to track whether wallets can sync. Check [readiness](readiness.md) when a server stops receiving traffic.

Each runtime serves metrics at `/metrics` on its operational endpoint,
`ops.listen_addr`, in Prometheus text format. Keep that endpoint private, as
[Service operations](../architecture/service-operations.md#security-boundary)
describes.

For a supervised process, filter on the [role name](configuration.md#sections-by-runtime). For example, `zinder_supervisor_role_ready{role="wallet-projector"}` reports whether the wallet projector is ready. Its own [metrics](#zinder-wallet-projector) use underscores, as in `zinder_wallet_projector_following_stage_duration_seconds`.

When you build dashboards, keep these conventions in mind.

- Labels are closed sets. A label never carries a path, address, hash,
  transaction ID, error text, or user input.
- `service` and `network` labels appear only on `zinder_build_info` and the
  `zinder_readiness_*` and `zinder_materialized_view_identity_info` series, and
  `network` alone also appears on `zinder_supervisor_ready`,
  `zinder_supervisor_role_ready`, `zinder_supervisor_role_restarts_total`, and
  `zinder_supervisor_role_last_exit_code`. Your scrape configuration supplies the target
  identity for the rest.
- A histogram whose name ends in `_duration_seconds` exports Prometheus
  buckets, as do
  `zinder_grpc_request_receive_slots_held_at_admission` and the wallet RPC
  block-count histogram `zinder_wallet_rpc_block_range_blocks`. Other histograms
  export as summaries with quantiles.
- Unless noted below, a series appears only after its first sample. For
  example, a runtime that has not broadcast yet exports no broadcast series.
- Each runtime folds new histogram samples into their buckets or summaries
  every five seconds, so its metrics memory stays bounded when nothing
  scrapes `/metrics`.

## Signals worth alerting on

The rules in `observability/prometheus/rules/zinder-readiness.yml` load into
both the reference Compose Prometheus and the local
[observability smoke](../../observability/README.md).

| Alert | Fires when | What it means |
| --- | --- | --- |
| `ZinderTargetDown` | A configured target fails scrapes for 30 seconds. | Check the process, listener, and scrape path. |
| `ZinderTargetMissing` | An expected target has no current scrape series for 30 seconds. | Check discovery, role, and instance against the topology's inventory. |
| `ZinderServiceNotReady` | `zinder_readiness_state` reports a refusing cause for 1 minute. | The runtime refuses traffic. Read its `/readyz`. |
| `ZinderReadinessWarning` | `cursor_at_risk` for 5 minutes. | A materialized-view cursor has stalled long enough that canonical event retention may expire it. Check the materializer. |
| `ZinderServingPairStale` | `serving_pair_stale` for 1 minute. | A reader serves an older attested chain view and stops when the staleness ceiling passes. |
| `ZinderUpgradeNotDecodable` | `zinder_readiness_upgrade_not_decodable_height` above 0 for 1 minute, whatever the readiness cause. | Ingest reached a block this Zinder release cannot decode, under a consensus branch it does not support or with a transaction format or bundle it does not decode. Ingest holds below it, and readers refuse the requests whose answer depends on the chain tip. Upgrade Zinder, as [Upgrading the node](../runbooks/upgrading-the-node.md#when-zinder-cannot-decode-a-new-upgrade) describes. |
| `ZinderDependencyDegraded` | `zinder_readiness_dependency_state` reports a refusing cause, other than a writer halt, for 2 minutes. | A reader stays ready, but its broadcasts or mempool calls fail. |
| `ZinderServedChainStale` | `zinder_readiness_served_epoch_age_seconds` is above 1,800 for 5 minutes, outside Regtest. | The served chain stopped advancing. Wallets build transactions that expire. |
| `ZinderReplicaLag` | `zinder_readiness_replica_lag_chain_epochs` is above 0 for 2 minutes. | A reader trails the writer. |
| `ZinderNodeRpcErrors` | `zinder_node_request_total{status!="ok"}` grows for 2 minutes. | Node calls fail. The `error_class` label names how. |
| `ZinderWalletQueryP95High` | p95 of `zinder_query_request_duration_seconds` is above 250 ms for 5 minutes. | Wallet reads are slow. |
| `ZinderRocksDbCompactionPressure` | Pending compaction bytes are above 256 MiB for 5 minutes. | Compaction falls behind writes. |
| `ZinderRocksDbCompactionRunningTooLong` | More than four compactions run for 15 minutes. | Compaction is saturated. |
| `ZinderRocksDbWriteStopped` | `rocksdb.is-write-stopped` is above 0 for 1 minute. | A store stopped accepting writes. Check the compaction backlog, the WAL limit, and disk health. |
| `ZinderStoreWalGrowth` | A store's WAL is above 75% of its limit for 5 minutes. | Flushes stall. See [Bulk catch-up resource tuning](../runbooks/bulk-catchup-resource-tuning.md). |
| `ZinderStartupOpenStorageSlow` | p95 of the `open_storage` startup phase is above 60 seconds. | Opening storage is slow, usually from WAL replay or disk contention. |
| `ZinderCanonicalStoreDamaged` | `zinder_ingest_tree_state_verification_mismatches_total` or `zinder_ingest_tree_state_densification_strides_total{outcome="integrity_failure"}` is above 0 for 30 seconds. | The canonical store is damaged. Rebuild it. |
| `ZinderIngestOnFallbackNode` | `zinder_ingest_node_endpoint_active{position="0"}` is 0 for 5 minutes. | Ingest runs on a fallback node and stays there until that node fails or ingest restarts. |
| `ZinderIngestMemoryPressureHigh` | `zinder_ingest_memory_pressure_ratio` is above 0.85 for 5 minutes. | Ingest anonymous memory is close to its cgroup memory limit. |
| `ZinderCompatBlockRangeRefusals` | `zinder_lightwalletd_block_range_stream_refusals_total` grows for 2 minutes. | Compatibility refuses block-range streams. Check `lightwalletd.max_concurrent_block_range_streams` and your proxy's per-client limits. |
| `ZinderForwardedReadRefusals` | `zinder_forwarded_read_refusals_total` grows for 2 minutes. | Reads forwarded to the node are refused. The `reason` label says which setting binds, as [Forwarded reads](#forwarded-reads) describes. |
| `ZinderWalletRpcReadinessRefusals` | `zinder_wallet_rpc_readiness_refusals_total` grows for 2 minutes. | The readiness gate refuses wallet RPCs. The `surface` and `method` labels say which. |

The **Scrape Targets** panel reads `zinder:target_scrape_status`. Each
expected target has a value of 1 (up), 0 (down), or −1 (missing). A stale series or a last
scrape older than 45 seconds counts as missing, including a job removed on
reload. With evaluations on schedule, the 30-second alert hold expires within
90 seconds of the final sample in Compose or 80 seconds in the local smoke.
An explicit stale marker can shorten that interval. Compose expects
`zinder-index` and `zinder-serve` (aggregating supervised reader metrics under
`zinder_supervisor_ready` and `zinder_supervisor_role_ready` on `:9108`), while
individual `zinder run <role>` processes expose per-role targets. Keep the
independent expected-target rules in step with intentional topology or
scrape-address changes. Monitor the collector from outside it.

Wallet and light-wallet readers can answer 200 on `/readyz` during a node
outage. Watch the dependency gauge and the served-chain age. See
[During a node outage](readiness.md#during-a-node-outage).

Other signals that need attention when they keep rising:

- `zinder_query_tree_state_replay_refusals_total`: wallets request old tree
  states faster than the host can rebuild them.
- `zinder_query_broadcast_budget_refusals_total`: clients send many large
  transactions, or a slow node holds broadcasts until they time out.
- `zinder_lightwalletd_block_range_slot_wait_duration_seconds{outcome="admitted"}`
  samples near 10 seconds: wallets wait for a block-range stream slot. Raise
  `lightwalletd.max_concurrent_block_range_streams` if memory allows, or limit
  streams per client at your proxy.
- `zinder_grpc_request_receive_refusals_total`,
  `zinder_grpc_request_receive_timeouts_total`, and
  `zinder_grpc_response_send_stalls_total` while traffic is light: clients
  open streams and send or read slowly. Follow the
  [proxy rate-limit guidance](../runbooks/exposing-over-tls.md#add-access-control-and-rate-limits).
  Behind a proxy, also set the listener's
  `trust_proxy_client_address`, as
  [Exposing over TLS](../runbooks/exposing-over-tls.md#keep-wallets-apart-in-the-receive-limit)
  describes, so that the receive limit tells the proxy's clients apart.
- `zinder_grpc_proxy_client_address_fallbacks_total` rising: requests reach a
  listener with `trust_proxy_client_address` set without one valid client
  address header, so they count against the proxy's own connection. Check
  that the proxy replaces the header on every request, and that nothing else
  reaches the listener. The supervisor's headerless loopback health checks
  use their own connection and leave this counter unchanged.
- `zinder_wallet_serving_missing_table_file_pairs_total` rising with most
  publications: store files are replaced faster than serving pairs, as during
  a manual compaction.
- `zinder_store_rocksdb_ticker{store_role="canonical_secondary",ticker="rocksdb.no.file.opens"}`
  (or `store_role="wallet_secondary"`) rising while the served fence is
  unchanged: SST table readers are being evicted and reopened. Under direct
  reads, each reopen prefetches the SST tail (~0.4 MB) outside the block cache
  and its miss counters. Zero steady-state growth after warm-up is the healthy
  baseline.

## Every runtime

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `zinder_process_start_time_seconds` | gauge | | Linux process start in Unix seconds from kernel boot time and start ticks. Compare within one target to detect observed restarts. |
| `zinder_process_rss_bytes` | gauge | | Resident bytes at scrape time from Linux `VmRSS`. |
| `zinder_process_rss_anon_bytes` | gauge | | Anonymous resident bytes at scrape time from Linux `RssAnon`. |
| `zinder_build_info` | gauge | `service`, `version`, `git_commit`, `network` | Always 1. Identifies the build. |
| `zinder_readiness_state` | gauge | `service`, `network`, `cause` | 1 for the current [readiness cause](readiness.md#readiness-causes), 0 for the others. |
| `zinder_readiness_dependency_state` | gauge | `service`, `network`, `input`, `cause` | 1 for each dependency's current cause. Includes a writer halt read through a dependency. `input` is `node_source`, `ingest_control`, `materialized_view_catchup`, or `wallet_query_tip`. |
| `zinder_readiness_node_failure_class` | gauge | `service`, `network`, `class` | 1 for the failure class of a current `node_unavailable` cause. `class` is a [node failure class](../architecture/node-source-boundary.md#errors). |
| `zinder_readiness_sync_lag_blocks` | gauge | `service`, `network` | `lag_blocks` of a current `syncing` cause, otherwise 0. |
| `zinder_readiness_replica_lag_chain_epochs` | gauge | `service`, `network` | Lag of a current `replica_lagging` or `serving_pair_stale` cause, otherwise 0. |
| `zinder_readiness_served_epoch_age_seconds` | gauge | `service`, `network` | Wallet-serving readers: seconds since the writer committed the served chain state. |
| `zinder_readiness_upgrade_not_decodable_height` | gauge | `service`, `network` | Height of the first block ingest cannot decode while ingest holds below it, otherwise 0. It reads the hold that `/readyz` reports as `upgrade_hold`, so it stays set while a refusing cause such as `canonical_tip_unconfirmed` replaces `upgrade_not_decodable`. Ingest, wallet-serving readers, Explorer, and the Cipherscan adapter export it. |
| `zinder_materialized_view_identity_info` | gauge | `service`, `network`, `identity` | 1 for each Explorer view store identity the runtime admitted. |
| `zinder_supervisor_ready` | gauge | `mode`, `preset`, `network` | 1 when the `zinder serve` or `zinder index` supervisor's required roles are all ready. |
| `zinder_supervisor_role_ready` | gauge | `role`, `network` | 1 when the supervised role reports ready on its loopback `/readyz`, 0 otherwise. |
| `zinder_supervisor_role_restarts_total` | counter | `role`, `network` | Times the supervisor has restarted a role that fails alone. |
| `zinder_supervisor_role_last_exit_code` | gauge | `role`, `network` | The status the role last stopped with: its exit code, or 128 plus the signal that ended it, such as 137 for `SIGKILL`. Absent until the role stops; a restart that fails to start the process leaves it unchanged. |
| `zinder_startup_phase_duration_seconds` | histogram | `phase`, `outcome` | Duration of each [startup phase](../architecture/service-operations.md). |
| `zinder_chain_tip_visibility_delay_seconds` | histogram | `stage` | How long a new tip took to reach one stage of becoming visible to wallets. See [Chain-tip visibility](#chain-tip-visibility). |

Process gauges use scrape target labels. An unavailable kernel field is absent.
A process that starts and exits between scrapes needs lifecycle event evidence.
For the single-volume image use the ingest cgroup series once per container.
Ingest's `zinder_ingest_process_rss_*` series also sample its own process.

Besides these series, the projector exports only its
[wallet build stages, following steps, and temporary-file peaks](#zinder-wallet-projector). Its wallet store exports no
`zinder_store_*` metrics. `zinder-cipherscan` exports only the series in
this table, on its operational endpoint (`127.0.0.1:9108` when it runs
standalone).

### Chain-tip visibility

`zinder_chain_tip_visibility_delay_seconds` answers where the time goes between
the writer finding a new tip and a wallet reading it. Each runtime records the
stages it observes:

| `stage` | Runtime | Starts | Ends |
| --- | --- | --- | --- |
| `writer_commit` | ingest | The node tip poll that found the block | The durable commit returning |
| `event_sent` | ingest | The epoch's `created_at` | Sending the commit's chain event to one `VisibleChainEvents` subscriber; each subscriber adds a sample |
| `event_received` | lightwalletd compatibility | The epoch's `created_at` | Its tip-change publisher receiving that event |
| `projector_applied` | projector | The epoch's `created_at` | Applying the commit to the wallet store |
| `reader_published` | lightwalletd compatibility, query | The epoch's `created_at` | The reader publishing a view that serves the commit |

The stages are independent observers, not one sequence. After the commit, a
tip reaches readers along separate paths:

- The chain-event stream, from `event_sent` to `event_received`, lets the
  compatibility runtime end its `GetMempoolStream` responses at a tip change.
  The writer sends a commit's event as soon as the commit returns; an idle
  stream re-reads the event log every 250 milliseconds only as a fallback.
- The projector subscribes to the same stream and reads the writer's
  `EventPage` as soon as a commit's event arrives, with its own 250-millisecond
  timer as the fallback.
- A wallet-serving reader publishes a pair only once the projector has applied
  the commit, so its `reader_published` follows `projector_applied`.
- A light-wallet reader refreshes its canonical secondary on its own timer and
  reads no wallet store, so its `reader_published` depends on neither the
  projector nor the chain-event stream.

`writer_commit` measures the writer's monotonic clock from the poll. Every other
stage measures wall-clock time from the epoch's `created_at`, which the writer
stamps when it finishes preparing the block, before its last pre-commit checks.
Those stages therefore include the checks, which take one node round trip when
retained-history checks run.

To compare the stages:

- Compare one quantile across stages on the same path, such as `event_sent`
  with `event_received`, or `projector_applied` with a wallet-serving
  `reader_published`. The difference is roughly the time spent between them.
- Do not subtract one path's stage from another's.
- Do not add `writer_commit` to a later stage as the whole delay from the
  poll. Both cover the time from the `created_at` stamp until the commit
  returns, including the pre-commit checks and the durable commit itself, so
  the sum overstates the delay, most when storage is slow.
- Tell the compatibility and query `reader_published` series apart by scrape
  target.

Runtimes on different hosts need synchronized clocks; a stage that reads a
clock earlier than the stamp records zero. Each runtime counts only commits
made after it started, and each chain epoch once, so replayed history and a
reader republishing the same epoch add no samples. The time between the node
accepting a block and the writer's next poll is outside Zinder and needs an
external probe. Buckets run from 5 milliseconds to 30 seconds.

Only the RocksDB storage engine records these stages today. A PostgreSQL writer
records no `writer_commit` or `event_sent` sample, and PostgreSQL readers record
no `reader_published` sample.

## zinder-ingest

### Following the chain

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `zinder_ingest_canonical_tip_height` | gauge | | Height of the store's visible tip. |
| `zinder_ingest_canonical_lag_blocks` | gauge | | Node tip height minus the store's tip height. |
| `zinder_ingest_canonical_chain_epoch` | gauge | | Current chain epoch, the store version readers pin. |
| `zinder_ingest_canonical_chain_event_sequence` | gauge | | Sequence number of the latest chain event. |
| `zinder_ingest_canonical_live_appends_total` | counter | | Blocks appended while following. |
| `zinder_ingest_canonical_live_replacements_total` | counter | | Reorg replacements committed. |
| `zinder_ingest_canonical_live_prepare_seconds` | histogram | | Time to prepare one appended block. |
| `zinder_ingest_canonical_live_commit_seconds` | histogram | | Time to commit one appended block. |
| `zinder_ingest_canonical_live_replacement_prepare_seconds` | histogram | | Time to prepare one replacement block. |
| `zinder_ingest_canonical_live_replacement_commit_seconds` | histogram | | Time to commit one replacement. |
| `zinder_ingest_subtree_root_verifications_total` | counter | `pool`, `outcome` | Source comparisons of nonempty subtree-root batches during construction and following. Each batch records one terminal outcome. |
| `zinder_ingest_subtree_root_verification_duration_seconds` | histogram | `pool`, `outcome` | Elapsed time for the batch, including source reads, checkpoint confirmation when required, and any recheck. |
| `zinder_ingest_subtree_root_recheck_duration_seconds` | histogram | `pool`, `outcome` | Portion of the batch duration spent after the first disagreement, including any interrupted recheck. |
| `zinder_ingest_canonical_fork_discoveries_total` | counter | | Forks found and prepared for replacement. |
| `zinder_ingest_canonical_fork_discovery_seconds` | histogram | | Time to find where a fork starts. |
| `zinder_ingest_canonical_fork_trigger_block_reads_total` | counter | | Node block reads whose parent did not match the store's tip. |
| `zinder_ingest_canonical_fork_discovery_block_reads_total` | counter | | Node block reads made while searching for a fork point. |
| `zinder_ingest_canonical_replacement_source_block_reads_total` | counter | | Node block reads made to build a replacement. |
| `zinder_ingest_canonical_replacement_source_checkpoint_reads_total` | counter | | Node tree-state reads made to verify a replacement. |
| `zinder_ingest_canonical_source_recoveries_total` | counter | `failure_class` | Follow iterations that failed on a node error and retried. A short outage may appear only here. |
| `zinder_ingest_source_request_total` | counter | `operation`, `status`, `error_class` | Node requests made by ingest. |
| `zinder_ingest_source_request_duration_seconds` | histogram | `operation`, `status`, `error_class` | Duration of ingest's node requests. |
| `zinder_ingest_source_retry_total` | counter | `operation` | Node requests retried within one call. |
| `zinder_ingest_source_fetch_active` | gauge | `operation` | Node fetches in flight. |
| `zinder_ingest_historical_work_gate_open` | gauge | | 1 when ingest follows the tip, so tree-state densification, tree-state verification, and spent-output recording may run. |
| `zinder_ingest_tree_state_densification_strides_total` | counter | `outcome` | Settled 100-block strides the densification pass finished: `densified` when the writer committed it, even with no rows left to add, or `integrity_failure` when its stored blocks or checkpoints are damaged or do not replay to each other. Any `integrity_failure` is store damage. The pass skips that stride and holds its recorded progress below it, so it examines the stride again after ingest restarts. |
| `zinder_ingest_tree_state_densification_remaining_strides` | gauge | | Strides the pass has found in its current scan chunk and not finished yet. |
| `zinder_ingest_tree_state_densification_watermark_height` | gauge | | Height through which the pass has recorded every settled stride as satisfying the selection. |
| `zinder_ingest_tree_state_densification_complete` | gauge | | 1 when the pass has confirmed every full stride through its last observed settled tip satisfies the configured selection and recorded its progress. 0 from task start until a confirmation scan finishes, or after the scan finds work or a damaged stride. A restart resumes from its verified watermark. A dense Mainnet store with no watermark can take about an hour to confirm at the default rate. The trailing blocks before the next cadence boundary are outside the pass. The series is absent when the pass is disabled or cannot start without writer control. |
| `zinder_ingest_tree_state_densification_rows_written_total` | counter | | Tree-state checkpoint rows the pass wrote. |
| `zinder_ingest_tree_state_densification_replayed_commitments_total` | counter | | Note commitments the pass appended while replaying strides. |
| `zinder_ingest_tree_state_densification_stride_duration_seconds` | histogram | | Time to replay one stride. |
| `zinder_ingest_tree_state_densification_retries_total` | counter | | Steps the pass retried after a store or writer error. |
| `zinder_ingest_spent_outputs_recorded_height` | gauge | | Highest height whose spent outputs the store has recorded, read at each step of the recording pass. Every visible block from the first retained block through it has a record. It reads 0 while nothing is recorded, such as after a replacement removes every record. |
| `zinder_ingest_spent_output_resolutions_total` | counter | `source` | Distinct spent outputs the recording pass resolved: `run` when the resolved run created them, `cache` when an earlier run's kept outputs held them, `canonical` when the pass read the block that created them, or `below_retained_floor` when they were created below a checkpointed store's first retained block. |
| `zinder_ingest_spent_output_creating_block_reads_total` | counter | | Creating blocks the recording pass read from canonical storage. |
| `zinder_ingest_spent_output_recorded_bytes_total` | counter | | Encoded bytes of the spent-output rows the recording pass committed, before compression. |
| `zinder_ingest_spent_output_cached_outputs` | gauge | | Unspent outputs the recording pass keeps between runs. |
| `zinder_ingest_spent_output_runs_refused_total` | counter | | Runs the writer refused because they no longer extended the recorded heights on its chain, as after a reorg. The pass resolves them again. |
| `zinder_ingest_spent_output_recording_retries_total` | counter | | Steps the recording pass retried after a store or writer error. |
| `zinder_ingest_tree_state_verification_rows_total` | counter | | Stored tree-state checkpoint rows the verification pass checked and found intact. |
| `zinder_ingest_tree_state_verification_mismatches_total` | counter | | Rows or table blocks that failed verification, including recorded damage a restart confirmed and a recorded row a restart found gone. Any increase is store damage: ingest reports `canonical_store_damaged` and the pass stops. |
| `zinder_ingest_tree_state_verification_watermark_height` | gauge | | Height the current verification cycle continues from. It returns to 0 when a cycle ends. |
| `zinder_ingest_tree_state_verification_cycles_total` | counter | | Cycles that checked every settled row. The time between increments is the pass's detection bound. |
| `zinder_ingest_tree_state_verification_retries_total` | counter | | Steps the verification pass retried after a store error, such as a table file compacted away under its secondary. Rows a failed step checked first are counted in `rows_total` and not checked again. |
| `zinder_ingest_raw_blob_disabled_total` | counter | `table` | Rows stored without raw bytes under the raw-blob policy. |

A single-pool batch names its shielded protocol. Batches covering multiple pools use `multiple`.
A subtree batch records `first_match`, `recheck_match`, `mismatch` after a
second disagreement, or `interrupted` when verification ends before a
decision. Compare these observations with node
request counts and durations by RPC method to measure transport work.

### Fresh construction

These series describe the first sync. They stay flat while ingest follows.

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `zinder_ingest_construction_loaded_height` | gauge | | Highest block height staged into the canonical store builder during fresh construction. Starts at the build plan's predecessor height (`0` for a genesis build, or the configured checkpoint height), updates at a bounded cadence as blocks load, and stops at `zinder_ingest_construction_target_height` when block loading finishes. |
| `zinder_ingest_construction_target_height` | gauge | | Fixed target tip height of the fresh canonical store construction. |
| `zinder_ingest_canonical_construction_phase_duration_seconds` | histogram | `phase` | Duration of each completed construction phase: `construction_range` (pick the build tip), `block_load` (fetch, prepare, and load every block), `source_families` (check subtree roots and the tip against the node), and `publication`. One sample per phase per run; read `_sum`, because a long run exceeds the largest bucket. |
| `zinder_ingest_canonical_block_construction_stage_duration_seconds` | histogram | `stage`, `status` | Duration of each block-preparation stage. |
| `zinder_ingest_canonical_block_load_stage_duration_seconds` | histogram | `stage` | Wall time on the ordered loader path by stage. `receive_wait` measures time waiting for prepared blocks. `commitment_extract`, `tree_hashing_append`, `position`, and `tree_hashing_checkpoint` measure work on ready blocks. On proof-enabled builds, `tree_hashing_roots` measures the time to collect the roots for history leaves, including any roots that checkpoint validation did not already compute. With one tree hashing worker these run on the loader thread. With more workers, the hashing stages measure elapsed time on the tree-staging path, which can overlap SST staging. |
| `zinder_ingest_canonical_tree_append_duration_seconds` | histogram | `pool` | Decode and append intervals for `sapling`, `orchard`, and `ironwood` across single-block and batched canonical appends. Each batch records one sample per pool that receives commitments. Single-block appends record decode and append separately. The added samples change `_count` and quantiles compared with releases that sampled only batches. Use `_sum` for comparisons. Intervals can overlap when hashing runs in parallel. |
| `zinder_ingest_canonical_tree_checkpoint_duration_seconds` | histogram | `pool` | Time computing an uncached, cross-checked checkpoint frontier for `sapling`, `orchard`, or `ironwood`. Compare `_sum` across pools. Cached frontier reads and scheduling overhead contribute only to the aggregate loader stage. |
| `zinder_store_canonical_block_load_stage_duration_seconds` | histogram | `stage` | Per-block time the store spends on a loaded block: `validate`, `encode` (the compact block and tree-state checkpoint values), `sequence` (counts and the ordered fact digest), and `write` (hand the rows to the staged files and sort runs). |
| `zinder_store_canonical_block_load_finish_duration_seconds` | histogram | `step`, `family` | Time per column family to finish the load after the last block: `sst_finish` closes a height-ordered family's last file, `sort_merge` merges a hash-keyed family's sorted runs and writes its files, and `ingest` hands the family's files to RocksDB. One sample per step per run; read `_sum`. |
| `zinder_store_postgres_construction_stage_duration_seconds` | histogram | `stage` | Time the PostgreSQL construction sink spends by stage. Per batch: `bulk_load` (the whole call), `prepare` (validate and encode the batch's rows), and `batch_insert` (the insert transaction). Per settled chunk sealed from memory, on a task that overlaps later batches: `seal_encode`, `blob_upload`, and `catalog_commit`. `seal_wait` is the time the sink waits for that task before it starts the next seal or publishes, and `tail_seal` is the one seal of staged blocks at publication. Read `_sum`, because sealing a large chunk can exceed the largest bucket. |
| `zinder_ingest_canonical_historical_prevout_reads_total` | counter | | Always 0. Marks a read construction never makes: spent outputs from earlier blocks. |
| `zinder_ingest_canonical_cross_block_wallet_reads_total` | counter | | Always 0. Marks a read construction never makes: wallet data across blocks. |
| `zinder_ingest_bulk_pipeline_queue_bytes` | gauge | `stage` | Bytes reserved by a pipeline stage. |
| `zinder_ingest_bulk_pipeline_active` | gauge | `stage` | Reservations held by a pipeline stage. |
| `zinder_ingest_bulk_pipeline_queue_depth` | gauge | `stage` | Items queued in a pipeline stage. |
| `zinder_ingest_bulk_pipeline_reorder_buffer_blocks` | gauge | `stage` | Blocks waiting to be emitted in height order. |
| `zinder_ingest_bulk_pipeline_reorder_buffer_bytes` | gauge | `stage` | Bytes waiting to be emitted in height order. |
| `zinder_ingest_bulk_pipeline_watermark_blocked_total` | counter | `stage` | Reservations refused because the stage's byte limit was reached. |
| `zinder_ingest_bulk_pipeline_watermark_oversized_total` | counter | `stage`, `reason` | Single items larger than the stage's byte limit. |
| `zinder_ingest_bulk_pipeline_head_of_line_wait_seconds` | histogram | `stage` | Time the pipeline waited for the next block in height order. |
| `zinder_ingest_source_fetch_queue_requests` | gauge | | Node segment requests in flight. |
| `zinder_ingest_source_fetch_queue_bytes` | gauge | | Response bytes reserved for those requests. |
| `zinder_ingest_source_fetch_request_reservation_bytes` | gauge | | Bytes reserved for the latest segment request. |
| `zinder_ingest_source_segment_next_blocks` | gauge | | Blocks the next segment request will ask for. |
| `zinder_ingest_source_segment_max_blocks` | gauge | | Upper bound on blocks per segment request. |
| `zinder_ingest_source_segment_target_response_payload_bytes` | gauge | | Target response size used to size segments. |
| `zinder_ingest_source_segment_initial_probe_in_flight` | gauge | | 1 while the first sizing request is in flight. |
| `zinder_ingest_source_segment_reassembly_segments` | gauge | | Fetched segments waiting to be emitted in order. |
| `zinder_ingest_source_segment_reassembly_bytes` | gauge | | Bytes of those segments. |
| `zinder_ingest_source_segment_connected_blocks_total` | counter | | Blocks received in segments. |
| `zinder_ingest_source_segment_updates` | histogram | | Chain updates returned by each successful segment request. |
| `zinder_ingest_source_segment_response_payload_bytes` | histogram | | Response size of each segment. |
| `zinder_ingest_source_segment_reserved_response_bytes` | histogram | | Bytes reserved for each segment request. |
| `zinder_ingest_source_segment_reservation_undersized_total` | counter | | Segments larger than their reservation. |
| `zinder_ingest_source_segment_sizing_adjustment_total` | counter | `reason` | Changes to the segment size. |
| `zinder_ingest_source_segment_prefetch_retained_completed_segments_total` | counter | `reason` | Fetched segments kept after a size change. |
| `zinder_ingest_source_segment_prefetch_retained_in_flight_segments_total` | counter | `reason` | In-flight segments kept after a size change. |
| `zinder_ingest_source_segment_prefetch_retained_completed_response_bytes_total` | counter | `reason` | Bytes of fetched segments kept after a size change. |
| `zinder_ingest_source_segment_disjoint_prefetch_discarded_completed_segments_total` | counter | `reason` | Always 0. Construction keeps prefetched work after a size change. |
| `zinder_ingest_source_segment_disjoint_prefetch_discarded_in_flight_segments_total` | counter | `reason` | Always 0, as above. |
| `zinder_ingest_source_segment_disjoint_prefetch_discarded_completed_response_bytes_total` | counter | `reason` | Always 0, as above. |
| `zinder_ingest_source_segment_disjoint_prefetch_refetched_blocks_total` | counter | `reason` | Always 0, as above. |
| `zinder_store_canonical_publication_family_scan_duration_seconds` | histogram | `family` | Time to scan one column family while publishing the built store. |
| `zinder_store_canonical_publication_family_scan_rows_total` | counter | `family` | Rows scanned during that check. |
| `zinder_store_canonical_publication_family_scan_logical_bytes_total` | counter | `family` | Bytes scanned during that check. |

### Fallback nodes

These series appear only with `[node_fallbacks.N]` configured. `position` is
0 for `[node]` and `N` for `[node_fallbacks.N]`.

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `zinder_ingest_node_endpoint_active` | gauge | `position` | 1 for the endpoint ingest reads from during construction or following. |
| `zinder_ingest_node_endpoint_state` | gauge | `position`, `state` | 1 for the endpoint's state: `active`, `pending`, `standby`, `standby_diverged`, `ineligible`, `unreachable`, or `excluded`. Initial sync evaluates standby states when a retryable failure triggers a switch check. |
| `zinder_ingest_node_endpoint_switches_total` | counter | `from_position`, `to_position`, `failure_class` | Completed construction and follow switches, by the failure that caused them. Construction counts RPC warmup under `node_unreachable`. |

This series appears with or without fallbacks.

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `zinder_ingest_node_retained_history_holds_total` | counter | `reason` | Times the canonical writer started holding because its node's retained block bodies did not reach the store's recovery floor. `reason` is `prune_horizon_above_recovery_floor`, `prune_horizon_unverifiable`, or `storage_mode_unreported`. |

### Mempool

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `zinder_mempool_lifecycle_state` | gauge | `status` | 1 for the current state: `hydrating`, `serving`, `rebuild_required`, or `halted`. `halted` follows a writer park. |
| `zinder_mempool_entries` | gauge | | Current mempool entries. |
| `zinder_mempool_snapshot_age_seconds` | histogram | | Age of the served snapshot when a page is read. |
| `zinder_mempool_source_tip_changes_total` | counter | | Mempool source generations ended by a tip change. |
| `zinder_mempool_source_errors_total` | counter | `kind`, `failure_class` | Mempool source errors. |
| `zinder_mempool_stream_terminations_total` | counter | `status` | How an established Zebra `MempoolChange` stream ended. `aborted` can indicate missed updates. Older nodes may report lag as `unavailable`, which also covers disconnects. Other values are `deadline_exceeded`, `eof`, and `other`. Excludes failed opens and local cancellations. |
| `zinder_mempool_recovery_duration_seconds` | histogram | | Time from withdrawing a certified mempool for a rebuild to certifying its replacement, including backoff and failed retries. Buckets span 250 milliseconds to 10 minutes. Excludes startup and ordinary tip changes. Only completed recoveries produce samples. |
| `zinder_mempool_hydration_failures_total` | counter | `backend`, `reason` | Node mempool transactions that failed hydration, by the step that failed. A mempool source counts a failed fetch of a transaction's bytes with `backend` set to `json_rpc_polling` or `zebra_indexer_streaming`, and `reason` set to `not_found` when the node no longer has the transaction or `rpc_error` when the fetch fails. The polling source retries a `not_found` on its next poll. After certification, the streaming source retries an admitted `ADDED` miss up to four times. The scheduled delays total 1.875 seconds, excluding RPC time and queueing. Another change for that transaction or the end of the generation cancels the retry. `reason="not_found"` counts an exhausted retry sequence once. It also counts misses immediately during a resnapshot, before certification, or when all 256 retry slots are occupied. Any other fetch failure reaches ingest as a source error, and ingest reopens the node's mempool. Ingest counts a fetched transaction it cannot admit without `backend`, ends the mempool generation, and reopens the node's mempool after 10 seconds. Its `reason` is `transaction_too_large` for bytes longer than the largest transaction a block can hold, `transaction_parse_failed` for bytes the decoder refuses for a reason other than a [newer protocol](../architecture/wallet-data-plane.md#opaque-mempool-entries), `transaction_id_mismatch`, `auth_digest_mismatch`, `compact_transaction_build_failed`, or `transparent_output_index_overflow`. The RocksDB writer also counts `unknown_source_event_variant` for a source event it does not handle, and reopens the node's mempool after 1 second. |
| `zinder_mempool_hydration_retries_total` | counter | `backend` | Hydration retries of a streamed `ADDED` transaction whose bytes the node did not return yet. `backend` is `zebra_indexer_streaming`. A retry that returns the bytes adds the transaction; a run of retries that all return `not_found` ends in one `zinder_mempool_hydration_failures_total{reason="not_found"}`. |
| `zinder_mempool_opaque_entries_total` | counter | `reason` | Node mempool transactions kept as [opaque entries](../architecture/wallet-data-plane.md#opaque-mempool-entries). `reason` is `newer_protocol` when the build cannot decode the bytes, or `entry_too_large` when the decoded entry would not fit a snapshot page. A transaction counts once for each snapshot generation that hydrates it. A sustained rise in `newer_protocol` usually means the node relays a transaction format this Zinder release does not support. |
| `zinder_mempool_events_retained` | gauge | | Retained mempool events after a retention pass. |
| `zinder_mempool_event_retention_oldest_sequence` | gauge | | Sequence number of the oldest retained event. |
| `zinder_mempool_event_retention_oldest_age_seconds` | gauge | | Age of the oldest retained event. |
| `zinder_mempool_events_pruned_total` | counter | `kind` | Events deleted by retention. |
| `zinder_mempool_event_pruning_duration_seconds` | histogram | `status` | Duration of a retention step. `status` is `budget_exhausted`, `reached_head`, `reached_unexpired_event`, `retention_disabled`, or `error`. |
| `zinder_mempool_event_retention_examined_events` | histogram | | Events examined by a retention step. |
| `zinder_mempool_event_retention_examined_encoded_bytes` | histogram | | Bytes examined by a retention step. |

### Explorer view replay

`zinder-explorer-views` builds the Explorer views and exports these metrics. `consumer` names a view.

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `zinder_materialized_view_replay_height` | gauge | `consumer` or none | Height replayed, per view and overall. |
| `zinder_materialized_view_replay_tip_height` | gauge | | Canonical tip height replay is moving toward. |
| `zinder_materialized_view_replay_lag_blocks` | gauge | `consumer` or none | Blocks between the canonical tip and the replayed height. |
| `zinder_explorer_views_admitted` | gauge | | 1 when the materializer admitted its view store. |
| `zinder_materialized_view_replay_caught_up` | gauge | | 1 when every view has replayed every canonical block. |
| `zinder_materialized_view_backfill_gate_open` | gauge | | 1 when the writer follows the tip, replay has caught up, and no memory or free-space pause holds, so view backfills may run. |
| `zinder_materialized_view_replay_paused` | gauge | | 1 while replay is paused for any reason. |
| `zinder_materialized_view_replay_stopped` | gauge | `reason` | 1 while block replay is stopped on an interrupted transition it cannot continue (`transition_replaced` or `transition_unsupported`), or because a view refused a write no retry can accept (`view_write_refused`); the views must be rebuilt. |
| `zinder_materialized_view_replay_phase_gate` | gauge | | 1 while replay waits because `IngestControl.WriterStatus` does not report `FOLLOWING_TIP` or cannot be reached. |
| `zinder_materialized_view_replay_volume_space_low` | gauge | | 1 while replay is paused for low disk space. |
| `zinder_materialized_view_replay_volume_available_bytes` | gauge | | Last sample of free space on the store volume. |
| `zinder_materialized_view_replay_volume_min_free_bytes` | gauge | | Configured `explorer_materializer.min_free_bytes`. |
| `zinder_materialized_view_replay_policy` | gauge | `policy` | 1 for the fixed policy `canonical-first`. |
| `zinder_materialized_view_replay_budget_state` | gauge | `state` | 1 for the current budget state (`normal`, `degraded`, or `paused`). Memory pressure can degrade or pause replay during tip follow. The canonical phase gate and low disk space each pause replay. |
| `zinder_materialized_view_replay_budget_seconds` | gauge | | Replay poll interval, or 0 while paused. |
| `zinder_materialized_view_replay_effective_batch_blocks` | gauge | | Blocks replayed per batch under the current budget. |
| `zinder_materialized_view_replay_memory_budget_bytes` | gauge | | Memory budget under the current state. |
| `zinder_materialized_view_replay_events_total` | counter | `status`, `error_class` | Replay batches. |
| `zinder_materialized_view_replay_blocks_total` | counter | `status`, `error_class`, or `consumer` | Blocks replayed, overall and per view. |
| `zinder_materialized_view_replay_dispatches_total` | counter | `consumer` | Chain-event dispatches to a view. |
| `zinder_materialized_view_replay_stage_duration_seconds` | histogram | `stage`, `status`, `error_class` | Duration of each replay stage. |
| `zinder_materialized_view_dispatch_duration_seconds` | histogram | `consumer`, `source` | Time a view took to apply a dispatch. |
| `zinder_materialized_view_write_operations_total` | counter | `consumer`, `source` | Write operations to the view store. |
| `zinder_materialized_view_write_bytes_total` | counter | `consumer`, `source` | Bytes written to the view store. |
| `zinder_materialized_view_tailer_ticks_total` | counter | `status`, `error_class` | Iterations of the loop that follows new chain events. |
| `zinder_materialized_view_tailer_tick_duration_seconds` | histogram | `status`, `error_class` | Duration of each iteration. |
| `zinder_materialized_view_transparent_address_ranking_build_pending` | gauge | | 1 while a transparent-address ranking build is pending. |
| `zinder_materialized_view_transparent_address_ranking_build_height` | gauge | | Height the ranking build has applied. |
| `zinder_materialized_view_transparent_address_ranking_build_target_height` | gauge | | Height the ranking build is moving toward. |
| `zinder_materialized_view_replay_waiting_for_ranking_build` | gauge | | 1 while replay waits for the ranking build to catch up. |
| `zinder_materialized_view_rocksdb_property` | gauge | `consumer`, `property`, `store_role` | RocksDB properties of the view store. |

### Process memory

Ingest samples its cgroup and process memory every second. A series is
missing when the host does not expose its source.

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `zinder_ingest_memory_current_bytes` | gauge | | cgroup `memory.current`. |
| `zinder_ingest_memory_max_bytes` | gauge | | cgroup `memory.max`. |
| `zinder_ingest_memory_high_bytes` | gauge | | cgroup `memory.high`. |
| `zinder_ingest_memory_swap_current_bytes` | gauge | | cgroup swap in use. |
| `zinder_ingest_memory_working_set_bytes` | gauge | | `memory.current` minus inactive file cache. |
| `zinder_ingest_memory_cgroup_anon_bytes` | gauge | | cgroup anonymous memory. |
| `zinder_ingest_memory_cgroup_file_bytes` | gauge | | cgroup file cache. |
| `zinder_ingest_memory_cgroup_active_file_bytes` | gauge | | cgroup active file cache. |
| `zinder_ingest_memory_cgroup_inactive_file_bytes` | gauge | | cgroup inactive file cache. |
| `zinder_ingest_memory_cgroup_kernel_bytes` | gauge | | cgroup kernel memory. |
| `zinder_ingest_memory_cgroup_slab_bytes` | gauge | | cgroup slab memory. |
| `zinder_ingest_process_rss_bytes` | gauge | | Process resident memory. |
| `zinder_ingest_process_rss_anon_bytes` | gauge | | Process anonymous resident memory. |
| `zinder_ingest_memory_pressure_ratio` | gauge | | Anonymous memory divided by `memory.high`, or `memory.max` when unset. |
| `zinder_ingest_memory_current_pressure_ratio` | gauge | | `memory.current` divided by the same limit. |

<a id="zinder-projector"></a>

## zinder-wallet-projector

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `zinder_store_canonical_secondary_live_tail_reopens_total` | counter | | Fresh canonical-secondary opens attempted after a live-tail replay row was missing during catch-up or wallet replay. Counts failed opens as well as successful recovery. |
| `zinder_wallet_projector_following_stage_duration_seconds` | histogram | `stage` | Wall time of each step of continuous wallet following: `converge` (catching the canonical secondary up and reading the writer's status until the writer attests it or it holds unapplied events), `event_page` (reading and validating the retained event page past the wallet), `plan` (planning the next transition), and `apply` (applying and verifying it). Each step is recorded once it returns, whatever its outcome, so a page that asks to reconverge or a refused or failed transition counts too. A caught-up projector records `converge` on every check, so its count also counts the follow loop's wakes. |
| `zinder_wallet_projector_wallet_transition_step_duration_seconds` | histogram | `step` | Wall time of each step of one applied wallet transition, recorded only once it is applied, so every step has one sample per applied transition: `replay_open` (opening the canonical replay scan), `plan` (from the start of the transition until its write batch is built, `replay_read` included), `replay_read` (waiting on canonical replay rows), `admission` (re-reading the wallet control right before the write), `write` (the synchronous batch write), `readback` (reading the published control back), and `resource_gauges` (sampling the wallet store's resource gauges afterwards). |
| `zinder_wallet_projector_wallet_transition_point_reads` | histogram | none | Durable point reads one applied wallet transition made against the wallet store. |
| `zinder_wallet_projection_build_stage_duration_seconds` | histogram | `stage` | Wall time of each stage of a fresh wallet build, recorded once when the build publishes READY. The stages run in this order and do not overlap: `store_initialization`, `canonical_scan`, `outpoint_run_spill`, `outpoint_sort`, `outpoint_drain`, `primary_sst_write`, `address_index_run_spill`, `address_transaction_run_spill`, `secondary_address_derivation`, `reorg_undo_write`, `logical_evidence`, `row_load`, `flush_and_close`, `cold_reopen`, `cold_validation_family_readback`, `cold_validation_reorg_undo_readback`, and `ready_publication`. A `*_run_spill` stage is the time a sorter spent writing runs while records were still arriving, and `primary_sst_write` is the SST writer time inside `outpoint_drain`; each is taken out of the stage it ran inside. `outpoint_sort` is the outpoint sorter's final run flush and any merge passes that write runs. `secondary_address_derivation` is the wall time of deriving the address-unspent index, address balances, and address transaction history (sorting and draining their sorters). `reorg_undo_write` is always zero, because a fresh build writes its reorg-undo rows while publishing the live tail, inside `ready_publication`. With `wallet_projector.build.accumulator_hashing_workers` above 1, `canonical_scan` scans settled canonical replay chunks across that many workers, `outpoint_sort` flushes their sharded runs in parallel, `secondary_address_derivation` runs the address-index and address-transaction branches concurrently while splitting hashing threads between them, bulk `OrderedSstWriter` instances offload `SstFileWriter` writes and dual SHA-256 hashing behind bounded queued batches, and a drain waits at the end for the rows it handed to the hashing threads. `cold_validation_family_readback` is the wall time of the concurrent family scans: the address-index scan, and the primary output and address-transaction scans each split into up to `wallet_projector.build.accumulator_hashing_workers` hash-prefix key ranges. The sum is at most the build's total, and the rest is bookkeeping between stages. |
| `zinder_wallet_projection_build_peak_temporary_file_bytes` | gauge | `sorter` | Highest temporary sort-run bytes one external sorter of a fresh wallet build held at once, set once when the build publishes READY. `sorter` is `outpoint`, `address_index`, or `address_transaction`. The `wallet_projection_construction_complete` [log event](#structured-logs) carries the same values. |

<a id="zinder-query-and-zinder-compat-lightwalletd"></a>

## zinder-query and zinder-lightwalletd

Native query and wallet-mode compatibility share the wallet query engine
and its serving-pair metrics. Light-wallet compatibility serves from
one canonical generation and records broadcast attempts
for its single endpoint at `position="0"`.

### Wallet RPCs at the listener

The native `ChainIndex` and `WalletIndex` services and both lightwalletd
serving modes count each recognized wallet method once. Use `surface`
(`native_index` or `lightwalletd`) and the protobuf `method` for caller
traffic. The native services share the `native_index` surface, and their
method names do not overlap. A terminal `grpc_code` is the gRPC code
in snake case. `error_class` is the typed Zinder wire reason when present and
`none` otherwise. A dropped unfinished call counts as cancelled. Health,
reflection, and unknown method paths are outside this denominator.

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `zinder_wallet_rpc_requests_total` | counter | `surface`, `method`, `grpc_code`, `error_class` | Completed RPCs, including refusals and terminal stream errors. |
| `zinder_grpc_block_range_admission_refusals_total` | counter | `surface`, `reason` | New block-range calls refused on `lightwalletd` or `native_index`. Reasons are `client_quota`, `client_capacity` when the client table is full, and `scheduling_delay` when adaptive shedding is active. |
| `zinder_wallet_rpc_readiness_refusals_total` | counter | `surface`, `method` | Requests refused by the readiness interceptor. Each recognized method starts at zero. A refusal also contributes one terminal RPC outcome. |
| `zinder_wallet_rpc_duration_seconds` | histogram | same as completed RPCs | Seconds from listener arrival through completion or cancellation. |
| `zinder_wallet_rpc_in_flight` | gauge | `surface`, `method` | Calls from arrival until their final outcome. |
| `zinder_wallet_rpc_open_streams` | gauge | `surface`, `method` | Open streaming response bodies or an admitted native balance upload from its first body poll through half-close, error, or drop. Included in in-flight calls. |
| `zinder_wallet_rpc_block_range_blocks` | histogram | same as completed RPCs | Complete block messages handed to the transport per opened range stream, including partial results before errors or cancellation. |
| `zinder_wallet_rpc_block_range_duration_seconds` | histogram | same as completed RPCs | Seconds from opening a range response body until its final outcome. |

Readiness refusals contribute to completed RPCs. A range refused before it
opens contributes no stream-length or open-duration observation. Native range
headers are excluded from the block count. On HTTP/2, a response stays in
flight until the listener releases its final status or the stream ends. A
stream reset before that release records cancellation. To measure what arrived
at a wallet, collect the client's outcome as well.

### Wallet RPC completion events

With [`observability.wallet_rpc_log_sampling_rate`](configuration.md#wallet-rpc-logs)
above 0, each finished call on these listeners can log one
`wallet_rpc_completed` event at `info` under the `zinder::wallet_rpc` target.
Every call whose `grpc_code` is not `ok` logs; a successful call logs with the
configured probability. The event records the same outcome as
`zinder_wallet_rpc_requests_total`, whether the status arrived in trailers
after data or alone in the response headers.

| Field | Meaning |
| --- | --- |
| `surface` | `native_index` or `lightwalletd`. |
| `method` | The protobuf method, as in the metric's `method` label. Calls that name no wallet method record no metric and log `health_check` or `health_watch` for gRPC health, `reflection` for either reflection version, and `other` for any other path. |
| `grpc_code` | The terminal gRPC code in snake case, as in the metric's `grpc_code` label. |
| `error_class` | The typed Zinder wire reason, or `none`. |
| `transport` | `grpc` for native gRPC, or `grpc_web` for a call the gRPC-Web transport admitted. |
| `duration_seconds` | Seconds from arrival through the final status or cancellation, as in `zinder_wallet_rpc_duration_seconds`. |

Events carry no client address, request field, or error message.

### Wallet requests

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `zinder_query_request_total` | counter | `operation`, `status`, `error_class` | Wallet reads. One protocol request can record several reads. |
| `zinder_query_request_duration_seconds` | histogram | `operation`, `status`, `error_class` | Duration of each read, including any tree-state rebuild and the node call of a broadcast. |
| `zinder_query_compact_block_range_block_count` | histogram | `status` | Requested block count for compact-block and nullifier range reads. |
| `zinder_query_tree_state_reads_total` | counter | `source` | Counts each request when the query returns its tree state. `source` is `stored` for an exact checkpoint, `replayed` for the caller that started the rebuild, `coalesced` for a caller sharing that rebuild, and `cached` for an in-memory cache hit. A caller that disconnects while awaiting the result adds no served read. |
| `zinder_query_tree_state_replayed_blocks` | histogram | | Blocks processed by each completed reconstruction, from 1 to 99. The worker records its work once even if its first caller disconnects. |
| `zinder_query_tree_state_replayed_commitments` | histogram | `pool` | Note commitments appended to each pool (`sapling`, `orchard`, `ironwood`) by each completed reconstruction. A pool with no new commitments in that reconstruction records 0. |
| `zinder_query_tree_state_replay_admissions_total` | counter | | Tree-state rebuilds that took a rebuild slot. |
| `zinder_query_tree_state_replay_refusals_total` | counter | `reason` | Tree-state reads refused a rebuild slot: `wait_expired` when no slot freed within the wait, `waiters_full` when every waiting place was taken. |
| `zinder_query_tree_state_replay_wait_duration_seconds` | histogram | | Time spent waiting for admission. PostgreSQL light-wallet replay samples preparation and hashing admission separately. |
| `zinder_query_tree_state_replay_duration_seconds` | histogram | | Time from the start of storage reads through completed replay. Includes the wait for a blocking thread and, on PostgreSQL, the wait for hashing admission. |
| `zinder_query_compact_block_range_stream_refusals_total` | counter | | Native compact-block and nullifier range streams refused because 100 were already open. |
| `zinder_query_broadcast_budget_refusals_total` | counter | | Broadcasts whose bytes could not fit in the remaining 16 MiB process budget. |
| `zinder_query_broadcast_in_flight_bytes` | gauge | | Transaction bytes reserved against the process-wide broadcast budget. |

No tree-state metric carries the requested height, even rounded to a band,
because a wallet asks for the tree state at its own birthday height
([Client addresses and request parameters](../architecture/service-operations.md#client-addresses-and-request-parameters)).
Rebuild time can follow note commitments more than blocks, so compare
`zinder_query_tree_state_replayed_commitments` with the rebuild duration when
rebuilds slow down, as they do in dense eras such as the 2022 spam range. The
share of reads served from a stored checkpoint is
`sum(rate(zinder_query_tree_state_reads_total{source="stored"}[5m])) / sum(rate(zinder_query_tree_state_reads_total[5m]))`.

`operation` names the read, such as `compact_blocks_in_range` or
`tree_state_at`. `status` is `ok` or `error`. `error_class` is `none` on
success and otherwise the error's snake-case name, such as
`chain_epoch_pin_unavailable`. A storage failure is `canonical_store` or
`wallet_store`, after the store that failed. A streaming read records once, when the stream
is established. The native gRPC adapter also records `chain_events` and the
mempool and `chain_value_pools_at_tip` proxies, with the gRPC code name as `error_class`.

### Forwarded reads

These series cover reads a process forwards to its node, as
[Node-forwarded reads](lightwalletd-compatibility.md#node-forwarded-reads)
describes: lean wallet serving in `zinder-query` and `zinder-lightwalletd`,
and light-wallet serving. `kind` is `transaction`, `utxo`, or `history` for a
node-call slot, and `utxo_response` or `history_stream` for a response slot.
Every gauge and refusal series starts at zero when the process starts.

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `zinder_forwarded_read_active` | gauge | `kind` | Reads holding a slot of the kind now. |
| `zinder_forwarded_read_queued` | gauge | `kind` | Reads waiting for a slot of the kind now. |
| `zinder_forwarded_read_wait_duration_seconds` | histogram | `kind`, `outcome` | Time a read waited before it took a slot (`admitted`), was refused (`refused`), or its client went away (`cancelled`). |
| `zinder_forwarded_read_refusals_total` | counter | `kind`, `reason` | Reads refused: `waiters_full` when every waiting place was taken, `wait_timeout` when no slot freed within `forwarded_read_wait_ms`, and `node_rate_limited` when the node refused the call with HTTP 429. |
| `zinder_forwarded_transaction_cache_lookups_total` | counter | `outcome` | Mined transaction body lookups: `hit` from the verified cache, `coalesced` onto a node call already running for the same transaction, or `miss` starting a node call. |

For a node-call kind, `waiters_full` refusals mean a burst arrived faster than
the kind's waiting places hold it. Raise `forwarded_read_waiters_per_slot`.
`wait_timeout` refusals, or a sustained `zinder_forwarded_read_queued` near the
kind's waiting places, mean wallets need more node calls than the budget
allows. Raise `forwarded_read_max_concurrent` only while the node has spare
JSON-RPC connections. `node_rate_limited` refusals mean the node itself is at
its connection limit. A high `miss` share on a busy public deployment is the
case for retaining transaction bodies locally.

For `utxo_response` and `history_stream`, `waiters_full` refusals mean a burst
outgrew the pool's waiting places. Raise
`lightwalletd.forwarded_utxo_response_max_waiters` or
`lightwalletd.forwarded_history_stream_max_waiters`. `wait_timeout` refusals mean
wallets hold more responses at once than the pool allows. Raise
`lightwalletd.forwarded_utxo_response_max_concurrent` or
`lightwalletd.forwarded_history_stream_max_concurrent` within the server's memory,
as [Response pools](lightwalletd-compatibility.md#response-pools) describes.

Refusals are also logged, so a server without a metrics scraper still shows
them. Every 30 seconds, and once when the runtime stops, the process logs one
`forwarded_read_refused` warning for each kind and reason refused since the
last warning. Its fields are `kind`, `reason`, `count`, and `config_key`, the
setting that bounds the refusal in the runtime's own section (`query` or
`compat`):

| `reason` | `config_key` for a node-call kind | `config_key` for a response kind |
| --- | --- | --- |
| `waiters_full` | `forwarded_read_waiters_per_slot` | `forwarded_utxo_response_max_waiters` or `forwarded_history_stream_max_waiters` |
| `wait_timeout` | `forwarded_read_wait_ms` | `forwarded_read_wait_ms` |

A `wait_timeout` warning names the longest configured wait. A request with a
shorter deadline of its own stops waiting sooner, so raising
`forwarded_read_wait_ms` does not always clear it. `node_rate_limited` refusals
and requests whose clients left produce no warning.

### Serving pair

A reader serves from a published pair of read-only store copies and refreshes
it as the writer commits.

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `zinder_wallet_serving_writer_status_total` | counter | `status` | Reads of the writer's status RPC. |
| `zinder_wallet_serving_writer_status_duration_seconds` | histogram | `status` | Duration of those reads. |
| `zinder_wallet_serving_writer_status_available` | gauge | | 1 when the latest status read succeeded. |
| `zinder_wallet_serving_pair_publisher_refresh_total` | counter | `status`, `error_class` | Completed background refresh attempts, including successful polls of an unchanged fence (`ok`, `none`) and failures. A poll that cannot reserve a slot can succeed without publishing. |
| `zinder_wallet_serving_pair_publisher_convergence_total` | counter | `outcome` | Rounds spent bringing a candidate pair to the writer's state. |
| `zinder_wallet_serving_pair_publisher_publications_total` | counter | | Pairs published. |
| `zinder_wallet_serving_pair_publisher_replica_lag_chain_epochs` | gauge | | Chain epochs between the writer and the published pair. |
| `zinder_wallet_serving_pair_publisher_catchup_duration_seconds` | histogram | `status` | Time to catch a candidate up. |
| `zinder_wallet_serving_pair_publisher_cold_open_duration_seconds` | histogram | `status` | Time to open a new pair slot from the stores. |
| `zinder_wallet_serving_pair_publisher_teardown_duration_seconds` | histogram | `status` | Time to close a retired pair. |
| `zinder_wallet_serving_pair_publisher_candidate_prepared_total` | counter | `kind` | Candidates prepared: `cold` for a new slot, `recycled` for a reused one. More than four `cold` means refreshes keep failing. |
| `zinder_wallet_serving_pair_publisher_open_generations` | gauge | | Pair slots holding open stores, at most four. |
| `zinder_wallet_serving_pair_publisher_retained_pairs` | gauge | | Replaced pairs retained for epoch pins. Native query defaults to 60 seconds and accepts 60 to 300 seconds within the four-generation limit. |
| `zinder_wallet_serving_pair_publisher_pinned_retired_pairs` | gauge | | Retired pairs that requests still hold. |
| `zinder_wallet_serving_pair_publisher_generation_wait_total` | counter | `reason` | Refreshes that published nothing because every slot was taken: `retention_window` or `in_flight_requests`. |
| `zinder_wallet_serving_pair_publisher_generation_wait_duration_seconds` | histogram | `reason`, `outcome` | Elapsed time from the first blocked slot check to the first observation of a free slot (`available`), a different reason (`reason_changed`), or a failed or unnecessary refresh or shutdown (`interrupted`). Repeated checks with the same reason share one observation. |
| `zinder_wallet_serving_pair_publisher_revoked_pairs_total` | counter | | Retired pairs whose reads were revoked after 30 seconds. |
| `zinder_wallet_serving_missing_table_file_pairs_total` | counter | | Pairs replaced because compaction deleted a file they needed. |

### Broadcast endpoints

`position` is 0 for `[node]` and `N` for `[node_fallbacks.N]`.

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `zinder_wallet_broadcast_endpoint_attempts_total` | counter | `position`, `outcome` | Broadcasts sent to an endpoint, by result, such as `accepted`, `rejected`, or `node_unreachable`. |
| `zinder_wallet_broadcast_endpoint_state` | gauge | `position`, `state` | 1 for the endpoint's state: `verified`, `unverified`, or `excluded`. |
| `zinder_wallet_broadcast_endpoint_switches_total` | counter | `from_position`, `to_position`, `cause` | Changes of the preferred endpoint: `node_unreachable`, `node_rate_limited`, or `bad_consensus_branch`. |

### Public gRPC listeners

`zinder-explorer-query` exports these series too. `pool` is `request` for unary and
server-streaming calls, and `client_stream` for client-streaming and
bidirectional calls. A unary or server-streaming request whose message is
16 KiB or smaller takes no slot while the slot-free budget covers it, so the
`request` series count only requests with larger or compressed messages, or
that the budget could not cover, except the timeout counter, which counts
every request.

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `zinder_grpc_request_receive_refusals_total` | counter | `pool` | Requests refused with `UNAVAILABLE` because the pool was full. |
| `zinder_grpc_request_receive_timeouts_total` | counter | `pool` | Requests cancelled because the request or the next client message took more than 20 seconds. |
| `zinder_grpc_request_receive_evictions_total` | counter | `pool` | Requests cancelled to give their slot to a client holding fewer. |
| `zinder_grpc_request_receive_slots_held` | gauge | `pool` | Slots the pool holds now. `avg_over_time` over a range gives the mean number of slots held during it. |
| `zinder_grpc_request_receive_slots_held_at_admission` | histogram | `pool` | Slots the pool held once it admitted a request that takes a slot, the request's own included. Its buckets are 1, 2, 4, 8, 16, 24, 31, and 32, so with the default 32 slots a sample above `le="31"` is a request that left the pool full, by taking its last free slot or another client's slot. |
| `zinder_grpc_request_receive_slot_free_bytes_held` | gauge | | Decode memory, in bytes, that unary and server-streaming requests without a receive slot hold now, out of the 32 MiB slot-free budget. A value near the budget means new small requests are taking receive slots. |
| `zinder_grpc_request_receive_slot_hold_duration_seconds` | histogram | `pool` | Time a request held its slot, from the moment it took one until its request arrived, its client stream ended, or another client's request took the slot. Each hold is recorded whole when it ends, so `_sum` does not show how many slots were held during a range; `zinder_grpc_request_receive_slots_held` does. |
| `zinder_grpc_proxy_client_address_fallbacks_total` | counter | `reason` | Requests on a listener with `trust_proxy_client_address` set that used the transport peer because the `x-zinder-client-address` header was `missing`, `repeated` (sent more than once or as a list), or `invalid` (neither one `ip:port` address nor one bare IP address). Excludes headerless loopback `grpc.health.v1.Health/Check` calls. |
| `zinder_grpc_response_send_stalls_total` | counter | | Responses the listener abandoned because the transport held a piece of their data for 60 seconds, waiting for the client's window or for the connection to write the data ahead of it. The listener resets the response's HTTP/2 stream, or closes its HTTP/1.1 connection. |
| `zinder_grpc_response_release_probes_total` | counter | | Times the listener probed an HTTP/2 stream's flow-control window before ending a response or waiting for its producer, either by wrapping a chunk of at most 4 KiB whole or by holding back the last byte of a larger chunk to send on its own. Counted when the listener prepares the probe; a stream reset first never finishes sending it. About one per response that ends after data, plus one per pause in a stream. |

<a id="zinder-compat-lightwalletd"></a>

## zinder-lightwalletd

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `zinder_lightwalletd_serving_info` | gauge | `serving` | 1 for the selected serving mode (`wallet` or `light-wallet`). |
| `zinder_lightwalletd_block_range_streams_open` | gauge | | Block-range streams holding a slot of `lightwalletd.max_concurrent_block_range_streams`. |
| `zinder_lightwalletd_block_range_streams_admitted_total` | counter | | Block-range requests that took a slot. |
| `zinder_lightwalletd_block_range_stream_refusals_total` | counter | `reason` | Block-range requests refused with `UNAVAILABLE`: `wait_timeout` when no slot returned within 10 seconds, `waiters_full` when three times as many requests already waited as the limit has slots. Both `reason` series are registered and start at zero when the process starts. |
| `zinder_lightwalletd_block_range_slot_wait_duration_seconds` | histogram | `outcome` | Time a block-range request waited before it took a slot (`admitted`), was refused (`refused`), or its client went away (`cancelled`). |
| `zinder_lightwalletd_block_range_stage_duration_seconds` | histogram | `stage` | Time one chunk of a block-range stream spent reading from storage (`read`), converting to lightwalletd messages (`convert`), or, for each chunk after the first, waiting for room for it before its read (`send`). Direct encoded-range chunks also record `reader_wait`, the wait for one of the process's 16 encoded-range read permits before the read; a first chunk that finds a permit free records zero. The adapter holds two chunks of a stream, so a chunk waits until the gRPC server has taken every block of the chunk two before it to send. A later read that finds a height outside retained history and gives way to a read of heights an earlier read checked records a `read` sample for each. In light-wallet mode `read` is the storage read alone; in wallet mode it is the wallet query, including its wait for a blocking thread, and ends when the query returns, so it leaves out the conversion's wait for one. |
| `zinder_lightwalletd_tip_wait_total` | counter | `method`, `outcome`, `blocks_ahead` | Height-selected block reads and light-wallet forwarded UTXO and balance reads that observed a tip just past the visible tip, by how the [tip wait](lightwalletd-compatibility.md#waiting-for-a-height-just-past-the-tip) ended. `method` is snake_case, such as `get_block`, `get_block_range`, `get_tree_state`, `get_address_utxos`, `get_address_utxos_stream`, `get_taddress_balance`, or `get_taddress_balance_stream`. `outcome` is `served` (the height arrived), `expired` (the wait ran out), `cancelled` (the client left, shutdown began, or the publisher stopped), `waiters_full` (every waiting place was taken), `left_window` (the tip moved down out of the window), or `refused` (reading the tip failed, and the request failed with that status). `blocks_ahead` is `1` to `4`, or `over_4`. |
| `zinder_lightwalletd_tip_wait_duration_seconds` | histogram | `outcome` | Time a read waited for the tip, by the same outcomes. |
| `zinder_lightwalletd_tip_waiters` | gauge | | Reads waiting for a tip or writer epoch now, against `lightwalletd.tip_wait_max_waiters`. |
| `zinder_lightwalletd_get_transaction_epoch_miss_total` | counter | | [`GetTransaction`](lightwalletd-compatibility.md#gettransaction) lookups refused with `UNAVAILABLE`, retry pushback, and `retry with a fresh snapshot` after a cross-epoch miss. |
| `zinder_lightwalletd_stale_tip_refusals_total` | counter | `method` | `GetLatestBlock` (`get_latest_block`) and `GetLightdInfo` (`get_lightd_info`) calls refused with `UNAVAILABLE` because the served tip was older than `lightwalletd.stale_tip_limit_ms` and the writer's node did not vouch for it. |
| `zinder_lightwalletd_post_quantum_support_probes_total` | counter | `outcome` | RocksDB light-wallet mode: [post-quantum support probes](lightwalletd-compatibility.md#post-quantum-addresses) of the node. `balance` turns support on, `refused` (a JSON-RPC error) and `unexpected_reply` turn it off, and `unanswered` keeps the last value. Every series is registered at zero. The `post_quantum_support_answer_changed` log event carries the error code and reason. |
| `zinder_lightwalletd_block_range_reorg_endings_total` | counter | `cause` | Streams ended early by a reorg: `chain_replaced` or `tip_lowered`. Clients retry. |
| `zinder_lightwalletd_light_wallet_refresh_failures_total` | counter | `cause` | Light-wallet mode: failed canonical-secondary refreshes, by readiness cause. |
| `zinder_lightwalletd_light_wallet_candidate_prepared_total` | counter | `kind` | Light-wallet mode: candidate preparation attempts, `cold` for a newly opened canonical secondary, `recycled` for catching the drained retired generation's secondary up in place. Requests holding the retired generation delay refresh until they drain rather than incrementing `cold`; more than two `cold` means refreshes keep failing and discarding the retired secondary. |

<a id="zinder-explorer"></a>

## zinder-explorer-query

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `zinder_explorer_request_total` | counter | `operation`, `status`, `error_class` | Explorer requests. |
| `zinder_explorer_request_duration_seconds` | histogram | `operation`, `status`, `error_class` | Duration of Explorer requests. |
| `zinder_materialized_views_secondary_catchup_retries_total` | counter | | Catch-ups retried because compaction removed a file mid-read. |

## Node client

Any runtime that calls a node exports these series. `source` is
`zebra_json_rpc` or `zebra_indexer_grpc`.

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `zinder_node_request_total` | counter | `source`, `method`, `status`, `error_class` | Node requests. A [post-quantum support probe](lightwalletd-compatibility.md#post-quantum-addresses) the node refuses counts as `ok`. |
| `zinder_node_request_duration_seconds` | histogram | `source`, `method`, `status`, `error_class` | Duration of node requests. |
| `zinder_node_request_admission_wait_seconds` | histogram | `source`, `method` | Time a request waited for a request slot: an indexer block request, or a JSON-RPC call under `node.max_concurrent_requests`. |
| `zinder_node_request_admission_waits_total` | counter | `source`, `method` | JSON-RPC calls that found every eligible node-call slot taken and began waiting. |
| `zinder_node_request_admission_timeouts_total` | counter | `source`, `method` | JSON-RPC calls that found no free slot under `node.max_concurrent_requests` within their timeout. They fail with `NodeUnavailable` without reaching the node. |
| `zinder_node_rate_limited_total` | counter | `source`, `method` | JSON-RPC calls the node refused with HTTP 429. Each refusal also counts in `zinder_node_request_total` with `error_class="node_rate_limited"`. Registered and starts at zero for `source="zebra_json_rpc"` and each known JSON-RPC `method` when the process starts its JSON-RPC node client. |
| `zinder_node_active_requests` | gauge | `source`, `method` | Indexer requests in flight. |
| `zinder_node_queued_requests` | gauge | `source`, `method` | Indexer requests waiting for a slot. |
| `zinder_node_response_bytes_total` | counter | `source`, `method`, `encoding` | Bytes received from the indexer stream. |
| `zinder_node_block_decode_stage_duration_seconds` | histogram | `source`, `stage` | Time to decode node blocks, per stage. |
| `zinder_node_source_segment_split_total` | counter | `source`, `reason` | Block-range requests split because the response was too large. |
| `zinder_node_source_segment_offending_range_retry_requests_total` | counter | `source`, `reason` | Requests made after those splits. |
| `zinder_node_source_segment_offending_range_retry_blocks_total` | counter | `source`, `reason` | Blocks requested again after those splits. |
| `zinder_transport_reconnect_total` | counter | `peer`, `event`, `reason` | Node transport reconnects. |

## PostgreSQL

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `zinder_postgres_compact_range_blocks_loaded_total` | counter | `tier` | Compact block payloads loaded by range reads. `live` counts payloads returned from the live tail. `settled` counts blocks loaded from immutable segments. A size probe that returns only a height adds nothing. Compare with the number of blocks served to detect excess reads. |
| `zinder_postgres_read_transaction_fallbacks_total` | counter | `reason` | Eligible reads that use a pipelined transaction to enforce the statement timeout. `backend_settings` records an absent or excessive backend timeout, or a default transaction isolation other than `read committed`. `remaining_budget` records a backend timeout that exceeds the time left for the read attempt. |
| `zinder_postgres_transaction_location_queries_total` | counter | `read` | Transaction lookup statements executed by canonical reads, including a retry after a serialization failure. `transaction_locations` counts location lookups. `mined_transactions` counts mined transaction lookups, with or without the body. On complete and checkpointed history, each group of up to 1,000 distinct IDs uses one statement. An empty batch uses none. |

## Storage

The `store_role` label identifies the RocksDB handle or shared serving cache
within each process.

| Runtime | Roles |
| --- | --- |
| `zinder-ingest` | `canonical_primary` (including wallet-only ingest), `canonical_secondary` (background passes such as tree-state densification), and `tree_state_verification_secondary` |
| `zinder-wallet-projector` | `wallet_primary` and `canonical_secondary` |
| `zinder-explorer-views` | `canonical_secondary` (materialized-view replay) and `materialized_view_primary` |
| `zinder-explorer-query` | `materialized_view_secondary` and `canonical_secondary` |
| `zinder-query`, wallet-mode `zinder-lightwalletd` | `canonical_secondary` and `wallet_secondary` |
| Light-wallet-mode `zinder-lightwalletd` | `canonical_secondary` |

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `zinder_store_block_cache_capacity_bytes` | gauge | `store_role` | Block cache capacity. Excludes canonical settled-segment (`ZSHRNG01` / `ZSTSUP01` / `ZSBLKB01`) file reads, which use OS buffered I/O and rely on the Linux OS page cache. |
| `zinder_store_block_cache_usage_bytes` | gauge | `store_role` | Block cache use. It can exceed capacity by pinned index and filter blocks. Settled-segment file pages are accounted for by the OS. |
| `zinder_store_settled_segment_corpus_bytes` | gauge | `store_role` | Sum of the logical file lengths of admitted shielded, supplement, and raw-block segments. |
| `zinder_store_settled_segment_memory_budget_bytes` | gauge | `store_role` | Tightest finite cgroup v2 memory budget detected at canonical open. `+Inf` means no finite limit was detected. |
| `zinder_store_settled_segment_corpus_to_budget_ratio` | gauge | `store_role` | Corpus bytes divided by the budget, or zero when no finite limit was detected. |
| `zinder_store_block_cache_pinned_usage_bytes` | gauge | `store_role` | Pinned block cache use. |
| `zinder_store_block_cache_entries` | gauge | `store_role`, `entry_role` | Serving readers only. Number of cached entries by RocksDB role, such as `DataBlock`, `IndexBlock`, or `FilterBlock`. |
| `zinder_store_block_cache_entry_bytes` | gauge | `store_role`, `entry_role` | Serving readers only. Approximate cache charge by entry role. RocksDB rounds each role's charge before export. |
| `zinder_store_memtable_budget_bytes` | gauge | `store_role` | Memtable budget. Readers sum it over open pair slots. |
| `zinder_store_memtable_budget_usage_bytes` | gauge | `store_role` | Memtable use. Readers sum it over open pair slots. |
| `zinder_store_table_reader_memory_bytes` | gauge | `store_role` | Readers only: table-reader memory outside the block cache, sampled at most every 15 seconds. |
| `zinder_store_wal_bytes` | gauge | `store_role` | Live WAL size. |
| `zinder_store_wal_bytes_limit` | gauge | `store_role` | Configured WAL limit. Only primary opens apply it. |
| `zinder_store_max_background_jobs` | gauge | `store_role` | Configured background job limit on a primary. |
| `zinder_store_rocksdb_io_mode` | gauge | `store_role`, `mode` | 1 for the I/O mode: `direct` or `buffered`. |
| `zinder_store_rocksdb_property` | gauge | `store_role`, `cf`, `property` | RocksDB properties, such as pending compaction bytes and per-family live SST size (`rocksdb.live-sst-files-size`). |
| `zinder_store_rocksdb_ticker` | gauge | `store_role`, `ticker` | RocksDB statistics tickers, when statistics are on. |

Each successful canonical open, including a cold replacement generation, sets
the gauges for its `store_role`. An open above a ratio of 1 emits
`settled_segment_corpus_exceeds_memory_budget` at WARN with `store_role`,
`corpus_bytes`, and `memory_budget_bytes`. In-place catch-up adds the lengths
of newly admitted files and refreshes the gauges when the corpus grows. It
warns when growth first pushes the corpus above the budget sampled at open.
Live-tail recovery reopens refresh the gauges after validating the new handle's
fence and warn only when recovery switches to a constrained reader.

On Linux, constrained handles request release of the pages that one-pass
scans consumed: cold verification, admission scans, and multi-block canonical
replay. Those scans release payload pages and keep segment indexes cached.
Served range reads keep their pages. The ratio
compares file lengths with the full budget. Use cgroup memory and disk I/O
metrics to observe actual residency and reclaim. See
[ADR-0005](../adrs/0005-bounded-process-memory.md) for the policy and
[Size your host](../runbooks/deploying.md#step-3-size-your-host) for serving limits.

Ingest samples the canonical primary after bulk loads, while following the
tip, and after checkpoint densification commits. The projector samples the
wallet primary during following. Commit bursts refresh the writer gauges at
most once per second. Writers sample WAL size at most once every 15 seconds.

For each data column family, `rocksdb.num-files-at-level0` includes zero.
Levels 1 through 6 acquire a file-count series when they hold SSTs.
When a level empties, its previous count clears to zero. Each data column
family also exports `rocksdb.live-sst-files-size` (live on-disk SST bytes)
alongside its memtable and compaction integer properties. The `cf` label is
`__db__` for database-wide write pressure.

In `zinder-ingest`, `rocksdb.live-sst-files-size` is exported under both
`store_role="canonical_primary"` and `store_role="tree_state_verification_secondary"`,
and those roles report properties from the same canonical SST files on disk.
Filter canonical disk-size queries and alerts by `store_role="canonical_primary"`
rather than summing ungrouped across all `store_role` values.

Inspect `rocksdb.aggregated-table-properties` offline for index and filter
sizes. RocksDB can open every uncached SST to collect them. Per-level
compression ratios also belong in offline inspection because RocksDB visits
every file's in-memory metadata. Replay and materialized-view stores retain
their existing estimates of live data size, total SST size, and table-reader
memory.

Serving publishers report the cache footprint, cache entries, tickers,
per-column-family `zinder_store_rocksdb_property` gauges (including
`rocksdb.live-sst-files-size` and level file counts), and summed instance
memory. Light-wallet mode serves only the canonical store. Cache usage
includes pinned bytes. Each store shares one cache and one set of tickers
across generations. Recycling a generation preserves its reads in the
cumulative totals. Serving publishers sample cache composition and
per-column-family properties on the blocking pool, using the single newest
active generation per store (`canonical_secondary`, `wallet_secondary`) at
the 15-second instance-memory cadence.

`zinder_store_rocksdb_ticker` uses upstream names for its `ticker` label.
The store's `statistics_level` must be `tickers` or `full`.

| To measure | Tickers |
| --- | --- |
| File opens and errors | `rocksdb.no.file.opens`, `rocksdb.no.file.errors` (on `canonical_secondary` and `wallet_secondary`, `rocksdb.no.file.opens` climbs during cold warm-up and catch-up of newly published SSTs; zero steady-state growth at an unchanged fence is the healthy baseline showing no table-reader churn) |
| Bytes served from cache | `rocksdb.block.cache.bytes.read` |
| Where point reads hit | `rocksdb.memtable.hit`, `rocksdb.l0.hit`, `rocksdb.l1.hit`, `rocksdb.l2andup.hit` |
| Iterator work | `rocksdb.number.db.seek`, `rocksdb.number.db.next`, `rocksdb.db.iter.bytes.read` |
| Readahead | `rocksdb.prefetch.bytes`, `rocksdb.prefetch.bytes.useful`, `rocksdb.readahead.trimmed` |

### Canonical store admission

The canonical writer and every canonical secondary record how long each phase
of their store admission took. The `store_role` label names the handle:
`canonical_primary` for the writer, and `canonical_secondary` or
`tree_state_verification_secondary` for a secondary. The phases sum to the
admission's wall time.

A failed admission records nothing. The writer records its admission only after
ingest also accepts the store, including the retained history it requires.
The read-only ingest probe, snapshot and archive restores, and checkpoint
verification record no admission samples. A secondary records
once the store admits it with the reader's requirements. A caller that later
drops the handle for another reason keeps that sample, for example a serving
pair whose wallet store fails to open.

| Phase | Work |
| --- | --- |
| `open` | Opening RocksDB. The writer first checks the control record, construction manifest, and mempool lifecycle through a read-only probe, then opens the primary. A secondary also catches up with the primary once. |
| `control` | Checking the control record, mempool lifecycle, and activation schedule of the opened store. A secondary also checks the construction manifest here. The writer also reads its mempool event head, admits the node's activation schedule, raises the reorg window, and checks the retained history that ingest requires. |
| `settled_segments` | Reading the settled segment index and admitting its files. For the writer, this includes the payload scans its [verification record](../architecture/storage-backend.md#external-settled-segments-and-cache) calls for, but not the background scan of kernel-verified strides the record does not list. |
| `ready_publication` | Checking the READY publication against the stored live history, reorg archive, and projection lifecycle. |

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `zinder_store_canonical_admission_phase_duration_seconds` | histogram | `store_role`, `phase` | Wall time of one admission phase. Buckets run from 0.01 s to 600 s. |

The `canonical_store_admission_timed` event logs the same breakdown for each
admission under the `zinder::store` target: `open_ms`, `control_ms`,
`settled_segments_ms`, `ready_publication_ms`, and `total_ms`, with
`store_role` and `settled_segment_count`.

### Settled-segment readers

The `kind` label is `shielded` for `ZSHRNG01`, `supplement` for `ZSTSUP01`,
and `block_blob` for `ZSBLKB01`. Cache metrics sum across the process's
canonical settled-segment reader caches. Each resident reader counts once,
even when several generations share it. Older caches contribute until their
last generation closes.

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `zinder_store_settled_segment_cache_open_readers` | gauge | `kind` | Resident reader entries. Each holds one open segment file descriptor. |
| `zinder_store_settled_segment_cache_index_heap_bytes` | gauge | `kind` | Estimated heap bytes of decoded index arrays and page digests in resident readers. |
| `zinder_store_settled_segment_cache_hits_total` | counter | `kind` | Lookups that found a resident reader. |
| `zinder_store_settled_segment_cache_misses_total` | counter | `kind` | Lookups that needed a file open or joined an open already in flight. |
| `zinder_store_settled_segment_cache_evictions_total` | counter | `kind` | Reader entries removed by LRU capacity eviction. Each removed segment can contribute one entry per kind. |
| `zinder_store_settled_segment_pread_bytes_total` | counter | `kind` | Bytes returned by successful positional file reads, including headers and indexes read during admission. |
| `zinder_store_settled_segment_pread_duration_seconds` | histogram | `kind` | Wall time per non-empty positional file read, including failed reads and retries within the operation. |
| `zinder_store_settled_segment_reader_open_duration_seconds` | histogram | `kind`, `integrity` | Time to open one reader after a cache miss, including its index authentication, and admit it to the cache. Opens or admissions that fail, and lookups that joined an open in flight, record nothing. |
| `zinder_store_settled_segment_frame_check_duration_seconds` | histogram | `check`, `integrity` | Time one `ZSHRNG01` frame read spent in one check: `payload_digest` (the SHA-256 of the row's payload) or `wire` (validating the `CompactBlock` wire fields, on a row's first read only). |
| `zinder_store_settled_segment_deferred_payload_strides` | gauge | | Deferred strides that open writers have yet to verify successfully. This includes strides waiting for writer acceptance, strides in progress, and strides whose scan failed or could not start. Closing a writer removes its outstanding count. |
| `zinder_store_settled_segment_deferred_payload_scans_total` | counter | `outcome` | Strides the background scan finished. `vouched` counts successful verification and `failed` counts verification errors, including I/O errors. A stride interrupted by shutdown counts toward neither outcome. A [persisted failure marker](../architecture/storage-backend.md#admission-and-background-verification) forces the next start to verify unrecorded strides before readiness. |
| `zinder_store_settled_unary_read_phase_duration_seconds` | histogram | `phase` | Time one settled single-block read spent getting its shielded reader (`shielded_reader`) or supplement reader (`supplement_reader`) from the cache, reading its shielded slab (`shielded_slab`), or reading and splicing its supplement chunk (`supplement_chunk`). The reader phases include any open on a miss. When a read opens both readers, the two reader phases can run at the same time, so the phases can sum to more than the read's latency. |

`integrity` names how a reader authenticates what it reads: `kernel` when
Linux `fs-verity` verified the file, so only a row's first read records a
wire check and, unless an admission or its background scan vouched for the
file, a payload digest;
`portable` when the reader checks in-process page digests and the payload
digest on every read; and `resident` for PostgreSQL readers,
whose admitted index pages stay in memory and which check the payload digest
on every read. PostgreSQL readers record frame checks but no reader opens.

Together these answer three questions. The open histogram and the hit and miss
counters give the cost of a reader cache miss. The unary phases show whether a
slow `GetBlock` spends its time in the cache, the shielded slab, or the
supplement. The frame-check histogram splits per-block verification into
hashing and wire validation, by integrity mode. Raw-block and supplement index
hashing are not timed.

The cache gauges count only resident entries. Requests can hold a reader after
eviction, in which case its file and index stay live until the last reference
drops. The heap estimate excludes reader objects, cache bookkeeping, and
allocator overhead. Positional read metrics include OS page-cache hits and
measure file I/O as seen by the process. The latency histogram has finite
buckets from 1 microsecond to 1 second. Use host disk metrics for physical I/O.

For a serving target, use the Linux `zinder_process_rss_anon_bytes` gauge
alongside RocksDB block-cache use, memtable use, table-reader memory, and
settled-segment index heap. The PromQL expression below estimates residual
anonymous RSS after subtracting those reported components.

```promql
zinder_process_rss_anon_bytes
  - sum without (store_role) (zinder_store_block_cache_usage_bytes)
  - sum without (store_role) (zinder_store_memtable_budget_usage_bytes)
  - sum without (store_role) (zinder_store_table_reader_memory_bytes)
  - sum without (kind) (zinder_store_settled_segment_cache_index_heap_bytes)
```

The residual includes other process memory such as allocator overhead, request
buffers, and in-flight readers outside the cache. The component gauges estimate
allocations or cache charge. They can include nonresident memory and can be
sampled at different times. The expression requires all component series and
can return negative estimates.

Canonical segment files use OS buffered I/O. Under Linux cgroup v2, file pages
count toward the reader's cgroup memory limit. To diagnose page-cache churn,
compare per-kind positional-read latency and volume with disk read saturation
and `zinder_lightwalletd_block_range_stream_refusals_total{reason="wait_timeout"}`.
The cgroup memory limit needs to accommodate the segment working set as well
as anonymous memory.

## Structured logs

Every service binary writes text logs to stderr. `RUST_LOG` selects them, in
[`EnvFilter` directive syntax](https://docs.rs/tracing-subscriber/latest/tracing_subscriber/filter/struct.EnvFilter.html#directives),
such as `info,zinder::ingest=debug`. An unset or blank `RUST_LOG` selects
`info`. A value that does not parse stops the binary before it reads
configuration, with `RUST_LOG="<value>" is not a valid log filter`.

Each log event carries an `event` field and a tracing target such as
`zinder::ingest`. Automate on those fields, not on message text. Events carry
bounded values only: heights, epochs, sequence numbers, durations, and labels.
Events that name a node endpoint use its `position`, and events that carry an
endpoint URL, such as a node's or another Zinder runtime's, redact its user
information and query. The table below lists a selection of these events, not
the full set.

| Event | Runtime | Meaning |
| --- | --- | --- |
| `rocksdb_direct_io_open_failed` | All store runtimes | The direct I/O open failed. The `error` field holds the RocksDB error, and the process retries with buffered I/O. |
| `rocksdb_io_mode` | All store runtimes | A successful open resolved to `mode=direct` or `mode=buffered`. |
| `canonical_store_admission_timed` | All runtimes that open the canonical store | A canonical store was admitted. The fields break its wall time into phases, as [Canonical store admission](#canonical-store-admission) describes. |
| `ingest_started` | ingest | Ingest entered runtime startup before loading configuration. |
| `ingest_run_failed`, `projector_run_failed`, `materializer_run_failed`, `query_run_failed`, `compat_run_failed`, `explorer_run_failed`, `cipherscan_adapter_run_failed`, `runtime_task_failed` | All runtimes | A runtime stopped with an error, or one of its supervised tasks failed. The `error` field holds the error followed by each of its causes, separated by `: `, with credentials redacted as [Service operations](../architecture/service-operations.md#security-boundary) describes. |
| `canonical_fresh_construction_ready` | ingest | The canonical baseline was published, installed, and cold-reopened. |
| `wallet_projector_started`, `wallet_projection_ready_published` | projector | The projector entered runtime startup and later published its fresh wallet store as READY. |
| `wallet_projection_construction_complete` | projector | A fresh wallet build finished cold validation and the projector reopened the store for following. Logged once per build. Fields include the tip `height`, `build_seconds`, each sorter's peak temporary sort-run bytes (`outpoint_sort_peak_temporary_file_bytes`, `address_index_sort_peak_temporary_file_bytes`, and `address_transaction_sort_peak_temporary_file_bytes`), and their sum, `peak_temporary_file_bytes`. The sorters need not peak at the same moment, so the sum is an upper bound on the temporary files held at once. It excludes the store files and SST files on the same volume. [Mainnet disk](../runbooks/deploying.md#mainnet-disk) uses it to size the volume. |
| `spent_output_recording_started` | ingest | The spent-output recording pass started, on RocksDB once it opened its canonical secondary. The `cache_max_outputs` field holds its memory bound. |
| `spent_output_run_refused`, `spent_output_recording_retry` | ingest | The writer refused a run that no longer extended the recorded heights, or a step failed on a store or writer error. The `reason` field holds why. |
| `tree_state_densification_caught_up` | ingest | The pass confirmed a new coverage completion. When a restart verifies a completed watermark and finds only covered strides beyond it, the gauge returns to 1 without another completion event. Fields include the configured `selection`, the confirmed `through_height`, and the observed `settled_tip_height`. |
| `canonical_writer_started` | ingest | The writer started. |
| `canonical_ready_store_reopened` | ingest | An existing store was reopened. |
| `canonical_empty_construction_staging_removed`, `canonical_unpublished_construction_restarted` | ingest | A first sync restarted from scratch. |
| `canonical_live_append_committed`, `canonical_live_replacement_committed` | ingest | A block or a reorg replacement was committed. A replacement includes the previous tip and the common parent. |
| `canonical_source_recovery` | ingest | A node outage started or changed class. |
| `canonical_upgrade_not_decodable`, `canonical_store_past_undecodable_upgrade`, `canonical_upgrade_park_released` | ingest | Ingest started holding below a block this release cannot decode, at error level with `undecodable_height`, `consensus_branch_id`, `transaction_version`, `visible_tip_height`, and the reason. The message names the refused transaction version or the unsupported branch, and the reason names the version group ID when the decoder read one. `canonical_store_past_undecodable_upgrade` means the store already holds blocks at or above that block, committed before ingest learned of the upgrade. `canonical_upgrade_park_released` means ingest committed a block at or above the held block, or no upgrade table activates an undecodable branch at or below it any longer. |
| `canonical_reorg_halt_recorded_earlier`, `canonical_reorg_halt_cleared`, `canonical_reorg_halt_record_failed` | ingest | PostgreSQL only. A writer that took the lease found a [reorg halt](../architecture/chain-ingestion.md#reorgs-and-the-reorg-window) an earlier writer recorded, at warn level, with `required_depth`, `configured_window_blocks`, and `covered_depth_blocks`. `canonical_reorg_halt_cleared` means its node confirmed the stored tip, and names the `visible_tip_height`. `canonical_reorg_halt_record_failed`, at error level, means a parked writer could not record its halt and stopped with the storage error. |
| `node_upgrade_table_read_failed` | ingest | Ingest could not read its node's upgrade table again. It keeps the table it read before, so a hold stays. |
| `upstream_health_probe_started`, `upstream_health_endpoint_unreachable` | ingest | The node health probe started, or cannot reach its endpoint. |
| `node_endpoint_admitted`, `node_endpoint_excluded`, `node_endpoint_unreachable`, `node_endpoint_skipped`, `node_endpoint_deferred` | ingest | Startup checks of fallback nodes. |
| `node_endpoint_state_changed`, `node_endpoint_switched`, `node_endpoint_switch_unavailable`, `node_endpoint_skipped` | ingest | Fallback node states, switch outcomes, and refusals. During construction, `build_tip_mismatch` means the standby does not hold the fixed build-tip block at its height. `protocol_mismatch` and `malformed` identify a standby whose response could not be used. |
| `mempool_source_selected` | ingest | Each endpoint's mempool backend, `streaming` or `polling`. |
| `materialized_view_replay_volume_space_low`, `materialized_view_replay_volume_space_recovered` | materializer | View replay paused or resumed for disk space. |
| `materialized_view_replay_ranking_build_stalled` | materializer | Replay stopped waiting for a ranking build that made no progress for 5 minutes. |
| `tree_state_verification_cycle_completed`, `tree_state_verification_mismatch` | ingest | The verification pass checked every settled tree-state row, or found a damaged one, with its `height`, `pool`, and `reason`. |
| `tree_state_verification_recorded_damage_reported`, `tree_state_verification_recorded_damage_cleared`, `tree_state_verification_recorded_damage_discarded` | ingest | A start reported damage the pass recorded before, a recheck found that row intact, or the record named another store. |
| `canonical_secondary_behind_writer` | projector | A convergence attempt timed out. |
| `projector_waiting_for_reorg_window_raise` | projector | The canonical store records a smaller reorg window than the projector's, and the projector waits for the writer to raise it. |
| `canonical_secondary_live_tail_reopen` | projector | A missing live-tail replay row triggered a reopen attempt. The fields identify the missing height, the admitted tip and event sequence, and the tip of the READY fence being replayed. |
| `wallet_serving_pair_publisher_published` | query, compatibility | A reader published a fence. The process ID, epoch, sequence, visible tip, and sequence digest identify the observation for the [census](../runbooks/serving-census.md#measure-publication-delay). |
| `wallet_serving_pair_publisher_refresh_failed` | query, compatibility | A refresh failed. Routine lag logs at debug level. |
| `wallet_serving_pair_publisher_bootstrap_waiting` | query, compatibility | The first pair is waiting for the writer or the projector. `error_class` names the cause, such as `projection_behind`, `replica_behind`, or `writer_status_rpc`. It logs at info level when the cause changes and at debug level while it holds. |
| `wallet_projection_following_applied` | projector | The wallet primary applied and verified a retained-event transition at the logged fence. |
| `wallet_serving_pair_publisher_generation_selected` | query, compatibility | A refresh selected an inactive generation after observing this writer fence. Preparation and convergence follow. |
| `wallet_serving_pair_publisher_generation_wait_started`, `wallet_serving_pair_publisher_generation_wait_ended` | query, compatibility | The reader first observed occupied slots or ended the observation. A process exit can leave an open interval. |
| `wallet_serving_pair_publisher_generation_opened` | query, compatibility | A pair slot was opened cold. `elapsed_ms` covers the whole open, `canonical_open_ms` the canonical secondary's admission, and `wallet_open_ms` the wallet secondary's. |
| `wallet_serving_pair_table_file_missing`, `wallet_serving_pair_reads_revoked` | query, compatibility | A pair lost a file to compaction, or its reads were revoked. |
| `wallet_serving_pair_snapshot_invalidated` | query, compatibility | Info level: a `PostgreSQL` reorg invalidated the snapshot a read used, and the reader replaced its pair. Unlike a lost file, it does not count toward `zinder_wallet_serving_missing_table_file_pairs_total`. |
| `wallet_node_verified`, `wallet_node_verification_failed`, `wallet_node_excluded`, `wallet_node_reverification_inconclusive` | query, compatibility | Broadcast endpoint verification. |
| `broadcast_endpoint_switched`, `broadcast_reported_accepted_after_unreachable_endpoint` | query, compatibility | A broadcast moved endpoints, or a duplicate answer was reported as accepted. |
| `broadcast_endpoint_failed` | query, compatibility | A broadcast failed at a node endpoint, with its `position`, the `stage` that failed (`verification`, the light-wallet check before sending, or `send`), `failure_class`, `elapsed_ms`, and the reason. The completion event records only the error class. |
| `compat_started` | compatibility | Startup, with its stream limits. |
| `wallet_rpc_completed` | query, compatibility | A call on the public listener finished. Off unless `observability.wallet_rpc_log_sampling_rate` is above 0. See [Wallet RPC completion events](#wallet-rpc-completion-events). |
| `forwarded_read_refused` | query, compatibility | Forwarded reads were refused for want of a slot since the last warning, at most one warning per kind and reason every 30 seconds. See [Forwarded reads](#forwarded-reads). |
| `compat_block_range_ended_by_reorg` | compatibility | A block-range stream ended at a reorg. |
| `compat_block_range_continued_at_newer_epoch` | compatibility | Debug level: a stream continued across a publication. |
| `block_range_wait_timeout_under_cgroup_memory_pressure` | compatibility | A block-range request timed out waiting for a stream slot while the cgroup used at least 80% of its memory limit. It logs at most once every 30 seconds, with the cgroup's current memory, limit, and file cache. See [Public high-concurrency Mainnet endpoint](../runbooks/deploying.md#public-high-concurrency-mainnet-endpoint). |
| `light_wallet_serving_refresh_failed` | compatibility | Light-wallet canonical-secondary refresh failed. |
| `light_wallet_serving_bootstrap_waiting` | compatibility | The first light-wallet generation is waiting for the canonical writer. `error_class` names the cause, such as `replica_behind`, `writer_status_rpc`, or `canonical_secondary`. It logs at info level when the cause changes and at debug level while it holds. |
| `ops_endpoint_started` | all | The operational endpoint is listening. |

Startup phases log under the `zinder::startup` target, as
[Service operations](../architecture/service-operations.md) describes.


## Distributed traces

To export spans, configure [trace export](configuration.md#trace-export).
Wallet RPC spans identify the protocol surface and method. Ingest control
spans share the trace ID when the caller forwards W3C Trace Context. Wallet
transaction broadcasts also include a span for the upstream node call. Use
that ID in your collector to relate control and node work to the wallet request.
Collector export uses a bounded queue that can drop spans during overload.
