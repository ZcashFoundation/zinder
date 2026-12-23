# RocksDB storage lifecycle

The Testnet harness measures fresh canonical and wallet store construction
against a synchronized Zebra node. It cold-opens both stores to check that they
reached the same canonical chain event. The
[Mainnet procedure](#measure-mainnet-time-to-serving) measures the deployed
runtimes through the first complete wallet request. For deployment
instructions, see [Deploying Zinder](../docs/runbooks/deploying.md).

## Prerequisites

- Synchronized Testnet Zebra on `z3-testnet` with [Basic authentication](../docs/runbooks/deploying-single-volume.md#connect-to-zebra). Export `ZINDER_NODE__AUTH__PASSWORD` before running the harness. Set `ZINDER_NODE__AUTH__USERNAME` if the username differs from `zinder`.
- Docker with the chosen CPU and memory limits.
- Clean checkout of the revision under test.

The runner passes `username:password` to the benchmark as a read-only Compose
secret. The benchmark reads it through `--node-auth-cookie`, so it needs no
access to Zebra’s volumes.

## Build the image

```bash
docker build \
  --file deploy/Dockerfile \
  --target zinder-bench \
  --tag zinder-bench:local \
  .
```

The runner records the image ID and full Git revision and accepts the default revision only from a clean worktree. Set `ZINDER_STORAGE_LIFECYCLE_SOFTWARE_REVISION` for a prebuilt image from another checkout, and `ZINDER_STORAGE_LIFECYCLE_IMAGE` for a custom tag or digest.

## Run a smoke test

A small fixed tip exercises the full path in minutes:

```bash
ZINDER_STORAGE_LIFECYCLE_TIP_HEIGHT=10000 \
ZINDER_STORAGE_LIFECYCLE_PROJECT_NAME=zinder-storage-lifecycle-smoke \
ZINDER_STORAGE_LIFECYCLE_EVIDENCE_PATH="$PWD/.tmp/rocksdb-storage-lifecycle-smoke" \
  scripts/run-rocksdb-storage-lifecycle.sh
```

## Measure to the current tip

```bash
scripts/run-rocksdb-storage-lifecycle.sh
```

The runner freezes Zebra's tip height before construction starts and writes the report and resource evidence to `.tmp/rocksdb-storage-lifecycle-evidence` by default:

```bash
jq '{
  fixed_tip: .source.fixed_build_tip,
  canonical_storage_ready: .acceptance.canonical_storage_ready.wall_clock_seconds,
  wallet_storage_ready: .acceptance.wallet_storage_ready.wall_clock_seconds,
  total: .phase_durations.total_seconds
}' .tmp/rocksdb-storage-lifecycle-evidence/rocksdb-storage-lifecycle.json
```

The report records per-phase timings (canonical loading, validation/publication; wallet scanning/sorting, SST ingestion, validation/publication; final cold admission) plus cgroup memory peak and sampled peak disk use.

## Choose resource limits

The default envelope is 10 CPU cores and 10 GiB of memory. Override together:

- `ZINDER_STORAGE_LIFECYCLE_CPU_LIMIT_CORES`
- `ZINDER_STORAGE_LIFECYCLE_MEMORY_LIMIT_BYTES`
- `ZINDER_STORAGE_LIFECYCLE_STORAGE_CLASS`

The runner rejects limits above Docker's advertised capacity and derives source and preparation concurrency from the envelope and `ZINDER_NODE_MAX_RESPONSE_BYTES` (default 64 MiB), which the runner passes to the benchmark as `--max-response-bytes`. Zinder services read `ZINDER_NODE__MAX_RESPONSE_BYTES` instead ([configuration reference](../docs/reference/configuration.md)). The CPU limit is a quota, not a reservation (Zebra shares the Docker engine and is not measured).

Canonical construction uses `cadence-and-tip` tree-state checkpoint coverage by default, matching fresh ingest with `explicit` coverage; set `ZINDER_STORAGE_LIFECYCLE_TREE_STATE_CHECKPOINT_COVERAGE=every-block` to measure dense construction before `READY`. Publication uses the fresh writer's authenticated evidence by default (`trusted-fresh`, where `canonical_cold_validation_seconds` is zero); set `ZINDER_STORAGE_LIFECYCLE_CANONICAL_PUBLICATION_MODE=cold-certified` to measure a full prepublication scan. Both modes reopen the published store before stopping the timer, and report format version 2 records both choices in `resource_limits`.

## State and cleanup

Before each run, the runner verifies the rendered Compose model (Testnet only, safe project name, read-only RPC secret, no Zebra chain volume) and runs `docker compose down --volumes` for the harness project. Finished volumes stay available for diagnosis until the next run or manual removal:

```bash
docker volume rm \
  zinder-storage-lifecycle-test_canonical_state \
  zinder-storage-lifecycle-test_wallet_state
```

## Acceptance

The runner validates the report with `scripts/validate-rocksdb-storage-lifecycle-report.sh`, rejecting evidence unless:

- schema, replay, digest, and report versions match (report format 2, from a Zebra node source, with no stored raw blobs and one tree-hashing worker);
- canonical `READY` covers heights `1..=tip`, matches the required tree-state checkpoint count (with zero `canonical_cold_validation_seconds` under `trusted-fresh`), and survives a cold reopen;
- wallet `READY` matches the canonical epoch, event, tip, sequence digest, block count, and transaction count, and both pass final cold admission;
- wallet row counts, projection digest, UTXO commitment, and undo depth agree;
- build sorters and reorg suffixes stay within memory/temp-file ceilings with zero historical prevout or cold-validation random reads;
- phase durations and canonical preparation stages are non-negative, phases are ordered, each store's WAL file bytes fit inside its physical bytes, and provenance fields are set;
- the cgroup v2 resource observer covers the full window with child exit `0` and memory peaks within limit.

## Measure Mainnet time to serving

Use the deployed runtimes for this measurement. The Testnet lifecycle harness
above measures store builds in sequence. Start from empty Zinder volumes for
each arm, and follow the [Mainnet fixture runbook](../docs/runbooks/mainnet-benchmark-fixture.md)
to provision an archive node. Use one pinned node runtime per run (Zebra 8.0.1
or Zakura 1.10.2). Record the fixture or node state at startup, including whether
the node resumed a restored database.

Run each shipped deployment profile at least twice using the
[deployment procedure](../docs/runbooks/deploying.md). Record the profile,
full-block retention, revision, node version, host, CPU pinning, storage class
or IOPS, and cache state. Keep tree hashing workers and the densification
settings in the run record, including the resolved
`ingest.tree_state_densification.max_blocks_per_second`. Select `every-block` and enable background
densification. Keep each profile's construction checkpoint policy and record
whether it applies the selection before canonical READY.

Record the deployment topology and collect readiness from the supervisor
that owns each role.

- **Single-volume `zinder serve`**. Poll its `/readyz` endpoint (default
  port 9108) for both the `ingest` and `lightwalletd` roles. Scrape
  `/metrics` on the same endpoint for ingest metrics.
- **Split writers and readers**. Poll `zinder index` (default port 9105)
  for the `ingest` role and scrape its `/metrics`. Poll
  `zinder serve --readers-only` (default port 9108) for the
  `lightwalletd` role.

On revisions affected by [#773](https://github.com/ZcashFoundation/zinder/issues/773),
an empty-volume single-volume startup with the `wallet` or `explorer`
profile can stop when the reader opens the wallet store during construction.
Use the split topology and start readers once the index supervisor reports
ready. For a single-volume run with either profile, choose a revision that
includes the startup gate fix in [#787](https://github.com/ZcashFoundation/zinder/pull/787).
Record the reader launch time because its startup contributes to catch-up.

Synchronize host clocks before starting. Collect timestamped logs for the
node, ingest, and projector. Start polling the applicable ops endpoints
before launch and continue through coverage completion. Keep `/readyz`
response bodies even when the supervisor returns 503. Use the per-role
`cause` fields in the `roles` array to time catch-up. Record the poll
interval and use it to bound the precision of timestamps derived from polls.

Set `writer_ops` and `reader_ops` to the supervisor base URLs. Use the
same URL for both in single-volume mode. Run this sampler on the benchmark
host and stop it after the wallet probe and coverage clock finish.

```bash
: "${writer_ops:?set the writer supervisor base URL}"
: "${reader_ops:?set the reader supervisor base URL}"

poll_roles() {
  { curl -sS --max-time 2 "$1/readyz" 2>/dev/null || true; } |
    jq -Rsc 'try (fromjson | [.roles[] | {role, cause, current_height}]) catch null'
}

while :; do
  sampled_at=$(date -u +%FT%T.%NZ)
  writers=$(poll_roles "$writer_ops")
  readers=$writers
  if [[ $reader_ops != "$writer_ops" ]]; then
    readers=$(poll_roles "$reader_ops")
  fi
  gauges=$({ curl -sS --max-time 2 "$writer_ops/metrics" 2>/dev/null || true; } |
    jq -Rsc '
      [splits("\n") | capture("^(?<key>zinder_ingest_(?:historical_work_gate_open|tree_state_densification_complete))(?:\\{[^}]*\\})? +(?<value>[^ ]+)") |
        {key, value: (.value | tonumber)}] | from_entries
    ')
  jq -cn --arg sampled_at "$sampled_at" --argjson writers "$writers" \
    --argjson readers "$readers" --argjson gauges "$gauges" \
    '{$sampled_at, $writers, $readers, $gauges}'
  sleep 1
done > serving-timeline.jsonl
```

| Clock | Start | End and evidence |
| --- | --- | --- |
| Archive-node readiness | Node process start | First successful Zebra HTTP `GET /ready` with status 200 and body `ok`, or JSON-RPC `getblockchaininfo` meeting the configured [progress and gap thresholds](../docs/reference/configuration.md#the-node-sections) when using the fallback. Confirm the chain includes the fixed construction tip with `getblockhash` at that height. Retain the readiness response and tip height and hash. With a restored fixture, this measures startup and remaining sync from that fixture. |
| Canonical publication | Ingest `ingest_started` | Ingest `canonical_fresh_construction_ready`, after the store is installed and cold-reopened. Save the fixed tip from `canonical_fresh_construction_started`. Read the phase and stage histogram `_sum` deltas and the per-pool append and checkpoint deltas from the same ingest process. |
| Projection readiness | `wallet_projector_started` | `wallet_projection_construction_complete`, after the wallet store is published and reopened. Report the intersection of this interval and canonical publication. The supervisor can wait for canonical admission before starting the projector. For light-wallet, record this clock as not applicable. |
| Catch-up | `canonical_fresh_construction_ready` | First poll where `ingest` and `lightwalletd` both report `cause: "ready"` in the role snapshots from the applicable supervisor or supervisors. Record both current heights. |
| Tree coverage | First `zinder_ingest_historical_work_gate_open = 1` | `zinder_ingest_tree_state_densification_complete = 1`, also timestamped by `tree_state_densification_caught_up`. Record `through_height` and `settled_tip_height`. The pass measures through the last full settled 100-block stride, so an incomplete trailing stride is outside this clock. A dense fresh build still scans to confirm coverage. |
| First complete wallet request | Start the wallet probe below as soon as catch-up reports ready | The first successful probe completes the block stream, tree-state call, and uncapped subtree-root streams through the public listener. Record the probe timestamps and retain its JSON report. |

The tree-coverage clock runs in the background and is outside the critical
path to serving. The gauge starts at 0 until the pass confirms the strides
after its last verified watermark. With no usable watermark, a dense
every-block Mainnet store can take about an hour to confirm at the default
500 blocks/s. The scan charges one block per two checkpoint or compact-block
reads. A dense scan visits about one row per block, so the pacing time is
roughly the number of blocks to confirm divided by twice the configured
rate. Storage and catch-up can add time. A verified watermark limits the
confirmation scan to newly settled strides.

For canonical phases, use
`zinder_ingest_canonical_construction_phase_duration_seconds_sum` and
`zinder_ingest_canonical_block_load_stage_duration_seconds_sum`. Use
`zinder_ingest_canonical_tree_append_duration_seconds_sum` and
`zinder_ingest_canonical_tree_checkpoint_duration_seconds_sum` for pool
attribution. Parallel pool work and SST writes can overlap. Compare
contributions within each stage and use the start and end timestamps for
elapsed time. Explorer final roots derive from canonical history outside the
loader, so the loader emits no `tree_hashing_final_roots` samples.

### Run the wallet probe

Set `endpoint` to the client-facing lightwalletd URL. Choose a fixed birthday
and end height at or below the build tip and use the same range across runs.
Run this from a client that reaches the public listener. Add the applicable
[TLS options](../tools/zinder-bench/README.md#7-drive-wallet-shaped-load-at-an-endpoint) if
the listener uses a private CA.

```bash
: "${endpoint:?set the public lightwalletd endpoint URL}"
: "${birthday:?set the first height}"
: "${end_height:?set the last height}"
: "${report:?set the output JSON path}"

date -u +%FT%T.%NZ | tee "$report.started"
zinder-bench lightwalletd-wallet-load \
  --endpoint "$endpoint" --workload classic-sdk --wallets 1 \
  --from-height "$birthday" --to-height "$end_height" \
  --verify-subtree-roots --report "$report" &&
  date -u +%FT%T.%NZ | tee "$report.finished"
```

Accept the probe only when the report confirms a complete range and
successful tree-state responses, and `subtree_roots_verification` confirms
the `maxEntries = 0` streams. The verification runs before the wallet and
records its own observations.

```bash
jq -e '
  def all_ok: .requests > 0 and .statuses.ok == .requests;
  def complete_roots:
    .zero_max_error == null and .follow_up_error == null and
    .root_at_returned_index == false and .malformed_root_hashes == 0 and
    .returned_with_zero_max == .distinct_roots and
    .returned_with_zero_max == .completed_subtrees_at_tip;
  .wallets_completed == 1 and .wallets_failed == 0 and
  .blocks_received == (.to_height - .from_height + 1) and
  .incomplete_streams == 0 and
  (.rpcs.GetBlockRange | all_ok) and (.rpcs.GetTreeState | all_ok) and
  (.subtree_roots_verification |
    .tip_before == .tip_after and .chain_metadata_block_is_tip and
    (.sapling | complete_roots) and (.orchard | complete_roots) and
    (if .ironwood then (.ironwood | complete_roots) else true end))
' "$report"
```

Keep failed attempts and their timestamps. Use the end of the first accepted
attempt for the time-to-serving result. The command timestamps include setup
and report writing. The JSON `wall_seconds` measures the wallet workload
after setup and excludes the uncapped subtree-root probe.

Report all six clocks with their per-profile spread. Also report elapsed time
from ingest start to the first complete wallet probe and from node start to
the same endpoint when timing the node. Identify the stage that limits the
result and its share of the elapsed time, accounting for overlapping work.
If the Mainnet CPU profile leaves substantial work unattributed, collect
process-wide `perf` evidence on the benchmark host to distinguish RPC and
JSON decode CPU from RocksDB flush and compaction. Record the edge-replica
target the maintainer accepts alongside the measured results.
