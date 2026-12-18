#!/usr/bin/env bash
set -euo pipefail

repository_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
validator="$repository_root/scripts/validate-storage-benchmark-campaign.sh"
storage_lifecycle_validator="$repository_root/scripts/validate-rocksdb-storage-lifecycle-report.sh"
scratch_directory="$(mktemp -d)"
trap 'rm -rf "$scratch_directory"' EXIT

fail() {
  echo >&2 "storage benchmark campaign validator test failed: $*"
  exit 1
}

producer_lifecycle_report_format_version="$(sed -n \
  's/^pub const ROCKSDB_STORAGE_LIFECYCLE_REPORT_FORMAT_VERSION: u32 = \([0-9][0-9]*\);$/\1/p' \
  "$repository_root/services/zinder-bench/src/report.rs")"
[[ "$producer_lifecycle_report_format_version" == "2" ]] ||
  fail "rocksdb-storage-lifecycle producer report format version must be v2"
producer_postgres_report_format_version="$(sed -n \
  's/^pub const POSTGRES_STORAGE_REPORT_FORMAT_VERSION: u32 = \([0-9][0-9]*\);$/\1/p' \
  "$repository_root/services/zinder-bench/src/report.rs")"
[[ "$producer_postgres_report_format_version" == "6" ]] ||
  fail "postgres-storage producer report format version must be v6"
grep -Fq ".report_format_version == $producer_postgres_report_format_version" \
  "$validator" ||
  fail "$(basename "$validator") does not require postgres report format $producer_postgres_report_format_version"
producer_fixture_format_version="$(sed -n \
  's/^pub const FIXTURE_FORMAT_VERSION: u32 = \([0-9][0-9]*\);$/\1/p' \
  "$repository_root/services/zinder-bench/src/fixture.rs")"
[[ "$producer_fixture_format_version" == "1" ]] ||
  fail "producer fixture format version must be the exact v1 campaign contract"
grep -Fq ".report_format_version == $producer_lifecycle_report_format_version" \
  "$storage_lifecycle_validator" ||
  fail "$(basename "$storage_lifecycle_validator") does not support producer report format $producer_lifecycle_report_format_version"
grep -Fq ".fixture.fixture_format_version == $producer_fixture_format_version" \
  "$validator" ||
  fail "campaign validator does not require producer fixture format $producer_fixture_format_version"

producer_store_version() {
  local constant="$1" source="$2"
  sed -nE "s/^pub const ${constant}: u16 = ([A-Z0-9_]+);$/\1/p" "$repository_root/$source"
}

check_lifecycle_pin() {
  local field="$1" expected="$2" pinned
  [[ "$expected" =~ ^[0-9]+$ ]] || fail "could not resolve producer version for $field"
  pinned="$(sed -nE \
    -e "s/^[[:space:]]+and [.]$field == ([0-9]+)[)]?[[:space:]]*$/\1/p" \
    "$storage_lifecycle_validator")"
  [[ "$pinned" == "$expected" ]] ||
    fail "lifecycle validator pins $field to ${pinned:-<missing>}, producer requires $expected"
}

producer_current_version() {
  local source="$repository_root/$1" impl="/^impl $2 [{]/,/^[}]/" variant
  variant="$(sed -nE "$impl s/^[[:space:]]+pub const CURRENT: Self = Self::([A-Za-z0-9_]+);$/\\1/p" "$source")"
  [[ -n "$variant" ]] || return 0
  sed -nE "$impl s/^[[:space:]]+Self::${variant} => ([0-9]+),$/\\1/p" "$source"
}

projection_source=crates/zinder-wallet-projection/src/lib.rs
canonical_schema="$(producer_store_version CANONICAL_STORE_SCHEMA_VERSION crates/zinder-store/src/canonical_store/mod.rs)"
projection_schema="$(producer_store_version WALLET_PROJECTION_SCHEMA_VERSION "$projection_source")"
wallet_schema="$(producer_store_version WALLET_ROCKSDB_SCHEMA_VERSION crates/zinder-wallet-rocksdb/src/store.rs)"
if [[ "$wallet_schema" == "WALLET_PROJECTION_SCHEMA_VERSION" ]]; then
  wallet_schema="$projection_schema"
fi
value_encoding="$(producer_store_version WALLET_PROJECTION_VALUE_ENCODING_VERSION "$projection_source")"
replay_format="$(producer_current_version crates/zinder-canonical-facts/src/canonical_block_replay.rs CanonicalBlockReplayFormatVersion)"
block_digest="$(producer_current_version crates/zinder-canonical-facts/src/canonical_block_facts.rs CanonicalBlockFactsDigestVersion)"

check_lifecycle_pin canonical_store_schema_version "$canonical_schema"
check_lifecycle_pin wallet_store_schema_version "$wallet_schema"
check_lifecycle_pin wallet_projection_schema_version "$projection_schema"
check_lifecycle_pin wallet_value_encoding_version "$value_encoding"
check_lifecycle_pin replay_format_version "$replay_format"
check_lifecycle_pin block_digest_version "$block_digest"

postgres_block_digest_pin="$(sed -nE \
  -e 's/^[[:space:]]+and [.]fixture[.]canonical_block_facts_digest_evidence[.]block_digest_version == ([0-9]+)[[:space:]]*$/\1/p' \
  "$validator")"
[[ "$postgres_block_digest_pin" == "$block_digest" ]] ||
  fail "campaign validator pins postgres block_digest_version to ${postgres_block_digest_pin:-<missing>}, producer requires $block_digest"

mutate_json_artifact() {
  local artifact_path="$1"
  local jq_filter="$2"
  local replacement_path="$artifact_path.replacement"
  jq "$jq_filter" "$artifact_path" >"$replacement_path"
  mv "$replacement_path" "$artifact_path"
}

mutate_report() {
  mutate_json_artifact "$@"
}

write_lifecycle_evidence() {
  local directory="$1"
  local report_format_version="$2"
  local coverage="$3"
  local checkpoint_count="$4"
  local publication_mode="$5"
  local cold_validation_seconds="$6"
  mkdir -p "$directory"
  jq -n \
    --argjson report_format_version "$report_format_version" \
    --arg coverage "$coverage" \
    --argjson checkpoint_count "$checkpoint_count" \
    --arg publication_mode "$publication_mode" \
    --argjson cold_validation_seconds "$cold_validation_seconds" \
    --argjson canonical_schema "$canonical_schema" \
    --argjson wallet_schema "$wallet_schema" \
    --argjson projection_schema "$projection_schema" \
    --argjson value_encoding "$value_encoding" \
    --argjson replay_format "$replay_format" \
    --argjson block_digest "$block_digest" '
    def canonical_budget: {
      block_cache_bytes: 536870912,
      max_wal_bytes: 268435456,
      max_open_files: 512,
      write_buffer_bytes: 16777216,
      max_write_buffer_count: 2,
      max_background_jobs: 2,
      memtable_budget_bytes: 268435456,
      statistics_level: "tickers"
    };
    def wallet_budget: {
      block_cache_bytes: 268435456,
      max_wal_bytes: 33554432,
      max_open_files: 512,
      write_buffer_bytes: 16777216,
      max_write_buffer_count: 4,
      max_background_jobs: 2,
      memtable_budget_bytes: 536870912,
      statistics_level: "tickers"
    };
    def empty_sort($mem): {
      record_count: 0,
      initial_run_count: 0,
      merge_pass_count: 0,
      peak_accounted_sort_memory_bytes: 0,
      max_accounted_sort_memory_bytes: $mem,
      peak_temporary_file_bytes: 0,
      max_temporary_file_bytes: 206158430208,
      final_run_file_bytes: 0
    };
    {
      contract_identity: "benchmark-report",
      report_format_version: $report_format_version,
      measurement_kind: "rocksdb-storage-lifecycle",
      provenance: {
        benchmark_version: "0.22.0",
        software_revision: ("0" * 40),
        run: {
          trial_id: "trial-lifecycle-01",
          fixture_cache_policy: null,
          started_at_unix_millis: 100000,
          completed_at_unix_millis: 101000
        },
        runner: {
          id: "local-docker-desktop",
          cpu_limit_cores: 10,
          memory_limit_bytes: 10737418240,
          storage_class: "local-nvme"
        },
        image_reference: ("sha256:" + ("a" * 64)),
        target_os: "linux",
        target_arch: "x86_64"
      },
      storage_candidate: {
        id: "rocksdb-storage-lifecycle",
        canonical_engine: "rocksdb",
        canonical_model: "settled-segments-with-bounded-live-tail",
        topology: "rocksdb"
      },
      source: {
        family: "zebra-json-rpc",
        network: "zcash-testnet",
        network_upgrade_activation_count: 11,
        network_upgrade_activations_fingerprint_version: 1,
        network_upgrade_activations_fingerprint_hex: ("b" * 64),
        source_tip_at_freeze: {height: 205, hash_hex: ("c" * 64)},
        fixed_build_tip: {height: 205, hash_hex: ("c" * 64)},
        source_tip_after_canonical_load: {height: 205, hash_hex: ("c" * 64)},
        fixture_manifest_sha256: null
      },
      contracts: {
        canonical_store_identity: "canonical",
        canonical_store_schema_version: $canonical_schema,
        wallet_store_identity: "wallet",
        wallet_store_schema_version: $wallet_schema,
        wallet_projection_schema_version: $projection_schema,
        wallet_value_encoding_version: $value_encoding
      },
      resource_limits: (
        {
          request_timeout_seconds: 30,
          max_response_bytes: 67108864,
          source_segment_target_response_bytes: 33554432,
          source_segment_max_blocks: 64,
          source_fetch_max_in_flight_requests: 12,
          source_fetch_max_in_flight_bytes: 167772160,
          block_prepare_concurrency: 10,
          block_prepare_memory_watermark_bytes: 167772160,
          tree_hashing_workers: 1,
          raw_blob_retention: "none",
          canonical_rocksdb: canonical_budget,
          wallet_rocksdb: wallet_budget,
          supported_reorg_depth: 100,
          wallet_max_outpoint_sort_memory_bytes: 4294967296,
          wallet_max_secondary_sort_memory_bytes_per_sorter: 1073741824,
          wallet_max_address_transaction_sort_memory_bytes: 2147483648,
          wallet_max_temporary_file_bytes_per_sorter: 206158430208,
          wallet_sst_target_logical_bytes: 134217728,
          wallet_max_accounted_reorg_undo_bytes: 536870912,
          tree_state_checkpoint_coverage: $coverage,
          tree_state_commitment_budget: null,
          canonical_publication_mode: $publication_mode
        }
      ),
      acceptance: {
        canonical_storage_ready: {
          scope: "canonical-storage-ready",
          wall_clock_seconds: 6.0,
          thresholds: null
        },
        wallet_storage_ready: {
          scope: "wallet-storage-ready",
          wall_clock_seconds: 3.0,
          thresholds: null
        }
      },
      phase_durations: {
        source_discovery_seconds: 0.5,
        canonical_store_initialization_seconds: 0.5,
        canonical_source_load_seconds: 2.0,
        canonical_cold_validation_seconds: $cold_validation_seconds,
        canonical_ready_publication_seconds: 0.5,
        canonical_cold_reopen_seconds: 0.5,
        wallet_build_seconds: 2.0,
        final_cold_reopen_seconds: 0.5,
        total_seconds: 9.5
      },
      canonical_preparation_stages: [
        {stage: "block_parse", seconds: 0.2, samples: 205},
        {stage: "transaction_facts", seconds: 0.1, samples: 205},
        {stage: "tree_hashing_append", seconds: 0.3, samples: 205}
      ],
      canonical_storage_ready: (
        {
          scope: "canonical-storage-ready",
          first_retained_block: {height: 1, hash_hex: ("d" * 64)},
          visible_tip: {height: 205, hash_hex: ("c" * 64)},
          visible_epoch_id: 1,
          visible_event_sequence: 1,
          block_count: 205,
          transaction_count: 205,
          subtree_root_count: 0,
          replay_format_version: $replay_format,
          sequence_digest: {
            block_digest_version: $block_digest,
            sequence_digest_version: 1,
            block_count: 205,
            sha256: ("e" * 64)
          },
          logical_replay_bytes: 10000,
          logical_storage_bytes: 20000,
          sst_file_bytes: 12000,
          sst_file_count: 6,
          physical_store_bytes: 15000,
          wal_file_bytes: 1024,
          database_io_mode: "buffered",
          source_tip_checkpoint_authenticated: true,
          cold_reopen_evidence_match: true,
          tree_state_checkpoint_count: $checkpoint_count
        }
      ),
      wallet_storage_ready: {
        scope: "wallet-storage-ready",
        source_epoch_id: 1,
        source_tip: {height: 205, hash_hex: ("c" * 64)},
        source_event_sequence: 1,
        source_sequence_digest: {
          block_digest_version: $block_digest,
          sequence_digest_version: 1,
          block_count: 205,
          sha256: ("e" * 64)
        },
        wallet_projection_digest_hex: ("f" * 64),
        row_counts: {
          transparent_unspent_output_count: 0,
          transparent_unspent_output_by_address_count: 0,
          transparent_spent_output_count: 0,
          transparent_address_transaction_count: 0,
          transparent_address_balance_count: 0,
          reorg_undo_count: 100,
          block_hash_by_height_count: 205
        },
        utxo_summary: {
          utxo_count: 0,
          total_value_zat: 0,
          commitment_scheme: "lthash16-chacha12-locks",
          commitment_accumulator_hex: ("00" * 2048),
          commitment_display_digest_hex: ("1" * 64)
        },
        scanned_block_count: 205,
        scanned_transaction_count: 205,
        historical_prevout_read_count: 0,
        construction: {
          outpoint_sort: empty_sort(4294967296),
          address_index_sort: empty_sort(1073741824),
          address_transaction_sort: empty_sort(2147483648),
          peak_accounted_reorg_undo_bytes: 1024,
          max_accounted_reorg_undo_bytes: 536870912,
          cold_validation_peak_accounted_reorg_undo_bytes: 1024,
          cold_validation_max_accounted_reorg_undo_bytes: 536870912,
          cold_validation_random_read_count: 0,
          logical_row_bytes: 2048,
          sst_file_bytes: 1024,
          sst_file_count: 2
        },
        phase_durations: {
          store_initialization_seconds: 0.1,
          canonical_scan_seconds: 0.2,
          outpoint_sort_seconds: 0.1,
          outpoint_merge_seconds: 0.1,
          secondary_row_derivation_seconds: 0.1,
          logical_evidence_seconds: 0.1,
          row_load_seconds: 0.1,
          flush_and_cold_reopen_seconds: 0.1,
          cold_validation_seconds: 0.2,
          cold_validation_primary_output_scan_seconds: 0.05,
          cold_validation_address_index_and_balance_readback_seconds: 0.05,
          cold_validation_address_transaction_readback_seconds: 0.05,
          cold_validation_reorg_undo_readback_seconds: 0.05,
          ready_publication_seconds: 0.1,
          total_seconds: 2.0
        },
        build_stages: [
          {stage: "store_initialization", seconds: 0.1},
          {stage: "canonical_scan", seconds: 0.2},
          {stage: "outpoint_run_spill", seconds: 0.05},
          {stage: "outpoint_sort", seconds: 0.1},
          {stage: "outpoint_drain", seconds: 0.05},
          {stage: "primary_sst_write", seconds: 0.05},
          {stage: "address_index_run_spill", seconds: 0.02},
          {stage: "address_transaction_run_spill", seconds: 0.03},
          {stage: "secondary_address_derivation", seconds: 0.08},
          {stage: "reorg_undo_write", seconds: 0.02},
          {stage: "logical_evidence", seconds: 0.1},
          {stage: "row_load", seconds: 0.1},
          {stage: "flush_and_close", seconds: 0.05},
          {stage: "cold_reopen", seconds: 0.05},
          {stage: "cold_validation_family_readback", seconds: 0.15},
          {stage: "cold_validation_reorg_undo_readback", seconds: 0.05},
          {stage: "ready_publication", seconds: 0.1}
        ],
        physical_store_bytes: 4096,
        wal_file_bytes: 0,
        cold_reopen_evidence_match: true,
        canonical_fence_match: true
      },
      benchmark_client_peak_rss: {
        bytes: 1048576,
        source: "proc_status_vmhwm"
      }
    }
  ' >"$directory/report.json"

  jq -n '
    {
      evidence_format_version: 1,
      measurement_kind: "container-resource-observation",
      component_id: "rocksdb-storage-lifecycle",
      trial_id: "trial-lifecycle-01",
      sample_interval_seconds: 1,
      started_at: "1970-01-01T00:00:00Z",
      started_at_unix_millis: 99000,
      completed_at: "1970-01-01T00:00:02Z",
      completed_at_unix_millis: 102000,
      child_exit_status: 0,
      peak_memory_bytes: 104857600,
      sampled_memory_current_peak_bytes: 100000000,
      sampled_storage_peak_bytes: 32768,
      sources: {
        cgroup_namespace: {
          support: "verified-private",
          kind: "proc-self-cgroup-v2",
          path: "/proc/self/cgroup"
        },
        memory_peak: {
          support: "exact",
          kind: "cgroup-v2-memory.peak",
          path: "/sys/fs/cgroup/memory.peak"
        },
        memory_current: {
          support: "exact",
          kind: "cgroup-v2-memory.current",
          path: "/sys/fs/cgroup/memory.current"
        },
        storage: {
          support: "sampled",
          kind: "du-allocated-kibibytes",
          path: "/var/lib/zinder"
        }
      },
      samples: [
        {observed_at_unix_millis: 99500, memory_current_bytes: 50000000, storage_bytes: 16384},
        {observed_at_unix_millis: 101500, memory_current_bytes: 100000000, storage_bytes: 32768}
      ]
    }
  ' >"$directory/resources.json"
}

validate_lifecycle_case() {
  local directory="$1"
  shift
  "$storage_lifecycle_validator" \
    "$directory/report.json" \
    "$directory/resources.json" \
    205 \
    "sha256:$(printf 'a%.0s' {1..64})" \
    "$(printf '0%.0s' {1..40})" \
    "trial-lifecycle-01" \
    "zcash-testnet" \
    10 \
    10737418240 \
    "local-docker-desktop" \
    "local-nvme" \
    "$@"
}

lifecycle_every_block="$scratch_directory/lifecycle-every-block"
write_lifecycle_evidence "$lifecycle_every_block" 2 "every-block" 206 "trusted-fresh" 0
validate_lifecycle_case "$lifecycle_every_block" >/dev/null \
  || fail "valid v1 every-block trusted-fresh lifecycle report was rejected without explicit args"
validate_lifecycle_case "$lifecycle_every_block" "every-block" >/dev/null \
  || fail "valid v1 every-block trusted-fresh lifecycle report was rejected with matching coverage arg"
validate_lifecycle_case "$lifecycle_every_block" "every-block" "trusted-fresh" >/dev/null \
  || fail "valid v1 every-block trusted-fresh lifecycle report was rejected with matching mode arg"
if validate_lifecycle_case "$lifecycle_every_block" "cadence-and-tip" >/dev/null 2>&1; then
  fail "every-block lifecycle report was accepted when cadence-and-tip was expected"
fi
if validate_lifecycle_case "$lifecycle_every_block" "every-block" "cold-certified" >/dev/null 2>&1; then
  fail "trusted-fresh lifecycle report was accepted when cold-certified was expected"
fi

lifecycle_sparse="$scratch_directory/lifecycle-sparse"
write_lifecycle_evidence "$lifecycle_sparse" 2 "cadence-and-tip" 4 "trusted-fresh" 0
validate_lifecycle_case "$lifecycle_sparse" >/dev/null \
  || fail "valid v1 cadence-and-tip trusted-fresh lifecycle report was rejected without explicit args"
validate_lifecycle_case "$lifecycle_sparse" "cadence-and-tip" >/dev/null \
  || fail "valid v1 cadence-and-tip trusted-fresh lifecycle report was rejected with matching coverage arg"
validate_lifecycle_case "$lifecycle_sparse" "cadence-and-tip" "trusted-fresh" >/dev/null \
  || fail "valid v1 cadence-and-tip trusted-fresh lifecycle report was rejected with matching mode arg"
if validate_lifecycle_case "$lifecycle_sparse" "every-block" >/dev/null 2>&1; then
  fail "cadence-and-tip lifecycle report was accepted when every-block was expected"
fi

lifecycle_cold_certified="$scratch_directory/lifecycle-cold-certified"
write_lifecycle_evidence "$lifecycle_cold_certified" 2 "every-block" 206 "cold-certified" 1.0
validate_lifecycle_case "$lifecycle_cold_certified" >/dev/null \
  || fail "valid v1 cold-certified lifecycle report was rejected without explicit args"
validate_lifecycle_case "$lifecycle_cold_certified" "every-block" >/dev/null \
  || fail "valid v1 cold-certified lifecycle report was rejected with matching coverage arg"
validate_lifecycle_case "$lifecycle_cold_certified" "every-block" "cold-certified" >/dev/null \
  || fail "valid v1 cold-certified lifecycle report was rejected with matching mode arg"
if validate_lifecycle_case "$lifecycle_cold_certified" "every-block" "trusted-fresh" >/dev/null 2>&1; then
  fail "cold-certified lifecycle report was accepted when trusted-fresh was expected"
fi

lifecycle_trusted_nonzero_cold="$scratch_directory/lifecycle-trusted-nonzero-cold"
write_lifecycle_evidence "$lifecycle_trusted_nonzero_cold" 2 "every-block" 206 "trusted-fresh" 1.0
if validate_lifecycle_case "$lifecycle_trusted_nonzero_cold" >/dev/null 2>&1; then
  fail "v1 trusted-fresh lifecycle report with nonzero canonical_cold_validation_seconds was accepted"
fi
if validate_lifecycle_case "$lifecycle_trusted_nonzero_cold" "every-block" "trusted-fresh" >/dev/null 2>&1; then
  fail "v1 trusted-fresh lifecycle report with nonzero canonical_cold_validation_seconds was accepted with explicit mode"
fi

lifecycle_invalid_mode="$scratch_directory/lifecycle-invalid-mode"
write_lifecycle_evidence "$lifecycle_invalid_mode" 2 "every-block" 206 "unknown-mode" 0
if validate_lifecycle_case "$lifecycle_invalid_mode" >/dev/null 2>&1; then
  fail "lifecycle report with invalid canonical_publication_mode was accepted"
fi

lifecycle_missing_mode="$scratch_directory/lifecycle-missing-mode"
write_lifecycle_evidence "$lifecycle_missing_mode" 2 "every-block" 206 "trusted-fresh" 0
mutate_report "$lifecycle_missing_mode/report.json" 'del(.resource_limits.canonical_publication_mode)'
if validate_lifecycle_case "$lifecycle_missing_mode" >/dev/null 2>&1; then
  fail "lifecycle report missing canonical_publication_mode was accepted"
fi

lifecycle_mismatched_count="$scratch_directory/lifecycle-mismatched-count"
write_lifecycle_evidence "$lifecycle_mismatched_count" 2 "every-block" 4 "trusted-fresh" 0
if validate_lifecycle_case "$lifecycle_mismatched_count" "every-block" >/dev/null 2>&1; then
  fail "every-block lifecycle report with sparse checkpoint count was accepted"
fi

lifecycle_missing_count="$scratch_directory/lifecycle-missing-count"
write_lifecycle_evidence "$lifecycle_missing_count" 2 "every-block" 206 "trusted-fresh" 0
mutate_report "$lifecycle_missing_count/report.json" 'del(.canonical_storage_ready.tree_state_checkpoint_count)'
if validate_lifecycle_case "$lifecycle_missing_count" >/dev/null 2>&1; then
  fail "lifecycle report omitting tree_state_checkpoint_count was accepted"
fi

expect_lifecycle_rejected() {
  local name="$1" mutation="$2"
  local directory="$scratch_directory/lifecycle-$name"
  write_lifecycle_evidence "$directory" 2 "every-block" 206 "trusted-fresh" 0
  mutate_report "$directory/report.json" "$mutation"
  if validate_lifecycle_case "$directory" >/dev/null 2>&1; then
    fail "lifecycle report $name was accepted"
  fi
}
expect_lifecycle_rejected wrong-canonical-store-schema '.contracts.canonical_store_schema_version = 2'
expect_lifecycle_rejected wrong-store-schema '.contracts.wallet_store_schema_version = 3'
expect_lifecycle_rejected wrong-commitment-scheme '.wallet_storage_ready.utxo_summary.commitment_scheme = "lthash16"'
expect_lifecycle_rejected wrong-projection-schema '.contracts.wallet_projection_schema_version = 3'
expect_lifecycle_rejected wrong-value-encoding '.contracts.wallet_value_encoding_version = 2'
expect_lifecycle_rejected wrong-replay-format '.canonical_storage_ready.replay_format_version += 1'
expect_lifecycle_rejected missing-block-hash-row-count 'del(.wallet_storage_ready.row_counts.block_hash_by_height_count)'
expect_lifecycle_rejected wrong-block-hash-row-count '.wallet_storage_ready.row_counts.block_hash_by_height_count = 204'
expect_lifecycle_rejected legacy-diagnostic-projection-engine '.storage_candidate.diagnostic_projection_engine = null'
expect_lifecycle_rejected missing-build-stages 'del(.wallet_storage_ready.build_stages)'
expect_lifecycle_rejected reordered-build-stages '.wallet_storage_ready.build_stages |= (.[0:1] + [.[2], .[1]] + .[3:])'
expect_lifecycle_rejected unknown-build-stage '.wallet_storage_ready.build_stages[0].stage = "unexpected_stage"'
expect_lifecycle_rejected excess-build-stages-total '.wallet_storage_ready.build_stages[0].seconds = 5.0'
expect_lifecycle_rejected legacy-wallet-wal-budget '.resource_limits.wallet_rocksdb.max_wal_bytes = 268435456'
expect_lifecycle_rejected legacy-canonical-cache-budget '.resource_limits.canonical_rocksdb.block_cache_bytes = 67108864'
expect_lifecycle_rejected legacy-sorter-temp-budget '.resource_limits.wallet_max_temporary_file_bytes_per_sorter = 68719476736 | .wallet_storage_ready.construction.outpoint_sort.max_temporary_file_bytes = 68719476736 | .wallet_storage_ready.construction.address_index_sort.max_temporary_file_bytes = 68719476736 | .wallet_storage_ready.construction.address_transaction_sort.max_temporary_file_bytes = 68719476736'
expect_lifecycle_rejected secondary-budget-address-transaction-ceiling '.resource_limits.wallet_max_address_transaction_sort_memory_bytes = 1073741824 | .wallet_storage_ready.construction.address_transaction_sort.max_accounted_sort_memory_bytes = 1073741824'
expect_lifecycle_rejected fixture-source-family '.source.family = "canonical-fixture" | .source.fixture_manifest_sha256 = ("3" * 64)'
expect_lifecycle_rejected missing-fixture-manifest-field 'del(.source.fixture_manifest_sha256)'
expect_lifecycle_rejected raw-blob-retention-all '.resource_limits.raw_blob_retention = "all"'
expect_lifecycle_rejected parallel-tree-hashing '.resource_limits.tree_hashing_workers = 4'
expect_lifecycle_rejected canonical-wal-exceeds-store '.canonical_storage_ready.wal_file_bytes = 20000'
expect_lifecycle_rejected missing-wallet-wal 'del(.wallet_storage_ready.wal_file_bytes)'
expect_lifecycle_rejected address-transaction-at-secondary-ceiling '.wallet_storage_ready.construction.address_transaction_sort.max_accounted_sort_memory_bytes = 1073741824'
expect_lifecycle_rejected missing-preparation-stages 'del(.canonical_preparation_stages)'
expect_lifecycle_rejected duplicate-preparation-stage '.canonical_preparation_stages += [.canonical_preparation_stages[0]]'
expect_lifecycle_rejected negative-preparation-seconds '.canonical_preparation_stages[0].seconds = -1'
for obsolete_version in 1 4 5 6; do
  expect_lifecycle_rejected "obsolete-version-$obsolete_version" ".report_format_version = $obsolete_version"
done
expect_lifecycle_rejected budget-without-budget-coverage '.resource_limits.tree_state_commitment_budget = 1000'
expect_lifecycle_rejected missing-commitment-budget 'del(.resource_limits.tree_state_commitment_budget)'

# A lifecycle built from a captured fixture names the fixture and its cache
# policy instead of a node, and --fixture-fed checks it without expected
# values or resource evidence.
fixture_fed_lifecycle_jq='
  .source |= (.family = "canonical-fixture" | .fixture_manifest_sha256 = ("3" * 64) | .network = "zcash-mainnet")
  | .provenance.run.fixture_cache_policy = "warm"
  | .provenance.runner.host_id = "host-a"'
lifecycle_fixture_fed="$scratch_directory/lifecycle-fixture-fed"
write_lifecycle_evidence "$lifecycle_fixture_fed" 2 "cadence-and-tip" 4 "trusted-fresh" 0
mutate_report "$lifecycle_fixture_fed/report.json" "$fixture_fed_lifecycle_jq"
"$storage_lifecycle_validator" --fixture-fed "$lifecycle_fixture_fed/report.json" >/dev/null ||
  fail "valid fixture-fed lifecycle report was rejected"
if validate_lifecycle_case "$lifecycle_fixture_fed" >/dev/null 2>&1; then
  fail "fixture-fed lifecycle report was accepted as the Testnet node contract"
fi
for fixture_fed_mutation in \
  '.source.family = "zebra-json-rpc"' \
  '.source.fixture_manifest_sha256 = null' \
  '.source.network = "zcash-other"' \
  '.source.source_tip_at_freeze.height = 206' \
  '.provenance.run.fixture_cache_policy = null' \
  '.provenance.software_revision = "abc"' \
  '.provenance.image_reference = "zinder-bench:latest"' \
  '.phase_durations.total_seconds = 1.0' \
  '.canonical_storage_ready.physical_store_bytes = 0' \
  '.wallet_storage_ready.phase_durations.total_seconds = 1.5' \
  '.resource_limits.raw_blob_retention = "transactions"' \
  '.resource_limits.raw_blob_retention = null'; do
  jq "$fixture_fed_mutation" "$lifecycle_fixture_fed/report.json" \
    >"$scratch_directory/lifecycle-fixture-fed-mutated.json"
  if "$storage_lifecycle_validator" --fixture-fed "$scratch_directory/lifecycle-fixture-fed-mutated.json" \
    >/dev/null 2>&1; then
    fail "fixture-fed lifecycle report was accepted after: $fixture_fed_mutation"
  fi
done
# A fixture-fed build may keep raw blocks to match a full-block PostgreSQL
# arm; the Testnet node contract keeps none (raw-blob-retention-all above).
lifecycle_fixture_fed_full_blocks="$scratch_directory/lifecycle-fixture-fed-full-blocks.json"
jq '.resource_limits.raw_blob_retention = "all"' "$lifecycle_fixture_fed/report.json" \
  >"$lifecycle_fixture_fed_full_blocks"
"$storage_lifecycle_validator" --fixture-fed "$lifecycle_fixture_fed_full_blocks" >/dev/null ||
  fail "valid full-block fixture-fed lifecycle report was rejected"

postgres_valid_report="$scratch_directory/postgres-valid.json"
cat >"$postgres_valid_report" <<'JSON'
{
  "contract_identity": "benchmark-report",
  "measurement_kind": "postgres-storage",
  "report_format_version": 6,
  "storage_candidate": {
    "id": "postgres-storage",
    "canonical_engine": "postgres",
    "canonical_model": "settled-segments-with-bounded-live-tail",
    "topology": "postgres"
  },
  "fixture": {
    "contract_identity": "canonical-fixture",
    "fixture_format_version": 1,
    "canonical_block_facts_digest_evidence": {
      "block_digest_version": 1,
      "sequence_digest_version": 1,
      "block_count": 10,
      "sequence_digest_sha256": "2222222222222222222222222222222222222222222222222222222222222222"
    },
    "from_height": 1,
    "to_height": 10,
    "block_count": 10,
    "tip_hash_hex": "1111111111111111111111111111111111111111111111111111111111111111"
  },
  "server_settings": {
    "fsync": true,
    "full_page_writes": true,
    "synchronous_commit": "on",
    "wal_level": "replica"
  },
  "provenance": {
    "run": {
      "fixture_cache_policy": "warm"
    },
    "runner": {
      "cpu_limit_cores": 14.0,
      "memory_limit_bytes": 25769803776
    }
  },
  "runtime_evidence": {
    "client_cpu_limit_cores": 7.5,
    "client_memory_limit_bytes": 16642998272,
    "database_cpu_limit_cores": 6.0,
    "database_memory_limit_bytes": 8589934592,
    "pooler_cpu_limit_cores": 0.5,
    "pooler_memory_limit_bytes": 536870912
  },
  "configuration": {
    "run_kind": "build",
    "schema_version": 4,
    "full_blocks": false,
    "build_recorded_at_unix_micros": 1700000000000000,
    "reader_mode": "pgbouncer-transaction",
    "max_segment_bytes": 268435456,
    "live_tail_max_blocks": 4,
    "concurrent_readers": 4,
    "mempool_churn_txs_per_block": 8,
    "min_commit_samples_per_phase": 2,
    "tip_phase_layout": "split",
    "bulk_block_count": 6,
    "tip_follow_block_count": 4,
    "total_block_count": 10
  },
  "validation": {
    "first_height": 1,
    "tip_height": 10,
    "tip_hash_hex": "1111111111111111111111111111111111111111111111111111111111111111",
    "persisted_sequence_digest_hex": "2222222222222222222222222222222222222222222222222222222222222222",
    "run_sequence_digest_hex": "2222222222222222222222222222222222222222222222222222222222222222",
    "fixture_sequence_digest_match": true,
    "fresh_reader_validated": true
  },
  "timings": {
    "wall_clock_seconds": 1.5,
    "prepare_seconds": 0.2,
    "tip_prepare_seconds": 0.05,
    "schema_create_seconds": 0.1,
    "wallet_projection_seconds": 0.1,
    "seal_seconds": 0.2,
    "bulk_copy_seconds": 0.3,
    "wallet_copy_seconds": 0.05,
    "finalize_seconds": 0.2,
    "wallet_finalize_seconds": 0.05,
    "durable_checkpoint_seconds": 0.02,
    "post_build_vacuum_seconds": 0.03,
    "completion_seconds": 0.01,
    "bulk_build_seconds": 1.1,
    "fresh_validation_seconds": 0.1,
    "range_streaming_seconds": 0.0
  },
  "tip_follow": {
    "uncontended_commit_latencies_ms": { "sample_count": 2, "max_ms": 8.0 },
    "contended_commit_latencies_ms": { "sample_count": 2, "max_ms": 12.0 },
    "mempool_admits": 32,
    "mempool_evictions": 16,
    "uncontended_first_height": 7,
    "uncontended_last_height": 8,
    "contended_first_height": 9,
    "contended_last_height": 10,
    "uncontended_slowest_commits": [
      { "height": 8, "total_ms": 8.0, "mempool_admission_ms": 1.0, "wallet_staging_ms": 0.5, "seal_preparation_ms": 0.5, "block_transaction_ms": 6.0, "seal_write_ms": 0.5, "sealed": true },
      { "height": 7, "total_ms": 6.0, "mempool_admission_ms": 1.0, "wallet_staging_ms": 0.5, "seal_preparation_ms": 0.0, "block_transaction_ms": 4.0, "seal_write_ms": 0.0, "sealed": false }
    ],
    "contended_slowest_commits": [
      { "height": 10, "total_ms": 12.0, "mempool_admission_ms": 1.0, "wallet_staging_ms": 0.5, "seal_preparation_ms": 0.0, "block_transaction_ms": 10.0, "seal_write_ms": 0.0, "sealed": false },
      { "height": 9, "total_ms": 9.0, "mempool_admission_ms": 1.0, "wallet_staging_ms": 0.5, "seal_preparation_ms": 0.0, "block_transaction_ms": 7.0, "seal_write_ms": 0.0, "sealed": false }
    ]
  },
  "reader_workload": {
    "ready_workers": 4,
    "overlapping_workers": 4,
    "completed_transactions": 20,
    "per_reader_blocks_per_second_mean": 42.0,
    "per_reader_bytes_per_second_mean": 16384.0
  },
  "footprint": {
    "canonical_storage_bytes": 80000,
    "wallet_storage_bytes": 20000,
    "total_storage_bytes": 100000,
    "recovery_wal_bytes": 4000,
    "total_storage_bytes_with_recovery_wal": 104000,
    "pg_wal_directory_bytes": 64000,
    "max_segment_byte_len": 4096,
    "live_tail_rows": 2,
    "relations": [
      {
        "table_name": "block_header",
        "row_count": 10,
        "heap_bytes": 8192,
        "toast_bytes": 0,
        "index_bytes": 16384,
        "total_relation_bytes": 50000,
        "is_wallet_table": false
      },
      {
        "table_name": "wallet_unspent_output",
        "row_count": 20,
        "heap_bytes": 8192,
        "toast_bytes": 0,
        "index_bytes": 8192,
        "total_relation_bytes": 20000,
        "is_wallet_table": true
      },
      {
        "table_name": "segment_blob_store",
        "row_count": 2,
        "heap_bytes": 0,
        "toast_bytes": 0,
        "index_bytes": 0,
        "total_relation_bytes": 30000,
        "is_wallet_table": false
      }
    ]
  },
  "range_streaming": null,
  "durable_checkpoint_performed": true,
  "attached_build": null,
  "pooler_settings": {
    "version": "PgBouncer 1.26.0",
    "pool_mode": "transaction",
    "default_pool_size": 32,
    "min_pool_size": 0,
    "reserve_pool_size": 0,
    "max_client_conn": 256,
    "max_db_connections": 0,
    "max_prepared_statements": 200,
    "server_reset_query": "DISCARD ALL"
  },
  "pooled_reader_clients": {
    "contended_phase": 4,
    "range_streaming": null
  },
  "baseline_reports": {
    "rocksdb_build_report_sha256": null,
    "rocksdb_streaming_report_sha256": null
  },
  "preparation": {
    "block_prepare_concurrency": 4,
    "tree_hashing_workers": 1,
    "commitment_tree_hashing": true,
    "stages": [
      { "stage": "block_parse", "seconds": 0.05, "samples": 10 },
      { "stage": "tree_hashing_append", "seconds": 0.02, "samples": 10 }
    ]
  },
  "build_comparison": {
    "canonical_seconds": 0.92,
    "wallet_seconds": 0.2,
    "publication_seconds": 0.04,
    "combined_seconds": 1.16,
    "excluded_postgres_fresh_validation_seconds": 0.1,
    "validated_combined_seconds": 1.26,
    "rocksdb_canonical_publication_mode": null,
    "rocksdb_canonical_seconds": null,
    "rocksdb_wallet_seconds": null,
    "rocksdb_combined_seconds": null,
    "rocksdb_validated_combined_seconds": null,
    "excluded_rocksdb_wallet_cold_validation_seconds": null,
    "canonical_ratio": null,
    "wallet_ratio": null,
    "combined_ratio": null,
    "validated_combined_ratio": null,
    "gate_statistic": "combined-canonical-plus-wallet-seconds",
    "validated_gate_statistic": "combined-seconds-with-validation",
    "wallet_comparison_provisional": true,
    "postgres_wallet_tables": ["wallet_unspent_output", "wallet_tx_spends", "wallet_address_tx_chunk", "wallet_live_address_tx", "wallet_live_spent_output"],
    "rocksdb_wallet_families_absent_in_postgres": ["transparent_address_balance"],
    "preparation": {
      "required_stages": [
        "block_parse",
        "transaction_facts",
        "compact_artifacts",
        "block_replay",
        "commitment_extract",
        "position",
        "tree_hashing_append",
        "tree_hashing_checkpoint"
      ],
      "missing_in_postgres": [],
      "missing_in_rocksdb": [],
      "rocksdb_block_prepare_concurrency": null,
      "rocksdb_tree_hashing_workers": null,
      "rocksdb_stages": [],
      "postgres_client_cpu_limit_cores": 7.5,
      "postgres_client_memory_limit_bytes": 16642998272,
      "postgres_arm_cpu_limit_cores": 13.5,
      "postgres_arm_memory_limit_bytes": 25232932864,
      "rocksdb_cpu_limit_cores": null,
      "rocksdb_memory_limit_bytes": null,
      "matched": null
    }
  },
  "size_comparison": {
    "canonical_bytes": 80000,
    "wallet_bytes": 20000,
    "total_bytes_without_wal": 100000,
    "recovery_wal_bytes": 4000,
    "total_bytes_with_recovery_wal": 104000,
    "pg_wal_directory_bytes": 64000,
    "total_bytes_with_pg_wal_directory": 164000,
    "rocksdb_canonical_bytes": null,
    "rocksdb_wallet_bytes": null,
    "rocksdb_wal_bytes": null,
    "rocksdb_total_bytes_without_wal": null,
    "rocksdb_total_bytes_with_wal": null,
    "canonical_ratio": null,
    "wallet_ratio": null,
    "combined_ratio_without_wal": null,
    "combined_ratio_with_wal": null,
    "combined_ratio_with_pg_wal_directory": null,
    "gate_statistic": "combined-relations-plus-recovery-wal-bytes",
    "pg_wal_directory_gate_statistic": "combined-relations-plus-pg-wal-directory-bytes",
    "wallet_comparison_provisional": true
  },
  "streaming_comparison": {
    "postgres_cache_treatment": "warm-after-full-read",
    "rocksdb_cache_treatment": null,
    "postgres_page_cache_eviction": "not-requested",
    "rocksdb_page_cache_eviction": null,
    "postgres_writer_state_released": true,
    "postgres_client_cpu_limit_cores": 7.5,
    "postgres_client_memory_limit_bytes": 16642998272,
    "postgres_arm_cpu_limit_cores": 13.5,
    "postgres_arm_memory_limit_bytes": 25232932864,
    "rocksdb_cpu_limit_cores": null,
    "rocksdb_memory_limit_bytes": null,
    "matched": null
  },
  "adr0004_gate_evaluation": {
    "tip_commit_gate_statistic": "max-ms-of-uncontended-and-contended-phases",
    "tip_commit_p99_distinct_from_max": false,
    "build_gate_statistic": "combined-canonical-plus-wallet-seconds",
    "validated_build_gate_statistic": "combined-seconds-with-validation",
    "storage_gate_statistic": "combined-relations-plus-recovery-wal-bytes",
    "pg_wal_directory_storage_gate_statistic": "combined-relations-plus-pg-wal-directory-bytes",
    "build_time_ratio_vs_rocksdb": null,
    "build_time_gate_passed": null,
    "build_time_with_validation_ratio_vs_rocksdb": null,
    "build_time_with_validation_gate_passed": null,
    "build_time_gate_provisional": true,
    "storage_size_ratio_vs_rocksdb": null,
    "storage_size_gate_passed": null,
    "storage_size_with_pg_wal_directory_ratio_vs_rocksdb": null,
    "storage_size_with_pg_wal_directory_gate_passed": null,
    "storage_size_gate_provisional": true,
    "tip_commit_latency_under_2s": true,
    "uncontended_tip_commit_under_2s": true,
    "contended_tip_commit_under_2s": true,
    "max_segment_bytes_respected": true,
    "live_tail_bounded": true,
    "concurrent_readers_zero_errors": true,
    "streaming_gate_statistic": "per-reader-mean-blocks-per-second",
    "streaming_output_digest_matches_rocksdb": null,
    "streaming_throughput_ratio_vs_rocksdb": null,
    "streaming_throughput_gate_passed": null
  }
}
JSON

"$validator" --report "$postgres_valid_report" >/dev/null ||
  fail "valid postgres-storage report was rejected"

expect_postgres_rejected() {
  local name="$1" mutation="$2"
  local mutated="$scratch_directory/postgres-$name.json"
  jq "$mutation" "$postgres_valid_report" >"$mutated"
  if "$validator" --report "$mutated" >/dev/null 2>&1; then
    fail "postgres report $name was accepted"
  fi
}

expect_postgres_rejected corrupt-digest '.validation.fixture_sequence_digest_match = false'
expect_postgres_rejected altered-persisted-digest '.validation.persisted_sequence_digest_hex = "9999999999999999999999999999999999999999999999999999999999999999"'
expect_postgres_rejected missing-persisted-digest 'del(.validation.persisted_sequence_digest_hex)'
expect_postgres_rejected missing-fixture-digest 'del(.fixture.canonical_block_facts_digest_evidence.sequence_digest_sha256)'
expect_postgres_rejected unsupported-v0-block-digest '.fixture.canonical_block_facts_digest_evidence.block_digest_version = 0'
expect_postgres_rejected unsupported-v2-block-digest '.fixture.canonical_block_facts_digest_evidence.block_digest_version = 2'
expect_postgres_rejected unsupported-v3-block-digest '.fixture.canonical_block_facts_digest_evidence.block_digest_version = 3'
expect_postgres_rejected missing-block-digest-version 'del(.fixture.canonical_block_facts_digest_evidence.block_digest_version)'
expect_postgres_rejected unsupported-sequence-digest-version '.fixture.canonical_block_facts_digest_evidence.sequence_digest_version = 2'
expect_postgres_rejected mismatched-digest-block-count '.fixture.canonical_block_facts_digest_evidence.block_count = 9'
expect_postgres_rejected malformed-digest '.validation.persisted_sequence_digest_hex = "abcd" | .fixture.canonical_block_facts_digest_evidence.sequence_digest_sha256 = "abcd"'
expect_postgres_rejected uppercase-digest '.validation.persisted_sequence_digest_hex = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA" | .fixture.canonical_block_facts_digest_evidence.sequence_digest_sha256 = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"'
expect_postgres_rejected bulk-build-seconds-mismatch '.timings.bulk_build_seconds = 5.0'
expect_postgres_rejected build-ratio-with-tip-follow '.adr0004_gate_evaluation.build_time_ratio_vs_rocksdb = 1.5'
expect_postgres_rejected unready-reader-workers '.reader_workload.ready_workers = 3'
expect_postgres_rejected non-overlapping-reader-workers '.reader_workload.overlapping_workers = 3'
expect_postgres_rejected non-durable-fsync '.server_settings.fsync = false'
expect_postgres_rejected oversized-segment '.footprint.max_segment_byte_len = 268435457'
expect_postgres_rejected unbounded-live-tail '.footprint.live_tail_rows = 5'
expect_postgres_rejected wrong-report-version '.report_format_version = 1'
expect_postgres_rejected zero-reader-throughput '.reader_workload.per_reader_blocks_per_second_mean = 0'
expect_postgres_rejected storage-mismatch '.footprint.total_storage_bytes = 999'
expect_postgres_rejected zero-tip-samples-claiming-pass '.tip_follow.contended_commit_latencies_ms.sample_count = 0'
expect_postgres_rejected over-threshold-contended-latency '.tip_follow.contended_commit_latencies_ms.max_ms = 2500.0'
expect_postgres_rejected threshold-boundary-uncontended-latency '.tip_follow.uncontended_commit_latencies_ms.max_ms = 2000.0'
expect_postgres_rejected missing-pooler-cpu-budget '.runtime_evidence.pooler_cpu_limit_cores = null'
expect_postgres_rejected pooler-memory-budget-mismatch '.runtime_evidence.pooler_memory_limit_bytes = 1073741824'
expect_postgres_rejected missing-wallet-projection-timing 'del(.timings.wallet_projection_seconds)'
expect_postgres_rejected streaming-time-without-measurement '.timings.range_streaming_seconds = 1.0'
expect_postgres_rejected streaming-gate-without-measurement '.adr0004_gate_evaluation.streaming_throughput_ratio_vs_rocksdb = 0.8 | .adr0004_gate_evaluation.streaming_throughput_gate_passed = true'
expect_postgres_rejected wrong-schema-version '.configuration.schema_version = 3'
expect_postgres_rejected missing-full-blocks 'del(.configuration.full_blocks)'
expect_postgres_rejected wallet-copy-exceeds-bulk-copy '.timings.wallet_copy_seconds = 0.4'
expect_postgres_rejected recovery-wal-total-mismatch '.footprint.total_storage_bytes_with_recovery_wal = 100000'
expect_postgres_rejected recovery-wal-total-without-wal '.footprint.recovery_wal_bytes = null'
expect_postgres_rejected pg-wal-directory-disagrees '.size_comparison.pg_wal_directory_bytes = 1'
expect_postgres_rejected build-parts-disagree '.build_comparison.canonical_seconds = 2.0'
expect_postgres_rejected combined-includes-validation '.build_comparison.combined_seconds = 1.22 | .build_comparison.canonical_seconds = 1.02'
expect_postgres_rejected excluded-validation-disagrees '.build_comparison.excluded_postgres_fresh_validation_seconds = 0'
expect_postgres_rejected publication-disagrees '.build_comparison.publication_seconds = 0.03'
expect_postgres_rejected publication-left-out '.build_comparison.publication_seconds = 0 | .build_comparison.combined_seconds = 1.12 | .build_comparison.validated_combined_seconds = 1.22'
expect_postgres_rejected validated-boundary-without-validation '.build_comparison.validated_combined_seconds = 1.16'
expect_postgres_rejected missing-completion-timing 'del(.timings.completion_seconds)'
expect_postgres_rejected pg-wal-directory-total-disagrees '.size_comparison.total_bytes_with_pg_wal_directory = 104000'
expect_postgres_rejected missing-vacuum-timing 'del(.timings.post_build_vacuum_seconds)'
expect_postgres_rejected preparation-arm-disagrees '.build_comparison.preparation.postgres_arm_cpu_limit_cores = 7.5'
expect_postgres_rejected streaming-arm-disagrees '.streaming_comparison.postgres_arm_memory_limit_bytes = 16642998272'
expect_postgres_rejected rocksdb-seconds-without-exclusion '.build_comparison.rocksdb_combined_seconds = 1.0'
expect_postgres_rejected size-ratio-with-tip-follow '.adr0004_gate_evaluation.storage_size_ratio_vs_rocksdb = 1.2 | .size_comparison.combined_ratio_with_wal = 1.2 | .adr0004_gate_evaluation.storage_size_gate_passed = true'
expect_postgres_rejected provisional-flag-dropped '.adr0004_gate_evaluation.build_time_gate_provisional = false'
expect_postgres_rejected provisional-gates-claiming-pass '.adr0004_gate_evaluation.all_baseline_gates_passed = true'
expect_postgres_rejected missing-build-identity 'del(.configuration.build_recorded_at_unix_micros)'
expect_postgres_rejected preparation-client-disagrees '.build_comparison.preparation.postgres_client_cpu_limit_cores = 1.5'
expect_postgres_rejected streaming-client-disagrees '.streaming_comparison.postgres_client_memory_limit_bytes = 1'
expect_postgres_rejected wallet-not-provisional '.build_comparison.wallet_comparison_provisional = false'
expect_postgres_rejected size-without-wal-mismatch '.size_comparison.total_bytes_without_wal = 99000'
expect_postgres_rejected size-gate-statistic '.size_comparison.gate_statistic = "relations-only"'
expect_postgres_rejected trimmed-required-stages '.build_comparison.preparation.required_stages |= .[0:4]'
expect_postgres_rejected missing-build-comparison 'del(.build_comparison)'
expect_postgres_rejected unknown-run-kind '.configuration.run_kind = "resume"'
expect_postgres_rejected build-with-attached-build '.attached_build = {build_fixture_manifest_sha256: ("3" * 64), build_first_height: 1, build_tip_height: 0, build_tip_hash_hex: ("4" * 64), build_sequence_digest_sha256: ("5" * 64), build_block_count: 1, writer_epoch: 2, attach_seconds: 1.0}'
expect_postgres_rejected build-run-digest-differs '.validation.run_sequence_digest_hex = ("9" * 64)'
expect_postgres_rejected session-pooling '.pooler_settings.pool_mode = "session"'
expect_postgres_rejected direct-readers-with-pooler '.configuration.reader_mode = "direct" | .runtime_evidence.pooler_cpu_limit_cores = null | .runtime_evidence.pooler_memory_limit_bytes = null | .runtime_evidence.client_cpu_limit_cores = 2.0 | .runtime_evidence.client_memory_limit_bytes = 8589934592'
expect_postgres_rejected p99-flag-without-samples '.adr0004_gate_evaluation.tip_commit_p99_distinct_from_max = true'
expect_postgres_rejected wrong-commit-statistic '.adr0004_gate_evaluation.tip_commit_gate_statistic = "p99-ms"'
expect_postgres_rejected slowest-commit-below-phase-max '.tip_follow.contended_slowest_commits[0].total_ms = 11.0 | .tip_follow.contended_slowest_commits[0].block_transaction_ms = 9.0'
expect_postgres_rejected slowest-commits-truncated '.tip_follow.uncontended_slowest_commits |= .[0:1]'
expect_postgres_rejected slowest-commits-unordered '.tip_follow.contended_slowest_commits |= reverse'
expect_postgres_rejected commit-operations-exceed-total '.tip_follow.uncontended_slowest_commits[0].block_transaction_ms = 8.0'
expect_postgres_rejected seal-write-without-seal '.tip_follow.uncontended_slowest_commits[1].seal_write_ms = 0.1'
expect_postgres_rejected zero-churn-claiming-pass '.configuration.mempool_churn_txs_per_block = 0 | .tip_follow.mempool_admits = 0'
expect_postgres_rejected churn-without-admissions '.tip_follow.mempool_admits = 0'
expect_postgres_rejected too-few-samples-claiming-pass '.configuration.min_commit_samples_per_phase = 3'
expect_postgres_rejected missing-sample-requirement 'del(.configuration.min_commit_samples_per_phase)'
expect_postgres_rejected missing-footprint-relations 'del(.footprint.relations)'
expect_postgres_rejected missing-segment-blob-store-relation '.footprint.relations |= map(select(.table_name != "segment_blob_store")) | .footprint.canonical_storage_bytes = 50000 | .footprint.total_storage_bytes = 70000 | .footprint.total_storage_bytes_with_recovery_wal = 74000 | .size_comparison.total_bytes_without_wal = 70000 | .size_comparison.total_bytes_with_recovery_wal = 74000 | .size_comparison.total_bytes_with_pg_wal_directory = 134000'
expect_postgres_rejected duplicate-segment-blob-store-relation '.footprint.relations += [{ table_name: "segment_blob_store", row_count: 1, heap_bytes: 0, toast_bytes: 0, index_bytes: 0, total_relation_bytes: 0, is_wallet_table: false }]'
expect_postgres_rejected zero-byte-segment-blob-store-with-sealed-segments '(.footprint.relations[] | select(.table_name == "segment_blob_store")).total_relation_bytes = 0 | .footprint.canonical_storage_bytes = 50000 | .footprint.total_storage_bytes = 70000 | .footprint.total_storage_bytes_with_recovery_wal = 74000 | .size_comparison.total_bytes_without_wal = 70000 | .size_comparison.total_bytes_with_recovery_wal = 74000 | .size_comparison.total_bytes_with_pg_wal_directory = 134000'
expect_postgres_rejected zero-object-segment-blob-store-with-sealed-segments '(.footprint.relations[] | select(.table_name == "segment_blob_store")).row_count = 0'
expect_postgres_rejected segment-blob-store-smaller-than-max-segment '(.footprint.relations[] | select(.table_name == "segment_blob_store")).total_relation_bytes = 4095 | .footprint.canonical_storage_bytes = 54095 | .footprint.total_storage_bytes = 74095 | .footprint.total_storage_bytes_with_recovery_wal = 78095 | .size_comparison.total_bytes_without_wal = 74095 | .size_comparison.total_bytes_with_recovery_wal = 78095 | .size_comparison.total_bytes_with_pg_wal_directory = 138095'
expect_postgres_rejected canonical-relations-sum-mismatch '.footprint.relations[2].total_relation_bytes = 29999'
expect_postgres_rejected wallet-relations-sum-mismatch '.footprint.relations[1].total_relation_bytes = 19999'
expect_postgres_rejected phase-verdict-dropped '.adr0004_gate_evaluation.contended_tip_commit_under_2s = null'
expect_postgres_rejected overall-verdict-disagrees '.adr0004_gate_evaluation.tip_commit_latency_under_2s = null'
expect_postgres_rejected uncontended-miss-hidden '.tip_follow.uncontended_commit_latencies_ms.max_ms = 2500.0 | .tip_follow.uncontended_slowest_commits[0] |= (.total_ms = 2500.0 | .block_transaction_ms = 2490.0)'
expect_postgres_rejected pooled-without-client-observation '.pooled_reader_clients = null'
expect_postgres_rejected pooled-with-missing-reader-clients '.pooled_reader_clients.contended_phase = 3'
expect_postgres_rejected malformed-baseline-digest '.baseline_reports.rocksdb_build_report_sha256 = "abc"'

# A phase with at least five commits lists its five slowest, slowest first.
timed_commits_jq='
  def timed_commit($height; $total):
    {height: $height, total_ms: $total, mempool_admission_ms: 1.0, wallet_staging_ms: 0.5,
     seal_preparation_ms: 0.0, block_transaction_ms: ($total - 2.0), seal_write_ms: 0.0, sealed: false};
  def slowest_of($first_height; $max): [range(5) as $i | timed_commit($first_height + $i; $max - $i)];'
postgres_attach_report="$scratch_directory/postgres-attach.json"
jq "$timed_commits_jq"'
  .configuration.run_kind = "attach"
  | .configuration.bulk_block_count = 0
  | .configuration.tip_follow_block_count = 200
  | .configuration.total_block_count = 200
  | .fixture.from_height = 11
  | .fixture.to_height = 210
  | .fixture.block_count = 200
  | .fixture.canonical_block_facts_digest_evidence.block_count = 200
  | .fixture.tip_hash_hex = ("7" * 64)
  | .validation.first_height = 1
  | .validation.tip_height = 210
  | .validation.tip_hash_hex = ("7" * 64)
  | .validation.persisted_sequence_digest_hex = ("6" * 64)
  | .attached_build = {
      build_fixture_manifest_sha256: ("3" * 64),
      build_first_height: 1,
      build_tip_height: 10,
      build_tip_hash_hex: ("1" * 64),
      build_sequence_digest_sha256: ("8" * 64),
      build_block_count: 10,
      writer_epoch: 3,
      attach_seconds: 2.5,
      vacuum_wait_seconds: 0.1,
      uncontended_copy_attach_seconds: null,
      checkpoint_between_copies_seconds: null
    }
  | .timings |= (.prepare_seconds = 0 | .schema_create_seconds = 0 | .wallet_projection_seconds = 0
      | .seal_seconds = 0 | .bulk_copy_seconds = 0 | .wallet_copy_seconds = 0 | .finalize_seconds = 0
      | .wallet_finalize_seconds = 0 | .durable_checkpoint_seconds = 0 | .post_build_vacuum_seconds = 0
      | .completion_seconds = 0 | .bulk_build_seconds = 0)
  | .build_comparison.canonical_seconds = 0
  | .build_comparison.wallet_seconds = 0
  | .build_comparison.publication_seconds = 0
  | .build_comparison.combined_seconds = 0
  | .build_comparison.validated_combined_seconds = 0.1
  | .configuration.concurrent_readers = 4
  | .tip_follow.uncontended_commit_latencies_ms.sample_count = 100
  | .tip_follow.contended_commit_latencies_ms.sample_count = 100
  | .tip_follow |= (.uncontended_first_height = 11 | .uncontended_last_height = 110
      | .contended_first_height = 111 | .contended_last_height = 210)
  | .tip_follow.mempool_admits = 1600
  | .tip_follow.uncontended_slowest_commits = slowest_of(11; 8.0)
  | .tip_follow.contended_slowest_commits = slowest_of(111; 12.0)
  | .adr0004_gate_evaluation.tip_commit_p99_distinct_from_max = true
' "$postgres_valid_report" >"$postgres_attach_report"
"$validator" --report "$postgres_attach_report" >/dev/null ||
  fail "valid postgres-storage attach report was rejected"

expect_attach_rejected() {
  local name="$1" mutation="$2"
  local mutated="$scratch_directory/postgres-attach-$name.json"
  jq "$mutation" "$postgres_attach_report" >"$mutated"
  if "$validator" --report "$mutated" >/dev/null 2>&1; then
    fail "postgres attach report $name was accepted"
  fi
}

postgres_replayed_report="$scratch_directory/postgres-replayed.json"
jq '
  .configuration.tip_phase_layout = "replayed-on-copies"
  | .configuration.tip_follow_block_count = 200
  | .tip_follow |= (.uncontended_first_height = 11 | .uncontended_last_height = 210
      | .contended_first_height = 11 | .contended_last_height = 210
      | .uncontended_commit_latencies_ms.sample_count = 200
      | .contended_commit_latencies_ms.sample_count = 200
      | .mempool_admits = 3200)
  | .attached_build.uncontended_copy_attach_seconds = 2.0
  | .attached_build.checkpoint_between_copies_seconds = 0.5
' "$postgres_attach_report" >"$postgres_replayed_report"
"$validator" --report "$postgres_replayed_report" >/dev/null ||
  fail "valid postgres-storage replayed attach report was rejected"
for replayed_mutation in \
  '.attached_build.uncontended_copy_attach_seconds = null' \
  '.attached_build.checkpoint_between_copies_seconds = null' \
  'del(.attached_build.checkpoint_between_copies_seconds)' \
  '.attached_build.checkpoint_between_copies_seconds = -1' \
  '.tip_follow.contended_first_height = 12 | .tip_follow.contended_commit_latencies_ms.sample_count = 199' \
  '.configuration.tip_phase_layout = "split"'; do
  jq "$replayed_mutation" "$postgres_replayed_report" >"$scratch_directory/postgres-replayed-mutated.json"
  if "$validator" --report "$scratch_directory/postgres-replayed-mutated.json" >/dev/null 2>&1; then
    fail "postgres replayed report was accepted after: $replayed_mutation"
  fi
done

expect_attach_rejected split-phases-overlap '.tip_follow.contended_first_height = 110 | .tip_follow.contended_commit_latencies_ms.sample_count = 101'
expect_attach_rejected split-phase-gap '.tip_follow.contended_first_height = 112 | .tip_follow.contended_commit_latencies_ms.sample_count = 99'
expect_attach_rejected phase-heights-disagree-with-samples '.tip_follow.uncontended_last_height = 109'
expect_attach_rejected split-with-uncontended-copy '.attached_build.uncontended_copy_attach_seconds = 1.0'
expect_attach_rejected split-with-copies-checkpoint '.attached_build.checkpoint_between_copies_seconds = 0.5'
expect_attach_rejected unknown-phase-layout '.configuration.tip_phase_layout = "interleaved"'
expect_attach_rejected tip-fixture-gap '.fixture.from_height = 12 | .fixture.block_count = 199 | .fixture.canonical_block_facts_digest_evidence.block_count = 199 | .configuration.tip_follow_block_count = 199 | .configuration.total_block_count = 199'
expect_attach_rejected rebuilt-prefix '.configuration.bulk_block_count = 1 | .configuration.tip_follow_block_count = 199'
expect_attach_rejected validation-from-tip-fixture '.validation.first_height = 11'
expect_attach_rejected attach-with-build-baseline '.baseline_reports.rocksdb_build_report_sha256 = ("a" * 64)'
expect_attach_rejected missing-attached-build '.attached_build = null'
expect_attach_rejected tip-digest-differs '.validation.run_sequence_digest_hex = ("9" * 64)'
expect_attach_rejected attach-that-vacuumed '.timings.post_build_vacuum_seconds = 0.5 | .build_comparison.publication_seconds = 0.5 | .build_comparison.combined_seconds = 0.5 | .build_comparison.validated_combined_seconds = 0.6'
expect_attach_rejected vacuum-wait-exceeds-attach '.attached_build.vacuum_wait_seconds = 3.0'
expect_attach_rejected missing-vacuum-wait 'del(.attached_build.vacuum_wait_seconds)'
expect_attach_rejected attach-with-build-gate '.adr0004_gate_evaluation.storage_size_ratio_vs_rocksdb = 1.2 | .size_comparison.combined_ratio_with_wal = 1.2 | .adr0004_gate_evaluation.storage_size_gate_passed = true'

postgres_bulk_report="$scratch_directory/postgres-bulk.json"
jq '
  .configuration.bulk_block_count = 10
  | .configuration.tip_follow_block_count = 0
  | .configuration.reader_mode = "direct"
  | .configuration.concurrent_readers = 0
  | .reader_workload |= (.ready_workers = 0 | .overlapping_workers = 0 | .completed_transactions = 0)
  | .pooler_settings = null
  | .runtime_evidence |= (.pooler_cpu_limit_cores = null | .pooler_memory_limit_bytes = null)
  | .provenance.runner |= (.cpu_limit_cores = 13.5 | .memory_limit_bytes = 25232932864)
  | .timings.tip_prepare_seconds = 0
  | .tip_follow.uncontended_commit_latencies_ms |= (.sample_count = 0 | .max_ms = 0)
  | .tip_follow.contended_commit_latencies_ms |= (.sample_count = 0 | .max_ms = 0)
  | .tip_follow.uncontended_slowest_commits = []
  | .tip_follow.contended_slowest_commits = []
  | .tip_follow.mempool_admits = 0
  | .tip_follow |= (.uncontended_first_height = null | .uncontended_last_height = null
      | .contended_first_height = null | .contended_last_height = null)
  | .pooled_reader_clients = null
  | .adr0004_gate_evaluation |= (.tip_commit_latency_under_2s = null
      | .uncontended_tip_commit_under_2s = null | .contended_tip_commit_under_2s = null)
  | .build_comparison.rocksdb_canonical_seconds = 0.5
  | .build_comparison.rocksdb_wallet_seconds = 0.3
  | .build_comparison.rocksdb_combined_seconds = 1.0
  | .build_comparison.rocksdb_validated_combined_seconds = 1.2
  | .build_comparison.excluded_rocksdb_wallet_cold_validation_seconds = 0.2
  | .build_comparison.canonical_ratio = 1.84
  | .build_comparison.wallet_ratio = (0.2 / 0.3)
  | .build_comparison.combined_ratio = 1.16
  | .build_comparison.validated_combined_ratio = (1.26 / 1.2)
  | .build_comparison.rocksdb_canonical_publication_mode = "trusted-fresh"
  | .build_comparison.preparation.rocksdb_block_prepare_concurrency = 4
  | .build_comparison.preparation.rocksdb_tree_hashing_workers = 1
  | .build_comparison.preparation.rocksdb_cpu_limit_cores = 13.5
  | .build_comparison.preparation.rocksdb_memory_limit_bytes = 25232932864
  | .build_comparison.preparation.matched = true
  | .size_comparison.rocksdb_canonical_bytes = 60000
  | .size_comparison.rocksdb_wallet_bytes = 25000
  | .size_comparison.rocksdb_wal_bytes = 5000
  | .size_comparison.rocksdb_total_bytes_without_wal = 85000
  | .size_comparison.rocksdb_total_bytes_with_wal = 90000
  | .size_comparison.canonical_ratio = (80000 / 60000)
  | .size_comparison.wallet_ratio = (20000 / 25000)
  | .size_comparison.combined_ratio_without_wal = (100000 / 85000)
  | .size_comparison.combined_ratio_with_wal = (104000 / 90000)
  | .size_comparison.combined_ratio_with_pg_wal_directory = (164000 / 90000)
  | .adr0004_gate_evaluation.build_time_ratio_vs_rocksdb = 1.16
  | .adr0004_gate_evaluation.build_time_gate_passed = true
  | .adr0004_gate_evaluation.build_time_with_validation_ratio_vs_rocksdb = (1.26 / 1.2)
  | .adr0004_gate_evaluation.build_time_with_validation_gate_passed = true
  | .adr0004_gate_evaluation.storage_size_ratio_vs_rocksdb = (104000 / 90000)
  | .adr0004_gate_evaluation.storage_size_gate_passed = true
  | .adr0004_gate_evaluation.storage_size_with_pg_wal_directory_ratio_vs_rocksdb = (164000 / 90000)
  | .adr0004_gate_evaluation.storage_size_with_pg_wal_directory_gate_passed = true
' "$postgres_valid_report" >"$postgres_bulk_report"
"$validator" --report "$postgres_bulk_report" >/dev/null ||
  fail "valid postgres-storage bulk report with baseline gates was rejected"

expect_bulk_rejected() {
  local name="$1" mutation="$2"
  local mutated="$scratch_directory/postgres-bulk-$name.json"
  jq "$mutation" "$postgres_bulk_report" >"$mutated"
  if "$validator" --report "$mutated" >/dev/null 2>&1; then
    fail "postgres bulk report $name was accepted"
  fi
}

expect_bulk_rejected direct-with-client-observation '.pooled_reader_clients = {contended_phase: null, range_streaming: null}'
expect_bulk_rejected build-ratio-unmatched-preparation '.build_comparison.preparation.matched = false'
expect_bulk_rejected build-ratio-with-missing-stage '.build_comparison.preparation.missing_in_postgres = ["tree_hashing_append"]'
expect_bulk_rejected build-ratio-not-combined '.adr0004_gate_evaluation.build_time_ratio_vs_rocksdb = 1.02'
expect_bulk_rejected build-gate-inconsistent '.adr0004_gate_evaluation.build_time_gate_passed = false'
expect_bulk_rejected build-gate-at-threshold '.adr0004_gate_evaluation.build_time_ratio_vs_rocksdb = 4.0 | .build_comparison.combined_ratio = 4.0 | .build_comparison.rocksdb_combined_seconds = 0.29'
expect_bulk_rejected validated-build-gate-at-threshold '.adr0004_gate_evaluation.build_time_with_validation_ratio_vs_rocksdb = 4.0 | .build_comparison.validated_combined_ratio = 4.0 | .build_comparison.rocksdb_validated_combined_seconds = 0.315'
expect_bulk_rejected validated-ratio-not-validated-boundary '.adr0004_gate_evaluation.build_time_with_validation_ratio_vs_rocksdb = 1.16'
expect_bulk_rejected validated-rocksdb-without-cold-validation '.build_comparison.rocksdb_validated_combined_seconds = 1.0 | .build_comparison.validated_combined_ratio = 1.26'
expect_bulk_rejected pg-wal-directory-gate-inconsistent '.adr0004_gate_evaluation.storage_size_with_pg_wal_directory_gate_passed = false'
expect_bulk_rejected pg-wal-directory-ratio-not-reported '.adr0004_gate_evaluation.storage_size_with_pg_wal_directory_ratio_vs_rocksdb = (104000 / 90000)'
expect_bulk_rejected build-gate-over-threshold '.adr0004_gate_evaluation.build_time_ratio_vs_rocksdb = 4.5 | .build_comparison.combined_ratio = 4.5'
expect_bulk_rejected size-ratio-without-wal '.footprint.recovery_wal_bytes = null | .footprint.total_storage_bytes_with_recovery_wal = null | .size_comparison.recovery_wal_bytes = null | .size_comparison.total_bytes_with_recovery_wal = null'
expect_bulk_rejected gates-without-durable-checkpoint '.durable_checkpoint_performed = false'
expect_bulk_rejected build-ratio-against-cold-certified-baseline '.build_comparison.rocksdb_canonical_publication_mode = "cold-certified"'
expect_bulk_rejected matched-with-other-rocksdb-envelope '.build_comparison.preparation.rocksdb_cpu_limit_cores = 4.0'
expect_bulk_rejected matched-with-client-sized-rocksdb '.build_comparison.preparation.rocksdb_cpu_limit_cores = 7.5 | .build_comparison.preparation.rocksdb_memory_limit_bytes = 16642998272'
expect_bulk_rejected build-ratio-of-other-rocksdb-seconds '.build_comparison.rocksdb_combined_seconds = 2.0'
expect_bulk_rejected canonical-ratio-of-other-rocksdb-seconds '.build_comparison.canonical_ratio = 1.0'
expect_bulk_rejected rocksdb-seconds-without-exclusion '.build_comparison.excluded_rocksdb_wallet_cold_validation_seconds = null'
expect_bulk_rejected size-ratio-without-wal-statistic '.adr0004_gate_evaluation.storage_size_ratio_vs_rocksdb = (100000 / 85000)'
expect_bulk_rejected size-gate-inconsistent '.adr0004_gate_evaluation.storage_size_gate_passed = false'
expect_bulk_rejected size-gate-at-threshold '.adr0004_gate_evaluation.storage_size_ratio_vs_rocksdb = 2.0 | .size_comparison.combined_ratio_with_wal = 2.0'

postgres_streaming_report="$scratch_directory/postgres-streaming.json"
jq '
  .timings.range_streaming_seconds = 0.4
  | .pooled_reader_clients.range_streaming = 4
  | .range_streaming = {
      start_height: 2,
      end_height: 10,
      block_count: 9,
      reader_count: 4,
      chunk_blocks: 4,
      wall_clock_seconds: 0.3,
      per_reader_blocks_per_second_mean: 30.0,
      per_reader_blocks_per_second_min: 30.0,
      per_reader_bytes_per_second_mean: 3000.0,
      aggregate_blocks_per_second: 120.0,
      aggregate_bytes_per_second: 12000.0,
      output: {
        block_count: 9,
        first_height: 2,
        last_height: 10,
        stored_bytes: 900,
        structured_artifact_bytes: 800,
        digest_sha256: "abababababababababababababababababababababababababababababababab"
      },
      readers: [range(4) as $worker
        | {worker_index: $worker, block_count: 9, output_bytes: 900, fetched_bytes: 1200, chunk_count: 3, elapsed_seconds: 0.3, blocks_per_second: 30.0, bytes_per_second: 3000.0}]
    }
  | .streaming_comparison |= (.rocksdb_cache_treatment = "warm-after-full-read"
      | .rocksdb_page_cache_eviction = "not-requested"
      | .rocksdb_cpu_limit_cores = 13.5 | .rocksdb_memory_limit_bytes = 25232932864 | .matched = true)
  | .adr0004_gate_evaluation.streaming_output_digest_matches_rocksdb = true
  | .adr0004_gate_evaluation.rocksdb_streaming_blocks_per_second = 50.0
  | .adr0004_gate_evaluation.rocksdb_streaming_bytes_per_second = 5000.0
  | .adr0004_gate_evaluation.streaming_throughput_ratio_vs_rocksdb = 0.6
  | .adr0004_gate_evaluation.streaming_bytes_ratio_vs_rocksdb = 0.6
  | .adr0004_gate_evaluation.streaming_throughput_gate_passed = true
' "$postgres_valid_report" >"$postgres_streaming_report"
"$validator" --report "$postgres_streaming_report" >/dev/null ||
  fail "valid postgres-storage streaming report was rejected"

expect_streaming_rejected() {
  local name="$1" mutation="$2"
  local mutated="$scratch_directory/postgres-streaming-$name.json"
  jq "$mutation" "$postgres_streaming_report" >"$mutated"
  if "$validator" --report "$mutated" >/dev/null 2>&1; then
    fail "postgres streaming report $name was accepted"
  fi
}

expect_streaming_rejected streaming-readers-not-pooled '.pooled_reader_clients.range_streaming = null'
expect_streaming_rejected range-not-at-tip '.range_streaming.end_height = 9 | .range_streaming.block_count = 8'
expect_streaming_rejected block-count-mismatch '.range_streaming.output.block_count = 8'
expect_streaming_rejected missing-reader '.range_streaming.readers |= .[0:1]'
expect_streaming_rejected zero-reader-rate '.range_streaming.readers[1].blocks_per_second = 0'
expect_streaming_rejected mean-mismatch '.range_streaming.per_reader_blocks_per_second_mean = 99.0'
expect_streaming_rejected malformed-output-digest '.range_streaming.output.digest_sha256 = "ABAB"'
expect_streaming_rejected digest-mismatch-claiming-ratio '.adr0004_gate_evaluation.streaming_output_digest_matches_rocksdb = false'
expect_streaming_rejected gate-inconsistent-with-ratio '.adr0004_gate_evaluation.streaming_throughput_ratio_vs_rocksdb = 0.4'
expect_streaming_rejected ratio-from-unmatched-comparison '.streaming_comparison.matched = false'
expect_streaming_rejected matched-with-cold-rocksdb '.streaming_comparison.rocksdb_cache_treatment = "as-opened"'
expect_streaming_rejected matched-with-evicted-rocksdb '.streaming_comparison.rocksdb_page_cache_eviction = "evicted-before-open"'
expect_streaming_rejected matched-without-postgres-pre-read '.streaming_comparison.postgres_cache_treatment = "after-fresh-validation"'
expect_streaming_rejected writer-state-held-while-streaming '.streaming_comparison.postgres_writer_state_released = false'
expect_streaming_rejected postgres-evicted '.streaming_comparison.postgres_page_cache_eviction = "evicted-before-open"'
expect_streaming_rejected matched-with-other-rocksdb-envelope '.streaming_comparison.rocksdb_cpu_limit_cores = 4.0'
expect_streaming_rejected matched-with-client-sized-rocksdb '.streaming_comparison.rocksdb_cpu_limit_cores = 7.5 | .streaming_comparison.rocksdb_memory_limit_bytes = 16642998272'
expect_streaming_rejected reader-rate-without-its-time '.range_streaming.readers[2].elapsed_seconds = 0.4'
expect_streaming_rejected reader-bytes-rate-disagrees '.range_streaming.readers[0].bytes_per_second = 2000.0'
expect_streaming_rejected wall-clock-not-slowest-reader '.range_streaming.wall_clock_seconds = 0.5'
expect_streaming_rejected aggregate-rate-disagrees '.range_streaming.aggregate_blocks_per_second = 100.0'
expect_streaming_rejected slowest-reader-rate-disagrees '.range_streaming.per_reader_blocks_per_second_min = 20.0'
expect_streaming_rejected bytes-mean-disagrees '.range_streaming.per_reader_bytes_per_second_mean = 2500.0'

postgres_campaign="$scratch_directory/campaign"
mkdir -p "$postgres_campaign"
postgres_revision="$(printf '%040d' 7)"
postgres_image="sha256:$(printf '%064d' 1 | tr 0 b)"
postgres_database_image="postgres:18.4@sha256:$(printf '%064d' 1 | tr 0 c)"
postgres_pooler_image="edoburu/pgbouncer:v1.26.0-p0@sha256:$(printf '%064d' 1 | tr 0 d)"
postgres_postgres17_image="postgres:17.10@sha256:$(printf '%064d' 1 | tr 0 f)"
build_fixture_digest="$(printf '%064d' 3 | tr 0 3)"
printf 'trial_id\trole\treport\n' >"$postgres_campaign/ledger.tsv"
postgres_matrix="$postgres_campaign/matrix.json"
cat >"$postgres_matrix" <<'JSON'
{
  "postgres_majors": [17, 18],
  "reader_counts": [4],
  "build_first_height": 1,
  "build_tip_height": 10,
  "streaming_start_height": 2,
  "commit_samples_per_phase": 200,
  "mempool_churn_txs_per_block": 8,
  "tip_phase_layout": "replayed-on-copies",
  "minimum_trials": 3
}
JSON

# Three identical hosts run one trial each at the same time. Each trial runs
# the RocksDB build, then RocksDB streaming at 4 readers, then per PostgreSQL
# version a build and a direct and a pooled attach run that each replay the
# tip on two copies and stream at 4 readers. Every run lasts 1,000 ms.
postgres_provenance='
  .provenance.software_revision = $revision
  | .provenance.image_reference = $image
  | .provenance.runner.id = "bench-host"
  | .provenance.runner.host_id = $host
  | .provenance.runner.storage_class = "local-nvme"
  | .provenance.run.trial_id = $trial_id
  | .provenance.run.started_at_unix_millis = $started
  | .provenance.run.completed_at_unix_millis = ($started + 1000)'
postgres_postgres_identity='
  | .runtime_evidence.database_image_reference = $database_image
  | .server_settings.server_version_number = $version_number
  | .configuration.build_recorded_at_unix_micros = $build_identity'
postgres_streaming_gate='
  | .range_streaming = $streaming[0].range_streaming
  | .pooled_reader_clients = $streaming[0].pooled_reader_clients
  | .timings.range_streaming_seconds = $streaming[0].timings.range_streaming_seconds
  | .streaming_comparison = $streaming[0].streaming_comparison
  | .adr0004_gate_evaluation |= (. + ($streaming[0].adr0004_gate_evaluation
      | {streaming_output_digest_matches_rocksdb, rocksdb_streaming_blocks_per_second,
         rocksdb_streaming_bytes_per_second, streaming_throughput_ratio_vs_rocksdb,
         streaming_bytes_ratio_vs_rocksdb, streaming_throughput_gate_passed}))
  | .baseline_reports.rocksdb_streaming_report_sha256 = $streaming_sha'
write_postgres_version() {
  local trial_id="$1" host="$2" major="$3" build_start="$4" rocksdb_build_sha="$5" rocksdb_streaming_sha="$6"
  local version_number=180004 database_image="$postgres_database_image"
  if [[ "$major" == "17" ]]; then
    version_number=170010
    database_image="$postgres_postgres17_image"
  fi
  local build_identity="$((build_start * 1000 + major + ${trial_id##*-0} * 100))"
  local common=(
    --arg trial_id "$trial_id" --arg host "$host" --arg revision "$postgres_revision" --arg image "$postgres_image"
    --arg database_image "$database_image" --argjson version_number "$version_number"
    --argjson build_identity "$build_identity" --arg digest "$build_fixture_digest"
  )
  jq "${common[@]}" --arg build_sha "$rocksdb_build_sha" --argjson started "$build_start" "
      $postgres_provenance $postgres_postgres_identity
      | .fixture.digest_sha256 = \$digest
      | .baseline_reports.rocksdb_build_report_sha256 = \$build_sha
    " "$postgres_bulk_report" >"$postgres_campaign/$trial_id-pg$major-build.json"
  local mode started=$((build_start + 2000))
  for mode in direct pooled; do
    jq "${common[@]}" --arg pooler_image "$postgres_pooler_image" --arg mode "$mode" \
      --arg streaming_sha "$rocksdb_streaming_sha" --argjson started "$started" \
      --slurpfile streaming "$postgres_streaming_report" "
      $postgres_provenance $postgres_postgres_identity $postgres_streaming_gate
      | .attached_build.build_fixture_manifest_sha256 = \$digest
      | .configuration.min_commit_samples_per_phase = 200
      | .range_streaming.end_height = 10
      | .tip_follow.contended_commit_latencies_ms.max_ms = (12.0 + ${trial_id##*-0})
      | .tip_follow.contended_slowest_commits[0] |= (.total_ms = (12.0 + ${trial_id##*-0}) | .block_transaction_ms = (10.0 + ${trial_id##*-0}))
      | if \$mode == \"pooled\" then
          .runtime_evidence.pooler_image_reference = \$pooler_image
        else
          .configuration.reader_mode = \"direct\"
          | .pooler_settings = null
          | .pooled_reader_clients = null
          | .runtime_evidence |= (.pooler_cpu_limit_cores = null | .pooler_memory_limit_bytes = null)
          | .provenance.runner |= (.cpu_limit_cores = 13.5 | .memory_limit_bytes = 25232932864)
        end
    " "$postgres_replayed_report" >"$postgres_campaign/$trial_id-pg$major-attach-$mode.json"
    printf '%s\t%s\t%s\n' "$trial_id" postgres-attach "$trial_id-pg$major-attach-$mode.json" \
      >>"$postgres_campaign/ledger.tsv"
    started=$((started + 1500))
  done
  printf '%s\t%s\t%s\n' "$trial_id" postgres-build "$trial_id-pg$major-build.json" \
    >>"$postgres_campaign/ledger.tsv"
}
# Every trial's RocksDB build is a complete fixture-fed lifecycle report of
# the 10-block corpus in the 13.5-CPU, 23.5 GiB envelope, which the campaign
# validator checks with the lifecycle validator before using its seconds and
# bytes as denominators.
postgres_lifecycle_template="$scratch_directory/postgres-lifecycle-template"
write_lifecycle_evidence "$postgres_lifecycle_template" 2 "cadence-and-tip" 2 "trusted-fresh" 0
mutate_report "$postgres_lifecycle_template/report.json" "$fixture_fed_lifecycle_jq"'
  | ({height: 10, hash_hex: ("c" * 64)}) as $tip
  | .source |= (.fixture_manifest_sha256 = ("3" * 64) | .source_tip_at_freeze = $tip | .fixed_build_tip = $tip
      | .source_tip_after_canonical_load = $tip)
  | .provenance.runner = {id: "bench-host", host_id: "host-a", storage_class: "local-nvme",
      cpu_limit_cores: 13.5, memory_limit_bytes: 25232932864}
  | .resource_limits |= (.block_prepare_concurrency = 14 | .block_prepare_memory_watermark_bytes = 394264576
      | .source_fetch_max_in_flight_bytes = 394264576)
  | .acceptance.canonical_storage_ready.wall_clock_seconds = 0.55
  | .acceptance.wallet_storage_ready.wall_clock_seconds = 0.62
  | .phase_durations = {
      source_discovery_seconds: 0.05, canonical_store_initialization_seconds: 0.05,
      canonical_source_load_seconds: 0.3, canonical_cold_validation_seconds: 0.0,
      canonical_ready_publication_seconds: 0.05, canonical_cold_reopen_seconds: 0.05,
      wallet_build_seconds: 0.4, final_cold_reopen_seconds: 0.1, total_seconds: 1.2
    }
  | .canonical_storage_ready |= (.visible_tip = $tip | .block_count = 10 | .transaction_count = 10
      | .sequence_digest.block_count = 10 | .tree_state_checkpoint_count = 2
      | .physical_store_bytes = 63000 | .wal_file_bytes = 3000)
  | .canonical_storage_ready.sequence_digest as $digest
  | .wallet_storage_ready |= (.source_tip = $tip | .source_sequence_digest = $digest
      | .row_counts.reorg_undo_count = 10 | .row_counts.block_hash_by_height_count = 10
      | .scanned_block_count = 10 | .scanned_transaction_count = 10
      | .physical_store_bytes = 27000 | .wal_file_bytes = 2000
      | .phase_durations |= (with_entries(.value = 0.01)
          | .cold_validation_seconds = 0.2
          | .cold_validation_primary_output_scan_seconds = 0.05
          | .cold_validation_address_index_and_balance_readback_seconds = 0.05
          | .cold_validation_address_transaction_readback_seconds = 0.05
          | .cold_validation_reorg_undo_readback_seconds = 0.05
          | .total_seconds = 0.4)
      | .build_stages |= map(.seconds = 0.01))'
"$storage_lifecycle_validator" --fixture-fed "$postgres_lifecycle_template/report.json" >/dev/null ||
  fail "the campaign lifecycle template is not a valid fixture-fed lifecycle report"
write_postgres_trial() {
  local trial="$1" host="$2" start="$3" first_major="$4" second_major="$5"
  local trial_id="trial-0$trial"
  local rocksdb_runner="{id: \"bench-host\", host_id: \$host, storage_class: \"local-nvme\", cpu_limit_cores: 13.5, memory_limit_bytes: 25232932864}"
  jq \
    --arg trial_id "$trial_id" --arg host "$host" --arg revision "$postgres_revision" --arg image "$postgres_image" \
    --argjson started "$start" '
      .provenance |= (.software_revision = $revision | .image_reference = $image
        | .run = {trial_id: $trial_id, fixture_cache_policy: "warm", started_at_unix_millis: $started,
            completed_at_unix_millis: ($started + 1000)}
        | .runner.host_id = $host)
    ' "$postgres_lifecycle_template/report.json" >"$postgres_campaign/$trial_id-rocksdb-build.json"
  jq -n \
    --arg trial_id "$trial_id" --arg host "$host" --arg revision "$postgres_revision" --arg image "$postgres_image" \
    --arg digest "$build_fixture_digest" --argjson started "$((start + 1500))" "{
      contract_identity: \"rocksdb-compact-block-range\",
      report_format_version: 5,
      mode: \"range-streaming\",
      raw_blob_retention: \"none\",
      software_revision: \$revision,
      fixture_manifest_digest_sha256: \$digest,
      host_cpu_model: \"Bench CPU @ 3.0GHz\",
      page_cache_eviction: \"not-requested\",
      ready_fence: {first_retained_height: 1, visible_tip_height: 10},
      provenance: {
        software_revision: \$revision,
        image_reference: \$image,
        run: {trial_id: \$trial_id, fixture_cache_policy: null, started_at_unix_millis: \$started, completed_at_unix_millis: (\$started + 1000)},
        runner: $rocksdb_runner
      },
      range_streaming_cache_treatment: \"warm-after-full-read\",
      range_streaming: {
        start_height: 2, end_height: 10, block_count: 9, reader_count: 4, chunk_blocks: 4,
        wall_clock_seconds: 0.18,
        per_reader_blocks_per_second_mean: 50.0, per_reader_blocks_per_second_min: 50.0,
        per_reader_bytes_per_second_mean: 5000.0,
        aggregate_blocks_per_second: 200.0, aggregate_bytes_per_second: 20000.0,
        output: {block_count: 9, first_height: 2, last_height: 10, stored_bytes: 900,
          structured_artifact_bytes: 800, digest_sha256: (\"ab\" * 32)},
        readers: [range(4) as \$worker | {worker_index: \$worker, block_count: 9, output_bytes: 900,
          fetched_bytes: 0, chunk_count: 3, elapsed_seconds: 0.18, blocks_per_second: 50.0, bytes_per_second: 5000.0}]
      }
    }" >"$postgres_campaign/$trial_id-rocksdb-streaming.json"
  local rocksdb_build_sha rocksdb_streaming_sha
  rocksdb_build_sha="$(sha256sum "$postgres_campaign/$trial_id-rocksdb-build.json" | awk '{print $1}')"
  rocksdb_streaming_sha="$(sha256sum "$postgres_campaign/$trial_id-rocksdb-streaming.json" | awk '{print $1}')"
  printf '%s\t%s\t%s\n' \
    "$trial_id" rocksdb-build "$trial_id-rocksdb-build.json" \
    "$trial_id" rocksdb-streaming "$trial_id-rocksdb-streaming.json" \
    >>"$postgres_campaign/ledger.tsv"
  write_postgres_version "$trial_id" "$host" "$first_major" $((start + 3000)) "$rocksdb_build_sha" "$rocksdb_streaming_sha"
  write_postgres_version "$trial_id" "$host" "$second_major" $((start + 9000)) "$rocksdb_build_sha" "$rocksdb_streaming_sha"
}
write_postgres_trial 1 host-a 300000 18 17
write_postgres_trial 2 host-b 300000 17 18
write_postgres_trial 3 host-c 300000 18 17
postgres_campaign_summary="$("$validator" --campaign "$postgres_campaign/ledger.tsv" --matrix "$postgres_matrix")" ||
  fail "valid campaign ledger was rejected"
jq -e '
  .trial_count == 3
  and .raw_blob_retention == "none"
  and ([.hosts[].host_id] | sort) == ["host-a", "host-b", "host-c"]
  and .matrix.tip_phase_layout == "replayed-on-copies"
  and ([.builds[].postgres_major] | sort) == [17, 18]
  and all(.builds[]; .build_time_verdict == "provisional-pass" and (.build_time_ratios | length) == 3)
  and all(.builds[]; .storage_size_verdict == "provisional-pass")
  and all(.builds[]; .build_time_with_validation_verdict == "provisional-pass"
    and .storage_size_with_pg_wal_directory_verdict == "provisional-pass")
  and (.attaches | length) == 4
  and all(.attaches[]; .tip_commit_verdict == "pass" and (.max_commit_ms | sort) == [13, 14, 15])
  and all(.attaches[]; .uncontended_tip_commit_verdict == "pass" and .contended_tip_commit_verdict == "pass")
  and all(.attaches[]; .streaming_throughput_verdict == "pass" and (.streaming_throughput_ratios | length) == 3)
' <<<"$postgres_campaign_summary" >/dev/null || fail "campaign summary is incomplete"
escaped_campaign="$scratch_directory/campaign with a\\backslash"
cp -R "$postgres_campaign" "$escaped_campaign"
escaped_summary="$("$validator" --campaign "$escaped_campaign/ledger.tsv" --matrix "$escaped_campaign/matrix.json")" ||
  fail "a checksum tool's filename escaping broke the campaign links"
[[ "$escaped_summary" == "$postgres_campaign_summary" ]] ||
  fail "moving the campaign changed its summary"
"$validator" --campaign "$postgres_campaign/ledger.tsv" >/dev/null 2>&1 &&
  fail "campaign without a matrix was accepted"

# Rewrites every PostgreSQL report's baseline digests to its trial's RocksDB
# reports, so a test can change a RocksDB report and still link it.
relink_postgres_campaign() {
  local directory="$1" trial build_sha streaming_sha report
  for trial in trial-01 trial-02 trial-03; do
    build_sha="$(sha256sum "$directory/$trial-rocksdb-build.json" | awk '{print $1}')"
    streaming_sha="$(sha256sum "$directory/$trial-rocksdb-streaming.json" | awk '{print $1}')"
    for report in "$directory/$trial"-pg*-build.json; do
      jq --arg sha "$build_sha" '.baseline_reports.rocksdb_build_report_sha256 = $sha' "$report" >"$report.relinked"
      mv "$report.relinked" "$report"
    done
    for report in "$directory/$trial"-pg*-attach-*.json; do
      jq --arg sha "$streaming_sha" '.baseline_reports.rocksdb_streaming_report_sha256 = $sha' "$report" >"$report.relinked"
      mv "$report.relinked" "$report"
    done
  done
}

# Copies the campaign, applies a jq mutation to the named reports (a glob
# relative to the campaign) or a sed edit to the ledger, optionally relinks
# the baseline digests, and requires the validator to reject it. With an
# expected message, the rejection must name it.
expect_campaign_rejected_with() {
  local name="$1" files="$2" mutation="$3" relink="$4" expected="$5"
  local copy="$scratch_directory/campaign-$name" file errors
  cp -R "$postgres_campaign" "$copy"
  if [[ -n "$files" ]]; then
    for file in $copy/$files; do
      jq "$mutation" "$file" >"$file.mutated"
      mv "$file.mutated" "$file"
    done
  else
    sed -i "$mutation" "$copy/ledger.tsv"
  fi
  [[ "$relink" == "relink" ]] && relink_postgres_campaign "$copy"
  if errors="$("$validator" --campaign "$copy/ledger.tsv" --matrix "$copy/matrix.json" 2>&1 >/dev/null)"; then
    fail "campaign $name was accepted"
  fi
  if [[ -n "$expected" ]] && ! grep -Fq "$expected" <<<"$errors"; then
    fail "campaign $name was rejected without: $expected"$'\n'"$errors"
  fi
}
expect_campaign_rejected() {
  expect_campaign_rejected_with "$1" "$2" "$3" "" ""
}
expect_matrix_rejected() {
  local name="$1" mutation="$2" expected="$3"
  local copy="$scratch_directory/campaign-matrix-$name" errors
  cp -R "$postgres_campaign" "$copy"
  jq "$mutation" "$postgres_matrix" >"$copy/matrix.json"
  if errors="$("$validator" --campaign "$copy/ledger.tsv" --matrix "$copy/matrix.json" 2>&1 >/dev/null)"; then
    fail "campaign against matrix $name was accepted"
  fi
  if [[ -n "$expected" ]] && ! grep -Fq "$expected" <<<"$errors"; then
    fail "campaign against matrix $name was rejected without: $expected"$'\n'"$errors"
  fi
}

expect_campaign_rejected too-few-trials "" '/^trial-03/d'
expect_campaign_rejected mixed-revision trial-02-pg18-attach-pooled.json ".provenance.software_revision = \"$(printf '%040d' 8)\""
expect_campaign_rejected unpinned-database-image trial-01-pg18-attach-direct.json '.runtime_evidence.database_image_reference = "postgres:18"'
expect_campaign_rejected mixed-database-image trial-03-pg18-build.json ".runtime_evidence.database_image_reference = \"postgres:18.3@sha256:$(printf '%064d' 1 | tr 0 e)\""
expect_campaign_rejected pooled-without-pooler-settings trial-02-pg18-attach-pooled.json '.pooler_settings = null'
expect_campaign_rejected mixed-pooler-settings trial-01-pg18-attach-pooled.json '.pooler_settings.default_pool_size = 16'
expect_campaign_rejected mixed-server-settings trial-03-pg18-attach-direct.json '.server_settings.shared_buffers_bytes = 1'
expect_campaign_rejected other-build-fixture trial-02-pg18-attach-direct.json '.attached_build.build_fixture_manifest_sha256 = ("4" * 64)'
expect_campaign_rejected unlinked-baseline trial-01-pg18-build.json '.baseline_reports.rocksdb_build_report_sha256 = ("a" * 64)'
expect_campaign_rejected unlinked-streaming-baseline trial-01-pg17-attach-pooled.json '.baseline_reports.rocksdb_streaming_report_sha256 = ("a" * 64)'
expect_campaign_rejected unmeasured-build-gate trial-02-pg17-build.json '.adr0004_gate_evaluation.build_time_ratio_vs_rocksdb = null | .adr0004_gate_evaluation.build_time_gate_passed = null'
expect_campaign_rejected attach-without-streaming trial-01-pg18-attach-direct.json '.range_streaming = null | .timings.range_streaming_seconds = 0 | .baseline_reports.rocksdb_streaming_report_sha256 = null | .streaming_comparison.matched = null | .adr0004_gate_evaluation |= (.streaming_output_digest_matches_rocksdb = null | .streaming_throughput_ratio_vs_rocksdb = null | .streaming_throughput_gate_passed = null)'
expect_campaign_rejected attach-from-another-build trial-02-pg18-attach-direct.json '.configuration.build_recorded_at_unix_micros = 1'
expect_campaign_rejected missing-pooled-reader-count "" '/pg17-attach-pooled/d'
expect_campaign_rejected p99-equals-max trial-03-pg18-attach-direct.json '.tip_follow.uncontended_commit_latencies_ms.sample_count = 99 | .adr0004_gate_evaluation.tip_commit_p99_distinct_from_max = false'
expect_campaign_rejected starved-postgres-client trial-01-pg18-build.json '.runtime_evidence.client_cpu_limit_cores = 1.5 | .runtime_evidence.database_cpu_limit_cores = 12.0'
expect_campaign_rejected unlimited-postgres trial-01-pg17-attach-direct.json '.runtime_evidence |= (.client_cpu_limit_cores = null | .client_memory_limit_bytes = null | .database_cpu_limit_cores = null | .database_memory_limit_bytes = null) | .provenance.runner |= (.cpu_limit_cores = null | .memory_limit_bytes = null)'
expect_campaign_rejected mixed-database-envelope trial-02-pg17-build.json '.runtime_evidence.database_memory_limit_bytes = 4294967296 | .provenance.runner.memory_limit_bytes = 20937965568'
expect_campaign_rejected mixed-pooler-envelope trial-03-pg17-attach-pooled.json '.runtime_evidence.pooler_cpu_limit_cores = 1.0 | .provenance.runner.cpu_limit_cores = 14.5'
expect_campaign_rejected mixed-rocksdb-envelope trial-03-rocksdb-streaming.json '.provenance.runner.cpu_limit_cores = 4.0'
expect_campaign_rejected unlimited-rocksdb-streaming trial-01-rocksdb-streaming.json '.provenance.runner.memory_limit_bytes = null'
expect_campaign_rejected rocksdb-without-cache-policy trial-01-rocksdb-build.json '.provenance.run.fixture_cache_policy = null'
expect_campaign_rejected mixed-cache-policy trial-02-pg18-attach-pooled.json '.provenance.run.fixture_cache_policy = "cold"'
expect_campaign_rejected cold-rocksdb-streaming trial-02-rocksdb-streaming.json '.range_streaming_cache_treatment = "as-opened"'
expect_campaign_rejected_with evicted-rocksdb-streaming trial-02-rocksdb-streaming.json '.page_cache_eviction = "evicted-before-open"' relink "is not a rocksdb-streaming report"
expect_campaign_rejected_with eviction-recorded-wrongly trial-03-pg17-attach-pooled.json '.streaming_comparison.rocksdb_page_cache_eviction = "unsupported" | .streaming_comparison.matched = false | .adr0004_gate_evaluation |= (.streaming_output_digest_matches_rocksdb = null | .rocksdb_streaming_blocks_per_second = null | .rocksdb_streaming_bytes_per_second = null | .streaming_throughput_ratio_vs_rocksdb = null | .streaming_bytes_ratio_vs_rocksdb = null | .streaming_throughput_gate_passed = null)' "" "records another RocksDB cache treatment or envelope"
expect_campaign_rejected cold-certified-baseline trial-01-rocksdb-build.json '.resource_limits.canonical_publication_mode = "cold-certified"'
expect_campaign_rejected rocksdb-streaming-of-another-trial trial-03-rocksdb-streaming.json '.provenance.run.trial_id = "trial-01"'
expect_campaign_rejected_with overlapping-runs-on-one-host trial-02-rocksdb-streaming.json '.provenance.run.started_at_unix_millis = 300500 | .provenance.run.completed_at_unix_millis = 301500' "" "overlaps the run before it on host host-b"
expect_campaign_rejected attach-before-build trial-01-pg18-attach-direct.json '.provenance.run.started_at_unix_millis = 302800 | .provenance.run.completed_at_unix_millis = 302900'
expect_campaign_rejected build-before-rocksdb-streaming trial-02-pg17-build.json '.provenance.run.started_at_unix_millis = 301100 | .provenance.run.completed_at_unix_millis = 301400'
expect_campaign_rejected_with repeated-version-order trial-02-pg18-build.json '.provenance.run.started_at_unix_millis = 302600 | .provenance.run.completed_at_unix_millis = 302900' "" "must alternate between consecutive trial IDs"
expect_campaign_rejected missing-version-in-trial "" '/trial-03\tpostgres-[a-z]*\ttrial-03-pg17/d'
expect_campaign_rejected wrong-trial-id trial-03-pg18-build.json '.provenance.run.trial_id = "trial-01"'
expect_campaign_rejected duplicate-row "" '$p'
expect_campaign_rejected_with rocksdb-time-with-wallet-read-back trial-02-rocksdb-build.json '.wallet_storage_ready.phase_durations.cold_validation_seconds = 0.3' relink "does not divide by its trial RocksDB lifecycle time without the wallet cold validation"

# Parallel trials need their own hosts; every report names its host, a trial
# stays on one host, each host keeps one runner identity and storage class,
# and the hardware profile matches across hosts.
expect_campaign_rejected_with parallel-trials-on-one-host 'trial-*.json' '.provenance.runner.host_id = "host-a"' "" "overlaps the run before it on host host-a"
expect_campaign_rejected_with unnamed-host trial-02-pg17-build.json 'del(.provenance.runner.host_id)' "" "must name the host that ran it"
expect_campaign_rejected_with trial-split-across-hosts trial-01-pg17-attach-direct.json '.provenance.runner.host_id = "host-b"' "" "trial trial-01 must run all of its reports on one host"
expect_campaign_rejected_with host-runner-identity-changes trial-03-pg18-attach-pooled.json '.provenance.runner.id = "bench-host-2"' "" "host host-c must keep one runner identity and storage class"
expect_campaign_rejected_with host-storage-class-differs 'trial-02-*.json' '.provenance.runner.storage_class = "network-ssd"' "" "every report must share one runner and storage class"
expect_campaign_rejected_with host-cpu-model-differs trial-03-rocksdb-streaming.json '.host_cpu_model = "Other CPU"' relink "every RocksDB stream must observe the same host CPU model"

# The matrix the operator declared must be complete in every trial.
expect_matrix_rejected missing-reader-count '.reader_counts = [4, 16]' "must attach once per PostgreSQL version, reader mode, and reader count"
expect_matrix_rejected missing-major '.postgres_majors = [16, 17, 18]' "must build PostgreSQL 16 and 17 and 18"
expect_matrix_rejected other-corpus '.build_tip_height = 11' "not the declared corpus 1..=11"
expect_matrix_rejected other-streaming-start '.streaming_start_height = 3' "does not stream from the declared start height 3"
expect_matrix_rejected more-commit-samples '.commit_samples_per_phase = 201' "pinned 201 commits per phase"
expect_matrix_rejected other-churn '.mempool_churn_txs_per_block = 9' "declared 9 mempool transactions"
expect_matrix_rejected other-layout '.tip_phase_layout = "split"' "not the declared split"
expect_matrix_rejected more-trials '.minimum_trials = 4' "at least 4 trials"
expect_matrix_rejected zero-churn-matrix '.mempool_churn_txs_per_block = 0' "campaign matrix must declare"
expect_matrix_rejected too-few-matrix-samples '.commit_samples_per_phase = 99' "campaign matrix must declare"
expect_matrix_rejected unknown-matrix-key '.extra = 1' "campaign matrix must declare"
expect_campaign_rejected_with zero-churn-run trial-01-pg17-attach-pooled.json '.configuration.mempool_churn_txs_per_block = 0 | .tip_follow.mempool_admits = 0 | .adr0004_gate_evaluation |= (.uncontended_tip_commit_under_2s = null | .contended_tip_commit_under_2s = null | .tip_commit_latency_under_2s = null)' "" "declared 8 mempool transactions"

# Every ratio comes from the linked RocksDB reports, not from the claim.
expect_campaign_rejected_with streaming-rate-disagrees trial-01-rocksdb-streaming.json '.range_streaming |= (.per_reader_blocks_per_second_mean = 40.0 | .readers |= map(.blocks_per_second = 40.0))' relink "claims a streaming ratio that its RocksDB stream rates do not give"
expect_campaign_rejected_with streaming-bytes-disagree trial-02-rocksdb-streaming.json '.range_streaming.per_reader_bytes_per_second_mean = 4000.0' relink "claims a streaming ratio that its RocksDB stream rates do not give"
expect_campaign_rejected_with streaming-digest-disagrees trial-03-rocksdb-streaming.json '.range_streaming.output.digest_sha256 = ("cd" * 32)' relink "returned other blocks than its RocksDB stream"
expect_campaign_rejected_with streaming-range-disagrees trial-01-rocksdb-streaming.json '.range_streaming.chunk_blocks = 8' relink "streamed another range, reader count, or chunk size"
expect_campaign_rejected_with rocksdb-mean-disagrees-with-readers trial-02-rocksdb-streaming.json '.range_streaming.readers[0].blocks_per_second = 10.0' relink "reports a per-reader mean that its readers do not give"
expect_campaign_rejected_with size-bytes-disagree trial-01-rocksdb-build.json '.canonical_storage_ready.physical_store_bytes = 70000' relink "records RocksDB store bytes other than its trial lifecycle report"
expect_campaign_rejected_with canonical-build-denominator trial-02-rocksdb-build.json '.phase_durations.canonical_source_load_seconds = 0.25 | .phase_durations.wallet_build_seconds = 0.45 | .wallet_storage_ready.phase_durations.total_seconds = 0.45' relink "records RocksDB canonical, wallet, or combined build seconds"
expect_campaign_rejected_with wallet-build-denominator trial-03-rocksdb-build.json '.phase_durations.final_cold_reopen_seconds = 0.15 | .phase_durations.total_seconds = 1.3' relink "records RocksDB canonical, wallet, or combined build seconds"
expect_campaign_rejected_with validated-build-denominator trial-01-rocksdb-build.json '.phase_durations.total_seconds = 1.3 | .wallet_storage_ready.phase_durations.cold_validation_seconds = 0.3 | .phase_durations.wallet_build_seconds = 0.5 | .wallet_storage_ready.phase_durations.total_seconds = 0.5' relink "records RocksDB canonical, wallet, or combined build seconds"
expect_campaign_rejected_with claimed-pg-wal-directory-ratio 'trial-02-pg17-build.json' '.size_comparison.combined_ratio_with_pg_wal_directory = 1.5 | .adr0004_gate_evaluation.storage_size_with_pg_wal_directory_ratio_vs_rocksdb = 1.5' "" "claims size ratios that its trial lifecycle store bytes do not give"
expect_campaign_rejected_with claimed-size-ratio 'trial-01-pg18-build.json' '.size_comparison.canonical_ratio = 1.0' "" "claims size ratios that its trial lifecycle store bytes do not give"

# Each RocksDB report must hold on its own before its seconds, bytes, and
# rates become denominators.
expect_campaign_rejected_with rocksdb-lifecycle-phases-exceed-total trial-02-rocksdb-build.json '.phase_durations.total_seconds = 0.9' relink "rocksdb-build report does not satisfy the fixture-fed lifecycle contract"
expect_campaign_rejected_with rocksdb-lifecycle-without-store-bytes trial-03-rocksdb-build.json '.wallet_storage_ready.physical_store_bytes = 0 | .wallet_storage_ready.wal_file_bytes = 0' relink "rocksdb-build report does not satisfy the fixture-fed lifecycle contract"
expect_campaign_rejected_with rocksdb-lifecycle-from-a-node trial-01-rocksdb-build.json '.source.family = "zebra-json-rpc" | .source.fixture_manifest_sha256 = null' relink "rocksdb-build report does not satisfy the fixture-fed lifecycle contract"
expect_campaign_rejected_with rocksdb-stream-reader-time-disagrees trial-03-rocksdb-streaming.json '.range_streaming.readers[1].elapsed_seconds = 0.2' relink "is not an internally consistent RocksDB stream"
expect_campaign_rejected_with rocksdb-stream-aggregate-disagrees trial-02-rocksdb-streaming.json '.range_streaming.aggregate_bytes_per_second = 10000.0' relink "is not an internally consistent RocksDB stream"
expect_campaign_rejected_with rocksdb-stream-past-its-ready-tip trial-01-rocksdb-streaming.json '.ready_fence.visible_tip_height = 11' relink "is not an internally consistent RocksDB stream"

# A full-block campaign keeps raw blocks in every engine: the RocksDB build
# with --raw-blob-retention all, its streams, and every PostgreSQL run with
# --full-blocks. One campaign cannot mix stored raw-blob sets.
full_block_campaign="$scratch_directory/campaign-full-blocks"
cp -R "$postgres_campaign" "$full_block_campaign"
for report in "$full_block_campaign"/trial-*.json; do
  jq 'if .resource_limits.raw_blob_retention != null then .resource_limits.raw_blob_retention = "all"
      elif .raw_blob_retention != null then .raw_blob_retention = "all"
      else .configuration.full_blocks = true end' "$report" >"$report.mutated"
  mv "$report.mutated" "$report"
done
relink_postgres_campaign "$full_block_campaign"
full_block_summary="$("$validator" --campaign "$full_block_campaign/ledger.tsv" --matrix "$full_block_campaign/matrix.json")" ||
  fail "valid full-block campaign was rejected"
jq -e '.raw_blob_retention == "all" and .trial_count == 3' <<<"$full_block_summary" >/dev/null ||
  fail "full-block campaign summary does not record raw-blob retention all"
jq '.configuration.full_blocks = false' "$full_block_campaign/trial-02-pg18-attach-pooled.json" \
  >"$full_block_campaign/trial-02-pg18-attach-pooled.json.mutated"
mv "$full_block_campaign/trial-02-pg18-attach-pooled.json.mutated" "$full_block_campaign/trial-02-pg18-attach-pooled.json"
if full_block_errors="$("$validator" --campaign "$full_block_campaign/ledger.tsv" --matrix "$full_block_campaign/matrix.json" 2>&1 >/dev/null)"; then
  fail "full-block campaign with one PostgreSQL run without full blocks was accepted"
fi
grep -Fq "must store the same raw-blob set" <<<"$full_block_errors" ||
  fail "full-block campaign with one PostgreSQL run without full blocks was rejected for another reason"$'\n'"$full_block_errors"
expect_campaign_rejected_with mixed-retention-rocksdb-build trial-02-rocksdb-build.json '.resource_limits.raw_blob_retention = "all"' relink "must store the same raw-blob set"
expect_campaign_rejected_with mixed-retention-rocksdb-stream trial-01-rocksdb-streaming.json '.raw_blob_retention = "all"' relink "must store the same raw-blob set"
expect_campaign_rejected_with mixed-retention-postgres trial-03-pg17-build.json '.configuration.full_blocks = true' "" "must store the same raw-blob set"

# Both size figures must be measured: a role without pg_monitor leaves the
# pg_wal directory unmeasured, and the campaign refuses such a run.
pg_wal_directory_unmeasured='.footprint.pg_wal_directory_bytes = null
  | .size_comparison |= (.pg_wal_directory_bytes = null | .total_bytes_with_pg_wal_directory = null
      | .combined_ratio_with_pg_wal_directory = null)
  | .adr0004_gate_evaluation |= (.storage_size_with_pg_wal_directory_ratio_vs_rocksdb = null
      | .storage_size_with_pg_wal_directory_gate_passed = null)'
expect_campaign_rejected_with unmeasured-pg-wal-directory-build trial-01-pg17-build.json "$pg_wal_directory_unmeasured" "" "does not measure the pg_wal directory, which needs superuser or pg_monitor"
expect_campaign_rejected_with unmeasured-pg-wal-directory-ratio trial-02-pg18-build.json '.size_comparison.combined_ratio_with_pg_wal_directory = null | .adr0004_gate_evaluation |= (.storage_size_with_pg_wal_directory_ratio_vs_rocksdb = null | .storage_size_with_pg_wal_directory_gate_passed = null)' "" "leaves the build or size gate unmeasured"
expect_campaign_rejected_with unmeasured-pg-wal-directory-attach trial-03-pg18-attach-pooled.json "$pg_wal_directory_unmeasured" "" "does not measure the pg_wal directory, which needs superuser or pg_monitor"
expect_campaign_rejected_with replayed-without-copies-checkpoint trial-02-pg17-attach-direct.json '.attached_build.checkpoint_between_copies_seconds = null' "" "postgres-storage report contract validation failed"

# RocksDB containers sized like the PostgreSQL client alone give PostgreSQL
# the database CPUs and memory on top of the RocksDB envelope.
client_sized_rocksdb="$scratch_directory/campaign-client-sized-rocksdb"
cp -R "$postgres_campaign" "$client_sized_rocksdb"
for rocksdb_report in "$client_sized_rocksdb"/*-rocksdb-*.json; do
  jq '.provenance.runner |= (.cpu_limit_cores = 7.5 | .memory_limit_bytes = 16642998272)
    | if .resource_limits == null then . else
        .resource_limits |= (.block_prepare_concurrency = 8 | .block_prepare_memory_watermark_bytes = 260046848
          | .source_fetch_max_in_flight_bytes = 260046848)
      end' \
    "$rocksdb_report" >"$rocksdb_report.mutated"
  mv "$rocksdb_report.mutated" "$rocksdb_report"
done
relink_postgres_campaign "$client_sized_rocksdb"
if client_sized_errors="$("$validator" --campaign "$client_sized_rocksdb/ledger.tsv" --matrix "$client_sized_rocksdb/matrix.json" 2>&1 >/dev/null)"; then
  fail "campaign with client-sized RocksDB containers was accepted"
fi
grep -Fq "gives the PostgreSQL client and database together other CPU or memory limits than the RocksDB container" \
  <<<"$client_sized_errors" ||
  fail "campaign did not compare the PostgreSQL arm total with the RocksDB envelope"

printf 'storage benchmark campaign validator tests passed\n'
