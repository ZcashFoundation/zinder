#!/usr/bin/env bash
set -euo pipefail

fail() {
  echo >&2 "storage benchmark campaign is invalid: $*"
  exit 1
}

script_directory="$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
lifecycle_validator="$script_directory/validate-rocksdb-storage-lifecycle-report.sh"

# Checks a range-streaming summary, which both engines report, against the
# tip it must end at: the range, every reader, and the rates that each
# reader's blocks, bytes, and elapsed seconds give.
range_streaming_definitions='
  def lowercase_sha256: type == "string" and test("^[0-9a-f]{64}$");
  def close_to($actual; $expected):
    (($actual - $expected) | fabs)
    <= ([($actual | fabs), ($expected | fabs), 1] | max) * 0.000000001;
  def range_streaming_consistent($tip_height):
    . as $streamed
    | ($streamed.output) as $output
    | ($streamed.readers | type == "array" and length > 0) as $has_readers
    | ($streamed.reader_count | type == "number" and . >= 1)
    and ($streamed.chunk_blocks | type == "number" and . >= 1)
    and $streamed.end_height == $tip_height
    and $streamed.start_height <= $streamed.end_height
    and $streamed.block_count == ($streamed.end_height - $streamed.start_height + 1)
    and $output.block_count == $streamed.block_count
    and $output.first_height == $streamed.start_height
    and $output.last_height == $streamed.end_height
    and ($output.digest_sha256 | lowercase_sha256)
    and $has_readers
    and ($streamed.readers | length == $streamed.reader_count)
    and all($streamed.readers[];
      .block_count == $streamed.block_count
      and .output_bytes == $output.stored_bytes
      and (.elapsed_seconds | type == "number" and . > 0)
      and (.blocks_per_second | type == "number" and . > 0)
      and (.bytes_per_second | type == "number" and . > 0)
      and close_to(.blocks_per_second; .block_count / .elapsed_seconds)
      and close_to(.bytes_per_second; .output_bytes / .elapsed_seconds))
    and close_to($streamed.wall_clock_seconds; [$streamed.readers[].elapsed_seconds] | max)
    and close_to(
      $streamed.per_reader_blocks_per_second_mean;
      ([$streamed.readers[].blocks_per_second] | add) / $streamed.reader_count
    )
    and close_to($streamed.per_reader_blocks_per_second_min; [$streamed.readers[].blocks_per_second] | min)
    and close_to(
      $streamed.per_reader_bytes_per_second_mean;
      ([$streamed.readers[].bytes_per_second] | add) / $streamed.reader_count
    )
    and close_to(
      $streamed.aggregate_blocks_per_second;
      ([$streamed.readers[].block_count] | add) / $streamed.wall_clock_seconds
    )
    and close_to(
      $streamed.aggregate_bytes_per_second;
      ([$streamed.readers[].output_bytes] | add) / $streamed.wall_clock_seconds
    );
'

validate_segmented_report() {
  local report_path="$1"
  [[ -f "$report_path" ]] || fail "segmented report does not exist: $report_path"
  jq -e "$range_streaming_definitions"'
    def sum_or_null($left; $right):
      if $left == null or $right == null then null else $left + $right end;
    def limits_match($left; $right):
      if $left == null or $right == null then $left == $right else close_to($left; $right) end;
    def arm_recorded($comparison):
      limits_match($comparison.postgres_arm_cpu_limit_cores;
        sum_or_null(.runtime_evidence.client_cpu_limit_cores; .runtime_evidence.database_cpu_limit_cores))
      and $comparison.postgres_arm_memory_limit_bytes
        == sum_or_null(.runtime_evidence.client_memory_limit_bytes; .runtime_evidence.database_memory_limit_bytes);
    def arm_matches_rocksdb($comparison):
      limits_match($comparison.postgres_arm_cpu_limit_cores; $comparison.rocksdb_cpu_limit_cores)
      and $comparison.postgres_arm_memory_limit_bytes == $comparison.rocksdb_memory_limit_bytes;
    def ratio_of($ratio; $numerator; $denominator):
      $ratio == null
      or ($denominator != null and $denominator > 0 and close_to($ratio; $numerator / $denominator));
    def slowest_commits_consistent($latencies; $slowest):
      ($slowest | type == "array")
      and ($slowest | length) == ([$latencies.sample_count, 5] | min)
      and all($slowest[];
        (.height | type == "number")
        and (.sealed | type == "boolean")
        and ([.total_ms, .mempool_admission_ms, .wallet_staging_ms, .seal_preparation_ms,
              .block_transaction_ms, .seal_write_ms] | all(.[]; type == "number" and . >= 0))
        and (.mempool_admission_ms + .wallet_staging_ms + .seal_preparation_ms + .block_transaction_ms)
          <= (.total_ms * (1 + 0.000000001) + 0.000000001)
        and .seal_write_ms <= .block_transaction_ms
        and (.sealed or .seal_write_ms == 0))
      and ([range(1; $slowest | length)] | all(.[]; $slowest[. - 1].total_ms >= $slowest[.].total_ms))
      and (($slowest | length) == 0 or $slowest[0].total_ms == $latencies.max_ms);
    def phase_commit_verdict($latencies; $contended):
      if .configuration.mempool_churn_txs_per_block > 0
        and $latencies.sample_count >= .configuration.min_commit_samples_per_phase
        and (($contended | not) or .configuration.concurrent_readers > 0)
      then $latencies.max_ms < 2000
      else null end;
    def overall_commit_verdict($uncontended; $contended):
      if $uncontended == false or $contended == false then false
      elif $uncontended == true and $contended == true then true
      else null end;
    def phase_range($first; $last; $samples):
      if $first == null and $last == null then (if $samples == 0 then null else "inconsistent" end)
      elif ($first | type) == "number" and ($last | type) == "number" and $first <= $last
        and ($last - $first + 1) == $samples then [$first, $last]
      else "inconsistent" end;
    def tip_phases_consistent:
      (.fixture.from_height + .configuration.bulk_block_count) as $tip_start
      | .fixture.to_height as $tip_end
      | phase_range(.tip_follow.uncontended_first_height; .tip_follow.uncontended_last_height;
          .tip_follow.uncontended_commit_latencies_ms.sample_count) as $uncontended
      | phase_range(.tip_follow.contended_first_height; .tip_follow.contended_last_height;
          .tip_follow.contended_commit_latencies_ms.sample_count) as $contended
      | ((.attached_build.uncontended_copy_attach_seconds // null) | type == "number" and . >= 0) as $copy
      | ((.attached_build.checkpoint_between_copies_seconds // null) | type == "number" and . >= 0) as $checkpoint
      | if $uncontended == "inconsistent" or $contended == "inconsistent" then false
        elif .configuration.tip_phase_layout == "split" then
          ($copy | not)
          and (.attached_build == null
            or (.attached_build.uncontended_copy_attach_seconds == null
              and .attached_build.checkpoint_between_copies_seconds == null))
          and (if $uncontended == null then $contended == null and .configuration.tip_follow_block_count == 0
               elif $contended == null then $uncontended == [$tip_start, $tip_end]
               else $uncontended[0] == $tip_start and $contended[0] == $uncontended[1] + 1
                 and $contended[1] == $tip_end end)
        elif .configuration.tip_phase_layout == "replayed-on-copies" then
          $copy and $checkpoint and .configuration.run_kind == "attach"
          and $uncontended == [$tip_start, $tip_end] and $contended == $uncontended
        else false end;
    def covers_readers($observed; $readers):
      if $readers == null then $observed == null
      else ($observed | type == "number") and $observed >= $readers end;
    .contract_identity == "benchmark-report"
    and .measurement_kind == "postgres-segmented-storage"
    and .report_format_version == 6
    and .storage_candidate.id == "postgres-segmented-storage"
    and .storage_candidate.canonical_engine == "postgres"
    and .storage_candidate.topology == "postgres-segmented"
    and .fixture.contract_identity == "canonical-fixture"
    and .fixture.fixture_format_version == 1
    and (.fixture.canonical_block_facts_digest_evidence.sequence_digest_sha256 | lowercase_sha256)
    and .server_settings.fsync == true
    and .server_settings.full_page_writes == true
    and .server_settings.synchronous_commit == "on"
    and (.server_settings.wal_level == "replica" or .server_settings.wal_level == "logical")
    and .configuration.schema_version == 4
    and (.configuration.full_blocks | type == "boolean")
    and (.configuration.run_kind == "build" or .configuration.run_kind == "attach")
    and (.configuration.build_recorded_at_unix_micros | type == "number" and . > 0)
    and (.configuration.max_segment_bytes > 0 and .configuration.max_segment_bytes <= 268435456)
    and .configuration.total_block_count == .fixture.block_count
    and (.configuration.bulk_block_count + .configuration.tip_follow_block_count) == .configuration.total_block_count
    and (.validation.persisted_sequence_digest_hex | lowercase_sha256)
    and (.validation.run_sequence_digest_hex == .fixture.canonical_block_facts_digest_evidence.sequence_digest_sha256)
    and .validation.fixture_sequence_digest_match == true
    and .validation.fresh_reader_validated == true
    and (
      if .configuration.run_kind == "build" then
        .attached_build == null
        and .validation.persisted_sequence_digest_hex == .validation.run_sequence_digest_hex
        and .validation.first_height == .fixture.from_height
      elif .configuration.run_kind == "attach" then
        (.attached_build.build_fixture_manifest_sha256 | lowercase_sha256)
        and (.attached_build.build_sequence_digest_sha256 | lowercase_sha256)
        and (.attached_build.build_tip_height + 1) == .fixture.from_height
        and .validation.first_height == .attached_build.build_first_height
        and .configuration.bulk_block_count == 0
        and .baseline_reports.rocksdb_build_report_sha256 == null
        and (.attached_build.attach_seconds | type == "number" and . >= 0)
        and (.attached_build.vacuum_wait_seconds | type == "number" and . >= 0)
        and .attached_build.vacuum_wait_seconds <= .attached_build.attach_seconds
        and .timings.post_build_vacuum_seconds == 0
      else false end
    )
    and ([.baseline_reports.rocksdb_build_report_sha256, .baseline_reports.rocksdb_streaming_report_sha256]
      | all(.[]; . == null or lowercase_sha256))
    and (
      if .configuration.reader_mode == "direct" then .pooler_settings == null
      elif .pooler_settings != null then .pooler_settings.pool_mode == "transaction"
      else true end
    )
    and .adr0004_gate_evaluation.tip_commit_gate_statistic == "max-ms-of-uncontended-and-contended-phases"
    and .adr0004_gate_evaluation.tip_commit_p99_distinct_from_max
      == (.tip_follow.uncontended_commit_latencies_ms.sample_count >= 100
        and .tip_follow.contended_commit_latencies_ms.sample_count >= 100)
    and .validation.tip_height == .fixture.to_height
    and .validation.tip_hash_hex == .fixture.tip_hash_hex
    and (.footprint.max_segment_byte_len <= .configuration.max_segment_bytes)
    and (.footprint.live_tail_rows <= .configuration.live_tail_max_blocks)
    and (.footprint.canonical_storage_bytes + .footprint.wallet_storage_bytes) == .footprint.total_storage_bytes
    and (.footprint.relations | type == "array" and length > 0)
    and (.footprint.max_segment_byte_len | type == "number" and . >= 0)
    and (.footprint.max_segment_byte_len as $max_segment_byte_len
      | (([.footprint.relations[] | select(.table_name == "segment_blob_store")] | length) == 1)
      and ((.footprint.relations[] | select(.table_name == "segment_blob_store"))
        | .is_wallet_table == false
          and .heap_bytes == 0
          and .toast_bytes == 0
          and .index_bytes == 0
          and (.row_count | type == "number" and . >= 0)
          and (.total_relation_bytes | type == "number" and . >= 0)
          and (.total_relation_bytes >= $max_segment_byte_len)
          and (if $max_segment_byte_len > 0 then
            .row_count > 0 and .total_relation_bytes >= .row_count
          else
            .row_count == 0 and .total_relation_bytes == 0
          end)))
    and (([.footprint.relations[] | select(.is_wallet_table == false) | .total_relation_bytes] | add // 0)
      == .footprint.canonical_storage_bytes)
    and (([.footprint.relations[] | select(.is_wallet_table == true) | .total_relation_bytes] | add // 0)
      == .footprint.wallet_storage_bytes)
    and (.timings.wall_clock_seconds | type == "number" and . >= 0)
    and (.timings.prepare_seconds | type == "number" and . >= 0)
    and (.timings.tip_prepare_seconds | type == "number" and . >= 0)
    and (.timings.schema_create_seconds | type == "number" and . >= 0)
    and (.timings.wallet_projection_seconds | type == "number" and . >= 0)
    and (.timings.seal_seconds | type == "number" and . >= 0)
    and (.timings.bulk_copy_seconds | type == "number" and . >= 0)
    and (.timings.finalize_seconds | type == "number" and . >= 0)
    and (.timings.bulk_build_seconds | type == "number" and . >= 0)
    and close_to(
      .timings.bulk_build_seconds;
      (.timings.prepare_seconds
        + .timings.schema_create_seconds
        + .timings.wallet_projection_seconds
        + .timings.seal_seconds
        + .timings.bulk_copy_seconds
        + .timings.finalize_seconds)
    )
    and (if .configuration.tip_follow_block_count == 0 then .timings.tip_prepare_seconds == 0 else true end)
    and (.timings.range_streaming_seconds | type == "number" and . >= 0)
    and .adr0004_gate_evaluation.streaming_gate_statistic == "per-reader-mean-blocks-per-second"
    and (
      if .range_streaming == null then
        .timings.range_streaming_seconds == 0
        and .adr0004_gate_evaluation.streaming_throughput_ratio_vs_rocksdb == null
        and .adr0004_gate_evaluation.streaming_throughput_gate_passed == null
        and .adr0004_gate_evaluation.streaming_output_digest_matches_rocksdb == null
      else true end
    )
    and (
      if .range_streaming != null then
        (if .attached_build != null then .attached_build.build_tip_height
         else .validation.tip_height end) as $tip
        | (.range_streaming | range_streaming_consistent($tip))
      else true end
    )
    and (.streaming_comparison.postgres_cache_treatment == "warm-after-full-read"
      or .streaming_comparison.postgres_cache_treatment == "after-fresh-validation")
    and .streaming_comparison.postgres_page_cache_eviction == "not-requested"
    and .streaming_comparison.postgres_writer_state_released == true
    and .streaming_comparison.postgres_client_cpu_limit_cores == .runtime_evidence.client_cpu_limit_cores
    and .streaming_comparison.postgres_client_memory_limit_bytes == .runtime_evidence.client_memory_limit_bytes
    and .build_comparison.preparation.postgres_client_cpu_limit_cores == .runtime_evidence.client_cpu_limit_cores
    and .build_comparison.preparation.postgres_client_memory_limit_bytes == .runtime_evidence.client_memory_limit_bytes
    and arm_recorded(.streaming_comparison)
    and arm_recorded(.build_comparison.preparation)
    and (
      if .streaming_comparison.matched == true then
        .streaming_comparison.rocksdb_cache_treatment == .streaming_comparison.postgres_cache_treatment
        and .streaming_comparison.rocksdb_page_cache_eviction == .streaming_comparison.postgres_page_cache_eviction
        and arm_matches_rocksdb(.streaming_comparison)
      else true end
    )
    and (
      if .adr0004_gate_evaluation.streaming_throughput_ratio_vs_rocksdb != null
        or .adr0004_gate_evaluation.streaming_throughput_gate_passed != null then
        .range_streaming != null
        and .streaming_comparison.matched == true
        and .adr0004_gate_evaluation.streaming_output_digest_matches_rocksdb == true
        and (.adr0004_gate_evaluation.streaming_throughput_ratio_vs_rocksdb | type == "number" and . > 0)
        and .adr0004_gate_evaluation.streaming_throughput_gate_passed
          == (.adr0004_gate_evaluation.streaming_throughput_ratio_vs_rocksdb >= 0.5)
      else true end
    )
    and ([
      .timings.wallet_copy_seconds,
      .timings.wallet_finalize_seconds,
      .timings.durable_checkpoint_seconds,
      .timings.post_build_vacuum_seconds,
      .timings.fresh_validation_seconds
    ] | all(.[]; type == "number" and . >= 0))
    and .timings.wallet_copy_seconds <= .timings.bulk_copy_seconds
    and .timings.wallet_finalize_seconds <= .timings.finalize_seconds
    and (.durable_checkpoint_performed | type == "boolean")
    and (
      if .footprint.recovery_wal_bytes == null then
        .footprint.total_storage_bytes_with_recovery_wal == null
      else
        (.footprint.recovery_wal_bytes | type == "number" and . >= 0)
        and .footprint.total_storage_bytes_with_recovery_wal
          == (.footprint.total_storage_bytes + .footprint.recovery_wal_bytes)
      end
    )
    and (.footprint.pg_wal_directory_bytes == null or (.footprint.pg_wal_directory_bytes | type == "number" and . >= 0))
    and (.preparation.block_prepare_concurrency | type == "number" and . >= 1)
    and .preparation.tree_hashing_workers == 1
    and (.preparation.commitment_tree_hashing | type == "boolean")
    and (.preparation.stages | type == "array")
    and (.build_comparison
      | .gate_statistic == "combined-canonical-plus-wallet-seconds"
      and .wallet_comparison_provisional == true
      and (.postgres_wallet_tables | type == "array" and length > 0)
      and (.rocksdb_wallet_families_absent_in_postgres | type == "array" and length > 0)
      and .preparation.required_stages == [
        "block_parse",
        "transaction_facts",
        "compact_artifacts",
        "block_replay",
        "commitment_extract",
        "position",
        "tree_hashing_append",
        "tree_hashing_checkpoint"
      ]
      and (if .preparation.matched == true then
            (.preparation.missing_in_postgres | length == 0)
            and (.preparation.missing_in_rocksdb | length == 0)
            and arm_matches_rocksdb(.preparation)
          else true end))
    and (.timings.completion_seconds | type == "number" and . >= 0)
    and close_to(
      .build_comparison.canonical_seconds + .build_comparison.wallet_seconds;
      .timings.bulk_build_seconds + .timings.durable_checkpoint_seconds
    )
    and close_to(
      .build_comparison.publication_seconds;
      .timings.post_build_vacuum_seconds + .timings.completion_seconds
    )
    and close_to(
      .build_comparison.canonical_seconds + .build_comparison.wallet_seconds + .build_comparison.publication_seconds;
      .build_comparison.combined_seconds
    )
    and close_to(
      .build_comparison.excluded_postgres_fresh_validation_seconds;
      .timings.fresh_validation_seconds
    )
    and close_to(
      .build_comparison.validated_combined_seconds;
      .build_comparison.combined_seconds + .timings.fresh_validation_seconds
    )
    and .build_comparison.validated_gate_statistic == "combined-seconds-with-validation"
    and .adr0004_gate_evaluation.validated_build_gate_statistic == .build_comparison.validated_gate_statistic
    and (.build_comparison
      | if .excluded_rocksdb_wallet_cold_validation_seconds == null then
          [.rocksdb_canonical_seconds, .rocksdb_wallet_seconds, .rocksdb_combined_seconds,
           .rocksdb_validated_combined_seconds] | all(.[]; . == null)
        else
          ([.excluded_rocksdb_wallet_cold_validation_seconds, .rocksdb_canonical_seconds,
            .rocksdb_wallet_seconds, .rocksdb_combined_seconds, .rocksdb_validated_combined_seconds]
            | all(.[]; type == "number" and . >= 0))
          and close_to(.rocksdb_validated_combined_seconds;
            .rocksdb_combined_seconds + .excluded_rocksdb_wallet_cold_validation_seconds)
        end)
    and (.build_comparison
      | ratio_of(.canonical_ratio; .canonical_seconds; .rocksdb_canonical_seconds)
      and ratio_of(.wallet_ratio; .wallet_seconds; .rocksdb_wallet_seconds)
      and ratio_of(.combined_ratio; .combined_seconds; .rocksdb_combined_seconds)
      and ratio_of(.validated_combined_ratio; .validated_combined_seconds; .rocksdb_validated_combined_seconds))
    and close_to(
      .build_comparison.wallet_seconds;
      .timings.wallet_projection_seconds + .timings.wallet_copy_seconds + .timings.wallet_finalize_seconds
    )
    and (.size_comparison
      | .gate_statistic == "combined-relations-plus-recovery-wal-bytes"
      and .wallet_comparison_provisional == true)
    and .size_comparison.total_bytes_without_wal == .footprint.total_storage_bytes
    and .size_comparison.recovery_wal_bytes == .footprint.recovery_wal_bytes
    and .size_comparison.total_bytes_with_recovery_wal == .footprint.total_storage_bytes_with_recovery_wal
    and .size_comparison.pg_wal_directory_bytes == .footprint.pg_wal_directory_bytes
    and .size_comparison.total_bytes_with_pg_wal_directory
      == (if .footprint.pg_wal_directory_bytes == null then null
          else .footprint.total_storage_bytes + .footprint.pg_wal_directory_bytes end)
    and .size_comparison.pg_wal_directory_gate_statistic == "combined-relations-plus-pg-wal-directory-bytes"
    and .adr0004_gate_evaluation.pg_wal_directory_storage_gate_statistic == .size_comparison.pg_wal_directory_gate_statistic
    and ([[.adr0004_gate_evaluation.build_time_ratio_vs_rocksdb, .adr0004_gate_evaluation.build_time_gate_passed, 4],
          [.adr0004_gate_evaluation.build_time_with_validation_ratio_vs_rocksdb,
           .adr0004_gate_evaluation.build_time_with_validation_gate_passed, 4],
          [.adr0004_gate_evaluation.storage_size_ratio_vs_rocksdb, .adr0004_gate_evaluation.storage_size_gate_passed, 2],
          [.adr0004_gate_evaluation.storage_size_with_pg_wal_directory_ratio_vs_rocksdb,
           .adr0004_gate_evaluation.storage_size_with_pg_wal_directory_gate_passed, 2]]
      | all(.[]; if .[0] == null then .[1] == null else (.[0] | type == "number" and . > 0) and .[1] == (.[0] < .[2]) end))
    and .adr0004_gate_evaluation.build_gate_statistic == .build_comparison.gate_statistic
    and .adr0004_gate_evaluation.storage_gate_statistic == .size_comparison.gate_statistic
    and .adr0004_gate_evaluation.build_time_gate_provisional == .build_comparison.wallet_comparison_provisional
    and .adr0004_gate_evaluation.storage_size_gate_provisional == .size_comparison.wallet_comparison_provisional
    and (
      if .adr0004_gate_evaluation.all_baseline_gates_passed == true then
        .adr0004_gate_evaluation.build_time_gate_provisional == false
        and .adr0004_gate_evaluation.storage_size_gate_provisional == false
      else true end
    )
    and (
      if [.adr0004_gate_evaluation.build_time_ratio_vs_rocksdb, .adr0004_gate_evaluation.build_time_gate_passed,
          .adr0004_gate_evaluation.build_time_with_validation_ratio_vs_rocksdb,
          .adr0004_gate_evaluation.build_time_with_validation_gate_passed,
          .adr0004_gate_evaluation.storage_size_ratio_vs_rocksdb, .adr0004_gate_evaluation.storage_size_gate_passed,
          .adr0004_gate_evaluation.storage_size_with_pg_wal_directory_ratio_vs_rocksdb,
          .adr0004_gate_evaluation.storage_size_with_pg_wal_directory_gate_passed]
        | any(. != null) then
        .durable_checkpoint_performed == true
        and .attached_build == null
        and .configuration.tip_follow_block_count == 0
        and .configuration.bulk_block_count == .configuration.total_block_count
      else true end
    )
    and (
      if .adr0004_gate_evaluation.build_time_ratio_vs_rocksdb != null
        or .adr0004_gate_evaluation.build_time_gate_passed != null then
        .build_comparison.preparation.matched == true
        and .build_comparison.rocksdb_canonical_publication_mode == "trusted-fresh"
        and (.adr0004_gate_evaluation.build_time_ratio_vs_rocksdb | type == "number" and . > 0)
        and .adr0004_gate_evaluation.build_time_ratio_vs_rocksdb == .build_comparison.combined_ratio
        and .adr0004_gate_evaluation.build_time_gate_passed
          == (.adr0004_gate_evaluation.build_time_ratio_vs_rocksdb < 4)
        and .adr0004_gate_evaluation.build_time_with_validation_ratio_vs_rocksdb
          == .build_comparison.validated_combined_ratio
        and (.adr0004_gate_evaluation.build_time_with_validation_ratio_vs_rocksdb | type == "number" and . > 0)
      else true end
    )
    and (
      if .adr0004_gate_evaluation.storage_size_ratio_vs_rocksdb != null
        or .adr0004_gate_evaluation.storage_size_gate_passed != null then
        .footprint.recovery_wal_bytes != null
        and (.adr0004_gate_evaluation.storage_size_ratio_vs_rocksdb | type == "number" and . > 0)
        and .adr0004_gate_evaluation.storage_size_ratio_vs_rocksdb == .size_comparison.combined_ratio_with_wal
        and .adr0004_gate_evaluation.storage_size_with_pg_wal_directory_ratio_vs_rocksdb
          == .size_comparison.combined_ratio_with_pg_wal_directory
        and .adr0004_gate_evaluation.storage_size_gate_passed
          == (.adr0004_gate_evaluation.storage_size_ratio_vs_rocksdb < 2)
      else true end
    )
    and (.reader_workload.ready_workers | type == "number" and . >= 0)
    and (.reader_workload.ready_workers <= .configuration.concurrent_readers)
    and (.reader_workload.overlapping_workers | type == "number" and . >= 0)
    and (.reader_workload.overlapping_workers <= .reader_workload.ready_workers)
    and (.reader_workload.per_reader_blocks_per_second_mean | type == "number" and . >= 0)
    and (.reader_workload.per_reader_bytes_per_second_mean | type == "number" and . >= 0)
    and (.tip_follow.uncontended_commit_latencies_ms.sample_count | type == "number" and . >= 0)
    and slowest_commits_consistent(.tip_follow.uncontended_commit_latencies_ms; .tip_follow.uncontended_slowest_commits)
    and slowest_commits_consistent(.tip_follow.contended_commit_latencies_ms; .tip_follow.contended_slowest_commits)
    and (.tip_follow.contended_commit_latencies_ms.sample_count | type == "number" and . >= 0)
    and (.tip_follow.uncontended_commit_latencies_ms.max_ms | type == "number" and . >= 0)
    and (.tip_follow.contended_commit_latencies_ms.max_ms | type == "number" and . >= 0)
    and tip_phases_consistent
    and .tip_follow.mempool_admits
      == (.configuration.mempool_churn_txs_per_block
        * (.tip_follow.uncontended_commit_latencies_ms.sample_count
          + .tip_follow.contended_commit_latencies_ms.sample_count))
    and (.configuration.mempool_churn_txs_per_block | type == "number" and . >= 0)
    and (.configuration.min_commit_samples_per_phase | type == "number" and . >= 1)
    and .adr0004_gate_evaluation.uncontended_tip_commit_under_2s
      == phase_commit_verdict(.tip_follow.uncontended_commit_latencies_ms; false)
    and .adr0004_gate_evaluation.contended_tip_commit_under_2s
      == phase_commit_verdict(.tip_follow.contended_commit_latencies_ms; true)
    and .adr0004_gate_evaluation.tip_commit_latency_under_2s
      == overall_commit_verdict(.adr0004_gate_evaluation.uncontended_tip_commit_under_2s;
        .adr0004_gate_evaluation.contended_tip_commit_under_2s)
    and (
      if .configuration.reader_mode == "pgbouncer-transaction" then
        (.pooled_reader_clients | type == "object")
        and covers_readers(.pooled_reader_clients.contended_phase;
          (if .configuration.concurrent_readers > 0
              and .tip_follow.contended_commit_latencies_ms.sample_count > 0
            then .configuration.concurrent_readers else null end))
        and covers_readers(.pooled_reader_clients.range_streaming; .range_streaming.reader_count)
      else .pooled_reader_clients == null end
    )
    and (if .adr0004_gate_evaluation.tip_commit_latency_under_2s == true then .tip_follow.uncontended_commit_latencies_ms.sample_count > 0 and .tip_follow.contended_commit_latencies_ms.sample_count > 0 and .tip_follow.uncontended_commit_latencies_ms.max_ms < 2000 and .tip_follow.contended_commit_latencies_ms.max_ms < 2000 else true end)
    and (if .configuration.concurrent_readers > 0 then .reader_workload.ready_workers == .configuration.concurrent_readers and .reader_workload.overlapping_workers == .configuration.concurrent_readers and .reader_workload.completed_transactions > 0 and .reader_workload.per_reader_blocks_per_second_mean > 0 else true end)
    and (if .adr0004_gate_evaluation.build_time_ratio_vs_rocksdb != null or .adr0004_gate_evaluation.build_time_gate_passed != null then .configuration.tip_follow_block_count == 0 and .configuration.bulk_block_count == .configuration.total_block_count else true end)
    and (
      if (.provenance.runner.cpu_limit_cores != null or .runtime_evidence.client_cpu_limit_cores != null or .runtime_evidence.database_cpu_limit_cores != null or .runtime_evidence.pooler_cpu_limit_cores != null) then
        (.provenance.runner.cpu_limit_cores | type == "number" and . > 0)
        and (.runtime_evidence.client_cpu_limit_cores | type == "number" and . > 0)
        and (.runtime_evidence.database_cpu_limit_cores | type == "number" and . > 0)
        and (if .configuration.reader_mode == "pgbouncer-transaction" then
              (.runtime_evidence.pooler_cpu_limit_cores | type == "number" and . > 0)
              and (((.runtime_evidence.client_cpu_limit_cores + .runtime_evidence.database_cpu_limit_cores + .runtime_evidence.pooler_cpu_limit_cores) - .provenance.runner.cpu_limit_cores) | fabs <= 0.000001)
            else
              .runtime_evidence.pooler_cpu_limit_cores == null
              and (((.runtime_evidence.client_cpu_limit_cores + .runtime_evidence.database_cpu_limit_cores) - .provenance.runner.cpu_limit_cores) | fabs <= 0.000001)
            end)
      else true end
    )
    and (
      if (.provenance.runner.memory_limit_bytes != null or .runtime_evidence.client_memory_limit_bytes != null or .runtime_evidence.database_memory_limit_bytes != null or .runtime_evidence.pooler_memory_limit_bytes != null) then
        (.provenance.runner.memory_limit_bytes | type == "number" and . > 0)
        and (.runtime_evidence.client_memory_limit_bytes | type == "number" and . > 0)
        and (.runtime_evidence.database_memory_limit_bytes | type == "number" and . > 0)
        and (if .configuration.reader_mode == "pgbouncer-transaction" then
              (.runtime_evidence.pooler_memory_limit_bytes | type == "number" and . > 0)
              and (.runtime_evidence.client_memory_limit_bytes + .runtime_evidence.database_memory_limit_bytes + .runtime_evidence.pooler_memory_limit_bytes) == .provenance.runner.memory_limit_bytes
            else
              .runtime_evidence.pooler_memory_limit_bytes == null
              and (.runtime_evidence.client_memory_limit_bytes + .runtime_evidence.database_memory_limit_bytes) == .provenance.runner.memory_limit_bytes
            end)
      else true end
    )
    and .adr0004_gate_evaluation.max_segment_bytes_respected == true
    and .adr0004_gate_evaluation.live_tail_bounded == true
    and .adr0004_gate_evaluation.concurrent_readers_zero_errors == true
  ' "$report_path" >/dev/null || fail "postgres-segmented-storage report contract validation failed: $report_path"
  cat "$report_path"
}

# Checks one segmented campaign as a whole: every trial ran the same RocksDB
# baselines, PostgreSQL builds, and attach configurations from the same
# fixtures, binary, images, settings, and resource envelopes, without
# overlapping runs. The PostgreSQL client and database containers together
# get the CPU and memory limits of the RocksDB container, and the pooler runs
# beside them in its own fixed envelope. A PostgreSQL run reads its trial's
# RocksDB reports, so the
# RocksDB baselines run first; the first PostgreSQL version built alternates
# between trials. Every attach run streams its build's range at its reader
# count, and every reader count runs both directly and through the pooler.
# Prints each ADR-0004 Decision 7 gate's values and verdict.
segmented_campaign_program='
  def immutable_image:
    type == "string"
    and test("(^sha256:|@sha256:)[0-9A-Fa-f]{64}$")
    and ((capture("sha256:(?<digest>[0-9A-Fa-f]{64})$").digest | test("^0+$")) | not);
  def revision: .report.provenance.software_revision;
  def build_fixture_digest:
    if .role == "rocksdb-build" then .report.source.fixture_manifest_sha256
    elif .role == "rocksdb-streaming" then .report.fixture_manifest_digest_sha256
    elif .role == "postgres-build" then .report.fixture.digest_sha256
    else .report.attached_build.build_fixture_manifest_sha256 end;
  # The stored raw-blob set each role records: the RocksDB build and stream
  # name their retention, and a PostgreSQL run whether it kept full blocks.
  def raw_blob_retention:
    if .role == "rocksdb-build" then .report.resource_limits.raw_blob_retention
    elif .role == "rocksdb-streaming" then .report.raw_blob_retention
    elif .report.configuration.full_blocks == true then "all"
    elif .report.configuration.full_blocks == false then "none"
    else null end;
  def major: .report.server_settings.server_version_number / 10000 | floor;
  def started: .report.provenance.run.started_at_unix_millis;
  def completed: .report.provenance.run.completed_at_unix_millis;
  def stream_readers: .report.range_streaming.reader_count;
  def attach_config: [major, .report.configuration.reader_mode, .report.configuration.concurrent_readers];
  def rocksdb_envelope: [.report.provenance.runner.cpu_limit_cores, .report.provenance.runner.memory_limit_bytes];
  def client_envelope: [.report.runtime_evidence.client_cpu_limit_cores, .report.runtime_evidence.client_memory_limit_bytes];
  def database_envelope: [.report.runtime_evidence.database_cpu_limit_cores, .report.runtime_evidence.database_memory_limit_bytes];
  def pooler_envelope: [.report.runtime_evidence.pooler_cpu_limit_cores, .report.runtime_evidence.pooler_memory_limit_bytes];
  def runner_net_of_pooler:
    [.report.provenance.runner.cpu_limit_cores - (.report.runtime_evidence.pooler_cpu_limit_cores // 0),
     .report.provenance.runner.memory_limit_bytes - (.report.runtime_evidence.pooler_memory_limit_bytes // 0)];
  def arm_envelope:
    [.report.runtime_evidence.client_cpu_limit_cores + .report.runtime_evidence.database_cpu_limit_cores,
     .report.runtime_evidence.client_memory_limit_bytes + .report.runtime_evidence.database_memory_limit_bytes];
  def same_envelope($other): ((.[0] - $other[0]) | fabs) <= 0.000001 and .[1] == $other[1];
  def limited: all(.[]; type == "number" and . > 0);
  def verdict(passed; provisional):
    if any(.[]; passed == false) then "miss"
    elif all(.[]; passed == true) | not then "unmeasured"
    elif any(.[]; provisional) then "provisional-pass"
    else "pass" end;
  def check(condition; message): if condition then empty else message end;
  def host: .report.provenance.runner.host_id;
  def corpus_range:
    if .role == "rocksdb-build" then
      [.report.canonical_storage_ready.first_retained_block.height, .report.canonical_storage_ready.visible_tip.height]
    elif .role == "rocksdb-streaming" then
      [.report.ready_fence.first_retained_height, .report.ready_fence.visible_tip_height]
    elif .role == "postgres-build" then [.report.validation.first_height, .report.validation.tip_height]
    else [.report.attached_build.build_first_height, .report.attached_build.build_tip_height] end;
  def committed_samples:
    .report.tip_follow.uncontended_commit_latencies_ms.sample_count
    + .report.tip_follow.contended_commit_latencies_ms.sample_count;
  def ratio_matches($claimed; $numerator; $denominator):
    ($denominator | type == "number" and . > 0)
    and ($numerator | type == "number")
    and ($claimed | type == "number")
    and close_to($claimed; $numerator / $denominator);
  def lifecycle_denominators:
    .phase_durations as $p
    | .wallet_storage_ready.phase_durations.cold_validation_seconds as $cold
    | {
        canonical: ($p.source_discovery_seconds + $p.canonical_store_initialization_seconds
          + $p.canonical_source_load_seconds + $p.canonical_cold_validation_seconds
          + $p.canonical_ready_publication_seconds + $p.canonical_cold_reopen_seconds),
        wallet: ($p.wallet_build_seconds - $cold + $p.final_cold_reopen_seconds),
        combined: ($p.total_seconds - $cold),
        validated: $p.total_seconds,
        cold: $cold,
        canonical_bytes: (.canonical_storage_ready.physical_store_bytes - .canonical_storage_ready.wal_file_bytes),
        wallet_bytes: (.wallet_storage_ready.physical_store_bytes - .wallet_storage_ready.wal_file_bytes),
        wal_bytes: (.canonical_storage_ready.wal_file_bytes + .wallet_storage_ready.wal_file_bytes),
        bytes_with_wal: (.canonical_storage_ready.physical_store_bytes + .wallet_storage_ready.physical_store_bytes)
      };
  # Recomputes a PostgreSQL build report'"'"'s build and size ratios from its
  # trial'"'"'s RocksDB lifecycle report instead of trusting the claimed values.
  def build_ratio_errors($lifecycle):
    ($lifecycle | lifecycle_denominators) as $rocksdb
    | .report.build_comparison as $build
    | .report.size_comparison as $size
    | .report.adr0004_gate_evaluation as $gate
    | [
        check(close_to($build.rocksdb_canonical_seconds; $rocksdb.canonical)
            and close_to($build.rocksdb_wallet_seconds; $rocksdb.wallet)
            and close_to($build.rocksdb_combined_seconds; $rocksdb.combined)
            and close_to($build.rocksdb_validated_combined_seconds; $rocksdb.validated)
            and close_to($build.excluded_rocksdb_wallet_cold_validation_seconds; $rocksdb.cold);
          "\(.path) records RocksDB canonical, wallet, or combined build seconds other than its trial lifecycle report"),
        check(ratio_matches($build.canonical_ratio; $build.canonical_seconds; $rocksdb.canonical)
            and ratio_matches($build.wallet_ratio; $build.wallet_seconds; $rocksdb.wallet)
            and ratio_matches($build.combined_ratio; $build.combined_seconds; $rocksdb.combined)
            and ratio_matches($build.validated_combined_ratio; $build.validated_combined_seconds; $rocksdb.validated)
            and $gate.build_time_ratio_vs_rocksdb == $build.combined_ratio
            and $gate.build_time_with_validation_ratio_vs_rocksdb == $build.validated_combined_ratio;
          "\(.path) claims build ratios that its trial lifecycle report does not give"),
        check($size.rocksdb_canonical_bytes == $rocksdb.canonical_bytes
            and $size.rocksdb_wallet_bytes == $rocksdb.wallet_bytes
            and $size.rocksdb_wal_bytes == $rocksdb.wal_bytes
            and $size.rocksdb_total_bytes_with_wal == $rocksdb.bytes_with_wal;
          "\(.path) records RocksDB store bytes other than its trial lifecycle report"),
        check(ratio_matches($size.canonical_ratio; $size.canonical_bytes; $rocksdb.canonical_bytes)
            and ratio_matches($size.wallet_ratio; $size.wallet_bytes; $rocksdb.wallet_bytes)
            and ratio_matches($size.combined_ratio_without_wal; $size.total_bytes_without_wal;
              $rocksdb.canonical_bytes + $rocksdb.wallet_bytes)
            and ratio_matches($size.combined_ratio_with_wal; $size.total_bytes_with_recovery_wal; $rocksdb.bytes_with_wal)
            and $gate.storage_size_ratio_vs_rocksdb == $size.combined_ratio_with_wal
            and (if $size.total_bytes_with_pg_wal_directory == null then $size.combined_ratio_with_pg_wal_directory == null
                 else ratio_matches($size.combined_ratio_with_pg_wal_directory;
                   $size.total_bytes_with_pg_wal_directory; $rocksdb.bytes_with_wal) end)
            and $gate.storage_size_with_pg_wal_directory_ratio_vs_rocksdb == $size.combined_ratio_with_pg_wal_directory;
          "\(.path) claims size ratios that its trial lifecycle store bytes do not give")
      ];
  # Recomputes a PostgreSQL stream'"'"'s comparison from the linked RocksDB
  # stream report: the same range, readers, chunks, and output digest, and
  # rates whose ratio is the claimed one.
  def streaming_ratio_errors($stream):
    .report.range_streaming as $postgres
    | ($stream.report.range_streaming) as $rocksdb
    | .report.adr0004_gate_evaluation as $gate
    | [
        check([$rocksdb.start_height, $rocksdb.end_height, $rocksdb.block_count, $rocksdb.reader_count, $rocksdb.chunk_blocks]
            == [$postgres.start_height, $postgres.end_height, $postgres.block_count, $postgres.reader_count, $postgres.chunk_blocks];
          "\(.path) streamed another range, reader count, or chunk size than its RocksDB stream"),
        check(($rocksdb.output.digest_sha256 | type == "string")
            and $rocksdb.output.digest_sha256 == $postgres.output.digest_sha256
            and $rocksdb.output.block_count == $postgres.output.block_count;
          "\(.path) returned other blocks than its RocksDB stream"),
        check(($rocksdb.readers | type == "array" and length == $rocksdb.reader_count)
            and close_to($rocksdb.per_reader_blocks_per_second_mean;
              ([$rocksdb.readers[].blocks_per_second] | add) / $rocksdb.reader_count);
          "\($stream.path) reports a per-reader mean that its readers do not give"),
        check(ratio_matches($gate.streaming_throughput_ratio_vs_rocksdb;
              $postgres.per_reader_blocks_per_second_mean; $rocksdb.per_reader_blocks_per_second_mean)
            and ratio_matches($gate.streaming_bytes_ratio_vs_rocksdb;
              $postgres.per_reader_bytes_per_second_mean; $rocksdb.per_reader_bytes_per_second_mean)
            and close_to($gate.rocksdb_streaming_blocks_per_second; $rocksdb.per_reader_blocks_per_second_mean)
            and $gate.streaming_throughput_gate_passed == ($gate.streaming_throughput_ratio_vs_rocksdb >= 0.5);
          "\(.path) claims a streaming ratio that its RocksDB stream rates do not give"),
        check(.report.streaming_comparison.rocksdb_cache_treatment == $stream.report.range_streaming_cache_treatment
            and .report.streaming_comparison.rocksdb_page_cache_eviction == $stream.report.page_cache_eviction
            and .report.streaming_comparison.rocksdb_cpu_limit_cores == $stream.report.provenance.runner.cpu_limit_cores
            and .report.streaming_comparison.rocksdb_memory_limit_bytes == $stream.report.provenance.runner.memory_limit_bytes;
          "\(.path) records another RocksDB cache treatment or envelope than its RocksDB stream")
      ];
  # Checks a RocksDB stream on its own before its rates become denominators:
  # the stored set and fixture it names, a range that ends at its READY tip,
  # and readers whose blocks, bytes, and elapsed seconds give its rates.
  def rocksdb_stream_errors:
    .report as $stream
    | [
        check(($stream.fixture_manifest_digest_sha256 | lowercase_sha256)
            and ($stream.raw_blob_retention == "none" or $stream.raw_blob_retention == "all")
            and ($stream.ready_fence.visible_tip_height | type == "number")
            and ($stream.range_streaming | range_streaming_consistent($stream.ready_fence.visible_tip_height));
          "\(.path) is not an internally consistent RocksDB stream: its range must end at its READY tip, and its readers and rates must agree with their blocks, bytes, and elapsed seconds")
      ];
  def role_matches:
    if .role == "rocksdb-build" then
      .report.measurement_kind == "rocksdb-storage-lifecycle"
      and .report.report_format_version == 2
      and .report.source.family == "canonical-fixture"
      and .report.resource_limits.canonical_publication_mode == "trusted-fresh"
      and .report.provenance.run.trial_id == .trial_id
    elif .role == "rocksdb-streaming" then
      .report.contract_identity == "rocksdb-compact-block-range"
      and .report.report_format_version == 5
      and .report.mode == "range-streaming"
      and .report.range_streaming != null
      and .report.range_streaming_cache_treatment == "warm-after-full-read"
      and .report.page_cache_eviction == "not-requested"
      and .report.software_revision == .report.provenance.software_revision
      and .report.provenance.run.trial_id == .trial_id
    elif .role == "postgres-build" then
      .report.configuration.run_kind == "build"
      and .report.configuration.tip_follow_block_count == 0
      and .report.provenance.run.trial_id == .trial_id
    else
      .report.configuration.run_kind == "attach"
      and .report.provenance.run.trial_id == .trial_id
    end;
  . as $entries
  | ($entries | map(select(.role | startswith("postgres")))) as $postgres
  | ($entries | map(select(.role | startswith("rocksdb")))) as $rocksdb
  | ($entries | map(.trial_id) | unique) as $trial_ids
  | [$trial_ids[] as $trial | {
      trial_id: $trial,
      rocksdb_builds: [$entries[] | select(.trial_id == $trial and .role == "rocksdb-build")],
      rocksdb_streams: [$entries[] | select(.trial_id == $trial and .role == "rocksdb-streaming")],
      builds: [$entries[] | select(.trial_id == $trial and .role == "postgres-build")],
      attaches: [$entries[] | select(.trial_id == $trial and .role == "postgres-attach")]
    }] as $trials
  | ($matrix.postgres_majors | sort) as $majors
  | ($matrix.reader_counts | sort) as $reader_counts
  | ([$majors[] as $m | ("direct", "pgbouncer-transaction") as $mode | $reader_counts[] as $r | [$m, $mode, $r]]
      | sort) as $expected_attaches
  | ($entries | group_by(host)) as $hosts
  | [
      check(($trial_ids | length) >= $matrix.minimum_trials; "the matrix requires at least \($matrix.minimum_trials) trials; found \($trial_ids | length)"),
      ($trials[] | select((.builds | map(major) | sort) != $majors)
        | "trial \(.trial_id) must build PostgreSQL \($majors | map(tostring) | join(" and ")), once each"),
      ($trials[] | select((.attaches | map(attach_config) | sort) != $expected_attaches)
        | "trial \(.trial_id) must attach once per PostgreSQL version, reader mode, and reader count of the matrix"),
      ($trials[] | select((.rocksdb_streams | map(stream_readers) | sort) != $reader_counts)
        | "trial \(.trial_id) must stream RocksDB once at each matrix reader count"),
      ($entries[] | select(corpus_range != [$matrix.build_first_height, $matrix.build_tip_height])
        | "\(.path) covers heights \(corpus_range | map(tostring) | join("..=")), not the declared corpus \($matrix.build_first_height)..=\($matrix.build_tip_height)"),
      ($entries[] | select(.role == "rocksdb-streaming" or .role == "postgres-attach")
        | select(.report.range_streaming.start_height != $matrix.streaming_start_height
          or .report.range_streaming.end_height != $matrix.build_tip_height)
        | "\(.path) does not stream from the declared start height \($matrix.streaming_start_height) to the corpus tip"),
      ($entries[] | select(.role == "postgres-attach")
        | select(.report.configuration.min_commit_samples_per_phase != $matrix.commit_samples_per_phase
          or .report.tip_follow.uncontended_commit_latencies_ms.sample_count < $matrix.commit_samples_per_phase
          or .report.tip_follow.contended_commit_latencies_ms.sample_count < $matrix.commit_samples_per_phase
          or .report.adr0004_gate_evaluation.uncontended_tip_commit_under_2s == null
          or .report.adr0004_gate_evaluation.contended_tip_commit_under_2s == null)
        | "\(.path) must judge both tip phases on the pinned \($matrix.commit_samples_per_phase) commits per phase"),
      ($entries[] | select(.role == "postgres-attach")
        | select(.report.configuration.mempool_churn_txs_per_block != $matrix.mempool_churn_txs_per_block
          or .report.tip_follow.mempool_admits != ($matrix.mempool_churn_txs_per_block * committed_samples))
        | "\(.path) must admit the declared \($matrix.mempool_churn_txs_per_block) mempool transactions with every tip commit"),
      ($entries[] | select(.role == "postgres-attach" and .report.configuration.tip_phase_layout != $matrix.tip_phase_layout)
        | "\(.path) uses the \(.report.configuration.tip_phase_layout) tip phase layout, not the declared \($matrix.tip_phase_layout)"),
      check(all($entries[]; host | type == "string" and test("^[[:alnum:]][[:alnum:]._-]*$"));
        "every report must name the host that ran it in provenance.runner.host_id"),
      ($trials[] | select(([.rocksdb_builds[], .rocksdb_streams[], .builds[], .attaches[] | host] | unique | length) != 1)
        | "trial \(.trial_id) must run all of its reports on one host"),
      ($hosts[] | select(([.[] | [.report.provenance.runner.id, .report.provenance.runner.storage_class]] | unique | length) != 1)
        | "host \(.[0] | host) must keep one runner identity and storage class"),
      ($hosts[] | sort_by(started) | . as $ordered | range(1; length) as $i
        | select(($ordered[$i] | started) < ($ordered[$i - 1] | completed))
        | "\($ordered[$i].path) overlaps the run before it on host \($ordered[$i] | host)"),
      check(([$entries[] | select(.role == "rocksdb-streaming") | .report.host_cpu_model] | unique | length) == 1
          and (first($entries[] | select(.role == "rocksdb-streaming") | .report.host_cpu_model) | type == "string");
        "every RocksDB stream must observe the same host CPU model"),
      ($trials[] | (.rocksdb_builds[0] // null) as $lifecycle | .builds[]
        | select($lifecycle != null) | build_ratio_errors($lifecycle.report)[]),
      ($entries[] | select(.role == "rocksdb-streaming") | rocksdb_stream_errors[]),
      ($trials[] | . as $trial | ((.builds + .attaches)[] | select(.report.range_streaming != null))
        | stream_readers as $readers
        | (first($trial.rocksdb_streams[] | select(stream_readers == $readers)) // null) as $stream
        | select($stream != null and .report.baseline_reports.rocksdb_streaming_report_sha256 == $stream.sha256)
        | streaming_ratio_errors($stream)[]),
      check(($entries | map(.path) | unique | length) == ($entries | length); "every ledger row must reference a distinct report"),
      check(($entries | map(.sha256) | unique | length) == ($entries | length); "copied or byte-identical reports cannot be distinct evidence"),
      ($entries[] | select(role_matches | not) | "\(.path) is not a \(.role) report of trial \(.trial_id)"),
      check(($trial_ids | length) >= 3; "at least three trials are required; found \($trial_ids | length)"),
      ($trials[] | select((.rocksdb_builds | length) != 1 or (.rocksdb_streams | length) == 0)
        | "trial \(.trial_id) needs exactly one rocksdb-build and at least one rocksdb-streaming report"),
      ($trials[] | select((.rocksdb_streams | map(stream_readers) | unique | length) != (.rocksdb_streams | length))
        | "trial \(.trial_id) repeats a rocksdb-streaming reader count"),
      ($trials[] | select((.builds | map(major) | unique | length) != (.builds | length))
        | "trial \(.trial_id) has more than one postgres-build per PostgreSQL major version"),
      ($trials[] | select((.attaches | map(attach_config) | unique | length) != (.attaches | length))
        | "trial \(.trial_id) repeats an attach configuration"),
      check(($trials | map(.builds | map(major) | sort) | unique | length) == 1; "every trial must build the same PostgreSQL major versions"),
      check(($trials | map(.attaches | map(attach_config) | sort) | unique | length) == 1; "every trial must run the same attach configurations"),
      check(($trials | map(.rocksdb_streams | map(stream_readers) | sort) | unique | length) == 1; "every trial must stream RocksDB at the same reader counts"),
      check(($trials[0].attaches | length) > 0; "a campaign needs attach runs"),
      ($trials[0].attaches | map(attach_config) | group_by([.[0], .[2]])[]
        | select((map(.[1]) | sort) != ["direct", "pgbouncer-transaction"])
        | "PostgreSQL \(.[0][0]) with \(.[0][2]) readers must run once directly and once through pgbouncer-transaction"),
      ($trials[] | . as $trial | .attaches[]
        | select((major) as $m | ($trial.builds | map(major) | index($m)) == null)
        | "\(.path) attaches to a PostgreSQL major version its trial did not build"),
      ($trials[] | . as $trial | .attaches[] | (major) as $m
        | select(.report.configuration.build_recorded_at_unix_micros
          != ([$trial.builds[] | select(major == $m) | .report.configuration.build_recorded_at_unix_micros] | first))
        | "\(.path) did not continue its trial PostgreSQL \($m) build"),
      check(([$entries[] | revision] | unique | length) == 1 and ($entries[0] | revision | type == "string" and test("^([0-9a-f]{40}|[0-9a-f]{64})$")); "every report must share one full software revision"),
      check(([$entries[] | .report.provenance.image_reference] | unique | length) == 1 and ($entries[0].report.provenance.image_reference | immutable_image); "every report must share one immutable benchmark image"),
      check(([$entries[] | [.report.provenance.runner.id, .report.provenance.runner.storage_class]] | unique | length) == 1 and ($entries[0].report.provenance.runner.id | type == "string"); "every report must share one runner and storage class"),
      check(([$rocksdb[] | rocksdb_envelope] | unique | length) == 1 and ($rocksdb[0] | rocksdb_envelope | limited); "every RocksDB report must record the same CPU and memory limits"),
      ($postgres[] | select((client_envelope | limited | not)
          or (arm_envelope | same_envelope($rocksdb[0] | rocksdb_envelope) | not)
          or (runner_net_of_pooler | same_envelope($rocksdb[0] | rocksdb_envelope) | not))
        | "\(.path) gives the PostgreSQL client and database together other CPU or memory limits than the RocksDB container"),
      check(([$postgres[] | client_envelope] | unique | length) == 1; "every PostgreSQL report must record the same client CPU and memory limits"),
      check(([$postgres[] | database_envelope] | unique | length) == 1 and ($postgres[0] | database_envelope | limited); "every PostgreSQL report must record the same database CPU and memory limits"),
      check(([$postgres[] | select(.report.configuration.reader_mode == "pgbouncer-transaction") | pooler_envelope] | unique | length) <= 1
        and all($postgres[] | select(.report.configuration.reader_mode == "pgbouncer-transaction"); pooler_envelope | limited);
        "every pooled run must record the same pooler CPU and memory limits"),
      check(([$entries[] | select(.role != "rocksdb-streaming") | .report.provenance.run.fixture_cache_policy] | unique | length) == 1
        and (($entries | map(select(.role != "rocksdb-streaming")))[0].report.provenance.run.fixture_cache_policy | . == "warm" or . == "cold");
        "the RocksDB build and every PostgreSQL run must record the same fixture cache policy"),
      check(([$entries[] | build_fixture_digest] | unique | length) == 1; "every build and attach must use the same build fixture"),
      check(([$entries[] | raw_blob_retention] | unique) as $retentions
          | $retentions == ["none"] or $retentions == ["all"];
        "the RocksDB build, every RocksDB stream, and every PostgreSQL run must store the same raw-blob set (raw-blob retention none without --full-blocks, all with it); found \([$entries[] | raw_blob_retention | tostring] | unique | join(", "))"),
      check(([$entries[] | select(.role == "postgres-attach") | .report.fixture.digest_sha256] | unique | length) <= 1; "every attach must replay the same tip fixture"),
      ($postgres | group_by(major)[] | select(([.[] | .report.runtime_evidence.database_image_reference] | unique | length) != 1 or (.[0].report.runtime_evidence.database_image_reference | immutable_image | not))
        | "PostgreSQL \(.[0] | major) reports must share one immutable database image"),
      ($postgres | group_by(major)[] | select(([.[] | .report.server_settings] | unique | length) != 1)
        | "PostgreSQL \(.[0] | major) reports must share identical server settings"),
      ($postgres[] | select(.report.configuration.reader_mode == "pgbouncer-transaction"
          and (.report.pooler_settings == null or (.report.runtime_evidence.pooler_image_reference | immutable_image | not)))
        | "\(.path) uses pgbouncer-transaction readers without recorded pooler settings and an immutable pooler image"),
      ($postgres[] | select(.report.configuration.reader_mode == "direct"
          and (.report.pooler_settings != null or .report.runtime_evidence.pooler_image_reference != null))
        | "\(.path) uses direct readers but records a pooler"),
      check(([$postgres[] | select(.report.configuration.reader_mode == "pgbouncer-transaction") | [.report.pooler_settings, .report.runtime_evidence.pooler_image_reference]] | unique | length) <= 1; "every pooled run must use the same pooler image and settings"),
      ($trials[] | . as $trial | .builds[]
        | select(.report.baseline_reports.rocksdb_build_report_sha256 != ($trial.rocksdb_builds[0].sha256 // null))
        | "\(.path) did not compare against its trial RocksDB build report"),
      ($trials[] | (.rocksdb_builds[0].report // null) as $lifecycle | .builds[]
        | select($lifecycle != null)
        | ($lifecycle.wallet_storage_ready.phase_durations.cold_validation_seconds) as $read_back
        | select(($read_back | type) != "number"
          or (.report.build_comparison.excluded_rocksdb_wallet_cold_validation_seconds | type) != "number"
          or (close_to(.report.build_comparison.excluded_rocksdb_wallet_cold_validation_seconds; $read_back) | not)
          or (close_to(.report.build_comparison.rocksdb_combined_seconds; $lifecycle.phase_durations.total_seconds - $read_back) | not))
        | "\(.path) does not divide by its trial RocksDB lifecycle time without the wallet cold validation"),
      ($trials[] | . as $trial | ((.builds + .attaches)[] | select(.report.range_streaming != null))
        | stream_readers as $readers
        | select(.report.baseline_reports.rocksdb_streaming_report_sha256
          != ([$trial.rocksdb_streams[] | select(stream_readers == $readers) | .sha256] | first))
        | "\(.path) did not compare its streaming against its trial RocksDB streaming report at the same reader count"),
      ($entries[] | select(.role == "postgres-build"
          and (.report.adr0004_gate_evaluation.build_time_ratio_vs_rocksdb == null
            or .report.adr0004_gate_evaluation.storage_size_ratio_vs_rocksdb == null
            or .report.adr0004_gate_evaluation.storage_size_with_pg_wal_directory_ratio_vs_rocksdb == null))
        | "\(.path) leaves the build or size gate unmeasured"),
      ($postgres[] | select(.report.footprint.pg_wal_directory_bytes | type != "number")
        | "\(.path) does not measure the pg_wal directory, which needs superuser or pg_monitor"),
      ($entries[] | select(.role == "postgres-attach"
          and (.report.adr0004_gate_evaluation.tip_commit_latency_under_2s == null
            or .report.adr0004_gate_evaluation.tip_commit_p99_distinct_from_max != true
            or .report.configuration.concurrent_readers == 0))
        | "\(.path) needs readers, a measured commit gate, and at least 100 samples per tip phase"),
      ($entries[] | select(.role == "postgres-attach"
          and (.report.range_streaming.reader_count != .report.configuration.concurrent_readers
            or .report.adr0004_gate_evaluation.streaming_throughput_ratio_vs_rocksdb == null))
        | "\(.path) must stream its build range at its reader count against a matched RocksDB baseline"),
      ($trials[] | . as $trial | .attaches[] | (major) as $m
        | select(started < ([$trial.builds[] | select(major == $m) | completed] | max // 0))
        | "\(.path) started before its trial built PostgreSQL \($m)"),
      ($trials[] | . as $trial | (.builds + .attaches)[]
        | select(started < ([$trial.rocksdb_builds[], $trial.rocksdb_streams[] | completed] | max // 0))
        | "\(.path) started before the RocksDB baselines of its trial finished"),
      ([$trials[] | select((.builds | length) > 1) | {
          trial_id,
          first_major: (.builds | min_by(started) | major)
        }] | sort_by(.trial_id) | . as $order | range(1; length) as $i
        | select($order[$i].first_major == $order[$i - 1].first_major)
        | "the first PostgreSQL version built must alternate between consecutive trial IDs; \($order[$i - 1].trial_id) and \($order[$i].trial_id) both start with PostgreSQL \($order[$i].first_major)")
    ] as $errors
  | if ($errors | length) > 0 then {errors: $errors}
    else {
      trial_count: ($trial_ids | length),
      matrix: $matrix,
      raw_blob_retention: ($entries[0] | raw_blob_retention),
      hosts: [$hosts[] | {
        host_id: (.[0] | host),
        runner_id: .[0].report.provenance.runner.id,
        storage_class: .[0].report.provenance.runner.storage_class,
        trials: (map(.trial_id) | unique)
      }],
      builds: [$postgres | map(select(.role == "postgres-build")) | group_by(major)[] | {
        postgres_major: (.[0] | major),
        build_time_ratios: map(.report.adr0004_gate_evaluation.build_time_ratio_vs_rocksdb),
        canonical_build_time_ratios: map(.report.build_comparison.canonical_ratio),
        build_time_verdict: (map(.report.adr0004_gate_evaluation)
          | verdict(.build_time_gate_passed; .build_time_gate_provisional)),
        build_time_with_validation_ratios: map(.report.adr0004_gate_evaluation.build_time_with_validation_ratio_vs_rocksdb),
        build_time_with_validation_verdict: (map(.report.adr0004_gate_evaluation)
          | verdict(.build_time_with_validation_gate_passed; .build_time_gate_provisional)),
        storage_size_ratios: map(.report.adr0004_gate_evaluation.storage_size_ratio_vs_rocksdb),
        storage_size_verdict: (map(.report.adr0004_gate_evaluation)
          | verdict(.storage_size_gate_passed; .storage_size_gate_provisional)),
        storage_size_with_pg_wal_directory_ratios:
          map(.report.adr0004_gate_evaluation.storage_size_with_pg_wal_directory_ratio_vs_rocksdb),
        storage_size_with_pg_wal_directory_verdict: (map(.report.adr0004_gate_evaluation)
          | verdict(.storage_size_with_pg_wal_directory_gate_passed; .storage_size_gate_provisional))
      }],
      attaches: [$postgres | map(select(.role == "postgres-attach")) | group_by(attach_config)[] | {
        postgres_major: (.[0] | major),
        reader_mode: .[0].report.configuration.reader_mode,
        concurrent_readers: .[0].report.configuration.concurrent_readers,
        max_commit_ms: map([.report.tip_follow.uncontended_commit_latencies_ms.max_ms, .report.tip_follow.contended_commit_latencies_ms.max_ms] | max),
        p99_commit_ms: map([.report.tip_follow.uncontended_commit_latencies_ms.p99_ms, .report.tip_follow.contended_commit_latencies_ms.p99_ms] | max),
        uncontended_max_commit_ms: map(.report.tip_follow.uncontended_commit_latencies_ms.max_ms),
        contended_max_commit_ms: map(.report.tip_follow.contended_commit_latencies_ms.max_ms),
        uncontended_tip_commit_verdict: (map(.report.adr0004_gate_evaluation)
          | verdict(.uncontended_tip_commit_under_2s; false)),
        contended_tip_commit_verdict: (map(.report.adr0004_gate_evaluation)
          | verdict(.contended_tip_commit_under_2s; false)),
        tip_commit_verdict: (map(.report.adr0004_gate_evaluation)
          | verdict(.tip_commit_latency_under_2s; false)),
        streaming_throughput_ratios: map(.report.adr0004_gate_evaluation.streaming_throughput_ratio_vs_rocksdb),
        streaming_throughput_verdict: (map(.report.adr0004_gate_evaluation)
          | verdict(.streaming_throughput_gate_passed; false))
      }]
    } end
'

# The matrix a segmented campaign declares before it runs: the PostgreSQL
# major versions, the reader counts every version runs directly and pooled,
# the build corpus, the streaming start height, the commits each tip phase
# needs, the mempool churn, the tip phase layout, and the minimum trials.
segmented_matrix_program='
  def count: type == "number" and . == floor;
  def unique_counts: type == "array" and length > 0 and all(.[]; count and . >= 1) and (unique | length) == length;
  (keys | sort) == ([
    "build_first_height", "build_tip_height", "commit_samples_per_phase", "mempool_churn_txs_per_block",
    "minimum_trials", "postgres_majors", "reader_counts", "streaming_start_height", "tip_phase_layout"
  ] | sort)
  and (.postgres_majors | unique_counts)
  and (.reader_counts | unique_counts)
  and (.build_first_height | count and . >= 0)
  and (.build_tip_height | count and . >= 0)
  and .build_first_height <= .build_tip_height
  and (.streaming_start_height | count)
  and .build_first_height <= .streaming_start_height and .streaming_start_height <= .build_tip_height
  and (.commit_samples_per_phase | count and . >= 100)
  and (.mempool_churn_txs_per_block | count and . >= 1)
  and (.tip_phase_layout == "split" or .tip_phase_layout == "replayed-on-copies")
  and (.minimum_trials | count and . >= 3)
'

validate_segmented_campaign() {
  local ledger_input="$1" matrix_input="$2"
  [[ -f "$ledger_input" ]] || fail "segmented ledger does not exist: $ledger_input"
  [[ -f "$matrix_input" ]] || fail "segmented campaign matrix does not exist: $matrix_input"
  jq -e "$segmented_matrix_program" "$matrix_input" >/dev/null 2>&1 \
    || fail "segmented campaign matrix must declare postgres_majors, reader_counts, build_first_height, build_tip_height, streaming_start_height, commit_samples_per_phase (at least 100), mempool_churn_txs_per_block (at least 1), tip_phase_layout, and minimum_trials (at least 3): $matrix_input"
  local ledger_directory
  ledger_directory="$(CDPATH='' cd -- "$(dirname -- "$ledger_input")" && pwd)"
  local expected_header=$'trial_id\trole\treport'
  [[ "$(sed -n '1p' "$ledger_input")" == "$expected_header" ]] \
    || fail "segmented ledger header must be: $expected_header"
  local entries
  entries="$(mktemp)"
  local line_number=1 trial_id role report extra report_path
  while IFS=$'\t' read -r trial_id role report extra; do
    line_number=$((line_number + 1))
    [[ -z "$extra" && -n "$trial_id" && -n "$role" && -n "$report" ]] \
      || fail "segmented ledger line $line_number must have exactly three nonempty columns"
    [[ "$trial_id" =~ ^[[:alnum:]][[:alnum:]._-]*$ ]] \
      || fail "segmented ledger line $line_number has an invalid trial ID"
    case "$role" in
      rocksdb-build | rocksdb-streaming | postgres-build | postgres-attach) ;;
      *) fail "segmented ledger line $line_number has unknown role $role" ;;
    esac
    case "$report" in
      /*) report_path="$report" ;;
      *) report_path="$ledger_directory/$report" ;;
    esac
    [[ -f "$report_path" ]] || fail "report does not exist: $report_path"
    report_path="$(realpath "$report_path")"
    case "$role" in
      postgres-*) validate_segmented_report "$report_path" >/dev/null ;;
      rocksdb-build)
        "$lifecycle_validator" --fixture-fed "$report_path" >/dev/null \
          || fail "rocksdb-build report does not satisfy the fixture-fed lifecycle contract: $report_path"
        ;;
      *) ;;
    esac
    jq -c \
      --arg trial_id "$trial_id" \
      --arg role "$role" \
      --arg path "$report_path" \
      --arg sha256 "$(artifact_sha256 "$report_path")" \
      '{trial_id: $trial_id, role: $role, path: $path, sha256: $sha256, report: .}' \
      "$report_path" >>"$entries" || fail "report is not JSON: $report_path"
  done < <(tail -n +2 "$ledger_input")
  [[ -s "$entries" ]] || fail "segmented ledger has no reports"
  local outcome
  outcome="$(jq -s --slurpfile matrix_file "$matrix_input" \
    "$range_streaming_definitions \$matrix_file[0] as \$matrix | $segmented_campaign_program" "$entries")" \
    || fail "could not evaluate the segmented ledger"
  rm -f "$entries"
  if jq -e 'has("errors")' <<<"$outcome" >/dev/null; then
    jq -r '.errors[]' <<<"$outcome" >&2
    fail "segmented campaign ledger rejected: $ledger_input"
  fi
  printf '%s\n' "$outcome"
}

artifact_sha256() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  else
    shasum -a 256 "$1" | awk '{print $1}'
  fi
}

if [[ "$#" -eq 2 && "$1" == "--segmented-report" ]]; then
  command -v jq >/dev/null 2>&1 || fail "jq is required"
  validate_segmented_report "$2"
  exit 0
fi

if [[ "$#" -ge 1 && "$1" == "--segmented-campaign" ]]; then
  [[ "$#" -eq 4 && "$3" == "--matrix" ]] \
    || fail "usage: $0 --segmented-campaign SEGMENTED_LEDGER.tsv --matrix SEGMENTED_MATRIX.json"
  command -v jq >/dev/null 2>&1 || fail "jq is required"
  command -v realpath >/dev/null 2>&1 || fail "realpath is required"
  validate_segmented_campaign "$2" "$4"
  exit 0
fi

if [[ "$#" -ne 1 ]]; then
  echo >&2 "usage: $0 CAMPAIGN_LEDGER.tsv | $0 --segmented-report SEGMENTED_REPORT.json | $0 --segmented-campaign SEGMENTED_LEDGER.tsv --matrix SEGMENTED_MATRIX.json"
  exit 2
fi
command -v jq >/dev/null 2>&1 || fail "jq is required"
command -v realpath >/dev/null 2>&1 || fail "realpath is required"

ledger_input="$1"
[[ -f "$ledger_input" ]] || fail "ledger does not exist: $ledger_input"
ledger_directory="$(CDPATH='' cd -- "$(dirname -- "$ledger_input")" && pwd)"
ledger_path="$ledger_directory/$(basename -- "$ledger_input")"
expected_header=$'rocksdb_report\trocksdb_resources\tpostgres_report\tpostgres_client_resources\tpostgres_database_resources'
actual_header="$(sed -n '1p' "$ledger_path")"
[[ "$actual_header" == "$expected_header" ]] || fail "ledger header must be: $expected_header"

scratch_directory="$(mktemp -d)"
trap 'rm -rf "$scratch_directory"' EXIT
trial_ids_path="$scratch_directory/trial-ids"
artifact_paths_path="$scratch_directory/artifact-paths"
artifact_hashes_path="$scratch_directory/artifact-hashes"
run_timestamps_path="$scratch_directory/run-timestamps"
trial_evidence_path="$scratch_directory/trials.jsonl"
chronological_trials_path="$scratch_directory/chronological-trials.json"
: >"$trial_ids_path"
: >"$artifact_paths_path"
: >"$artifact_hashes_path"
: >"$run_timestamps_path"
: >"$trial_evidence_path"

rocksdb_reports=()
postgres_reports=()
trial_count=0
campaign_cache_policy=""
campaign_runner_id=""
common_fingerprint=""
rocksdb_configuration=""
postgres_configuration=""
campaign_sample_interval_seconds=""

resolve_artifact_path() {
  local unresolved_path
  case "$1" in
    /*) unresolved_path="$1" ;;
    *) unresolved_path="$ledger_directory/$1" ;;
  esac
  [[ -f "$unresolved_path" ]] || fail "artifact does not exist: $unresolved_path"
  realpath "$unresolved_path"
}

validate_report() {
  local report_path="$1"
  local expected_candidate="$2"
  local expected_engine="$3"
  local expected_topology="$4"
  jq -e \
    --arg candidate "$expected_candidate" \
    --arg engine "$expected_engine" \
    --arg topology "$expected_topology" '
    def nonblank: type == "string" and (length > 0);
    def nonnegative_number: type == "number" and . >= 0;
    def positive_number: type == "number" and . > 0;
    def lowercase_sha256: type == "string" and test("^[0-9a-f]{64}$");
    def absolute: if . < 0 then -. else . end;
    def close_to($actual; $expected):
      (($actual - $expected) | absolute)
      <= ([($actual | absolute), ($expected | absolute), 1] | max) * 0.000000001;
    def attributed_seconds:
      .round_trip.storage_initialization_wall_clock_seconds
      + .round_trip.replay_preparation_wall_clock_seconds
      + .round_trip.replay_persistence_wall_clock_seconds
      + .round_trip.index_construction_wall_clock_seconds
      + .round_trip.storage_optimization_wall_clock_seconds
      + .round_trip.validation_wall_clock_seconds
      + .round_trip.publication_wall_clock_seconds
      + .round_trip.fresh_reader_validation_wall_clock_seconds
      + .round_trip.storage_measurement_wall_clock_seconds;
    def immutable_image:
      type == "string"
      and test("(^sha256:|@sha256:)[0-9A-Fa-f]{64}$")
      and ((capture("sha256:(?<digest>[0-9A-Fa-f]{64})$").digest | test("^0+$")) | not);
    .contract_identity == "benchmark-report"
    and .report_format_version == 1
    and .measurement_kind == "canonical-replay-storage"
    and .storage_candidate.id == $candidate
    and .storage_candidate.canonical_engine == $engine
    and .storage_candidate.canonical_model == "block-granular-canonical-replays"
    and .storage_candidate.diagnostic_projection_engine == null
    and .storage_candidate.topology == $topology
    and .round_trip.scope == "block-local-canonical-replay"
    and .round_trip.fixture_sequence_digest_match == true
    and .round_trip.replay_format_version == 1
    and .round_trip.semantic_replay_validated == true
    and .fixture.contract_identity == "canonical-fixture"
    and .fixture.fixture_format_version == 1
    and (.fixture.canonical_artifact_schema_version > 0)
    and (.fixture.digest_sha256 | lowercase_sha256)
    and .fixture.canonical_block_facts_digest_evidence.block_digest_version == 1
    and .fixture.canonical_block_facts_digest_evidence.sequence_digest_version == 1
    and (.fixture.canonical_block_facts_digest_evidence.sequence_digest_sha256 | lowercase_sha256)
    and (.fixture.tip_hash_hex | lowercase_sha256)
    and (.fixture.network | nonblank)
    and (.fixture.block_count > 0)
    and (.fixture.canonical_block_facts_digest_evidence.block_count == .fixture.block_count)
    and (.fixture.to_height >= .fixture.from_height)
    and ((.fixture.to_height - .fixture.from_height + 1) == .fixture.block_count)
    and (.fixture.segment_count > 0)
    and (.round_trip.block_count == .fixture.block_count)
    and (.round_trip.first_height == .fixture.from_height)
    and (.round_trip.first_hash_hex | lowercase_sha256)
    and (.round_trip.tip_height == .fixture.to_height)
    and (.round_trip.tip_hash_hex == .fixture.tip_hash_hex)
    and (.round_trip.persisted_sequence_digest.block_count == .round_trip.block_count)
    and (
      .round_trip.persisted_sequence_digest.block_digest_version
      == .fixture.canonical_block_facts_digest_evidence.block_digest_version
    )
    and (
      .round_trip.persisted_sequence_digest.sequence_digest_version
      == .fixture.canonical_block_facts_digest_evidence.sequence_digest_version
    )
    and (.round_trip.persisted_sequence_digest.sha256 == .fixture.canonical_block_facts_digest_evidence.sequence_digest_sha256)
    and (.round_trip.wall_clock_seconds | positive_number)
    and (.round_trip.blocks_per_second | positive_number)
    and close_to(
      .round_trip.blocks_per_second;
      (.round_trip.block_count / .round_trip.wall_clock_seconds)
    )
    and (.round_trip.storage_initialization_wall_clock_seconds | nonnegative_number)
    and (.round_trip.replay_preparation_wall_clock_seconds | nonnegative_number)
    and (.round_trip.replay_persistence_wall_clock_seconds | nonnegative_number)
    and (.round_trip.index_construction_wall_clock_seconds | nonnegative_number)
    and (.round_trip.storage_optimization_wall_clock_seconds | nonnegative_number)
    and (.round_trip.validation_wall_clock_seconds | nonnegative_number)
    and (.round_trip.publication_wall_clock_seconds | nonnegative_number)
    and (.round_trip.fresh_reader_validation_wall_clock_seconds | nonnegative_number)
    and (.round_trip.storage_measurement_wall_clock_seconds | nonnegative_number)
    and (.round_trip.unattributed_wall_clock_seconds | nonnegative_number)
    and close_to(
      (attributed_seconds + .round_trip.unattributed_wall_clock_seconds);
      .round_trip.wall_clock_seconds
    )
    and (.round_trip.logical_replay_bytes | positive_number)
    and (.round_trip.physical_storage_bytes | positive_number)
    and (.round_trip.block_prepare_concurrency > 0)
    and (.round_trip.benchmark_client_peak_rss.source | nonblank)
    and (
      .round_trip.benchmark_client_peak_rss.bytes == null
      or (.round_trip.benchmark_client_peak_rss.bytes | positive_number)
    )
    and (.provenance.benchmark_version | nonblank)
    and (.provenance.software_revision | nonblank)
    and (.provenance.image_reference | immutable_image)
    and (.provenance.run.trial_id | nonblank)
    and (.provenance.run.trial_id | test("^[A-Za-z0-9][A-Za-z0-9._-]*$"))
    and (.provenance.run.fixture_cache_policy == "warm" or .provenance.run.fixture_cache_policy == "cold")
    and (.provenance.run.started_at_unix_millis | positive_number)
    and (.provenance.run.completed_at_unix_millis | positive_number)
    and (.provenance.run.completed_at_unix_millis >= .provenance.run.started_at_unix_millis)
    and (.provenance.runner.id | nonblank)
    and (.provenance.runner.cpu_limit_cores | positive_number)
    and (.provenance.runner.memory_limit_bytes | positive_number)
    and (.provenance.runner.storage_class | nonblank)
    and (.provenance.target_os | nonblank)
    and (.provenance.target_arch | nonblank)
  ' "$report_path" >/dev/null || fail "$report_path is not a complete $expected_candidate report"

  if [[ "$expected_candidate" == "rocksdb-canonical-replay-storage" ]]; then
    jq -e '
      def nonblank: type == "string" and (length > 0);
      .round_trip.storage.engine == "rocksdb"
      and .round_trip.storage.storage_schema_version == 1
      and .round_trip.storage.ingestion_mode == "sorted-external-sst"
      and (.round_trip.storage.durability_mode | nonblank)
      and (.round_trip.storage.database_io_mode | nonblank)
      and (.round_trip.storage.external_sst_io_mode | nonblank)
      and (.round_trip.storage.compression | nonblank)
      and (.round_trip.storage.external_sst_bytes > 0)
      and (.round_trip.physical_storage_bytes >= .round_trip.storage.external_sst_bytes)
      and (.round_trip.storage.rocksdb_resource_budget.block_cache_bytes > 0)
      and (.round_trip.storage.rocksdb_resource_budget.max_wal_bytes > 0)
      and (.round_trip.storage.rocksdb_resource_budget.max_open_files > 0)
      and (.round_trip.storage.rocksdb_resource_budget.write_buffer_bytes > 0)
      and (.round_trip.storage.rocksdb_resource_budget.max_write_buffer_count > 0)
      and (.round_trip.storage.rocksdb_resource_budget.max_background_jobs > 0)
      and (.round_trip.storage.rocksdb_resource_budget.memtable_budget_bytes > 0)
      and (.round_trip.storage.rocksdb_resource_budget.statistics_level | nonblank)
    ' "$report_path" >/dev/null || fail "$report_path lacks complete RocksDB candidate evidence"
  else
    jq -e '
      def nonblank: type == "string" and (length > 0);
      def positive_number: type == "number" and . > 0;
      def absolute: if . < 0 then -. else . end;
      def close_to($actual; $expected):
        (($actual - $expected) | absolute)
        <= ([($actual | absolute), ($expected | absolute), 1] | max) * 0.000000001;
      def immutable_image:
        type == "string"
        and test("(^sha256:|@sha256:)[0-9A-Fa-f]{64}$")
        and ((capture("sha256:(?<digest>[0-9A-Fa-f]{64})$").digest | test("^0+$")) | not);
      .round_trip.storage.engine == "postgres"
      and .round_trip.storage.storage_schema_version == 1
      and .round_trip.storage.ingestion_mode == "binary-copy-single-load-transaction-with-deferred-index"
      and .round_trip.storage.tables_logged == true
      and .round_trip.storage.replay_envelope_compression == "lz4"
      and (.round_trip.storage.replay_table_bytes | positive_number)
      and (.round_trip.storage.index_bytes | positive_number)
      and (.round_trip.storage.wal_bytes | positive_number)
      and (
        .round_trip.physical_storage_bytes
        >= (.round_trip.storage.replay_table_bytes + .round_trip.storage.index_bytes)
      )
      and (.round_trip.storage.server_settings.server_version | nonblank)
      and (.round_trip.storage.server_settings.server_version_number > 0)
      and (.round_trip.storage.server_settings.max_connections > 0)
      and (.round_trip.storage.server_settings.shared_buffers_bytes > 0)
      and (.round_trip.storage.server_settings.effective_cache_size_bytes > 0)
      and (.round_trip.storage.server_settings.maintenance_work_mem_bytes > 0)
      and (.round_trip.storage.server_settings.work_mem_bytes > 0)
      and (.round_trip.storage.server_settings.max_wal_size_bytes > 0)
      and (.round_trip.storage.server_settings.min_wal_size_bytes > 0)
      and (.round_trip.storage.server_settings.checkpoint_timeout_seconds > 0)
      and (.round_trip.storage.server_settings.checkpoint_completion_target | positive_number)
      and (.round_trip.storage.server_settings.wal_compression | nonblank)
      and .round_trip.storage.server_settings.password_encryption_default == "scram-sha-256"
      and (.round_trip.storage.server_settings.max_worker_processes > 0)
      and (.round_trip.storage.server_settings.max_parallel_workers > 0)
      and (.round_trip.storage.server_settings.max_parallel_maintenance_workers > 0)
      and .round_trip.storage.server_settings.track_io_timing == true
      and (.round_trip.storage.server_settings.huge_pages | nonblank)
      and .round_trip.storage.server_settings.fsync == true
      and .round_trip.storage.server_settings.full_page_writes == true
      and .round_trip.storage.server_settings.synchronous_commit == "on"
      and (.round_trip.storage.server_settings.wal_level | nonblank)
      and .round_trip.storage.server_settings.data_checksums == true
      and (.round_trip.storage.benchmark_runtime.database_image_reference | immutable_image)
      and (.round_trip.storage.benchmark_runtime.client_cpu_limit_cores | positive_number)
      and (.round_trip.storage.benchmark_runtime.client_memory_limit_bytes | positive_number)
      and (.round_trip.storage.benchmark_runtime.database_cpu_limit_cores | positive_number)
      and (.round_trip.storage.benchmark_runtime.database_memory_limit_bytes | positive_number)
      and close_to(
        .round_trip.storage.benchmark_runtime.client_cpu_limit_cores
        + .round_trip.storage.benchmark_runtime.database_cpu_limit_cores;
        .provenance.runner.cpu_limit_cores
      )
      and (
        .round_trip.storage.benchmark_runtime.client_memory_limit_bytes
        + .round_trip.storage.benchmark_runtime.database_memory_limit_bytes
        == .provenance.runner.memory_limit_bytes
      )
    ' "$report_path" >/dev/null || fail "$report_path lacks complete PostgreSQL candidate evidence"
  fi
}

report_fingerprint() {
  jq -cS '[
    .fixture.digest_sha256,
    .fixture.canonical_block_facts_digest_evidence.sequence_digest_sha256,
    .fixture.block_count,
    .provenance.software_revision,
    .provenance.image_reference,
    .provenance.run.fixture_cache_policy,
    .provenance.runner.id,
    .provenance.runner.cpu_limit_cores,
    .provenance.runner.memory_limit_bytes,
    .provenance.runner.storage_class,
    .round_trip.block_prepare_concurrency,
    .round_trip.replay_format_version
  ]' "$1"
}

report_configuration() {
  jq -cS '
    if .round_trip.storage.engine == "rocksdb" then
      (.round_trip.storage | del(.external_sst_bytes))
    elif .round_trip.storage.engine == "postgres" then
      (.round_trip.storage | del(.replay_table_bytes, .index_bytes, .wal_bytes))
    else
      error("unsupported storage engine")
    end
  ' "$1"
}

line_number=1
while IFS=$'\t' read -r rocksdb_report rocksdb_resources postgres_report postgres_client_resources postgres_database_resources extra; do
  line_number=$((line_number + 1))
  if [[ -z "${rocksdb_report}${rocksdb_resources}${postgres_report}${postgres_client_resources}${postgres_database_resources}${extra}" ]]; then
    continue
  fi
  [[ -z "$extra" ]] || fail "ledger line $line_number has more than five columns"
  [[ -n "$rocksdb_report" \
    && -n "$rocksdb_resources" \
    && -n "$postgres_report" \
    && -n "$postgres_client_resources" \
    && -n "$postgres_database_resources" ]] \
    || fail "ledger line $line_number has an empty required column"

  rocksdb_path="$(resolve_artifact_path "$rocksdb_report")"
  rocksdb_resources_path="$(resolve_artifact_path "$rocksdb_resources")"
  postgres_path="$(resolve_artifact_path "$postgres_report")"
  postgres_client_resources_path="$(resolve_artifact_path "$postgres_client_resources")"
  postgres_database_resources_path="$(resolve_artifact_path "$postgres_database_resources")"
  validate_report "$rocksdb_path" "rocksdb-canonical-replay-storage" "rocksdb" "rocksdb"
  validate_report "$postgres_path" "postgres-canonical-replay-storage" "postgres" "postgres-diagnostic"

  rocksdb_trial_id="$(jq -er '.provenance.run.trial_id' "$rocksdb_path")"
  postgres_trial_id="$(jq -er '.provenance.run.trial_id' "$postgres_path")"
  [[ "$rocksdb_trial_id" == "$postgres_trial_id" ]] \
    || fail "paired report trial IDs differ on line $line_number"
  [[ "$(basename -- "$rocksdb_path")" == *"$rocksdb_trial_id"* ]] \
    || fail "RocksDB report name on line $line_number does not contain trial ID $rocksdb_trial_id"
  [[ "$(basename -- "$postgres_path")" == *"$rocksdb_trial_id"* ]] \
    || fail "PostgreSQL report name on line $line_number does not contain trial ID $rocksdb_trial_id"

  rocksdb_report_sha256="$(artifact_sha256 "$rocksdb_path")"
  rocksdb_resources_sha256="$(artifact_sha256 "$rocksdb_resources_path")"
  postgres_report_sha256="$(artifact_sha256 "$postgres_path")"
  postgres_client_resources_sha256="$(artifact_sha256 "$postgres_client_resources_path")"
  postgres_database_resources_sha256="$(artifact_sha256 "$postgres_database_resources_path")"
  trial_evidence="$(jq -cen \
    --slurpfile rocksdb "$rocksdb_path" \
    --slurpfile rocksdb_resources "$rocksdb_resources_path" \
    --slurpfile postgres "$postgres_path" \
    --slurpfile postgres_client_resources "$postgres_client_resources_path" \
    --slurpfile postgres_database_resources "$postgres_database_resources_path" \
    --arg rocksdb_path "$rocksdb_path" \
    --arg rocksdb_resources_path "$rocksdb_resources_path" \
    --arg postgres_path "$postgres_path" \
    --arg postgres_client_resources_path "$postgres_client_resources_path" \
    --arg postgres_database_resources_path "$postgres_database_resources_path" \
    --arg rocksdb_sha256 "$rocksdb_report_sha256" \
    --arg rocksdb_resources_sha256 "$rocksdb_resources_sha256" \
    --arg postgres_sha256 "$postgres_report_sha256" \
    --arg postgres_client_resources_sha256 "$postgres_client_resources_sha256" \
    --arg postgres_database_resources_sha256 "$postgres_database_resources_sha256" '
    def nonblank: type == "string" and length > 0;
    def nonnegative_integer:
      type == "number" and . >= 0 and floor == .;
    def positive_number: type == "number" and . > 0;
    def absolute: if . < 0 then -. else . end;
    def sample_bucket_key($timestamp_millis; $interval_millis):
      (($timestamp_millis / $interval_millis) | floor | tostring);
    def sample_buckets($samples; $interval_millis):
      reduce $samples[] as $sample ({};
        sample_bucket_key($sample.observed_at_unix_millis; $interval_millis) as $bucket_key
        | .[$bucket_key] = ((.[$bucket_key] // []) + [$sample])
      );
    def nearest_database_sample(
      $client_sample;
      $database_sample_buckets;
      $interval_millis
    ):
      (($client_sample.observed_at_unix_millis / $interval_millis) | floor) as $client_bucket
      | [
          range(($client_bucket - 1); ($client_bucket + 2)) as $candidate_bucket
          | ($database_sample_buckets[($candidate_bucket | tostring)] // [])[]
          | . as $database_sample
          | (($client_sample.observed_at_unix_millis
              - $database_sample.observed_at_unix_millis) | absolute) as $timestamp_delta_millis
          | select($timestamp_delta_millis <= $interval_millis)
          | {
              database_sample: $database_sample,
              timestamp_delta_millis: $timestamp_delta_millis
            }
        ]
      | sort_by([
          .timestamp_delta_millis,
          .database_sample.observed_at_unix_millis
        ])
      | first;
    def validated_resource_evidence(
      $resource;
      $expected_component;
      $expected_trial;
      $report;
      $storage_required;
      $expected_storage_path;
      $artifact_path;
      $artifact_sha256
    ):
      ($resource.samples | sort_by(.observed_at_unix_millis)) as $samples
      | ($resource.sample_interval_seconds * 1000 | ceil) as $interval_millis
      | if (
          ($resource | type) == "object"
          and $resource.evidence_format_version == 1
          and $resource.measurement_kind == "container-resource-observation"
          and $resource.component_id == $expected_component
          and $resource.trial_id == $expected_trial
          and ($resource.sample_interval_seconds | positive_number)
          and $interval_millis > 0
          and ($resource.started_at | type == "string" and endswith("Z"))
          and ($resource.completed_at | type == "string" and endswith("Z"))
          and ($resource.started_at_unix_millis | nonnegative_integer)
          and ($resource.completed_at_unix_millis | nonnegative_integer)
          and $resource.completed_at_unix_millis >= $resource.started_at_unix_millis
          and $resource.started_at_unix_millis <= $report.provenance.run.started_at_unix_millis
          and $resource.completed_at_unix_millis >= $report.provenance.run.completed_at_unix_millis
          and $resource.child_exit_status == 0
          and $resource.sources.cgroup_namespace.support == "verified-private"
          and $resource.sources.cgroup_namespace.kind == "proc-self-cgroup-v2"
          and $resource.sources.cgroup_namespace.path == "/proc/self/cgroup"
          and ($resource.peak_memory_bytes | nonnegative_integer)
          and $resource.sources.memory_peak.support == "exact"
          and $resource.sources.memory_peak.kind == "cgroup-v2-memory.peak"
          and ($resource.sources.memory_peak.path | nonblank)
          and ($resource.sources.memory_peak.path | endswith("/memory.peak"))
          and $resource.sources.memory_current.support == "exact"
          and $resource.sources.memory_current.kind == "cgroup-v2-memory.current"
          and ($resource.sources.memory_current.path | nonblank)
          and ($resource.sources.memory_current.path | endswith("/memory.current"))
          and ($resource.samples | type) == "array"
          and ($samples | length) >= 2
          and $resource.samples == $samples
          and all($samples[];
            (.observed_at_unix_millis | nonnegative_integer)
            and (.memory_current_bytes | nonnegative_integer)
            and .observed_at_unix_millis >= $resource.started_at_unix_millis
            and .observed_at_unix_millis <= $resource.completed_at_unix_millis
          )
          and all(
            range(1; ($samples | length));
            . as $index
            | $samples[$index - 1].observed_at_unix_millis
                < $samples[$index].observed_at_unix_millis
          )
          and all(
            (sample_buckets($samples; $interval_millis) | .[]);
            length <= 3
          )
          and $resource.sampled_memory_current_peak_bytes
            == ([$samples[].memory_current_bytes] | max)
          and $resource.peak_memory_bytes
            >= $resource.sampled_memory_current_peak_bytes
          and (
            if $storage_required then
              $resource.sources.storage.support == "sampled"
              and $resource.sources.storage.kind == "du-allocated-kibibytes"
              and $resource.sources.storage.path == $expected_storage_path
              and all($samples[]; (.storage_bytes | nonnegative_integer))
              and $resource.sampled_storage_peak_bytes
                == ([$samples[].storage_bytes] | max)
            else
              $resource.sources.storage.support == "unsupported"
              and $resource.sources.storage.kind == "du-allocated-kibibytes"
              and $resource.sources.storage.path == null
              and $resource.sampled_storage_peak_bytes == null
              and all($samples[]; .storage_bytes == null)
            end
          )
        ) then
          ($samples
            | map(select(
                .observed_at_unix_millis
                  <= $report.provenance.run.started_at_unix_millis
              ))
            | last) as $covering_start_sample
          | ($samples
            | map(select(
                .observed_at_unix_millis
                  >= $report.provenance.run.completed_at_unix_millis
              ))
            | first) as $covering_end_sample
          | if $covering_start_sample == null or $covering_end_sample == null then
              error("resource samples do not cover the report window")
            else
              ($samples
                | map(select(
                    .observed_at_unix_millis
                      >= $covering_start_sample.observed_at_unix_millis
                    and .observed_at_unix_millis
                      <= $covering_end_sample.observed_at_unix_millis
                  ))) as $coverage_samples
              | ([
                  range(1; ($coverage_samples | length)) as $index
                  | ($coverage_samples[$index].observed_at_unix_millis
                      - $coverage_samples[$index - 1].observed_at_unix_millis)
                ] | max // 0) as $maximum_observed_sample_gap_millis
              | if $maximum_observed_sample_gap_millis
                  <= (2 * $interval_millis) then
                  {
                    artifact_path: $artifact_path,
                    artifact_sha256: $artifact_sha256,
                    evidence_format_version: $resource.evidence_format_version,
                    component_id: $resource.component_id,
                    sample_interval_seconds: $resource.sample_interval_seconds,
                    sample_interval_millis: $interval_millis,
                    maximum_samples_per_interval_bucket: 3,
                    maximum_allowed_sample_gap_millis: (2 * $interval_millis),
                    maximum_observed_report_window_sample_gap_millis: (
                      $maximum_observed_sample_gap_millis
                    ),
                    evidence_started_at_unix_millis: $resource.started_at_unix_millis,
                    evidence_completed_at_unix_millis: $resource.completed_at_unix_millis,
                    component_peak_memory_bytes: $resource.peak_memory_bytes,
                    sampled_memory_current_peak_bytes: $resource.sampled_memory_current_peak_bytes,
                    sampled_storage_peak_bytes: $resource.sampled_storage_peak_bytes,
                    samples: $samples
                  }
                else
                  error("resource samples contain a report-window gap")
                end
            end
        else
          error("resource evidence contract mismatch")
        end;
    def report_window_samples($resource; $report):
      [$resource.samples[]
        | select(
            .observed_at_unix_millis >= $report.provenance.run.started_at_unix_millis
            and .observed_at_unix_millis <= $report.provenance.run.completed_at_unix_millis
          )];
    if (
      ($rocksdb | length) != 1
      or ($rocksdb_resources | length) != 1
      or ($postgres | length) != 1
      or ($postgres_client_resources | length) != 1
      or ($postgres_database_resources | length) != 1
    ) then
      error("each campaign artifact must contain exactly one JSON value")
    else
    ($rocksdb[0].provenance.run) as $r
    | ($postgres[0].provenance.run) as $p
    | validated_resource_evidence(
        $rocksdb_resources[0];
        "rocksdb-canonical-replay-storage-client";
        $r.trial_id;
        $rocksdb[0];
        true;
        "/var/lib/zinder";
        $rocksdb_resources_path;
        $rocksdb_resources_sha256
      ) as $rocksdb_resource
    | validated_resource_evidence(
        $postgres_client_resources[0];
        "postgres-canonical-replay-storage-client";
        $p.trial_id;
        $postgres[0];
        false;
        null;
        $postgres_client_resources_path;
        $postgres_client_resources_sha256
      ) as $postgres_client_resource
    | validated_resource_evidence(
        $postgres_database_resources[0];
        "postgres-canonical-replay-storage-database";
        $p.trial_id;
        $postgres[0];
        true;
        "/var/lib/postgresql";
        $postgres_database_resources_path;
        $postgres_database_resources_sha256
      ) as $postgres_database_resource
    | if (
        $rocksdb_resource.sample_interval_seconds
          != $postgres_client_resource.sample_interval_seconds
        or $rocksdb_resource.sample_interval_seconds
          != $postgres_database_resource.sample_interval_seconds
      ) then
        error("resource sample intervals differ within a paired trial")
      else
        $rocksdb_resource.sample_interval_millis as $alignment_tolerance_millis
      | report_window_samples($rocksdb_resource; $rocksdb[0]) as $rocksdb_window
      | report_window_samples($postgres_client_resource; $postgres[0]) as $postgres_client_window
      | report_window_samples($postgres_database_resource; $postgres[0]) as $postgres_database_window
      | sample_buckets(
          $postgres_database_window;
          $alignment_tolerance_millis
        ) as $postgres_database_sample_buckets
      | if (
          ($rocksdb_window | length) == 0
          or ($postgres_client_window | length) == 0
          or ($postgres_database_window | length) == 0
        ) then
          error("resource samples cannot produce aligned report-window evidence")
        else
          [
            $postgres_client_window[] as $client_sample
            | nearest_database_sample(
                $client_sample;
                $postgres_database_sample_buckets;
                $alignment_tolerance_millis
              ) as $nearest_database_sample
            | if $nearest_database_sample == null then
                error("PostgreSQL client sample has no aligned database sample")
              else
                {
                  client_timestamp_millis: $client_sample.observed_at_unix_millis,
                  database_timestamp_millis: (
                    $nearest_database_sample.database_sample.observed_at_unix_millis
                  ),
                  timestamp_delta_millis: $nearest_database_sample.timestamp_delta_millis,
                  memory_bytes: (
                    $client_sample.memory_current_bytes
                    + $nearest_database_sample.database_sample.memory_current_bytes
                  )
                }
              end
          ] as $postgres_aligned_memory_samples
        | {
        rocksdb: {
          candidate: $rocksdb[0].storage_candidate.id,
          report_path: $rocksdb_path,
          report_sha256: $rocksdb_sha256,
          resource_evidence: ($rocksdb_resource | del(.samples)),
          wall_clock_seconds: $rocksdb[0].round_trip.wall_clock_seconds,
          blocks_per_second: $rocksdb[0].round_trip.blocks_per_second,
          logical_replay_bytes: $rocksdb[0].round_trip.logical_replay_bytes,
          physical_storage_bytes: $rocksdb[0].round_trip.physical_storage_bytes,
          sampled_whole_arm_memory_peak_bytes: (
            [$rocksdb_window[].memory_current_bytes] | max
          ),
          sampled_whole_arm_storage_peak_bytes: (
            [$rocksdb_window[].storage_bytes] | max
          )
        },
        postgres: {
          candidate: $postgres[0].storage_candidate.id,
          report_path: $postgres_path,
          report_sha256: $postgres_sha256,
          resource_evidence: {
            client: ($postgres_client_resource | del(.samples)),
            database: ($postgres_database_resource | del(.samples))
          },
          wall_clock_seconds: $postgres[0].round_trip.wall_clock_seconds,
          blocks_per_second: $postgres[0].round_trip.blocks_per_second,
          logical_replay_bytes: $postgres[0].round_trip.logical_replay_bytes,
          physical_storage_bytes: $postgres[0].round_trip.physical_storage_bytes,
          sampled_whole_arm_memory_peak_bytes: (
            [$postgres_aligned_memory_samples[].memory_bytes] | max
          ),
          sampled_whole_arm_storage_peak_bytes: (
            [$postgres_database_window[].storage_bytes] | max
          ),
          memory_alignment: {
            rule: "each client sample uses the nearest database sample from adjacent interval buckets within one sample interval",
            tolerance_millis: $alignment_tolerance_millis,
            client_sample_count: ($postgres_client_window | length),
            aligned_sample_pair_count: ($postgres_aligned_memory_samples | length),
            maximum_timestamp_delta_millis: (
              [$postgres_aligned_memory_samples[].timestamp_delta_millis] | max
            )
          }
        }
      } as $arms
    | if $r.started_at_unix_millis == $p.started_at_unix_millis then
        error("paired arms have identical start timestamps")
      elif $r.started_at_unix_millis < $p.started_at_unix_millis then
        {
          trial_id: $r.trial_id,
          arm_order: "rocksdb-first",
          started_at_unix_millis: $r.started_at_unix_millis,
          completed_at_unix_millis: $p.completed_at_unix_millis,
          non_overlapping: ($r.completed_at_unix_millis <= $p.started_at_unix_millis),
          arms: $arms
        }
      else
        {
          trial_id: $r.trial_id,
          arm_order: "postgres-first",
          started_at_unix_millis: $p.started_at_unix_millis,
          completed_at_unix_millis: $r.completed_at_unix_millis,
          non_overlapping: ($p.completed_at_unix_millis <= $r.started_at_unix_millis),
          arms: $arms
        }
      end
      | . + {
          resource_sample_interval_seconds: $rocksdb_resource.sample_interval_seconds,
          memory_alignment_tolerance_millis: $alignment_tolerance_millis
        }
        end
      end
    end
  ')" || fail "could not validate and normalize trial evidence on line $line_number"
  [[ "$(jq -r '.non_overlapping' <<<"$trial_evidence")" == "true" ]] \
    || fail "paired arms overlap on line $line_number"
  rocksdb_fingerprint="$(report_fingerprint "$rocksdb_path")"
  postgres_fingerprint="$(report_fingerprint "$postgres_path")"
  [[ "$rocksdb_fingerprint" == "$postgres_fingerprint" ]] \
    || fail "paired report provenance differs on line $line_number"
  if [[ -z "$common_fingerprint" ]]; then
    common_fingerprint="$rocksdb_fingerprint"
    campaign_cache_policy="$(jq -er '.provenance.run.fixture_cache_policy' "$rocksdb_path")"
    campaign_runner_id="$(jq -er '.provenance.runner.id' "$rocksdb_path")"
  else
    [[ "$rocksdb_fingerprint" == "$common_fingerprint" ]] \
      || fail "campaign provenance differs on line $line_number"
  fi
  current_sample_interval_seconds="$(
    jq -er '.resource_sample_interval_seconds' <<<"$trial_evidence"
  )"
  if [[ -z "$campaign_sample_interval_seconds" ]]; then
    campaign_sample_interval_seconds="$current_sample_interval_seconds"
  else
    [[ "$current_sample_interval_seconds" == "$campaign_sample_interval_seconds" ]] \
      || fail "resource sample interval differs across the campaign on line $line_number"
  fi

  current_rocksdb_configuration="$(report_configuration "$rocksdb_path")"
  current_postgres_configuration="$(report_configuration "$postgres_path")"
  if [[ -z "$rocksdb_configuration" ]]; then
    rocksdb_configuration="$current_rocksdb_configuration"
    postgres_configuration="$current_postgres_configuration"
  else
    [[ "$current_rocksdb_configuration" == "$rocksdb_configuration" ]] \
      || fail "RocksDB configuration differs on line $line_number"
    [[ "$current_postgres_configuration" == "$postgres_configuration" ]] \
      || fail "PostgreSQL configuration differs on line $line_number"
  fi

  printf '%s\n' "$rocksdb_trial_id" >>"$trial_ids_path"
  printf '%s\n%s\n%s\n%s\n%s\n' \
    "$rocksdb_path" \
    "$rocksdb_resources_path" \
    "$postgres_path" \
    "$postgres_client_resources_path" \
    "$postgres_database_resources_path" >>"$artifact_paths_path"
  printf '%s\n%s\n%s\n%s\n%s\n' \
    "$rocksdb_report_sha256" \
    "$rocksdb_resources_sha256" \
    "$postgres_report_sha256" \
    "$postgres_client_resources_sha256" \
    "$postgres_database_resources_sha256" >>"$artifact_hashes_path"
  jq -r '[.provenance.run.started_at_unix_millis, .provenance.run.completed_at_unix_millis][]' \
    "$rocksdb_path" "$postgres_path" >>"$run_timestamps_path"
  printf '%s\n' "$trial_evidence" >>"$trial_evidence_path"
  rocksdb_reports+=("$rocksdb_path")
  postgres_reports+=("$postgres_path")
  trial_count=$((trial_count + 1))
done < <(tail -n +2 "$ledger_path")

[[ "$trial_count" -ge 5 ]] || fail "at least five paired trials are required; found $trial_count"
unique_trial_count="$(sort -u "$trial_ids_path" | wc -l | tr -d ' ')"
[[ "$unique_trial_count" -eq "$trial_count" ]] || fail "report trial IDs must be unique"
unique_artifact_count="$(sort -u "$artifact_paths_path" | wc -l | tr -d ' ')"
[[ "$unique_artifact_count" -eq $((trial_count * 5)) ]] \
  || fail "every ledger column must reference a unique artifact path"
unique_hash_count="$(sort -u "$artifact_hashes_path" | wc -l | tr -d ' ')"
[[ "$unique_hash_count" -eq $((trial_count * 5)) ]] \
  || fail "copied or byte-identical artifacts cannot represent distinct evidence"
unique_timestamp_count="$(sort -u "$run_timestamps_path" | wc -l | tr -d ' ')"
[[ "$unique_timestamp_count" -eq $((trial_count * 4)) ]] || fail "every run start and completion timestamp must be unique"
jq -s 'sort_by(.started_at_unix_millis)' "$trial_evidence_path" >"$chronological_trials_path"
jq -e '
  . as $trials
  | all(
      range(1; length);
      . as $index
      | $trials[$index - 1].completed_at_unix_millis
        <= $trials[$index].started_at_unix_millis
    )
' "$chronological_trials_path" >/dev/null \
  || fail "campaign trials overlap in chronological report order"
jq -e '
  . as $trials
  | all(
      range(1; length);
      . as $index
      | $trials[$index - 1].arm_order != $trials[$index].arm_order
    )
' "$chronological_trials_path" >/dev/null \
  || fail "arm order must alternate in chronological report order"

all_reports=("${rocksdb_reports[@]}" "${postgres_reports[@]}")
fixture_digest="$(jq -r '.fixture.canonical_block_facts_digest_evidence.sequence_digest_sha256' "${rocksdb_reports[0]}")"
jq -s \
  --slurpfile chronological_trials "$chronological_trials_path" \
  --arg cache_policy "$campaign_cache_policy" \
  --arg runner_id "$campaign_runner_id" \
  --arg fixture_digest "$fixture_digest" \
  --argjson trial_count "$trial_count" \
  --argjson sample_interval_seconds "$campaign_sample_interval_seconds" '
  def statistics:
    sort as $values
    | {
        minimum: $values[0],
        median: (
          if ($values | length) % 2 == 1
          then $values[(($values | length) / 2 | floor)]
          else (
            $values[(($values | length) / 2) - 1]
            + $values[(($values | length) / 2)]
          ) / 2
          end
        ),
        maximum: $values[-1]
      };
  {
    campaign: {
      trial_count: $trial_count,
      fixture_cache_policy: $cache_policy,
      runner_id: $runner_id,
      fixture_sequence_digest_sha256: $fixture_digest,
      resource_sample_interval_seconds: $sample_interval_seconds,
      memory_alignment_tolerance_millis: ($sample_interval_seconds * 1000 | ceil),
      trials: $chronological_trials[0]
    },
    candidates: (
      sort_by(.storage_candidate.id)
      | group_by(.storage_candidate.id)
      | map(
          .[0].storage_candidate.id as $candidate
          | {
              candidate: $candidate,
              wall_clock_seconds: ([.[].round_trip.wall_clock_seconds] | statistics),
              blocks_per_second: ([.[].round_trip.blocks_per_second] | statistics),
              physical_storage_bytes: ([.[].round_trip.physical_storage_bytes] | statistics),
              sampled_whole_arm_memory_peak_bytes: (
                if $candidate == "rocksdb-canonical-replay-storage" then
                  [$chronological_trials[0][].arms.rocksdb.sampled_whole_arm_memory_peak_bytes]
                else
                  [$chronological_trials[0][].arms.postgres.sampled_whole_arm_memory_peak_bytes]
                end
                | statistics
              ),
              sampled_whole_arm_storage_peak_bytes: (
                if $candidate == "rocksdb-canonical-replay-storage" then
                  [$chronological_trials[0][].arms.rocksdb.sampled_whole_arm_storage_peak_bytes]
                else
                  [$chronological_trials[0][].arms.postgres.sampled_whole_arm_storage_peak_bytes]
                end
                | statistics
              )
            }
        )
    )
  }
' "${all_reports[@]}"
