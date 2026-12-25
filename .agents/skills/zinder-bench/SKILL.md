---
name: zinder-bench
description: >-
  Guides Zinder storage and wallet performance benchmarking, regression
  comparison, and investigation artifact placement. Use when running
  zinder-bench, validating construction or serving regressions, or recording
  durable benchmark results.
---

# Zinder Benchmarking and Regression Qualification

1. **Export derived limits from the crate that applies them**: When a validator checks a limit the build derives, export the derivation from the crate that applies it and record the applied value in the report. A validator that re-derived the sorter ceiling rejected every default run (#782). See `address_transaction_sort_memory_bytes` in `crates/zinder-wallet-rocksdb/src/projection_load.rs`.
2. **Stage timers and digest stability**: Read the construction stage timers before tuning fetch or parse parallelism, and verify stored digests are unchanged after any hashing change. Dense construction spends most of its loader time hashing, and parallel hashing must reproduce what a serial loader derives (#609). See [ADR-0009 decision 4](../../docs/adrs/0009-ingest-lifecycle-and-construction.md#decision) and `zinder_ingest_canonical_block_load_stage_duration_seconds` in [Metrics](../../docs/reference/metrics.md).
3. **Alternating same-host comparisons**: Confirm a release regression with the alternating same-host comparison, built for the same target and features, and corroborate timing with physical reads. Both arms run on one host with pairs that alternate baseline-first and candidate-first (#837). See [Wallet performance qualification](../../docs/runbooks/wallet-performance-qualification.md).
4. **Artifact placement**: Keep transient scratch files, ad-hoc configs, fixtures, scratch stores, and Rust build directories in the active worktree's `.tmp/`. Place durable benchmark results, profiles, metrics datasets, charts, and investigation reports in a dated subdirectory (`<YYYY-MM-DD>-<slug>/`) under the main checkout's ignored `docs/investigations/`, resolved with `"$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")/docs/investigations"`. Never copy binaries, `*.rocksdb` or `*.zinder-store` stores, `target/` directories, or cloned repositories into `docs/investigations/`. See [CLAUDE.md Local Storage Conventions](../../CLAUDE.md#local-storage-conventions).
5. **Hosted multi-node GCP campaigns and public dashboard qualification**: Use [`ZcashFoundation/zinder-perf`](https://github.com/ZcashFoundation/zinder-perf) (and the `zinder-gcp-benchmark-campaign` skill when installed) for hosted GCP benchmark campaigns, multi-node peer comparisons, and `perf.zinder.zfnd.org` dashboard publication rather than workstation `zinder-bench` runs.
