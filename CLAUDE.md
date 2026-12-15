# CLAUDE.md

Guidance for Claude Code (claude.ai/code) working in this repository.

Zinder is a service-oriented Zcash indexer. Architecture, vocabulary, and boundary rules live under `docs/`; the docs are the source of truth and updating them is part of the change, not a follow-up.

## Where to read first

- [docs/README.md](docs/README.md): the doc index, grouped by reader, with the rules for keeping docs short and non-duplicated.
- [docs/architecture/overview.md](docs/architecture/overview.md): the runtimes, which one writes which store, how a block becomes a wallet response, and where a new capability belongs.
- [docs/architecture/public-interfaces.md](docs/architecture/public-interfaces.md): the vocabulary spine (type names, naming rules, protocol ownership, wire conventions).
- [docs/reference/configuration.md](docs/reference/configuration.md), [capabilities.md](docs/reference/capabilities.md), and [error-vocabulary.md](docs/reference/error-vocabulary.md): config fields and environment variables, capability strings, and error reasons.
- [docs/architecture/chain-ingestion.md](docs/architecture/chain-ingestion.md): the canonical commit pipeline.
- [docs/adrs/README.md](docs/adrs/README.md): the decision records, indexed by domain. [ADR-0003](docs/adrs/0003-epoch-bound-reads-and-storage-roles.md) covers epoch-bound reads and the writer and reader storage roles.
- [.changes/README.md](.changes/README.md): the pull request release-note workflow and fragment-writing guidance.
- [deploy/README.md](deploy/README.md) and [scripts/README.md](scripts/README.md): consolidated zero-TOML deployment manifests (`docker-compose.yml`, `kubernetes/statefulset.yaml`, `systemd/zinder.service`, `bench/`) and the repository script inventory.

## Unified Binary & Release Packaging

`services/zinder` provides the unified `zinder` CLI (`zinder serve`, `zinder index`, `zinder run <role>`, `zinder snapshot`, `zinder backup`, `zinder config <print|validate>`, and `zinder healthcheck`). Release packaging emits one archive binary (`bin/zinder`) and one distroless OCI image (`ghcr.io/zcashfoundation/zinder`, `USER 10001:10001`). Runtime presets are `light-wallet`, `wallet` (default), and `explorer` (with optional `--full-blocks` / `storage.full_blocks = true`). Individual role crates (`zinder-ingest`, `zinder-projector`, `zinder-materializer`, `zinder-query`, `zinder-compat-lightwalletd`, `zinder-explorer`, `zinder-compat-cipherscan`) remain as libraries invoked via `zinder run <role>`. Deployment uses zero-TOML `ZINDER_*` environment variables (`[storage].data_dir` path derivation, inline `*_PEM` TLS), with optional `--config` TOML files tolerating sibling service sections.

Before changing public types, storage layouts, protocol bytes, or service boundaries, read the relevant doc above and amend it in the same change.

## Default Validation Gate

Run before considering any change complete:

```bash
cargo fmt --all --check
cargo check --workspace --all-targets --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo nextest run --profile=ci
scripts/test-nextest-selectors.sh
cargo nextest run --profile=ci-parity
cargo nextest run --profile=ci-perf
RUSTDOCFLAGS='-D warnings' cargo doc --workspace --all-features --no-deps
cargo deny check
cargo machete
scripts/test-changelog.sh
scripts/validate-changelog.sh fragments
scripts/runbook-lint.sh docs/runbooks/testing.md
scripts/test-install-ci-tool.sh
git diff --check
```

`cargo nextest run` is the canonical workspace runner; the test tiers and live configuration are documented in the [Testing Runbook](docs/runbooks/testing.md). Profiles in `.config/nextest.toml`: `default`, `ci`, `ci-postgres`, `ci-perf`, `ci-live`, `ci-parity`. `cargo test --workspace --all-features` works as a libtest fallback (and is what `cargo mutants` shells), but is not the documented gate.

Heavier probes for trust-sensitive storage/parser changes (also run by scheduled CI):

```bash
cargo llvm-cov --workspace --all-features --no-report
cargo mutants \
  --workspace \
  --all-features \
  --cap-lints true \
  --jobs 3 \
  --minimum-test-timeout 180 \
  --timeout-multiplier 3 \
  --shard "${MUTATION_SHARD:-0/1}" \
  --file crates/zinder-store/src/canonical_store/live_commit.rs \
  --file crates/zinder-store/src/canonical_store/live_replacement.rs \
  --file crates/zinder-store/src/canonical_store/event_lifecycle.rs \
  --file crates/zinder-store/src/format/stream_cursor.rs \
  --file crates/zinder-store/src/canonical_store/rocksdb.rs \
  --file crates/zinder-store/src/canonical_store/settled_segments/snapshot.rs \
  --file crates/zinder-store/src/canonical_store/settled_segments/verification_record.rs \
  --file crates/zinder-store/src/canonical_store/block_replay.rs \
  --file crates/zinder-store/src/canonical_store/activation_schedule.rs \
  --file crates/zinder-store/src/canonical_store/control.rs \
  --file crates/zinder-store/src/canonical_store/block_load/codec.rs \
  --file crates/zinder-store/src/canonical_store/reader.rs \
  --file crates/zinder-store/src/canonical_store/served_tree_state.rs \
  --file crates/zinder-store/src/canonical_store/tree_state_replay.rs \
  --file crates/zinder-store/src/canonical_store/tree_state_densification.rs \
  --file crates/zinder-store/src/light_client_proofs.rs \
  --file crates/zinder-store/src/light_client_proofs/plan.rs \
  --file crates/zinder-segments/src/raw_block/index/consensus_header.rs \
  --file crates/zinder-core/src/history/writer/block.rs \
  --file crates/zinder-core/src/history/verification.rs \
  --file crates/zinder-core/src/history/verification/node.rs \
  --file crates/zinder-core/src/history/verification/scan.rs \
  --file crates/zinder-core/src/history/verification/scan/legacy.rs \
  --file crates/zinder-core/src/history/verification/scan/transaction.rs \
  --file crates/zinder-source/src/decode/compact_openings.rs \
  --file crates/zinder-client/src/history/scan.rs \
  --file crates/zinder-client/src/history.rs \
  --file crates/zinder-core/src/network_upgrade_activations.rs \
  --file crates/zinder-core/src/wire/transaction_fee.rs \
  --file crates/zinder-core/src/transaction_fee.rs \
  --file crates/zinder-core/src/transaction_public_facts.rs \
  --file crates/zinder-core/src/canonical_block_facts.rs \
  --file crates/zinder-segments/src/supplement/section.rs \
  --file crates/zinder-store/src/canonical_store/live_tail.rs \
  --file crates/zinder-core/src/canonical_block_replay.rs \
  --file crates/zinder-source/src/source_block.rs \
  --file crates/zinder-source/src/decode/block.rs \
  --file crates/zinder-source/src/decode/transaction.rs \
  --file crates/zinder-source/src/decode/error.rs \
  --file crates/zinder-source/src/decode/v7_refusal.rs \
  --file crates/zinder-postgres/src/range_continuity.rs \
  --file crates/zinder-postgres/src/reorg_halt.rs \
  --file crates/zinder-store/src/canonical_store/encoded_compact_range.rs \
  --file crates/zinder-segments/src/shielded/wire_projection.rs \
  --file services/zinder-ingest/src/artifact_builder.rs \
  --file services/zinder-ingest/src/writer/upgrade_park.rs \
  --file crates/zinder-rocksdb-bulk-load/src/bulk_load/variable_value_sort.rs \
  --file crates/zinder-wallet-rocksdb/src/accumulator_hashing.rs \
  --file crates/zinder-wallet-rocksdb/src/projection_load.rs \
  --file crates/zinder-wallet-rocksdb/src/store.rs \
  --file crates/zinder-core/src/utxo_set_commitment.rs \
  --file crates/zinder-wallet-projection/src/digest.rs \
  --file crates/zinder-core/src/lthash16.rs \
  --file crates/zinder-core/src/wire/transparent_lock_hash.rs \
  --file crates/zinder-core/src/wire/post_quantum_lookup.rs \
  --file crates/zinder-wallet-projection/src/rows.rs \
  --file crates/zinder-wallet-rocksdb/src/transition.rs \
  --file crates/zinder-store/src/canonical_store/spent_outputs.rs \
  --re 'snapshot\.rs:.*\bEntryReaders::kernel_verified\b|verification_record\.rs:.*\b(payload_scan_failed|payload_scan)\b' \
  --re 'zinder-postgres/src/range_continuity\.rs:.*\bRangeContinuity::(push|expected|require_complete)\b' \
  --re 'zinder-postgres/src/reorg_halt\.rs:.*\b(ObservedReorgHalt::(newer|reported_with)|PostgresWriterReorgHalt::readiness_detail)\b' \
  --re 'light_client_proofs(/plan)?\.rs:.*\b(encode_proof_row|check_epoch|decode_prefix|assemble_from_prefixes)\b' \
  --re 'consensus_header\.rs:.*\bverify_consensus_header_prefix\b' \
  --re 'history/(writer/block|verification|verification/node)\.rs:.*\b(auth_data_root|block_commitment|verify_history|combine)\b' \
  --re 'history/verification/scan(/legacy|/transaction)?\.rs:.*\b(verify_compact_scan|scan_leaf|check_cover|check_v4|effects_id|merkle_root|check)\b' \
  --re 'decode/compact_openings\.rs:.*\b(compact_transaction_openings|put_transaction)\b' \
  --re 'zinder-client/src/history/scan\.rs:.*\b(check_sizes|scan_boundaries)\b' \
  --re 'zinder-client/src/history\.rs:.*\b(bind|check_pool)\b' \
  --re 'encoded_compact_range\.rs:.*\b(stream_ascending|stream_descending|read_settled_segment_step|verify_step_linkage|project_live_wire)\b' \
  --re 'wire_projection\.rs:.*\b(project_shielded_block_wire_into|validate_shielded_block_wire|project_compact_tx_wire|extract_action_nullifier_wire)\b' \
  --re 'variable_value_sort\.rs:.*\b(next_record|next_record_into|RunReader|SortedRunSource|remove_runs|merge_group|merge_run_group|read_run_head)\b' \
  --re 'block_replay\.rs:.*\b(CanonicalReplaySliceSource|CanonicalReplaySliceScan|expected_visible_block_count)\b' \
  --re 'projection_load\.rs:.*\b(partition_settled_height_chunks|parallel_scan_worker_count|verify_completed_chunks|scan_one_settled_chunk|spawn_canonical_scan_worker)\b' \
  --re 'accumulator_hashing\.rs:.*\b(append_row|insert_unspent_output|settle|make_room|submit|spawn|drain|combine|push_row|push_unspent_output|hash_partial|HashingWorkers::start)\b' \
  --re 'zinder-wallet-rocksdb/src/store\.rs:.*\b(hash_prefix_key_ranges|HashPrefixKeyRange|fold_hash_prefix_ranges|HashPrefixRangeTotals|scan_range_count|primary_output_scan_range_count|address_transaction_scan_range_count|read_back_primary_output_rows|scan_primary_output_range|read_back_address_transaction_rows|scan_address_transaction_range|AddressTransactionTotals|PrimaryOutputTotals|PrimaryScanRange|SharedExpectedReorgUndoSuffix|spawn_validation_scan)\b' \
  --re '(utxo_set_commitment|zinder-wallet-projection/src/digest)\.rs:.*\b(combine|fold_lanes)\b' \
  --re 'decode/(block|transaction)\.rs:.*\b(parse_block|bytes_consumed|verify_transaction_merkle_root|transaction_identifiers|witnessed_transaction_identifiers|transaction_component_counts|serialized_size|compact_transaction_data|compact_sapling_outputs|compact_orchard_actions|compact_note_ciphertext_prefix|read_transaction|transparent_sizes|stated_fee_zat|zip233_amount_zat|transparent_inputs|post_quantum_inputs|transparent_outputs|lockbox_deposits)\b' \
  --re 'decode/v7_refusal\.rs:.*\b(classify_v7_refusal|v7_refusal|v7_envelope_refusal|read_v7_outer_envelope|read_v7_bundle_map|undecoded_v7_bundle|validates_with_defined_post_quantum_outputs)\b|decode/error\.rs:.*\b(admits_transaction_version|decodes_consensus_branch)\b' \
  --re 'transaction_public_facts\.rs:.*\b(ActionCountingRule::for_height|transparent_input_actions|logical_actions_u64|logical_actions|transparent_sizes_fit_counts)\b|canonical_block_replay\.rs:.*\bcheck_format_facts\b' \
  --re 'canonical_block_facts\.rs:.*\bencode_canonical_transaction_facts\b|supplement/section\.rs:.*\b(reconstruct_tx_facts|transaction_supplement_from_facts|encode_tag2_tx|decode_tag2_tx)\b' \
  --re 'live_tail\.rs:.*\b(encode_canonical_tx_supplement|decode_canonical_tx_supplement|scan_canonical_tx_supplement_for_wide_fee|encoded_canonical_tx_sup_len)\b' \
  --re 'transaction_fee\.rs:.*\b(fee_facts|encode_canonical_fee_facts|shielded_balances|pool_deltas|try_zip317_logical_actions|zip317_logical_actions|derive_lightwalletd_compact_fee|transaction_fee_zat|TransactionFeeBasis::new|TransactionFeeBasis::fee_zat|PendingTransactionFee::fee_zat|reads_value_flow|settled_fee_zat|zip317_fee_reduction_height|zip317_marginal_fee_zat|zip317_fee_for_logical_actions_zat|zip317_conventional_fee_zat)\b|artifact_builder\.rs:.*\bcompact_transactions\b' \
  --re 'upgrade_park\.rs:.*\b(first_undecodable_activation|UpgradeSchedules::boundary|newer_protocol_refusal|classify_preparation_failure|corroborate|UndecodableUpgrade::detail|UndecodableUpgrade::named_by_schedule|UpgradePark::bound|UpgradePark::replacement_bound|lower_boundary|release_unless_scheduled|release_after_commit)\b' \
  --re 'lthash16\.rs:.*\bexpand_lthash16_element\b' \
  --re 'transparent_lock_hash\.rs:.*\b(of_script_pub_key|of_post_quantum|of_address|transparent_address_text_kind|from_lookup_error|classify_long_script_text)\b' \
  --re 'post_quantum_lookup\.rs:.*\b(has_post_quantum_lookup_prefix|parse_post_quantum_lookup|other_unified_hrps|decode_unified_hrp|post_quantum_receiver)\b' \
  --re 'rows\.rs:.*\bcheck_spending_input_kind\b|transition\.rs:.*\b(apply_block_rows|spending_inputs)\b|projection_load\.rs:.*\binto_tracked_output\b' \
  --re 'spent_outputs\.rs:.*\b(SpentOutputResolver::planned_range|SpentOutputResolver::stop_requested|SpentOutputResolver::connect|SpentOutputResolver::learn|resolve_spent_output_run|block_transaction_bytes|encode_run_records|resolve_batch_len|outputs_created_for_run|find_spent_outputs|CreatingBlockLookup::read|created_output|encode_block_record|encode_lock|ScriptChunks::push|ScriptChunks::finish|ScriptCursor::place|ScriptCursor::chunks|decode_row|decode_entry|decode_lock|locate_locks|owned_lock|lock_hash|read_recorded_through|next_unrecorded_range|run_range|spent_output_run_start|next_spent_output_run_range|SpentOutputRun::check_commit|SpentOutputRecordRow::complete_for|SpentOutputRecordRow::script_chunks_within|SpentOutputRecordRow::into_values|SpentOutputRecordRow::into_spent_outputs|SpentOutputRecordRow::into_spent_outputs_within_budget|recorded_script_chunk_keys|resolved_outputs|check_row_spends|read_complete_rows|commit_spent_outputs)\b' \
  --re 'canonical_event_history|validate_live_settled_tip|validate_live_block_extension|validate_replacement_blocks|verify_auth_tag|from_raw_block_bytes|matching_fingerprint_prefix_len|preserves_through|next_activation_schedule|validate_activation_expectation|read_bound|validate_open_store_control|raise_reorg_policy|decode_reorg_policy_trailer|read_stored_final_note_commitment_roots_in_range|decode_stored_tree_state_roots|decode_checked_stored_roots|resolve_stored_roots_headers|framed_tree_size|skip_framed_node|read_tree_state_checkpoint_at|lookup_tree_state|find_tree_state|replay_tree_state|refuse_unadmitted_activations|reconstruct|required_seed_height|replay_compact_blocks|append_compact_block_commitments|requires_checkpoint|after_seed|scan_tree_state_strides|stride_ending_at_satisfied|next_tree_state_stride|first_seed_at_or_above|stride_satisfies|stored_heights_through_end|stored_tree_sizes|densify_tree_state_stride|replay_stride|append_stored_block|commitment_count|recorded_tree_sizes|commit_tree_state_stride|StoredStrideRows::read|StoredStrideRows::at|ReplayedTrees::append_block|ReplayedTrees::canonical_block_time|ReplayedTrees::checkpoint'
```

Single-test execution under nextest: `cargo nextest run -p <crate> -E 'test(<test_name>)'`. Tier filter: `-E 'test(/^integration::cli::/)'`. Integration tests live in each crate's `tests/{integration,live,perf}/` submodules; the per-crate binary is `tests/acceptance.rs`.

## CI Behavior

The pull request workflows cancel a superseded run when the pull request gets a
new push, give every job a timeout, and write Rust caches only from `main`.
`ci-pr` builds the workspace tests once as a nextest archive, runs them in four
shards and a tiers job, and reports one `ci gate` check. That gate also covers
the archive, live, parity, and macOS Darkside jobs selected by
`scripts/ci-pr-scope.py`. Core Rust jobs skip only verified prose changes
on PRs and pushes to `main` when no test reads the changed files.
Tools such as `cargo-nextest`, `cargo-deny`, `cargo-machete`, `cargo-llvm-cov`,
and `cargo-mutants` are never compiled from source in CI. `scripts/install-ci-tool.sh <name>`
installs the prebuilt release asset pinned in `.github/ci-tools.lock` after
verifying its sha256; change a tool's version, URL, and checksum together
there. Every external action, including those in `.github/actions/`, is pinned
to a full commit SHA. Keep the `CARGO_*` workflow-level variables identical in
`ci-pr.yml`, `live-tests.yml`, `parity-compat.yml`, and `protocol-contracts.yml`,
because they share
the `test` `Swatinem/rust-cache` key and the action hashes `CARGO_*` and
`RUST*` variables into it. PR and edge builds restore third-party crates
through `.github/actions/buildkit-cargo-cache`. Only `binary-archives` saves
a missing key from `main`. Leave `release.yml` uncached. The
[Testing Runbook](docs/runbooks/testing.md#continuous-integration) describes the
full policy.

## Pull Request Release Notes

Every pull request must provide one of 2 declarations:

1. Add or update a `.changes/unreleased/*.yaml` fragment for a change that
   affects operators, API consumers, deployment behavior, compatibility,
   security, or supported workflows.
2. Check the exact `- [x] No release note required` line in the pull request
   body for an internal-only change.

Install the repository-pinned Changie version and run `changie new` to create a
fragment:

```bash
go install github.com/miniscruff/changie@v1.26.0
changie new
```

Choose the changelog category and SemVer impact independently, use the real
pull request number, and write the body for a Zinder user or operator. When a
task includes publishing a new pull request and its number is not known, create
the pull request first, then add its fragment and push the follow-up commit. Do
not guess a future pull request number.

The required `dependency hygiene` CI job runs
`scripts/validate-changelog.sh pr`. It validates all pending fragments with
Changie. A changed fragment must exist at the PR head unless the
[stable hotfix procedure](docs/runbooks/releasing.md#prepare-a-stable-hotfix-in-one-pull-request)
reproduces the final commit from its parent, including the new fragment
and every pending note on the current base. Simply deleting a fragment fails.

Do not edit `CHANGELOG.md` for an ordinary pull request. Release preparation is
the only workflow that batches fragments into the changelog; follow the
[release runbook](docs/runbooks/releasing.md) and use
`scripts/prepare-changelog-release.sh` for that change.

## Live Node Tests (T3)

Network-touching tests live under `tests/live/`. They are double-gated by `#[ignore = LIVE_TEST_IGNORE_REASON]` and a `zinder_testkit::live::require_live()` runtime check, and read the same env-var schema as production binaries.

Regtest:

```bash
ZINDER_TEST_LIVE=1 \
  ZINDER_NETWORK=zcash-regtest \
  ZINDER_NODE__JSON_RPC_ADDR=http://127.0.0.1:29232 \
  ZINDER_NODE__INDEXER_GRPC_ADDR=http://127.0.0.1:39155 \
  ZINDER_NODE__AUTH__METHOD=basic \
  ZINDER_NODE__AUTH__USERNAME=zebra \
  ZINDER_NODE__AUTH__PASSWORD=zebra \
  cargo nextest run --profile=ci-live --run-ignored=all
```

Without `ZINDER_NODE__INDEXER_GRPC_ADDR`, the `zebra_indexer_mempool_*` tests skip.

The same schema runs the suite against Zakura. Start Zebra or Zakura on the CI
Regtest schedule as in the Testing Runbook's
[Regtest through NU7](docs/runbooks/testing.md#regtest-through-nu7) section.

Testnet (Z3 stack with cookie auth):

```bash
# Pull the cookie out of the Z3 shared cookie volume; works regardless of
# Z3's container name and matches the pattern in z3/docs/integrations/.
cookie=$(docker run --rm -v z3-testnet-cookie:/auth:ro alpine cat /auth/.cookie)
ZINDER_TEST_LIVE=1 \
  ZINDER_NETWORK=zcash-testnet \
  ZINDER_NODE__JSON_RPC_ADDR=http://127.0.0.1:18232 \
  ZINDER_NODE__INDEXER_GRPC_ADDR=http://127.0.0.1:18155 \
  ZINDER_NODE__AUTH__METHOD=basic \
  ZINDER_NODE__AUTH__USERNAME=${cookie%%:*} \
  ZINDER_NODE__AUTH__PASSWORD=${cookie#*:} \
  cargo nextest run --profile=ci-live --run-ignored=all
```

The parity-against-lightwalletd suite needs two more endpoints
(a running Zinder compat shim and a reference `lightwalletd-go`,
both pointed at the same Zebra):

```bash
ZINDER_TEST_PARITY_ZINDER_ADDR=http://127.0.0.1:9087 \
ZINDER_TEST_PARITY_LIGHTWALLETD_ADDR=http://127.0.0.1:9088 \
  cargo nextest run --profile=ci-live --run-ignored=all \
    -E 'test(/^live::parity_against_lightwalletd::/) and not test(tree_state_matches_reference_before_sapling_activation)'
```

The [Sapling boundary parity job](docs/runbooks/testing.md#parity-against-a-reference-lightwalletd)
uses a separate Regtest fixture.

`require_live()` rejects mainnet by default. Tests that target mainnet must opt in via `require_live_for(&[Network::ZcashMainnet])` or `require_live_mainnet()`. Local mainnet runs are supported against an operator-hosted Zebra.

Mainnet (Z3 stack):

```bash
cookie=$(docker run --rm -v z3-mainnet-cookie:/auth:ro alpine cat /auth/.cookie)
ZINDER_TEST_LIVE=1 \
  ZINDER_NETWORK=zcash-mainnet \
  ZINDER_NODE__JSON_RPC_ADDR=http://127.0.0.1:8232 \
  ZINDER_NODE__AUTH__METHOD=basic \
  ZINDER_NODE__AUTH__USERNAME=${cookie%%:*} \
  ZINDER_NODE__AUTH__PASSWORD=${cookie#*:} \
  cargo nextest run --profile=ci-live --run-ignored=all
```

Tests that did not opt in via `require_live_for(&[Network::ZcashMainnet])` still skip on mainnet; opt-in is per-test, not per-invocation.

`ZINDER_TEST_*` is stripped from `zinder_runtime::zinder_environment_source` so test-only knobs never leak into production config. There is no `ZINDER_Z3_*` namespace; tests use the production schema directly.

Test functions under `tests/live/` use plain `snake_case_describing_behavior` names. Do not include `live`, `regtest`, `testnet`, `mainnet`, or `z3` in the function name; the directory and runtime parameterization handle that.

## Coding Constraints

The workspace MSRV is Rust 1.100. Public crates inherit that version alongside
the internal crates and release binaries. Keep `Cargo.toml`,
`rust-toolchain.toml`, `clippy.toml`, CI toolchain actions, and Docker
`RUST_VERSION` args aligned whenever it changes.

The workspace `Cargo.toml` denies (not warns):

- `unsafe_code`, `warnings`, `missing_docs`, `unreachable_pub`, `unnameable_types`
- Clippy: `all`, `cargo`, `pedantic` (nursery is warn)
- `unwrap_used`, `expect_used`, `panic`, `todo`, `unimplemented`, `dbg_macro`, `print_stderr`, `print_stdout`, `wildcard_enum_match_arm`, `allow_attributes_without_reason`, `disallowed_types`
- Rustdoc: `broken_intra_doc_links`, `bare_urls`

`clippy.toml` extends this:

- `unwrap`, `expect`, `dbg`, `print` are also banned in tests.
- `too-many-lines-threshold = 80`, `too-many-arguments-threshold = 5`.
- `std::sync::{Mutex,RwLock}` are banned. Use `parking_lot` for synchronous shared state and `tokio::sync` only when a guard must cross an async boundary.
- Disallowed names: `data`, `info`, `item`, `result`, `stuff`, `thing`, `tmp`, `value`.

Practical effects:

- Always use `?` and typed errors; never `unwrap()`/`expect()`, even in tests.
- Every public item needs a doc comment. `#[allow(..., reason = "...")]` requires the `reason =` field.
- Use `eprintln!`/`println!` only in CLI `main`/`run` paths, behind an explicit `#[allow(clippy::print_stderr, clippy::print_stdout, reason = "...")]` block (see `crates/zinder-runtime/src/role_process.rs` and `services/zinder/src/main.rs`).
- Library crates use per-boundary `thiserror` enums. Binaries may use `anyhow` only at `main.rs`. Public domain crates must not expose `tonic::Status`, `rocksdb::*`, `jsonrpsee::core::ClientError`, `reqwest::Error`, or transport-specific errors.
- Use `#[non_exhaustive]` for public enums expected to gain variants.
- Supported build targets must have a pointer width of at least 32 bits; `zinder-core` enforces this so infallible `u32` to `usize` conversions stay honest.
- "Service" means a deployable runtime, not a Rust trait or struct name. Do not create types named `*Service`, `*Manager`, `*Handler`, `*Helper`, or modules named `utils`, `common`, `helpers`. Full vocabulary in [public-interfaces.md](docs/architecture/public-interfaces.md).
- Wire-boundary identifier translations live in `crates/zinder-core/src/wire/` (pure-domain helpers) and `crates/zinder-proto/src/wire/` (proto-enum mappings). Adding a new wire field starts there: locate or add a function for the concept, then call it from the boundary. Inline `transaction_id.as_bytes()`, inline `format!("{:08x}", ...)`, hardcoded capability literals, and duplicate `Network` to wire-string tables outside those modules are forbidden patterns (see [Public interfaces §Wire Conventions](docs/architecture/public-interfaces.md#wire-conventions); enforced by `wire_invariants.rs` and `capability_string_uniqueness.rs` on every `cargo nextest run --profile=ci`).

## Protobuf Generation

`zinder-proto` compiles from checked-in Rust modules and descriptor sets under
`crates/zinder-proto/generated/`; package consumers do not need `protoc` or a
build script. The private `zinder-proto-codegen` tool regenerates those files
with Buf 1.75.0 and protoc 36.2. Run
`PROTOC="$(command -v protoc)" scripts/regenerate-zinder-proto.sh --check` to
detect drift or replace `--check` with `--write` after an intentional protocol
change. Only repository maintainers run this tool; it is not part of the
published crate.

The lightwalletd schemas under `proto/compat/lightwalletd/` are vendored from
`zcash/lightwallet-protocol` (commit pinned in
`crates/zinder-proto/proto/compat/lightwalletd/COMMIT`, surfaced as
`zinder_proto::compat::lightwalletd::LIGHTWALLETD_PROTOCOL_COMMIT`). The `vendored-proto` CI job
compares them directly with that tagged upstream pin; record any future temporary
deviation in [the provenance record](crates/zinder-proto/proto/compat/lightwalletd/UPSTREAM.md).

Native protocol changes go under
`crates/zinder-proto/proto/zinder/v1/`. After editing, regenerate the checked-in
artifacts and add a generated message round-trip test in
`crates/zinder-proto/tests/`.

## Local Storage Conventions

`.gitignore` excludes `target/`, `.tmp/`, `*.rocksdb/`, `*.zinder-store/`, `*.profraw`, and `lcov.info`. Use `.tmp/` for ad-hoc TOML configs, scratch stores, and fixture captures. Per-network store paths must be distinct (`zcash-mainnet`, `zcash-testnet`, `zcash-regtest`); a store opened for one `Network` rejects commits from another.

Durable local investigation artifacts live in the main checkout's ignored `docs/investigations/`, shared across git worktrees so results survive ephemeral worktree removal. Resolve that directory from either the main checkout or any worktree with:

```bash
investigations="$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")/docs/investigations"
```

- Keep transient scratch files, ad-hoc configs, fixtures, scratch stores, and Rust build directories in the active worktree's `.tmp/`.
- Place durable benchmark results, performance profiles, metrics datasets, charts, and investigation reports in a dedicated subdirectory per campaign under `docs/investigations/` (`<YYYY-MM-DD>-<slug>/`, following any local `README.md` or catalog scripts present there).
- Never copy compiled binaries, `*.rocksdb` or `*.zinder-store` stores, `target/` directories, or cloned repositories into `docs/investigations/`, and never commit `docs/investigations/`.

## Doc Maintenance Rule

When a change alters a service boundary, public API, storage byte layout, protocol surface, or vocabulary, update the owning document in `docs/` in the same change.

Each topic has one owning page, listed in [docs/README.md](docs/README.md). Explain a topic there and link to it from everywhere else; do not restate it in a second page, an ADR, or a runbook. Architecture pages describe how the system works now, reference pages hold facts to look up, runbooks give steps, and ADRs record why. Keep migration history, dated evidence, and plans out of `docs/`.

ADRs are written in present tense and describe the current decision. When a decision changes in a domain an ADR already covers, edit that ADR in place. Only a decision in a new domain gets a new ADR with the next contiguous number.

## Consensus Dependency Pins

`zebra-chain` is pinned to `20.0.0`, the release Zebra 8.0.0 uses, with the matching librustzcash stack (`zcash_address 0.15.0`, `zcash_protocol 0.12.0`, `zcash_primitives 0.32.0`, `zcash_transparent 0.13.0`, `zcash_script 0.7.0`, `orchard 0.17.0`, `sapling-crypto 0.10.0`, `incrementalmerkletree 0.9.2`, `zip32 0.3.0`, and `secp256k1 0.33.1`) so no duplicate librustzcash type exists at the `zebra-chain` boundary. `zinder-testkit` pins `zcash_keys 0.18.0`, the release that shares this stack. This cohort decodes version 1 through 7 transactions, including version-6 transactions under Ironwood (NU6.3, consensus branch ID `0x37a5165b`) and NU7 (consensus branch ID `0x77190ad9`) and version-7 transactions under the NU8 branch. Zinder certifies two node runtimes, which the live and parity lanes run side by side: Zebra 7.3.0 (`docker.io/zfnd/zebra:7.3.0@sha256:c1c46dc115a080ac9c760da3d279038e5f108b58929c5c97c70c4a3a3ffc4d9e`) and Zakura 1.9.1 (`docker.io/zakuracore/zakura:1.9.1@sha256:99e7b901dd61b0dc27fb2d418697a496f72a8a139d780540a738c3f4ce8553c6`). The certified images and their through-NU7 test schedules retain these pins; `deploy/zebra/regtest-nu8.toml` runs `docker.io/zfnd/zebra:8.0.0@sha256:f067b780eb416e7cfd0b0e36f9c84a690e396e6c6a9959431a2f479ef4564571` through NU8 on the NU8 chain fixture's schedule, and the `live-tests` NU8 Regtest job loads that fixture into it with `scripts/load-nu8-regtest-chain.sh` and runs `scripts/verify-nu8-regtest.sh`. `scripts/check-zcash-upstream-alignment.sh` fails when `zebra-chain` resolves to a version other than `20.0.0`, when any of these crates resolves to a version other than the one `zebra-chain` uses, when `zcash_keys` resolves to a version other than `0.18.0`, or when a runtime image differs from its pinned digest anywhere the lanes, their docs, or the NU8 Regtest configuration name it. Advance the crate cohort with the Zebra pin, because `zebra-chain` selects it. Zakura builds on its own crate stack and can advance separately, but a protocol change, such as a new network upgrade or consensus branch ID, needs both runtimes certified on versions that speak it. The [node source boundary](docs/architecture/node-source-boundary.md#decoding-blocks-and-transactions) specifies the format the decoder reads. When advancing the pins in `Cargo.toml` and `Cargo.lock`, regenerate `crates/zinder-testkit/fixtures/zakura-nu8-regtest-chain.json` from a node that speaks the same NU8 format. Update `crates/zinder-source/src/decode/v7_refusal.rs` and `crates/zinder-source/src/decode/nu8_tests.rs` for changes to the NU8 encoding. Check the independent layout reader in `crates/zinder-testkit/src/nu8_regtest_chain.rs`. For post-quantum receiver changes, update `crates/zinder-core/src/wire/post_quantum_lookup.rs`, `crates/zinder-core/tests/fixtures/pq_ua_lookup_vectors.json`, and `crates/zinder-core/tests/integration/post_quantum_lookup.rs`. Follow [Capturing node fixtures](docs/runbooks/capturing-node-fixtures.md#refresh-the-nu8-fixture) to check the fixture and its consumers. `cargo-deny` denies all git sources and unknown registries.

For the NU8 verifier, check the independent layout readers in
`scripts/verify-nu8-regtest.sh` and `scripts/test-verify-nu8-regtest.sh`.
Check the node fee and ZIP 233 NSM bundle reader in
`services/zinder-ingest/tests/common/nu8_comparison.rs` and its stub response
in `services/zinder-ingest/tests/integration/nu8_comparison.rs`.
