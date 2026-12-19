# Repository Guidelines

[CLAUDE.md](CLAUDE.md) contains the canonical repository instructions. Read and
follow it before making changes; this file is a concise project reference.

## GitHub Delivery and Project Management

Open delivery work is tracked in the public [Zinder delivery Project 7](https://github.com/users/gustavovalverde/projects/7). Project metadata is part of the delivery contract, not a secondary documentation layer.

- Use GitHub's native parent and sub-issue hierarchy for decomposition. Use native `blocked by` relationships for hard prerequisites; do not maintain `Parent`, `Blocks`, `Blocked by`, or hand-written issue maps in issue bodies. Project `Blocked by` mirrors the native direct dependencies for board visibility.
- Every executable Zinder issue has one primary issue-kind label, exactly one `type:*` label, every relevant `area:*` label, one milestone, and Project 7 Status, Priority, and Track. Cross-repository PRs may omit a milestone when no Zinder exit gate applies, but they still require Project 7 Status, Priority, and Track.
- `type:afk` means every acceptance criterion can be completed from repository, fixture, or isolated-test evidence. `type:hitl` means at least one criterion requires a named human decision, credential, external system, public-network effect, operator-owned environment, or official interaction. `type:epic` is reserved for grouping issues with native executable sub-issues; it is not an implementation type.
- Use one workflow-state label where applicable: `needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, or `wontfix`. Apply `ready-for-agent` only to a sufficiently scoped autonomous issue; do not use it for epics, human-controlled qualification, or unresolved scope decisions.
- Apply area labels from the Zinder taxonomy: `area:ingest`, `area:storage`, `area:wallet`, `area:compat`, `area:operations`, `area:release`, `area:postgres`, and `area:explorer`. Create a new area label only when an outcome cannot be represented by these existing ownership boundaries.
- Issue bodies state the actor outcome, domain problem, delivery scope, acceptance criteria, execution boundary, durable references, and out-of-scope claims. They must not duplicate native hierarchy, native dependencies, or Project fields.

Project 7 uses these delivery fields:

- Priority: `P0 Now`, `P1 Next`, `P2 Later`, `P3 Backlog`, `Epic`.
- Track: `Wallet adoption`, `Single-host production`, `Query scalability`, `PostgreSQL topology`, `Explorer`, `Release engineering`.
- Milestones: M0 Consumer adoption, M1 Core reliability, M2 Operator-ready RocksDB, M3 Horizontal topology, and M4 Explorer. A milestone is an exit gate, not merely a topic label.

Wallet compatibility evidence and production-topology qualification are separate claims. Each topology and preset pair needs its own release-specific capacity, recovery, replacement, and operator evidence. `rocksdb` is supported for every preset. ADR-0004 records `postgres` as the topology for hosted fleets: it runs the production `light-wallet` endpoints while its benchmark certification completes, and the `wallet` preset on `postgres` waits on PostgreSQL wallet projection and the ADR-0004 benchmark gate.

Project 7's native workflows are enabled for item addition, sub-issue addition, issue closure, pull-request linkage, and pull-request merge. Preserve those workflows. After any issue, pull request, milestone, label, dependency, or Project mutation, verify the native hierarchy, direct dependencies, labels, milestone, Project Status/Priority/Track, and mirrored `Blocked by` value.

## Project Structure & Module Organization

This is a Rust 2024 workspace.

Domain crates live under `crates/`: `zinder-core` for shared types, `zinder-canonical-facts` for canonical block facts and their replay encoding, `zinder-store` for canonical storage contracts and the RocksDB adapter, `zinder-rocksdb-bulk-load` for the bulk-load and SST mechanics the storage engines share, `zinder-segments` for settled-segment formats and verification, `zinder-segment-store` for content-addressed segment storage, `zinder-postgres` for the PostgreSQL storage adapter, `zinder-source` for upstream node adapters and the shared `NodeTarget` config type, `zinder-proto` for generated protocol modules, `zinder-wallet-projection` for wallet projection domain and encoding contracts, `zinder-wallet-rocksdb` for wallet projection storage and construction, `zinder-client` for the typed consumer client surface, `zinder-runtime` for the operational HTTP surface and config loader, and `zinder-testkit` for fixtures and the `live::` test-helper module.

Service crates live under `services/`, bundled plugins live under `plugins/`, and tools live under `tools/`. `services/zinder` builds the unified `zinder` CLI (`zinder serve`, `zinder index`, `zinder run <role>`, `zinder snapshot`, `zinder backup`, `zinder migrate`, `zinder pir`, `zinder config`, and `zinder healthcheck`), which ships as the single release archive binary `bin/zinder` and single distroless OCI image `ghcr.io/zcashfoundation/zinder` (`USER 10001:10001`). The underlying role libraries remain invoked directly through `zinder run <role>`: `services/zinder-ingest` constructs and follows the canonical store as its only writer, `services/zinder-wallet-projector` builds wallet projections, `services/zinder-query` owns the wallet and application query boundary, `plugins/zinder-explorer-views` provides the materialized-view plane SDK and Explorer consumers, `plugins/zinder-lightwalletd` translates the lightwalletd protocol, `plugins/zinder-explorer-query` serves `ExplorerQuery` from the canonical store and optional materialized views, and `plugins/zinder-cipherscan` serves a Cipherscan-compatible REST surface. `tools/zinder-bench` is the storage benchmark harness, and `tools/zinder-proto-codegen` regenerates the checked-in protocol modules. Deployment assets live under [deploy/](deploy/README.md) (zero-TOML `docker-compose.yml` running `zinder-index` + `zinder-serve`, `deploy/kubernetes/statefulset.yaml`, `deploy/kubernetes/postgres-migrate-job.yaml`, `deploy/systemd/zinder.service`, and `deploy/bench/`), and CI/certification scripts are indexed in [scripts/README.md](scripts/README.md).

Integration tests sit beside each crate in `tests/{integration,live,perf}/` as documented in the [Testing Runbook](docs/runbooks/testing.md). Architecture, ADRs, references, and runbooks live under `docs/`; update them when a change alters boundaries, protocol bytes, storage semantics, or public vocabulary.

## Build, Test, and Development Commands

- `cargo fmt --all --check`: verify formatting.
- `cargo check --workspace --all-targets --all-features`: type-check all crates and test targets.
- `cargo clippy --workspace --all-targets --all-features -- -D warnings`: run the strict lint gate.
- `cargo nextest run --profile=ci`: run T0/T1 (unit + integration) tests.
- `cargo nextest run --profile=ci-parity`: run T4 consumer-contract certification tests.
- `cargo nextest run --profile=ci-perf`: run T2 (perf) tests.
- PostgreSQL driver gate: start a fresh disposable database, set `ZINDER_TEST_POSTGRES_DATABASE_URL`, then run `cargo nextest run -p zinder-bench --profile=ci-postgres --run-ignored=all`.
- `RUSTDOCFLAGS='-D warnings' cargo doc --workspace --all-features --no-deps`: validate docs.
- `cargo deny check` and `cargo machete`: check dependency policy and unused dependencies.
- `cargo llvm-cov --workspace --all-features --no-report`: run coverage locally before risky storage/parser changes.
- T3 (live) tests: see [CLAUDE.md §Live Node Tests](CLAUDE.md). Set `ZINDER_TEST_LIVE=1` plus the unified `ZINDER_NETWORK` and `ZINDER_NODE__*` env vars, then `cargo nextest run --profile=ci-live --run-ignored=all`.

## Coding Style & Naming Conventions

Use workspace-managed Rust 2024 settings and `rustfmt.toml`. The workspace MSRV is Rust 1.100; keep `Cargo.toml`, `rust-toolchain.toml`, `clippy.toml`, CI toolchain actions, and Docker `RUST_VERSION` args aligned whenever it changes. The lint baseline denies warnings, unsafe code, `unwrap`, `expect`, `panic`, `todo`, debug prints, unreachable public API, and `std::sync::{Mutex,RwLock}`. Prefer `parking_lot` for synchronous shared state and `tokio::sync` only when the guard must cross an async boundary. Prefer domain names from `docs/architecture/public-interfaces.md`: `ChainEpoch`, `ChainEvent`, `NodeSource`, `WalletQueryApi`, and related terms. Avoid generic modules such as `utils`, `helpers`, or `manager`. (`tests/common/` is the one exception: per-crate shared test helpers, included via `mod common;` in `tests/acceptance.rs`.)

Test functions under `tests/live/` use plain `snake_case_describing_behavior` names. Do not include `live`, `regtest`, `testnet`, `mainnet`, or `z3` in the function name; the directory and runtime parameterization handle that.

## Testing Guidelines

Before adding or removing a check on a hot path, trace a real request or restart through the shipped defaults. Identify who can produce the state, which boundary already validates it, and what can change afterward. Reuse an invariant while it holds. Account for untrusted input, interrupted writes, and operator changes at the boundaries where they can occur.

Cover the ordinary path and a reachable failure in the same fixture where practical. Assert work directly, for example by counting reads or advancing a paused clock. Keep benchmark overrides separate from evidence about shipped defaults. For quick feedback on checkpoint and forwarded wallet changes, run the [wallet regression tests](docs/runbooks/testing.md#check-wallet-regressions-locally).

Tests should exercise public boundaries and contract shapes: append, reorg, settlement, cursor validation, storage recovery, and parser edge cases. Tier organization is by directory: T0 unit (`#[cfg(test)] mod tests` in `src/`), T1 integration (`tests/integration/`), T2 perf (`tests/perf/`), T3 live (`tests/live/`). T3 tests are double-gated by `#[ignore = LIVE_TEST_IGNORE_REASON]` and `zinder_testkit::live::require_live()`; mainnet is rejected by default. Mutation testing is targeted at critical storage and parser functions through the CI workflow; expand that target set when changing those contracts.

## Investigation & Benchmark Artifacts

Keep transient scratch files, ad-hoc configs, scratch stores, fixtures, and Rust build directories in the active worktree's ignored `.tmp/`. Place durable local investigation artifacts — benchmark results, profiles, metrics datasets, charts, and investigation reports — in the main checkout's ignored `docs/investigations/`, resolved from either the main checkout or any git worktree with `"$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")/docs/investigations"`. Store each campaign in its own dated subdirectory (`<YYYY-MM-DD>-<slug>/`, or follow any local `README.md` or catalog tooling present there). Never place compiled binaries, `*.rocksdb` or `*.zinder-store` stores, `target/` directories, or cloned repositories in `docs/investigations/`, and never commit `docs/investigations/`. See [CLAUDE.md §Local Storage Conventions](CLAUDE.md#local-storage-conventions).

## Commit & Pull Request Guidelines

Use full Conventional Commits syntax for commits and pull request titles, for
example `fix(store): reject invalid reorg replacement`. Every pull request must
follow the [release-note instructions](CLAUDE.md#pull-request-release-notes) and
provide a `.changes/unreleased/*.yaml` fragment or the exact no-note waiver.
Only a [validated stable hotfix](docs/runbooks/releasing.md#prepare-a-stable-hotfix-in-one-pull-request)
may consume its own fragment in the final commit. Pull requests should summarize behavior changes, list
validation commands run, link related docs or ADR updates, and call out any
deferred production gap.

## Security & Configuration Tips

Never print secrets or raw authorization material. `--print-config` output must show explicit redaction markers. Production-like storage should be opened with an explicit network, and schema, network, and reorg-window mismatches should fail closed.

## Lessons Learned

This section indexes rules that agents repeatedly missed while working in this repository, each tied to a real regression, review finding, or deliberate decision. The linked page owns the detail; follow the link before changing the area, and amend that page, not this index, when the rule changes.

### Codebase structure

- **Give a rule that several runtimes apply one implementation in the shared crate, with a small probe seam so each runtime supplies only its reads.** Separate copies of the writer fence check and readiness composition disagreed (#116, #118, #334, #346). See `CanonicalFenceProbe` in `crates/zinder-runtime/src/canonical_fence_attestation.rs` and `ComposedReadiness` in `crates/zinder-runtime/src/composed_readiness.rs`.
- **Derive every list of consumers from one registry and cover it with a conformance test that iterates the registry.** A hand-kept list compiled with a gap and surfaced only as stale rows in an unrelated test (#119). See [Adding a consumer](docs/architecture/materialized-view-plane.md#adding-a-consumer).
- **Register every background task of a wallet-serving gRPC runtime (query, lightwalletd compatibility, Explorer) with `SupervisedRuntime`.** A task that ends early must stop the process non-zero and name the task (#338). See [Background task failure](docs/architecture/service-operations.md#background-task-failure).
- **Report a fault in an optional capability, such as Explorer views, as degraded and never in the readiness that gates wallet listeners.** View faults once withdrew wallet listeners from rotation (#826). See [Failure isolation and operations](docs/architecture/explorer-plane.md#failure-isolation-and-operations) and [ADR-0020](docs/adrs/0020-materialized-views.md#decision).
- **Add a native wallet method only when a named consumer calls it, and amend the ADR in place when consumer evidence contradicts it.** Uncalled transparent methods shipped as unavailable stubs (#143), and ADR-0025 drifted from the deployed gateway until it was amended (#864). See [ADR-0017 decision 1](docs/adrs/0017-transparent-wallet-queries.md#decision) and [ADR-0025](docs/adrs/0025-oblivious-http-gateway-boundary.md).
- **Before deleting a superseded component, port the tests that cover behavior production still runs onto the production type, and delete the tests that only covered the legacy path.** Remove its public API, capabilities, and client methods in the same change, and update the owning docs as the [Doc Maintenance Rule](CLAUDE.md#doc-maintenance-rule) requires (#115, #143).

### Choosing primitives

- **Check whether tonic, hyper, or jsonrpsee exposes the knob before building anything, then add the smallest owned piece at the lowest layer that can reach it.** A tower layer, a custom connector, a semaphore, and an owned connection loop each solved a different hidden limit (#283, #342, #528, #562). See [ADR-0007](docs/adrs/0007-node-failure-recovery-and-transport-policy.md#decision).
- **Set `TCP_NODELAY` explicitly on any socket you accept or dial through a hand-rolled accept loop or connector.** Without it, response trailers wait for the peer's delayed ACK, as the unary trailer latency in [Indexer comparison](docs/reference/indexer-comparison.md) shows. See `disable_nagle` in `crates/zinder-runtime/src/public_grpc_server/serving.rs` and `tcp_connector` in `crates/zinder-runtime/src/transport/connector.rs`.
- **Keep hex decoding and RocksDB reads off async workers, and decode batched JSON-RPC responses with a streaming serde visitor instead of `serde_json::Value`.** The batch path streams responses and decodes hex on the blocking pool (#605, #346). See [Read interfaces](docs/architecture/storage-backend.md#read-interfaces).
- **Inside `tokio::select!`, never await a bounded send in a branch while another branch (tip change, shutdown, `closed()`) must stay responsive.** Reserve the output permit as its own branch so an upstream subscription is dropped when the client goes away (#653). See `close_mempool_stream_on_tip_change` in `plugins/zinder-lightwalletd/src/grpc.rs`.
- **Memoize a pure derivation with a thread-local memo, not a shared lock, and when a change stops comparing something, name the check that still covers it.** A global mutex serialized hashing workers (#606). The root memo (#213) stopped comparing each snapshot with its in-memory frontier, which left intermediate construction checkpoints unverified until #219 restored the cross-check. See `crates/zinder-core/src/commitment_tree_codec.rs`.
- **When a validator checks a limit the build derives, export the derivation from the crate that applies it and record the applied value in the report.** A validator that re-derived the sorter ceiling rejected every default run (#782). See `address_transaction_sort_memory_bytes` in `crates/zinder-wallet-rocksdb/src/projection_load.rs`.

### Storage, RocksDB, and memory

- **Open canonical, wallet, and view stores only through the shared bounded open path, and create all column families of a fresh store in one `create_cfs` call.** Admission probes opened with default options were unbounded (#404), and per-family creation synced the options file once per family, taking a 32-store test from about 3 s to about 20 s (#831). See [ADR-0005 decisions 1 and 4](docs/adrs/0005-bounded-process-memory.md#decision) and [Resource bounds](docs/architecture/storage-backend.md#resource-bounds).
- **Treat page cache as part of the memory budget: release pages only after one-pass scans, never for served range, block, or supplement reads.** A drop-behind change sent hot wallet rereads to disk under constrained limits (#754, #837). See [ADR-0005 decision 10](docs/adrs/0005-bounded-process-memory.md#decision) and run `cargo nextest run --profile=ci-perf -E 'test(/^perf::constrained/)'` ([Performance](docs/runbooks/testing.md#performance)).
- **Read compact-block payload ranges with batched `MultiGet` lookups, not iterators over range data families.** Iterators open every overlapping L0 file and widen secondary invalidation (#229). `tree_state_checkpoint` lookups are the documented exception. See [Canonical read path](docs/architecture/storage-backend.md#canonical-read-path).
- **Store settled compact history once and project new request shapes from the stored wire frame instead of decoding and re-encoding.** Canonical fallbacks with re-encoding (#630) and a second signed-history catalog (#689) cost storage and reader CPU. See [ADR-0014 decision 8](docs/adrs/0014-consumer-neutral-wallet-data-plane.md#decision) and [Canonical read path](docs/architecture/storage-backend.md#canonical-read-path).
- **Keep work done on every publication or secondary open proportional to what changed.** Use one cached forward scan with Bloom filters on small hot families instead of per-row `fill_cache(false)` point reads, an ordered index instead of repeated minimum scans, and a watch signal instead of polling (#628, #720). See [Canonical read path](docs/architecture/storage-backend.md#canonical-read-path).
- **Make a materialized view's block-derived rows produce identical bytes after a reorg and back as a fresh apply of the winning branch.** Never write those rows in `HashMap` order or persist batch-dependent aggregates (#119). Event-derived rows keep the events they observed, so an incident log may differ by design. See [ADR-0020 decision 9](docs/adrs/0020-materialized-views.md#decision).
- **Create a secondary's parent directories before opening it, only when a primary exists, and return a typed error that names the path.** RocksDB creates only the leaf directory, and a fresh Explorer deployment failed on it (#789). See `ensure_secondary_directory` in `plugins/zinder-explorer-query/src/runtime/mod.rs`.
- **On every rust-rocksdb bump, read the engine's release notes for changed defaults and pin any that change newly written bytes, including the `default` column family.** The 0.54 bump moved the default compression to LZ4 and the statistics level recorded histograms Zinder does not export (#225, #405). See [Resource bounds](docs/architecture/storage-backend.md#resource-bounds).

### gRPC, protocol, and compatibility

- **Set every protective limit explicitly on each public listener and add a test that sends the abusive input.** Public gRPC listeners get theirs through `zinder_runtime::public_grpc_server`, HTTP listeners through `serve_http` with `HttpListenerLimits`, and bare `axum::serve` installs no header timeout (#517, #283). See [ADR-0007 decision 10](docs/adrs/0007-node-failure-recovery-and-transport-policy.md#decision).
- **Do not enable `http2_adaptive_window` on `zinder-client` channels while they set fixed HTTP/2 windows.** It resets both initial windows to 65,535 bytes on the pinned tonic and hyper (#537). See [ADR-0015 decision 13](docs/adrs/0015-wallet-runtime-composition.md#decision).
- **Keep negotiated response compression off by default, and test any negotiated transport feature with a client that advertises it.** Python grpcio advertises gzip on every channel, which took `GetBlockRange` off its zero-copy path (#733, #836). See [Response compression](docs/reference/configuration.md#response-compression).
- **Bound a paged response by its encoded bytes, not only its entry count, and reserve room for the continuation cursor.** Mempool snapshot pages stay at 3.5 MiB to fit the default 4 MiB client decode limit, with entry counts as a secondary cap (#654). Other methods have their own documented budgets, such as 16 MiB for `GetAddressUtxos`. See [Mempool](docs/architecture/wallet-data-plane.md#mempool).
- **Release an admission slot at the inner stream's terminal item, not when HTTP/2 drops the body.** Finished `GetBlockRange` streams stayed counted and caused burst refusals (#560). See `SlotHoldingStream` in `plugins/zinder-lightwalletd/src/block_range.rs`.
- **Resolve every wallet-derived field of a pinnable method from the epoch named by `at_epoch_id`, or fail with the documented pin reason.** A pinned read must never fall back to the unpinned tip (#792). See [Epoch pins](docs/architecture/explorer-plane.md#epoch-pins).
- **Report `NOT_FOUND` as a domain not-found only when the typed reason proves absence, and have clients key on the reason, not the status code.** A wallet that sees a false not-found may pay twice (#105). See [ADR-0018 decision 3](docs/adrs/0018-transaction-facts-status-and-broadcast.md#decision) and [`NOT_FOUND`](docs/reference/error-vocabulary.md#not_found).
- **In the lightwalletd adapter, match status codes, limits, pool filtering, `Ping`, pre-Sapling tree states, and byte order to the pinned Go reference, and prove each with a parity test.** Several wallet-visible mismatches were found late (#436, #268, #266, #414). Record deliberate differences on the same page. See [lightwalletd compatibility](docs/reference/lightwalletd-compatibility.md).
- **Advertise a new server behavior through a capability string, gate client behavior on it, and keep protocol range caps as revision-bound constants shared by `zinder-proto`, `zinder-query`, and `zinder-client`.** `IndexServerInfo` carries no free-form range limit. The wide compact-block range works this way (#794). See [ADR-0015 decisions 2 and 14](docs/adrs/0015-wallet-runtime-composition.md#decision) and [Capabilities](docs/reference/capabilities.md).

### Configuration

- **Load configuration through the one strict, type-directed loader, and never coerce env values before the destination type is known.** The previous generic config crate mangled secret strings and coerced scalars, and the typed loader preserves exact bytes and fails closed (#755, #758). See [How configuration is loaded](docs/reference/configuration.md#how-configuration-is-loaded) and [ADR-0021](docs/adrs/0021-shared-configuration-sections.md#decision).
- **Give a `global = true` Clap argument and any same-id subcommand argument the same value type.** Clap panics at run time on a mismatched read, which `cargo check` cannot catch (#829). Keep the sweep in `services/zinder/tests/integration/cli_arguments.rs` passing.

### Kubernetes, containers, and deployment

- **Never add an entrypoint wrapper that routes, renames, or filters `ZINDER_*` variables, and keep Compose and script knobs in separate `DEPLOY_*` files.** The image entrypoint is the `zinder` binary, and shell wrappers beside it were rejected as duplicated maintenance (#670, #759). The image smoke must prove an unknown `ZINDER_*` key fails (#766). See [ADR-0022 alternatives rejected](docs/adrs/0022-release-artifacts.md#alternatives-rejected) and [deploy/README.md](deploy/README.md).
- **Wire Kubernetes startup and liveness probes to `zinder healthcheck` and only the readiness probe to `--ready`.** `/healthz` answers at T=0 so multi-hour builds never trigger an orchestrator restart, while `/readyz` stays 503 until every required role is ready (#670). See [ADR-0016 decision 9](docs/adrs/0016-wallet-serving-readiness.md#decision) and `deploy/kubernetes/statefulset.yaml`.
- **Make a transient condition converge instead of exiting the process.** A writer commit during fence confirmation, a node restart, or a new block may briefly change readiness but must not exit, and `zinder serve` starts wallet readers only after the stores are published (#97, #110, #172, #787). See [ADR-0016 decisions 2 and 9](docs/adrs/0016-wallet-serving-readiness.md#decision).
- **Set `nofile` to at least 65536 on every Compose service and native systemd unit that opens RocksDB or settled segments.** Each cached settled-segment reader holds one open descriptor (#54, #615). Kubernetes has no per-pod rlimit field, so verify the node runtime default instead. See `zinder_store_settled_segment_cache_open_readers` in [Metrics](docs/reference/metrics.md) and `validate_compose_open_file_limits` in `scripts/validate-deployment-admission.sh`.
- **When a fix depends on a manifest, Dockerfile, or workflow property, add a rule to `scripts/validate-deployment-admission.sh` and a rejecting case to `scripts/test-deployment-admission.sh` in the same change.** The Rust suite does not exercise deployment text (#513, #45, #47). See [scripts/README.md](scripts/README.md).
- **Create a runtime directory with an earlier `mkdir -p` before `COPY --chmod`, and pin native build inputs the build host would otherwise supply.** BuildKit gives a directory it creates the file mode, which the PR image smoke now catches by exporting the image filesystem the way the release does (#174). jemalloc read the host's address width, so two builds differed (#233). See [the image smoke test](scripts/test-runtime-images.sh) and the jemalloc pin in [deploy/Dockerfile](deploy/Dockerfile).

### Dependencies and upstream

- **Before moving `zebra-chain`, the librustzcash cohort, or the Zakura crates, record known answers for historical v1 to v6 transactions and captured blocks, and require the bump to reproduce them.** Keep tests that reject trailing and truncated bytes for every transaction version (#136). See [Consensus Dependency Pins](CLAUDE.md#consensus-dependency-pins).
- **When you certify a node release, find what it newly refuses and give each refusal a typed `SourceError` class instead of leaving it to retry.** A node release that refuses incomplete block bodies would otherwise be retried every 250 ms as a changed view (#239). See `HistoricalBlockBodyUnavailable` in `crates/zinder-source/src/source_error.rs`.
- **Enable CPU-specific code only with a startup check that names every required feature, and keep an opt-out build argument and a signed portable artifact.** The x86-64-v3 baseline does not imply ADX, which the Pasta assembly backend needs (#452, #659, #771). See [ADR-0022](docs/adrs/0022-release-artifacts.md#decision).

### Testing, benchmarks, and regressions

- **Read the construction stage timers before tuning fetch or parse parallelism, and verify stored digests are unchanged after any hashing change.** Dense construction spends most of its loader time hashing, and parallel hashing must reproduce what a serial loader derives (#609). See [ADR-0009 decision 4](docs/adrs/0009-ingest-lifecycle-and-construction.md#decision) and `zinder_ingest_canonical_block_load_stage_duration_seconds` in [Metrics](docs/reference/metrics.md).
- **Confirm a release regression with the alternating same-host comparison, built for the same target and features, and corroborate timing with physical reads.** Both arms run on one host with pairs that alternate baseline-first and candidate-first (#837). See [Wallet performance qualification](docs/runbooks/wallet-performance-qualification.md).

### Release and process

- **Classify every change to persisted data by its upgrade class.** Follow the 1.x forward-migration rules for `compatible`, `additive`, `incompatible`, and `rebuild` changes: keep adjacent migrations and fixtures throughout 1.x, refuse unknown or unsupported schemas without mutating the store, and require a rebuild only when no forward step applies. See [ADR-0004 decision 9](docs/adrs/0004-storage-and-deployment-topologies.md#decision) and [Upgrade classes](.changes/README.md#upgrade-classes).
- **Give every release step that otherwise runs only on a tag a pull request equivalent.** A tag-only defect needs a new tag to fix, so the PR image smoke performs the same filesystem export the release does, and the release proves its binaries before it asks for approval (#174, #206). See [Releasing](docs/runbooks/releasing.md).
- **Do not combine an exact certificate identity with `--signer-workflow` in `gh attestation verify`.** GitHub CLI treats them as mutually exclusive, and the admission script rejects the combination in `release.yml` (#43). See [Verify the publication](docs/runbooks/releasing.md#verify-the-publication) and `scripts/validate-deployment-admission.sh`.
