# Repository Guidelines

[CLAUDE.md](CLAUDE.md) contains the canonical repository instructions. Read and follow it before making changes; this file is a concise project reference.

Task-specific checklists live in `.agents/skills/`:
- [zinder-project-delivery](.agents/skills/zinder-project-delivery/SKILL.md): GitHub Project 7 delivery fields, native issue hierarchy, labels, milestones, and topology qualification.
- [zinder-deploy](.agents/skills/zinder-deploy/SKILL.md): Kubernetes probes, Compose/systemd `nofile` limits, Dockerfile pins, and `scripts/validate-deployment-admission.sh`.
- [zinder-release](.agents/skills/zinder-release/SKILL.md): persisted-data upgrade classes, PR-equivalent release checks, CPU feature gating, and OCI attestation verification.
- [zinder-node-upgrade](.agents/skills/zinder-node-upgrade/SKILL.md): consensus crate cohort pins, historical vectors, `SourceError` refusals, and `rust-rocksdb` bumps.
- [zinder-bench](.agents/skills/zinder-bench/SKILL.md): derived-limit exports, stage timers, alternating same-host comparisons, and investigation artifact placement.
- [zinder-perf](.agents/skills/zinder-perf/SKILL.md): cache bounds and MRU lineage, single-flight coalescing, lock discipline, 64 KiB decoded-size offload, RocksDB `ReadOptions` and batchers, `jsonrpsee` hygiene, and PostgreSQL/RocksDB parity with warm-hit proofs.

## Project Structure

This is a Rust 2024 workspace:

- `crates/`: domain crates (`zinder-core`, `zinder-canonical-facts`, `zinder-store`, `zinder-rocksdb-bulk-load`, `zinder-segments`, `zinder-segment-store`, `zinder-postgres`, `zinder-source`, `zinder-proto`, `zinder-wallet-projection`, `zinder-wallet-rocksdb`, `zinder-client`, `zinder-runtime`, `zinder-testkit`).
- `services/`: unified CLI binary `services/zinder` (`bin/zinder`, OCI `ghcr.io/zcashfoundation/zinder`) and core role libraries (`zinder-ingest`, `zinder-wallet-projector`, `zinder-query`).
- `plugins/`: bundled integrations (`zinder-explorer-views`, `zinder-lightwalletd`, `zinder-explorer-query`, `zinder-cipherscan`).
- `tools/`: `zinder-bench` and `zinder-proto-codegen`.
- `deploy/`, `scripts/`, `docs/`: deployment manifests ([deploy/README.md](deploy/README.md)), CI and policy gates ([scripts/README.md](scripts/README.md)), and architecture, ADRs, references, and runbooks ([docs/README.md](docs/README.md)).
- Integration tests sit in `tests/{integration,live,perf}/` per crate ([Testing Runbook](docs/runbooks/testing.md)).

## Core Commands

- `cargo fmt --all --check`: verify formatting.
- `cargo check --workspace --all-targets --all-features`: type-check all crates and test targets.
- `cargo clippy --workspace --all-targets --all-features -- -D warnings`: strict lint gate.
- `cargo nextest run --profile=ci`: T0/T1 unit and integration tests.
- `cargo nextest run --profile=ci-parity`: T4 consumer-contract certification tests.
- `cargo nextest run --profile=ci-perf`: T2 performance tests.
- `cargo nextest run -p zinder-bench --profile=ci-postgres --run-ignored=all`: PostgreSQL driver gate (requires `ZINDER_TEST_POSTGRES_DATABASE_URL` on a fresh disposable database).
- `RUSTDOCFLAGS='-D warnings' cargo doc --workspace --all-features --no-deps`: validate docs.
- `cargo deny check` and `cargo machete`: check dependency policy and unused dependencies.
- `cargo llvm-cov --workspace --all-features --no-report`: local coverage.
- T3 live tests: see [CLAUDE.md §Live Node Tests](CLAUDE.md#live-node-tests-t3).

## Coding, Testing, Storage, and PR Essentials

- **Rust & lints**: MSRV is Rust 1.100 (keep `Cargo.toml`, `rust-toolchain.toml`, `clippy.toml`, CI actions, and Docker `RUST_VERSION` aligned). Workspace denies `unsafe_code`, warnings, `unwrap`, `expect`, `panic`, `todo`, debug prints, `unreachable_pub`, and `std::sync::{Mutex,RwLock}`. Use `parking_lot` for synchronous state and `tokio::sync` only when guards cross `.await`. Use domain names from [public-interfaces.md](docs/architecture/public-interfaces.md); avoid `utils`, `helpers`, or `manager` modules (`tests/common/` excepted). Live test functions under `tests/live/` use plain `snake_case_describing_behavior` without `live`, `regtest`, `testnet`, `mainnet`, or `z3`.
- **Testing**: Trace real requests and restarts through shipped defaults, cover ordinary and failure paths together, assert work directly (e.g., read counts or paused clocks), and keep benchmark overrides separate from shipped-default evidence.
- **Artifacts**: Keep transient scratch files, configs, stores, and `target/` in the active worktree's `.tmp/`. Put durable benchmark reports and profiles in `"$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")/docs/investigations/<YYYY-MM-DD>-<slug>/"`, never binaries or stores ([CLAUDE.md §Local Storage Conventions](CLAUDE.md#local-storage-conventions)).
- **Commits & PRs**: Use Conventional Commits and provide a `.changes/unreleased/*.yaml` fragment or exact no-note waiver ([CLAUDE.md §Pull Request Release Notes](CLAUDE.md#pull-request-release-notes)).
- **Security**: Never print secrets or raw auth material (`--print-config` must redact). Production-like stores require an explicit network and fail closed on schema, network, or reorg-window mismatches.

## Universal Invariants (Lessons Learned)

Each rule below is tied to a real regression or ADR; follow the linked doc before changing the area.

### Codebase Structure

- **Shared rule, one implementation**: Give a rule shared across runtimes one implementation in `zinder-runtime` with a small probe seam (`CanonicalFenceProbe`, `ComposedReadiness`) (#116, #118, #334, #346).
- **Single consumer registry**: Derive every consumer list from one registry and cover it with a conformance test ([Adding a consumer](docs/architecture/materialized-view-plane.md#adding-a-consumer), #119).
- **Supervise background tasks**: Register every background task of a wallet-serving gRPC runtime with `SupervisedRuntime` so early exit stops the process non-zero and names the task ([Background task failure](docs/architecture/service-operations.md#background-task-failure), #338).
- **Isolate optional capability faults**: Report faults in optional capabilities (such as Explorer views) as degraded, never in readiness gating wallet listeners ([ADR-0020](docs/adrs/0020-materialized-views.md#decision), #826).
- **Consumer-backed wallet methods**: Add native wallet methods only when a named consumer calls them, and amend the ADR in place when consumer evidence contradicts it ([ADR-0017](docs/adrs/0017-transparent-wallet-queries.md#decision), [ADR-0025](docs/adrs/0025-oblivious-http-gateway-boundary.md), #143, #864).
- **Port tests before deleting legacy paths**: Before deleting a superseded component, port tests for still-running production behavior onto the production type, remove its API and client methods together, and update owning docs (#115, #143).

### Choosing Primitives

- **Use the lowest transport layer**: Check whether `tonic`, `hyper`, or `jsonrpsee` exposes a knob before building custom wrappers, and inspect pinned dependency defaults before overriding or relying on them ([ADR-0007](docs/adrs/0007-node-failure-recovery-and-transport-policy.md#decision), #283, #342, #528, #562). Always call `.set_rpc_middleware(` on `HttpClientBuilder` without `.rpc_logger(`, which serializes full RPC bodies even when tracing is disabled.
- **Sockets, bodies, and async boundaries**: Set `TCP_NODELAY` on accepted/dialed sockets, wrap collected HTTP bodies in `http_body_util::Limited`, gate blocking offload at 64 KiB **decoded** size with `run_abandonable_on_blocking_thread`, keep hex decoding and RocksDB reads off async workers, and stream batched JSON-RPC responses instead of `serde_json::Value` ([Read interfaces](docs/architecture/storage-backend.md#read-interfaces), #605, #346).
- **Bounded caches and single-flight**: Give every in-memory cache explicit entry and byte ceilings, promote on hit (`get`, never `peek` without `promote`), key only on invalidating identity, and coalesce cold misses with keyed single-flight rather than holding a lock across I/O. Never add caller-keyed unbounded maps.
- **Never block inside `tokio::select!`**: Reserve bounded output permits as their own `select!` branch so tip changes, shutdown, and `closed()` stay responsive (`close_mempool_stream_on_tip_change` in `plugins/zinder-lightwalletd/src/grpc.rs`, #653).
- **Thread-local memoization**: Memoize pure derivations with a thread-local memo rather than a shared lock, and name the surviving check when removing a cross-check (`crates/zinder-core/src/commitment_tree_codec.rs`, #213, #219, #606).

### Storage, RocksDB, and Memory

- **Shared bounded open and `create_cfs`**: Open canonical, wallet, and view stores only through the shared bounded open path, and create all column families of a fresh store in one `create_cfs` call ([ADR-0005](docs/adrs/0005-bounded-process-memory.md#decision), #404, #831).
- **Page cache budget**: Release pages only after one-pass scans, never for served range, block, or supplement reads ([ADR-0005 decision 10](docs/adrs/0005-bounded-process-memory.md#decision), #754, #837).
- **Batched `MultiGet` for compact ranges**: Read compact-block payload ranges with batched `MultiGet` lookups rather than iterators over range data families (`tree_state_checkpoint` excepted) ([Canonical read path](docs/architecture/storage-backend.md#canonical-read-path), #229).
- **Single settled compact history**: Store settled compact history once and project new request shapes from the stored wire frame instead of decoding and re-encoding ([ADR-0014 decision 8](docs/adrs/0014-consumer-neutral-wallet-data-plane.md#decision), #630, #689).
- **Proportional publication and secondary work**: Keep work on every publication or secondary open proportional to what changed using cached forward scans with Bloom filters, ordered indexes, and watch signals instead of polling (#628, #720).
- **Deterministic materialized-view bytes**: Make block-derived view rows produce identical bytes after a reorg and back as a fresh apply (no `HashMap` iteration order or batch-dependent aggregates) ([ADR-0020 decision 9](docs/adrs/0020-materialized-views.md#decision), #119).
- **Named RocksDB `ReadOptions` and batch parity**: Use named per-store `ReadOptions` constructors (point reads, upper-bounded ranges, and `set_fill_cache(false)` on scans) instead of `ReadOptions::default()` or bare `iterator_cf`. Override all 8 batched `WalletTransitionRead` methods whenever `prefers_batched_reads()` returns `true`, and ship tip wakeups, live-tail cache keying, and offload policy on PostgreSQL and RocksDB in the same change.
- **Secondary parent directories**: Create a secondary's parent directories before opening it only when a primary exists, returning a typed error naming the path (`ensure_secondary_directory` in `plugins/zinder-explorer-query/src/runtime/mod.rs`, #789).

### gRPC, Protocol, and Compatibility

- **Explicit listener limits and client windows**: Set protective limits on every public gRPC (`public_grpc_server`) and HTTP (`serve_http` with `HttpListenerLimits`) listener with abusive-input tests ([ADR-0007](docs/adrs/0007-node-failure-recovery-and-transport-policy.md#decision), #517, #283). Never enable `http2_adaptive_window` on `zinder-client` fixed-window channels ([ADR-0015 decision 13](docs/adrs/0015-wallet-runtime-composition.md#decision), #537).
- **Response compression**: Keep negotiated response compression off by default and test negotiated transport features with a client that advertises them ([Response compression](docs/reference/configuration.md#response-compression), #733, #836).
- **Byte-bounded paged responses**: Bound paged responses by encoded bytes (e.g., 3.5 MiB for mempool snapshot pages, 16 MiB for `GetAddressUtxos`) and reserve room for the continuation cursor ([Mempool](docs/architecture/wallet-data-plane.md#mempool), #654).
- **Stream admission slot lifetime**: Release admission slots at the inner stream's terminal item, not when HTTP/2 drops the body (`SlotHoldingStream` in `plugins/zinder-lightwalletd/src/block_range.rs`, #560).
- **Epoch-pinned reads**: Resolve every wallet-derived field of a pinnable method from `at_epoch_id` or fail with the documented pin reason; never fall back to the unpinned tip ([Epoch pins](docs/architecture/explorer-plane.md#epoch-pins), #792).
- **Typed `NOT_FOUND` reasons**: Report `NOT_FOUND` as a domain not-found only when the typed reason proves absence, and have clients key on the reason ([ADR-0018 decision 3](docs/adrs/0018-transaction-facts-status-and-broadcast.md#decision), #105).
- **Lightwalletd parity**: Match status codes, limits, pool filtering, `Ping`, pre-Sapling tree states, and byte order to the pinned Go reference with parity tests ([lightwalletd compatibility](docs/reference/lightwalletd-compatibility.md), #266, #268, #414, #436).
- **Capabilities and range caps**: Advertise new server behavior through a capability string, gate client behavior on it, and keep protocol range caps as revision-bound constants shared by `zinder-proto`, `zinder-query`, and `zinder-client` ([Capabilities](docs/reference/capabilities.md), #794).

### Configuration and Runtime Convergence

- **Strict type-directed config loading**: Load configuration through the single strict loader without coercing env values before the destination type is known ([ADR-0021](docs/adrs/0021-shared-configuration-sections.md#decision), #755, #758).
- **Converge on transient conditions**: Let transient fence commits, node restarts, or new blocks converge instead of exiting; `zinder serve` starts wallet readers only after stores publish ([ADR-0016](docs/adrs/0016-wallet-serving-readiness.md#decision), #97, #110, #172, #787).
