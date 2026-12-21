# Testing

<!-- description: Choose the right tests for a Zinder change, run the same checks as CI, and test against a Zebra or Zakura node. -->

This runbook tells contributors how to run Zinder's tests: the test tiers,
the validation gate every change must pass, what CI runs, and how to run the
live tests against a real Zebra or Zakura node.

## Test tiers

Tests are split into tiers by where they live. Each tier has a
[nextest](https://nexte.st) profile in `.config/nextest.toml`.

| Tier | Location | Profile | Needs | Runs in CI |
| --- | --- | --- | --- | --- |
| T0 unit | `#[cfg(test)]` modules in `src/` | `ci` | Nothing | Every pull request |
| T1 integration | `tests/integration/` | `ci` | Nothing | Every pull request |
| T1 PostgreSQL | Selected tests in `zinder-bench`, `zinder-postgres`, `zinder-lightwalletd`, `zinder-ingest`, `zinder-explorer-query`, `zinder-query`, and `zinder-client` | `ci-postgres` | A disposable PostgreSQL database | Every pull request |
| T2 perf | `tests/perf/`, or a crate's `#[cfg(test)] mod perf` when the code it measures is private to the crate | `ci-perf` | Nothing | Every pull request |
| T3 live | `tests/live/` | `ci-live` | A running node, and for some tests more endpoints | Nightly, on node-facing pull requests, and weekly on Testnet |
| T4 parity | `tests/parity/` in `zinder-client` | `ci-parity` | Nothing; it uses fixtures | Every pull request |

The default profile's filter keeps the live, perf, and parity tiers out of an
ordinary run:

```toml
default-filter = "not test(/^live::/) and not test(/^perf::/) and not test(/^parity::/)"
```

Every live test is also `#[ignore]`d and checks `ZINDER_TEST_LIVE=1` at run
time. A stray `cargo test` therefore never contacts a node. The PostgreSQL
test is `#[ignore]`d for the same reason.

The T4 parity tier checks the request and error shapes that consumers depend
on: lightwalletd clients, Zallet, lightwalletd operators, and explorers. Real
wallets are certified as [Certify a consumer](#certify-a-consumer) describes.
The Zallet `ChainView` suite (`tests/parity/zallet_chain_view/`) checks pinned
views, `CHAIN_EPOCH_PIN_UNAVAILABLE` retirement, and one-round-trip-per-entry
fork locates on Regtest across Ironwood activation and a reorg (`--no-capture`
prints locate timings). Live parity against a reference lightwalletd is a T3
test; see [Parity against a reference lightwalletd](#parity-against-a-reference-lightwalletd).

## Default validation gate

Run this before you consider a change complete. Every command must exit zero.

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

`scripts/test-nextest-selectors.sh` verifies every test-name predicate across
the nextest profiles, qualification script, and live/parity workflows, enforces
that the PostgreSQL 18 driver step selects only the `zinder migrate` inspection
tests from `zinder`, and delegates
[read conformance suite](../architecture/storage-backend.md#read-interfaces)
lane validation to `scripts/check-read-conformance-selection.py` (which enforces
exact matrix partitioning, `shell: bash`, literal `run: |` blocks, and parity
across in-memory, `RocksDB`, and PostgreSQL 18 lanes). Set
`NEXTEST_ARCHIVE_FILE` or `NEXTEST_EXTRACTED` (which takes precedence) to list
archived tests without Cargo or rustc. No database is required.

The `dependency hygiene` CI job also runs script tests for release, deployment,
storage-benchmark, and entrypoint policy. When you change one of those areas,
run the matching `scripts/test-*.sh` locally.

### Area-specific gates

Run these in addition to the default gate when your change touches the area.

| You changed | Run |
| --- | --- |
| `zinder-core`, `zinder-proto`, `zinder-client`, their manifests, or generated protocol files | `scripts/verify-sdk-packages.sh`, and `scripts/check-public-api.sh origin/main` |
| A crate's dependencies or a new workspace package | `python3 -B scripts/test-dependency-boundary.py` |
| A file a crate includes, or `scripts/check-crate-file-boundary.py` | `python3 -B scripts/check-crate-file-boundary.py`, and `python3 -B scripts/test-crate-file-boundary.py` |
| A read conformance engine or family, a `ci-pr` test step, or `scripts/check-read-conformance-selection.py` | `python3 -B scripts/test-read-conformance-selection.py`, and `scripts/test-nextest-selectors.sh` |
| Native history proofs, consensus headers, or verified tree states | [Native history proofs](#native-history-proofs) and the [PostgreSQL gate](#postgresql-gate) |
| The PostgreSQL benchmark path or its driver dependencies | The [PostgreSQL gate](#postgresql-gate) |
| Storage commit paths, parsers, or the canonical live commit, replacement, or event lifecycle | The [heavy probes](#heavy-probes) |
| Node-facing code | The [live tests](#live-tests) on Regtest |
| The `proto breaking` job or the scripts it runs | `scripts/test-base-proto-compatibility.sh`, `scripts/test-published-proto-compatibility.sh`, and `scripts/test-proto-break-approvals.sh`, with the Buf version that `BUF_VERSION` in `protocol-contracts.yml` pins on `PATH` |

`scripts/verify-sdk-packages.sh` packages and builds the three public crates
without `PROTOC` and compiles a standalone consumer against the extracted
packages. `scripts/check-public-api.sh <base>` runs `cargo-semver-checks`
(installed via `scripts/install-ci-tool.sh cargo-semver-checks`); a deliberate
break passes only with a `.changes/unreleased/*.yaml` fragment whose `Bump` is
`major`. The three `scripts/test-*-proto-*.sh` scripts run offline against
fixtures and fake `gh` responses.

### Native history proofs

Use the solved Regtest fixture to test a client against a RocksDB reader
over loopback gRPC. The tests cover all eight history epochs through NU7,
a reorg across an activation, and a displaced anchor. They also replay
archived Mainnet responses to check how the SDK handles a pin expiring
partway through a batch.

```bash
cargo nextest run --locked -p zinder-client --features history-proofs --profile=ci \
  -E 'test(/^integration::history_proof::/)'
```

The [PostgreSQL gate](#postgresql-gate) enables the same SDK feature. It
runs the shared cases against a PostgreSQL reader and compares the proof
bytes from both stores before and after the reorg. Neither test run needs
a live Zcash node.

To check an offline client without the gRPC transport, run the verifier
tests on the host and compile the same feature for WebAssembly.

```bash
cargo nextest run --locked -p zinder-client --no-default-features --features history-proofs \
  --lib --profile=ci -E 'test(/^history::/)'
rustup target add wasm32-unknown-unknown
cargo check --locked -p zinder-client --no-default-features --features history-proofs --target wasm32-unknown-unknown
```

### PostgreSQL gate

The direct PostgreSQL gate covers the benchmark, canonical store,
lightwalletd compatibility, ingest lifecycle, explorer startup,
[`zinder migrate`](../architecture/storage-backend.md#inspecting-with-zinder-migrate)
inspection through a least-privilege reader role, and the
shared, segment sealing, store lineage, spent-output, and `FollowBlocks` cases of the
[read conformance suite](../architecture/storage-backend.md#read-interfaces)
against the PostgreSQL reader. Use a disposable database.
Each test removes what an earlier run left behind, so repeated runs can share
one database. Connect as a superuser so the tier can create and drop temporary
roles for the privilege checks.
[Storage benchmark environment](../../deploy/storage-benchmark.md#run-the-postgresql-driver-integration-gate)
shows how to start and remove that database.

```bash
ZINDER_TEST_POSTGRES_DATABASE_URL='postgresql://zinder_bench:zinder_bench_local_only@127.0.0.1:55432/zinder_bench' \
  cargo nextest run --locked --workspace --all-features --profile=ci-postgres --run-ignored=all \
    -E 'package(=zinder-bench) | package(=zinder-postgres) | package(=zinder-lightwalletd) | package(=zinder-ingest) | package(=zinder-explorer-query) | package(=zinder-query) | package(=zinder-client) | (package(=zinder) & test(/^integration::postgres::migrate::/))'
```

The `transaction_work`, `range_work`, and `live_page_work` assertions live in
`crates/zinder-postgres/tests/`. Set `ZINDER_TEST_POSTGRES_READER_DATABASE_URL`
to a transaction-mode `PgBouncer` endpoint and
`ZINDER_TEST_POSTGRES_POOLER_ADMIN_DATABASE_URL` to its admin console
(`pgbouncer` database) to exercise segmented readers through the pooler. CI
runs the seven-package selection and `zinder migrate` inspection tests directly
on PostgreSQL 18, `zinder-bench` and `zinder-postgres` through `PgBouncer` on
18 and directly on 17, a separate `zinder-query` tree-state cache regression on
18, and the standby replay suite on 18 and 17.

To run the three standby replay tests manually, include `-p zinder-postgres`
and set `ZINDER_TEST_POSTGRES_STANDBY_DATABASE_URL` to a streaming physical
standby of the primary (unset skips silently; empty fails) with
`max_standby_streaming_delay` between 200 ms and 10 s (1 s recommended) and
permission to pause and resume WAL replay.
`scripts/run-postgres-standby-replay.sh CONTAINER PORT` manages a temporary
`pg_basebackup` standby inside `/tmp/zinder-standby` of an official `postgres`
container and cleans it up on exit:

```bash
docker run --detach --name zinder-standby-pg18 \
  --env POSTGRES_DB=zinder_bench --env POSTGRES_USER=zinder_bench \
  --env POSTGRES_PASSWORD=zinder_bench_local_only \
  --publish 127.0.0.1:55432:5432 --publish 127.0.0.1:55433:5433 \
  postgres:18.7-bookworm@sha256:e742a2668255221388004f3a42b6150a2103f5054ab3a4a93ae9e4f01e551c35
ZINDER_TEST_POSTGRES_DATABASE_URL='postgresql://zinder_bench:zinder_bench_local_only@127.0.0.1:55432/zinder_bench' \
ZINDER_TEST_POSTGRES_STANDBY_DATABASE_URL='postgresql://zinder_bench:zinder_bench_local_only@127.0.0.1:55433/zinder_bench' \
  scripts/run-postgres-standby-replay.sh zinder-standby-pg18 5433 --package zinder-postgres
docker rm --force zinder-standby-pg18
```

The script prints the case records from the standby's server log before it
removes the standby, and the log's last 50 lines when the run fails.

The `ci-postgres` profile runs each standby test with no other test in
progress. Other tests drop their schemas on the same primary, and the standby
cancels sessions that block replay of that cleanup for longer than
`max_standby_streaming_delay`.

The default PostgreSQL tier checks that header text the client cannot
decode fails schema inspection. To check that header text the server refuses
to send (SQLSTATE `22021`) fails it too, point
`ZINDER_TEST_POSTGRES_DATABASE_URL` at a database created with
`TEMPLATE template0 ENCODING 'SQL_ASCII' LOCALE 'C'`, the only encoding that
stores text that is not UTF-8, as CI does. On any other database the test
returns without checking anything:

```bash
ZINDER_TEST_POSTGRES_DATABASE_URL='postgresql://zinder_bench:zinder_bench_local_only@127.0.0.1:55434/zinder_bench' \
  cargo nextest run -p zinder-postgres --profile=ci-postgres --run-ignored=all \
    -E 'test(header_text_the_server_refuses_to_send_is_a_read_error_beside_a_readable_foreign_field)'
```

### Heavy probes

Coverage and mutation testing are slow. Scheduled CI runs them weekly. Edit
[scripts/test-mutations.sh](../../scripts/test-mutations.sh) to cover a new
contract. `cargo mutants` runs only the tests of the package owning each
mutated file, so put assertions that kill a mutant in that crate. Use `--list`
to inspect selected mutations and `--shard 0/8` to run one CI shard locally;
see `.github/workflows/ci-pr.yml` and `scripts/test-mutations.sh` for timeout,
`--cap-lints true`, and shard settings (do not pass `--timeout`, which also
caps the unmutated baseline).

```bash
cargo llvm-cov --workspace --all-features --no-report
scripts/test-mutations.sh --list
scripts/test-mutations.sh
```

## Run one test or one tier

Filter with a nextest expression. Integration tests live in each crate's
`tests/{integration,live,perf}/` modules, and the per-crate test binary is
`tests/acceptance.rs`, so those test paths start with the tier name.

```bash
# One test in one crate.
cargo nextest run -p zinder-query -E 'test(parallel_compact_block_range_readers_all_drain_to_completion)'

# One module of a tier.
cargo nextest run -E 'test(/^integration::cli::/)'

# One live test, with its logs.
RUST_LOG=debug,zinder=trace \
  cargo nextest run --profile=ci-live --run-ignored=all --no-capture \
    -E 'test(read_endpoint_latency_baseline)'
```

The `ci` profile retries a failed test once and `ci-live` retries twice.
Nextest has no rerun-failures flag, so copy the failed name into `-E`.
`cargo test --workspace --all-features` works as a fallback runner, but it is
not the gate.

### Check wallet regressions locally

For changes to checkpoint construction, restart, verification, or forwarded
wallet reads, run the focused Rust fixtures without a node or external database.

```bash
cargo nextest run --profile=wallet-regressions -p zinder-ingest -p zinder-store -p zinder-lightwalletd
```

The profile selects existing unit and integration tests and runs them without
retries. Keep new regression cases beside the behavior they exercise. Use
`cargo nextest list` with the same arguments to check that the profile selects
them. The [default validation gate](#default-validation-gate) runs the full
suite. For an actual node handshake, use [Regtest](#regtest-through-nu7).

### Check slow lightwalletd range readers

Run the workspace h2 client with identity, gzip, zstd, and both
DATA frame budgets over a 10,000-block loopback fixture:

```bash
cargo nextest run --profile=ci-perf -p zinder-lightwalletd \
  -E 'test(sparse_range_completes_for_slow_h2_clients)' --success-output=final
```

## Writing tests that CI can run

Tests can run from a `cargo nextest archive` on a machine that did not build
them, so they must not depend on build-machine paths:

- Start a service binary with `zinder_testkit::bin_exe!("zinder")`, not
  `env!("CARGO_BIN_EXE_<name>")`. The macro prefers the path nextest sets at
  run time.
- Resolve the source tree from the run-time `CARGO_MANIFEST_DIR`. A scan must
  fail when the tree is missing or nearly empty, never pass as clean.
- Put a fixture that tests in more than one crate share in `zinder-testkit`.
  Captured blocks live in `crates/zinder-testkit/fixtures/`, and tests read
  them through the constants in `zinder_testkit::block_fixtures`. When a
  fixture drives a service's production code, gate it behind a testkit
  feature, such as `construction-fixture` or `nu8-serving-store`, and enable
  that feature on the consumer's `zinder-testkit` dev-dependency. A plain data
  fixture that `zinder-core` also reads lives outside every crate, in
  `test-vectors/`, because a `zinder-testkit` dev-dependency would make
  `zinder-core`'s own tests build the testkit's storage and node stack.
  `zinder-core` includes it by path, and other crates read it through the
  `zinder-testkit` constant, such as `PQ_UA_LOOKUP_VECTORS`.
- Never include or read another crate's file by path, whether through
  `#[path]`, `include_str!`, or a path joined to `CARGO_MANIFEST_DIR`.
  `scripts/check-crate-file-boundary.py` enforces this in the `lint` job from
  compiler dep-info (workspace files outside every crate, such as `docs/` and
  `deploy/`, stay readable). Review runtime file reads by hand.

Process-crash tests kill a real writer at a named point inside a commit, then
reopen the store and assert it holds exactly one complete batch. To cover a
new write path:

1. Add `crash_point("<store>.<write_path>.before_atomic_write")` and
   `...after_atomic_write` calls around its single atomic write. In the owning
   crate, `crash_point` resolves to `zinder_testkit::process_crash` only under
   `#[cfg(test)]` and to an empty function otherwise.
2. Add a child test that calls `crash_child()`, drives the write, and returns
   an error if it gets past the armed point.
3. Add a parent test, marked `#[cfg(unix)]` and named
   `<behavior>_across_process_abort`, that calls `run_crash_child` and checks
   the reopened store. The nextest override for that suffix allows 60 seconds.

`rg 'crash_point\("'` lists every existing crash point. These tests prove
atomic recovery to a complete batch. They do not prove durability across power
loss, because an aborted process leaves the page cache intact. That
durability rests on the synced (`set_sync(true)`) write points, and no CI tier
exercises it.

## Continuous integration

Open a draft while you are iterating. The `changes` job checks action pins,
pending changelog fragments, and runbook shell syntax. Drafts get formatting
feedback on Rust changes and a separate `draft checks` result. Add the release
note or waiver before marking the PR ready.

Marking a PR ready starts `ci-pr` on the same revision. Batch review fixes
before pushing because every push to a ready PR checks the complete proposed
merge. A later Markdown edit cannot erase the earlier code changes. If you
need several rounds of edits, return the PR to draft and mark it ready again
when the changes are complete.

If the release note check fails because you missed the waiver, check
`- [x] No release note required` in the PR description (no push is needed).
[ci-pr-edits.yml](../../.github/workflows/ci-pr-edits.yml) reuses a passing
`ci gate` result for the same head, base, and merge commit when restoring the
waiver, and otherwise starts fresh checks.

| Workflow | Runs on | What it checks |
| --- | --- | --- |
| `ci-pr` | Every pull request, pushes to `main`, and weekly | The selected Rust jobs below, dependency policy, and vendored protocol checks. On a ready PR, a missing release note or waiver stops the run before compilation. Coverage and mutation run weekly and by default on manual runs. Set `extended=false` for core CI alone. |
| [`docs-site`](../../.github/workflows/docs-site.yml) | Every pull request, site changes on `main`, and manual runs | Builds the site, checks navigation and local links, and tests which files can be published. Only enrolled builds on `main` can request publication. |
| `protocol-contracts` | Pull requests that touch the protocol (including label changes), every push to `main`, and manual runs | On protocol pull requests and manual runs: checked-in generated code, standalone API archive verification, capability coverage, and the protobuf compatibility checks that [Protobuf breaking changes](#protobuf-breaking-changes) describes. On every push to `main`: only the fast `proto-break-audit` job. |
| `live-tests` | Ready node-facing PRs, pushes to `main` changing `CHANGELOG.md`, nightly Regtest, weekly Testnet, and manual runs | Tests Zebra and Zakura on Regtest, including native systemd on Zebra, and runs the [NU8 Regtest verification](#nu8-regtest-verification) on Zebra |
| `parity-compat` | The same PRs and changelog pushes, nightly, and manual runs | Builds Zinder and the benchmark tool, the nextest client archive, and the pinned CBB client in parallel. Four Regtest scenarios share the outputs, including the [differential parity suite](#differential-parity-suite) on the NU8 chain fixture. |
| `darkside-macos` | Changes to the Darkside CLI, gRPC-Web fixtures, protocol crate, lockfile, or build tools, and manual runs | Exercises the CLI with native gRPC and gRPC-Web on Apple Silicon |
| `binary-archives` | Selected ready PRs, nightly, manual runs, and build inputs on `main` | Checks four archives and the two native Linux images. On Apple Silicon, Clippy checks all targets in `zinder-store` and `zinder-bench`. The nightly run skips a commit already covered by a successful nightly run. Main pushes only warm missing caches. |
| `build-images` | Docker and deployment inputs on ready PRs, build-base inputs on `main`, and manual runs | Exercises direct Dockerfile builds on PRs and manual runs. Main pushes only refresh the base layer. |
| `edge-images` | Manual dispatch from a branch (`main` or feature branch) | Builds, smoke tests, and pushes `edge` / `edge-<commit>` from `main`, or isolated `exp-branch-<slug>-<ref-hash>` / `exp-sha-<ref-hash>-<commit>` images (and optional `zinder-bench`) from another branch, as [Releasing](releasing.md#validate-main-with-an-edge-image) describes |

The [scope rules](../../scripts/ci-pr-scope.py) select jobs from the merge
diff; `ci gate` requires success for every selected job and rejects unexpected
skips, failures, or cancellations. `docs-site` and `protocol-contracts` can
also run on drafts. Docs-only edits skip workspace builds unless a check reads
the changed file; release-prep PRs check archives, core Rust, and SDK packages;
and runtime-profile or personal Compose edits run native Linux image checks
without the full workspace suite.

The `ci-pr` jobs run in parallel where their inputs allow:

| Job | What it runs |
| --- | --- |
| `changes` | Checks the PR declaration when ready, validates pending notes and workflow pins, lints runbooks, and selects jobs. Unreadable diffs trigger broad coverage. |
| `dependency hygiene` | Tests policy, release, and deployment scripts, checks upstream alignment, and runs `cargo deny` and `cargo machete` |
| `fmt` | `cargo fmt` and `git diff --check` |
| `lint` | `cargo check`, the crate file boundary check, the hermetic `zinder-proto` build, `cargo clippy`, and `cargo doc` |
| `test build` | Builds the workspace tests once, uploads them as a `cargo nextest archive` with the wallet reader fixture, and checks the canonical storage defaults of the built runtimes |
| `test (shard N/4)` | The `ci` profile from the archive, split into four `hash` partitions |
| `test tiers` | From the same archive: the nextest selector and read conformance lane checks, the paired wallet reader measurement, the ext4 protected-history tests, the `ci-postgres` profile with the standby replay tests on PostgreSQL 18 and 17 standbys, and the `ci-parity` and `ci-perf` profiles |
| Pasta and LtHash16 parity | Assembly and portable backends on x86-64 and AArch64, including the Pasta runtime guard. Ready PRs run them for changes to their inputs. |
| `public SDK packages` | The public Rust API check against the base, the registry packages, and an extracted consumer build |

All workflows follow these rules (see `.github/workflows/*.yml` and
`.github/actions/` for cache keys and BuildKit mechanics):

- A new push cancels superseded PR runs; every job sets `timeout-minutes`.
- CI tools install from checksum-pinned release assets via
  `scripts/install-ci-tool.sh <name>` and
  [`.github/ci-tools.lock`](../../.github/ci-tools.lock) (x86_64 only).
- External actions are SHA-pinned and checked by
  `scripts/test-workflow-action-pins.sh`.
- Archived-test jobs install only `cargo-nextest` and run without rustup;
  tests must follow [Writing tests that CI can run](#writing-tests-that-ci-can-run).
- Rust and BuildKit third-party Cargo caches are written from `main` only;
  live and parity Cargo commands pass `--locked`.

### Protobuf breaking changes

The `proto breaking` job compares a pull request's protobuf contract twice:

1. Against the commit the pull request merges into. This comparison lists
   every break the pull request introduces.
2. Against the latest published contract and the latest stable contract. The
   job runs the same comparison for the commit the pull request merges into,
   and fails only on findings that commit does not already have.

A break counts as accepted once it is on the base branch. The repository keeps
no list of accepted breaks. Later pull requests find the break on their base,
so the published comparison lists it as already present and passes. The break
stops being listed once a published release contains it.

A maintainer approves an intended break by adding the `allow-proto-breaking`
label to the introducing pull request (adding or removing the label re-triggers
`protocol-contracts`; a plain workflow rerun does not). The label accepts every
break listed by the base comparison and skips the published comparison. Any
change to `crates/zinder-proto/buf.release.yaml` also requires
`allow-proto-breaking`, even when it breaks nothing, because each comparison
applies rules from both the PR and its base.

On every push to `main`, `proto-break-audit` runs
`scripts/check-proto-break-approvals.sh` on each first-parent commit (unless
skipped by `[skip ci]`) and fails if a break or `buf.release.yaml` edit lacks a
merged PR carrying `allow-proto-breaking`. If an unlabeled break lands on
`main`, revert it, or label its PR `allow-proto-breaking` and re-run
`proto-break-audit`. See `scripts/check-proto-break-approvals.sh` and
`.github/workflows/protocol-contracts.yml` for matching and audit edge cases.

## Live tests

### How live tests are gated and configured

A live test runs only when `ZINDER_TEST_LIVE=1` is set. It reads the network
from `ZINDER_NETWORK` (`zcash-regtest`, `zcash-testnet`, or `zcash-mainnet`)
and the node endpoint from the same `ZINDER_NODE__*` variables the production
binaries use (see
[Configuration](../reference/configuration.md#environment-variables)).
`ZINDER_TEST_*` variables never reach production configuration.

Each test declares the networks it supports:

- `require_live()` accepts Regtest and Testnet.
- `require_live_for(&[...])` accepts only the listed networks.
  `require_live_mainnet()` accepts only Mainnet.

A test that does not support the selected network returns early, and nextest
reports it as passed. Some tests also return early unless their own endpoints
are set:

| Variable | Enables |
| --- | --- |
| `ZINDER_NODE__INDEXER_GRPC_ADDR` | The indexer mempool tests, including the node restart test. Add `ZINDER_NODE__INDEXER_TLS__CA_CERT_PATH`, `ZINDER_NODE__INDEXER_TLS__CLIENT_CERT_PATH`, and `ZINDER_NODE__INDEXER_TLS__CLIENT_KEY_PATH` for a mutual-TLS indexer, and `ZINDER_NODE__INDEXER_TLS__SERVER_NAME` when the certificate does not name the URL host. |
| `ZINDER_TEST_INDEXER_CONTAINER_NAME` | The container the restart test restarts. It defaults to `z3_regtest_sidecar_zebra` and needs a Docker health check. |
| `ZINDER_TEST_QUERY_GRPC_ADDR` | The standalone native `ChainIndex` and `WalletIndex` smoke test against a running `zinder-query`. `live::nu7_activation` also broadcasts through it when set. |
| `ZINDER_TEST_NU7_BURST` | Set to `1` to run the lightwalletd NU7 broadcast burst on a fresh Regtest chain. |
| `ZINDER_TEST_NU7_BURST_REPORT` | Set to `1` to log the NU7 broadcast measurements when running against Zebra. |
| `ZINDER_TEST_PARITY_ZINDER_ADDR`, `ZINDER_TEST_PARITY_LIGHTWALLETD_ADDR` | The `live::parity_against_lightwalletd` tests |
| `ZINDER_TEST_CANONICAL_BLOCK_COUNT` | The block count of the Testnet or Mainnet checkpoint tracer (default 1,000) |

When you record evidence, count only the tests that exercised the node.

Tests that mutate the node, or share its indexer port, join the
`node-mutating` test group, which runs one test at a time. The group does not
stop other tests from running beside its members. Run the node restart test,
`streaming_source_recovers_after_zebra_indexer_restart`, in its own invocation
after the rest of the suite.

Name live test functions after the behavior they check. Do not put `live`,
`regtest`, `testnet`, `mainnet`, or `z3` in the name.

A scratch store from an older schema version fails admission when it is
reopened. Delete scratch stores under `.tmp/` between runs on different
commits.

### Regtest through NU7

CI runs every Regtest job twice: once against Zebra with
[`deploy/zebra/regtest.toml`](../../deploy/zebra/regtest.toml), and once
against Zakura 1.10.2 with
[`deploy/zakura/regtest.toml`](../../deploy/zakura/regtest.toml). A Regtest
node started without such a file stays on Canopy and never produces
version-5 or version-6 transactions. Both files activate the upgrades on the
same schedule:

| Upgrade | Activation height |
| --- | --- |
| Overwinter, Sapling, Blossom, Heartwood, Canopy | 1 |
| NU5 | 2 |
| NU6 | 3 |
| NU6.1 | 4 |
| NU6.2 | 5 |
| NU6.3 | 6 |
| NU7 | 140 |
| NU8 | 100000 (pending) |

No suite mines to the NU8 height, so every block in these runs is below NU8.
The entry is there because Zinder serves post-quantum address reads only when
the node's schedule names NU8, while lightwalletd forwards them to the node
under any schedule. Without it, the
[differential suite](#differential-parity-suite) fails.

Environment variables cannot set these keys, because config-rs lowercases
them and `NU6.1` contains its path separator. Mount the file.

**1. Start Zebra.** `scripts/mine-live-regtest.sh` pays the first 10 blocks to
the default Regtest unified address, checks that the Sapling, Orchard, and
Ironwood trees all hold notes at height 10, and mines the rest to the
configured transparent miner:

```bash
docker run -d --name zebra-regtest \
  -p 127.0.0.1:39232:39232 -p 127.0.0.1:39155:8155 \
  --health-cmd "curl -s -o /dev/null http://127.0.0.1:39232" \
  --health-interval 5s --health-timeout 5s --health-retries 12 \
  -v "$PWD/deploy/zebra/regtest.toml:/etc/zebrad/zebrad.toml:ro" \
  -e CONFIG_FILE_PATH=/etc/zebrad/zebrad.toml \
  -e ZEBRA_RPC__LISTEN_ADDR=0.0.0.0:39232 \
  -e ZEBRA_RPC__INDEXER_LISTEN_ADDR=0.0.0.0:8155 \
  -e ZEBRA_RPC__ENABLE_COOKIE_AUTH=false \
  -e ZEBRA_MINING__MINER_ADDRESS=tmDpFafuBHKGUYmuwLsrxWJrwcnSyzEEtYx \
  docker.io/zfnd/zebra:8.0.1@sha256:1b8419d93d1457eb21696d58d615ac1113ecab26c10208ce1768530408b609ad
scripts/mine-live-regtest.sh http://127.0.0.1:39232 120
```

**Or start Zakura.** Zakura differs from Zebra in three ways:

- It has no `generatetoaddress`, so every block pays the configured miner.
  The node starts twice on the same state: first with the unified address in
  the TOML for 10 blocks, then with the transparent test key.
- Its coinbase cannot pay Sapling or Orchard, so only the Ironwood tree holds
  notes on this schedule.
- It refuses a plaintext indexer listener on a non-loopback address. The TOML
  binds every listener to loopback, the container runs on the host network,
  and CI serves its indexer over mutual TLS.

`scripts/generate-live-indexer-tls.sh` writes throwaway TLS material that only
your user can read, so the node runs as your user. The certificates expire
after two days. Zakura backs up its non-finalized state at most every 5
seconds and does not flush it at shutdown, so wait before stopping it:

```bash
mkdir -p .tmp/zakura-regtest-state
scripts/generate-live-indexer-tls.sh .tmp/indexer-tls
start_zakura() {
  docker run -d --name zakura-regtest --network host \
    --user "$(id -u):$(id -g)" --entrypoint /usr/local/bin/zakurad \
    --health-cmd "curl -sf http://127.0.0.1:38080/healthy" \
    --health-interval 5s --health-timeout 5s --health-retries 12 \
    -v "$PWD/deploy/zakura/regtest.toml:/etc/zakura/zakurad.toml:ro" \
    -v "$PWD/.tmp/zakura-regtest-state:/var/lib/zakura/state" \
    -v "$PWD/.tmp/indexer-tls:/etc/zakura/indexer-tls:ro" \
    -e ZAKURA_RPC__INDEXER_TLS__CERT_FILE=/etc/zakura/indexer-tls/server.pem \
    -e ZAKURA_RPC__INDEXER_TLS__KEY_FILE=/etc/zakura/indexer-tls/server-key.pem \
    -e ZAKURA_RPC__INDEXER_TLS__CLIENT_CA_FILE=/etc/zakura/indexer-tls/ca.pem \
    "$@" \
    docker.io/zakuracore/zakura:1.10.2@sha256:e5e128082b2eaadd486fdd76651e3ed18f2b4cafa9a4a5efa7c938eab698215f \
    --config /etc/zakura/zakurad.toml start
}
start_zakura
scripts/mine-live-regtest.sh http://127.0.0.1:39232 10
sleep 6
docker stop zakura-regtest && docker rm zakura-regtest
start_zakura -e ZAKURA_MINING__MINER_ADDRESS=tmDpFafuBHKGUYmuwLsrxWJrwcnSyzEEtYx
until curl -sf -o /dev/null http://127.0.0.1:38080/healthy; do sleep 1; done
scripts/mine-live-regtest.sh http://127.0.0.1:39232 120
```

The restart must keep height 10. The Zakura TOML listens on JSON-RPC `39232`,
indexer `39230`, health `38080`, P2P `38233`, and QUIC `38234`. To run beside
another node, override `ZAKURA_RPC__LISTEN_ADDR`,
`ZAKURA_RPC__INDEXER_LISTEN_ADDR`, `ZAKURA_HEALTH__LISTEN_ADDR`,
`ZAKURA_NETWORK__LISTEN_ADDR`, and `ZAKURA_NETWORK__ZAKURA__LISTEN_ADDR` on
`127.0.0.1`, and point the health check at the new port.

**2. Check the node.** Each probe must succeed before you run tests:

```bash
curl -s -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"getblockcount","params":[]}' \
  http://127.0.0.1:39232 | jq '.result'
# Expect: 120

# Zebra's plaintext indexer. Expect: zebra.indexer.rpc.Indexer
grpcurl -plaintext 127.0.0.1:39155 list

# Zakura's mutual-TLS indexer. It serves no reflection, so check the handshake.
# Expect: ALPN protocol: h2, Verify return code: 0 (ok)
openssl s_client -connect 127.0.0.1:39230 -alpn h2 \
  -CAfile .tmp/indexer-tls/ca.pem -verify_return_error \
  -cert .tmp/indexer-tls/client.pem -key .tmp/indexer-tls/client-key.pem \
  </dev/null 2>&1 | grep -E 'ALPN protocol|Verify return code'
```

**3. Run the NU7 activation test first.** It needs a tip below NU7, which the
rest of the suite mines past:

```bash
export ZINDER_TEST_LIVE=1 \
  ZINDER_NETWORK=zcash-regtest \
  ZINDER_NODE__JSON_RPC_ADDR=http://127.0.0.1:39232 \
  ZINDER_NODE__AUTH__METHOD=basic \
  ZINDER_NODE__AUTH__USERNAME=zebra \
  ZINDER_NODE__AUTH__PASSWORD=zebra
cargo nextest run --workspace --profile=ci-live --run-ignored=all \
  -E 'test(/^live::nu7_activation::/)'
```

The test exercises spends across NU7 (including ZIP 2003 rejection of v4
spends), checks canonical/wallet state and
[`GetStandardFee`](../reference/lightwalletd-compatibility.md#getstandardfee)
directly against the node (not through gRPC adapters), and logs
`nu7_activation_already_reached` without checking anything if the tip is past
NU7.

#### Wallet handshake gate at NU7

Run this gate immediately after the activation test on Zebra 8.0.1 or
Zakura 1.10.2, with the same environment:

```bash
cargo nextest run -p zinder-lightwalletd --profile=ci-live --run-ignored=all \
  -E 'test(/^live::wallet_handshake::/)'
```

The gate serves the node's chain at heights 139, 140, and 141 through wallet
and light-wallet serving. It replays the ZODL Android, ZODL iOS, pepper-sync
(zingolib and Edge), and librustzcash checks against the gRPC replies. At
height 141 it also reads the three-block compact range with no pool filter
and checks that the stream completes successfully. If you run the gate
without the activation test, it mines any missing blocks through height 141.
The nodes mine these blocks with timestamps near genesis, so the gate
evaluates the server's lag estimate two minutes after each sampled block.

**4. Run the rest of the suite**, then the restart test alone. Both nodes run
with cookie authentication off and ignore the `zebra:zebra` pair. nextest runs
each test binary from its crate directory, so TLS paths must be absolute.

```bash
# Zebra:
export ZINDER_NODE__INDEXER_GRPC_ADDR=http://127.0.0.1:39155
export ZINDER_TEST_INDEXER_CONTAINER_NAME=zebra-regtest

# Zakura (use instead of the two Zebra lines):
# export ZINDER_NODE__INDEXER_GRPC_ADDR=https://127.0.0.1:39230
# export ZINDER_NODE__INDEXER_TLS__CA_CERT_PATH="$PWD/.tmp/indexer-tls/ca.pem"
# export ZINDER_NODE__INDEXER_TLS__CLIENT_CERT_PATH="$PWD/.tmp/indexer-tls/client.pem"
# export ZINDER_NODE__INDEXER_TLS__CLIENT_KEY_PATH="$PWD/.tmp/indexer-tls/client-key.pem"
# export ZINDER_TEST_INDEXER_CONTAINER_NAME=zakura-regtest

cargo nextest run --workspace --profile=ci-live --run-ignored=all \
  -E 'test(/^live::/) and not test(/^live::nu7_(activation|burst)::/) and not test(/^live::wallet_handshake::/) and not test(mainnet) and not test(canonical_blocks_load_requested_range_from_fixed_checkpoint) and not test(streaming_source_recovers_after_zebra_indexer_restart)'
sleep 6
cargo nextest run --workspace --profile=ci-live --run-ignored=all \
  -E 'test(streaming_source_recovers_after_zebra_indexer_restart)'
```

Every Regtest test should pass; the `sleep` lets the node back up its chain
before the restart. Outside this Regtest run: Zakura Sapling/Orchard spends
(see [Capturing node fixtures](capturing-node-fixtures.md)), completed subtree
roots, system-root/rotated indexer TLS, Testnet/Mainnet NU7, production
capacity, reorgs deeper than the window, and Zinder restarts. Failover tests
use simulated sources (`node_failover.rs`, `broadcast_failover.rs`) or a local
proxy (`live::broadcast_fallback`). The handshake gate tests heights 139–141
(past Ironwood); real clients cross NU7 under [Certify a consumer](#certify-a-consumer).

#### NU7 broadcast burst

Start a separate disposable Regtest node with the same activation schedule and
transparent miner address. Mine to height 120 with `scripts/mine-live-regtest.sh`.
Use the live environment from step 3 with the separate node's JSON-RPC address.

```bash
ZINDER_TEST_NU7_BURST=1 cargo nextest run -p zinder-lightwalletd \
  --profile=ci-live --run-ignored=all --no-capture -E 'test(/^live::nu7_burst::/)'
```

This scenario drives both gRPC serving modes across NU7 activation with
transparent-spend waves and fallback checks (see `live::nu7_burst`). On Zebra,
set `ZINDER_TEST_NU7_BURST_REPORT=1` to log per-wave latency, refusal, and
slot-wait measurements.

### NU8 Regtest verification

Both certified nodes support NU8. The suites above keep the through-NU7
schedule, so these checks start the certified Zebra image on a schedule that
activates NU8. They do not run against Zakura.
[The verifier](../../scripts/verify-nu8-regtest.sh) checks served RPCs and
routes. The live `zinder-ingest` tests compare the directly stored canonical
facts and inspect the affected block range on each reorg branch. One reorg
removes a post-quantum spend, and another replaces the NU8 activation block
and the block below it. The live tests skip nodes that do not schedule NU8. The PR gate runs the
node-independent `integration::nu8_comparison` regression tests.

The `live regtest (zebra, NU8 verifier)` job in `live-tests` runs steps 1 to
4 on node-facing PRs, nightly, changelog pushes, and manual runs, uploading
`.tmp/verify-nu8-regtest` as an artifact on failure.

**1. Start the node.** [`deploy/zebra/regtest-nu8.toml`](../../deploy/zebra/regtest-nu8.toml)
schedules every upgrade at the height of the NU8 chain fixture,
`crates/zinder-testkit/fixtures/zakura-nu8-regtest-chain.json`. Start
the node with empty state, cookie auth off, and a miner address:

```bash
docker run -d --name zebra-nu8-regtest \
  -p 127.0.0.1:48232:48232 -p 127.0.0.1:48230:8155 \
  -v "$PWD/deploy/zebra/regtest-nu8.toml:/etc/zebrad/zebrad.toml:ro" \
  -e CONFIG_FILE_PATH=/etc/zebrad/zebrad.toml \
  -e ZEBRA_RPC__LISTEN_ADDR=0.0.0.0:48232 \
  -e ZEBRA_RPC__INDEXER_LISTEN_ADDR=0.0.0.0:8155 \
  -e ZEBRA_RPC__ENABLE_COOKIE_AUTH=false \
  -e ZEBRA_MINING__MINER_ADDRESS=tmDpFafuBHKGUYmuwLsrxWJrwcnSyzEEtYx \
  docker.io/zfnd/zebra:8.0.1@sha256:1b8419d93d1457eb21696d58d615ac1113ecab26c10208ce1768530408b609ad
```

**2. Load the fixture chain.** [The loader](../../scripts/load-nu8-regtest-chain.sh)
refuses a node whose schedule or consensus branch IDs differ from the
fixture's. It submits the fixture's blocks below NU8. From NU8 onward, the
fixture's block headers commit to an older version 7 authorizing digest, so
the node refuses those blocks. The loader sends each block's transactions to
the node instead and mines one block with `generate`. Every transaction keeps
its original height, and the coinbase transactions from NU8 onward are the
node's own:

```bash
scripts/load-nu8-regtest-chain.sh http://127.0.0.1:48232
```

**3. Run the script.** Requires `curl`, `jq`, `xxd`, `python3`, `grpcurl`
(`scripts/install-ci-tool.sh grpcurl`), and Docker (set `VERIFY_NU8_POSTGRES=0`
to skip the disposable `postgres:17.6-alpine` comparison). The script prints
outcomes E1 to E16 (`pass`, `fail`, or `not run`), logs mismatches to
`.tmp/verify-nu8-regtest/mismatches.log`, and keeps snapshots under
`checkpoints/`; see `scripts/verify-nu8-regtest.sh --help` for flags.

```bash
cargo build -p zinder
ZINDER_NODE__JSON_RPC_ADDR=http://127.0.0.1:48232 \
  ZINDER_NODE__INDEXER_GRPC_ADDR=http://127.0.0.1:48230 \
  scripts/verify-nu8-regtest.sh
```

**4. Check the canonical store.** Run the live tests against the loaded
chain or the chain the script leaves behind.

```bash
ZINDER_TEST_LIVE=1 \
  ZINDER_NETWORK=zcash-regtest \
  ZINDER_NODE__JSON_RPC_ADDR=http://127.0.0.1:48232 \
  ZINDER_NODE__INDEXER_GRPC_ADDR=http://127.0.0.1:48230 \
  cargo nextest run -p zinder-ingest --profile=ci-live --run-ignored=all \
    -E 'test(/^live::nu8_chain::/)'
```

**5. Reload before running the script again.** The script invalidates,
replaces, and mines blocks, and its reorg checks expect a chain without side
branches. Remove the container with `docker rm -f zebra-nu8-regtest`, which
deletes its state, and repeat steps 1 and 2.

### Mempool send-to-visibility measurement

Use a disposable Regtest node on the [NU7 schedule](#regtest-through-nu7).
Mine to height 320 with the transparent broadcast test key as the miner after
the shielded prefix. The probe spends 100 mature coinbase outputs per run.
Run it with one light-wallet deployment at a time. Set the ingest and test
environments' `ZINDER_NODE__INDEXER_GRPC_ADDR` for a streaming run. Unset it
and the associated indexer TLS settings in both environments for a JSON-RPC
polling run. Set `ZINDER_TEST_MEMPOOL_TIMING_ADDR` to the deployment's
lightwalletd endpoint and use the corresponding Regtest node settings above.

```bash
cargo nextest run -p zinder-lightwalletd --profile=ci-live \
  --run-ignored=all --no-capture \
  -E 'test(accepted_send_transaction_visibility_timings)'
```

Keep the tip fixed during the probe. Mine a block to clear the mempool between
runs. Each sample logs the time from a successful `SendTransaction` response
to the matching bytes on an already-open stream and to the first successful
`GetTransaction` reply. Sort each set of durations to compute nearest-rank
percentiles. See [wallet mempool timing](../reference/lightwalletd-compatibility.md#wallet-mempool-timing).

### Light-wallet serving

Use the pinned Regtest node and mined chain from
[Regtest through NU7](#regtest-through-nu7). See
[Light-wallet profile](../reference/configuration.md#light-wallet-profile) and
[Lightwalletd compatibility](../reference/lightwalletd-compatibility.md#method-behavior)
for forwarded-read, slot, and
[served-tip check](../reference/lightwalletd-compatibility.md#served-tip-checks)
contracts.

Build the unified `zinder` binary with Cargo.

```bash
cargo build --locked -p zinder
```

In a shell with the Regtest node authentication from the preceding section,
start ingest with a fresh store. The example uses the default ingest-control
listener on port 9100.

```bash
unset ZINDER_NETWORK
export ZINDER_NODE__JSON_RPC_ADDR=http://127.0.0.1:39232
export ZINDER_DEPLOYMENT__PRESET=light-wallet
mkdir -p .tmp
target/debug/zinder run ingest --network zcash-regtest \
  --storage-path .tmp/light-wallet-canonical >.tmp/light-wallet-ingest.log 2>&1 &
```

Once ingest reaches the mined tip and its `/readyz` on port 9105 returns 200,
start compatibility from the same shell:

```bash
target/debug/zinder run lightwalletd --network zcash-regtest \
  --listen-addr 127.0.0.1:9089 \
  --canonical-primary-path .tmp/light-wallet-canonical \
  --canonical-secondary-root .tmp/light-wallet-secondary
```

To exercise local mined-transaction reads instead of node-fetched raw blobs,
repeat with fresh store paths, unset `ZINDER_DEPLOYMENT__PRESET`, set
`ZINDER_STORAGE__RAW_BLOB_POLICY=all` for both binaries, set
`ZINDER_INGEST__RUN_OVERRIDES__COVERAGE=wallet-serving` for ingest, and pass
`--serving light-wallet` to compatibility.

The parity workflow compares the light-wallet composition with wallet serving on
both pinned nodes, and holds the `GetStandardFee` answer of each mode to the
node's own reply and to the Revision 2 fee. To repeat it, use the workflow's disposable height-150 chain
and its wallet-serving process on port 9087. The harness calls
`getblockchaininfo` without credentials at the host's loopback endpoint and at
`127.0.0.1:39232` inside the node container. Both compatibility processes use
`ZINDER_LIGHTWALLETD__STALE_TIP_LIMIT_MS=0` because the fixture has historical
block timestamps and the outage removes the node witness for its tip.
With the Regtest node authentication exported and `ZINDER_DEPLOYMENT__PRESET` unset, run
the following in place of the two manual processes
above. The harness creates fresh stores for both policies. It submits one
signed spend and compares pending `GetTransaction`, `GetMempoolTx`, and
`GetMempoolStream` on the ordinary wallet endpoint and both light-wallet
instances. It stops the named node for the outage checks and restarts it on exit.
Use `zakura-regtest` for the Zakura lane. Set `NEXTEST_ARCHIVE_FILE` to an
archive of the compat acceptance tests to skip the local build. The parity
workflow sets `NEXTEST_EXTRACTED` so all checks reuse the same extraction.

```bash
ZINDER_NODE__JSON_RPC_ADDR=http://127.0.0.1:39232 \
  scripts/test-light-wallet-qualification.sh target/debug \
  zebra-regtest http://127.0.0.1:9087
```

### Testnet

Testnet uses the same command with a Zebra node configured for HTTP Basic
authentication. Set the password in your shell before running the tests.

```bash
: "${ZINDER_NODE__AUTH__PASSWORD:?set ZINDER_NODE__AUTH__PASSWORD}"
export ZINDER_NODE__AUTH__PASSWORD
ZINDER_TEST_LIVE=1 \
  ZINDER_NETWORK=zcash-testnet \
  ZINDER_NODE__JSON_RPC_ADDR=http://127.0.0.1:18232 \
  ZINDER_NODE__INDEXER_GRPC_ADDR=http://127.0.0.1:18155 \
  ZINDER_NODE__AUTH__METHOD=basic \
  ZINDER_NODE__AUTH__USERNAME=${ZINDER_NODE__AUTH__USERNAME:-zinder} \
  cargo nextest run --profile=ci-live --run-ignored=all
```

Tests that mine or reorg the chain are limited to Regtest and pass without
running. Set `ZINDER_TEST_QUERY_GRPC_ADDR` to also run the native
`ChainIndex` and `WalletIndex` smoke against a running `zinder-query`.

Two tests matter mostly on Testnet and Mainnet:

- `latest_completed_subtree_roots_derive_from_their_completing_blocks` derives
  each pool's latest completed subtree root from the completing block and
  compares it byte for byte with `z_getsubtreesbyindex`. Run it against both
  certified nodes when either node pin or the commitment-tree code changes. It
  fails on a node where no pool has completed a subtree.
- `canonical_blocks_load_requested_range_from_fixed_checkpoint` loads a fixed
  range (1,000 blocks by default) into a canonical store and verifies the
  written files. It leaves the store in its building state, so it does not
  prove readiness. The live profile allows five minutes. The weekly Testnet
  lane skips this tracer, and the manually dispatched Mainnet lane includes
  it. You can also run it locally on Testnet.

To run that tracer in Docker beside a Z3 Testnet node, without touching the
node's chain volume, export the node's Basic authentication password first.
The username defaults to `zinder`:

```bash
export ZINDER_NODE__AUTH__PASSWORD
export ZINDER_NODE__AUTH__USERNAME=${ZINDER_NODE__AUTH__USERNAME:-zinder}
docker build -f deploy/Dockerfile --target zinder-ingest-live-tests \
  -t zinder-ingest-live-tests:local .
docker compose -p zinder-canonical-live-test \
  -f deploy/bench/docker-compose.canonical-live-test.yml run --rm canonical-blocks
docker compose -p zinder-canonical-live-test \
  -f deploy/bench/docker-compose.canonical-live-test.yml down -v
```

### Mainnet

Mainnet tests run only against a synced node you operate. A test runs on
Mainnet only if it opts in with `require_live_mainnet()` or
`require_live_for(&[Network::ZcashMainnet, ...])`. Every other test passes
without running.

```bash
: "${ZINDER_NODE__AUTH__PASSWORD:?set ZINDER_NODE__AUTH__PASSWORD}"
export ZINDER_NODE__AUTH__PASSWORD
ZINDER_TEST_LIVE=1 \
  ZINDER_NETWORK=zcash-mainnet \
  ZINDER_NODE__JSON_RPC_ADDR=http://127.0.0.1:8232 \
  ZINDER_NODE__AUTH__METHOD=basic \
  ZINDER_NODE__AUTH__USERNAME=${ZINDER_NODE__AUTH__USERNAME:-zinder} \
  cargo nextest run --profile=ci-live --run-ignored=all
```

The Mainnet-only tests are
`fetch_chain_checkpoint_returns_advancing_tree_sizes_on_mainnet` and
`tip_id_advances_above_one_million`. No live test writes to Mainnet.

### Parity against a reference lightwalletd

These tests compare `zinder-lightwalletd` with the pinned
`electriccoinco/lightwalletd` v0.7.0, both reading the same Regtest node. CI
mines the [Regtest through NU7](#regtest-through-nu7) chain to height 150, so
the compared range crosses NU7. The tests compare only the fields that the
[lightwalletd compatibility reference](../reference/lightwalletd-compatibility.md)
names as comparable; build metadata, version strings, and the donation
address are expected to differ.

Start a fresh node as in step 1 of [Regtest through NU7](#regtest-through-nu7),
but mine to 150 instead of 120. Then start the reference. Leave
`--ping-very-insecure` off, because the `Ping` test expects both servers to
refuse `Ping`.

```bash
scripts/mine-live-regtest.sh http://127.0.0.1:39232 150
docker run -d --name lightwalletd-reference --network host \
  docker.io/electriccoinco/lightwalletd:v0.7.0@sha256:7b85f1503cccbe3f20715f13252b540fe7e411f359c590f84ee93e7047edbbfe \
  --grpc-bind-addr 0.0.0.0:9088 \
  --rpchost 127.0.0.1 --rpcport 39232 --rpcuser zebra --rpcpassword zebra \
  --no-tls-very-insecure --data-dir /tmp/lwd --log-file /dev/stdout
```

Next, start a fixed-height Zinder compatibility server on port 9087. Ingest
builds the canonical store, stops while `zinder-bench` builds the wallet store
from it, and restarts so the compatibility server can authenticate against a
live writer. Every process that opens the canonical store must state the same
raw-blob retention, here `all`. The binaries take the network from
`--network`, so unset the test-only `ZINDER_NETWORK` first:

```bash
cargo build --locked --release -p zinder -p zinder-bench
unset ZINDER_NETWORK
export ZINDER_NODE__JSON_RPC_ADDR=http://127.0.0.1:39232 \
  ZINDER_NODE__AUTH__METHOD=basic \
  ZINDER_NODE__AUTH__USERNAME=zebra \
  ZINDER_NODE__AUTH__PASSWORD=zebra
mkdir -p .tmp
start_ingest() {
  ZINDER_STORAGE__RAW_BLOB_POLICY=all ./target/release/zinder run ingest --network zcash-regtest \
    --storage-path .tmp/parity-store > .tmp/ingest.log 2>&1 &
  ingest_pid=$!
  until grep -qE ' visible_tip_height=150( |$)' .tmp/ingest.log; do sleep 2; done
}
start_ingest
kill "$ingest_pid"
wait "$ingest_pid" || true
./target/release/zinder-bench rocksdb-wallet-rebuild \
  --network zcash-regtest --json-rpc-addr http://127.0.0.1:39232 \
  --raw-blob-retention all \
  --canonical-store .tmp/parity-store \
  --wallet-store .tmp/parity-wallet-store > .tmp/wallet-rebuild.json
start_ingest
ZINDER_STORAGE__RAW_BLOB_POLICY=all ./target/release/zinder run lightwalletd --network zcash-regtest \
  --canonical-primary-path .tmp/parity-store \
  --canonical-secondary-root .tmp/parity-secondary-compat-canonical \
  --wallet-primary-path .tmp/parity-wallet-store \
  --wallet-secondary-root .tmp/parity-secondary-compat-wallet \
  --listen-addr 127.0.0.1:9087 \
  --node-json-rpc-addr http://127.0.0.1:39232 > .tmp/compat.log 2>&1 &
until curl -sf -o /dev/null http://127.0.0.1:9107/readyz; do sleep 1; done
```

Then run the parity tests:

```bash
ZINDER_TEST_LIVE=1 \
  ZINDER_NETWORK=zcash-regtest \
  ZINDER_TEST_PARITY_ZINDER_ADDR=http://127.0.0.1:9087 \
  ZINDER_TEST_PARITY_LIGHTWALLETD_ADDR=http://127.0.0.1:9088 \
  ZINDER_TEST_PARITY_TRANSPARENT_ADDRESS=tmDpFafuBHKGUYmuwLsrxWJrwcnSyzEEtYx \
  cargo nextest run -p zinder-lightwalletd --profile=ci-live --run-ignored=all \
    -E 'test(/^live::parity_against_lightwalletd::/) and not test(/mempool/) and not test(tree_state_matches_reference_before_sapling_activation)'
```

CI excludes the mempool parity tests, because this fixed-height setup has no
live mempool composition.

The `zebra-sapling-boundary` parity job activates Sapling at height 2. It loads
a checkpointed Overwinter block at height 1 and mines through height 4. On
the standard schedule, Sapling activates at height 1. The predecessor is
genesis, which requires a hash selector.
The boundary job queries height 1 by height and by hash and logs both servers'
answers for each selector. [Boundary fixture configuration](../../deploy/zebra/regtest-sapling-boundary.toml)

The [parity workflow](../../.github/workflows/parity-compat.yml) builds a
pinned version of [Compact Block Bench](https://github.com/dismad/cbb) and
runs one client per listener. Each client requests the last three blocks and
the tree state one block below the fixed tip. The smoke requires both calls
to succeed, every client to connect, and the range probe to succeed. CI dumps
the JSON reports on failure. Timing is recorded without a latency threshold.

### Differential parity suite

`live::lightwalletd_differential` compares every decoded field, message order,
stream termination, and status code between Zinder and the reference
lightwalletd (30 s per-call / 120 s per-test budget; `ci-live` gives 180 s with
no retries). Deliberate differences are registered in `KNOWN_DIVERGENCES` and
mapped to [lightwalletd compatibility](../reference/lightwalletd-compatibility.md);
a suite failure requires removing stale entries once they match. See the test
source for the exact request matrix across NU7, NU8, and
`test-vectors/pq_ua_lookup_vectors.json`.

With the servers from the steps above, run:

```bash
ZINDER_TEST_LIVE=1 \
  ZINDER_NETWORK=zcash-regtest \
  ZINDER_TEST_PARITY_ZINDER_ADDR=http://127.0.0.1:9087 \
  ZINDER_TEST_PARITY_LIGHTWALLETD_ADDR=http://127.0.0.1:9088 \
  ZINDER_TEST_PARITY_TRANSPARENT_ADDRESS=tmDpFafuBHKGUYmuwLsrxWJrwcnSyzEEtYx \
  cargo nextest run -p zinder-lightwalletd --profile=ci-live --run-ignored=all \
    --success-output final -E 'test(/^live::lightwalletd_differential::/)'
```

For the NU8 leg, start Zebra 8.0.1 with empty state as in step 1 of
[NU8 Regtest verification](#nu8-regtest-verification), but serve JSON-RPC on
port 39232 so the reference command above reaches it. Load the fixture with
the last block pending instead of mining, which stops at height 132 with that
block's transactions in the mempool. Start the reference as above, then start
Zinder at that tip with the release binaries and the `ZINDER_NODE__*`
settings exported above, and run the mempool test:

```bash
docker run -d --name zebra-nu8-regtest \
  -p 127.0.0.1:39232:39232 \
  -v "$PWD/deploy/zebra/regtest-nu8.toml:/etc/zebrad/zebrad.toml:ro" \
  -e CONFIG_FILE_PATH=/etc/zebrad/zebrad.toml \
  -e ZEBRA_RPC__LISTEN_ADDR=0.0.0.0:39232 \
  -e ZEBRA_RPC__ENABLE_COOKIE_AUTH=false \
  -e ZEBRA_MINING__MINER_ADDRESS=tmDpFafuBHKGUYmuwLsrxWJrwcnSyzEEtYx \
  docker.io/zfnd/zebra:8.0.1@sha256:1b8419d93d1457eb21696d58d615ac1113ecab26c10208ce1768530408b609ad
NU8_FIXTURE_PENDING_LAST_BLOCK=1 scripts/load-nu8-regtest-chain.sh http://127.0.0.1:39232
REGTEST_NODE_RPC_URL=http://127.0.0.1:39232 scripts/start-parity-zinder.sh
ZINDER_TEST_LIVE=1 \
  ZINDER_NETWORK=zcash-regtest \
  ZINDER_TEST_PARITY_ZINDER_ADDR=http://127.0.0.1:9087 \
  ZINDER_TEST_PARITY_LIGHTWALLETD_ADDR=http://127.0.0.1:9088 \
  ZINDER_TEST_PARITY_TRANSPARENT_ADDRESS=tmDpFafuBHKGUYmuwLsrxWJrwcnSyzEEtYx \
  cargo nextest run -p zinder-lightwalletd --profile=ci-live --run-ignored=all \
    --success-output final -E 'test(get_mempool_tx_matches_reference)'
```

Then stop Zinder, delete its stores, mine the pending block, and start Zinder
again at height 133:

```bash
kill $(grep -oE '[0-9]+' .tmp/parity.pids)
rm -rf .tmp/parity-store .tmp/parity-wallet-store \
  .tmp/parity-secondary-compat-canonical .tmp/parity-secondary-compat-wallet
curl -fsS -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"generate","params":[1]}' http://127.0.0.1:39232
REGTEST_NODE_RPC_URL=http://127.0.0.1:39232 scripts/start-parity-zinder.sh
```

When the reference logs `Waiting for block: 134`, run the other tests with
the command above and the filter
`'test(/^live::lightwalletd_differential::/) and not test(get_mempool_tx_matches_reference)'`.

## Specialized procedures

### Canonical schema admission

Run the canonical-store tests after changing construction, admission, or
persisted rows. The control-record tests check exact schema bytes for
every retention policy. The store-open tests check that admission
refuses unsupported schema markers without rewriting store control. The
publication crash tests check that the initial schedule and READY control
survive together. The wallet adapter integration tests check that the wallet
projection requires the schema the canonical store publishes.

```bash
cargo nextest run --profile=ci -p zinder-store -p zinder-wallet-rocksdb
```

After changing `zinder migrate`, run its tests:

```bash
cargo nextest run --profile=ci -p zinder -E 'test(/migrate/)'
```

### Schema upgrade rehearsal

Run the rehearsal after changing a canonical or wallet schema step, the code
that runs it, or store admission. It upgrades a 1,500-block Regtest canonical
store and its wallet store from schema 1 to a sample schema 2 on RocksDB and
on PostgreSQL, using two builds of the `zinder` binary:

```bash
scripts/rehearse-schema-migration.sh
```

The script needs Docker, `grpcurl`, `jq`, and `psql`, uses
`--cfg zinder_migration_rehearsal` (never build a deployment with it), logs to
`.tmp/rehearsal`, and accepts `rocksdb` or `postgres` to run one engine. See
`scripts/rehearse-schema-migration.sh` for the exact interruption and
verification checks.

Run the RocksDB and PostgreSQL rehearsal wallet-step tests directly when
changing wallet schema steps or admission:

```bash
cargo nextest run --profile=ci -p zinder-wallet-rocksdb -E 'test(/schema_step/)'
```

```bash
RUSTFLAGS='--cfg zinder_migration_rehearsal' CARGO_TARGET_DIR=target/rehearsal \
  cargo nextest run --all-features --run-ignored=all \
  -p zinder-postgres -p zinder-wallet-projector -p zinder \
  -E 'test(/rehearsal|apply_upgrades/)'
```

### Stored-format gate

`formats.lock` pins the SHA-256 digest of every v1 stored-format vector under
`crates/zinder-testkit/tests/fixtures/v1/`, keeping PostgreSQL canonical
fixtures (`postgres`) separate from PostgreSQL wallet projection fixtures
(`postgres-wallet`). Run the lock verifier and its self-test locally:

```bash
python3 scripts/test-check-formats.py
python3 scripts/check-formats.py --base origin/main
```

While the workspace version is `0.x` on both base and head with no `v1*` Git
tag (before `1.0.0-beta.0`), `v1` baselines may be finalized in place without
bumping to `v2`: changing `canonical`, `postgres`, `store-headers`,
`state-bundle`, `recovery-archive`, or `edge-snapshot` requires a
`canonical-rebuild` release fragment, and changing `wallet`, `postgres-wallet`,
`views`, or `view:*` requires a `projection-rebuild` fragment naming the
projection.

Once `1.x` preparation begins or any `v1*` tag exists, the `v1` baseline
freezes permanently. Any change to a pinned vector then fails until its format
version increments by 1 alongside the preserved previous version, plus a
forward migration step (for `canonical` and `postgres`), a `projection-rebuild`
release fragment naming the projection (for `wallet`, `postgres-wallet`,
`views`, and `view:*`), or `"upgrade": "rebuild"` in `formats.lock` (for
exported artifacts). `.github/workflows/format-gate.yml` runs the Python
checks, golden tests, version-skipping upgrade chains, and
`--cfg zinder_migration_rehearsal` upgrade tests.

### Reorg sweep

`live::reorg_sweep` starts the production canonical writer, invalidates the
top three blocks on the Regtest node with `invalidateblock`, and checks that
the writer's `IngestControl.VisibleChainEvents` stream publishes a reorg
covering them. It runs in the Regtest suite. To run it alone, with the
Regtest variables from step 3 exported:

```bash
cargo nextest run --profile=ci-live --run-ignored=all -E 'test(/^live::reorg_sweep::/)'
```

Never run a forced reorg against a shared network. The test refuses any
network but Regtest.

### Network-upgrade boundary

`live::network_upgrade_boundary` checks the coinbase consensus branch ID at
the latest reachable activation height and one block on either side. On the
[Regtest through NU7](#regtest-through-nu7) chain it samples heights 139, 140,
and 141. On a node that activates every upgrade at height 1 there is no
boundary, and the test returns early. The reason for reading the schedule
from the node is in
[ADR-0008](../adrs/0008-consensus-parameters-from-the-node.md).

```bash
cargo nextest run --profile=ci-live --run-ignored=all -E 'test(/^live::network_upgrade_boundary::/)'
```

### Writer fencing and crash recovery

Only one process may write each store; readers open RocksDB secondaries (see
[ADR-0003](../adrs/0003-epoch-bound-reads-and-storage-roles.md)). The
canonical store tests in
`crates/zinder-store/src/canonical_store/secondary_tests.rs` run in the `ci`
profile and prove that a second primary is refused, that a secondary keeps
serving after the primary stops, and that a restarted primary resumes from
the same fence.

When you change a storage commit path, also reproduce it by hand with a real
process. Export the `ZINDER_NODE__*` variables from step 3 first, but not
`ZINDER_NETWORK`; the binary takes the network from `--network`.

```bash
cargo build --release -p zinder
mkdir -p .tmp
rm -rf .tmp/regtest.zinder-store
./target/release/zinder run ingest --network zcash-regtest \
  --storage-path .tmp/regtest.zinder-store > .tmp/ingest.log 2>&1 &
ingest_pid=$!
# Wait until the writer follows the tip, then kill it without warning.
until grep -q ' visible_tip_height=' .tmp/ingest.log; do sleep 2; done
kill -9 "$ingest_pid"
wait "$ingest_pid" 2>/dev/null || true
./target/release/zinder run ingest --network zcash-regtest \
  --storage-path .tmp/regtest.zinder-store probe
```

`probe` prints a JSON line with a numeric `store_tip` and exits zero. Kill the
writer only after it follows the tip. A kill during construction discards the
unpublished store, and `probe` then refuses to open it.

To check fencing across processes, start a second writer while the first is
running. Disable its ops endpoint, so it cannot fail on the port instead:

```bash
./target/release/zinder run ingest --network zcash-regtest \
  --storage-path .tmp/regtest.zinder-store > .tmp/ingest.log 2>&1 &
first_pid=$!
sleep 5
ZINDER_OPS__LISTEN_ADDR=none ./target/release/zinder run ingest --network zcash-regtest \
  --storage-path .tmp/regtest.zinder-store
kill "$first_pid"
```

The second process must log `ingest_run_failed`, with a
`canonical store RocksDB open ready failed` cause, and exit non-zero. The first
keeps running.

### Concurrent readers

`services/zinder-query/tests/integration/stream_cancellation.rs` runs in the
`ci` profile. It checks that a cancelled stream does not break later
requests, and that 16 parallel readers each drain a full range within 20
seconds.

To load a real compatibility server, start one as in
[Parity against a reference lightwalletd](#parity-against-a-reference-lightwalletd)
and fan out range requests:

```bash
for reader_index in $(seq 1 10); do
  grpcurl -plaintext -d '{"start":{"height":1},"end":{"height":100}}' \
    127.0.0.1:9087 cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlockRange \
    > ".tmp/reader-$reader_index.out" &
done
wait
wc -l .tmp/reader-*.out
```

Every reader must receive blocks without a transport error, and none may hang
after the others finish.

### Performance

| Question | Run | Result |
| --- | --- | --- |
| Did a read path get slower? | `cargo nextest run --profile=ci-perf` | Fails when `services/zinder-query/tests/perf/perf_smoke.rs` exceeds its budgets: 250 ms for the visible tip, 2 s for a compact block range, and 5 s for a full block range of 1,000 blocks. |
| Does a reader with less memory than the settled corpus serve repeated ranges from memory? | `cargo nextest run --profile=ci-perf -E 'test(/^perf::constrained/)'` | Fails when `crates/zinder-store/src/perf.rs` fetches more than 5% of its corpus from storage on a reread, when reread pages leave the page cache, or when a one-pass verification leaves them cached. |
| How fast are reads against a real node? | `read_endpoint_latency_baseline` on Regtest, with `--no-capture` | Prints one `live_latency_baseline` line with microsecond timings. Nothing is asserted; compare the line across changes. |
| What does each block cost the writer and projector at the tip? | `zinder-bench rocksdb-tip-replay` | Follow [section 4 of the zinder-bench README](../../tools/zinder-bench/README.md#4-measure-per-block-cost-at-the-tip). |
| Does a deep reorg fit the wallet transition limit? | `zinder-bench rocksdb-tip-reorg` | Follow [section 5 of the zinder-bench README](../../tools/zinder-bench/README.md#5-measure-a-deep-reorg-at-the-tip). |
| How does a wallet endpoint hold up while many wallets sync? | `zinder-bench lightwalletd-wallet-load` | Follow [section 7 of the zinder-bench README](../../tools/zinder-bench/README.md#7-drive-wallet-shaped-load-at-an-endpoint). |
| How long, and how much memory and disk, does a full build take? | `scripts/run-rocksdb-storage-lifecycle.sh` | Follow [RocksDB storage lifecycle](../../deploy/rocksdb-storage-lifecycle.md). |

For paired reader comparisons, follow
[Wallet performance qualification](wallet-performance-qualification.md) and
run `scripts/run-benchmark-campaign.py` (see
[`scripts/compact-range-campaign.example.json`](../../scripts/compact-range-campaign.example.json)
for the 16-wallet Slipstream/Vizor campaign template and
[`deploy/storage-benchmark.md`](../../deploy/storage-benchmark.md) for the
PostgreSQL qualification validator).

### Canonical runtime tracer

This runs the unified `zinder` image (invoking `zinder-ingest`) beside an existing Zebra Testnet
node, in a 10-CPU, 10 GiB container with its own disposable volume. It mounts
no Zebra data and never mounts its chain volume. Zebra uses HTTP Basic
authentication. Set `ZINDER_NODE__AUTH__PASSWORD` in your shell first. The
username defaults to `zinder`.

```bash
docker build -f deploy/Dockerfile --target zinder \
  -t zinder:canonical-runtime-local .
image_id=$(docker image inspect zinder:canonical-runtime-local --format '{{.Id}}')
: "${ZINDER_NODE__AUTH__PASSWORD:?set ZINDER_NODE__AUTH__PASSWORD}"
export ZINDER_NODE__AUTH__PASSWORD
export ZINDER_NODE__AUTH__USERNAME=${ZINDER_NODE__AUTH__USERNAME:-zinder}
ZINDER_CANONICAL_RUNTIME_IMAGE="$image_id" \
ZINDER_CANONICAL_RUNTIME_CHECKPOINT_HEIGHT="${checkpoint_height:?set a height below the node tip}" \
  docker compose -f deploy/bench/docker-compose.canonical-runtime-test.yml up -d zinder-ingest
```

Set `checkpoint_height` to a height below the node's tip first. Poll `/readyz` and the
`zinder_ingest_canonical_*` metrics. The store must publish, then advance its
tip, epoch, and event sequence together as the node mines. After a restart it
must reopen at the same fence. If you disconnect only the ingest container
from the node's network, readiness must report `node_unavailable` without
changing the fence, and following must resume when you reconnect it.

### Certify a consumer

Every consumer certification follows the same steps. The claim levels it
supports are defined in
[Claim boundary](../reference/lightwalletd-compatibility.md#claim-boundary).
This section holds the commands; other pages link here instead of
restating them.

`plugins/zinder-lightwalletd/tests/integration/lightwalletd_scan_contract.rs`
runs in the `ci` profile. It scans a populated store through the generated
`CompactTxStreamer` client and checks transaction alignment, tree sizes, and
that no key material reaches the server. It supports `protocol-compatible`
only.

To certify a named consumer:

1. Pin a build of the consumer that crosses NU7. Record its version, source
   revision, and artifact or executable SHA-256. A build whose Regtest schedule
   disables NU7 cannot certify against a current release.
2. Run the [Regtest through NU7](#regtest-through-nu7) activation test and the
   [wallet handshake gate](#wallet-handshake-gate-at-nu7) on
   [`deploy/zebra/regtest.toml`](../../deploy/zebra/regtest.toml), which
   activates Ironwood (NU6.3) at height 6 and NU7 at height 140. The gate
   replays the client checks of ZODL Android, ZODL iOS, pepper-sync (Zingo and
   Edge), and librustzcash across heights 139 to 141. It shows the serving
   side crosses NU7 for those clients; it does not replace the lane's own run.
3. Run the consumer's lane from the table below against the release under
   test. Engine and app lanes produce the
   [schema-v2 lifecycle receipt](#gate-a-real-wallet-lifecycle) with
   `implementation` set to `engine` or `app`.
4. For a Testnet or Mainnet claim, deploy as in [Deploying Zinder](deploying.md),
   expose the endpoint as in [Exposing Zinder over TLS](exposing-over-tls.md),
   and confirm with every runtime's `/readyz` ready that:
   1. A new wallet syncs to the advertised tip.
   2. A restored wallet syncs. Tree-state and subtree-root requests at or
      above the store floor succeed.
   3. The wallet's transparent outputs are returned: `GetAddressUtxosStream`
      for a lightwalletd consumer, `TransparentAddressUnspentOutputs` for a
      native `ChainIndex` and `WalletIndex` consumer such as Zallet.
   4. A sent transaction is visible in the mempool, then as a mined
      transaction: `GetMempoolStream` then `GetTransaction` over lightwalletd,
      `MempoolEvents` then `Transaction` over the native services.
5. [Attribute the consumer's traffic and exclude fallback](exposing-over-tls.md#attribute-wallet-traffic-and-exclude-fallback)
   before you record `fallback_used: false`.

| Consumer | Interface | Lane |
| --- | --- | --- |
| ZODL Android | lightwalletd | [Signed app qualification](../../scripts/wallet-clients/mobile-qualification.md), once per sync engine |
| ZODL iOS | lightwalletd | [Signed app qualification](../../scripts/wallet-clients/mobile-qualification.md); the certificate chain must also pass Apple platform trust |
| Slipstream | lightwalletd | [Schema-v2 lifecycle](#gate-a-real-wallet-lifecycle) with an engine adapter built from the Slipstream revision the ZODL release ships, recorded separately from the app |
| ZODL OHTTP gateway route | lightwalletd behind a gateway | [Qualify a route](oblivious-http-gateway.md#qualify-a-route) |
| Zingo and Edge | lightwalletd | [Zingolib engine lifecycle](../../scripts/wallet-clients/README.md), built from the zingolib revision the NU7-era Zingo or Edge release pins |
| Zkool | lightwalletd | [Zkool engine lifecycle](../../scripts/wallet-clients/README.md), one case per internal-address setting |
| Vizor | lightwalletd | [Vizor engine build and replay](../../scripts/wallet-clients/vizor.md), with an NU7-era Vizor build in place of the pinned pre-NU7 comparison build |
| Zallet | Native `ChainIndex` and `WalletIndex` | [Native lifecycle adapter](#gate-a-real-wallet-lifecycle) and the [stale-view recovery case](#compare-wallet-correctness-across-releases) |
| zcash-devtool | lightwalletd | [zcash-devtool case](#gate-a-real-wallet-lifecycle), with an NU7-era revision on `deploy/zebra/regtest.toml` in place of the pinned pre-NU7 comparison revision. First update the adapter's schedule check, as that case describes |
| librustzcash | lightwalletd | Schema-v2 lifecycle that drives an NU7-era `zcash_client_backend` `sync::run` over `zcash_client_sqlite`. [Darkside in wallet SDK CI](#run-darkside-in-wallet-sdk-ci) and the wallet handshake gate support it but do not by themselves certify a client |

Keep these claims apart, each with its own receipt:

- **ZODL trusted-TLS certification and protocol parity.** A ZODL app lane runs
  the signed app against a Zinder endpoint over TLS that the app trusts with
  its normal configuration, with the endpoint selected manually and fallback
  excluded. [Parity against a reference lightwalletd](#parity-against-a-reference-lightwalletd)
  compares wire answers and supports `reference-parity-compatible` only. A
  parity pass does not certify a ZODL app, and a ZODL app run does not prove
  parity for methods the app never called.
- **Zallet source-built certification and official packaging.** The Zallet lane
  builds Zallet with its Zinder backend from an exact upstream source revision
  and pins that binary's SHA-256. That run certifies the source revision only.
  An officially packaged Zallet release needs its own run against the packaged
  artifact.

#### Measure a Zkool restore on a fixed fixture

Build the Zkool evaluator using the
[pinned zcash-sync-evals workflow](https://github.com/craftsoldier/zcash-sync-evals/blob/f0928f9fcc2292ea6be6b406d67355108aa61177/.github/workflows/bench.yml),
and run it against a server capped at height 1,499,999 with a fresh scratch path:

```sh
python3 scripts/run-zkool-restore.py \
  --binary /path/to/zkool_sync_eval \
  --endpoint http://127.0.0.1:9067 \
  --birthday 1300000 \
  --expected-tip 1499999 \
  --scratch .tmp/zkool-restore
```

Pass `--expected-sha256` to pin the evaluator binary. Compare endpoints only
when height, balances, note count, and history count agree; see
`scripts/run-zkool-restore.py` for output fields.

## Failure interpretation

| Message or symptom | Cause | Fix |
| --- | --- | --- |
| `set ZINDER_TEST_LIVE=1 plus ZINDER_NETWORK and ZINDER_NODE__* env vars to run live tests` | The live gate is not set. | Export the variables. |
| `resolving node target from environment` | A `ZINDER_NODE__*` value is missing or invalid. | Fix it as in [Configuration](../reference/configuration.md#environment-variables). |
| A live test passes in milliseconds | It returned early: the selected network is not one it supports, or its endpoint variable is unset. | Check [How live tests are gated and configured](#how-live-tests-are-gated-and-configured). |
| `connection refused` or `transport error` | The node is not running, or a port is wrong. | Run the probes in step 2. |
| `canonical store admission refused` with `store schema version` | A scratch store from an older schema. | Delete the scratch store. |
| `persisted network ... does not equal requested network` | A store reused across networks, or the wrong `ZINDER_NETWORK`. | Use a separate store per network. |
| `canonical store RocksDB open ready failed` | Another process holds the store's primary lock. | Stop the other writer. |
| `nu7_activation_already_reached` in the log | The chain is already past NU7. | Start a fresh node. |
| The restart test fails, or other tests fail during it | It ran alongside other live tests. | Run it alone, last, after a 6-second wait. |

## Native capability list

`testing_runbook_capability_list_mirrors_zinder_capabilities` in
`crates/zinder-proto/tests/integration/capability_docs.rs` checks that this
list equals the wallet and explorer rows of the
[`CAPABILITIES`](../../crates/zinder-proto/src/capabilities.rs) table. The
[capabilities reference](../reference/capabilities.md) explains each string.

<!-- capability-list:testing-runbook:start -->
```text
chain.read.visible_tip_block_v1
chain.read.settled_tip_block_v1
chain.read.block_id_by_selector_v1
chain.read.block_header_by_selector_v1
chain.read.consensus_header_v1
chain.read.history_proof_v1
chain.read.compact_block_witnesses_v1
chain.read.compact_block_at_v1
chain.read.compact_block_range_v1
chain.read.wide_compact_block_range_v1
chain.read.visible_tip_pin_v1
chain.read.data_coverage_v1
chain.read.compact_nullifier_range_v1
chain.read.standard_fee_v1
chain.read.compact_block_ironwood_v1
chain.read.full_block_at_v1
chain.read.full_block_range_v1
chain.read.tree_state_at_height_v1
chain.read.latest_tree_state_checkpoint_v1
chain.read.subtree_roots_in_range_v1
chain.read.subtree_roots_ironwood_v1
chain.read.transaction_by_id_v1
chain.read.transaction_status_v1
chain.read.transaction_bytes_v1
chain.read.server_info_v1
chain.read.network_upgrade_activations_v1
chain.read.network_upgrade_schedule_v1
chain.broadcast.transaction_v1
chain.events.chain_v1
chain.events.resume_point_v1
chain.follow.blocks_v1
chain.snapshot.mempool_v1
chain.events.mempool_v1
chain.read.chain_value_pools_at_tip_v1
wallet.address.transparent_balances_v1
wallet.address.transparent_batch_unspent_outputs_v1
wallet.address.transparent_unspent_outputs_v1
wallet.address.transparent_unspent_output_tx_index_v1
wallet.address.transparent_history_v1
wallet.read.transparent_outpoint_spend_status_v1
wallet.events.transparent_address_chain_v1
explorer.server_info_v1
explorer.transaction.detail_v1
explorer.block.summary_v1
explorer.block.production_series_v1
explorer.block.production_time_range_v1
explorer.block.detail_v1
explorer.block.transactions_v1
explorer.block.final_note_commitment_roots_v1
explorer.block.activity_distribution_v1
explorer.search_v1
explorer.commitment_root.search_v1
explorer.commitment_root.displaced_matches_v1
explorer.mempool.summary_v1
explorer.mempool.snapshot_v1
explorer.mempool.activity_v1
explorer.transparent_address.activity_v1
explorer.transparent_address.deltas_v1
explorer.fee.summary_v1
explorer.fee.conventional_distribution_v1
explorer.fee.paid_distribution_v1
explorer.value_pool.summary_v1
explorer.network_upgrade.status_v1
explorer.value_pool.flow_history_v1
explorer.value_pool.flow_events_in_range_v1
explorer.value_pool.flow_summary_v1
explorer.value_pool.flow_amount_threshold_summary_v1
explorer.value_pool.flow_rounded_amount_summary_v1
explorer.value_pool.balance_history_v1
explorer.chain.reorg_history_v1
explorer.chain.displaced_block_history_v1
explorer.chain.displaced_block_detail_v1
explorer.mempool.event_counts_v1
explorer.transaction.fees_v1
explorer.transaction.recent_v1
explorer.transaction.history_v1
explorer.transaction.intrinsic_value_balances_v1
explorer.transaction.component_summary_v1
explorer.transparent_address.ranking_v1
explorer.overview.snapshot_v1
explorer.migration.overview_v1
explorer.migration.cohorts_v1
explorer.migration.denominations_v1
```
<!-- capability-list:testing-runbook:end -->

## Runbook self-test

`scripts/runbook-lint.sh docs/runbooks/testing.md` parses every fenced `bash`
block in this file with `bash -n`. It is part of the default gate and the
`changes` CI job. It checks syntax without executing the blocks. Run it
after you edit this file, and confirm it reports a non-zero block count.

The tests in `crates/zinder-proto/tests/integration/capability_docs.rs` also
check this file on every `ci` run: the quoted `default-filter` must match
`.config/nextest.toml`, every profile in `RUNBOOK_REFERENCED_PROFILES` must
exist and appear here, and the capability list must match the code.

## Run Darkside in wallet SDK CI

Use `zinder dev darkside` to serve a deterministic chain to a wallet on a
Linux or macOS runner. The command uses memory and needs no node, database,
or Docker. Build the binary with `cargo build --locked -p zinder` if a
release binary is unavailable for your runner. Start one process per test
worker. The listener defaults to
`127.0.0.1:9067` and exits after 1,800 seconds. Use `--listen-addr 127.0.0.1:0`
for parallel workers and read the bound address from the first stdout line.

```bash
zinder dev darkside --listen-addr 127.0.0.1:9067 --timeout-secs 120
```

Point the wallet SDK at the listener over native gRPC with TLS disabled.
Drive the separate `cash.z.wallet.sdk.rpc.DarksideStreamer` control API from
the test runner. Native gRPC reflection lets a runner with `grpcurl` try a
fresh scenario as follows.

```bash
grpcurl -plaintext -d '{"saplingActivation":100,"branchID":"c2d6d0b4","chainName":"regtest"}' \
  127.0.0.1:9067 cash.z.wallet.sdk.rpc.DarksideStreamer/Reset
grpcurl -plaintext -d '{"height":100,"nonce":1,"count":6}' \
  127.0.0.1:9067 cash.z.wallet.sdk.rpc.DarksideStreamer/StageBlocksCreate
grpcurl -plaintext -d '{"height":105}' \
  127.0.0.1:9067 cash.z.wallet.sdk.rpc.DarksideStreamer/ApplyStaged
grpcurl -plaintext 127.0.0.1:9067 cash.z.wallet.sdk.rpc.CompactTxStreamer/GetLatestBlock
```

To test a reorg, stage two blocks starting at height 103 with a different
nonce and apply height 104. Compare the wallet's responses before and after
the apply. The new branch keeps heights 100 through 102, replaces 103 and
104, and drops 105. Present an earlier tip by calling `ApplyStaged` at an
earlier height with an empty staging area. A later apply can reveal the hidden
suffix again. Failed applies leave the published chain and staging area intact.
Call `Reset` to clear a scenario if its staged inputs need replacement.

- Stage blocks/transactions with `StageBlocksStream` and
  `StageTransactionsStream` (use `--fixture-origin` for URL staging), and add
  `AddTreeState`, `SetSubtreeRoots`, and `AddAddressUtxo` after applying blocks.
- `SendTransaction` returns the display-order txid in `errorMessage`; pending
  txs have height 0 and tip changes close `GetMempoolStream`. Start with
  `--reject-broadcasts` to exercise send failures, and
  `--grpc-web-origin <origin>` for browser SDKs.
- Keep the listener on loopback (use `--allow-non-loopback` only on an
  isolated runner network); call `Stop` on teardown or let `--timeout-secs`
  expire. Darkside tests fixture handling, not consensus or node compatibility.

## Disposable wallet Regtest fixtures

Select the fixture using the wallet binary's compiled or configured activation
heights. The node and the wallet must interpret the same block under the same
consensus rules.

| Wallet integration exercised | Zebra configuration under `deploy/zebra/` | Serving interface |
| --- | --- | --- |
| Zallet native backend | `regtest.toml` | Native `ChainIndex` with `--raw-blob-policy all` for full-block reads |
| Zally native SDK | `regtest.toml` | Native `ChainIndex` and `WalletIndex` |
| Zingo CLI and zcash-devtool with the all-at-one schedule | `regtest-nu6-at-one.toml` | lightwalletd |
| Zkool v6.37.0, the Cake Wallet v6.5.4 engine fork, and Vizor v0.0.65 configured for NU6.3 at 250 | `regtest-ironwood-at-250.toml` | lightwalletd |

Give independent miners distinct fixture projects. After mining, wait until the
serving endpoint returns the target block before asserting what the wallet has
scanned. Rapid Regtest mining can fill the serving process's retained snapshots
and delay publication even after ingest and projection have reached the target.
Record the target height, the time it becomes readable, and the height the
wallet actually scans. When a wallet needs another confirmation, mine that
block explicitly and keep the original target in the assertion.


Use `scripts/regtest-fixture.py` to give a real wallet a fresh, owned node and
following single-host Zinder endpoints (`zinder-index` and `zinder-serve` from `deploy/docker-compose.yml`). Use a local Docker Engine on Linux or Docker Desktop
in Linux container mode on macOS or Windows. You need Python 3.11 or later and
Docker Compose. Native Linux Engine also needs iproute2. The default mining
schedule needs Bash, curl, and jq. On Windows, make a native Windows distribution
such as Git Bash the first Bash on your PATH and invoke the scripts with Python.
Start from the checkout matching
the candidate release. Pull the unified `ghcr.io/zcashfoundation/zinder` image first, or build `--target zinder` via
`deploy/Dockerfile`.

Create an image map with the exact release tag, digest, or built image reference. The command resolves references to immutable local image IDs before starting anything (see [scripts/README.md](../../scripts/README.md)):

```bash
cat > /tmp/fixture-images.json <<'JSON'
{
  "zinder": "ghcr.io/zcashfoundation/zinder:vX.Y.Z"
}
JSON
scripts/regtest-fixture.py up --project zinder-fixture-review-a \
  --port-base 42100 --images /tmp/fixture-images.json \
  --revision 830b426060169f5b2e94d84ff0f134bc1ad96004
scripts/regtest-fixture.py mine --project zinder-fixture-review-a --tip 152
scripts/regtest-fixture.py status --project zinder-fixture-review-a
scripts/regtest-fixture.py down --project zinder-fixture-review-a
```

Ports are loopback-only: base + 32 (node RPC), + 2 (native query), + 67
(lightwalletd), and + 5 / + 8 (`zinder-index` / `zinder-serve` ops). Each
project runs isolated internal Compose networks (`--subnet-pool` overrides
`10.253.0.0/16`). Pass `--node-config <Regtest TOML>` for an alternate
activation schedule (`regtest-ironwood-at-250.toml` needs `--tip 260`),
`--raw-blob-policy all` for Zallet full-block serving, and `--bin-dir <dir>`
to mount a candidate `bin/zinder` as `10001:10001`. Startup saves immutable
`ready.initial.json` once for pinning alongside the mutable `ready.json`;
`down` removes resources while retaining identity files, and stopped project
directories under `.tmp/regtest-fixtures/` are never silently reused. See
`scripts/regtest-fixture.py` for relay, isolation, and cleanup mechanics.

Exercise setup, following, concurrent schedules, full-block capability, a fresh
repeat, failed-start cleanup, and project-name reuse protection with:

```bash
scripts/test-regtest-fixture.py --images /tmp/fixture-images.json \
  --revision 830b426060169f5b2e94d84ff0f134bc1ad96004 --port-base 43100
```

Run the platform-selection and relay shutdown unit tests without Docker:

```bash
python3 -m unittest scripts/test-regtest-fixture.py
```

## Test private transparent recovery and transaction display

Requires Linux, Git, Rust build prerequisites, Python 3.11.4+, Docker Compose,
Bash, `curl`, `jq`, `iproute2`, and Docker. Pass `--image` with `--revision`
to test a candidate image serving `ChainIndex` (contract revision 1+),
`--port-base` if default ports are busy, or `--output` for a new report path:

```bash
python3 scripts/wallet-clients/private-lookup/regtest.py
```

The runner exercises shielded compact sync alongside PIR transparent recovery
and display on a disposable Regtest chain (10,000-record floor, lag, restore,
restart, outage, reorg, and withheld display records). It does not cover
Testnet, production operation, or released wallets; see
`scripts/wallet-clients/private-lookup/regtest.py` for assertions.

### Run the private lookup publisher independently

Start the [disposable wallet Regtest fixture](#disposable-wallet-regtest-fixtures)
at port base 42100 (serving `ChainIndex` revision 1+). Prepare the pinned
`zakura-pir-client` 0.0.1-rc7 archive (`prepare.py` also bumps the test copy's
`rusqlite` to 0.41 for
[RUSTSEC-2026-0459](https://rustsec.org/advisories/RUSTSEC-2026-0459.html)),
then run the publisher on loopback (`/healthz` and `/readyz` on
`127.0.0.1:19090`). This stays outside the release workspace and
[ADR-0026](../adrs/0026-private-information-retrieval-sidecar-boundary.md).

```bash
python3 scripts/wallet-clients/private-lookup/prepare.py
cargo run --locked \
  --manifest-path scripts/wallet-clients/private-lookup/Cargo.toml \
  --bin zinder-pir-regtest -- \
  --rpc 127.0.0.1:42102 --index-ops 127.0.0.1:42105 \
  --node-rpc 127.0.0.1:42132 --state .tmp/regtest-publisher.sqlite3
```

### Add a local OHTTP relay

Install `protoc` and pass `--ohttp` to route compact sync through a local
relay and gateway while PIR stays on the local publisher (does not establish
public-network unlinkability or exact transaction-byte retrieval):

```bash
python3 scripts/wallet-clients/private-lookup/regtest.py --ohttp
```

### Replay a fixed public Testnet range

Captures and replays heights 1,834,507–1,844,506 from
`testnet.lwd.zfnd.org:443` in isolated containers (no funds spent; `--offline`
reuses the verified cache). See
`scripts/wallet-clients/private-lookup/testnet.py` for fixture checks and
scope limits:

```bash
python3 scripts/wallet-clients/private-lookup/testnet.py
python3 scripts/wallet-clients/private-lookup/testnet.py --offline
```

### Follow live Testnet tips

Checks two higher Testnet tips after restarting the publisher from its locked
checkpoint at `.tmp/private-lookup-testnet-live/publisher.sqlite` (no funds
spent; wallet has no network access). See
`scripts/wallet-clients/private-lookup/testnet.py` for gap-resume, outage, and
reorg assertions:

```bash
python3 scripts/wallet-clients/private-lookup/testnet.py --follow 2
```

## Gate a real wallet lifecycle

Start the disposable fixture for the wallet's activation schedule, then use the
client's entrypoint with the fixture's immutable `ready.initial.json`. Allocate
a new wallet and output directory on each run.

| Wallet engine | Reproduction entrypoint |
| --- | --- |
| Zingo and standalone Zkool | [Build the pinned engine and generate the case manifest](../../scripts/wallet-clients/README.md). Run each Zkool internal-address setting as its own case. |
| Vizor | [Build the tagged Rust engine and run the funded wallet case](../../scripts/wallet-clients/vizor.md). |
| Cake Wallet | [Build and run the exact Zcash engine pinned by the app](../../scripts/wallet-clients/cake-regtest.md). |
| zcash-devtool | Use [run-devtool-regtest.py](../../scripts/wallet-clients/run-devtool-regtest.py) with the Regtest-enabled CLI, its source revision and binary SHA-256, the readiness receipt, and a fresh output directory. |

For the native `ChainIndex` and `WalletIndex` listener, select the lifecycle adapter from the
exact Zallet integration-tests or Zally revision under test. Zallet also requires canonical
full blocks. Retain them during ingest and configure the query service with the
same retention policy before starting the wallet.

The pinned zcash-devtool revision and the all-at-one fixture predate NU7, so
this case compares releases. To certify zcash-devtool, substitute an NU7-era
revision and a fixture on `deploy/zebra/regtest.toml`, as
[Certify a consumer](#certify-a-consumer) describes. That needs an adapter
update first: `run-devtool-regtest.py` runs
[`devtool-regtest.py`](../../scripts/wallet-clients/devtool-regtest.py), whose
`verify_chain` accepts only every upgrade through NU6.3 at height 1 and
refuses a chain that activates NU7. It fails on that schedule before any
wallet step runs.

To run the pinned zcash-devtool case, start the all-at-one Regtest fixture and
set `fixture_ready` to its `ready.initial.json`. From the Zinder checkout, build
the wallet in a private directory and pass its lockfile and binary digest to
the runner. Each step checks the node's block hash at the recorded fixture
height. To exercise a candidate service on the same node, keep the release
fixture as `--ready` and pass its service receipt with `--candidate`.
The runner creates fresh wallet and evidence directories.

```bash
case_dir=$(mktemp -d)
git clone https://github.com/zcash/zcash-devtool.git "$case_dir/client"
git -C "$case_dir/client" checkout --detach c8322f7e71ae46ab24801a721523ba83b27d911b
CARGO_TARGET_DIR="$case_dir/target" cargo +1.100.0 build --locked \
  --manifest-path "$case_dir/client/Cargo.toml" --features regtest_support
client="$case_dir/target/debug/zcash-devtool"
python3 scripts/wallet-clients/run-devtool-regtest.py \
  --client "$client" --client-sha256 "$(sha256sum "$client" | cut -d' ' -f1)" \
  --client-revision "$(git -C "$case_dir/client" rev-parse HEAD)" \
  --input "$case_dir/client/Cargo.lock" --ready "$fixture_ready" \
  --output "$case_dir/evidence"
```

Run a pinned wallet adapter against an isolated, funded fixture:

```sh
python3 scripts/run-wallet-lifecycle.py \
  --manifest /path/to/wallet-lifecycle.json \
  --output .tmp/wallet-lifecycle-evidence
```

Start from [the schema v2 manifest example](../../scripts/wallet-lifecycle.example.json)
(replace paths, SHA-256 pins, endpoint, and adapter arguments) and run
`python3 scripts/test-wallet-lifecycle.py` for isolated contract checks.
Every lifecycle step must produce sanitized, always-on typed evidence (no raw
keys, seeds, transactions, or credentials in argv, manifests, or reports;
fingerprints are `sha256(bytes.fromhex(display_txid))`):

| Step | Required typed evidence |
| --- | --- |
| `send` | `transaction` with `fingerprint_sha256` and `observation: "submitted"` |
| `pending` | `transaction` with the same fingerprint and `observation: "wallet-pending"` |
| `mined` | `transaction` with the same fingerprint, `observation: "canonical-mined"`, and positive u32 `mined_height` |
| `scanned` | `transaction` with the same fingerprint, `observation: "wallet-scanned"`, and the same `mined_height` |
| `restore` | `restore` with `fresh_database: true`, positive `restored_activity_count`, distinct database fingerprints, and matching wallet/activity fingerprints |
| `restart` | `restart_scope` matching the case; distinct positive PIDs and non-regressing heights when `process-restart` |
| `resume` | `progress` with u32 `before_height`, greater u32 `after_height`, and `new_block_mined_after_restart: true` |

Schema v1 manifests cannot produce a qualification pass in this runner.
See `scripts/run-wallet-lifecycle.py` for the full schema-v2 field, trace,
cleanup, receipt (`summary.json`, `receipt.json`, `provenance.json`), and exit
code (`0` pass, `1` incomplete, `2` invalid setup, `130` interrupted) contract.

## Compare wallet correctness across releases

Compare against the
[wallet coverage baseline](../../scripts/wallet-clients/coverage-v0.22.0.json)
using the pinned builds from
[client build instructions](../../scripts/wallet-clients/README.md#prerequisites)
(Linux with `strace`, `toml` in the venv, `$release_tag`, `$release_sha`,
`$evidence`, `$python_proto`, and a Testnet listener at
[subtree-testnet.json](../../scripts/wallet-clients/subtree-testnet.json) as
`$local_wallet_url`; pass `--client-version VERSION` for unpinned Zkool builds):

```bash
release_sha=$(git rev-parse "$release_tag^{commit}")
export PYTHONPATH="$python_proto"
"$client_venv/bin/python" scripts/wallet-clients/subtree-ab.py \
  --client "$zingo_cli" --endpoint "$local_wallet_url" \
  --release-commit "$release_sha" --output "$evidence/subtree" \
  --pagination --invalid-root-control
"$client_venv/bin/python" scripts/wallet-clients/interrupted-zkool.py \
  --client "$zkool_engine" --client-sha256 "$engine_sha256" \
  --endpoint "$local_wallet_url" --revision "$release_sha" \
  --output "$evidence/interrupted"
```

Run the disposable Regtest rollback check and native Zallet stale-view recovery
check (ZIT driver from `zcash/integration-tests` at
`485e7616f75b176ace08ac359cfd56d40dab951c`; v0.22.0 baseline used Zallet
`32488c5554e5e0275c3313b2fc06c00e6780746a`):

```bash
"$client_venv/bin/python" scripts/wallet-clients/reorg-zkool.py \
  --engine "$zkool_engine" --engine-sha256 "$engine_sha256" \
  --images "$fixture_images" --bin-dir "$release_bin_dir" \
  --revision "$release_sha" --proto-dir "$python_proto" \
  --port-base 48100 --output "$evidence/reorg"
zit_driver=$("$client_venv/bin/python" "$zit_root/qa/rpc-tests/build_zinder_driver.py" \
  --zallet-root "$zallet_root" --build-dir "$zit_build")
"$client_venv/bin/python" scripts/wallet-clients/native-expiry.py \
  --driver "$zit_driver" --driver-sha256 "$zit_driver_sha256" \
  --backend "$zallet_backend" --backend-sha256 "$zallet_backend_sha256" \
  --images "$fixture_images" --bin-dir "$release_bin_dir" \
  --revision "$release_sha" --port-base 48300 --output "$evidence/native-expiry"
```

Aggregate the eight schema-v2 lifecycle runs (`--lifecycle MANIFEST SUMMARY
READY` each) and the four checks above (see `scripts/wallet-clients/*.py` for
assertion details and `--scenario-prefix` / `--observations`):

```bash
python3 scripts/wallet-clients/coverage.py collect --release "$release_tag" \
  --revision "$release_sha" "${lifecycle_args[@]}" \
  --subtree-run "$evidence/subtree" --reorg-result "$evidence/reorg/receipt.json" \
  --interrupted-result "$evidence/interrupted/receipt.json" \
  --native-expiry-result "$evidence/native-expiry/receipt.json" \
  --output "$evidence/coverage.json"
python3 scripts/wallet-clients/coverage.py check "$evidence/coverage.json"
python3 scripts/wallet-clients/coverage.py compare "$evidence/coverage.json"
python3 scripts/wallet-clients/coverage.py render "$evidence/coverage.json" > "$evidence/coverage.md"
```

## Verify a two-wallet payment and return

For Vizor, zcash-devtool, and Zally, use
[payment-roles.md](../../scripts/wallet-clients/payment-roles.md). For Zingo
and Zallet, use [roundtrip.md](../../scripts/wallet-clients/roundtrip.md) and
[payment-recovery.md](../../scripts/wallet-clients/payment-recovery.md). For
Zkool and Cake Wallet, use
[zkool-payment.md](../../scripts/wallet-clients/zkool-payment.md).
