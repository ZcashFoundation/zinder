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
The Zallet `ChainView` suite (`tests/parity/zallet_chain_view/`) serves a
Regtest chain across Ironwood activation and a reorg from the wallet
composition with full blocks. It checks every read Zallet's backend makes on a
pinned view, that each pinned read fails with `CHAIN_EPOCH_PIN_UNAVAILABLE`
once its epoch is retired, and that a fork-point locate costs one round trip
per locator entry it tests. Run it with `--no-capture` to see the locate
timings at the injected 0, 50, and 150 ms round trips. Live
parity against a reference lightwalletd is a T3 test, described in
[Parity against a reference lightwalletd](#parity-against-a-reference-lightwalletd).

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

`scripts/test-nextest-selectors.sh` checks that every test-name predicate in
the nextest profiles, qualification script, and the live and parity workflows selects a
compiled test, including ignored tests. It checks exclusions individually and
reuses the all-features workspace test binaries, which match the CI archive.
It also requires the PostgreSQL 18 driver step to select the
`zinder migrate` inspection tests and no other `zinder` test, and confirms
that check fails on a listing without them or with another `zinder` test.
With `NEXTEST_ARCHIVE_FILE` set to a
`cargo nextest archive` of this tree, it lists the archived tests instead and
needs neither Cargo nor rustc. If you already extracted that archive, set
`NEXTEST_EXTRACTED` to the directory containing its `target/` tree. The
selector check reuses that directory even if both variables are set.

The same script checks the
[read conformance suite](../architecture/storage-backend.md#read-interfaces)
with `scripts/check-read-conformance-selection.py`. It lists each engine's
lane with the selection arguments of the `ci-pr` step that runs it: the
in-memory and `RocksDB` cases with the `test` shards, and the PostgreSQL cases,
ignored ones included, with the PostgreSQL 18 driver step. Before listing
the `test` shards together, the script checks that the matrix runs every
hash partition exactly once. Use a single line or a literal YAML block
(`run: |`) for these commands. Each step must run nextest unconditionally.
Only the directory creation for the extracted archive may precede it.
The selector check runs in `test-tiers`. Its policy tests and the deployment
admission check run in `dependencies`. These checks must run whenever their
jobs run, and a failure must fail the job. Set `shell: bash` on each check
and both nextest steps so a workflow or job default cannot change how the
runner executes them.
The checker rejects folded blocks because folding can change which
arguments belong to a command. It fails when an
engine lacks a shared case another engine runs, when the canonical, chain
event, coverage, or `ChainIndex` family is empty, when a lane omits or wrongly selects a
case, or when the PostgreSQL step does not test PostgreSQL 18. Both persistent
engines must run the same segment sealing, store lineage, spent-output, and
`FollowBlocks` cases, which the in-memory reader does not register. The wallet and
stateless serving families require a wallet projection and run on
`RocksDB`. Driver-specific tests, such as the PostgreSQL mempool checks,
live under their engine's directory. The inventory requires every such
test module to register cases in its engine's lane. The script then confirms that the check fails on the same listings
without one PostgreSQL case, or without the `zinder-query` tests in the
PostgreSQL selection. Listing needs no database.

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

`scripts/verify-sdk-packages.sh` packages the three public crates, builds them
with `PROTOC` unavailable, and compiles a standalone consumer against the
extracted packages. It catches path leakage and missing package files that a
workspace build hides.

`scripts/check-public-api.sh <base>` runs `cargo-semver-checks` on the three
public crates against `<base>`, as a minor release, so it fails on any
breaking change to their public Rust API: a removed or renamed item, a
changed signature, or a removed enum variant or public field. Install the
pinned tool with `scripts/install-ci-tool.sh cargo-semver-checks`. A
deliberate break passes only when the change declares it with a
`.changes/unreleased/*.yaml` fragment, added or changed since `<base>`, whose
`Bump` is `major` (parsed with Changie). The script then names that fragment and exits 0. The
`public SDK packages` job runs it against the first parent of the tested
commit, which is the base branch on a pull request.

`scripts/test-base-proto-compatibility.sh` builds fixture contracts with Buf
and checks them as a pull request and its base, with and without the label.
`scripts/test-published-proto-compatibility.sh` builds fixture contracts with
Buf and serves them as published releases through a fake `gh`.
`scripts/test-proto-break-approvals.sh` builds a fixture Git history and
answers pull request lookups through a fake `gh`. None of them needs the
network. The `proto breaking` job runs all three before comparing contracts.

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

The `transaction_work` cases compare two PostgreSQL batch reads with RocksDB
on stores with full and checkpointed history. Each read of 32 transaction IDs
must use one `transaction_location` statement. Reading the same IDs
individually must produce the same answers and count 32 statements. These counts measure
database work only.

The `range_work` cases offer 100 and 1,000 heights for the same compact
block page. They require identical results in each direction and check
that `zinder_postgres_compact_range_blocks_loaded_total` counts exactly
the returned blocks in each tier. An unbounded read must count all 1,000.
The tests cover decoded blocks, wire blocks, nullifier frames, and pages
that cross a seal. Post-quantum fields count toward the stored size even
when omitted from the response. For the same heights, the projected
bytes must match RocksDB.

The `live_page_work` test measures database work with
`pg_stat_xact_user_tables` and requires the default `track_counts = on`.
It subtracts index probes made by the planner using `EXPLAIN` with the
same parameters. For four blocks that fit and a fifth that does not,
PostgreSQL must visit five live rows and return four payloads for both
offers, including when a live copy of the newest segment exists. A
control query returns the same heights after scanning the whole offer.
These checks do not measure throughput or latency.

Set `ZINDER_TEST_POSTGRES_READER_DATABASE_URL` to a `PgBouncer` endpoint in
`pool_mode = transaction` in front of the same database to run the segmented
readers through the pooler, and set `ZINDER_TEST_POSTGRES_POOLER_ADMIN_DATABASE_URL`
to that pooler's admin console (database `pgbouncer`, a user in
`admin_users`). A pooled run needs the admin console to confirm that every
reader connects through the pooler and to record its settings. CI runs the
seven-package selection and the `zinder migrate` inspection tests against
PostgreSQL 18 directly. The other `zinder` PostgreSQL tests stay out of that
step. It also runs the
`zinder-bench` and `zinder-postgres` selection through `PgBouncer` on
PostgreSQL 18 and directly on PostgreSQL 17. A separate PostgreSQL 18
invocation runs the `zinder-query` regression for tree-state cache reads
after a reorg. Separate PostgreSQL 18 and 17 steps run the standby tests
below.

To exercise reader admission against a lagging replica, include
`-p zinder-postgres` and set `ZINDER_TEST_POSTGRES_STANDBY_DATABASE_URL` to
the same database on a disposable physical standby. Without the variable
the standby tests return without checking anything, and an empty value
fails them. The test pauses and
resumes WAL replay, so the standby connection must permit both operations.
The reader refresh test holds a metadata read open while the standby
replays a reorg window raise. That refresh must confirm the stale window in a
later snapshot and recover without losing the original pin. A later confirmed raise must still refuse the reader.

The same test switches between the primary and a paused standby during a
deep-fork halt. Check that the halt survives a lease takeover at the same
chain epoch, that the previous owner cannot clear it, and that the reader
resumes on the standby only after it replays the successor's clear.

The same variable runs the reader admission standby test. It opens a
reader on the primary after the owner provisions the header, and
then routes it to the standby, whose replay is paused before that header.
Refreshes and every read of the opening snapshot must return
`StoreNotReady`, never a latched refusal. After the standby catches up, they
must serve. A blocking step the standby replays must make the retained
snapshot wait, and a refusal the caught-up standby confirms must be latched.

The same variable runs the schema inspection test on the standby. Its
primary must be the server in `ZINDER_TEST_POSTGRES_DATABASE_URL`, the
standby must be streaming, and its `max_standby_streaming_delay` must be
between 200 milliseconds and ten seconds; one second is recommended. The
test watches replay wait for inspection's lock, which a shorter delay
cancels before the test can see it, so the test rejects a shorter delay,
including zero, before it inspects. The test commits a ledger rewrite on
the primary while inspection holds a snapshot on the standby. When replay
finishes before inspection locks the ledger, inspection must retry and read
the unfinished step. The standby can cancel inspection first for another
recovery conflict, such as replaying the primary's pruning of rows its
snapshot can still see. The test then repeats the case, up to five times.
When replay needs that lock, the standby must cancel inspection before
replay passes the rewrite. Inspection must then return a connection failure,
or a serialization failure, or read the unfinished step on its one retry.
It never returns an empty ledger. The test records the replay positions and
the outcome in the standby's server log.

`scripts/run-postgres-standby-replay.sh CONTAINER PORT` runs the three tests
against such a standby that exists only for the run. `CONTAINER` runs the
official `postgres` image as the primary in
`ZINDER_TEST_POSTGRES_DATABASE_URL`, and `PORT` is the standby's port inside
it. Publish that port when you start the container, and point
`ZINDER_TEST_POSTGRES_STANDBY_DATABASE_URL` at it. Before it touches the
container, the script fails unless both URLs are set without whitespace and
the `ci-postgres` profile selects exactly the three standby tests. It then
copies the primary with `pg_basebackup` into `/tmp/zinder-standby`, refusing
when that path already exists, serves the copy with
`max_standby_streaming_delay = 1s`, and waits up to a minute for it to
stream. Whatever the outcome, it stops the standby, waits until the primary
has no replication connection from it, and removes only the directory it
created. CI runs it against its PostgreSQL 18 and 17 services after every
other PostgreSQL test and before the parity and performance profiles:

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

Coverage and mutation testing are slow. Scheduled CI runs them weekly. Edit the
[file list and filters](../../scripts/test-mutations.sh) to cover a new
contract. CI and the local command share that selection.

`--cap-lints true` stops the workspace's denied warnings from failing a
mutant's build. Without it, a mutant that replaces a function body leaves the
parameters unused, fails to compile, and counts as unviable instead of being
tested.

`cargo mutants --workspace` selects the packages to mutate, but it runs only
the tests of the package that holds each mutant. A mutant in `zinder-store`
is therefore caught only by a `zinder-store` test, so put the assertion that
kills a mutant in the crate that owns the mutated file.

Append `--list` to the mutation command to inspect the selected functions and
mutations. CI splits them across eight shards, tests three mutants at a time
with `--jobs 3`, and gives each shard a 180-minute job timeout. If a shard
approaches the timeout, increase the workflow matrix and the `--shard`
denominator together.
Use `--shard 0/8` to run one shard locally.

Before it tests any mutant, cargo-mutants runs an unmutated baseline: the
tests of every package the shard mutates. In CI the baseline has no test time
limit of its own, so only the job timeout bounds it. Each mutant then runs the
tests of its own package, limited to three times the baseline test time and
to at least 180 seconds. Three mutants share a runner, which slows each test
run to between two and three times the baseline. CI passes these limits as
`--timeout-multiplier 3 --minimum-test-timeout 180`; the command below
leaves them out and uses the cargo-mutants defaults. Do not pass `--timeout`:
cargo-mutants applies it to the baseline as well, and a shard whose baseline
exceeds it tests no mutants.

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
  In the `lint` job, `scripts/check-crate-file-boundary.py` repeats
  `cargo check --workspace --all-targets --all-features` with JSON messages,
  reads the dep-info rustc wrote for each unit Cargo reports, and rejects any
  file it opened inside another crate. A target that the build did not
  compile both normally and, when it has tests, under `cfg(test)` fails the
  check. Workspace
  files outside every crate, such as `docs/` and `deploy/`, stay readable.
  Files read at run time are not in dep-info, so review those by hand.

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
`- [x] No release note required` in the PR description. No push is needed.
Removing the waiver fails the gate unless another valid declaration remains.

The [PR edit workflow](../../.github/workflows/ci-pr-edits.yml) waits behind
running and queued builds for the PR. When you restore a waiver, it looks
for the latest build of the head commit, including reruns and builds started
by earlier edits. It reuses the result only if that build and its `ci gate`
passed for this PR, base branch, and exact merge commit. A failed or cancelled
build, incomplete history, or a change of base branch triggers fresh checks.

Before acting on the edit, the workflow confirms that the PR still has
the same head commit, base branch, draft state, and release note decision.
A new push or conversion to draft cancels obsolete builds. Title edits and
description edits that keep the declaration valid leave the running checks
and their `ci gate` result alone.

| Workflow | Runs on | What it checks |
| --- | --- | --- |
| `ci-pr` | Every pull request, pushes to `main`, and weekly | The selected Rust jobs below, dependency policy, and vendored protocol checks. On a ready PR, a missing release note or waiver stops the run before compilation. Coverage and mutation run weekly and by default on manual runs. Set `extended=false` for core CI alone. |
| [`docs-site`](../../.github/workflows/docs-site.yml) | Every pull request, site changes on `main`, and manual runs | Builds the site, checks navigation and local links, and tests which files can be published. Only enrolled builds on `main` can request publication. |
| `protocol-contracts` | Pull requests that touch the protocol (including label changes), every push to `main`, and manual runs | On protocol pull requests and manual runs: checked-in generated code, standalone API archive verification, capability coverage, and the protobuf compatibility checks that [Protobuf breaking changes](#protobuf-breaking-changes) describes. On every push to `main`: only the fast `proto-break-audit` job. |
| `live-tests` | Ready node-facing PRs, pushes to `main` changing `CHANGELOG.md`, nightly Regtest, weekly Testnet, and manual runs | Tests Zebra and Zakura on Regtest, including native systemd on Zebra, and runs the [NU8 Regtest verification](#nu8-regtest-verification) on Zebra |
| `parity-compat` | The same PRs and changelog pushes, nightly, and manual runs | Builds Zinder and the benchmark tool, the nextest client archive, and the pinned CBB client in parallel. Four Regtest scenarios share the outputs, including the [differential parity suite](#differential-parity-suite) on the NU8 chain fixture. |
| `darkside-macos` | Changes to the Darkside CLI, gRPC-Web fixtures, protocol crate, lockfile, or build tools, and manual runs | Exercises the CLI with native gRPC and gRPC-Web on Apple Silicon |
| `binary-archives` | Selected ready PRs, nightly, manual runs, and build inputs on `main` | Checks four archives and the two native Linux images. The nightly run skips a commit already covered by a successful nightly run. Main pushes only warm missing caches. |
| `build-images` | Docker and deployment inputs on ready PRs, build-base inputs on `main`, and manual runs | Exercises direct Dockerfile builds on PRs and manual runs. Main pushes only refresh the base layer. |
| `edge-images` | Manual dispatch from a branch (`main` or feature branch) | Builds, smoke tests, and pushes `edge` / `edge-<commit>` from `main`, or isolated `exp-branch-<slug>-<ref-hash>` / `exp-sha-<ref-hash>-<commit>` images (and optional `zinder-bench`) from another branch, as [Releasing](releasing.md#validate-main-with-an-edge-image) describes |

The [scope rules](../../scripts/ci-pr-scope.py) select checks from the merge
diff. The `ci gate` check requires success for each selected job and rejects
an unexpected skip, failure, or cancellation. The separate `docs-site` and
`protocol-contracts` workflows can also run on drafts.

- Documentation and change notes skip workspace builds unless a check consumes
  the changed content. For example, a Rust contract test reads the configuration
  reference. The archive fixture in `dependency hygiene` packages the root
  README without building release binaries. Changes confined to policy tests
  such as the changelog and deployment checks also skip the Rust workspace.
- Ordinary Rust edits run the workspace checks and relevant node tests.
  Packaging inputs, manifests, build scripts, toolchain changes, and
  platform-specific source changes also select the four archive builds.
  To check another change on all platforms, dispatch `binary-archives` on the
  branch. The nightly run covers the merged tree.
- A release-preparation PR limited to first-party version edits and release
  notes checks the archives, core Rust code, and SDK packages. CI compares
  the manifests and the full lockfile, including dependency edges. The
  [release commit](releasing.md#confirm-both-node-runtimes) gets its own node checks.
- The two native Linux image checks run on the corresponding archive runner.
  Each loads and exports the image, checks the user, CLI, health check, and
  profiles, and starts the personal Compose deployment. Editing a runtime
  profile, the personal Compose file, its smoke test, or its Zebra Regtest
  config selects these archive checks. Those inputs alone skip the Rust
  workspace tests and the separate source image build. The Zebra config
  also selects node tests.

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

All workflows follow these rules:

- **A new push cancels the superseded run.** Every workflow groups pull
  request runs by pull request and cancels the older one. Main CI and
  release qualification run independently for each commit. `binary-archives`
  and `build-images` serialize cache writers per branch. A newer pending
  cache run can replace an older pending run.
- **Every job has a timeout.** A hung job stops at its `timeout-minutes`.
- **Tools come from checksum-pinned release assets.** No job compiles
  `cargo-nextest`, `cargo-deny`, `cargo-machete`, `cargo-llvm-cov`,
  `cargo-mutants`, or `cargo-semver-checks`. `scripts/install-ci-tool.sh <name>` reads
  [`.github/ci-tools.lock`](../../.github/ci-tools.lock), verifies the
  archive's sha256 before extracting it, and installs the executable into
  `~/.cargo/bin`. To bump a tool, change its version, URL, and checksum
  together. The lock has x86_64 assets only, because no tool-installing job
  runs on arm64.
- **External actions are pinned to commit SHAs.**
  `scripts/test-workflow-action-pins.sh` checks every `uses:` in the
  workflows, the composite actions under `.github/actions/`, and
  `scripts/release-wallet-action/`. The `setup-rust` composite action installs
  the toolchain, the Rust cache, and CI tools for every Rust job. A workflow
  with a `paths` filter lists the composite actions it calls.
- **Archived tests run without a toolchain.** Jobs that run a nextest archive
  install only `cargo-nextest` and call `cargo-nextest nextest` directly, so
  rustup never installs the toolchain from `rust-toolchain.toml`. Jobs with
  multiple commands use `extract-nextest` once and run `archived-nextest`
  against the extracted metadata. Tests must follow
  [Writing tests that CI can run](#writing-tests-that-ci-can-run).
- **Zebra and Zakura share test binaries.** For Regtest, nextest lists the
  default-feature workspace tests that match `ci-live` and archives their
  binaries. The NU7 burst uses a separate build of the compatibility library
  because selecting that package alone changes the enabled features. Each
  node starts with fresh state. NU8 uses its own fixture build.
- **Rust caches are written from `main` only.** Every `Swatinem/rust-cache`
  step saves only when `github.ref` is `refs/heads/main`. The `ci-pr`
  `test build` job saves the `test` key. Live tests, capability coverage,
  and the parity test archive only read it. The parity binaries use the
  separate `parity` key. Pasta uses a key per backend. The action hashes
  every `CARGO_*` and `RUST*` variable into the key, so all four workflows keep
  identical `CARGO_*` workflow-level variables, including
  `CARGO_PROFILE_DEV_DEBUG` and `CARGO_PROFILE_TEST_DEBUG` set to
  `line-tables-only`.
- **PR and edge builds restore third-party crates from `main`.** BuildKit does
  not export `RUN --mount=type=cache` directories with `--cache-to`, so the
  `buildkit-cargo-cache` composite action moves the Cargo registry, git, and
  target cache mounts of `deploy/Dockerfile` through the Actions cache.
  The restore prefix covers the toolchain and the Dockerfile before the
  workspace copy. The exact key also covers third-party lockfile entries,
  dependency and feature tables, the release profile, and the Cargo build
  stages. Source edits and workspace version bumps reuse the key. After a
  feature change, a prefix match still seeds the build. Cached Linux CI
  builds use the Dockerfile's fixed `SOURCE_DATE_EPOCH` so a new commit
  timestamp does not force RocksDB and other native dependencies to rebuild.
  The binary still records the commit. Archive packaging, edge images, and
  uncached tag builds use the commit timestamp.
  On export, `cargo clean --workspace` removes workspace artifacts from a
  copy of the target directory, leaving the builder's cache intact. On `main`,
  `binary-archives` checks the exact key before starting Buildx. Only a
  miss builds the native Linux target and saves its third-party artifacts.
  The portable x86-64 build uses a separate key and target mount because it
  uses a different CPU baseline and disables Pasta assembly. The nightly
  archive build on `main` saves this key on a miss.
  `build-images` saves the `zinder-build-base` layer
  cache once per platform from `main`, and `edge-images` reads it. The
  workflows that call `docker buildx build` directly run
  `crazy-max/ghaction-github-runtime` first, because the command reaches the
  Actions cache only through the `ACTIONS_*` variables it exports.
  `edge-images` builds through `docker/build-push-action`, which passes them
  itself. `release.yml` builds without either cache.
- **Live and parity Cargo commands use `--locked`**, so a stale lockfile fails
  the job.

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

A maintainer approves a break by labeling the pull request that introduces it
`allow-proto-breaking`. The label accepts every break the pull request
contains, not one finding. Adding or removing the label triggers a fresh
`protocol-contracts` run through the `labeled` and `unlabeled` pull request
events, so the check reads the updated label set. A plain workflow rerun replays
the original webhook payload and does not pick up later label changes. With the
label, the base comparison still lists the breaks but does not fail, and the
published comparison does not run. Before you approve, read that list and
confirm that every entry is intended.

The published comparison matches a finding on three parts: Buf's rule, the
directory of the finding's file, and Buf's finding text. It ignores the file
name and line, so a protobuf message that moves to another file of its package
still matches. The directory keeps the same finding in two packages apart.
Identical findings are counted, so a second copy of a break the base already
has is still reported.

Each comparison applies the breaking rules in
`crates/zinder-proto/buf.release.yaml` from both the pull request and its
base. Relaxing those rules in a pull request therefore cannot hide that pull
request's breaks. The published comparison also applies the rules in the
release archive, so rules relaxed on `main` take effect there only after a
release ships them.

Rules relaxed on `main` stop reporting the breaks they allow in every later
pull request. A change to `buf.release.yaml` therefore needs the
`allow-proto-breaking` label, even when it breaks nothing. The base comparison
fails a pull request that changes the file without the label.

Buf's finding text names a protobuf message by its short name only, without
its package or enclosing message. Two nested messages with the same short name
in one package directory can therefore collide in the published comparison. A
new break in one of them can match a break of the other that the base already
has, and the published comparison then lists the new break as already present.
The base comparison still reports that break, because it compares the two
contracts directly:

- Without the label, the base comparison fails.
- With the label, the base comparison lists the break among those the label
  accepts.

The base comparison misses the break only when the rules of both the base and
the pull request allow it. Relaxing the rules takes a labeled change to
`buf.release.yaml`, and that label accepts the breaks the relaxed rules allow.

On every push to `main`, the `proto-break-audit` job runs
`scripts/check-proto-break-approvals.sh` without a `paths` filter, checking
each first-parent commit of the push even when a later commit restores a
deleted field and leaves no net protocol diff. Pushes to `main` skip
`generated-proto`, `proto-breaking`, and `capability-coverage`, which run on
protocol pull requests and manual dispatches. A commit that breaks its
parent's contract, or changes `buf.release.yaml`, must come from a merged pull
request labeled `allow-proto-breaking`. The check also fails in these cases:

- It cannot resolve the previous `main` commit.
- `main` was force-pushed.
- The previous `main` commit is not on the first-parent history of the pushed
  commit.
- A commit that needs the label belongs to no merged pull request, or to more
  than one.
- A commit's contract does not build, or Buf cannot compare it with its
  parent's.

The check has these limits:

- Each push checks only its own commits. A later push does not report an
  earlier failure again.
- GitHub runs no workflow for a push whose head commit message contains
  `[skip ci]`. A squash merge whose title contains it therefore skips the
  check entirely.

If a break reaches `main` without the label:

- The push check fails on `main`.
- Later pull requests already pass the published comparison, because the
  break is on their base.

Revert the commit. If a maintainer approves the break instead, label its pull
request `allow-proto-breaking` and re-run the failed `proto-break-audit` job.
That job reads pull request labels live through the GitHub API.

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

The test broadcasts a funded spend on each side of NU7 and expects a
version-4 spend after NU7 to be rejected as `UnsupportedTransactionVersion`
(ZIP 2003). It then builds a canonical store and wallet projection from
genesis and checks, against the node, the consensus branch of each spend and
coinbase, every block's tree sizes, tree states at every height, and subtree
roots. Throughout, it reads `GetStandardFee` below NU7, at the last pre-NU7 block, at
the first NU7 block, and after the crossing. At each point it reads wallet
serving through a constructed serving pair and light-wallet serving through the
node source, and requires both to equal the node's own `getstandardfee` reply.
It then checks the fee against the Revision 2 schedule described under
[`GetStandardFee`](../reference/lightwalletd-compatibility.md#getstandardfee),
including the known divergence below NU7. These reads do not cross the gRPC
adapters, which the light-wallet qualification below covers on a chain past
NU7.
On a chain already past NU7 it logs `nu7_activation_already_reached` and passes
without checking anything.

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

Every Regtest test should pass. The `sleep` lets the node back up its whole
chain before the restart. Tests limited to Testnet or Mainnet pass without
running.

This run covers parsing, canonical construction, wallet projection, and
serving reads for version-5 and version-6 blocks before, at, and after NU7.
It includes a transparent-to-Ironwood shielding spend with a real Halo2 proof
(`shielded_outputs_are_indexed_after_mining`). These areas are outside this
run:

- Zakura's Sapling and Orchard pools. A captured fixture covers a Zakura
  Orchard spend; see [Capturing node fixtures](capturing-node-fixtures.md).
- Spends of shielded notes, or a completed subtree. Both nodes report empty
  subtree-root lists.
- Indexer TLS verified against system roots, or rotated certificate files.
- NU7 on Testnet or Mainnet, production capacity, reorgs deeper than the
  reorg window, and restarts of the Zinder runtimes.

Integration tests in
`services/zinder-ingest/tests/integration/node_failover.rs` and
`services/zinder-query/tests/integration/broadcast_failover.rs` cover node
endpoint failover with simulated sources, because the local Regtest nodes do
not peer with each other. `live::broadcast_fallback` needs one Regtest node: it puts a
proxy to the node at `[node]` and the node itself at `[node_fallbacks.1]`,
stops the proxy, and checks that a broadcast moves to the fallback with cause
`node_unreachable`.

On this chain the [wallet handshake gate](#wallet-handshake-gate-at-nu7)
replays wallet client checks at heights 139, 140, and 141, across NU7
activation. Every sampled height is past Ironwood activation, so the gate does
not check the Ironwood transition. Real clients cross NU7 in the lanes under
[Certify a consumer](#certify-a-consumer).

#### NU7 broadcast burst

Start a separate disposable Regtest node with the same activation schedule and
transparent miner address. Mine to height 120 with `scripts/mine-live-regtest.sh`.
Use the live environment from step 3 with the separate node's JSON-RPC address.

```bash
ZINDER_TEST_NU7_BURST=1 cargo nextest run -p zinder-lightwalletd \
  --profile=ci-live --run-ignored=all --no-capture -E 'test(/^live::nu7_burst::/)'
```

The scenario starts both gRPC serving modes on the production listener below
NU7, then mines across the activation. Each mode sends 12 distinct spends for
the first time. Both modes replay the signed transactions with 8, 24, 32, 96,
and 128 independent clients while the transactions are pending and again
after mining. Waves above 24 clients repeat signed transactions. Both modes
talk to the node through a local TCP proxy. Wallet serving also has one
direct fallback to the same node.
A failed tip probe fails the wave. A separate tip probe in each mode must
finish while the proxy holds the node's reply to a resubmission. After mining,
the test stops the proxy and checks that a resubmission through the fallback
returns the transaction id with code 0.

On Zebra, set `ZINDER_TEST_NU7_BURST_REPORT=1` to log the measurements.
Each `nu7_broadcast_burst` log entry reports the mode, phase, client count,
transaction sizes, peak reserved broadcast bytes, byte-budget refusals,
request-receive refusals, node-call slot waits, first-attempt send p50 and
p99 in microseconds, response-code counts, and tip probes. The client times
the gRPC request after opening its connection. The test retries any
receive-refused sends serially after the wave and the advertised pushback.
The fixture uses transparent inputs and outputs, so its
transaction bytes and node validation cost differ from an Orchard-to-Ironwood
migration.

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
4 with the Zinder built from the commit. It runs with the other Regtest jobs:
on node-facing pull requests, nightly, on release changelog pushes, and on
manual Regtest runs. Node-facing changes include every Rust change, the NU8
chain fixture, and the NU8 scripts. The verifier drives ingest, storage, and
every serving surface, so a narrower path filter would miss changes that
break it. On failure the job uploads the verifier's scratch directory as the
`verify-nu8-regtest` artifact.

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

**3. Run the script.** It needs `curl`, `jq`, `xxd`, `python3`, `grpcurl`
(`scripts/install-ci-tool.sh grpcurl` installs the pinned version), and
Docker. It starts
`zinder serve --preset explorer --full-blocks` from an empty data directory
while the node is rewound below NU8, then returns the node's blocks one
post-quantum block at a time. Ingest follows the node across the activation,
and at each step the script compares every post-quantum and script address
the chain uses with the node's `getaddressbalance`, `getaddressutxos`, and
`getaddresstxids`. At the final tip, it compares the RocksDB lightwalletd
balance, unspent-output, and full transaction history replies for PQ
addresses. It also runs the PostgreSQL light-wallet composition against a
throwaway `postgres:17.6-alpine` container. It compares PostgreSQL's forwarded
script address reads, checks its PQ address refusals, and removes the
container on exit. E5 fails when that composition cannot start. Set
`VERIFY_NU8_POSTGRES=0` to skip it and run without Docker. At the final tip it checks
the capability names and contract revision each native service advertises,
`ExplorerQuery.Search` for every compared address, the Cipherscan rich list
and transparent supply breakdown against the node's balances and transparent
pool, and the displaced-block archive against the blocks the node served. The
breakdown needs a wallet endpoint that serves chain value pools. When the
node does not report them, the script reports the breakdown as a documented
gap:

```bash
cargo build -p zinder
ZINDER_NODE__JSON_RPC_ADDR=http://127.0.0.1:48232 \
  ZINDER_NODE__INDEXER_GRPC_ADDR=http://127.0.0.1:48230 \
  scripts/verify-nu8-regtest.sh
```

The script prints one line per outcome from E1 to E16, each `pass`, `fail`,
or `not run`, and exits 1 when any outcome fails. A request that fails, or an
answer the script cannot read, is a mismatch for the check that sent it, never
an empty answer. A `documented gap` line
follows an outcome when the chain exercises a documented limit, such as a
transparent supply breakdown without node value pools; it never fails the run.
Each mismatch prints as it happens and is also written to
`.tmp/verify-nu8-regtest/mismatches.log`, next to `zinder.log`. The node's
and Zinder's answers at each address step are kept under `checkpoints/`.
`scripts/verify-nu8-regtest.sh --help` lists the settings for the binary,
scratch directory, ports, PostgreSQL composition, and timeout.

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

Use the pinned Regtest node and mined chain from [Regtest through NU7](#regtest-through-nu7).
The [light-wallet profile](../reference/configuration.md#light-wallet-profile) serves wallet RPCs with one canonical store and ingest
control. Light-wallet serving checks the writer's canonical fence when admitting
a reader and also requires the writer to attest the reader's upgrade schedule. It uses the node for
transparent balances, UTXOs, address history, transaction submission, and the
recommended fee. Each forwarded read checks that the node holds, on its best
chain, the tip of the reader the request captured. A broadcast checks the
currently served reader instead, and checks again when Zinder serves a new
block during that check. [Served-tip checks](../reference/lightwalletd-compatibility.md#served-tip-checks)
describes how long the schedule evidence is kept and when a broadcast is
refused without being sent.

Use the forwarded read contracts in
[Lightwalletd compatibility](../reference/lightwalletd-compatibility.md#method-behavior)
to check results. A node on another chain fails the tip check.
The node answers UTXO lookups at its own tip and reports that tip, so
light-wallet serving keeps an answer only when every page names the served tip. The
balance is the sum of the unspent outputs the node reports at the served tip,
because `getaddressbalance` does not report the tip it answered at. While the
node is ahead of the served tip, balance and UTXO calls fail, and a retry
succeeds once ingest serves the newer blocks. A balance over more than
100,000 unspent outputs returns `RESOURCE_EXHAUSTED`. Each reread of the last
height of a bounded UTXO request must repeat, in order, every output an
earlier read returned at that height, and must not name an output an earlier
read placed below it. Otherwise the call returns `UNAVAILABLE`.

The node orders UTXOs within a block by position. Light-wallet serving needs every
matching output in the last block of a wallet's request to sort them by wallet
transaction ID. A request can match more than 100,000 outputs across multiple
blocks. Light-wallet serving uses bounded prefixes to finish the last requested
height. A tip change between successful reads returns `UNAVAILABLE`.

In the synthetic cutoff fixture, one height supplies 100,000 outputs and a
later height supplies one more. The node has no ending-height filter, so
light-wallet serving returns `RESOURCE_EXHAUSTED` when it cannot establish wallet
order. On Zebra 8.0.1 and Zakura 1.10.2, each indexed output takes at least
32 bytes. Those 100,000 outputs alone exceed the 2,000,000-byte block limit.

Each light-wallet instance admits one nonempty UTXO request and one
address-history request at a time. Balance requests read the node's UTXOs and
share the UTXO slot. `GetTaddressTxids` and
`GetTaddressTransactions` share the history slot. Each request holds its slot
while it reads from the node and while the client drains the stream. A request
for an occupied slot receives `RESOURCE_EXHAUSTED` and can retry with backoff.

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

The canonical reader serves compact blocks, nullifiers, tree states, and subtree
roots. A subtree-root stream returns roots completed by its starting tip.
It can continue across an append and returns `UNAVAILABLE` if a later page
finds that tip has left the best chain. A writer halt observed by ingest control
closes admission until the publisher verifies the recovered writer's fence.

Both mempool methods use ingest control. If an address-history lookup
exceeds a row or byte limit, light-wallet serving splits it into disjoint height ranges.
Each page is read in order. For each transaction, one verbose node call
obtains its bytes and mined block, then a block-hash lookup checks that the
node still holds the served tip before the wallet receives the row. The stream
also checks the served tip before reporting completion. A replacement returns
`UNAVAILABLE`, bytes that differ from the recorded digest return `DATA_LOSS`,
and cancelling the stream stops further calls. If one
height exceeds the response limit, the stream ends with `RESOURCE_EXHAUSTED`.
With `none`, `GetTransaction` finds the transaction's block in the canonical
store and fetches only its bytes from the node. The node must report the same
block, and the bytes must match the digest ingest recorded for that
transaction, which every blob-retention policy keeps. Other bytes return
`DATA_LOSS`. A transaction the served chain does not mine is looked up in the
ingest mempool, as wallet serving does, even when the node has mined it in a
later block. To exercise local mined-transaction reads, repeat with fresh store
paths. Unset `ZINDER_DEPLOYMENT__PRESET`, set `ZINDER_STORAGE__RAW_BLOB_POLICY=all`
for both binaries, set `ZINDER_INGEST__RUN_OVERRIDES__COVERAGE=wallet-serving`
for ingest, and pass `--serving light-wallet` to compatibility.

Use `GetAddressUtxosStream` when a wallet may receive a large set. The
generated Rust client's default unary decoding limit is 4 MiB. The
100,000-output transport fixture produces a 10,748,600-byte unary response.
The default client streams all rows, and a client configured with a 16 MiB
decoding limit also receives the complete unary response.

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

Testnet uses the same command with a cookie-authenticated node. This example
reads the cookie from a Z3 stack's shared volume:

```bash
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
node's chain volume:

```bash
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
cookie=$(docker run --rm -v z3-mainnet-cookie:/auth:ro alpine cat /auth/.cookie)
ZINDER_TEST_LIVE=1 \
  ZINDER_NETWORK=zcash-mainnet \
  ZINDER_NODE__JSON_RPC_ADDR=http://127.0.0.1:8232 \
  ZINDER_NODE__AUTH__METHOD=basic \
  ZINDER_NODE__AUTH__USERNAME=${cookie%%:*} \
  ZINDER_NODE__AUTH__PASSWORD=${cookie#*:} \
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

`live::lightwalletd_differential` has one test per method: `GetBlock`,
`GetBlockRange`, `GetMempoolTx`, `GetTaddressTxids`,
`GetTaddressTransactions`, `GetTaddressBalance`, `GetTaddressBalanceStream`,
`GetAddressUtxos`, `GetAddressUtxosStream`, and the `GetLightdInfo` network
label and post-quantum capability flags. Each test sends the same requests to
both servers and compares everything a wallet observes: every decoded field,
message order, how a stream ends, and status codes. It logs a `PASS`, `FAIL`,
or `KNOWN` line per case. A failing case names the first unexpected differing
field, such as `Stream.messages[3].vtx[0].pq_vout[1]`. A call that does not
finish within 30 seconds fails its case, keeping the stream messages that
arrived. Each test has a 120-second comparison budget, after which its
remaining calls time out at once so it can report every case. The `ci-live`
profile gives these tests 180 seconds and no retries.

The requests come from the chain the node serves: the blocks around every
upgrade activation, the tip by height and by hash, a future height, ranges
under every pool selection including unknown and invalid pool values, and
malformed addresses. Every Regtest post-quantum lookup string in
`test-vectors/pq_ua_lookup_vectors.json` goes to all six transparent address
methods, including strings at and past the 256-character limit, with expiry or
unknown metadata, and with another network's prefix. On the NU8
chain fixture, the suite also selects blocks by transaction shape: mixed
legacy and post-quantum transactions, post-quantum-only inputs, ZIP 233 NSM
bundles, and lockbox deposits, and queries every fixture address.

`GetMempoolTx` compares a mempool that holds transactions both servers list.
Through NU7 the test signs a spend of a mature output of the parity
transparent address and sends it through Zinder. On the NU8 chain fixture the
mempool holds the version 7 transactions of the fixture's last block, which
the loader leaves pending: a post-quantum-only transaction, a legacy spend
with a post-quantum output, and a ZIP 233 NSM bundle. Exclusion requests are
made from the pending txids.

`KNOWN_DIVERGENCES` in the test source lists each current difference. Each one
is deliberate and names the section of the
[compatibility reference](../reference/lightwalletd-compatibility.md) that
states it. Each entry also lists
the fields its cases may differ in, with how each side's value starts. A case
the entry covers logs `KNOWN` when it differs only in those fields, and
`FAIL` on any other difference. The suite fails when every case of an entry
matches the reference, so a fix removes its entry in the same change, and when
an entry covers no case.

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

On each engine it kills the canonical upgrade partway, checks that the
earlier binary refuses the store and that nothing serves it, and finishes
that upgrade. It then kills the wallet upgrade partway, checks that the
wallet is not rebuilt and that the next run continues from the rows already
copied, and finishes it. On PostgreSQL the new projector must wait for the
wallet step and commit nothing meanwhile. The rehearsal then compares every
new canonical and wallet row with the node, compares wallet reads byte for
byte with those from before the upgrade, and follows new blocks and a reorg.
On RocksDB it also upgrades a store while a separate reader of the earlier
release serves it.

The sample step, `rehearsal_block_summary`, compiles only with
`--cfg zinder_migration_rehearsal`, which the script sets. Never build a
deployment with it. The script needs Docker, `grpcurl`, `jq`, and `psql`,
starts its own Zebra and PostgreSQL containers, and removes them at the end.
Logs stay in `.tmp/rehearsal`. Pass `rocksdb` or `postgres` to run one engine.

The same build declares a sample RocksDB wallet step,
`rehearsal_block_hash_copy`, so the rehearsal projector upgrades the wallet in
place when it starts. The wallet store's unit tests run that step in every
test build. After changing a wallet schema step, the code that runs it, or
wallet store admission, run them:

```bash
cargo nextest run --profile=ci -p zinder-wallet-rocksdb -E 'test(/schema_step/)'
```

They cover a kill at each crash point, a fresh schema 2 build with the same
rows, readers that wait for the step, and a wallet that keeps its rows when the
projector starts on a pending or unfinished step.

The same cfg compiles a sample PostgreSQL wallet step,
`rehearsal_settled_block`, which copies `settled_block_hash` and which that
build's projector fills with it. Run its tests after changing a wallet schema
step, the code that runs it, wallet admission, or the projector's wallet
open path. They need the PostgreSQL test database and their own target
directory, because the cfg rebuilds the workspace. Select them by name: the
rest of the suite builds its stores at schema 1 and fails under the cfg.

```bash
RUSTFLAGS='--cfg zinder_migration_rehearsal' CARGO_TARGET_DIR=target/rehearsal \
  cargo nextest run --all-features --run-ignored=all \
  -p zinder-postgres -p zinder-wallet-projector -p zinder \
  -E 'test(/rehearsal|apply_upgrades/)'
```

The tests interrupt the step between batches and before it finishes, check
that the projector and readers wait and then serve, compare the table with a
fresh build after more blocks and a reorg, and run `zinder migrate apply` on
both stores.

### Stored-format gate

`formats.lock` pins the SHA-256 digest of every v1 stored-format vector under
`crates/zinder-testkit/tests/fixtures/v1/`:

- `store-headers.json`: binary `ZNDRSH01` baseline headers for `canonical`,
  `wallet`, and `materialized-views`.
- `canonical.json`, `canonical.zst`, and `canonical-construction-manifest.v1.json`
  (with random `construction_id` entropy validated as 32 lowercase hex characters
  and normalized for reproducible comparison).
- `wallet.json` and `wallet.zst`, covering nonuniform transaction IDs and
  post-quantum wallet rows.
- `views.json`, `views-manifest.json`, `views.zst`, and one `view-<name>.json`
  per bundled Explorer view consumer.
- `postgres.sql`, `postgres-rows.sql`, `postgres-wallet.sql`,
  `postgres-wallet-rows.sql`, and the cataloged `postgres-*.zseg` segment blobs
  from `pg_dump` (PostgreSQL 18.7).
- `state-bundle.json`, `recovery-archive.json`, and the edge snapshot archive
  (`edge-snapshot.zst`, `manifest.v1.json`, `manifest.v1.sig`).

Run the lock verifier and its self-test locally:

```bash
python3 scripts/test-check-formats.py
python3 scripts/check-formats.py --base origin/main
```

Any change to a pinned vector fails until its format version increments by 1
alongside the preserved previous version, plus a forward migration step (for
`canonical` and `postgres`), a `projection-rebuild` release fragment naming the
projection (for `wallet`, `views`, and `view:*`), or `"upgrade": "rebuild"` in
`formats.lock` (for exported artifacts). `.github/workflows/format-gate.yml`
runs the Python checks, golden format tests, version-skipping `v1 -> v2 -> v3`
upgrade-chain tests, and `--cfg zinder_migration_rehearsal` upgrade tests
against the pinned Regtest v1 stores on RocksDB and PostgreSQL.

#### Pinned Regtest v1 rehearsal measurements

Measured across 5 sequential runs (`n = 5`) on the pinned Regtest v1 fixtures
using `RUSTFLAGS="--cfg zinder_migration_rehearsal"` (`target/rehearsal`,
unoptimized test profile) on `Linux 7.0.0-48-generic x86_64` with
`rustc 1.100.0 (0ef1bc386 2026-11-09)` and ephemeral Docker `postgres:17-alpine`
(PostgreSQL 17.12). Each rehearsal step includes the built-in 5 ms per-row
artificial delay (`ROW_DELAY` on RocksDB; `pg_sleep(0.005)` on PostgreSQL)
intended to let crash tests interrupt upgrades mid-step.

| Store | Fixture rows copied | Rehearsal upgrade (`v1 -> v2`) median (min–max) | Unchanged restart median (min–max) |
| --- | --- | --- | --- |
| RocksDB canonical (`canonical.zst`) | 3 (`block_header`) | 90.63 ms (89.31–91.54 ms) | 0.19 ms (0.17–0.21 ms) |
| RocksDB wallet (`wallet.zst`) | 3 (`block_hash_by_height`) | 26.61 ms (26.57–27.10 ms) | 0.05 ms (0.05–0.06 ms) |
| PostgreSQL 17.12 canonical (`postgres.sql` + `postgres-rows.sql`) | 3 (`block_header`) | 34.06 ms (33.59–35.05 ms) | 8.39 ms (7.80–9.27 ms) |
| PostgreSQL 17.12 wallet (`postgres-wallet.sql` + `postgres-wallet-rows.sql`) | 2 (`settled_block_hash`) | 28.25 ms (26.94–29.43 ms) | 8.05 ms (8.03–8.51 ms) |

These numbers measure only the `upgrade_schema` / `upgrade_*_schema` call to
readiness on the small pinned Regtest store (excluding container startup and
process launch). Production upgrade time scales with row count and disk I/O
without the rehearsal delay.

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

#### Run a paired benchmark campaign

To compare two wallet reader binaries on the same private fixture and check the paired changes against a PR budget, follow [Wallet performance qualification](wallet-performance-qualification.md).

Use `scripts/run-benchmark-campaign.py` to run the same cases against two
prepared targets. It runs the existing benchmark commands in alternating
before/after order and saves their raw reports. Build the clients first, and
start the targets with equivalent data, resource limits, and cache preparation.
Pin the workload to the same network, dataset, and height window. Record each
server's revision or image digest, serving settings, and cache preparation in
the campaign. The runner records client affinity and executable hashes.

For example, save this campaign as `wallet-campaign.json`. Set the binary
paths, endpoint addresses, revisions, and height window for your targets. This
example assumes both Testnet endpoints serve the same history through height
4,600,000. The two cases measure closed-loop block streaming and a classic SDK
sync. Both use four clients.

```json
{
  "environment": {"network": "zcash-testnet", "transport": "loopback h2c"},
  "arms": {
    "before": {"endpoint": "http://127.0.0.1:9067", "cbb_endpoint": "before=http://127.0.0.1:9067", "revision": "BASELINE_SHA"},
    "after": {"endpoint": "http://127.0.0.1:9167", "cbb_endpoint": "after=http://127.0.0.1:9167", "revision": "CANDIDATE_SHA"}
  },
  "cases": {
    "cbb-range": {
      "command": ["cbb", "--endpoint", "{cbb_endpoint}", "--concurrency", "4", "--steps", "10", "--chunk", "100", "--start-height", "4598000", "--tree-every", "0", "--warmup", "0", "--json"],
      "expect": {"/0/total_requests": 40, "/0/errors": 0}
    },
    "classic-sdk": {
      "command": ["zinder-bench", "lightwalletd-wallet-load", "--endpoint", "{endpoint}", "--workload", "classic-sdk", "--wallets", "4", "--from-height", "4580011", "--to-height", "4600000", "--report", "{report}"],
      "expect": {"/wallets_completed": 4, "/wallets_failed": 0, "/incomplete_streams": 0},
      "match": ["/server/chain_name", "/from_height", "/to_height", "/blocks_received", "/bytes_received"]
    }
  }
}
```

```sh
python3 scripts/run-benchmark-campaign.py wallet-campaign.json \
  --output .tmp/wallet-campaign
```

Each command runs in your current directory. A whole argument such as
`{endpoint}` takes its value from the current arm. Use `{report}` for tools
that write their own JSON file. Otherwise the runner reads JSON from standard
output. Pass `{scratch}` when the tool needs an unused path where it can
create a scratch or secondary directory for each run. `expect` checks values
against a known workload contract. `match` checks that values agree across
the two reports in each pair. Both use JSON pointers. For a store case, check
the fixture digest, read range, and output digest. For wallet comparisons
where the expected payload differs, use block counts and the window for
matching and compare payload sizes in the raw reports. To check the same
value in every case and both arms, map report pointers to keys from the
campaign’s `environment` object with `expect_from_environment`.

Add fixture manifests or an explicit CBB tree-height list to the optional
`inputs` array to record their hashes. Each case defaults to four repetitions
in `AB`, `BA`, `BA`, `AB` order. Set `repeats` or `timeout_seconds` at the top
level to override the defaults of four repetitions and 600 seconds per command.
Use credentials configured outside the campaign because its arguments and
reports are saved verbatim.

Read `summary.json` for failed commands, missing reports, and mismatched
fields. Failures preserve their logs and do not stop later pairs. Compare
per-method latency, errors, and work completed from the raw reports. Interpret
RPC, storage, and wallet scanner results in their own units. Use the
dedicated [storage campaign validator](../../deploy/storage-benchmark.md)
for the PostgreSQL qualification contract.

#### Compare first-block and whole-wallet latency

The [Slipstream and Vizor campaign](../../scripts/compact-range-campaign.example.json)
runs 16 simulated wallets per endpoint over Testnet heights 4,624,102 through
4,644,091. The benchmark reads the tip before and after the wallet workload.
Each observation must match the height and hash pinned in `environment`.
For a stacked change, build the baseline from the preceding PR head and the
candidate from the new head. Bind both listeners to the same four physical
cores and use separate cores for the client and writers.
Hold the store contents, serving settings (including the 256 KiB opening),
and build flags constant. Run each profile once on each endpoint to warm
the caches, and exclude those runs from the comparison.
Copy the example to `compact-range-campaign.json` and record the server
revisions, binary hashes, fixture identity, and CPU sets in its `environment`
object. Use the same `zinder-bench` binary with request-identity reporting
for both endpoints. Put it on `PATH` and run the command on
your reserved client cores (8–11 here).

```sh
taskset -c 8-11 python3 scripts/run-benchmark-campaign.py compact-range-campaign.json \
  --output .tmp/compact-range
```

A successful run has eight pairs per profile, 319,840 blocks per endpoint
in each pair, and matching delivered bytes. Both reports must also have the
same `wallet_request_identity_sha256`. Each wallet contributes the ranges,
transaction IDs, and tree states it requested, including repeated attempts.
Wallets can run in any order. Moving a request between wallets can change
their individual completion times, so the comparison checks how the work
was distributed. Slipstream
connection counts can vary between runs and must agree within each pair.
After the runner exits successfully,
calculate each pair's change in `GetBlockRange` first-message p99 and whole-wallet sync p99 separately.
A positive difference means the candidate took longer.

```python
import json
from collections import defaultdict
from pathlib import Path
from statistics import median

output = Path(".tmp/compact-range")


def read_report(run):
    return json.loads((output / run["path"] / "report.json").read_text())


changes = defaultdict(list)
for pair in json.loads((output / "summary.json").read_text()):
    before = read_report(pair["runs"]["baseline"])
    after = read_report(pair["runs"]["candidate"])
    first = [r["rpcs"]["GetBlockRange"]["first_message_seconds"]["p99"] for r in (before, after)]
    sync = [r["wallet_sync_seconds"]["p99"] for r in (before, after)]
    for metric, (old, new) in (("range first", first), ("wallet sync", sync)):
        changes[pair["case"], metric].append(1000 * (new - old))
for (profile, metric), samples in changes.items():
    print(f"{profile} {metric}: {median(samples):+.2f} ms")
```

### Canonical runtime tracer

This runs the unified `zinder` image (invoking `zinder-ingest`) beside an existing Zebra Testnet
node, in a 10-CPU, 10 GiB container with its own disposable volume. It mounts
only the node's cookie, never its chain volume.

```bash
docker build -f deploy/Dockerfile --target zinder \
  -t zinder:canonical-runtime-local .
image_id=$(docker image inspect zinder:canonical-runtime-local --format '{{.Id}}')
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

Build the Zkool evaluator and prepare a loopback lightwalletd fixture using
the [pinned zcash-sync-evals workflow](https://github.com/craftsoldier/zcash-sync-evals/blob/f0928f9fcc2292ea6be6b406d67355108aa61177/.github/workflows/bench.yml).
The workflow records the Zkool revision, corpus checksum, and served height
for each window. The evaluator uses a public test seed and the Mainnet
consensus rules for the frozen corpus.

For the Sapling fixture, run the evaluator against the server capped at
height 1,499,999. Use a scratch path that does not exist and whose parent does.

```sh
python3 scripts/run-zkool-restore.py \
  --binary /path/to/zkool_sync_eval \
  --endpoint http://127.0.0.1:9067 \
  --birthday 1300000 \
  --expected-tip 1499999 \
  --scratch .tmp/zkool-restore
```

The command saves the wallet database and evaluator logs under the scratch
path. It prints JSON only after the evaluator reports the expected tip.
`sync_seconds` measures the restore and synchronization, with database
reporting outside the timed interval. The JSON records the evaluator SHA-256,
which you can require with `--expected-sha256`. When comparing endpoints,
verify that the final height, balances, note count, and history count agree
before comparing timings. Record the evaluator revision and corpus checksum
alongside the reports. This Sapling window exercises a restore with zero
wallet activity.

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

- Stage serialized blocks as hex with `StageBlocksStream` and transactions
  as raw bytes with `StageTransactionsStream`. The latter requires the
  height of the block that will contain each transaction. For URL staging,
  pass `--fixture-origin` for the HTTP(S) origin that serves the fixture
  files, with one hex record per line. The server refuses other origins and
  redirects.
- Register fixtures with `AddTreeState`, `SetSubtreeRoots`, and
  `AddAddressUtxo` after applying the relevant blocks. Reads hide entries
  above the presented tip. Replacing or dropping a block removes the
  fixtures from the orphaned range. Add replacements explicitly.
- `SendTransaction` returns the accepted transaction ID as display-order
  hexadecimal in `errorMessage`. Pending transactions have height zero in
  `GetTransaction` and `GetMempoolStream`. A tip change closes open
  `GetMempoolStream` calls. `GetIncomingTransactions` drains the capture
  queue and returns each transaction with height `u64::MAX`. Set its height
  to the destination block before staging it.
  Start the server with `--reject-broadcasts` to test a wallet's send
  failure path using a valid transaction.
- For browser SDKs, add `--grpc-web-origin http://127.0.0.1:5173` or
  the origin of the browser test page. Use gRPC-Web for wallet reads
  and native gRPC from the test runner for client-streaming fixture setup.
- Keep the listener on loopback where possible. Use
  `--allow-non-loopback` only on an isolated runner network, such as for a
  device emulator that needs a non-loopback bind. Any reachable client can
  change the scenario or shut down the server. Call `Stop` during teardown
  or let the process exit at its deadline.

Darkside exercises wallet behavior against supplied fixtures. Use the live
validator lanes to verify consensus and node compatibility.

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

Choose an unused project name and port range for each run. Ports are loopback
only: base + 32 is node RPC, + 2 is the native query listener, + 67 is lightwalletd,
and + 5 and + 8 are the `zinder-index` and `zinder-serve` ops listeners. Each project owns distinct internal Compose networks and volumes. The node's
peer listener binds container loopback; it has no published peer port. An owned
Python TCP relay exposes only the selected loopback ports. On native Linux the
relay connects to bridge addresses. On Docker Desktop it uses `docker exec` to
connect from inside the fixture's internal network. Both modes accept up to 64
active forwards. The shutdown listener has its own connection limit.
Readiness verifies internal network isolation, absence of a default route, and
an empty peer list.
Two unused /28 subnets are selected from `10.253.0.0/16`, excluding existing
Docker networks and, for direct bridge access, Linux host routes. Set `--subnet-pool` if that range conflicts
with your host. This avoids consuming Docker's large default address pools.
Do not attach unrelated containers to these fixture networks. The unauthenticated RPC can mine only this project's
fresh Regtest chain.

The default node config and mining helper exercise the CI schedule through NU7
and its shielded prefix. Use `--node-config <Regtest TOML>` for a client release's
consensus schedule. The checked-in `deploy/zebra/regtest-nu6-at-one.toml` activates
through NU6.3 at height 1, matching the demonstrated Zingo nakednet release.
`deploy/zebra/regtest-ironwood-at-250.toml` delays NU6.3 to 250, matching the
Zkool release evaluator; pass `--tip 260`. Both leave NU7 unset. Custom configs
use transparent `generate` mining; they do not assert the default helper's
three-pool shielded prefix. Schedule selection belongs to the fixture config,
not wallet names in server runtime. Client adapters still own their wallet's
funding and lifecycle transactions.

Pass `--raw-blob-policy all` for Zallet full-block serving. Every canonical
reader receives the same retention admission expectation. Use a new fixture
when changing retention. To test a built or extracted unified `bin/zinder`
executable with an existing runtime image, add `--bin-dir /absolute/candidate/bin`.
The fixture mounts a copy at `/usr/local/bin/zinder` and records its SHA-256
digest. Both `zinder-index` and `zinder-serve` run that copy as the release
user (`10001:10001`). Both `/healthz` revisions must match `--revision`.
This check establishes executable identity, not release signature provenance.
Verify downloaded archives or images through the release workflow separately.

The fixture verifies the node reached the requested tip before starting Zinder.
It waits for `zinder-index` to build its stores before starting the readers.
The command prints the absolute `ready.json` path only after both `zinder-index`
and `zinder-serve` `/readyz` responses reach the node tip. The receipt includes the actual node activation
map, complete health capabilities and versions, candidate commit, image IDs,
optional binary hashes, endpoints, retention, chain hash, and observation time.
`mine` and `status` refresh it; a failed refresh removes stale readiness.
Startup also saves `ready.initial.json` once. Pin that immutable receipt's SHA256
as a lifecycle harness input. Keep the changing `ready.json` outside pinned
inputs, because mining and status refresh it. Readiness does
not certify a wallet lifecycle.

Startup failure or interruption tears down this project's relay, containers,
networks, and volumes. A random ownership label prevents stale state directories
from controlling a newer instance that reuses the same Compose project name.
`down` removes those resources and readiness but keeps local
configuration and identity files for inspection. A stopped project directory
cannot be reused accidentally: select a new name, or remove that specific
stopped directory under `.tmp/regtest-fixtures/` before a fresh run. Never use
another campaign's project name, store, or ports.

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

Run this Linux check from the repository root with Git, Rust build
prerequisites, Python 3.11.4 or later, Docker Compose, Bash, curl, jq,
iproute2, and a local Docker daemon. The first run may download Rust
dependencies and the pinned container images.

```bash
python3 scripts/wallet-clients/private-lookup/regtest.py
```

The runner prepares the wallet client and builds Zinder from the same
checkout as the publisher. It runs Zinder in a pinned Debian image and
records the Git revision and binary digest. To check a candidate Zinder
image, pass `--image` with its full `--revision`. The candidate must serve
`ChainIndex` at native contract revision 1 or later.

The runner starts an isolated Regtest node, Zinder, the publisher, and a
wallet process. It removes the fixture and wallet data at exit. Use
`--port-base` if the default ports are busy.

The wallet requests shielded compact blocks through lightwalletd and
recovers transparent history and selected transaction details through the
local private information retrieval (PIR) publisher. The check rejects
ordinary address or transaction RPCs during private recovery. The report in
`.tmp/` records expected ledger state, wallet attempts, publisher generations,
and listener counts. Pass `--output` to choose a new report path.

The check exercises the 10,000-record display floor, a spend that arrives
while publication is one block behind, wallet catch-up, a fresh restore,
publisher restart, source outage, and a replacement branch. It checks that
incomplete or unavailable history does not expose a current balance and that
recovered balances and selected display details match the Regtest node.
It also withholds the mined spend's display record while keeping the
remaining 10,000 records available. The same wallet must keep its balance
and history, then show the spend's details when the record returns.

This check uses synthetic funds on a disposable Regtest chain. The result
covers the wallet engine, local publisher, and recorded Zinder build.
Testnet support, production operation, and released wallets need separate
checks.

### Run the private lookup publisher independently

Use this loopback service to test private information retrieval (PIR) for
transparent history and transaction display. It follows the disposable
Regtest chain, including recent blocks. It runs outside the release
workspace and does not change the production coverage in
[ADR-0026](../adrs/0026-private-information-retrieval-sidecar-boundary.md).

Start the [disposable wallet Regtest fixture](#disposable-wallet-regtest-fixtures)
with a Zinder build from this checkout and leave it running. The publisher
uses `ChainIndex`, which requires native contract revision 1 or later.
Use port base 42100 for the loopback addresses below.

The publisher checks the writer's readiness and compares the native query
endpoint's tip hash with the Regtest node's. After a replacement at the same
height, the publisher stays unavailable until the hashes match.

Before running Cargo, prepare the pinned `zakura-pir-client` 0.0.1-rc7
archive. The helper verifies its digest and changes only the test copy's
`rusqlite` dependency to 0.41 for
[RUSTSEC-2026-0459](https://rustsec.org/advisories/RUSTSEC-2026-0459.html).

```bash
python3 scripts/wallet-clients/private-lookup/prepare.py
cargo run --locked \
  --manifest-path scripts/wallet-clients/private-lookup/Cargo.toml \
  --bin zinder-pir-regtest -- \
  --rpc 127.0.0.1:42102 --index-ops 127.0.0.1:42105 \
  --node-rpc 127.0.0.1:42132 --state .tmp/regtest-publisher.sqlite3
```

The publisher reads compact blocks from Zinder, resolves spent outputs, and
serves private history and transaction display on loopback. Check its
`/healthz` and `/readyz` endpoints at `127.0.0.1:19090`. Give each fixture a
separate state file and reuse it to resume after a stop. A reorganization
across sealed history makes the publisher unavailable.

This Regtest check covers transparent activity from height 11 through a tip
of at most 24,000. Shielded-only transactions do not add display records.
Below 10,000 display records, the wallet can recover history but skips
transaction display. An unresolved input or missing mixed-transaction fee
prevents publication. Stop the publisher with Ctrl+C and stop the fixture
when finished.

### Add a local OHTTP relay

Install `protoc`, then add `--ohttp` to the Regtest command to include
compact sync through a local relay and gateway. The first run may also
fetch the pinned relay source and container image.

```bash
python3 scripts/wallet-clients/private-lookup/regtest.py --ohttp
```

The wallet client fetches the tip and compact ranges through the relay. The
runner restores those responses into a fresh wallet and compares its ledger
and display with direct sync. PIR requests still go to the local publisher.
A relay-stop control checks that the next request fails. The relay uses
local HTTP and short-lived keys under private fixture scratch. Cleanup removes
the generated services and keys.

This checks local request routing with one operator. It does not establish
public-network unlinkability, independent relay operation, retrieval of exact
transaction bytes through PIR, or production performance.

### Replay a fixed public Testnet range

Run the first command to capture and replay the sample. The second runs
the same checks from the verified cache. Neither spends funds.

```bash
python3 scripts/wallet-clients/private-lookup/testnet.py
python3 scripts/wallet-clients/private-lookup/testnet.py --offline
```

The capture reads heights 1,834,507 through 1,844,506 from
`testnet.lwd.zfnd.org:443` using system TLS roots. It checks 10,000 linked
blocks, 307 mixed transactions, and 36 earlier transactions used to resolve
inputs against pinned digests. The publisher and wallet run in separate
containers. Only the publisher receives transparent block data. The wallet
uses shielded compact blocks and a local PIR connection. The runner checks
balances and transaction details for six scripts. A seventh spends an
output created before the sample. The wallet must report that spend as
unresolved and withhold the balance. The report is saved under `.tmp/`.

The runner calls `prepare.py` before building. The first run needs access
to the Testnet endpoint, Rust dependencies, and the pinned
runtime image. `--offline` requires the verified capture, build dependencies,
and image to be cached. This sample covers a fixed historical range. It does
not prove complete Testnet recovery, Mainnet behavior, or retrieval of exact
transaction bytes through PIR.

### Follow live Testnet tips

Run this command to check two higher Testnet tips after restarting the publisher.

```bash
python3 scripts/wallet-clients/private-lookup/testnet.py --follow 2
```

The host publisher and wallet scanner connect to
`testnet.lwd.zfnd.org:443`. The wallet container has no network access and
uses a local Unix socket for PIR. The publisher checkpoint remains in
`.tmp/private-lookup-testnet-live/publisher.sqlite`. Only one run can use it
at a time. The publisher verifies the checkpoint under an exclusive lock.
A damaged or locked checkpoint stops the run.

The publisher first holds one block before a known spend. An interruption
can leave a database with no publication or with only that first publication.
In either case, the next run repeats the one-block gap check. Only a later
committed publication lets the runner skip it. The publisher then catches up
to the tip. Each run starts a fresh shielded wallet scan, checks an outage,
and restarts the publisher from its checkpoint.

After restart, `--follow 2` waits for two publications at higher heights.
The wallet scan and publisher must agree on each block hash. Each requested
new tip must arrive within 15 minutes. The report records publications,
wallet scans, source reads, and outage results. Each publication records
the height restored at startup in `checkpoint`, or `null` for a fresh start. Check
`resumed_from_checkpoint` to see whether the run skipped the initial
one-block gap.

The runner checks every wallet's request counts before retrying. An
identifying request, a missing report, or a failed probe ends the run.
If the publisher changes during an outage or an anchor conflict, the
runner saves each wallet's status and counts under `superseded` and
tries the new publication. A scan on a different branch needs a replacement
that rebuilt the disputed height within two publisher polls. An ordinary
tip advance cannot explain a different hash at an earlier height.

This covers six fixed scripts and their known events from the pinned parent
at height 4,723,999 through observed tips. Live recovery keeps script events
when the compact values cannot distinguish a ZIP 233 removal from a
post-quantum transfer. Those transactions have no display summary. A
reorganization across sealed history makes publication unavailable. The
check does not establish complete Testnet wallet coverage, Mainnet behavior,
exact transaction-byte retrieval, or production operation.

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

Start from [the schema v2 manifest example](../../scripts/wallet-lifecycle.example.json).
Replace its paths, SHA-256 pins, endpoint, and adapter arguments. The example
cannot certify without real inputs and an adapter. Run
`python3 scripts/test-wallet-lifecycle.py` for isolated runner contract checks.
Those checks use a test adapter; they do not qualify a real wallet.

The manifest contains `schema_version: 2`, positive `timeout_seconds` per child,
and nonempty named `cases`. Each case identifies `wallet`, `version`, `variant`,
`network`, `implementation` (`app`, `engine`, or `simulated-profile`), `interface`
(`lightwalletd` or `native-wallet-query`), `endpoint`, and boolean
`require_no_fallback`. Use separate cases for Zkool `internal-enabled` and
`external-only`, and for each wallet/version/network/endpoint you intend to
qualify. The gate cannot infer a wallet omitted from the manifest.

`client` contains an absolute executable `path` and `sha256`. `inputs` maps
absolute file paths to required SHA-256 digests. Pin the client, adapter
executable, interpreted adapter source, configuration, activation schedule,
fixture identity, and patches. For a Python adapter, pin both interpreter and
script. Record exact service image digests, source commits, node schedule,
fixture height/hash, and configuration in the pinned fixture manifest. Pin an
immutable readiness snapshot, such as the fixture operator's `ready.initial.json`;
exclude mutable `ready.json` and wallet/node stores. The runner verifies inputs
before and after the case and before each command. Missing or mismatched pins
block execution. Hashes identify supplied inputs; reviewed adapter source and
its receipts must show that the real client used them.

`steps` maps these ordered names to commands: `bootstrap`, `restore`,
`transparent-discovery`, `shielded-discovery`, `send`, `pending`, `mined`,
`scanned`, `restart`, and `resume`. Commands are argv arrays. Whole arguments
`{report}`, `{scratch}`, and `{endpoint}` expand to a fresh JSON report path, a
shared private case directory, and the endpoint. Every command must receive
`{report}` and have a nonempty `expect` map of JSON pointers to domain results.
A counting-only command cannot qualify. Keep the persisted wallet in `{scratch}`
across the lifecycle, and use a separate new database for restore.

A single-process suite may execute once in `prepare` and save individual
observations in `{scratch}` for ordered readers to export. Pin its source and
record actual suite execution order in the fixture manifest. Reader order does
not establish the order of wallet operations. A funded restore may occur after
funding in that suite, provided it recovers existing activity into a genuinely
new, independent wallet database.

Every completed report contains `status: "completed"`, the exact `endpoint`,
boolean `fallback_used`, `assertions_enabled: true`, and
`assertion_mode: "always-on"`, plus domain fields. Always-on checks use explicit
failure paths, such as Python `if`/`raise`, that survive interpreter optimization.
Python `assert` alone is insufficient. An adapter may reject `-O`, but adapters
using explicit checks can run safely with it. A compiled adapter keeps its
checks enabled in the build it measures. These declarations are part of the pinned
adapter contract; the runner cannot establish real observations from an
unreviewed program that fabricates reports.

The following typed objects are required in v2 reports. All fingerprints are
64 lowercase hexadecimal SHA-256 characters; raw keys, seeds, transactions,
and authorization material must never appear in them or in report identifiers.

| Step | Required typed evidence |
| --- | --- |
| `send` | `transaction` with `fingerprint_sha256` and `observation: "submitted"` |
| `pending` | `transaction` with the same fingerprint and `observation: "wallet-pending"` |
| `mined` | `transaction` with the same fingerprint, `observation: "canonical-mined"`, and positive u32 `mined_height` |
| `scanned` | `transaction` with the same fingerprint, `observation: "wallet-scanned"`, and the same `mined_height` |
| `restore` | `restore` with the independent database, wallet, and activity fields below |
| `restart` | `restart_scope` matching the case; process evidence fields below when `process-restart` |
| `resume` | `progress` with u32 `before_height`, greater u32 `after_height`, and `new_block_mined_after_restart: true` |

Compute the transaction fingerprint as SHA-256 of the 32 bytes decoded from the
canonical RPC display transaction ID: `sha256(bytes.fromhex(display_txid))`.
Normalize a wallet's byte order to that display form first. This fingerprint is
not a hash of the full transaction. Obtain each stage independently from the
send outcome, selected wallet pending record, canonical mined response, and
selected scanned wallet record. Node mempool evidence alone cannot establish
wallet pending observation. All four fingerprints and both mined heights must
agree; sanitized linkage is retained in the receipts.

The `restore` object contains `fresh_database: true`, positive integer
`restored_activity_count`, and these fingerprint pairs:

- `source_database_fingerprint_sha256` and `restored_database_fingerprint_sha256`
  must differ. Hash canonical database paths or independent database identifiers.
- `source_wallet_fingerprint_sha256` and `restored_wallet_fingerprint_sha256`
  must agree. Use stable public account/address identity, never a seed or secret.
- `source_activity_fingerprint_sha256` and `restored_activity_fingerprint_sha256`
  must agree. Use the transaction fingerprint of known preexisting wallet activity.

An empty restore or reopening the existing database does not satisfy restore.
The known restored activity may precede the primary send tested later.

`restart_scope` is `process-restart`, `wallet-reopen`, or `unspecified` (default).
The completed restart report must repeat it. For `process-restart`, its `restart`
object contains distinct positive `before_process_id` and `after_process_id`,
and u32 `before_height` and `after_height` with no regression. These identify the
old wallet process and a different process reopening its persisted wallet.
Reopening at the same height is sufficient; a new block need not be scanned
until resume. `resume.progress.before_height` must be at least the reopened
height, and `after_height` must show actual progress on a block mined after
restart. Neither a same-process reopen nor resuming without new progress grants
process-restart lifecycle qualification.

Record endpoint observations in `endpoint_evidence` with `scope`
(`configured`, `process-trace`, or `local-only`), boolean `target_connected`, nonnegative integer
`unexpected_connections`, and, for a process trace, `trace_fingerprint_sha256`.
`local-only` means the operation made no Internet socket connection. Set
`target_connected: false` and `unexpected_connections: 0`; it never supplies a
positive connection observation. For example, an offline wallet list, local
confirmation lookup, or database reopen can use this scope. Missing endpoint
metadata also supplies no positive connection. A case needs at least one
explicit `target_connected: true` observation from a wallet lifecycle step to
qualify its target; fixture preparation or cleanup traffic cannot supply it.
Mixed online and local steps can qualify, while an entirely offline case cannot.

Retain a sanitized trace artifact matching that digest. Distinguish client
traffic from control-node mining connections in the reviewed adapter. Configured
endpoint evidence cannot establish the separate process-trace claim. That
claim requires a trace digest for every step, including a socketless trace for
local-only operations, and at least one observed target connection. A case
cannot qualify its target if fallback is allowed, observed, or contradicted by
unexpected trace connections. `require_no_fallback` must be true.

Other report statuses are `skipped`, `blocked`, `unsupported`, and `no-evidence`;
incomplete reports may add a non-sensitive identifier `reason_code`. Nonzero
exits, timeouts, missing reports, and failed checks become `failed`. Missing
steps become `no-evidence`, and later steps become `blocked`.

Optional `prepare` and `cleanup` use the same command/report/check contract.
Preparation can call the deployment runner for an isolated fixture. Cleanup runs
after partial preparation or execution; it is skipped if no pinned command was
entered. It must tolerate partial state and touch only case-owned resources.
By default cleanup verifies every case input. If teardown can run independently,
set `cleanup.input_paths` to the case input paths it needs, including any files
the teardown program reads indirectly. The runner also checks its executable
and pinned paths passed as command arguments. This lets teardown run if an
unrelated input changes. Qualification checks every case input before and after
cleanup, and an input change fails the case.
Reuse deployment runners and `scripts/mine-live-regtest.sh`; do not stop shared
processes by executable name. Process-group timeouts reuse the benchmark runner.
SIGINT and SIGTERM trigger bounded cleanup. Independently daemonized services
require explicit cleanup. Sends and mining are never retried automatically.

V2 `certified` requires all steps and cleanup to complete, a real app or engine,
linked primary transaction evidence, independent populated restore, target
endpoint policy, different-process reopen, and post-restart progress. Case
receipts expose `workflow_completed`, `transaction_linkage_certified`,
`restore_certified`, `process_restart_certified`, `wallet_reopen_certified`,
`resume_progress_certified`, `target_endpoint_certified`, and
`endpoint_trace_certified` separately. `target_connection_observed` records
whether any lifecycle step explicitly observed the target connection. A receipt
without this field set to true does not independently establish that connection
claim; retain its original runner digest and configured-versus-traced scope. `qualification_problems` names unmet flags.
`endpoint_evidence_scope` is `configured`, `process-trace`, or `unqualified`.

Schema v1 manifests remain accepted for workflow completeness, but cannot
produce a qualification pass in this runner. Historical v1 receipts retain their
original meaning and runner digest; do not reinterpret their `certified` field
as the stronger v2 claim. The gate returns 0 only for complete v2 qualification,
1 for incomplete qualification, 2 for invalid setup, and 130 on interruption.

`summary.json` contains the case matrix, individual `receipt.json` files contain
checks and sanitized typed observations, and `provenance.json` records schema,
manifest and runner digests, source revision, and tracked diff digest. The named
app or engine is the qualification scope; no mobile UI, platform build, or
external certification follows from an engine run. General workflow completeness
and simulated profiles remain separately visible.

Keep credentials outside argv and manifests. Endpoint URLs omit userinfo, query
strings, and fragments. The output directory is private. The runner discards
child stdout/stderr, deletes raw reports and wallet scratch after cleanup, and
retains only assertion names, pass/fail, hashes, heights, process IDs, and endpoint
metadata. Adapters must not put secrets in identifiers or write sensitive files
outside `{scratch}` and `{report}`. Review receipts before sharing them and retain
the manifest privately to reproduce its digest. Historical sync-only evaluations
and paired throughput campaigns remain separate evidence, using
`scripts/run-zkool-restore.py` and `scripts/run-benchmark-campaign.py` respectively.

## Compare wallet correctness across releases

The [wallet coverage baseline](../../scripts/wallet-clients/coverage-v0.22.0.json) records each wallet build, interface, fixture, action, observed RPCs, and wallet assertions. A successful restore can prove persisted history even when its receipt identifies only the endpoint. Field handling requires a wallet observation or an inspection of the pinned consumer. Keep native query and lightwalletd observations under their respective interfaces.

Build the pinned Zingo CLI and Zkool example and generate the Python protobuf
modules using the [client build instructions](../../scripts/wallet-clients/README.md#prerequisites).
Use Linux with `strace`. Install the Python `toml` package in the same venv
for the native ZIT driver and fixture commands. Set `release_tag` to the locally available selected
release tag and `release_sha` to its peeled commit. Set `evidence` to a new
private parent directory and `python_proto` to the generated modules.

For the Testnet checks, serve an isolated, peerless copy of the Zebra, canonical,
and wallet stores at the height and hash in the
[fixture descriptor](../../scripts/wallet-clients/subtree-testnet.json).
Use the selected release's ingest, projector, and lightwalletd binaries. Wait
until all three report the fixture tip. Set `local_wallet_url` to that compat
listener on IPv4 loopback. Each command verifies the running server commit and
chain fence before starting. The public recovery vector has known historical
activity in this window. Keep wallet databases and raw logs private.

The reference Zkool engines have pinned executable digests. For a different build, pass `--client-version VERSION` from its source checkout to the interrupted-stream and reorg commands. Each receipt records the version alongside the executable digest.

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

The first case restores the same wallet into fresh databases and changes only the
completion block hash byte order. Separate controls exercise one-row pagination
and the wallet's error path for an invalid Sapling root. The second case ends a
compact-block stream after 64 delivered blocks, reopens the same Zkool database
in a fresh process, and compares its final transaction history, notes, and pool
balances with an uninterrupted restore. Both cases observe the wallet process's
connections. The Zkool example exposes `testnet-read sync`, `resume`, and
`report` for this check.

To test wallet-visible rollback, use disposable Regtest images and matching
release binaries. The runner creates an isolated fixture, mines an owned
Ironwood coinbase on each side of the fork point, invalidates the later block,
and follows the replacement chain through another process restart. It verifies
the surviving transaction and the removal of the orphan's note and balance.

```bash
"$client_venv/bin/python" scripts/wallet-clients/reorg-zkool.py \
  --engine "$zkool_engine" --engine-sha256 "$engine_sha256" \
  --images "$fixture_images" --bin-dir "$release_bin_dir" \
  --revision "$release_sha" --proto-dir "$python_proto" \
  --port-base 48100 --output "$evidence/reorg"
```

For native stale-view recovery, build the ZIT external driver from
`zcash/integration-tests` at `485e7616f75b176ace08ac359cfd56d40dab951c`
against the selected Zallet checkout. The v0.22.0 baseline used Zallet
`32488c5554e5e0275c3313b2fc06c00e6780746a`. Pin the resulting test executable
and ordinary backend by SHA-256. The driver exposes a barrier before a native
full-block read. The scenario changes the query epoch on its own disposable
fixture, checks that the rejected read leaves scan work pending, then retries
the entire range and verifies persisted canonical block hashes. The test
harness triggers the retry.

```bash
zit_driver=$("$client_venv/bin/python" "$zit_root/qa/rpc-tests/build_zinder_driver.py" \
  --zallet-root "$zallet_root" --build-dir "$zit_build")
"$client_venv/bin/python" scripts/wallet-clients/native-expiry.py \
  --driver "$zit_driver" --driver-sha256 "$zit_driver_sha256" \
  --backend "$zallet_backend" --backend-sha256 "$zallet_backend_sha256" \
  --images "$fixture_images" --bin-dir "$release_bin_dir" \
  --revision "$release_sha" --port-base 48300 --output "$evidence/native-expiry"
```

Collect all eight schema-v2 lifecycle results using one `--lifecycle MANIFEST
SUMMARY READY` argument per run. Supply fresh scenario receipts for the selected
release. The comparator reports missing scenarios, lost calls, and lost wallet
assertions. A focused rerun may legitimately report uncovered scenarios; review
those lines before making a release-wide claim. To compare one family of
scenarios, add `--scenario-prefix zkool-reorg-` to `compare`. Supply existing
release-bound observations with repeated `--observations FILE` arguments.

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

For Vizor, zcash-devtool, and Zally, the [counterparty payment procedure](../../scripts/wallet-clients/payment-roles.md) checks the engine and Zingo in both payment roles, the return spend, and persisted balances. It also shows how to compare the eighteen role observations against a release baseline.

Use the [Zingo and Zallet round-trip procedure](../../scripts/wallet-clients/roundtrip.md) to verify a transfer through lightwalletd and the native query listener on the same chain. The disposable Regtest case controls mining and compares outcomes across independent runs. The live Testnet case can fund one payer through Fauzec and observe the payment through the selected release. Keep its private wallet state for interruption recovery. The [payment recovery cases](../../scripts/wallet-clients/payment-recovery.md) exercise a stopped wallet, a shallow rollback, and a running native wallet reconnecting to its endpoint.

For Zkool’s internal-enabled and external-only profiles and Cake Wallet’s software Zcash engine, run the [two-party payment campaign](../../scripts/wallet-clients/zkool-payment.md). Each profile uses its own NU6.3-at-250 chain and verifies a spend from a note received from Zallet.
