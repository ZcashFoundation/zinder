# Scripts inventory

Every tracked script, harness, fixture helper, and policy asset under `scripts/`, grouped by role. For workflow triggers and test tiers, see [Testing](../docs/runbooks/testing.md) and [Releasing Zinder](../docs/runbooks/releasing.md).

## CI & Policy Gates

| File | Purpose |
| --- | --- |
| [check-agent-docs-budget.py](check-agent-docs-budget.py) | Fails if `AGENTS.md` or `CLAUDE.md` exceeds the 22,000-byte always-on instruction budget |
| [test-agent-docs-budget.py](test-agent-docs-budget.py) | Unit-tests `check-agent-docs-budget.py` against in-budget, boundary, oversized, and missing files |
| [check-crate-file-boundary.py](check-crate-file-boundary.py) | Runs `cargo check --workspace --all-targets --all-features` with JSON messages, reads each reported unit's dep-info, rejects any target that compiled or included another workspace crate's file, and fails when a target was not compiled normally and, with tests, under `cfg(test)` |
| [check-dependency-boundary.py](check-dependency-boundary.py) | Rejects dependency edges that cross the plugin boundary |
| [_rust_hygiene.py](_rust_hygiene.py) | Shared Rust source scanner (`production_lines`, `extract_functions`, and `#[cfg(test)]` filtering) used by repository hygiene checkers |
| [test-rust-hygiene.py](test-rust-hygiene.py) | Unit-tests `_rust_hygiene.py` against `#[cfg(test)]` fields, variants, match arms, `#[cfg(not(test))]`, `where` clauses, and string delimiters |
| [check-storage-rpc-hygiene.py](check-storage-rpc-hygiene.py) | Rejects `try_catch_up` under `plugins/*/src/grpc/`, misleading `"dedicated OS thread"` allows on `spawn_blocking` paths, hardcoded default loopback ports or omitted `[ops]`/`[ingest_control]` sections in role-execution tests, new `ReadOptions::default()`, bare `iterator_cf`, uncached `IteratorMode::Start` scans, `LruCache::peek` in `fn get`, incomplete `WalletTransitionRead` batch overrides, unbounded plugin string caches, and `try_reserve_exact` inside `fn push` |
| [check-transport-hygiene.py](check-transport-hygiene.py) | Rejects non-test `.send_compressed(` outside `response_compression.rs` and generated protos, requires `set_nodelay(true)` on non-test TCP sockets (`bind`, `connect`, `connect_timeout`, `TcpListenerStream::new`, `.accept()`), enforces `serde_json::Value` line-count ratchets, requires `.set_rpc_middleware(` without `.rpc_logger(` on `HttpClientBuilder`, and rejects unbounded `.into_body().collect()` chains |
| [check-read-conformance-selection.py](check-read-conformance-selection.py) | Lists each read conformance lane with the arguments of the `ci-pr` step that runs it, and rejects a shared case an engine lacks, an empty required family, or a case its lane omits or another lane selects |
| [check-native-proto-closure.sh](check-native-proto-closure.sh) | Verifies the native `zinder-proto` descriptor closure has no missing or drifting imports |
| [check-sdk-dependency-requirement.sh](check-sdk-dependency-requirement.sh) | Checks dependency requirements for publishable SDK crates |
| [check-sdk-package-policy.sh](check-sdk-package-policy.sh) | Checks publishable SDK crates against MSRV and package policy. Accepts an existing Cargo metadata file or reads the workspace directly. |
| [check-zcash-upstream-alignment.sh](check-zcash-upstream-alignment.sh) | Checks pinned `zebra-chain`, `librustzcash` crate cohort, and Zebra/Zakura digests |
| [generate-api-artifacts.sh](generate-api-artifacts.sh) | Builds API artifacts and packages the versioned archive when given a release tag |
| [check-api-artifact.sh](check-api-artifact.sh) | Compares an API archive with its source and runs Buf and protoc from a standalone extraction |
| [build-proto-contract.sh](build-proto-contract.sh) | Builds a commit's protobuf contract descriptor and breaking rules in the published contract archive's layout |
| [check-base-proto-compatibility.sh](check-base-proto-compatibility.sh) | Checks a pull request's protobuf contract against its base, failing on a break or a change to the breaking rules unless the pull request is labeled `allow-proto-breaking` |
| [check-proto-breaking.sh](check-proto-breaking.sh) | Reports protobuf breaking changes between two contracts under the breaking rules of both |
| [check-proto-break-approvals.sh](check-proto-break-approvals.sh) | Checks that each first-parent commit of a `main` push that breaks the protobuf contract or changes its breaking rules came from a pull request labeled `allow-proto-breaking` |
| [check-published-proto-compatibility.sh](check-published-proto-compatibility.sh) | Checks protobuf compatibility against the most recently published release and latest stable release carrying the contract archive, reporting only breaks the pull request base does not already have |
| [ci-pr-scope.py](ci-pr-scope.py) | Selects workspace, policy, CPU, packaging, live, parity, and macOS Darkside jobs from the PR or main diff |
| [check-release-qualification.py](check-release-qualification.py) | Confirms successful CI, SDK, and node jobs for the exact release commit before approval |
| [check-public-api.sh](check-public-api.sh) | Runs `cargo-semver-checks` on the published crates against a base revision, and accepts a break only with a `custom.Bump: major` release note |
| [test-check-public-api.sh](test-check-public-api.sh) | Self-tests `check-public-api.sh` YAML `custom.Bump` parsing and exit-code propagation |
| [install-ci-tool.sh](install-ci-tool.sh) | Installs SHA-256 verified prebuilt CI tools pinned in `.github/ci-tools.lock` |
| [regenerate-zinder-proto.sh](regenerate-zinder-proto.sh) | Regenerates (`--write`) or drift-checks (`--check`) `crates/zinder-proto/generated/` |
| [run-postgres-standby-replay.sh](run-postgres-standby-replay.sh) | Starts a streaming hot standby inside a disposable PostgreSQL container, runs the three standby replay tests against it, and always stops and removes it; fails when either database URL is unset, empty, or contains whitespace, or the `ci-postgres` profile does not select exactly those tests |
| [runbook-lint.sh](runbook-lint.sh) | Lints documented test commands and `bash -n` syntax of fenced `bash` blocks in runbooks |
| [test-buildkit-cargo-cache-key.sh](test-buildkit-cargo-cache-key.sh) | Checks that CPU baselines have separate restore prefixes and that dependency, feature, release profile, and build changes invalidate exact cache hits |
| [test-canonical-storage-defaults.py](test-canonical-storage-defaults.py) | Tests canonical storage configuration defaults and `data_dir` path derivation |
| [test-ci-pr-scope.py](test-ci-pr-scope.py) | Checks selection against merge commits, shallow checkouts, release preparation, and main pushes |
| [test-release-qualification.py](test-release-qualification.py) | Tests release qualification with simulated workflow runs, attempts, and job results |
| [test-runtime-images.sh](test-runtime-images.sh) | Builds and smoke-tests a native Linux image from source or a verified binary export, then checks personal Compose |
| [test-changelog.sh](test-changelog.sh) | Self-tests changelog fragment validation and release prep scripts |
| [test-deployment-admission.sh](test-deployment-admission.sh) | Self-tests deployment admission checks against passing and failing deployment fixtures |
| [test-pir-replica.py](test-pir-replica.py) | Checks replica resource limits, shard assignment, readiness, and encrypted probe selection offline |
| [test-lightwalletd-nginx.mjs](test-lightwalletd-nginx.mjs) | Tests the NGINX wallet edge over HTTP/2 with Node.js and Docker |
| [test-native-systemd-config.sh](test-native-systemd-config.sh) | Checks that the shipped native systemd configuration uses distinct loopback listeners |
| [test-native-systemd-regtest.sh](test-native-systemd-regtest.sh) | Installs a GNU/Linux archive on a disposable systemd host and probes its services against the CI Regtest chain |
| [test-crate-file-boundary.py](test-crate-file-boundary.py) | Builds a scratch workspace under `.tmp/` that includes another crate's files and checks that `check-crate-file-boundary.py` rejects each read |
| [test-dependency-boundary.py](test-dependency-boundary.py) | Plants an edge that breaks each boundary rule and checks that `check-dependency-boundary.py` rejects it |
| [test-storage-rpc-hygiene.py](test-storage-rpc-hygiene.py) | Unit-tests `check-storage-rpc-hygiene.py` against passing and failing storage, `ReadOptions`, LRU, `WalletTransitionRead`, cache, `push`, blocking-pool, and role-execution test fixtures |
| [test-transport-hygiene.py](test-transport-hygiene.py) | Unit-tests `check-transport-hygiene.py` against passing and failing compression, `TCP_NODELAY`, `serde_json::Value` ratchet, `HttpClientBuilder` middleware, and bounded HTTP body fixtures |
| [test-install-ci-tool.sh](test-install-ci-tool.sh) | Self-tests `install-ci-tool.sh` checksum verification and download failures |
| [test-lthash16-backends.sh](test-lthash16-backends.sh) | Verifies `lthash16` backend equivalence across feature flags |
| [test-personal-compose.sh](test-personal-compose.sh) | Checks that the personal Compose stack indexes new Regtest blocks after Zebra and Zinder restart independently |
| [test-mutations.sh](test-mutations.sh) | Selects the critical storage and parser contracts for weekly mutation testing. Pass `--list` to inspect the mutants locally. |
| [test-nextest-selectors.sh](test-nextest-selectors.sh) | Verifies `.config/nextest.toml` profile selectors and test tier filters, and runs `check-read-conformance-selection.py` on the listed tests with two negative controls |
| [test-read-conformance-selection.py](test-read-conformance-selection.py) | Checks that `check-read-conformance-selection.py` rejects missing, misrouted, and unscoped cases, and lanes it cannot list from the workflow |
| [test-base-proto-compatibility.sh](test-base-proto-compatibility.sh) | Tests `check-base-proto-compatibility.sh` on fixture contracts built with Buf, with and without the label |
| [test-proto-break-approvals.sh](test-proto-break-approvals.sh) | Tests `check-proto-break-approvals.sh` on a fixture Git history with Buf and a fake `gh` |
| [test-published-proto-compatibility.sh](test-published-proto-compatibility.sh) | Tests `check-published-proto-compatibility.sh` with Buf and a fake `gh` |
| [test-runbook-lint.sh](test-runbook-lint.sh) | Tests Bash syntax checks for top-level fences and fences inside numbered steps |
| [test-workflow-action-pins.sh](test-workflow-action-pins.sh) | Verifies every external GitHub Action under `.github/` is pinned to a full commit SHA |
| [validate-changelog.sh](validate-changelog.sh) | Checks fragments, the PR waiver, generated hotfix notes, and release sections |
| [validate-deployment-admission.sh](validate-deployment-admission.sh) | Static policy gate validating deployment classes and Compose, Kubernetes, Prometheus, NGINX ops-budget, and release-packaging contracts |
| [verify-published-sdk.sh](verify-published-sdk.sh) | Smoke-tests published `zinder-core`, `zinder-proto`, and `zinder-client` crates |
| [verify-sdk-packages.sh](verify-sdk-packages.sh) | Packages and offline-verifies workspace SDK crates via `cargo package`, and runs `check-dependency-boundary.py` |

## Documentation site

See [Publish the documentation](publishing-the-docs-site.md) for a local preview and the publication process.

| File | Purpose |
| --- | --- |
| [check-docs-nav.sh](check-docs-nav.sh) | Checks that the book lists every tracked chapter. mdBook reads the contents and the 404 page separately. |
| [check-docs-names.sh](check-docs-names.sh) | Checks that each capability named in Markdown, and each method on an existing service, is in the source. It doesn't catch a misspelled service. Skips changelogs and release notes. |
| [build-docs-site.sh](build-docs-site.sh) | Builds the landing page and mdBook in a temporary directory, then checks the output paths |
| [stage-docs-site.py](stage-docs-site.py) | Copies public, tracked sources, adds a Markdown copy of each page, and resolves links to repository files |
| [docs-site-cards/index.mjs](docs-site-cards/index.mjs) | Builds the sitemap, plus a share image, description, and social tags for each public page |
| [check-docs-links.sh](check-docs-links.sh) | Checks local links and fragments in the built site with lychee, including Markdown copies, `llms.txt`, and the sitemap |
| [test-docs-site.sh](test-docs-site.sh) | Exercises the build, private file exclusions, and manifest in a temporary checkout |
| [docs-site-manifest.py](docs-site-manifest.py) | Records the source run, destination, and digest of each asset for publication |
| [verify-docs-deploy.sh](verify-docs-deploy.sh) | Checks the landing page, book, Markdown copies, `llms.txt`, sitemap, link previews, deep links, response headers, and 404 page over HTTP |

## Release Build, SBOM & Provenance

| File | Purpose |
| --- | --- |
| [build-release-binary-archive.sh](build-release-binary-archive.sh) | Builds reproducible Linux and macOS binary archives containing `bin/zinder` and checksums |
| [check-release-binary-archive.sh](check-release-binary-archive.sh) | Verifies release binary archive layout, checksums, and binary execution checks |
| [check-release-image-evidence.sh](check-release-image-evidence.sh) | Validates container image manifest, digest, and admission evidence |
| [check-release-sbom.sh](check-release-sbom.sh) | Validates generated SPDX/CycloneDX SBOM artifacts for releases |
| [extract-release-notes.sh](extract-release-notes.sh) | Extracts a tag's full Changie section from `CHANGELOG.md` |
| [find-github-release.sh](find-github-release.sh) | Looks up existing GitHub releases and asset metadata by tag |
| [generate-release-sbom.sh](generate-release-sbom.sh) | Generates release SBOM artifacts for binaries and container images |
| [install-release-gh.sh](install-release-gh.sh) | Installs pinned `gh` CLI tooling for release workflows |
| [package-release-images.sh](package-release-images.sh) | Packages and manifests `ghcr.io/zcashfoundation/zinder` OCI release images |
| [prepare-changelog-release.sh](prepare-changelog-release.sh) | Batches pending fragments and starts an editable draft of the operator notes |
| [render-release-notes.py](render-release-notes.py) | Checks the [operator notes](../docs/runbooks/releasing.md#write-the-operator-notes) against the archive and renders the GitHub release |
| [release-binary-platform.sh](release-binary-platform.sh) | Resolves release platform names, CPU baselines, and native library metadata for the archive scripts |
| [release-binary-version.sh](release-binary-version.sh) | Requires a release binary's `--version` output to name the release version and full commit, for the archive and image checks |
| [render-personal-compose.sh](render-personal-compose.sh) | Renders the release Compose asset with both images pinned by digest |
| [resolve-release-image-manifest.sh](resolve-release-image-manifest.sh) | Resolves `deploy/release-images.json` into concrete image build matrix entries |
| [test-github-release-lookup.sh](test-github-release-lookup.sh) | Unit-tests `find-github-release.sh` |
| [test-release-binary-archive.sh](test-release-binary-archive.sh) | Unit-tests `build-release-binary-archive.sh` and `check-release-binary-archive.sh` |
| [test-release-binary-version.sh](test-release-binary-version.sh) | Runs the archive check and `package-release-images.sh check` against a Docker stand-in to test the shared version and commit check |
| [test-release-image-publication.sh](test-release-image-publication.sh) | Tests release image publication manifest resolution and verification logic |
| [test-release-sbom.sh](test-release-sbom.sh) | Unit-tests release SBOM generation and checks |
| [test-release-tag.sh](test-release-tag.sh) | Unit-tests `validate-release-tag.sh` |
| [validate-release-tag.sh](validate-release-tag.sh) | Validates SemVer release tag syntax, branch/commit lineage, and changelog state |
| [verify-release-image-attestations.sh](verify-release-image-attestations.sh) | Verifies Cosign signatures and SLSA build provenance attestations on published OCI images |

## Observability & Live Certification

| File | Purpose |
| --- | --- |
| [capture-zakura-shielded-fixtures.sh](capture-zakura-shielded-fixtures.sh) | Captures deterministic shielded Regtest fixtures from a live Zakura node |
| [generate-live-indexer-tls.sh](generate-live-indexer-tls.sh) | Generates ephemeral local TLS certificates for live node/indexer testing |
| [load-nu8-regtest-chain.sh](load-nu8-regtest-chain.sh) | Loads the NU8 Regtest chain fixture into a fresh node on its schedule, replaying the transactions from NU8 onward at their original heights, optionally leaving the last block's transactions pending |
| [rehearse-schema-migration.sh](rehearse-schema-migration.sh) | Upgrades a real Regtest store and its wallet through sample schema steps on RocksDB and PostgreSQL, killing each partway, and checks the result against the node |
| [mine-live-regtest.sh](mine-live-regtest.sh) | Advances blocks on a live Regtest Zebra or Zakura stack |
| [start-parity-zinder.sh](start-parity-zinder.sh) | Builds fixed-fence Zinder stores at a Regtest node's tip and starts ingest and the compat server for the `parity-compat` workflow |
| [observability-smoke.sh](observability-smoke.sh) | Smoke-tests Prometheus scrape targets, Grafana dashboards, and alert rules |
| [prepare-wallet-tls-smoke.py](prepare-wallet-tls-smoke.py) | Prepares local NGINX TLS config and smoke checks for wallet endpoints |
| [report-publication-delay.py](report-publication-delay.py) | Measures block-tip to served-epoch publication delay across streams and readers |
| [run-wallet-lifecycle.py](run-wallet-lifecycle.py) | Drives automated wallet sync and spend lifecycle scenarios against Zinder |
| [test-container-resource-evidence.sh](test-container-resource-evidence.sh) | Tests container resource-usage evidence capture and threshold validation |
| [test-metric-names.py](test-metric-names.py) | Verifies Prometheus metric names match documented rules and exporter contracts |
| [test-observability-rules.py](test-observability-rules.py) | Lints Prometheus alert and recording rule definitions under `observability/` |
| [test-observability-smoke-safety.sh](test-observability-smoke-safety.sh) | Tests `observability-smoke.sh` cleanup and safety guards |
| [test-publication-delay.py](test-publication-delay.py) | Unit-tests `report-publication-delay.py` |
| [test-verify-nu8-regtest.sh](test-verify-nu8-regtest.sh) | Tests that `verify-nu8-regtest.sh` defaults to ports outside Linux's ephemeral range, removes its PostgreSQL container even after a failed `docker run`, reads no `ZINDER_` setting that its Zinder processes would refuse, sends node and gRPC requests longer than one command-line argument, keeps every block range, outpoint batch, and page within the limit its method enforces, reads every page of each paged answer, passes each check on populated and empty answers that match the node, fails each check on a read that fails, an answer it cannot read, or an answer that lists an entry twice or lists one the node does not have, and reports a post-quantum output the Explorer omits |
| [test-wallet-lifecycle.py](test-wallet-lifecycle.py) | Unit-tests `run-wallet-lifecycle.py` |
| [trace-wallet-endpoint.py](trace-wallet-endpoint.py) | Captures diagnostic gRPC/HTTP traces against a live wallet endpoint |
| [verify-nu8-regtest.sh](verify-nu8-regtest.sh) | Starts Zinder against an NU8 Regtest node and compares its answers with the node's, one line per NU8 outcome |
| [verify-wallet-tls.sh](verify-wallet-tls.sh) | Checks local TLS trust, ALPN, and wallet RPCs against a frozen reader |
| [wallet-lifecycle.example.json](wallet-lifecycle.example.json) | Example lifecycle scenario manifest for `run-wallet-lifecycle.py` |

## Benchmarks & Chain Fixtures

### Top-level benchmark & fixture runners

| File | Purpose |
| --- | --- |
| [compact-range-campaign.example.json](compact-range-campaign.example.json) | Example campaign manifest for compact-range benchmark runs |
| [compare-benchmark-campaign.py](compare-benchmark-campaign.py) | Compares candidate and baseline benchmark campaigns against regression thresholds |
| [compare-wallet-readers.py](compare-wallet-readers.py) | Runs paired reader performance comparisons against frozen Testnet oracle endpoints |
| [regtest-fixture-relay.py](regtest-fixture-relay.py) | Relays and controls Regtest node state during reproducible wallet certification runs |
| [regtest-fixture.py](regtest-fixture.py) | Brings up disposable Regtest fixture nodes and Zinder runtimes for testing |
| [run-benchmark-campaign.py](run-benchmark-campaign.py) | Orchestrates storage benchmark campaigns (`zinder-bench`) and writes campaign artifacts |
| [run-rocksdb-storage-lifecycle.sh](run-rocksdb-storage-lifecycle.sh) | Executes RocksDB compaction, recovery, and space-lifecycle qualification probes |
| [test-benchmark-campaign.py](test-benchmark-campaign.py) | Unit-tests `run-benchmark-campaign.py` |
| [test-cbb-interop-report.sh](test-cbb-interop-report.sh) | Unit-tests CBB interop benchmark report checks |
| [test-compare-benchmark-campaign.py](test-compare-benchmark-campaign.py) | Unit-tests `compare-benchmark-campaign.py` |
| [test-light-wallet-qualification.sh](test-light-wallet-qualification.sh) | Tests light-wallet qualification report checks |
| [test-mainnet-fixture.py](test-mainnet-fixture.py) | Unit-tests `scripts/mainnet-fixture/` manifest schema and helpers |
| [test-regtest-fixture.py](test-regtest-fixture.py) | Unit-tests `regtest-fixture.py` |
| [test-storage-benchmark-campaign-validator.sh](test-storage-benchmark-campaign-validator.sh) | Unit-tests `validate-storage-benchmark-campaign.sh` and the RocksDB lifecycle report validator |
| [test-wallet-reader-comparison.py](test-wallet-reader-comparison.py) | Unit-tests `compare-wallet-readers.py` |
| [validate-cbb-interop-report.sh](validate-cbb-interop-report.sh) | Validates CBB interop benchmark report schema and invariants |
| [validate-rocksdb-storage-lifecycle-report.sh](validate-rocksdb-storage-lifecycle-report.sh) | Validates RocksDB storage lifecycle qualification reports |
| [validate-storage-benchmark-campaign.sh](validate-storage-benchmark-campaign.sh) | Validates PostgreSQL and RocksDB storage benchmark campaign reports and ledgers before admission decisions |

### Wallet reader benchmark presets & oracles (`scripts/benchmarks/wallet-reader/`)

- [archives.sha256](benchmarks/wallet-reader/archives.sha256): pinned SHA-256 digests for frozen wallet reader qualification archives
- [boundary-oracle.json](benchmarks/wallet-reader/boundary-oracle.json): boundary-range oracle fixture queries
- [covered-oracle.json](benchmarks/wallet-reader/covered-oracle.json): covered-range oracle fixture queries
- [frontier-oracle.json](benchmarks/wallet-reader/frontier-oracle.json): tip-frontier oracle fixture queries
- [historical_control-oracle.json](benchmarks/wallet-reader/historical_control-oracle.json): historical-control oracle fixture queries
- [managed-testnet.json](benchmarks/wallet-reader/managed-testnet.json): benchmark target manifest for managed Testnet endpoints
- [policy.json](benchmarks/wallet-reader/policy.json): latency and regression admission thresholds for `compare-wallet-readers.py`
- [standalone-testnet.json](benchmarks/wallet-reader/standalone-testnet.json): benchmark target manifest for standalone Testnet runs

### Mainnet benchmark fixture (`scripts/mainnet-fixture/`)

See [Restoring the Mainnet benchmark fixture](../docs/runbooks/mainnet-benchmark-fixture.md) for host lifecycle and GCP snapshot procedures.

- **Control & schema:**
  - [build-stage.sh](mainnet-fixture/build-stage.sh): packages Zinder role binaries, the pinned Zebra binary, tools (`jq`, `grpcurl`), guest scripts, and protocol files into a stage tarball (and optionally uploads it to GCS)
  - [fixture.schema.json](mainnet-fixture/fixture.schema.json): JSON Schema for signed Mainnet fixture receipts and manifests
  - [restore-fixture.sh](mainnet-fixture/restore-fixture.sh): launches and restores a benchmark guest VM from the frozen Mainnet disk image
- **Guest scripts & unit configs (`scripts/mainnet-fixture/guest/`):**
  - [archive-sha256sums.py](mainnet-fixture/guest/archive-sha256sums.py): hashes sealed archive trees for receipt verification
  - [fixture-gate.py](mainnet-fixture/guest/fixture-gate.py): checks guest fixture invariants against `fixture.schema.json`
  - [hash-tree.sh](mainnet-fixture/guest/hash-tree.sh): computes directory digest manifests inside the guest
  - [measure.sh](mainnet-fixture/guest/measure.sh): collects CPU, memory, and disk measurements during benchmark runs
  - [objstore.sh](mainnet-fixture/guest/objstore.sh): object-storage helper for staging and reading Mainnet fixture artifacts
  - [offhost-download.sh](mainnet-fixture/guest/offhost-download.sh): pulls benchmark inputs or snapshots from off-host object storage
  - [offhost-upload.sh](mainnet-fixture/guest/offhost-upload.sh): uploads benchmark receipts and artifacts to off-host storage
  - [outcome.sh](mainnet-fixture/guest/outcome.sh): gathers run metrics and emits structured guest outcome JSON
  - [restore-guest.sh](mainnet-fixture/guest/restore-guest.sh): mounts disks, sets up Zebra/Zinder services, and restores guest state
  - [route-check.py](mainnet-fixture/guest/route-check.py): verifies network routing and endpoint reachability in the guest harness
  - [route_proof.py](mainnet-fixture/guest/route_proof.py): proves request routing isolation across guest benchmark endpoints
  - [rusage.py](mainnet-fixture/guest/rusage.py): captures process resource-usage summaries
  - [space-sampler.sh](mainnet-fixture/guest/space-sampler.sh): samples disk space usage during store construction and compaction
  - [stack.sh](mainnet-fixture/guest/stack.sh): starts, stops, and inspects Zebra and Zinder processes on the guest VM
  - [wallet-sample.sh](mainnet-fixture/guest/wallet-sample.sh): runs representative wallet sync probes against the restored fixture
  - [writer-status.sh](mainnet-fixture/guest/writer-status.sh): polls writer construction progress on the guest VM
  - [zebrad.toml](mainnet-fixture/guest/zebrad.toml): guest Zebra configuration template
  - [zfx-zebrad.service](mainnet-fixture/guest/zfx-zebrad.service): systemd unit template for the fixture Zebra daemon
- **Checked-in fixture testdata (`scripts/mainnet-fixture/testdata/`):**
  - [fixture-905dac4e-signed-history-6cd01968.json](mainnet-fixture/testdata/fixture-905dac4e-signed-history-6cd01968.json): pinned signed-history variant fixture manifest
  - [fixture-905dac4e-signed-history.json](mainnet-fixture/testdata/fixture-905dac4e-signed-history.json): pinned Mainnet signed-history fixture manifest
  - [guest-outcome-fx490-m2.json](mainnet-fixture/testdata/guest-outcome-fx490-m2.json): reference guest benchmark outcome receipt
  - [guest-receipt-476-zfx476-d.json](mainnet-fixture/testdata/guest-receipt-476-zfx476-d.json): reference fixture build receipt

## Wallet Client Certification & Matrix (`scripts/wallet-clients/`)

### Top-level certification runners & GitHub Action

| File | Purpose |
| --- | --- |
| [release-wallet-images.json](release-wallet-images.json) | Pinned client/test container images for release wallet qualification |
| [release-wallet-roundtrip.md](release-wallet-roundtrip.md) | Procedures and pass rules for multi-wallet release roundtrip qualification |
| [release-wallet-roundtrip.py](release-wallet-roundtrip.py) | Executes release roundtrip qualification suites across certified wallets |
| [release-wallet-summary.py](release-wallet-summary.py) | Summarizes wallet certification matrix results for release checks |
| [release-wallet-tests.py](release-wallet-tests.py) | Runs automated release checks configured by `release-wallet-images.json` |
| [run-wallet-roundtrip-regtest.py](run-wallet-roundtrip-regtest.py) | Runs local multi-wallet send/receive roundtrip certification against Regtest |
| [run-wallet-roundtrip.py](run-wallet-roundtrip.py) | Runs multi-wallet send/receive roundtrip verification against Testnet/Regtest |
| [run-zkool-restore.py](run-zkool-restore.py) | Exercises Zkool restore and rescan behavior against Zinder |
| [release-wallet-action/action.yml](release-wallet-action/action.yml) | Composite GitHub Action encapsulating wallet certification runs |

### Wallet certification docs & baseline fixtures (`scripts/wallet-clients/`)

- [README.md](wallet-clients/README.md): overview, preconditions, and usage for wallet client qualification harnesses
- [OHTTP Regtest checks](wallet-clients/ohttp/README.md#run-the-isolated-route) verify blocks, deadlines, and broadcasts through the relay simulator and gateway. Add `--load` to compare pooled and unpooled requests.
- [mobile-qualification.md](wallet-clients/mobile-qualification.md): qualification steps for signed Android and iOS wallet builds, such as ZODL
- [cake-regtest.md](wallet-clients/cake-regtest.md): Cake Wallet Regtest payment harness usage
- [payment-recovery.md](wallet-clients/payment-recovery.md): payment recovery matrix contract and scenarios
- [payment-roles.md](wallet-clients/payment-roles.md): sender/receiver role assignment matrix specification
- [roundtrip.md](wallet-clients/roundtrip.md): multi-wallet send/receive roundtrip harness documentation
- [subtree.md](wallet-clients/subtree.md): subtree-index parity verification documentation
- [transport-payment.md](wallet-clients/transport-payment.md): gRPC / gRPC-Web / TLS transport payment test documentation
- [vizor.md](wallet-clients/vizor.md): Vizor wallet certification guide
- [zkool-payment.md](wallet-clients/zkool-payment.md): Zkool payment matrix harness guide
- [coverage-v0.22.0.json](wallet-clients/coverage-v0.22.0.json): historical baseline coverage matrix for wallet client certification
- [subtree-testnet.json](wallet-clients/subtree-testnet.json): Testnet subtree root reference data

Run the [private lookup Regtest](wallet-clients/private-lookup/regtest.py)
to check transparent recovery, transaction display, publisher recovery, and
reorg handling on a disposable chain. Add `--build-publisher` to build only
the [standalone publisher](../docs/runbooks/testing.md#run-the-private-lookup-publisher-independently)
and print its path.
Add `--ohttp` to include compact sync through a local relay and gateway.
PIR still uses the local publisher.

Run the [fixed Testnet sample](../docs/runbooks/testing.md#replay-a-fixed-public-testnet-range)
or check two higher tips with `python3 scripts/wallet-clients/private-lookup/testnet.py --follow 2`.
See the [live Testnet instructions](../docs/runbooks/testing.md#follow-live-testnet-tips)
for checkpoint behavior and coverage limits.

### Matrix orchestration, coverage & protocol harnesses (`scripts/wallet-clients/`)

- **Matrix & shared fixtures:**
  - [audit-wallet-roundtrip.py](wallet-clients/audit-wallet-roundtrip.py): audits roundtrip evidence bundles for completeness
  - [counterparty_builds.py](wallet-clients/counterparty_builds.py): resolves counterparty wallet build specs for matrix runs
  - [coverage.py](wallet-clients/coverage.py): computes and validates wallet certification coverage matrices
  - [coverage_counterparty_roles.py](wallet-clients/coverage_counterparty_roles.py): checks counterparty role coverage across certified clients
  - [coverage_evidence.py](wallet-clients/coverage_evidence.py): parses and verifies structured evidence bundles from test runs
  - [coverage_payment_recovery.py](wallet-clients/coverage_payment_recovery.py): checks payment-recovery coverage rules
  - [coverage_roundtrip.py](wallet-clients/coverage_roundtrip.py): aggregates roundtrip certification outcomes into coverage reports
  - [coverage_test.py](wallet-clients/coverage_test.py): unit tests for core coverage matrix logic
  - [coverage_zkool_payments.py](wallet-clients/coverage_zkool_payments.py): checks Zkool payment matrix coverage rules
  - [make-manifest.py](wallet-clients/make-manifest.py): builds JSON run manifests for multi-wallet certification runs
  - [roundtrip_fixture.py](wallet-clients/roundtrip_fixture.py): Regtest/Testnet chain fixture helpers for roundtrip certification
  - [roundtrip_wallets.py](wallet-clients/roundtrip_wallets.py): wallet driver registry and adapters for roundtrip runs
  - [wait-serving-fence.py](wallet-clients/wait-serving-fence.py): polls `/readyz` / `ServerInfo` until a target chain height fence is served
  - [wallet_fixture.py](wallet-clients/wallet_fixture.py): shared wallet funding, setup, and state helpers
- **Protocol & behavior checks:**
  - [lightwalletd-identity.py](wallet-clients/lightwalletd-identity.py): checks `GetLightdInfo` / server identity parity between Zinder and lightwalletd
  - [native-anchor.py](wallet-clients/native-anchor.py): checks anchor/tree-state selection behavior across native wallet scenarios
  - [native-expiry.py](wallet-clients/native-expiry.py): tests expiry-height transaction handling and rejection diagnostics
  - [payment-recovery.py](wallet-clients/payment-recovery.py): runs interrupted-sync and reorg payment recovery scenarios
  - [payment-recovery-test.py](wallet-clients/payment-recovery-test.py): tests payment-recovery scenario selection and validation
  - [payment-roles.py](wallet-clients/payment-roles.py): runs parameterized sender/receiver payment role suites
  - [subtree-ab.py](wallet-clients/subtree-ab.py): compares `GetSubtreeRoots` outputs across A/B endpoints
  - [subtree-test.py](wallet-clients/subtree-test.py): unit/integration checks for subtree verification helpers
  - [subtree_proxy.py](wallet-clients/subtree_proxy.py): local diagnostic proxy used by subtree fault-injection tests
  - [transport-payment.py](wallet-clients/transport-payment.py): executes payment verification across gRPC, gRPC-Web, and TLS transports
  - [transport-payment-test.py](wallet-clients/transport-payment-test.py): tests `transport-payment.py` CLI and checks

### Client-specific drivers & unit tests (`scripts/wallet-clients/`)

- **Cake, devtool, Vizor, Zally, Zingo & Zkool harnesses:**
  - [build-vizor-regtest.py](wallet-clients/build-vizor-regtest.py): builds Vizor Regtest client harness binaries
  - [vizor-manifest.py](wallet-clients/vizor-manifest.py): generates Vizor certification test manifests
  - [vizor-payment.py](wallet-clients/vizor-payment.py) / [vizor-payment.rs](wallet-clients/vizor-payment.rs): Python wrapper and Rust driver for Vizor payment tests
  - [vizor-regtest.py](wallet-clients/vizor-regtest.py) / [vizor-regtest.rs](wallet-clients/vizor-regtest.rs): Python wrapper and Rust driver for Vizor Regtest runs
  - [cake-manifest.py](wallet-clients/cake-manifest.py): generates Cake Wallet certification manifests
  - [cake-payment.py](wallet-clients/cake-payment.py): drives Cake payment certification flows
  - [cake-regtest.py](wallet-clients/cake-regtest.py): drives Cake Wallet Regtest scenarios
  - [devtool-payment.py](wallet-clients/devtool-payment.py): executes librustzcash devtool payment flows against Zinder
  - [devtool-regtest.py](wallet-clients/devtool-regtest.py): drives devtool Regtest initialization and sync checks
  - [run-devtool-regtest.py](wallet-clients/run-devtool-regtest.py): end-to-end runner for devtool Regtest scenarios
  - [zally-payment.py](wallet-clients/zally-payment.py) / [zally-payment.rs](wallet-clients/zally-payment.rs): Python wrapper and Rust driver for Zally payment checks
  - [zingo-payment.py](wallet-clients/zingo-payment.py): drives Zingo CLI payment verification flows
  - [zingo-regtest.py](wallet-clients/zingo-regtest.py): drives Zingo Regtest scenarios
  - [interrupted-zkool.py](wallet-clients/interrupted-zkool.py): tests Zkool sync interruption and recovery
  - [reorg-zkool.py](wallet-clients/reorg-zkool.py): tests Zkool handling under chain reorganizations
  - [zkool-payment-matrix.py](wallet-clients/zkool-payment-matrix.py): runs Zkool multi-pool payment matrix checks
  - [zkool-payment.py](wallet-clients/zkool-payment.py) / [zkool-payment.rs](wallet-clients/zkool-payment.rs): Python wrapper and Rust driver for Zkool payments
  - [zkool-regtest.py](wallet-clients/zkool-regtest.py) / [zkool-regtest.rs](wallet-clients/zkool-regtest.rs): Python wrapper and Rust driver for Zkool Regtest suites
- **Python unit tests for certification harnesses:**
  - [test-audit-wallet-roundtrip.py](wallet-clients/test-audit-wallet-roundtrip.py): tests `audit-wallet-roundtrip.py`
  - [test-coverage-counterparty-roles.py](wallet-clients/test-coverage-counterparty-roles.py): tests counterparty role coverage checks
  - [test-coverage-evidence.py](wallet-clients/test-coverage-evidence.py): tests evidence parsing and verification
  - [test-coverage-payment-recovery.py](wallet-clients/test-coverage-payment-recovery.py): tests payment-recovery coverage rules
  - [test-coverage-zkool-payments.py](wallet-clients/test-coverage-zkool-payments.py): tests Zkool payment coverage rules
  - [test-devtool-endpoint-identity.py](wallet-clients/test-devtool-endpoint-identity.py): tests devtool endpoint identity checks
  - [test-payment-roles.py](wallet-clients/test-payment-roles.py): tests `payment-roles.py`
  - [test-roundtrip-regtest-command.py](wallet-clients/test-roundtrip-regtest-command.py): tests Regtest roundtrip command assembly
  - [test-roundtrip-wallets.py](wallet-clients/test-roundtrip-wallets.py): tests `roundtrip_wallets.py`
  - [test-wallet-fixture.py](wallet-clients/test-wallet-fixture.py): tests `wallet_fixture.py`
  - [test-wallet-roundtrip.py](wallet-clients/test-wallet-roundtrip.py): tests top-level roundtrip helpers
  - [test-zally-payment.py](wallet-clients/test-zally-payment.py): tests `zally-payment.py`
  - [test-zkool-payment-matrix.py](wallet-clients/test-zkool-payment-matrix.py): tests `zkool-payment-matrix.py`
