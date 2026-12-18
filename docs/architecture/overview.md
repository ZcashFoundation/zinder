# How Zinder works

A Zcash node validates blocks. Zinder reads those blocks once and builds an index that many wallets, applications, and explorers can query.

## What Zinder does

Zinder follows a Zebra or Zakura archive node. It stores compact blocks and other public data that wallets need to sync. Keys, note scanning, and shielded balances stay in the wallet. See [how other indexers handle these requests](../reference/indexer-comparison.md).

### Logical architecture & presets

On a single host, [choose a preset](../runbooks/deploying.md#step-1-choose-a-preset) for the clients you serve. All three use the same chain index. The `light-wallet` preset asks the node for transparent address history. The other two keep that history locally.

![With RocksDB, light-wallet serves lightwalletd, wallet adds local address indexes and native queries, and explorer adds explorer queries and analytics.](index-flow.svg)

### Storage topologies

| Where you run Zinder | How readers get the data |
| --- | --- |
| On one host with `rocksdb` | The writers and readers share a disk or a Kubernetes `ReadWriteOnce` volume. All three presets work here. |
| Across hosts with `postgres` | One writer updates PostgreSQL and puts settled blocks in object storage. New readers can start in other regions without building another index. |

The Foundation uses [stateless readers](../runbooks/deploying.md#stateless-readers-on-postgresql) for its public lightwalletd service. On PostgreSQL, `light-wallet` also supports `ChainIndex` for private deployments. The `explorer` preset serves only canonical `ExplorerQuery` reads. The `wallet` preset serves the native `WalletIndex` from a PostgreSQL wallet projection, pending the [ADR-0004](../adrs/0004-storage-and-deployment-topologies.md) benchmark certification. lightwalletd wallet serving, explorer analytics, and Cipherscan still require RocksDB.

See [deployment examples](../../deploy/README.md), [host sizing](../runbooks/deploying.md#step-3-size-your-host), and [the storage decision](../adrs/0004-storage-and-deployment-topologies.md).

## From a block to a wallet response

Follow a block through the `wallet` preset on RocksDB. Each reader finishes a request against the same snapshot it started with, even if a new block arrives.

1. `zinder-ingest` fetches a new block from the node through `zinder-source`,
   which turns node responses into typed values.
2. Ingest builds the block's canonical records, such as its compact block and
   tree checkpoint. It writes them in one atomic batch together with a new
   chain snapshot and a chain event that describes the change. A reorg works
   the same way: one batch replaces the displaced blocks.
3. `zinder-projector` reads the new chain event and applies it to the wallet
   store in one atomic batch. The wallet store records which canonical event it
   has reached.
4. `zinder-query` and `zinder-compat-lightwalletd` each catch their read-only
   copies of both stores up. They check that the canonical and wallet copies
   have reached the same chain event, then switch new requests to that pair.
5. A wallet request reads from the pair that was current when the request
   started. The response contains data from one chain snapshot only.

[Chain ingestion](chain-ingestion.md) explains steps 1 and 2 in detail, and the
[wallet data plane](wallet-data-plane.md) explains steps 4 and 5.

For the smaller `light-wallet` preset, see [Deployment profiles](../reference/configuration.md#deployment-profiles).

## Runtimes and stores

The `zinder` binary runs one or more roles. A role is a process with a specific job, such as following the node or serving a wallet request.

- `zinder serve` runs the writers and readers for a preset. It reports health, readiness, and metrics on port `9108`.
- `zinder index` runs the writers. Pair it with `zinder serve --readers-only` to run the readers separately, as in the [two-container Compose example](../../deploy/docker-compose.yml).
- `zinder run <role>` starts one role directly.

Each RocksDB store has one writer. Other roles read it through a read-only secondary on the same filesystem.

| Role | What it does | Writes | Reads | Presets |
| --- | --- | --- | --- | --- |
| `zinder-ingest` | Follows the node, builds the canonical index, handles reorgs, tracks the mempool, and serves a private control API | Canonical store | Node JSON-RPC, and optionally Indexer gRPC ([node source boundary](node-source-boundary.md)) | All |
| `zinder-projector` | Builds and follows the wallet store from canonical chain events | Wallet store (RocksDB primary or `[wallet.postgres]` schema) | Canonical store and ingest control (on RocksDB); canonical PostgreSQL schema and segment store (on PostgreSQL) | `wallet`, `explorer` (RocksDB); `wallet` on PostgreSQL |
| `zinder-materializer` | Builds and follows the Explorer views from canonical blocks and chain events | Materialized-view store | Canonical store, ingest control for the writer's phase | `explorer` |
| `zinder-query` | Serves the native `ChainIndex` and `WalletIndex` gRPC services on one listener and broadcasts transactions | Nothing | Canonical and wallet stores, ingest control, node for broadcast (on `postgres`, the canonical store with the writer's mempool tables, the optional wallet store, and the node, serving `ChainIndex` alone or `ChainIndex` and `WalletIndex` when a wallet is configured) | `wallet`, `explorer`, and `light-wallet` on `postgres` |
| `zinder-compat-lightwalletd` | Serves the lightwalletd `CompactTxStreamer` protocol | Nothing | Canonical store and ingest control (plus wallet store and optional node in `wallet`/`explorer`; node forwarding in `light-wallet`) | All |
| `zinder-explorer` | Serves `ExplorerQuery` for block explorers | Nothing | Canonical secondary store, optional materialized-view store, optional `ChainIndex`, optional `[node]` for tip observation | `explorer` (or standalone) |
| `zinder-compat-cipherscan` | Serves Cipherscan-compatible REST and WebSocket endpoints | Nothing | `ExplorerQuery` and `ChainIndex` | `explorer` (or standalone) |

`zinder-query`, `zinder-compat-lightwalletd`, and `zinder-explorer` also serve gRPC-Web on the same listener, with CORS for configured [browser origins](../reference/configuration.md#browser-access).

The three stores have different jobs.

- The **canonical store** records block headers, compact blocks,
  commitment tree checkpoints and subtree roots, transaction locations, the
  ordered chain event history, and mempool events.
- The **wallet store** indexes transparent addresses and tracks unspent outputs,
  spent outputs, address history, and balances. It is derived entirely from the
  canonical store and can be rebuilt from it.
- The **materialized-view store** holds optional explorer aggregates, built by
  `zinder-materializer`. It is rebuildable and isolated from wallet storage, so it never blocks wallet data reads when run separately.

### Core and bundled roles

- **Core roles** build and serve the index. They include `zinder-ingest`, `zinder-projector`, and `zinder-query`.
- **Bundled roles** adapt the index for lightwalletd, Explorer, and Cipherscan clients. They include the materializer, which builds Explorer views.

If a role exits, its supervisor either restarts that role or shuts down the group. The behavior depends on which roles share a supervisor.

- A core role's exit drains every role, and the supervisor exits non-zero, so the orchestrator restarts the deployment.
- `zinder-explorer`, `zinder-compat-cipherscan`, and `zinder-compat-lightwalletd` fail alone when `zinder-query` runs beside them. The supervisor withdraws the role's capabilities from `/healthz`, keeps every other role running, and restarts the role.
- Without `zinder-query`, one of these roles is the deployment's only reader, as `zinder-explorer` is under `zinder serve` on PostgreSQL and `zinder-compat-lightwalletd` is in the `light-wallet` preset. Its exit drains every role.
- The materializer always fails alone, and the supervisor restarts it. The Explorer keeps serving its canonical methods without the views.

The supervisor restarts a role that fails alone after 1 second, then doubles the delay for each further failure in a row: 2, 4, 8, and 16 seconds. After 5 restarts in a row, it stops restarting the role. A run that lasts 5 minutes ends the row, so the next failure restarts after 1 second again. A role that waits to restart reports `state: "restarting"` in the supervisor's `/readyz`, and a role that stopped restarting reports `state: "exited"` with the reason.

The supervisor’s [readiness check](../reference/readiness.md#supervisor-endpoint-zinder-serve--zinder-index) waits for every role that can stop the group. It also waits for lightwalletd wherever it runs. If that role runs out of restarts, the supervisor exits so the orchestrator can replace the deployment.

Other readers can restart while wallets keep syncing. When routing explorer traffic, check `zinder_supervisor_role_ready` and `zinder_supervisor_role_restarts_total` for the specific port. The wallet endpoint can be ready before Explorer and Cipherscan start listening.

The [role registry](../../services/zinder/src/roles.rs) defines each role’s name, tier, entry point, startup gate, exit policy, readiness rule, and configuration. To add a role, register it there, define its configuration in [role wiring](../../services/zinder/src/config/role_wiring.rs), add a `RoleSection` if needed, and select the presets that launch it.

## Consistent reads

Ingest publishes the chain as a sequence of complete snapshots called chain
epochs (`ChainEpoch`), so a reader sees the previous epoch or the new one,
never half of a write. Native clients can pin related calls to one epoch with
its visible tip (`at_visible_tip`). See [Wallet data plane](wallet-data-plane.md#how-reads-stay-consistent)
for native reads and [Lightwalletd compatibility](../reference/lightwalletd-compatibility.md#method-behavior)
for the view checks on forwarded reads.

## What stays in the wallet

Zinder owns facts that are the same for every caller at a given chain epoch.
The wallet owns everything that depends on keys, accounts, or the user.

| Zinder owns | The wallet owns |
| --- | --- |
| Compact blocks, tree states, and subtree roots | Seed phrases, spending keys, and viewing keys |
| Transparent address outputs, history, and balances | Trial decryption and shielded balances |
| Transaction lookup and broadcast | Accounts, birthdays, and sync progress |
| Mempool snapshots and events | Transaction construction, proving, and signing |
| Chain events, capabilities, and freshness | Labels, address books, and user policy |

No Zinder API uses a viewing key. The wallet scans compact blocks locally, as
it does with lightwalletd, so Zinder does not learn which shielded notes are
the wallet's.

## Crates

| Crate | Purpose |
| --- | --- |
| `zinder-core` | Chain vocabulary shared by every crate, such as `ChainEpoch`, `BlockHeight`, and `Network`. Published. |
| `zinder-proto` | Protocol schemas and checked-in generated code, including the vendored lightwalletd schemas (`grpc` feature enabled by default; pure `prost` types and `wire` helpers compile under `--no-default-features`). Published. |
| `zinder-client` | Remote-first Rust SDK for `zinder-query`. Published. |
| `zinder-canonical-facts` | Canonical block facts, their digests, and the replay encoding that carries them between stores. |
| `zinder-source` | Node adapters (`NodeSource`), node auth, and broadcast. The only path for node data. |
| `zinder-segments` | Sans-I/O settled segment codecs (`ZSHRNG02`, `ZSTSUP01`, `ZSBLKB01`), byte-interval planners, SHA-256 authenticators, and portable `SegmentCatalog` (`wasm32`-compatible under `--no-default-features`). |
| `zinder-store` | Canonical RocksDB store, epoch-bound readers, chain events, segment file and `fs-verity` I/O, and resource budgets. |
| `zinder-wallet-projection` | Wallet store keys, values, projection rules, and the `LtHash16` commitment to the unspent set, independent of the storage engine. |
| `zinder-wallet-rocksdb` | Wallet store construction, following, and secondaries on RocksDB. |
| `zinder-materialized-views` | Materialized-view store and the explorer view consumers. |
| `zinder-rocksdb-bulk-load` | SST file construction for bulk loads. |
| `zinder-runtime` | Shared configuration loader, `/healthz`, `/readyz`, and `/metrics`, readiness, and the public gRPC listener. |
| `zinder-testkit` | Test fixtures for chains, stores, and nodes. |

`services/zinder` builds the unified `zinder` binary and `ghcr.io/zcashfoundation/zinder` OCI image covering every serving and indexing preset (`serve`, `index`, `run`, `snapshot`, `backup`, `config`, and `healthcheck`). Each runtime above also remains its own crate under `services/` (including `zinder-compat-cipherscan`), and `zinder-bench` is the benchmark harness. The [public interfaces](public-interfaces.md) page owns naming and API rules.

## Where a new capability belongs

Answer these questions in order. The first "yes" decides.

1. **Does it need a key, or depend on which user asks?** It belongs in the
   wallet, not in Zinder.
2. **Is it a new fact from the node?** Add it to `zinder-source` as a typed
   value first. Ingest then turns it into a stored record.
3. **Can it be computed at request time from one epoch's existing records?**
   Compute it in the query runtime. Do not add storage.
4. **Is it a block-level chain fact that several consumers need, with its own
   lookup key and reorg behavior?** Add a canonical record in `zinder-store`,
   written by ingest. A canonical layout change raises the store's schema
   version, and existing stores must be rebuilt.
5. **Is it an index that wallets need for correctness, such as a lookup by
   address?** Add it to the wallet projection (`zinder-wallet-projection` and
   `zinder-wallet-rocksdb`), with projector build and follow support, and
   expose it through a `WalletIndex` method behind a capability.
6. **Is it an aggregate for explorers or analytics that can be rebuilt?** Add a
   `MaterializedViewConsumer` in `zinder-materialized-views`.
7. **Is it another product's protocol shape?** Translate native facts in a
   compatibility adapter. An adapter does not define new facts.

## Rules reviewers enforce

- **One writer per store.** Ingest is the only canonical writer, the
  projector is the only wallet writer, and the materializer is the only
  materialized-view writer. Readers open secondaries and never write, repair,
  or upgrade a store.
- **Node data enters only through `zinder-source`.** A test fails if node
  transport is built outside `zinder-source` or `zinder-runtime`. A query
  handler never fetches missing indexed history from the node.
- **Storage types stay private.** `zinder-store` keeps RocksDB handles, column
  families, and write batches private. Public domain crates do not expose
  `rocksdb`, `tonic::Status`, or other transport errors.
- **One epoch per response.** A response that combines canonical and wallet
  data comes from one admitted pair of store copies.
- **Stores fail closed.** A store with an unknown schema or a different network
  is refused and must be rebuilt, never reinterpreted. Ingest raises a store's
  reorg window in place when the configured window is larger. Lowering the
  window requires a rebuild. See
  [storage backend](storage-backend.md#schema-admission).
- **Wire encoding has one home.** Byte-order conversions and capability strings
  live in the `wire` modules of `zinder-core` and `zinder-proto`, and tests
  reject duplicates. See
  [wire conventions](public-interfaces.md#wire-conventions).
- **Dependencies follow tiers.** Every workspace package is published, core,
  a core service (ingest, projector, query), a bundled integration (lightwalletd,
  Cipherscan, or Explorer with its views and materializer), the `zinder`
  composition root, or a tool (`zinder-bench`, `zinder-proto-codegen`,
  `zinder-testkit`). Across normal and build dependencies, optional and
  target-specific ones included:
  - published crates depend only on published crates;
  - core code never depends on an integration;
  - an integration depends only on published and core crates, on
    `zinder-query`'s serving API, and on its own product's crates;
  - only `zinder` composes roles, so no package other than a tool depends
    on a core service or on `zinder`, apart from an integration's use of
    `zinder-query`;
  - a tool may depend on any package, and nothing depends on a tool outside
    its tests.

  `scripts/check-dependency-boundary.py` holds the tier table and enforces
  these rules over the dependency graph. It does not read source code.
  `scripts/check-crate-file-boundary.py` closes the edge the graph cannot
  show: from the compiler's dep-info, it rejects any crate that compiles or
  includes another crate's file, so shared test fixtures live in
  `zinder-testkit`.
- **Explorer state is never required for wallet serving.**
