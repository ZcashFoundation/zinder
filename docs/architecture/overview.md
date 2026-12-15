# How Zinder works

This page explains how Zinder is put together: its processes, its stores, and
how a block becomes a wallet response. Read it after the
[README](../../README.md) if you know Zcash but are new to Zinder.

## What Zinder does

Zinder reads blocks from a Zebra or Zakura archive node, indexes them once, and
stores the result on disk. It then serves that one stored view to many
consumers at the same time: wallets that speak the lightwalletd protocol,
native clients, and optional explorers. Each consumer reads the same index
instead of building its own.

Zinder serves public chain data. Keys, note scanning, and balances of shielded
funds stay in the wallet. For how Zinder compares with Zebra, Zakura, Go
lightwalletd, and other indexers, see the
[indexer comparison](../reference/indexer-comparison.md).

## Runtimes and stores

Operators run the unified `zinder` binary (`services/zinder`):

- `zinder serve [--preset <light-wallet|wallet|explorer>]`: supervises the selected role processes in one container or host process, exposing T=0 `/healthz`, `/readyz`, and aggregated `/metrics` on `:9108`. Adding `--readers-only` runs only serving readers against an existing writer.
- `zinder index [--preset <light-wallet|wallet|explorer>]`: runs the canonical writer (and the projector for `wallet` and `explorer`, plus the materializer for `explorer`) cleanly separated from reader processes, as in the two-container [Docker Compose deployment](../../deploy/docker-compose.yml).
- `zinder run <role>`: invokes an individual role process directly (`ingest`, `projector`, `materializer`, `query`, `compat-lightwalletd`, `explorer`, or `compat-cipherscan`).
- `zinder snapshot` and `zinder backup`: export and restore edge snapshots and private backups ([Backups and edge snapshots](../runbooks/private-backups.md)).
- `zinder config <print|validate>`: prints or validates the effective configuration across the active roles.
- `zinder healthcheck`: probes the `/healthz` or `/readyz` endpoint for container health checks ([Container healthcheck](../reference/readiness.md#container-healthcheck)).
- `zinder pir check` compares an [independent PIR service](../runbooks/private-wallet-lookup.md) with a lightwalletd endpoint. It reads public coverage metadata without starting a serving role.
- `zinder dev darkside`: runs a scriptable in-memory test server for wallet SDKs ([Run Darkside in wallet SDK CI](../runbooks/testing.md#run-darkside-in-wallet-sdk-ci)).

Inside those presets, Zinder separates storage writes from reads cleanly. A deployment keeps the RocksDB stores its runtimes need on one host filesystem. Each store has exactly one writer, and every other runtime opens it read-only as a RocksDB secondary.

| Role | What it does | Writes | Reads | Presets |
| --- | --- | --- | --- | --- |
| `zinder-ingest` | Follows the node, builds the canonical index, handles reorgs, tracks the mempool, and serves a private control API | Canonical store | Node JSON-RPC, and optionally Indexer gRPC ([node source boundary](node-source-boundary.md)) | All |
| `zinder-projector` | Builds and follows the wallet store from canonical chain events | Wallet store (RocksDB primary or `[wallet.postgres]` schema) | Canonical store and ingest control (on RocksDB); canonical PostgreSQL schema and segment store (on PostgreSQL) | `wallet`, `explorer` (RocksDB); `zinder run projector` (PostgreSQL) |
| `zinder-materializer` | Builds and follows the Explorer views from canonical blocks and chain events | Materialized-view store | Canonical store, ingest control for the writer's phase | `explorer` |
| `zinder-query` | Serves the native `ChainIndex` and `WalletIndex` gRPC services on one listener and broadcasts transactions | Nothing | Canonical and wallet stores, ingest control, node for broadcast (on `postgres`, the canonical store with the writer's mempool tables, the optional wallet store, and the node, serving `ChainIndex` alone or `ChainIndex` and `WalletIndex` when configured) | `wallet`, `explorer`, and `light-wallet` on `postgres` |
| `zinder-compat-lightwalletd` | Serves the lightwalletd `CompactTxStreamer` protocol | Nothing | Canonical store and ingest control (plus wallet store and optional node in `wallet`/`explorer`; node forwarding in `light-wallet`) | All |
| `zinder-explorer` | Serves `ExplorerQuery` for block explorers | Nothing | Canonical secondary store, optional materialized-view store, optional `ChainIndex`, optional `[node]` for tip observation | `explorer` (or standalone) |
| `zinder-compat-cipherscan` | Serves Cipherscan-compatible REST and WebSocket endpoints | Nothing | `ExplorerQuery` and `ChainIndex` | `explorer` (or standalone) |

`zinder-query`, `zinder-compat-lightwalletd`, and `zinder-explorer` also serve gRPC-Web on the same listener, with CORS for configured [browser origins](../reference/configuration.md#browser-access).

The three stores hold different things:

- The **canonical store** holds chain truth: block headers, compact blocks,
  commitment tree checkpoints and subtree roots, transaction locations, the
  ordered chain event history, and mempool events.
- The **wallet store** holds transparent address indexes: unspent outputs,
  spent outputs, address history, and balances. It is derived entirely from the
  canonical store and can be rebuilt from it.
- The **materialized-view store** holds optional explorer aggregates, built by
  `zinder-materializer`. It is rebuildable and isolated from wallet storage, so it never blocks wallet data reads when run separately.

### Core and bundled roles

The roles form two tiers:

- **Core roles** build and serve the wallet index: `zinder-ingest`, `zinder-projector`, and `zinder-query`.
- **Bundled roles** adapt that index for other consumers: `zinder-compat-lightwalletd`, `zinder-explorer`, `zinder-compat-cipherscan`, and `zinder-materializer`, which builds the Explorer's views.

Each role also has an exit policy. Under a unified supervisor (`zinder serve` or `zinder index`), the policy and the roles the preset launches decide what the role's exit takes down:

- A core role's exit drains every role, and the supervisor exits non-zero, so the orchestrator restarts the deployment.
- `zinder-explorer`, `zinder-compat-cipherscan`, and `zinder-compat-lightwalletd` fail alone when `zinder-query` runs beside them. The supervisor withdraws the role's capabilities from `/healthz`, keeps every other role running, and restarts the role.
- Without `zinder-query`, one of these roles is the deployment's only reader, as `zinder-explorer` is under `zinder serve` on PostgreSQL and `zinder-compat-lightwalletd` is in the `light-wallet` preset. Its exit drains every role.
- The materializer always fails alone, and the supervisor restarts it. The Explorer keeps serving its canonical methods without the views.

The supervisor restarts a role that fails alone after 1 second, then doubles the delay for each further failure in a row: 2, 4, 8, and 16 seconds. After 5 restarts in a row, it stops restarting the role. A run that lasts 5 minutes ends the row, so the next failure restarts after 1 second again. A role that waits to restart reports `state: "restarting"` in the supervisor's `/readyz`, and a role that stopped restarting reports `state: "exited"` with the reason.

The supervisor's `/readyz` waits for every role whose exit drains every role, and for `zinder-compat-lightwalletd` wherever it runs ([Supervisor endpoint](../reference/readiness.md#supervisor-endpoint-zinder-serve--zinder-index)). Deployments route the lightwalletd port behind `/readyz`, so the deployment leaves rotation while lightwalletd compatibility restarts. If it stops restarting, the supervisor drains every role and exits non-zero, so the orchestrator restarts the deployment instead of keeping it out of rotation for good. Any other role that fails alone never holds `/readyz`, so a fault in that role never takes the wallet listeners out of rotation. In the `explorer` preset, `/readyz` can therefore report ready before the Explorer and Cipherscan listen, and while they restart. Watch `zinder_supervisor_role_ready` and `zinder_supervisor_role_restarts_total` for each role whose port you route to.

One table in `services/zinder/src/roles.rs` defines every role: its name, service name, tier, entry point, startup gate, exit policy, readiness rule, and configuration. The configuration columns name the role sections the role reads, the gRPC endpoints it serves to and calls on the roles beside it, how the supervisor validates its configuration, and the function in `services/zinder/src/config/role_wiring.rs` that cuts its configuration from the shared one. A new bundled role adds one row and that function, a `RoleSection` for its own configuration section, if it has one, and its place in the presets that launch it.

### Logical architecture & presets

```mermaid
flowchart LR
    Node["Zebra 7.3.0 or Zakura 1.9.1 node"] --> Ingest["zinder index / ingest role"]
    Ingest --> Canonical[("Canonical RocksDB")]
    Canonical --> Projector["zinder-projector"]
    Canonical -. explorer preset .-> Materializer["zinder-materializer"]
    Materializer --> Views[("Materialized Views RocksDB")]
    Projector --> Wallet[("Wallet RocksDB")]
    Canonical --> Query["ChainIndex + WalletIndex (:9102)"]
    Wallet --> Query
    Canonical --> Compat["CompactTxStreamer (:9067)"]
    Wallet -. wallet or explorer preset .-> Compat
    Canonical --> Explorer["ExplorerQuery (:9068)"]
    Views -.-> Explorer
    Query -.-> Explorer
    Explorer --> Cipherscan["Cipherscan REST (:9070)"]
    Query --> Cipherscan
    Wallets["Light, Browser, and Native Wallets"] --> Compat
    Wallets --> Query
    Explorers["Block Explorers and UIs"] --> Explorer
    Explorers --> Cipherscan
```

### Storage topologies

Each deployment uses one storage topology ([ADR-0004](../adrs/0004-storage-and-deployment-topologies.md)).

- **`rocksdb`** runs every runtime against stores on one host or `ReadWriteOnce` persistent volume, because a RocksDB secondary reads the primary's files on the same filesystem. It serves every preset.
- **`postgres`** keeps canonical, mempool, and wallet-projection state in separate PostgreSQL schemas and settled segments in object storage. A fenced `zinder-ingest` writer (`zinder index`) maintains the canonical schema, `zinder-projector` (`zinder run projector`) builds and follows the distinct `[wallet.postgres]` schema under its own `wallet_writer_fence`, and stateless `light-wallet` and canonical `explorer` readers (`zinder serve --readers-only`) run on any host, such as Google Cloud Run. The Zcash Foundation's public lightwalletd endpoints run in the `light-wallet` configuration; full `wallet`-preset serving (`WalletIndex`) on PostgreSQL still waits on `zinder-query` wallet serving and the [ADR-0004](../adrs/0004-storage-and-deployment-topologies.md) benchmark gate.

Remote consumers connect over gRPC or REST in both topologies.

```mermaid
flowchart TD
    Disk["Persistent Host Disk or RWO Volume (/var/lib/zinder)"]
    Disk --> Compose["Linux VM / Compose: zinder-index + zinder-serve --readers-only"]
    Disk --> PaaS["Single-Volume PaaS (Railway): zinder serve"]
    Disk --> K8s["Kubernetes StatefulSet (replicas: 1, ReadWriteOnce PVC)"]
    Writer["zinder index / zinder run projector (fenced canonical + wallet writers)"] --> Postgres["Managed PostgreSQL + S3-compatible segment store"]
    Postgres --> Readers["Stateless zinder serve --readers-only (Cloud Run, Cloudflare Containers, Kubernetes Deployment)"]
```

For deployment topologies and host sizing, see [service operations](service-operations.md), [deploy/README.md](../../deploy/README.md), and [deploying Zinder](../runbooks/deploying.md).

## From a block to a wallet response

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

For a deployment running ingest and a canonical-only compatibility reader, see the `light-wallet` preset in [Deployment profiles](../reference/configuration.md#deployment-profiles).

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
| `zinder-source` | Node adapters (`NodeSource`), node auth, and broadcast. The only path for node data. |
| `zinder-segments` | Sans-I/O settled segment codecs (`ZSHRNG02`, `ZSTSUP01`, `ZSBLKB01`), byte-interval planners, SHA-256 authenticators, and portable `SegmentCatalog` (`wasm32`-compatible under `--no-default-features`). |
| `zinder-store` | Canonical RocksDB store, epoch-bound readers, chain events, segment file and `fs-verity` I/O, and resource budgets. |
| `zinder-wallet-projection` | Wallet store keys, values, and projection rules, independent of the storage engine. |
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
