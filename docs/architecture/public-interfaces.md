# Public interfaces

This page defines the names Zinder uses across Rust types, protocols,
configuration, errors, metrics, and documentation, and the rules for adding a
new one. Read it before you name or rename anything a caller, operator, or
client can see. The values themselves live in reference pages:
[configuration](../reference/configuration.md),
[capabilities](../reference/capabilities.md), and
[error vocabulary](../reference/error-vocabulary.md).

## Stability tiers at 1.0

**Stable** interfaces preserve compatibility across 1.x releases. They include
`zinder.v1.chain`, `zinder.v1.wallet`, `zinder.v1.ops`, lightwalletd
compatibility on RocksDB and PostgreSQL, `chain.*` and `wallet.*`
capabilities, error reasons, the CLI (except `zinder dev`), configuration,
`ZINDER_*` environment variables, and the published crates `zinder-core`,
`zinder-proto`, and `zinder-client`. PostgreSQL supports the `light-wallet`
preset at 1.0.

Store upgradability is stable from `1.0.0-beta.1`. Physical layouts can
change under the [forward upgrade policy](../adrs/0004-storage-and-deployment-topologies.md#decision).

**Private** interfaces connect Zinder processes. These include
`zinder.v1.ingest` and projector control (`ProjectorControl`). External
clients must use the public APIs.

**Experimental** interfaces can change during 1.x. These include
`zinder.v1.explorer`, `explorer.*` capabilities, Cipherscan, and `zinder dev`.

## Core vocabulary

Zinder keeps three kinds of state apart. Canonical state is the chain as
Zinder indexed it from the node. The wallet projection is query state that
`zinder-wallet-projector` derives from canonical state for wallets. Materialized views
are optional explorer aggregates. Use `canonical`, `wallet projection`, and
`materialized view` for these three things and for nothing else.

### Chain state

| Term | Plain meaning | Where it lives |
| --- | --- | --- |
| `ChainEpoch` | One immutable snapshot of the visible best chain. Its id starts at 1 and grows by one with each durable canonical commit, so epoch ids and chain-event sequences share one identity space. | `zinder-core` |
| `VisibleTipPin` | Names a chain epoch by its visible tip height and hash, so every reader of the network resolves it to the same chain. Native requests send it as `at_visible_tip`. The numeric epoch id names an epoch only within one canonical store. | `zinder-core` |
| `visible_tip` | The best block in a chain epoch. | `ChainEpoch` |
| `settled_tip` | The highest block buried at least `reorg_window_blocks` deep. | `ChainEpoch` |
| `artifact_schema_version` | The durable artifact schema version of the serving binary, the version of the contract for compact blocks and scan data. It equals `schema_version` in `IndexServerInfo`; it is not the store layout version. Every served epoch carries it, including the first-seen epoch of a mempool entry. | `ChainEpoch` |
| `ChainView` | Response envelope: a `ChainEpoch` plus optional `materialized_tip`, `upstream_tip`, `materialized_views` status, `coverage`, and `freshness`. Read responses carry it at field tag 1, except `ChainEventEnvelope` (tag 3) and `NetworkUpgradeActivationsResponse` (tag 2, present only when the request sets `include_chain_view`), where an earlier field already held tag 1. | `zinder.v1.chain` |
| `sealed_tip` | The highest settled block stored in an immutable settled segment. It is never above the settled tip. | `ChainCoverage` |
| `DataClass` | A kind of served data, such as compact blocks or tree states, that coverage is stated for. | `zinder-core` |
| `ChainCoverage` | What one chain epoch covers: the history floor, the first height of each data class, the sealed tip, and the chain event floors. Absent on the wire means unknown. [Data coverage](wallet-data-plane.md#data-coverage) describes it. | `zinder-core`, `zinder.v1.chain` |
| `DataCoverage` | The client's view of a snapshot's `ChainCoverage`, which fails every check when coverage is unknown. | `zinder-client` |
| `ChainFreshness` | The canonical writer's attestation of how current the served chain is: a state such as `Current` or `Disconnected`, the observation time and age, the block the writer confirmed against its node, and the node's heights. [Chain freshness](wallet-data-plane.md#chain-freshness) lists the states. | `zinder-core` |
| `FollowCheckpoint` | Opaque, versioned position in a `FollowBlocks` stream. Only the store that issued it accepts it. | `zinder-client` |
| `CanonicalEventFence` | Proof of one writer position: engine schema version, engine-neutral `CanonicalReplayContract`, chain epoch, event sequence, visible tip, and sequence digest. A reader compares fences to prove it sees exactly what the writer committed. | `zinder-store` |
| `CanonicalWriterFence` | The wire form of the writer's fence, returned by `CanonicalControl.WriterStatus`. Writer and readers both encode it with `zinder_proto::wire::canonical_writer_fence_message`. | `zinder.v1.ingest` |
| `CanonicalActivationSchedule` | The network-upgrade activation table the writer admitted, with its revision and admission tip. | `zinder-store` |
| `EdgeSnapshotManifest` | Signed checkpoint inventory and consensus commitments for initializing a canonical writer. [ADR-0024](../adrs/0024-verified-edge-snapshot-bootstrap.md) defines the artifact. | `zinder-store` |
| `CanonicalBlockFacts` | Everything about one block that replay and materialized views need. | `zinder-canonical-facts` |
| `TransparentLock` | What spends a transparent output: a script, or a post-quantum lock with a format, a scheme, and a 32-byte commitment. Only version 7 transactions create post-quantum locks. | `zinder-core` |
| `TransparentLockHash` | The 32-byte key every transparent address index uses for a lock: SHA-256 of `0x00` and the script, or of `0x01`, the format, the scheme, and the commitment. The tag keeps a script and a post-quantum lock from ever sharing a key. `TransparentLockHash::of_address` parses address text into it. | `zinder-core` |
| Post-quantum lookup string | The text that names a post-quantum lock: a ZIP 316 Revision 2 unified address (`tu1`, `tutest1`, or `turegtest1`) that holds one post-quantum receiver, typecode `0x04`, and optional valid metadata in lowercase or uppercase Bech32m. Any companion receiver (P2PKH, P2SH, Sapling, Orchard, or an unrecognized data receiver) makes the lookup string invalid. Every native surface that takes a transparent address accepts it. Indexed [lightwalletd address methods](../reference/lightwalletd-compatibility.md#post-quantum-addresses) accept valid single-receiver spellings and normalize replies to canonical lowercase. | `zinder_core::wire` |
| `LockboxDeposit` | Value a version 7 coinbase deposits into one lockbox, by lockbox ID. | `zinder-core` |
| `ChainEvent` | A durable canonical append or replacement, or a cursor-only step past transitions that left the stream's blocks unchanged. | `zinder-store`, `zinder-client` |
| `ChainEventsResumePoint` | A snapshot, the block it reaches for one event family, and the exclusive cursor after that block, captured from one admission. | `zinder-store`, `zinder-client` |
| `StoreLineageId` | The 16-byte identity of the store that issued a chain-event cursor. A cursor from another lineage is refused as `STORE_REPLACED`. | `zinder-store`, `zinder-client` |
| `MempoolEvent` | A live-pool change: added, invalidated, or mined. | `zinder-store`, `zinder-client` |
| `CanonicalTransactionFacts::fee_facts()` | [Canonical fee facts](storage-backend.md#canonical-fee-facts) for one transaction. `CanonicalFeeFacts::pool_deltas()` returns the signed change for each `TransactionValuePool`. Each unavailable value is `None`. | `zinder-canonical-facts`, `zinder-core` |
| `transaction_fee_zat` | The paid fee: what a transaction paid, from its stated fee or its transparent values, shielded balances, and burn. The only paid-fee derivation; [Fees](explorer-plane.md#fees) describes both fees. | `zinder-core` |
| `zip317_conventional_fee_zat` | The conventional fee: the ZIP 317 fee a wallet should attach to a transaction of that shape, priced for its network and height. The only conventional-fee derivation. | `zinder-core` |

Native services advertise network contract revision 1. Store admission checks
the [canonical schema](storage-backend.md#schema-admission) independently.
Every store schema and every stored or exported format version starts at 1
and only increases. The canonical replay format
(`CanonicalBlockReplayFormatVersion`, currently 1) and the facts digest
(`CanonicalBlockFactsDigestVersion`, currently 1) have their own versions.

### Serving

| Term | Plain meaning | Where it lives |
| --- | --- | --- |
| `CanonicalReader` | The asynchronous, engine-neutral interface to canonical data held at one admitted fence. | `zinder-query` |
| `WalletProjectionReader` | The asynchronous, engine-neutral interface to wallet projection state held at one admitted source identity. | `zinder-query` |
| `StorageReadError` | Why a canonical or wallet read returned no value. `QueryError` converts it without changing the public outcome. | `zinder-query` |
| `RocksDbCanonicalReader`, `RocksDbWalletReader` | The `RocksDB` implementations of the two readers, over admitted secondaries. | `zinder-query` |
| `WalletServingReadPair` | A canonical reader and a wallet reader proven to describe the same fence, called a serving pair. A request that reads both captures one pair when it starts. | `zinder-query` |
| `WalletServingPairPublisher` | The reader-process owner that catches up, admits, and publishes serving pairs. | `zinder-query` |
| `SupervisedRuntime` | The supervision that stops a wallet-serving runtime's gRPC listener and background tasks together, and ends the calls still open at its drain deadline. | `zinder-runtime` |
| `WalletQueryApi` | The wallet read and broadcast trait that the gRPC adapters call. The deadline-bound transaction lookup distinguishes a canonical lookup expiring from a forwarded body read timing out. | `zinder-query` |
| `WalletServingQuery` | The `WalletQueryApi` implementation over a replaceable serving pair. The native and lightwalletd-compatible runtimes share it. | `zinder-query` |
| `TreeState` | A tree-state read bound to one chain epoch. It carries typed per-pool `finalState` frontier bytes, `None` for a pool not active at that height. Native gRPC encodes them as the `z_gettreestate`-shaped JSON payload. The lightwalletd adapter hex-encodes each pool and rejects `GetTreeState` before Sapling activation with `INVALID_ARGUMENT`, matching Go lightwalletd. Native `ChainIndex` reads still return inactive pools as `None`. | `zinder-query` |
| `NativeWalletEndpointCapabilities` | The immutable capability set a native query derives once storage and providers are admitted. | `zinder-query` |
| `MaterializedViewConsumer` | An explorer view builder that applies retained chain events. | `zinder-explorer-views` |
| `MaterializedViewStore` | The separate store for materialized-view rows, cursors, coverage, and schemas. | `zinder-explorer-views` |

### Node

| Term | Plain meaning | Where it lives |
| --- | --- | --- |
| `NodeSource` | Typed reads and block fetches from the upstream node. | `zinder-source` |
| `NodeSet` | The ordered node list, `[node]` then `[node_fallbacks.N]`, read through one active endpoint. | `zinder-source` |
| `ActiveNodeEndpoint` | The list position a runtime currently reads from, reported as `active_node` on `/readyz`. | `zinder-runtime` |
| `BroadcastNodeProbe` | What a reader checks on first contact with a broadcast endpoint: its methods, its activation table, and whether its best chain holds a given block. | `zinder-source` |
| `OrderedBroadcaster` | The ordered, verified endpoints a wallet query broadcasts through. | `zinder-query` |

### Client SDK

| Term | Plain meaning | Where it lives |
| --- | --- | --- |
| `ChainIndex` | The consumer trait for stored chain reads and for calls that need a live endpoint, such as server info, broadcast, chain events, and mempool reads. | `zinder-client` |
| `HistoryAnchor` | A later block identified by height and hash, plus its network upgrade schedule. The wallet supplies both independently of the proof server. | `zinder-client` with `history-proofs` |
| `HistoryProof` | The unverified headers and history paths returned for one or more requested heights below an anchor. | `zinder-core`, `zinder-client` |
| `VerifiedHistoryBlock` | The identity, time, and final note commitment roots of a block proven to be an ancestor of the caller's anchor. | `zinder-client` with `history-proofs` |
| `VerifiedTreeState` | A [tree state](wallet-data-plane.md#verify-a-historical-tree-state) whose block, timestamp, and active pool roots match a verified history block. | `zinder-client` with `history-proofs` |
| `AuthenticatedScan` | A [shielded scan](wallet-data-plane.md#authenticate-a-shielded-scan) with a verified prior state, contiguous compact blocks, and verified end state under one independent anchor. | `zinder-client` |
| `ChainSnapshot` | A view whose canonical reads all use one captured `ChainEpoch`, generic over the handle it reads through. `ChainIndex::snapshot` returns the borrowed, `Copy` form `ChainSnapshot<&I>`. It has no mempool surface. | `zinder-client` |
| `OwnedChainSnapshot` | The alias for `ChainSnapshot<Arc<I>>`, the cloneable form for callers that keep a `'static` view. | `zinder-client` |
| `MempoolSnapshotView` | One page of the live pool with a resume cursor, the canonical epoch captured before the read, and a source tip equal to that epoch's visible tip. | `zinder-client` |
| `ServerInfo`, `Capability`, `CapabilityDescriptor` | Client-owned server identity and capability types. | `zinder-client` |
| `IndexerError`, `ErrorReason`, `RetryPolicy` | Client-owned error types. | `zinder-client` |

Readiness names (`ReadinessCause`, `ReadinessInput`, `ReadinessDependency`)
are defined in [Readiness](../reference/readiness.md).

## Naming rules

Names optimize for honesty first, then domain specificity, the vocabulary
above, and brevity.

- Do not put temporal labels such as `new`, `legacy`, `next`, or `v2` in source
  identifiers. Version numbers belong only to persisted and wire contracts
  that carry a version, such as capability strings and proto packages.
- "Service" means a deployable runtime. Do not name types `*Service`,
  `*Manager`, `*Handler`, or `*Helper`, and do not name modules `utils`,
  `common`, or `helpers`. A name required by a protocol contract, such as the
  vendored `CompactTxStreamer`, is the exception.
- Name a module for the domain behavior it contains, for example
  `wallet_serving_pair`, `wallet_serving_pair_publisher`,
  `materialized_view_replay`, or `canonical_block_context`.
- Name a crate or module for a technology only when it holds that technology's
  boundary, as `zinder-rocksdb-bulk-load` and `zinder-wallet-rocksdb` do.
- Prefix wallet projection types with `Wallet` and reusable materialized-view
  framework types with `MaterializedView`.
- Reserve `fact` for semantic source records such as `CanonicalBlockFacts`,
  `TransactionPublicFacts`, and `TransparentSpendFact`. It is not a runtime,
  topology, migration, or backend label.
- Name a new fee field for the fee it holds: `paid_fee` for what a
  transaction paid and `zip317_conventional_fee` for what ZIP 317 asks a
  wallet to attach.
- Use `settled_tip` for the reorg-window boundary. Do not use `safe`, which is
  ambiguous, or `finalized`, which collides with Zcash consensus finality.
- `construction` and `follow` name the writer's two durable modes: building a
  fresh store, then following the node's tip. `BulkCatchup` and
  `FollowingTip` are writer phase labels only, not names of a store, backend,
  or ingestion path.
- Metric labels are bounded enumerations. Never put addresses, transaction
  ids, paths, URLs, or error text in a label. A node endpoint is labeled by its
  list position. Log events use stable snake-case action names such as
  `canonical_live_append_committed`. [Metrics](../reference/metrics.md) lists
  the names.
- When you add or rename a public name, change the protocol, configuration,
  error, metric, and documentation names together. Do not keep an alias unless
  a current external contract requires it.

## Runtimes and crates

| Runtime | Role |
| --- | --- |
| `zinder` (`services/zinder`) | Unified CLI (`serve`, `index`, `run`, `snapshot`, `backup`, `config`, `healthcheck`) and preset supervisor shipped as the single release binary and OCI image |
| `zinder-ingest` | Only canonical writer and owner of the live mempool |
| `zinder-wallet-projector` | Only wallet projection writer |
| `zinder-explorer-views` | Only materialized-view writer |
| `zinder-query` | Native `ChainIndex` and `WalletIndex` gRPC server |
| `zinder-lightwalletd` | Lightwalletd-compatible `CompactTxStreamer` server |
| `zinder-explorer-query` | Optional `ExplorerQuery` server |
| `zinder-cipherscan` | Optional Cipherscan-compatible REST and WebSocket adapter |

[Architecture overview](overview.md) explains how they fit together and which roles each `--preset` (`light-wallet`, `wallet`, `explorer`) activates.

Three crates are published: `zinder-core` (domain values), `zinder-proto`
(generated protocol modules), and `zinder-client` (the typed Rust client).
Every other crate is internal: `zinder-canonical-facts`, `zinder-segments`,
`zinder-store`, `zinder-source`, `zinder-runtime`, `zinder-wallet-projection`,
`zinder-wallet-rocksdb`, `zinder-explorer-views`, `zinder-rocksdb-bulk-load`,
and `zinder-testkit`.

## Rust API shape

On a public gRPC listener, register application middleware with
`PublicGrpcServer::layer`. The client's `grpc-timeout` covers the work
those layers do after readiness and before the response starts. A layer that
needs to reserve response time can look up `GrpcRequestDeadline` in the
request extensions and call `expires_at()`. Register
the shared gRPC-Web and CORS policy with
`PublicGrpcServer::with_grpc_web_transport`, passing the listener's
`grpc_web` flag and `CorsOrigins`. It translates requests before
the receive limits inspect their frames and formats deadline responses for
browser clients. When `grpc_web` is set, the configured application RPC
service and `grpc.health.v1.Health` accept gRPC-Web. Reflection uses native
HTTP/2 gRPC only.

On a listener reserved for an allowlisted TCP proxy, pass the resolved
`GrpcProxyProtocol` to `PublicGrpcServer::with_proxy_protocol` and use
`ClientAddressSource::Connection` to identify the forwarded client.
On wallet routes, attach `WalletRpcMetricsLayer::with_range_admission` with
the `RangeAdmissionPolicy` that `GrpcRangeAdmission::resolve` returns and the
listener's address source.

- Public operations accept and return domain types, not RocksDB handles,
  column families, or untyped byte maps.
- Writer and reader roles use different types. A read-only process cannot get
  a primary handle through a flag on a generic store.
- A fallible constructor validates immutable identity before it returns a
  handle.
- Range requests use typed bounds and enforce explicit maximum sizes.
- Pagination cursors bind to the filters, order, network, and source fence
  that produced them.
- Public traits describe what a consumer can do. Concrete RocksDB types stay
  in composition roots and storage adapters.
- Serving runtimes read stored data only through `CanonicalReader` and
  `WalletProjectionReader`. Their signatures name no storage engine, they fail
  with `StorageReadError`, and each implementation keeps blocking storage work
  off the async runtime. A method answers one serving question, so a request
  that needs several lookups makes one read. Light-wallet mode, whose
  generation lifecycle is `RocksDB` code, reads its range chunks through
  `CanonicalReader`, driving blocking reads with `read_on_blocking_thread` on
  the blocking thread that holds the generation. For settled, resident
  `GetBlockRange` chunks (and cached live-tail ranges, including ranges
  crossing the sealed tip), both light-wallet and wallet modes may serve reads
  inline on the async worker via non-waiting `preadv2(RWF_NOWAIT)` reads and
  fall back to blocking storage work on cold, unsupported, or error outcomes.
  Inline hits skip `zinder_query_request_*` metrics (matching live-tail inline
  hits), while listener RPC metrics still count them.
  [Storage backend](storage-backend.md#read-interfaces) describes them and
  their error vocabulary.
- Library crates expose per-boundary `thiserror` enums. Public domain crates
  never expose `tonic::Status`, `rocksdb` types, or transport client errors.
  Each server boundary error (`QueryError`, `ExplorerError`)
  implements `zinder_proto::BoundaryError` to name its `ErrorReason`.

### Client SDK rules

- `zinder-client` enables its remote adapter by default and has no normal
  dependency on storage or RocksDB crates.
- Before discovery, the remote client checks the server's network, its
  `contract_revision` against `MIN_SUPPORTED_CONTRACT_REVISION`, and that it
  advertises `chain.read.network_upgrade_activations_v1`.
- Network-upgrade activations live on `ChainIndex` itself, not on a
  snapshot.
- A wallet can call `verified_tree_state_at` with its own `HistoryAnchor`.
  For up to eight states, `verified_tree_states_at` uses one proof and
  returns the entire batch in request order. The anchor establishes trust
  in the ancestry. The epoch pin keeps all the reads consistent. A displaced
  anchor requires a new decision by the caller.
- `RetryPolicy::ClientActionRequired` is reserved for failures that evidence
  the caller already trusts proves. A value only the server vouches for, such
  as a history encoding version, never produces it.
- `ChainIndex::authenticated_scan` checks the compact fields needed to find
  shielded notes and spends as well as both boundary states. Its snapshot
  form uses the captured pin. The SDK returns no blocks before all checks
  pass. The wallet applies them and checks its ending roots and sizes.
- A snapshot removes the epoch argument from every pinnable canonical read and
  always forwards its captured epoch id. Mempool state, event subscriptions,
  broadcast, and current address history stay on their own traits and are
  never presented as epoch-pinned.
- Transport metadata and errors reach callers only as client-owned
  `ServerInfo`, `Capability`, and `ErrorReason` types. Unknown capability and
  reason strings stay available as `Unknown(String)` variants. Every wallet
  operation an external client preflights has a `Capability` variant, so
  callers never copy wire strings. Generated protobuf types are not public SDK
  vocabulary.
- `ChainSnapshot::transparent_outpoint_spend_status` returns one
  `TransparentOutpointSpendStatus` per requested outpoint, in request order:
  `Unspent`, `SpentBy`, or `NotFound`. The client splits a list longer than
  `MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST` (1,024) into requests pinned to one
  epoch.
- `NotFound` from `ChainIndex::transaction_by_id` or a spend-status read is a
  proven absence. When the server cannot prove an absence, the client returns
  `IndexerError::TransactionAbsenceUnverified` or
  `IndexerError::CanonicalHistoryUnavailable` instead.
  [Wallet data plane](wallet-data-plane.md) describes both reads.

Inside Zinder, the serving runtimes read through `WalletServingQuery` and an
admitted `WalletServingReadPair`. They do not expose a storage-backed client
adapter.

## Protocol ownership

`zinder-proto` owns every protobuf Zinder serves or calls. Domain and storage
crates use their own types and convert at the service adapter.

| Surface | Rust module | Services | Served by |
| --- | --- | --- | --- |
| Native chain API | `zinder_proto::v1::chain` | `ChainIndex` | `zinder-query` |
| Native wallet API | `zinder_proto::v1::wallet` | `WalletIndex` | `zinder-query` |
| Native explorer API | `zinder_proto::v1::explorer` | `ExplorerQuery` | `zinder-explorer-query` |
| Private control APIs | `zinder_proto::v1::ingest` | `CanonicalControl`, `ProjectorControl`, `IngestControl` | `zinder-ingest`, `zinder-wallet-projector` |
| Shared operations messages | `zinder_proto::v1::ops` | `ServerInfo`, `ErrorReason`, readiness messages | Embedded in the surfaces above |
| Lightwalletd compatibility | `zinder_proto::compat::lightwalletd` | `CompactTxStreamer` | `zinder-lightwalletd` |
| Darkside test control | `zinder_proto::compat::lightwalletd` | `DarksideStreamer` | Standalone test servers |
| Zebra indexer client | `zinder_proto::external::zebra_indexer_rpc` | `Indexer` (client only) | Called by `zinder-source` |

- `ChainIndex` and `WalletIndex` are the native contract for wallets and
  applications. `ChainIndex` serves canonical chain reads, the mempool,
  broadcast, and discovery on every storage engine. `WalletIndex` serves
  transparent-address reads from the wallet projection. One listener serves
  both, with one `ChainIndex.ServerInfo` and shared visible-tip pins.
  [Wallet data plane](wallet-data-plane.md) describes them.
- `ExplorerQuery` serves explorer, dashboard, and analytics shapes.
  [Explorer plane](explorer-plane.md) describes it.
- The control APIs are private and must never be exposed to clients.
  `IngestControl` requires a bearer token when it listens outside loopback,
  and an enabled `ProjectorControl` always requires one. See
  [ADR-0011](../adrs/0011-ingest-control-transport-security.md) and
  [Service operations](service-operations.md#security-boundary).
- The lightwalletd schemas are vendored unchanged from
  `zcash/lightwallet-protocol`. The pin is in
  `crates/zinder-proto/proto/compat/lightwalletd/COMMIT`, with provenance in
  `UPSTREAM.md` beside it. Compatibility names stay identical to the external
  contract even where native names differ. Both serving modes expose those
  schemas through native gRPC reflection v1 and v1alpha.
  [Lightwalletd compatibility](../reference/lightwalletd-compatibility.md)
  covers method behavior.
- Darkside control bindings share the wallet protobuf package so clients can
  reuse its messages. The independent pin in
  [Darkside provenance](../../crates/zinder-proto/proto/compat/darkside/UPSTREAM.md)
  tracks `zcash/lightwalletd`. `zinder_proto::DARKSIDE_FILE_DESCRIPTOR_SET`
  includes the control schema and its wallet message imports for test-server
  reflection.
- Upstream node protocols belong to
  [Node source boundary](node-source-boundary.md), and storage encodings to
  [Storage backend](storage-backend.md).

Generated Rust modules and descriptor sets are checked in under
`crates/zinder-proto/generated/`, so building Zinder or a crate that depends on
it needs neither `protoc` nor a build script. `zinder-proto` gates `tonic`
client and server bindings behind the default `grpc` feature, so transport-free
`prost` message structs and `wire` helpers compile under
`--no-default-features` (including `wasm32-unknown-unknown`). Only the private
`zinder-proto-codegen` tool regenerates them. Service crates never hand-write
`prost::Message` types or generate private copies of a shared protocol. Domain
crates never expose generated types in their public APIs.

### Protocol evolution

- An additive field gets a new tag. A removed field reserves its tag and name.
- An in-place change to the meaning of an existing wire surface increments
  `zinder_proto::CONTRACT_REVISION`, which servers report as
  `contract_revision` in `ServerInfo`.
- New or changed optional behavior gets a new capability string, with its own
  `_vN` suffix.
- A new `ErrorReason` gets a new scalar value, a policy entry, a client
  variant, and a round-trip test. Renaming, removing, or repurposing a reason
  is a breaking change.
- Vendored wallet, Darkside, and Zebra schemas change only with an explicit
  update to their pinned source and provenance record.
- An intentional break to a native schema merges from a pull request a
  maintainer labels `allow-proto-breaking`. The label accepts every break that
  pull request contains. A change to the breaking rules in
  `crates/zinder-proto/buf.release.yaml` needs the same label.
  [Protobuf breaking changes](../runbooks/testing.md#protobuf-breaking-changes)
  describes how CI treats the break until a release contains it.

## Wire conventions

The generated lightwalletd server accepts optional `EncodedBlockRange` and `EncodedBlockRangeNullifiers` implementations for `GetBlockRange` and `GetBlockRangeNullifiers`. Each single-message stream element is an `EncodedBlock` (one complete `CompactBlock` protobuf message in gRPC's length-prefixed form), and uncompressed range producers may also emit pre-batched `EncodedBlockFrame` chunks assembled by `EncodedBlockBatcher`. The public request guard bounds decompression and scans repeated fields before tonic decodes the protobuf. When the server enables response compression and the client accepts an enabled encoding, tonic compresses and frames each `EncodedBlock`. Servers send no compressed responses unless configured with `ResponseCompression`, so the identity path is the default. On the identity path, a message of 32 KiB or more leaves the generated server as its own buffer, without tonic's encode-buffer copy, and shorter messages are batched into 16 KiB opening and 32 KiB subsequent frames (either during the chunk read via `EncodedBlockBatcher` or in the response body). Both uncompressed bodies keep at most 512 KiB, and at most twice the chunk, alive behind each data chunk, copying a message whose allocation is larger, sparser, or unknown into 64 KiB pieces, and mark the response with `BoundedChunkRetention`. Only `zinder-proto` can create that marker. The public listener's send-stall bound hands slices of a marked response to HTTP/2 instead of copies. A producer declares a message's allocation with `EncodedBlock::from_length_prefixed_in`. Existing server implementations and generated clients use their ordinary typed interfaces.

These rules apply at every protocol boundary.
[ADR-0002](../adrs/0002-serialization-and-byte-order.md) records why.

- Native hash strings use RPC byte order as 64 lowercase hex characters.
- Inside Zinder, hashes are typed values in internal byte order. Each protocol
  adapter converts at its boundary. Lightwalletd-compatible `bytes` hash
  fields carry internal byte order except for the hash in a
  `GetTreeState(BlockID { height: 0, hash })` request and the
  `SubtreeRoot.completingBlockHash` response field. Both use RPC byte order.
- Protobuf bytes are checked for exact length before they become typed hashes,
  outpoints, or commitments.
- Wire translations of an identifier live in one place:
  `crates/zinder-core/src/wire/` for pure domain encodings and
  `crates/zinder-proto/src/wire/` for proto enum mappings. To add a wire
  field, find or add the function for that concept there and call it from the
  boundary. Inline `transaction_id.as_bytes()`, inline
  `format!("{:08x}", ...)`, hard-coded capability strings, and duplicate
  network-name tables elsewhere fail the `wire_invariants.rs` and
  `capability_string_uniqueness.rs` tests.
- Persisted keys for heights, positions, timestamps, outpoints, and address
  lock hashes use the `zinder_core::wire` codecs. Storage encodings and
  protobuf encodings never share a serializer just because they hold the same
  value.
- An optional field means a genuine absence or an unavailable capability. It
  is never filled with a zero value to simplify clients.
- An integer field names its unit when the type alone does not, as in
  `observed_at_millis` or `minimum_amounts_zat`.
- Enum scalar values and field tags are never renumbered. An unknown enum
  value fails or degrades as the method's contract says, never by mapping to a
  valid domain value.
- Cursors are opaque. Clients never parse or construct them.
- Every repeated request field has an element bound that the server checks
  before decoding. [Configuration](../reference/configuration.md) lists the
  bounds.
- An error that a handler raises from a typed boundary error carries
  `google.rpc.ErrorInfo` with `domain = "zinder.dev"` and one stable reason.
  Transport refusals and some request-shape checks, including many
  lightwalletd-compatible ones, carry only a status code and message. Do not
  encode retry policy in error text. [Error vocabulary](../reference/error-vocabulary.md) lists the
  reasons.
