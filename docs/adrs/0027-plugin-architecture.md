# ADR-0027: Extend Zinder through external Rust plugins on the published crates

Status: Accepted

## Context

A plugin is anything that serves or derives data from Zinder's canonical
chain: a private information retrieval (PIR) dataset publisher, a
blocks-per-day index, an address-activity feed, a third-party explorer, or an
alternative serving protocol. Zinder should gain such features without
changes to its core, and a plugin should be able to live in another
repository.

To be correct on its own, a plugin must be able to tell four things:

- how fresh its data is;
- how complete its data is;
- when the chain changed under it;
- what the server supports.

An external PIR publisher, built as a plugin against the native wallet
contract, could not tell them from that contract. It needed workarounds:

- path dependencies on Zinder crates;
- polling the operations `/readyz` endpoint for freshness;
- its own binary search for the fork point;
- its own journal of unspent outputs to recover the value and script of each
  spent output;
- an approximation of sealed coverage from the settled height.

The server holds facts a client cannot rebuild. It keeps the displaced branch
inside the reorg window and can name the exact common ancestor of two
branches. The writer observes the node, so it knows whether a quiet chain is
quiet or stalled. A client that searches for a fork from a sparse locator can
only guess. The `zinder-client` checkpoint locator can keep a block up to
three times the reorg depth below the fork, and a resume rejects a saved
height above the visible tip before it searches ancestors
([#819](https://github.com/ZcashFoundation/zinder/issues/819)).

The canonical store keeps each output's full script or post-quantum lock at
the block that created it, and nothing at the block that spends it. The
wallet store keeps an output's value and lock only while the output is
unspent. A plugin that needs the value and lock of each spent output must
therefore either resolve each input itself or keep its own copy of every
unspent output.

The native `WalletQuery` service mixes reads that need only the canonical
store with reads that need the wallet projection. A deployment without a
wallet projection, such as PostgreSQL, cannot serve the first kind on the
native contract, although it holds every fact they read.

## Decision

1. **An external plugin is the default.** An external plugin is an
   independent Rust process in any repository. It owns its state and depends
   only on the published crates, normally through `zinder-client`. It is
   separately built and versioned and never appears in Zinder's lockfile. Its
   operator deploys and supervises it. A future position-keyed shielded sync
   artifact starts here: it reads settled canonical history and adds no
   canonical index or nullifier-to-spend reverse index, as
   [ADR-0014](0014-consumer-neutral-wallet-data-plane.md) decision 13 requires.
2. **A bundled plugin is reserved for integrations this repository
   maintains.** A bundled plugin is compiled into `zinder` and started as a
   role. It may use internal crates and Zinder-owned stores. The bundled
   plugins are lightwalletd compatibility, Cipherscan, and the Explorer. A
   plugin starts as an external one and becomes bundled only when it needs
   internal reads or freshness that public endpoints cannot give under
   measured load, and this repository then maintains it. Each bundled role is
   one row of the role table, and the launch plan decides what its exit takes
   down ([ADR-0015](0015-wallet-runtime-composition.md) decision 12). There is
   no plugin SDK and no dynamic loading. Bundled plugin crates live under
   `plugins/`, and the dependency graph keeps these boundaries:
   - core crates and core services never depend on a plugin;
   - a plugin depends on core crates, on the shared serving API of
     `zinder-query`, and on its own product's crates, never on another plugin
     or another service;
   - published crates depend only on published crates;
   - only `zinder` composes roles and starts the query role;
   - a tool under `tools/` may depend on any crate, and nothing depends on a
     tool.
3. **Zinder hosts no third-party code.** Zinder does not supervise
   third-party executables. The repository ships systemd, Compose, and
   Kubernetes examples that run an external plugin beside Zinder instead.
   There is no in-process host crate, WebAssembly host, or message bus for
   plugins.
4. **The published crates are the plugin API.** Plugins are written in Rust.
   `zinder-core`, `zinder-proto`, and `zinder-client` are the plugin API, and
   `zinder-segments` joins them when it is published. The native gRPC contract
   is how those crates reach the server, not a second surface that plugins
   code against. The semantic-versioning gate and the contract reset in
   [#1109](https://github.com/ZcashFoundation/zinder/issues/1109), and the
   MSRV and client and server skew window in
   [#854](https://github.com/ZcashFoundation/zinder/issues/854), therefore
   apply to plugins directly.
5. **Warnings are data.** Every condition a plugin must act on reaches it as
   a typed value in the response or stream it already reads, never only as a
   log line or an operations endpoint. These conditions are:
   - stale or unknown freshness;
   - incomplete coverage;
   - a rewind;
   - cursor expiry and store replacement;
   - a missing capability or an unsupported `contract_revision`;
   - a reason to withhold publication.

   A plugin never reads `/readyz`, `/status`, or metrics to decide what its
   data means.
6. **The native wire service splits by the store it needs.** Both services
   run on one listener, with one discovery call and one `zinder-client`
   handle.

   | Service | Serves | Requires |
   | --- | --- | --- |
   | `zinder.v1.chain.ChainIndex` | Epochs and pins, blocks, compact and full block ranges, `FollowBlocks`, `BlockFactsInRange`, unfiltered chain events, tree states, the mempool, broadcast, and discovery | The canonical store and the node |
   | `zinder.v1.wallet.WalletIndex` | Address balances, unspent outputs, address history, outpoint spend status, and filtered notifications | The wallet projection store |

   - Reads that span both services share one visible-tip pin, or the server
     refuses them.
   - A deployment either serves a service or does not, so the wallet
     projection becomes a routing fact.
   - Filtered notifications stay invalidations, which tell the client to read
     again, until exact historical matching is proven.
   - The serving role keeps the name `query`, and its crate keeps the name
     `zinder-query`, because it serves both services.

   `ChainIndex` serves on both storage engines, and `WalletIndex` serves only
   where a wallet projection exists
   ([ADR-0004](0004-storage-and-deployment-topologies.md) decisions 3 and 8).
7. **The server resolves forks in one follow stream.**
   `ChainIndex.FollowBlocks` takes a start and a family. The start is a block
   height for a plugin with no saved progress, or the opaque checkpoint it
   saved last. The family is either Visible or Settled. The stream yields
   these steps:
   - `Apply { block, checkpoint }`;
   - `Rewind { fork_point, checkpoint }`, where `fork_point` is the exact
     common ancestor of the plugin's branch and the writer's branch;
   - `Settle { settled_tip }`;
   - `Idle { freshness }`, sent periodically so a plugin can tell a stalled
     index from a quiet chain.

   The server resolves every fork against the writer's view. The Settled
   family never rewinds, as for chain events
   ([ADR-0013](0013-chain-event-streams.md) decision 3). When no trusted point
   remains, the server refuses with the typed `ResnapshotRequired` error,
   either when the stream opens or as its last item, and the plugin rebuilds
   from a snapshot. In Rust, `follow_blocks` takes the
   start and the family and returns a `Stream` of the
   `#[non_exhaustive]` `FollowStep` enum. The
   plugin stores each step's checkpoint in the same transaction as its own
   write. No plugin trait or framework sits on top: the stream is the API.
   `follow_blocks` replaces `sync_compact_blocks` and its client-side rewind;
   the two are not kept side by side.
8. **Freshness is attested by the writer.** Every `ChainView`, and every
   `Idle` step, carries a `ChainFreshness` that the reader relays from the
   writer:
   - the time of the writer's observation;
   - the block the writer confirmed, as height and hash, because a height
     alone cannot reveal a fork at the same height;
   - the node's committed and estimated heights;
   - a state of `Current`, `CatchingUp`, `AwaitingReplacement`,
     `Disconnected`, `Parked`, or `Unknown`.

   The age of the observation is computed independently of block time. A
   RocksDB reader relays the attestation it reads from ingest control, and a
   PostgreSQL writer persists it in the database for its readers. A reader's
   own readiness is never reported as freshness.

   Each writer observation, relayed or persisted, records the time it was
   observed. Once an observation is older than two follow idle intervals, a
   reader reports `Unknown` instead of the last state, `Current` included, on every view
   and every `Idle` step. The reader measures the age with the store's clock
   where the store has one, such as PostgreSQL's `now()` read in the same
   query. Otherwise it compares its own clock with the time the writer
   recorded. A follow stream sends an `Idle` step every idle interval, so the
   first `Idle` step after the bound passes reports a stalled writer as
   `Unknown`.
   [ADR-0016](0016-wallet-serving-readiness.md) decision 8 applies the same
   vouching rule to native responses.
9. **Block facts come from spent outputs persisted at write time.**
   `ChainIndex.BlockFactsInRange` returns, for every block in the range,
   including blocks with no transparent activity:
   - each transaction's position and whether it is a coinbase;
   - for each transparent and post-quantum input, the value, full script or
     lock, and lock hash of the output it spends;
   - the outputs each transaction creates;
   - each transaction's shielded value balances and its fee, using the one
     derivation in [ADR-0018](0018-transaction-facts-status-and-broadcast.md).

   It covers the version 7 post-quantum data that compact blocks omit.
   Compact block payloads stay unchanged, so wallet sync pays no random read
   per input. A canonical derived family records each block's spent outputs
   (value, script or lock, and producing block) once, off the commit path.
   The live commit stays block-local, and the family follows the same live
   and settled availability rule as the exact fee facts of
   [#816](https://github.com/ZcashFoundation/zinder/issues/816). The same
   record serves those fee facts, `BlockFactsInRange`, and the Explorer
   materializer, whose own previous-output cache it replaces
   ([ADR-0020](0020-materialized-views.md) decision 2). When a block in the
   range spends an output whose producing block lies below the retained
   floor, the range fails completeness before any checkpoint advances.
10. **Coverage is stated in discovery and in each read.**
    - Discovery states the data classes the deployment supports and its
      policy: retention, full-block storage, and which classes each method
      omits.
    - Each read states its actual coverage: the retained block interval, the
      event floor of each family, and `sealed_tip`.
    - Unknown coverage fails closed. A plugin requires positive coverage for
      every class it needs.

    `sealed_tip` is part of the `ChainView` coverage, not of `ChainEpoch`.
    It is an `Option<BlockId>`, where `None` means no segment is sealed yet,
    and unknown coverage is a separate state. Coverage is ordered
    `sealed_tip <= settled_tip <= visible_tip`, and it is contiguous from the
    declared floor.
11. **Event consumers start from a paired resume point.**
    `ChainIndex.ChainEventsResumePoint(family)` returns, from one admission:
    - a snapshot;
    - the family's through-block, which for the Settled family is at most the
      settled tip;
    - an exclusive cursor to resume the stream after that block.

    There is no cursor at sequence zero, because both writers number events
    from 1. Each stream carries an opaque generation, its `store_lineage_id`,
    and a cursor is valid only on the store that issued it. After a store
    replacement or a cursor expiry, the plugin rebuilds from a paired snapshot
    or a verified replay. It never resumes silently from the earliest retained
    event. The server can refuse an expired cursor or one from a replaced
    store when the stream opens or as a later stream item, and the plugin
    takes the same rebuild path for both. An empty page still advances the plugin's resumable progress.
12. **Clients check capabilities at connect.**
    `connect_and_preflight(required)` connects, reads discovery, and returns
    every missing capability and any `contract_revision` mismatch as one
    structured error. The client checks again on every replacement channel.
    It never caches coverage, which moves, as static support.
13. **A plugin publishes only what Zinder confirms as current.** A plugin
    that switches the generation it serves first calls
    `confirm_current(candidate_tip)`. The call returns either a confirmation
    that expires after a bounded time or a typed reason to withhold
    publication. Local sealing proves nothing about publication. An immutable
    export binds its network, block interval, terminal block hash, and
    authenticated catalog digest. [ADR-0026](0026-private-information-retrieval-sidecar-boundary.md)
    decision 2 applies this rule to PIR datasets.
14. **Plugins test against a scripted endpoint from `zinder-client`.** The
    `testing` feature of `zinder-client` provides a scripted endpoint that a
    plugin's own `cargo test` starts in-process on loopback. It serves the
    real gRPC contract, and the real client drives it. It can:
    - append blocks;
    - reorg, including to a shorter branch;
    - stall;
    - expire cursors;
    - replace the store;
    - withdraw a capability.

    A container recipe for Zinder on Regtest covers end-to-end runs. The
    plugins in [Canonical call sites](#canonical-call-sites) build against
    packaged crate archives in a local registry before each crate release, and
    against the released crates after it.
15. **Explorer data has a typed handle.** Explorer responses carry the same
    freshness and coverage types as `ChainIndex`. `zinder-client` provides an
    `ExplorerIndex` handle with pin and paging handling. The generated
    `ExplorerQuery` client stays public as low-level access to the wire
    contract ([ADR-0019](0019-explorer-plane.md)).
16. **Public names follow the consumer's need, not storage vocabulary.**

    | Replaced | Name |
    | --- | --- |
    | Wire service `WalletQuery` | `zinder.v1.chain.ChainIndex` and `zinder.v1.wallet.WalletIndex` (decision 6) |
    | `CompactBlockArtifact` | `CompactBlock` |
    | `sync_compact_blocks`, `SyncedCompactBlock`, and error-based rewinds | `follow_blocks` over `FollowBlocks` and its `FollowStep` (decision 7) |
    | `ChainView.indexed_tip` and `IndexedTip` | `materialized_tip` and `MaterializedTip`, the Explorer view replay ceiling |
    | `ChainEpochPin` | `VisibleTipPin`, because it pins a visible tip, not an epoch ID |
    | `ServerInfo.service_name` as a package name | The service name from the role table |
    | No equivalent | `BlockFactsInRange` (decision 9), `confirm_current` (decision 13), the `zinder-client` `testing` feature (decision 14), and `ExplorerIndex` (decision 15) |

    `TransparentOutpointSpentBy` keeps its name. The renames break RPC paths,
    generated clients, Rust imports and matches, and stored sync checkpoints.
    Backward compatibility is not kept.

    A role names the protocol or job it runs, and a preset names a
    deployment:
    - The roles are `ingest`, `wallet-projector`, `query`, `lightwalletd`,
      `cipherscan`, `explorer-query`, and `explorer-materializer`. The `query`
      role serves both `ChainIndex` and `WalletIndex`.
    - Each configuration section and `ZINDER_*` prefix takes its role's
      name, with an underscore for each hyphen, such as `[wallet_projector]`
      and `ZINDER_WALLET_PROJECTOR__*`
      ([ADR-0021](0021-shared-configuration-sections.md) decision 1). The
      `[compat]` section and the `compat-*` names are removed.
    - The presets are `light-wallet`, `wallet`, and `explorer`, chosen with
      `deployment.preset` or `--preset`
      ([ADR-0023](0023-deployment-profiles.md) decision 1).
    - No alias keeps an old name. Removed configuration keys are reported as
      removed.
    - The packages are `zinder`, `zinder-ingest`,
      `zinder-wallet-projector`, and `zinder-query` under `services/`; `zinder-lightwalletd`,
      `zinder-cipherscan`, `zinder-explorer-query`, and
      `zinder-explorer-views` under `plugins/`; and `zinder-bench` and
      `zinder-proto-codegen` under `tools/`. The `explorer-materializer`
      role's entry point is in `zinder-explorer-views`.

### Canonical call sites

These are the call sites of three representative plugins. They show the
intended shape of the plugin API and have not been compiled. The names that decision 16 fixes are decided. Other
identifiers, such as the plugin's own storage types and the variants of
returned enums, are illustrative.

A blocks-per-day counter is the smallest plugin. It follows the visible
chain and stores each block's day so a rewind can subtract it:

```rust
use futures::StreamExt;
use zinder_client::{Capability, FollowFamily, FollowStep, IndexerError, RemoteChainIndex};

async fn count_blocks_per_day(options: Options, db: &mut Db) -> Result<(), PluginError> {
    let index =
        RemoteChainIndex::connect_and_preflight(options, &[Capability::FollowBlocks]).await?;
    loop {
        let opened = index
            .follow_blocks(db.follow_start()?, FollowFamily::Visible)
            .await;
        let mut steps = match opened {
            Ok(steps) => steps,
            Err(IndexerError::ResnapshotRequired { .. }) => {
                db.reset()?;
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        while let Some(step) = steps.next().await {
            match step {
                Ok(FollowStep::Apply { block, checkpoint }) => {
                    let mut tx = db.begin()?;
                    tx.add_block(block.id(), block.header().utc_day())?;
                    tx.save_checkpoint(&checkpoint)?;
                    tx.commit()?;
                }
                Ok(FollowStep::Rewind { fork_point, checkpoint }) => {
                    let mut tx = db.begin()?;
                    tx.remove_blocks_above(fork_point.height)?;
                    tx.save_checkpoint(&checkpoint)?;
                    tx.commit()?;
                }
                Ok(FollowStep::Idle { freshness }) => db.record_freshness(&freshness)?,
                Ok(_) => {}
                Err(IndexerError::ResnapshotRequired { .. }) => {
                    db.reset()?;
                    break;
                }
                Err(error) => return Err(error.into()),
            }
        }
    }
}
```

An address-activity feed starts from state it cannot replay. It seeds from a
paired resume point and then follows settled chain events, saving each cursor
with the change it caused:

```rust
use futures::StreamExt;
use zinder_client::{
    Capability, ChainEventStreamFamily, EventStreamStart, IndexerError, RemoteChainIndex,
};

async fn follow_address_activity(options: Options, db: &mut Db) -> Result<(), PluginError> {
    let index = RemoteChainIndex::connect_and_preflight(
        options,
        &[Capability::ChainEventsResumePoint, Capability::WalletAddressHistory],
    )
    .await?;
    loop {
        let cursor = match db.cursor()? {
            Some(cursor) => cursor,
            None => {
                let point = index
                    .chain_events_resume_point(ChainEventStreamFamily::Settled)
                    .await?;
                db.seed(&point.snapshot(), point.through_block()).await?;
                point.resume_cursor()
            }
        };
        let opened = index
            .chain_events(EventStreamStart::AfterCursor(cursor))
            .await;
        let mut events = match opened {
            Ok(events) => events,
            Err(error) if requires_rebuild(&error) => {
                db.reset()?;
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        while let Some(event) = events.next().await {
            match event {
                Ok(envelope) => db.apply_and_save_cursor(&envelope).await?,
                Err(error) if requires_rebuild(&error) => {
                    db.reset()?;
                    break;
                }
                Err(error) => return Err(error.into()),
            }
        }
    }
}

fn requires_rebuild(error: &IndexerError) -> bool {
    matches!(
        error,
        IndexerError::ChainEventCursorExpired { .. } | IndexerError::StoreReplaced { .. }
    )
}
```

A PIR publisher replays block facts through the settled tip, requires
positive coverage for the data it reads, and publishes a dataset only after
Zinder confirms it is current:

```rust
use futures::StreamExt;
use zinder_client::{
    BlockHeightRange, Capability, DataClass, RemoteChainIndex, TipConfirmation,
};

async fn publish_pir_dataset(options: Options, out: &mut Dataset) -> Result<(), PluginError> {
    let index = RemoteChainIndex::connect_and_preflight(
        options,
        &[
            Capability::BlockFactsInRange,
            Capability::BlockIdBySelector,
            Capability::VisibleTipPin,
        ],
    )
    .await?;
    let snapshot = index.snapshot().await?;
    let settled_tip = snapshot.settled_tip_block().await?;
    let range = BlockHeightRange::inclusive(out.next_height(), settled_tip.height)?;
    snapshot
        .coverage()
        .require(&[DataClass::ResolvedInputs, DataClass::PostQuantumData], range)?;

    let mut facts = snapshot.block_facts_in_range(range).await?;
    while let Some(block) = facts.next().await {
        out.append(&block?)?;
    }
    let candidate = out.seal(settled_tip)?;
    match index.confirm_current(settled_tip).await? {
        TipConfirmation::Current(confirmation) => out.publish(candidate, &confirmation)?,
        TipConfirmation::Withheld(reason) => out.withhold(candidate, reason)?,
    }
    Ok(())
}
```

## Evidence

- Decisions 1 and 3, external plugins and no third-party hosting: judgment.
  A supervised third-party executable would make Zinder own another vendor's
  restarts, readiness, secrets, and resource limits, and the distroless
  single-binary image would force a derived image anyway. A published host
  crate would freeze runtime, store, and serving internals as a public API.
  WebAssembly and a message bus would still need the same snapshot, replay,
  and fork semantics, so they close no gap. An external plugin that cannot
  meet its freshness or throughput through public reads under measured load
  reopens placement for that plugin, through decision 2.
- Decision 2, bundled plugins: judgment. Cipherscan is the model of a narrow
  bundled plugin: it depends on core, protocol, runtime, and source crates,
  and reaches the query and Explorer roles over gRPC.
- Decision 4, Rust-only plugins: judgment. Moving fork resolution and
  freshness to the server (decisions 7 and 8) leaves the client with little
  that another language would have to rebuild. Supporting several plugin
  languages would multiply the surface the semantic-versioning gate must
  hold. A committed plugin that cannot be written in Rust reopens it.
- Decision 5, warnings as data: judgment. The PIR publisher prototype polled
  `/readyz` for freshness, which reports the reader's admission, not the age
  of the chain it serves.
- Decision 6, the service split: judgment. A plugin that needs only canonical
  data should not depend on a wallet projection, and a PostgreSQL deployment
  without one already holds every canonical fact. The name `WalletIndex`
  names the consumer's need rather than one pool.
- Decision 7, server-resolved forks: judgment backed by source reading. The
  client locator can keep a block up to three times the reorg depth below the
  fork, a shorter winning branch blocks a client resume, and the PIR
  prototype carries its own fork search
  ([#819](https://github.com/ZcashFoundation/zinder/issues/819)). A load test
  showing that long-lived follow streams harm reader latency or rolling
  upgrades reopens the placement. The steps would then move to the client,
  and the wire would still specify them.
- Decision 8, writer-attested freshness: judgment. The writer already
  publishes the node's tip and its own observations on its private chain
  view, and native responses leave the field empty
  ([#874](https://github.com/ZcashFoundation/zinder/issues/874)). A reader's
  readiness cannot tell a quiet chain from a stalled one. The stale bound of
  two idle intervals is also a judgment: a relayed or persisted attestation
  stops changing when the writer stops, so without an age bound a reader
  would keep reporting the last state, `Current` included. Two intervals
  tolerate one late observation. A writer whose observations routinely
  arrive later than that reopens the bound.
- Decision 9, spent outputs persisted per block: measured.
  [#180](https://github.com/ZcashFoundation/zinder/issues/180) measured
  read-time resolution, one random read of a producing block per transparent
  input, as the Explorer replay's bottleneck at about 350 to 400 Mainnet
  blocks per minute. Every plugin would pay that cost again. The Mainnet size
  and throughput of the persisted family are acceptance criteria of
  [#1201](https://github.com/ZcashFoundation/zinder/issues/1201). A size or
  throughput that cannot be reworked to an acceptable level reopens it.
- Decision 10, `sealed_tip` outside the epoch: judgment. The epoch is chain
  identity, a fixed-size row copied into every pin and response, and sealing
  is physical storage state.
- Decision 11, the paired resume point: judgment. A snapshot and a separately
  sampled live-tail cursor can miss or repeat the events between them. Both
  writers number events from 1, so a cursor at sequence zero would name no
  event.
- Decision 12, preflight at connect: judgment. A lazy connection reports only
  the first missing capability, as a string, at its first use.
- Decision 13, the publication boundary: judgment. A local seal records what
  the plugin built, not whether the chain it read is still Zinder's current
  chain.
- Decision 14, the scripted endpoint: judgment. A fake that implements only
  the client trait cannot exercise following, because following runs on the
  remote client.
- Decision 15, the Explorer handle: judgment. Cipherscan already uses the
  generated `ExplorerQuery` client, and without a handle each Explorer
  consumer repeats pin and paging handling.
- Decision 16, the names: judgment. Zinder has no deployment or consumer that
  needs the old names, so each rename ships without an alias. A storage term
  such as "artifact" or an epoch ID that a type does not hold misleads a
  plugin author reading the types, and a role named after a preset hides the
  protocol it serves. A name that a committed consumer cannot adopt reopens
  that name.

## Consequences

- A plugin author depends only on published crates and learns every
  condition from typed values. A breaking change to those crates is a major
  release under the semantic-versioning gate.
- Plugins, wallets, and generated clients move to the new service names,
  `CompactBlock`, and `follow_blocks` together. Checkpoints saved by
  `sync_compact_blocks` do not carry over, so a consumer restarts from a
  trusted state.
- Each follow stream holds a long-lived server stream on a reader, and the
  reader relays writer freshness to it.
- The canonical store gains a derived spent-output family. Its storage and
  write cost on Mainnet are acceptance criteria of
  [#1201](https://github.com/ZcashFoundation/zinder/issues/1201).
- PostgreSQL deployments serve native `ChainIndex`. `WalletIndex` stays on
  RocksDB until a PostgreSQL wallet projection exists.
- Operators deploy and supervise external plugins themselves, starting from
  the shipped examples.
- Zinder keeps the scripted endpoint of the `testing` feature in step with the
  server contract, because plugin test suites depend on it.
- Plugins that serve data above the settled tip, such as an address-activity
  feed on the Visible family, must handle rewinds and replace what they
  serve. PIR datasets stay at or below the settled tip
  ([ADR-0026](0026-private-information-retrieval-sidecar-boundary.md)).

## Alternatives rejected

- **Supervise third-party executables.** Zinder would own another vendor's
  restarts, readiness, secrets, and resource limits, and operators would
  still need a derived image.
- **An in-process host crate.** Its runtime, store, and serving types would
  become a public API, and every internal change would break plugins.
- **A WebAssembly host or a message bus.** Each still needs the same snapshot,
  replay, and fork semantics, and adds a runtime that Zinder must operate.
- **A plugin trait or framework over the follow stream.** It adds a second
  abstraction to learn and version. The stream and its checkpoint already fit
  a plugin's own transaction.
- **Client-side fork search.** It guesses the fork from a sparse locator, and
  every plugin would repeat it. Keeping `sync_compact_blocks` beside
  `follow_blocks` would leave two recovery contracts to support.
- **Freshness from reader readiness.** Readiness answers whether a reader
  admits traffic, not whether the chain it serves is the network's chain.
- **Resolve spent outputs at read time.** Every replay would pay one random
  read per transparent input.
- **Put `sealed_tip` in `ChainEpoch`.** It would grow a fixed identity row
  copied into every pin with a fact about physical storage.
- **One `WalletQuery` service for every read.** A deployment without a
  wallet projection could not serve canonical reads on the native contract.
- **Name the projection service `TransparentIndex`.** It names one pool
  rather than the consumer's need.
- **A cursor at sequence zero for the handoff.** Both writers number events
  from 1, so the cursor would name no event.
- **Resume silently from the earliest retained event after a replacement.**
  The plugin's state would then mix two stores' histories without any sign.

## Revision history

- 2026-12-17. Decision 1 makes an external plugin the starting point for a
  future position-keyed shielded sync artifact
  ([ADR-0014](0014-consumer-neutral-wallet-data-plane.md) decision 13).
