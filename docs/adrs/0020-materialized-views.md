# ADR-0020: Build Explorer views as rebuildable, exactly versioned projections

Status: Accepted

## Context

The Explorer serves reads that canonical storage does not index, such as
fees, address activity, and spenders. Zinder builds these as materialized
views: derived tables in a separate store, written as canonical blocks
arrive. Every view needs the same block facts, reorg handling, and crash
safety. If each view solved these itself, the views would drift apart and
replay cost would grow with every view.

Views must also survive change. A release must never open a store it would
misread, and a schema change must name the view it changed.

View work is heavy and optional. Replaying all of history reads every block
and every output each transparent input spends. A writer that does this inside the canonical writer's
process shares that process's memory, crash, restart, and readiness, even when
no commit waits on it.

A transition wider than one write batch, such as a deep reorg or a rebuild
from genesis, spans several batches. A crash between them must neither repeat
a revert whose undo is gone nor leave the views on a branch canonical storage
has replaced.

This ADR records what is decided and what the first materializer layer
([#804](https://github.com/ZcashFoundation/zinder/pull/804)) ships. That
layer's runtime contract is the `rocksdb` topology. Open follow-up contracts
are tracked in [#812](https://github.com/ZcashFoundation/zinder/issues/812),
[#813](https://github.com/ZcashFoundation/zinder/issues/813),
[#814](https://github.com/ZcashFoundation/zinder/issues/814),
[#815](https://github.com/ZcashFoundation/zinder/issues/815), and
[#817](https://github.com/ZcashFoundation/zinder/issues/817); each will amend
this ADR (or [ADR-0019](0019-explorer-plane.md) for paging continuity) when
decided.

## Decision

### Ownership and inputs

1. **One process writes the views, and wallet serving never depends on it.** The `explorer-materializer` role (`zinder run explorer-materializer`, entry point `zinder-explorer-views`) is the sole writer of `<storage.path>/materialized-views` and reads only canonical data (never the node). `zinder-ingest` never opens, waits on, or deletes data because of view state, and the materializer holds no construction or canonical retention lease. Explorer serves canonical methods before attaching views and stays ready when views fault; on a unified supervisor, view readiness never gates `/readyz` ([ADR-0015](0015-wallet-runtime-composition.md) decision 12). Process isolation, `oom_score_adj`, and memory-governor behavior live in [Materialized-view plane](../architecture/materialized-view-plane.md#who-writes-the-views-and-when).
2. **One block context per height for every view a batch dispatches.** The
   materializer loads each block's facts once per batch from the canonical read
   interfaces at its admitted fence and passes them to every block-derived
   view the batch dispatches; a view's own historical backfill or build loads
   its own. Views never fetch block data themselves. Canonical commits never
   read earlier blocks ([ADR-0004](0004-storage-and-deployment-topologies.md)),
   so the materializer reads the output each transparent input spends from
   the canonical spent-output record persisted once per block
   ([ADR-0027](0027-plugin-architecture.md) decision 9), at the same fence.
   That record replaces the materializer's own cache of earlier outputs and
   its read of each producing block. An input it cannot resolve stops replay,
   so view stores require canonical history complete from height 1.
3. **A closed registry declares every bundled view.** Each entry names the
   view, its schema version, its column families, and how the materializer
   drives it. The store manifest and the materializer's dispatch derive from
   that table.
4. **Key encodings live in the core wire module.** A view that needs a new
   key shape adds a shared helper there instead of encoding bytes inline.
5. **Each view has its own schema within a versioned container.** The 1.x container follows [ADR-0004](0004-storage-and-deployment-topologies.md) decision 9 and tracks container and per-consumer schema versions separately. Every open requires an exact match of declared consumer names, versions, and column families; incompatible manifests, added/removed consumers, or changed families are rejected without mutation and require rebuilding on a fresh store path ([Materialized-view plane](../architecture/materialized-view-plane.md#schema-versions)). Transparent address activity and delta transaction IDs use 32 internal-order bytes in storage and RPC hex in responses.

### Transitions in this layer

6. **A transition writes whole heights for shared-replay views and records post-batch progress.** Shared replay dispatches whole heights atomically per batch (first batch removes all reverted rows plus initial replacements; intermediate batches record a version-1 transition record with a conservative non-rising dirty-height watermark; final batch advances cursors and deletes the record). Separately built views (until active) and event-derived cursors stay outside shared transitions. Only the `apply` phase is written. See [Materialized-view plane](../architecture/materialized-view-plane.md#replay-and-coverage) for record invariants and decoder rules.
7. **A restart resolves the transition record before choosing new block work.** Replay resumes an `apply` record whose surviving tip is canonical only for a matching canonical target or a non-reverting synthetic target starting at the exact recorded next height; any other record stops replay (Decision 8). See `plugins/zinder-explorer-views/src/materialized_view_replay.rs::resume_point`.
8. **An unresumable recorded state stops replay instead of reconciling.** Uncanonical surviving/target tips, unsupported phases, decode errors, record mismatches, and non-retryable view write refusals write a terminal replay-stop marker (`zinder_materialized_view_replay_stopped`) until an operator rebuilds on a fresh path; retryable RocksDB/secondary failures retry. Missing undo fails the whole batch atomically. When retained events no longer cover or match the views' cursor, replay recovers from canonical heights ([Materialized-view plane](../architecture/materialized-view-plane.md#replay-and-coverage)).
9. **Reverts are path independent for block-derived rows.** After any
   sequence of reorgs, pauses, and restarts that replay completes, every
   block-derived view holds the same bytes as a fresh store that applied only
   the winning branch, however blocks were batched. A view whose key does not
   start with height keeps a per-height undo index of what it wrote. Applying
   height h prunes the undo of height h − W, where W is the canonical reorg
   window; because the views apply only blocks the canonical store already
   holds, that keeps undo for every height a canonical reorg can still
   replace. A reorg deeper than the undo the views kept, as after a window
   raised in place, fails closed under decision 8. Event-derived rows record
   what was observed and are exempt.

### Scheduling and readers

10. **View work runs only while the canonical writer follows the tip.** Because canonical storage alone cannot tell catch-up from tip follow, view writes (except undo-index pruning) wait for `IngestControl.WriterStatus` = `FOLLOWING_TIP`, the memory governor, and `explorer_materializer.min_free_bytes` ([Materialized-view plane](../architecture/materialized-view-plane.md#who-writes-the-views-and-when)).
11. **Readers see each view as its last batch left it, under fail-closed admission.** Every view write is atomic, trailing the tip on the target branch during multi-batch transitions without mixing branches. View responses check snapshot consistency, canonical chain membership (never trusting equal heights alone), the replay-stop marker, view-data revision, and the 100 ms secondary catch-up barrier; withdrawn or failed views never fail canonical methods or mark Explorer unready ([Materialized-view plane](../architecture/materialized-view-plane.md#replay-and-coverage), [Explorer plane](../architecture/explorer-plane.md#epoch-pins)).

### Inputs later layers use

12. **Fee views use the same canonical facts before and after settlement.**
    [Canonical fee facts](../architecture/storage-backend.md#canonical-fee-facts)
    preserve each value's availability. Rebuild stores that predate them.
    Views compute `logical_actions` and `zip317_conventional_fee_zat` in
    `apply_block` from canonical transparent byte counts, the admitted
    `NetworkUpgradeActivations`, and the block's network and height
    ([ADR-0028](0028-zip317-revision-3-action-counting.md)), and resolve spent
    outputs when a paid fee needs them. A total with an unknown
    contributor must be absent or explicitly labeled as a known subset with
    a count of unknown contributors. The bundled views omit incomplete
    paid totals and label partial conventional totals as known subsets.
13. **Mempool event counts consume `IngestControl.MempoolEvents`.** The
    materializer reads mempool events from the writer's control interface on
    every topology. Until it does, the mempool event counts hold no rows and
    stay unadvertised. Reopen if a topology cannot reach `IngestControl`.

The mechanism, the bundled views, and the rebuild procedure are in
[Materialized-view plane](../architecture/materialized-view-plane.md).

## Conformance cases

Each invariant below defines the durable state and reader-visible outcome across crashes and races:

- **Interrupted reorg:** Resuming after a first-batch crash completes without double-reverting and matches a fresh apply of the winning branch.
- **Replaced surviving tip or rollback-phase record:** Stops replay with `InterruptedTransitionReplaced` or `InterruptedRollbackUnsupported`, writes the replay-stop marker (staying stopped even if the stopped branch later wins again), leaves record/cursors untouched, and withdraws view methods and capabilities.
- **Expired-cursor rebuild interrupted partway:** Resumes synthetically from `next height` toward the new tip with the record's dirty height, matching a fresh apply.
- **Append on replaced branch / settled reorg while paused / branch return:** Replays canonical heights (never stale displaced events), reverts using undo data (failing atomically with `ViewWriteRefused` if undo is missing), or completes metadata-only when canonical heights already match.
- **View on replaced block / ahead of `ChainIndex` tip / mid-call write:** Unadmitted or replaced views refuse with `UNAVAILABLE` and unadvertise capabilities; height-fenced methods stop at `ChainIndex`'s reported epoch P; optional view contributions on canonical methods (`MempoolSnapshot`) are omitted without repeating the walk; a view write during multi-read view calls fails the call rather than mixing view revisions.
- **View fault, malformed record, or non-following writer:** View faults withdraw views and mark catch-up `degraded` while keeping canonical methods ready; non-contiguous records stop replay without writing; no view rows write until `WriterStatus` reports `FOLLOWING_TIP`.

## Evidence

- Decision 1: judgment. A separate process gives view work its own crash and
  readiness, at the cost of one more process per Explorer deployment; its own
  memory limit and restart come only from a layout that gives it its own
  service. Running two writers, or a canonical commit or wallet role that
  waits on view state, reopens it.
- Decision 2: measured. Resolving each input by reading its producing block
  limited Explorer view replay to about 350 to 400 Mainnet blocks per minute
  ([#180](https://github.com/ZcashFoundation/zinder/issues/180)), so the
  materializer reads the spent-output record that
  [ADR-0027](0027-plugin-architecture.md) decision 9 persists.
- Decision 5 is a judgment. Separate container and consumer versioning prevents incompatible manifests or changed column families from being misread, rejecting them without mutation until rebuilt on a fresh path. Automatic per-view rebuilding is not implemented.
- Decisions 6 to 8: judgment. A revert removes undo before replacement rows
  exist, so only a record written with each batch tells a restart what it may
  still revert, and a record resolved after new work is chosen can be
  silently replaced. A restart that cannot derive its next work from the
  record reopens them.
- Decision 10: scheduling from the writer's phase rests on the evidence in
  [ADR-0009](0009-ingest-lifecycle-and-construction.md).
- Decision 11: judgment. The per-batch visibility matches what ingest-hosted
  views exposed; a transition stopped on its record would otherwise expose a
  partial branch indefinitely, so the stop marker withdraws it.

## Consequences

- A new view implements apply and revert for one block, declares its schema,
  and adds one registry entry.
- Replay cost per height stays one fact load per batch, however many views
  it dispatches.
- An Explorer deployment runs one more process. A materializer crash stops
  neither canonical ingest nor wallet serving in any layout. Independent
  restarts hold where the materializer runs as its own service, and
  out-of-memory containment only where that service also has a memory limit
  the operator sets; under a unified supervisor, an ingest exit restarts the
  whole group, views included.
- The materializer needs the writer's control endpoint for scheduling. When
  that endpoint is down the views pause, and the Explorer keeps serving what
  they hold.
- Ingest's own historical passes no longer wait for view replay. They can run
  while the materializer replays, sharing only the volume.
- An interrupted transition whose branch canonical storage replaced requires an operator rebuild.
- Rebuilding a view leaves canonical storage and the wallet store intact.
  Event-derived views (`reorg_incidents` and `mempool_event_counts`) report
  a coverage gap on rebuild because blocks cannot reproduce past events.
- A checkpoint-bootstrapped canonical store cannot host the views, because
  they need history from height 1.
- Explorer readiness does not wait for history. Clients see partial coverage
  in the response and must not read it as complete.

## Alternatives rejected

- **Let each view load its own block data.** Replay cost would multiply by
  the number of views, and loading logic would drift.
- **One version for the whole store.** A mismatch could not name the view
  that changed, and view schemas would drift from one shared number.
- **Migrate a mismatched store on open, or add payload fields in place.** Open
  would gain migration branches, and an older release could admit rows it
  cannot read, while rebuilding from canonical history is already supported.
- **Revert by re-reading the replaced block.** After a reorg, canonical
  storage returns the new block, not the one whose rows the view wrote.
- **Resume after the last written height alone, or replay a revert again.**
  A committed revert has already consumed the undo it needs, and a later
  transition can replace the record's branch.
- **Keep the writer inside `zinder-ingest`.** View memory, crashes, and
  restarts would stay coupled to the canonical writer, and ingest's
  historical passes would keep waiting on view progress.
- **Make the writer a mode of the `explorer-query` role.** Serving availability would
  depend on writing, and two Explorer replicas would be two writers.
- **Hold a canonical retention lease, as the projector does.** A lagging view
  would hold canonical event retention for an optional workload.
- **Reading outpoints from the wallet store.** The views would depend on a
  store that another runtime owns, that may not exist, and that can lag or be
  rebuilt independently.
- **Unbounded read concurrency or larger batches during replay.** Neither
  reduces the number of spent-output reads, and both let one replay step
  saturate the volume that ingest and wallet serving share.
