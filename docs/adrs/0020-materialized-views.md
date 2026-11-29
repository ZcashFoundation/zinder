# ADR-0020: Build Explorer views as rebuildable, exactly versioned projections

Status: Accepted

## Context

The Explorer serves reads that canonical storage does not index, such as
fees, address activity, and spenders. Zinder builds these as materialized
views: derived tables in a separate RocksDB store, written as canonical blocks
arrive. Every view needs the same block facts, reorg handling, and crash
safety. If each view solved these itself, the views would drift apart and
replay cost would grow with every view.

Views must also survive change. A change to one view should not force a
rebuild of the others, and a release must never open a store it would
misread. A view added later must fill in history without blocking the live
chain, and readers must be able to tell partial results from complete ones.

View work is heavy and optional. Resolving transparent spends across all of
history holds hundreds of megabytes of cached outputs and issues random reads
for every cache miss. A writer that does this inside the canonical writer's
process shares that process's memory, crash, restart, and readiness, even when
no commit waits on it. A store built only by walking forward from genesis
also answers nothing about recent blocks until the walk ends, which a
Mainnet canary projected at several days.

## Decision

1. **Views are rebuildable projections of canonical data, written by one
   isolated process.** `zinder-materializer` (`zinder run materializer`) is
   the only writer of the view store. It reads canonical storage only through
   its own RocksDB secondary and never through the node. `zinder-ingest`
   never opens the view store, never reads or waits on view state, and never
   deletes data because of view rows. The Explorer and every other reader
   open the view store as secondaries.
2. **One shared block context per height.** The materializer loads each
   block's facts once from the canonical read interfaces and passes them to
   every view: settled blocks from the `ZSHRNG02` and `ZSTSUP01` segments in
   height order, live blocks from `live_tail_block`. Views never fetch block
   data themselves.
3. **A closed registry declares every bundled view.** Each entry names the
   view, its schema version, its column families, how the materializer drives
   it, and its history dependency (decision 9). The store manifest and the
   materializer's dispatch derive from that table.
4. **Rows and progress commit together.** A view's rows, its state, its
   coverage, its undo rows, and its progress are written in one batch. Its
   progress is its chain-event cursor and, while one transition spans several
   batches, a transition record naming that event, whether its revert has
   committed, and the last height its replacement wrote. A batch lost in a
   crash loses its progress too, so the next run re-derives exactly those
   rows, and a committed revert is never applied twice.
5. **Key encodings live in the core wire module.** A view that needs a new
   key shape adds a shared helper there instead of encoding bytes inline.
6. **Reverts are path independent.** After any sequence of reorgs, every
   view must hold the same bytes as a fresh store that applied only the
   winning branch, however blocks were batched or the materializer was
   paused. A view whose key does not start with height keeps a per-height
   undo index of what it wrote. The index is kept for the reorg window above
   the settled tip of the last event the view applied, not the writer's
   current one, because no revert reaches below a settled tip
   ([ADR-0010](0010-reorg-window-and-displaced-blocks.md)) and the view
   learns of a settlement only by applying it. A revert reads only the view's
   own height-keyed rows and undo index, never displaced blocks from
   canonical storage.
7. **Admission is exact.** Every open, primary or secondary, requires the
   store's recorded container format and view manifest to match the running
   release exactly: the same view set, column families, and schema versions.
   Container format 1 stores transparent address activity and delta transaction
   IDs as 32 internal-order bytes. Explorer responses render these IDs in RPC
   hex order at the protocol boundary.
   A mismatch fails before the store is changed. Opening never clears rows,
   resets cursors, or creates missing views.
8. **Schema changes need a fresh store.** A key or payload change raises that
   view's schema version, and the operator rebuilds the views on a new path
   from canonical history that is complete from height 1. A view may add a
   payload field without a version change only when the current reader still
   decodes every older row.
9. **Coverage is explicit, and a view's source sets its shape.** Each
   registry entry declares one of three history dependencies. A height-local
   view derives the rows for a height from that height's canonical facts and
   the transparent outputs its inputs spend, so it can build any range in any
   order. A cumulative view, such as the transparent-address ranking, depends
   on every earlier height and builds only upward from height 1. An
   event-derived view, such as the reorg-incident log or the mempool event
   counts, consumes chain or mempool events rather than block contexts, so
   canonical heights cannot rebuild it. A block-derived view's coverage is a
   `MaterializedViewCoverageIntervals` record: a tail interval that starts at
   a fixed boundary and follows the live chain, and a historical interval that
   grows upward from height 1. Each interval records its epoch, last height,
   hash, and revision, and the two join into one contiguous range once the
   historical interval reaches the tail boundary. An event-derived view's
   coverage is the event range it applied: the first event it holds and every
   gap it could not apply. A request reads the coverage record and the rows
   from one snapshot, and paging cursors fail closed when that fence goes
   stale. A response that claims completeness requires the joined range
   through the fenced tip with a matching hash.
10. **History builds tip-first in the background.** When a height-local view
    has no coverage, the materializer fixes its tail boundary once, at the
    canonical settled tip plus one, and never moves it. The tail interval
    covers the boundary through the tail's last height, both inclusive, and
    builds first, so recent blocks are served before any history is built.
    The historical interval then grows upward from height 1 as bounded
    background work that reads canonical storage only, writes only heights
    below the boundary, and resumes after a restart. The two join once the
    historical interval's last height reaches the boundary minus one. Every
    height below the boundary was settled when the boundary was fixed, and
    settled heights never change, so the historical build writes rows no
    reorg can touch. As the view applies settlements past the boundary, the
    tail's settled prefix becomes immutable too: a reorg reverts only tail
    heights above the settled tip of the last event the view applied. A
    cumulative view builds from
    height 1 beside the others and joins the live chain only across a
    contiguous, hash-consistent boundary.
11. **The materializer follows canonical storage under the projector's fence
    and epoch rules.** Each pass catches its canonical secondary up to the
    writer's newest published fence and reads only at that admitted fence.
    Retained chain events apply one at a time in event order, and a reorg
    reverts the replaced heights before the replacement applies, so a reorg
    the writer committed and settled while the materializer was paused is
    reverted before the view adopts any later settled tip. A view's cursor
    records the last event it applied completely. A transition wider than one
    batch commits its revert with its first replacement page, records its
    progress in every batch (decision 4), and advances the cursor to its
    event only in the batch that writes its last page. A rebuild from
    canonical heights advances the cursor to the admitted fence only in the
    batch that writes the last height of its range. After a crash, the
    materializer resumes at the persisted progress: an interrupted transition
    whose revert committed continues after its last written height without
    reverting again, one whose revert did not commit starts over, and every
    later event follows. The materializer holds no canonical retention
    lease.
    When a block-derived view's cursor falls out of retention, the
    materializer compares the hash of the view's newest checkpointed block
    with the canonical block at that height. A match proves every row at or
    below it canonical, because blocks commit to their parents. A mismatch
    reverts the reorg window below the view's newest height, from the view's
    own rows. Either way, the view then rebuilds from canonical heights,
    which complete history from height 1 permits. An event-derived view's expired cursor restarts it at the oldest
    retained event, and the skipped events stay a recorded gap that no later
    replay fills. The materializer schedules from the writer's reported
    phase: view work runs only while `IngestControl.WriterStatus` reports
    `FOLLOWING_TIP`, and pauses while the writer constructs, catches up, or
    cannot be reached.
12. **The store has one owner and no lease.** `zinder-materializer` is the
    only process that opens `<storage.path>/materialized-views` as a primary,
    and it holds that store's RocksDB lock for its lifetime, so a second
    writer fails to open and a crashed writer's lock is released with its
    process. No construction or build lease exists, because the views have no
    unpublished construction phase to protect: every batch publishes rows and
    progress together. The canonical fence a view reflects is the cursor in
    its own rows (decision 11), not a lease, so a restarted materializer
    resumes at its persisted cursors and coverage at once.
13. **Partial history is served as partial.** A height-bounded method is
    complete when its range lies inside one covered interval. A time-bounded
    method is complete only over the joined range, because block timestamps
    are not monotonic in height: a block outside the covered intervals can
    carry a timestamp inside the requested window. Before the intervals join,
    a time-bounded response returns the rows it holds and reports incomplete
    coverage. An event-derived method reports the gaps its range crosses. No
    method reports missing coverage as zeros. A capability whose
    responses claim completeness, such as `explorer.transaction.history_v2`
    or the address ranking, is advertised only while the view's joined range
    reaches the fenced tip. `ServerInfo` reports each view's intervals.
14. **Fee and value semantics come from canonical facts.** Views read the
    ZIP-317 logical action count, the paid fee, and the burned amount that
    canonical storage records for each transaction, and apply the marginal-fee
    rule admitted at that height. A view never hardcodes a marginal fee and
    never derives a paid fee by subtracting the block subsidy. A transaction
    whose canonical facts lack a value reports it as unknown. Canonical
    commits never read earlier blocks
    ([ADR-0004](0004-storage-and-deployment-topologies.md)), so the value of an
    output a transparent input spends is resolved by the materializer: from
    the blocks in hand, then a bounded cache of outputs earlier heights
    produced, and last from the producing block in canonical storage.

Decision 1 and decisions 9 through 14 are the ratified contract for
[#559](https://github.com/ZcashFoundation/zinder/issues/559).

The mechanism, the bundled views, and the rebuild procedure are in
[Materialized-view plane](../architecture/materialized-view-plane.md).

## Evidence

- Decisions 1, 11, and 12: judgment. The canonical writer's commit path never
  waited on views, but the views shared its process. A separate process gives
  them their own memory bound, crash, restart, and readiness, at the cost of
  one more process per Explorer deployment. Running two writers, or a
  canonical commit that waits on view state, reopens them.
- Decision 11, scheduling from the writer's phase: measured. On a Mainnet
  canary, view replay running beside canonical catch-up and backfills
  projected a multi-day drain and added compaction stalls
  ([ADR-0009](0009-ingest-lifecycle-and-construction.md)). The canonical store
  cannot tell catch-up from tip follow, so the materializer asks the writer.
- Decision 10, tip-first history: judgment, not measured. Backfill throughput
  and the time to cover recent blocks on Mainnet have no measurement. A
  measurement in which the historical build costs canonical commit latency
  reopens it.
- Decision 14, spends resolved in the materializer: judgment. Recording spent
  output values in canonical storage would make every commit read earlier
  blocks. The remaining random reads on cache misses are not measured on
  Mainnet.

## Consequences

- A new view implements apply and revert for one block, declares its schema
  and history dependency, and adds one registry entry.
- Replay cost per height stays one fact load, however many views exist.
- An Explorer deployment runs one more process. A materializer crash or
  out-of-memory kill stops neither canonical ingest nor wallet serving, and a
  canonical writer restart does not restart the views.
- The materializer needs the writer's control endpoint for scheduling. When
  that endpoint is down the views pause, and the Explorer keeps serving what
  they hold.
- Ingest's own historical passes no longer wait for view replay. They can run
  while the materializer replays, sharing only the volume.
- Upgrading to a release that changes any view's schema, or adds or removes a
  view, requires rebuilding the views on a fresh path. Canonical storage and
  the wallet store are unaffected.
- A checkpoint-bootstrapped canonical store cannot host the views, because
  they need history from height 1.
- An additive payload field is forward-only. Rolling back past it requires
  rebuilding the affected views.
- Explorer readiness does not wait for history. Clients see partial coverage
  in the response and must not read it as complete.
- The PostgreSQL topology reuses this boundary: a materializer on PostgreSQL
  reads the same canonical model through its own connections
  ([#777](https://github.com/ZcashFoundation/zinder/issues/777)).

## Alternatives rejected

- **Let each view load its own block data.** Replay cost would multiply by
  the number of views, and loading logic would drift.
- **One version for the whole store.** A change to one view would invalidate
  all of them.
- **Migrate a mismatched store on open.** Open would gain migration
  branches, while rebuilding from canonical history is already supported.
- **Revert by re-reading the replaced block.** After a reorg, canonical
  storage returns the new block, not the one whose rows the view wrote.
- **Infer completeness from a shared tip.** A shared tip cannot prove that
  one view is contiguous or that its rows come from the same snapshot.
- **Keep the writer inside `zinder-ingest`.** View memory, crashes, and
  restarts would stay coupled to the canonical writer, and ingest's
  historical passes would keep waiting on view progress.
- **Make the writer a mode of `zinder-explorer`.** Serving availability would
  depend on writing, and two Explorer replicas would be two writers.
- **Hold a canonical retention lease, as the projector does.** A lagging view
  would hold canonical event retention for an optional workload, while
  complete history already lets the views rebuild across an expired cursor.
- **Build only forward from genesis.** Recent blocks would wait for all of
  history.
- **Build history downward from the tail.** Recent history would arrive
  first, but every spend of an older output would miss the cache that an
  upward walk keeps warm.
- **Schedule from canonical storage alone.** Persisted evidence shows the
  writer's fence, not whether it is catching up.
- **Treat time coverage as height coverage.** Block timestamps are not
  monotonic in height, so a time window whose endpoints fall in the tail can
  still match an uncovered historical block.

## Revision history

- 2026-11-29. Decisions 1, 11, and 12 move the writer into the
  `zinder-materializer` process with its own canonical secondary, phase-based
  scheduling, store ownership without a lease, and cursors that advance only
  with a fully applied transition. Decisions 4 and 6 record transition
  progress so a committed revert is never repeated, and tie undo retention to
  the settled tip the view applied. Decisions 9 and 10 replace single-range
  coverage with a fixed, inclusive tail boundary and an upward historical
  interval for block-derived views and event ranges with gaps for event-derived views, and decisions 13
  and 14 define partial-history advertisement, time-bounded completeness, and
  canonical fee facts.
- 2026-11-24. Decision 7 specifies the format 1 container and binary transparent transaction IDs.
