# ADR-0020: Build Explorer views as rebuildable, exactly versioned projections

Status: Accepted

## Context

The Explorer serves reads that canonical storage does not index, such as
fees, address activity, and spenders. Zinder builds these as materialized
views: derived tables in a separate store, written as canonical blocks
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

Views have different sources. Most derive from canonical blocks, which
canonical storage can serve again at any admitted fence. Two derive from
events: the reorg-incident log records reorgs as they were observed, and the
mempool event counts record mempool arrivals. Canonical storage keeps events
only for its retention window, and a retained event does not keep the block
payload it named readable: after a replacement, height reads return the
winning branch.

## Decision

### Ownership and inputs

1. **One process writes the views.** `zinder-materializer` (`zinder run
   materializer`) is the only writer of the view store, and the views derive
   only from canonical data, never from the node. `zinder-ingest` never opens
   the view store, never reads or waits on view state, and never deletes data
   because of view rows. On the `rocksdb` topology the materializer reads
   canonical storage through its own RocksDB secondary, and it holds the RocksDB
   primary lock on `<storage.path>/materialized-views` for its lifetime, so a
   second writer fails to open and a crashed writer's lock is released with
   its process. The `postgres` topology keeps the same single-writer rule and
   enforces it under [ADR-0004](0004-storage-and-deployment-topologies.md)
   ([#777](https://github.com/ZcashFoundation/zinder/issues/777)). The
   materializer holds no construction lease and no canonical retention lease.
2. **One shared block context per height, read at one fence.** The
   materializer loads each block's facts once from the canonical read
   interfaces at its admitted fence and passes them to every block-derived
   view: settled blocks from the `ZSHRNG02` and `ZSTSUP01` segments in height
   order, live blocks from `live_tail_block`, and final note-commitment roots
   from the stored tree-state checkpoint at that height or, between
   checkpoints, from the nearest earlier checkpoint and the intervening
   compact blocks at the same fence. Views never fetch block data themselves.
   Canonical commits never read earlier blocks
   ([ADR-0004](0004-storage-and-deployment-topologies.md)), so the materializer
   resolves the output each transparent input spends: from the blocks in hand,
   then a bounded cache of outputs earlier heights produced, and last from the
   producing block at the same fence. An input it cannot resolve stops
   replay, so view stores require canonical history complete from height 1.
3. **A closed registry declares every bundled view.** Each entry names the
   view, its schema version, its column families, its source and history
   dependency (decision 14), and how the materializer drives it. The store
   manifest and the materializer's dispatch derive from that table.
4. **Key encodings live in the core wire module.** A view that needs a new
   key shape adds a shared helper there instead of encoding bytes inline.
5. **Admission is exact, and any row change needs a fresh store.** Every
   open, primary or secondary, requires the store's recorded container format
   and view manifest to match the running release exactly: the same view
   set, column families, and schema versions. Container format 1 stores
   transparent address activity and delta transaction IDs as 32
   internal-order bytes. Explorer responses render these IDs in RPC hex order
   at the protocol boundary. A mismatch fails before the store is changed.
   Opening never clears rows, resets cursors, or creates missing views. Any
   change to a view's keys or payloads, including an added field, raises
   that view's schema version, so no release ever meets rows it cannot read,
   and the operator rebuilds the views on a fresh path.

### Published state and work in progress

6. **Each view has a published fence separate from its work progress.** A
   view's published state is its `MaterializedViewState`: the canonical epoch,
   the tip height and hash it reflects, a revision, and its coverage. Its work
   progress is its event cursor and, while one transition spans several
   batches, a transition record naming the event, the target tip the
   transition publishes, the first committed height, the reverted range, and
   the height and hash of the last block written. Every batch writes its rows,
   its undo changes, its coverage, and its work progress together. Only the
   batch that completes a transition publishes the new state, advances the
   cursor, and clears the record. A revert commits with the first replacement
   page, so a committed revert is never applied twice. Undo and index
   deletions count toward the batch budget; when the deepest revert the reorg
   window allows does not fit one batch, the revert itself is paged under the
   same record.
7. **Readers see only published state.** A request reads the published state
   and the rows from one snapshot. Paging cursors follow
   [ADR-0019](0019-explorer-plane.md) decision 6: a cursor binds the request
   bounds, the epoch, and the view's frozen tip, paging continues while the
   chain grows, and a reorg at or below the frozen tip invalidates the cursor.
   A cursor also binds the covered intervals of its first page, and later
   pages return only rows inside them, so rows the historical lane adds during
   the scan never land behind the continuation position; the response
   reports the heights outside those intervals as not covered.
   While a transition record exists,
   a request that touches a height at or above the record's lowest affected
   height, claims completeness, or selects a wallet epoch through view state
   fails as retryably unavailable. Requests over other heights are served at
   the published state. A response that combines views requires every view at
   the same published epoch, or it fails closed.
8. **A resumed transition is validated first.** After a restart with a
   transition record, the materializer checks the record's target tip and its
   last written block against canonical storage at its new admitted fence.
   When both are still canonical, it continues after the last written height.
   When either was replaced, it reverts the partial generation and any
   published rows above the common ancestor (decision 10), then reconciles to
   the current canonical chain (decision 9).

### Recovery by source

9. **Block-derived views follow current canonical, not stale events.** A
   retained chain event is applied to block-derived views only while its
   resulting tip is still canonical at the admitted fence. When a later
   replacement made it unreadable, the materializer reconciles as the wallet
   projector does: it finds the common ancestor of its published tip and the
   canonical chain by comparing the block identities its own rows record with
   canonical hashes, reverts its rows above that ancestor from view-local rows
   and undo, and applies the canonical range up to the readable fence. The
   canonical displaced-block archive is never a replay or rollback source.
10. **Reverts have an explicit lower bound.** Undo rows are kept for the
    newest reorg-window heights the view applied, which always covers every
    height above the settled tip of the last event it applied. A revert never
    reaches below the higher of that settled tip plus one and the start of the
    covered interval that holds the heights; historical and settled rows are
    immutable. A common ancestor at the bound minus one is therefore valid.
    When the first height a revert would need lies below that bound, or a
    needed hash or undo row is missing, the materializer fails closed: the
    view stops, reports damage, and must be rebuilt on a fresh path.
11. **An expired cursor recovers from verified intervals.** When retained
    events no longer cover a block-derived view's cursor, the materializer
    checks each covered interval's recorded last block against canonical
    storage. Each interval is written contiguously, and each page's first
    block links to the interval's previous last hash, so a match proves that
    interval's rows and nothing else. A matching interval continues from
    canonical heights. A replaced one rewinds within decision 10's bound to a
    verified ancestor, and fails closed when the first height it must revert
    lies below that bound.
12. **Each event stream has its own cursor and coverage.** The chain-event
    stream and the mempool-event stream each have their own cursor, retention
    floor, and coverage record. An event-derived view applies only genuine
    retained events, never the synthetic transitions block recovery
    dispatches. When its cursor expires, it keeps its committed rows and, in
    one batch, records the inclusive gap `[n+1, m-1]` between the last applied
    sequence `n` and the oldest retained `m`, applies event `m`, and advances
    its cursor to `m`, so no retained event is skipped and no counter is
    applied twice. The mempool-event stream comes from the canonical
    store's retained mempool events through the same secondary; until the
    materializer reads it, the mempool view holds no rows and stays
    unadvertised. A rebuild on a fresh path loses event history unless the
    old store's event-derived rows are transferred, and the new store's
    coverage starts at its first applied event.
13. **Reverts are path independent for block-derived rows.** After any
    sequence of reorgs, pauses, and restarts, every block-derived view holds
    the same bytes as a fresh store that applied only the winning branch,
    however blocks were batched. A view whose key does not start with height
    keeps a per-height undo index of what it wrote. Event-derived rows record
    what was observed and are exempt.

### Coverage and scheduling

14. **Every bundled view declares its source and history dependency.**
    Height-local views derive the rows for a height from that height's
    canonical facts and resolved spent outputs, so they build in any order:
    block summaries, recent transactions, transaction history, transaction
    fees, transparent outpoint spends, transparent address activity and
    deltas, block production times, commitment-root search, value-pool flows,
    and the conventional-fee, paid-fee, and transaction-component
    distributions. Cumulative views depend on every earlier height and build
    only upward from height 1: the transparent-address ranking, the Ironwood
    migration totals, and the value-pool balance history. The reorg-incident
    log derives from chain events and the mempool event counts from mempool
    events.
15. **A height-local view has a fixed boundary and two lanes.** When the view
    has no coverage, the materializer fixes its boundary `B` once, at the
    settled tip of the last applied event plus one, and persists `B` with the
    hash of block `B-1` before it publishes any coverage. The tail lane
    covers `[B, t]`, inclusive, and follows the live chain; before its first
    block it is empty, with `t = B-1`. The historical lane covers `[1, h]`
    and writes only heights below `B`, which were settled when `B` was fixed.
    The lanes never write each other's heights. They join when `h = B-1` and
    the canonical hash at `B-1` still equals the recorded hash.
16. **A cumulative view publishes only complete totals.** It builds upward
    from height 1 in the historical lane, publishes no rows until it reaches
    the live lane's height across a contiguous, hash-consistent boundary, and
    its methods stay unadvertised until then.
17. **Readers distinguish scoped from whole-view completeness.** A
    height-bounded request is complete when its range lies inside one covered
    interval. A time-bounded request is complete only over the joined range,
    because block timestamps are not monotonic in height and an uncovered
    height can carry a timestamp inside the window; before the join it
    returns the rows it holds and reports incomplete coverage. An
    event-derived request reports the gaps its range crosses, and a count
    window that coverage cannot prove reports partial or unavailable counts,
    never zeros. `ServerInfo` reports each view's verified intervals and gaps.
    A capability whose responses claim whole-history completeness, such as
    `explorer.transaction.history_v2` or the address ranking, is advertised
    only while the view's joined range reaches the published tip with a
    matching hash.
18. **Live work has bounded priority, and history always advances.** Both
    lanes run only while `IngestControl.WriterStatus` reports
    `FOLLOWING_TIP`, the memory governor permits, and the volume holds more
    than `materializer.min_free_bytes`; the memory governor applies to both
    lanes unconditionally. Each pass applies pending live transitions first.
    When the live lane's lag is within one replay batch, the pass then gives
    the historical lane one bounded batch, so sustained live arrivals cannot
    starve history and a historical batch cannot delay live following by more
    than one batch. History pauses only while memory is degraded, space is
    low, or live lag exceeds that bound. A historical checkpoint never moves
    the live cursor, and a cumulative view's build never gates the live lane.
    The writer's phase comes from the writer because canonical storage alone
    cannot tell catch-up from tip follow
    ([ADR-0009](0009-ingest-lifecycle-and-construction.md)).

### Canonical facts views depend on

19. **Fee and value semantics come from canonical facts.** Views read the
    exact ZIP-317 logical action count, the paid fee, the burned amount, and
    the per-pool value deltas that canonical storage records for each
    transaction, and apply the marginal-fee rule admitted at that height. A
    view never hardcodes a marginal fee and never derives a paid fee by
    subtracting the block subsidy. The canonical writer records the logical
    action count from the raw transaction bytes and the paid fee and burn
    where the transaction alone proves them, on both the settled and the live
    path. For a transaction with transparent inputs, the materializer derives
    the paid fee from the spent outputs it resolves. A value canonical storage
    does not record, including on segments written before these facts
    existed, is reported as unknown.

Decision 1, decisions 6 through 12, and decisions 14 through 19 are the
ratified contract for
[#559](https://github.com/ZcashFoundation/zinder/issues/559).

The mechanism, the bundled views, and the rebuild procedure are in
[Materialized-view plane](../architecture/materialized-view-plane.md).

## Conformance cases

Each case names the durable state a crash or race leaves and what a reader
observes.

- **A maximum-depth reorg with a crash after every page.** After each crash
  the store holds the pages written so far, their undo changes, and a
  transition record naming the target tip and the last written block; the
  published state is the pre-reorg tip. Requests touching the reverted range
  are retryably unavailable, and others are served at the pre-reorg state.
  After the final page, the published state is the winning tip, the record
  is gone, and every block-derived row equals a fresh store that applied only
  the winning branch.
- **A second reorg and event expiry during restart.** The record names target
  B, canonical storage now holds C, and the events for B are pruned. The
  materializer finds B's target replaced, reverts the partial generation and
  the published rows above the common ancestor from view-local undo, and
  applies C. Readers see the affected range unavailable until C is
  published, then rows equal to a fresh store on C. When the first height to
  revert lies below decision 10's bound, the view reports damage and serves
  nothing new until it is rebuilt.
- **A reorg at the boundary with history in flight.** The tail lane reverts
  only heights above the settled tip of its last applied event; the
  historical lane's rows below `B` are untouched, and the join still checks
  the recorded hash of `B-1`. Height-bounded requests below `B` keep being
  served from historical coverage while the tail transition is unavailable.
- **A time window with a matching block in the height gap.** History covers
  `[1, h]` and the tail `[B, t]` with `h < B-1`, and a block in `(h, B)` has a
  timestamp inside the window. The response returns the rows it holds,
  reports incomplete coverage, and makes no completeness claim; after the
  join, the same request is complete.
- **Sustained live arrivals with spare capacity.** Live lag stays within one
  batch, the historical lane advances by one batch per pass, its coverage
  never regresses, and the live cursor is never moved by historical work.
  Under memory pressure both lanes pause, and they resume when it clears.

## Evidence

- Decision 1: judgment. The canonical writer's commit path never waited on
  views, but the views shared its process. A separate process gives them
  their own memory bound, crash, restart, and readiness, at the cost of one
  more process per Explorer deployment. Running two writers, or a canonical
  commit that waits on view state, reopens it.
- Decision 6: observed in code. The transparent-address ranking deletes each
  height's undo journal when it reverts that height, so a reorg replayed after
  its first page committed fails with a missing journal unless the revert is
  recorded as committed.
- Decision 9: observed in code. Replay hydrates a retained event's committed
  range from current canonical heights, which after a later replacement hold
  the winning branch, not the block the event named. The wallet projector
  already validates retained events against current canonical and reconciles
  to a readable fence.
- Decision 18, scheduling from the writer's phase: measured. On a Mainnet
  canary, view replay running beside canonical catch-up and backfills
  projected a multi-day drain and added compaction stalls
  ([ADR-0009](0009-ingest-lifecycle-and-construction.md)).
- Decisions 15 and 18, tip-first history and lane priority: judgment, not
  measured. Backfill throughput, the time to cover recent blocks, and the
  random reads of the spent-output fallback on Mainnet have no measurement. A
  measurement in which the historical lane costs canonical commit latency
  reopens them.
- Decision 19: observed in code. The supplement writer records the logical
  action count only for transactions without transparent inputs and records
  no paid fee or burn, so views compute conventional fees from a fixed
  marginal fee today.

## Consequences

- A new view implements apply and revert for one block, declares its schema,
  source, and history dependency, and adds one registry entry.
- Replay cost per height stays one fact load, however many views exist.
- An Explorer deployment runs one more process. Run as its own service, a
  materializer crash or out-of-memory kill stops neither canonical ingest nor
  wallet serving, and a canonical writer restart does not restart the views.
  Under a preset supervisor, its unexpected exit drains the supervised group,
  as any role's does.
- The materializer needs the writer's control endpoint for scheduling. When
  that endpoint is down the views pause, and the Explorer keeps serving what
  they publish.
- Ingest's own historical passes no longer wait for view replay. They can run
  while the materializer replays, sharing only the volume.
- A reorg makes the reverted heights briefly unavailable to Explorer readers
  instead of exposing a partly replaced view.
- Upgrading to a release that changes any view's schema, or adds or removes a
  view, requires rebuilding the views on a fresh path, and the rebuild loses
  event history unless it is transferred. Canonical storage and the wallet
  store are unaffected.
- A checkpoint-bootstrapped canonical store cannot host the views, because
  they need history from height 1.
- Explorer readiness does not wait for history. Clients see partial coverage
  in the response and must not read it as complete.

## Alternatives rejected

- **Let each view load its own block data.** Replay cost would multiply by
  the number of views, and loading logic would drift.
- **One version for the whole store.** A change to one view would invalidate
  all of them.
- **Migrate a mismatched store on open, or add payload fields in place.** Open
  would gain migration branches, and an older release could admit rows it
  cannot read, while rebuilding from canonical history is already supported.
- **Revert by re-reading the replaced block.** After a reorg, canonical
  storage returns the new block, not the one whose rows the view wrote.
- **Apply every retained event to block-derived views.** A retained event can
  name a branch that canonical storage no longer serves.
- **Infer completeness from a shared tip.** A shared tip cannot prove that
  one view is contiguous or that its rows come from the same snapshot.
- **Keep the writer inside `zinder-ingest`.** View memory, crashes, and
  restarts would stay coupled to the canonical writer, and ingest's
  historical passes would keep waiting on view progress.
- **Make the writer a mode of `zinder-explorer`.** Serving availability would
  depend on writing, and two Explorer replicas would be two writers.
- **Hold a canonical retention lease, as the projector does.** A lagging view
  would hold canonical event retention for an optional workload, while
  complete history already lets block-derived views rebuild across an
  expired cursor.
- **Build only forward from genesis.** Recent blocks would wait for all of
  history.
- **Build history downward from the tail.** Recent history would arrive
  first, but every spend of an older output would miss the cache that an
  upward walk keeps warm.
- **Reading outpoints from the wallet store.** The views would depend on a
  store that another runtime owns, that may not exist, and that can lag or be
  rebuilt independently.
- **Unbounded read concurrency or larger batches during replay.** Neither
  reduces the number of spent-output reads, and both let one replay step
  saturate the volume that ingest and wallet serving share.
- **Treat time coverage as height coverage.** Block timestamps are not
  monotonic in height, so a time window whose endpoints fall in the tail can
  still match an uncovered historical block.

## Revision history

- 2026-11-29. Decision 1 moves the writer into the `zinder-materializer`
  process, scoping its RocksDB secondary and lock to that topology. Decisions
  6 to 8 separate published state from work progress and validate resumed
  transitions. Decisions 9 to 13 define recovery by source: block-derived
  views reconcile to current canonical within an explicit revert bound, and
  each event stream keeps its own cursor and gap records. Decisions 14 to 18
  classify every view and define the fixed boundary, the two lanes, scoped
  completeness, and lane priority. Decision 19 names the canonical fee facts
  views depend on. Decision 5 drops in-place payload fields, and the
  conformance cases list the crash and race outcomes the implementation must
  meet.
- 2026-11-24. Decision 7 specifies the format 1 container and binary transparent transaction IDs.
