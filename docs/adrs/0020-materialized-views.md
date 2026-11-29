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
misread, and a schema change must name the view it changed. A view added
later must fill in history without blocking the live chain, and readers must
be able to tell partial results from complete ones.

View work is heavy and optional. Resolving transparent spends across all of
history holds hundreds of megabytes of cached outputs and issues random reads
for every cache miss. A writer that does this inside the canonical writer's
process shares that process's memory, crash, restart, and readiness, even when
no commit waits on it. A store built only by walking forward from genesis
also answers nothing about recent blocks until the walk ends.

Views have different sources. Most derive from canonical blocks, which
canonical storage can serve again at any admitted fence. Two derive from
events: the reorg-incident log records reorgs as they were observed, and the
mempool event counts record mempool arrivals. Canonical storage keeps events
only for its retention window, and a retained event does not keep the block
payload it named readable: after a replacement, height reads return the
winning branch.

A reorg can arrive while the materializer is stopped, partway through
another reorg, or after the events that named the replaced branch are gone,
and readers keep reading throughout.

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
2. **One block context per height for the views scheduled together.** The
   materializer loads each block's facts once from the canonical read
   interfaces at its admitted fence and passes them to every block-derived
   view in the same lane (decision 15): settled blocks from the `ZSHRNG02` and
   `ZSTSUP01` segments in height order, live blocks from `live_tail_block`,
   and final note-commitment roots from the stored tree-state checkpoint at
   that height or, between checkpoints, from the nearest earlier checkpoint
   and the intervening compact blocks at the same fence. Views never fetch
   block data themselves. Canonical commits never read earlier blocks
   ([ADR-0004](0004-storage-and-deployment-topologies.md)), so the materializer
   resolves the output each transparent input spends: from the blocks in hand,
   then a bounded cache of outputs earlier heights produced, and last from the
   transaction location and the producing block at the same fence. An input it
   cannot resolve stops replay, so view stores require canonical history
   complete from height 1. *Provisional:* the location-and-segment fallback
   stands subject to the performance gate of
   [#559](https://github.com/ZcashFoundation/zinder/issues/559); the
   alternative is an indexed, fence-bound spent-output source before tip-first
   history ships.
3. **A closed registry declares every bundled view.** Each entry names the
   view, its schema version, its column families, its source and history
   dependency (decision 14), and how the materializer drives it. The store
   manifest and the materializer's dispatch derive from that table.
4. **Key encodings live in the core wire module.** A view that needs a new
   key shape adds a shared helper there instead of encoding bytes inline.
5. **Admission is exact, and any row change needs a fresh store.** Every
   open, primary or secondary, requires the store's recorded container format
   and view manifest to match the running release exactly: the same view
   set, column families, and schema versions. Container format 2 holds the
   transition record of decision 6 and stores transparent address activity
   and delta transaction IDs as 32 internal-order bytes. Explorer responses render these IDs in RPC hex order
   at the protocol boundary. A mismatch fails before the store is changed.
   Opening never clears rows, resets cursors, or creates missing views. Any
   change to a view's keys or payloads, including an added field, raises
   that view's schema version. Because admission requires the exact
   manifest, the operator then rebuilds every view on a fresh path:
   block-derived views from canonical history, event-derived views as
   decision 12 allows. A change to shared metadata, cursor encodings, or the
   transition record of decision 6 raises the container format version, so
   no release admits progress it would misread.

### Published state and work in progress

6. **Each view has a published fence separate from its work in progress.** A
   view's published state is its `MaterializedViewState`: the epoch, the tip
   height and hash it reflects, the settled tip it applied, a revision, a
   revert generation, and its coverage. Its event cursor names the
   block-replay position of that published fence. Every transition,
   including a synthetic recovery or rebuild transition, has an exact target
   fence: the target tip and settled tip identities and the block-replay
   position it publishes. While a transition spans several batches, its
   transition record names the target fence, the phase (rollback or apply),
   the surviving applied tip (the height and hash of the highest block whose
   rows remain), the next rollback or apply height, and the dirty height, the
   lowest height whose rows differ from the published state. Every batch
   writes its rows, undo changes, coverage, and updated record together and
   counts undo and index deletions toward its budget, so a rollback deeper
   than one batch is paged. Only the final batch publishes: it writes the
   target as the new published state together with the matching cursor and
   applied settled tip, raises the revert generation when the transition
   reverted rows, and clears the record. Undo rows are pruned only against
   the applied settled tip of the published state, never against work in
   progress.
7. **Reader admission follows the data each result uses.** A request reads
   the published state and the rows from one snapshot. While a transition
   record exists, a field or result is affected when its dependency range
   includes any height at or above the record's dirty height. That range
   covers every row the result reads, including spend indexes recorded above
   the requested output, cumulative totals, and the canonical and wallet
   reads it composes. An affected optional field is omitted with typed
   unavailability, a request whose required dependency is affected fails as
   retryably unavailable, and an unaffected result is served, including a
   scoped completeness claim when every dependency is proven unaffected at
   one admitted fence. `ServerInfo` coverage and capability claims follow the
   same rule. A response that combines views requires every dependency at the
   same published epoch, or it fails closed. Paging follows
   [ADR-0019](0019-explorer-plane.md) decision 6.
8. **A resumed transition is validated first.** After a restart with a
   transition record, the materializer checks the record's target tip and its
   surviving applied tip against canonical storage at its new admitted fence.
   When both are still canonical, it resumes at the recorded phase and next
   height. When either was replaced, it treats the surviving applied tip as
   the view's tip, rolls back from it to the common ancestor with the current
   canonical chain within decision 10's bound, and applies toward a new
   target fence (decision 9). The record keeps the lowest dirty height it has
   seen, and the published fence and cursor stay unchanged until the final
   batch publishes.

### Recovery by source

9. **Block-derived views follow current canonical, not stale events.** A
   retained chain event is applied to block-derived views only while its
   resulting tip is still canonical at the admitted fence. Otherwise the
   materializer reconciles as the wallet projector does: it fixes a target
   fence at its admitted fence, finds the common ancestor of its surviving
   applied tip and that chain by comparing the block identities its rows
   record with canonical hashes, rolls its rows back from view-local rows and
   undo, and applies the canonical range up to the target. The target's
   block-replay position is the event sequence of that admitted fence, and
   replay continues strictly after it once the target publishes, so no later
   event is skipped and none applies twice. The canonical displaced-block
   archive is never a replay or rollback source. Event-derived views replay
   genuine envelopes on their own cursors (decision 12).
10. **Reverts have an explicit lower bound.** Undo rows cover the newest
    reorg-window heights the view applied, which always includes every height
    above its applied settled tip. A revert never reaches below the higher of
    the applied settled tip plus one and the start of the covered interval
    that holds the heights; historical and settled rows are immutable, and a
    common ancestor at the bound minus one is valid. When the first height a
    revert needs lies below that bound, or a needed hash or undo row is
    missing, the materializer fails closed: the view stops, reports damage,
    and must be rebuilt on a fresh path.
11. **An expired cursor recovers from verified intervals.** When retained
    events no longer cover a block-derived view's cursor, the materializer
    fixes a target fence at its admitted fence and checks each covered
    interval's recorded last block against it. Each interval is written
    contiguously, and each page's first block links to the interval's
    previous last hash, so a match proves that interval's rows and nothing
    else. A matching interval continues from canonical heights toward the
    target. A replaced one rolls back within decision 10's bound to a verified
    ancestor, and fails closed when the first height it must revert lies below
    that bound. The recovery publishes its target fence as decision 6
    requires.
12. **Each event stream has its own cursor, identity, and coverage.** The
    chain-event stream and the mempool-event stream each have a cursor bound
    to the stream's identity, a retention floor, and a coverage record. An
    event-derived view applies only genuine retained events, never the
    synthetic transitions block recovery dispatches. When it resumes after
    its last applied sequence `n` and the oldest retained sequence is `m`,
    nothing was missed if `m` is at most `n + 1`, and replay continues
    strictly after `n`. Otherwise the batch that applies `m` records the gap
    `[n+1, m-1]` and advances the cursor to `m`, so only nonempty gaps are
    recorded and no counter applies twice. A store on a fresh path starts its
    event coverage at the first event it applies and declares earlier coverage
    lost, unless the old store's rows, cursor, and coverage transfer together
    from an admitted source bound to the same stream identity; rows never
    transfer without them. A view whose cursor or stream no retained work
    matches stays unadvertised, with unknown coverage. *Provisional:* the
    mempool-event stream comes either, on the `rocksdb` topology, from a
    bounded secondary interface over the canonical store's retained mempool
    events, or from `IngestControl.MempoolEvents` on every topology; either
    must give the same stream identity,
    retention floor, and strict-after resume. Until the materializer reads
    it, the mempool view holds no rows and stays unadvertised.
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
15. **A height-local view has a fixed boundary and two lanes.** When a
    height-local view has no coverage, the materializer seeds it from one
    admitted fence. It fixes the boundary `B` at that fence's settled tip plus
    one and, before publishing any coverage, persists `B`, the hash of block
    `B-1`, the tail's replay position (that fence's event sequence), and an
    empty historical checkpoint. The tail lane covers `[B, t]`, inclusive,
    follows the live chain from that position, and requires its first block to
    link to the recorded hash of `B-1`; before that block it is empty, with
    `t = B-1`. The historical lane covers `[1, h]`, writes only heights below
    `B`, which were settled at the seeding fence, and checkpoints `h`
    independently of the tail's cursor. The lanes never write each other's
    heights. They join when `h = B-1`, the historical interval's last block
    hash equals the recorded hash of `B-1`, and canonical storage still holds
    that hash.
16. **A cumulative view joins at a fixed fence.** A cumulative view builds
    upward from height 1 in the historical lane. To join, it fixes a join
    fence at or below the live lane's applied settled tip and revalidates that
    fence when the build reaches it. It then publishes its totals at the join
    fence and follows the live chain from its own resume position, the join
    fence's event sequence, without first matching the moving live tip. Its
    methods stay unadvertised until it publishes, and report its own
    published fence afterwards.
17. **Readers distinguish scoped from whole-view completeness.** A
    height-bounded request is complete when every height it depends on lies
    inside one covered interval and decision 7 finds it unaffected. A
    time-bounded request is complete only over the joined range, because block
    timestamps are not monotonic in height and an uncovered height can carry
    a timestamp inside the window; before the join it returns the rows it
    holds and reports incomplete coverage. An event-derived request reports
    the gaps its range crosses, and a count window that coverage cannot prove
    reports partial or unavailable counts, never zeros. `ServerInfo` reports
    each view's verified intervals and gaps. A capability whose responses
    claim whole-history completeness, such as `explorer.transaction.history_v2`
    or the address ranking, is advertised only while the view's joined range
    reaches the published tip with a matching hash.
18. **Each pass has an explicit live budget, and history always advances.**
    Both lanes run only while `IngestControl.WriterStatus` reports
    `FOLLOWING_TIP` and the memory governor permits, and on the `rocksdb`
    topology only while the volume holds more than
    `materializer.min_free_bytes`. The memory governor applies to both lanes
    unconditionally. Each pass captures the admitted fence, applies at most a
    fixed number of live batches, and measures live lag against the captured
    fence. When that lag is within one replay batch, the pass then gives the
    historical lane, cumulative builds included, one bounded batch. Sustained
    live arrivals therefore cannot starve history, and a historical batch
    delays live following by at most one batch. Beyond the gates above,
    history waits only while live lag exceeds that bound after the live budget
    is spent. A historical checkpoint never moves a live cursor.
    The writer's phase comes from the writer, because canonical storage alone
    cannot tell catch-up from tip follow
    ([ADR-0009](0009-ingest-lifecycle-and-construction.md)).

### Canonical facts views depend on

19. **Fee and value semantics come from canonical facts read the same way on
    every path.** Views read, for each transaction, the exact ZIP-317 logical
    action count, the paid fee, the burned amount, and value deltas over an
    extensible set of pools, each explicitly known or unknown, and apply the
    marginal-fee rule admitted at that height. The live and settled read
    interfaces return identical facts with identical availability, so sealing
    a block never changes a view's rows; a release that adds such facts to
    stored segments is a canonical layout change, and the views rebuild. A
    view never hardcodes a marginal fee and never derives a paid fee by
    subtracting the block subsidy. For a transaction with transparent inputs,
    the materializer derives the paid fee as the resolved spent-output values
    plus the transaction's net shielded value balance, minus its transparent
    outputs and its burned amount. An aggregate counts the transactions whose
    contributing facts are unknown and reports them in its coverage instead
    of folding them into totals. These facts are a prerequisite of the fee
    layer. *Provisional:* they land either as a prerequisite canonical change
    or as a layer of #559.

These decisions govern the materializer that
[#559](https://github.com/ZcashFoundation/zinder/issues/559) implements, and
the architecture and reference pages describe each part as it ships. The
provisional parts of decisions 2, 12, and 19 await a maintainer choice.

The mechanism, the bundled views, and the rebuild procedure are in
[Materialized-view plane](../architecture/materialized-view-plane.md).

## Conformance cases

Each case names the durable state a crash or race leaves and what a reader
observes.

- **A maximum-depth reorg with a crash after every page.** After each crash
  the store holds the pages written so far, their undo changes, and a
  transition record naming the target fence, the phase, the surviving applied
  tip, the next height, and the dirty height; the published state is the
  pre-reorg tip. Results that depend on the dirty range are unavailable, and
  others are served at the pre-reorg state. After the final page the
  published state is the winning tip, the record is gone, and every
  block-derived row equals a fresh store that applied only the winning branch.
- **A crash after a rollback-only page.** Branch A is applied through 110, B
  forks after 103, and the first rollback page removes the rows and undo of
  110 to 107. The record holds phase rollback, surviving applied tip 106 on
  A, next height 106, and dirty height 107, and the undo rows of 104 to 106
  remain. A restart rolls back 106 to 104 and then applies B from 104;
  results that depend on heights from 107 are unavailable until B publishes.
- **A second reorg partway through a replacement.** The record names target
  B, A's undo above 103 is consumed, and B's rows through 105 are present; C
  then forks after 102 and B's events are pruned. The restart finds B's target
  replaced, rolls back from the surviving tip B105 to 102 using the undo that
  the view's own batches wrote for B and the undo of A at 103, lowers the
  dirty height to 103, and applies C toward a target fence at its admitted
  fence. On publication the block-replay cursor is that fence's event
  sequence, the incident cursor has replayed the genuine A-to-B and B-to-C
  envelopes on its own, and every block-derived row equals a fresh store on
  C. When the first height to revert lies below decision 10's bound, the view
  reports damage and serves nothing new until it is rebuilt.
- **A reorg at the boundary with history in flight.** The tail lane rolls back
  only heights above its applied settled tip; the historical lane's rows
  below `B` are untouched, and the join still checks the recorded hash of
  `B-1`. A request whose dependencies all lie in the historical interval
  below the dirty height keeps its scoped completeness claim during the
  reorg.
- **A time window with a matching block in the height gap.** History covers
  `[1, h]` and the tail `[B, t]` with `h < B-1`, and a block in `(h, B)` has a
  timestamp inside the window. The response returns the rows it holds,
  reports incomplete coverage, and makes no completeness claim; after the
  join, the same request is complete.
- **Sustained live arrivals with a finite live budget.** Each pass applies at
  most its live budget, live lag stays within one batch, and the historical
  lane advances by one batch per pass. A cumulative view that starts behind
  fixes its join fence, publishes there, and follows from that fence's event
  sequence, becoming advertised without first matching the moving tip. The
  live cursor never moves for historical work. Under memory pressure both
  lanes pause, and they resume when it clears.

## Evidence

- Decision 1: judgment. A separate process gives view work its own memory
  bound, crash, restart, and readiness, at the cost of one more process per
  Explorer deployment. Running two writers, or a canonical commit that waits
  on view state, reopens it.
- Decisions 6 and 8: judgment. A rollback can delete undo rows before any
  replacement row exists, so only a record of the phase, the surviving tip,
  and the next position tells a restart what it may still revert. A restart
  that cannot derive its resume position from the record reopens them.
- Decision 7: judgment. Height-scoped admission misses results whose rows
  live at other heights, such as a spend recorded above the requested
  output. A dependency that admission cannot enumerate reopens it.
- Decisions 9 and 11: judgment. A retained event can name a branch that
  canonical storage no longer serves, and reconciling from view-local rows to
  a target fixed at one admitted fence needs no displaced data. A
  reconciliation that needs displaced block payloads reopens them.
- Decisions 15, 16, and 18: judgment, not measured. Backfill throughput, the
  time to cover recent blocks, ingest commit latency, and the random-read cost
  of the spent-output fallback are measured by #559's performance gate; a
  result in which the historical lane costs canonical commit latency reopens
  them. Scheduling from the writer's phase rests on the evidence in
  [ADR-0009](0009-ingest-lifecycle-and-construction.md).
- Decision 19: judgment. Facts that differ between the live and settled read
  paths would make a view's rows depend on when a block sealed, breaking
  decision 13. A fee rule that canonical facts cannot express reopens it.

## Consequences

- A new view implements apply and revert for one block, declares its schema,
  source, and history dependency, and adds one registry entry.
- Replay cost per height stays one fact load for the views scheduled
  together, however many there are.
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
- During a reorg, readers lose only the fields and results that depend on the
  replaced heights, instead of seeing a partly replaced view.
- Any view schema change rebuilds every view on a fresh path, and the rebuild
  loses event history unless it is transferred with its cursor and coverage.
  Canonical storage and the wallet store are unaffected.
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
- **Resume after the last written height alone.** A rollback page can remove
  rows and undo before any replacement row exists, so that height cannot say
  what remains to revert.
- **Apply every retained event to block-derived views.** A retained event can
  name a branch that canonical storage no longer serves.
- **Admit readers by the requested height range.** A result can depend on
  rows at other heights, such as a later spend of an older output.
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

- 2026-11-29. Decision 5 names container format 2, which adds the transition record.
- 2026-11-29. Decision 1 moves the writer into the `zinder-materializer`
  process, scoping its RocksDB secondary and lock to that topology. Decisions
  6 to 8 separate the published fence from work in progress, give every
  transition an exact target fence and a record of its phase, surviving tip,
  next position, and dirty height, and validate resumed transitions.
  Decision 7 admits readers by each result's dependencies. Decisions 9 to 13
  define recovery by source: block-derived views reconcile to current
  canonical within an explicit revert bound, and each event stream keeps its
  own cursor, identity, and nonempty gap records. Decisions 14 to 18 classify
  every view and define the seeded boundary, the two lanes, the cumulative
  join fence, scoped completeness, and the live budget. Decision 19 requires
  identical canonical fee facts on every read path. Decision 5 rebuilds every
  view on any row change and versions shared progress records. Decisions 2,
  12, and 19 carry provisional parts.
- 2026-11-24. Decision 7 specifies the format 1 container and binary transparent transaction IDs.
