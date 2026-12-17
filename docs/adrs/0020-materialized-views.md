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
layer's runtime contract is the `rocksdb` topology. The contracts later
layers implement are listed under
[Planned contracts](#planned-contracts-not-yet-decided), and each is decided
in the pull request that implements it, by editing its owning ADR in place:
this one, or [ADR-0019](0019-explorer-plane.md) for Explorer paging.

## Decision

### Ownership and inputs

1. **One process writes the views, and wallet serving never depends on
   it.** The `explorer-materializer` role (`zinder run explorer-materializer`,
   with its entry point in `zinder-explorer-views`) is the only writer
   of the view store, and the views derive only from canonical data, never
   from the node. `zinder-ingest` never opens the view store, never reads or
   waits on view state, and never deletes data because of view rows. On the
   `rocksdb` topology the materializer reads canonical storage through its own
   RocksDB secondary and holds the RocksDB primary lock on
   `<storage.path>/materialized-views` for its lifetime, so a second writer
   fails to open and a crashed writer's lock is released with its process. The
   `postgres` topology keeps the same single-writer rule under
   [ADR-0004](0004-storage-and-deployment-topologies.md)
   ([#777](https://github.com/ZcashFoundation/zinder/issues/777)); this layer
   runs only on the `rocksdb` topology. The materializer holds no construction
   lease and no canonical retention lease.
   No role waits for the materializer. The Explorer serves its canonical
   methods before it opens the view store and attaches the store once the
   materializer has recorded its manifest, retrying while it cannot admit
   one; view catch-ups run apart from canonical ones. A view fault never makes the
   Explorer unready: its readiness follows only what its canonical methods
   read, so the views never take the Explorer out of rotation. Beside
   `zinder-query`, the Explorer's readiness does not hold a unified
   supervisor's `/readyz` at all ([ADR-0015](0015-wallet-runtime-composition.md)
   decision 12). Isolation beyond that depends
   on the deployment layout. As a
   separate service, such as a native systemd unit or its own container, the
   materializer's crash and restart are its own, and a canonical writer
   restart does not restart it. Its out-of-memory kill is its own only when
   the operator gives that service a memory limit; the shipped native units
   set none, and a separate service alone gives a separate cgroup, not a
   limit. Under a unified supervisor (`zinder index` or `zinder serve`) the
   roles share one process group and one container memory limit: the
   supervisor restarts an exited materializer without stopping the other
   roles and never requires it for readiness. The materializer there makes itself
   the kernel's first out-of-memory victim and pauses replay as the
   container nears its limit, which does not cap its memory. An exit of
   ingest, the projector, or `zinder-query`, or lightwalletd compatibility
   that stops restarting, still drains the whole group;
   that shared exit boundary is a limit of the single-process-group presets, and
   [ADR-0015](0015-wallet-runtime-composition.md) decision 12 gives the rule
   for every role.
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
5. **Each view has its own schema within a versioned container.** The
   1.x container follows [ADR-0004](0004-storage-and-deployment-topologies.md)
   decision 9. A primary creates a store only at an empty location, or over
   its own interrupted creation, while it holds a lock on the store
   directory. A store it cannot list is unopenable. Opening a finished store
   never clears rows, resets cursors, or creates missing views.

   A change to a view's keys or payloads, including an added field, raises
   its schema version. The materializer automatically rebuilds that view.
   A change to the container format, such as an incompatible change to
   shared metadata or cursor encodings, raises the container version.
   Only then does the materializer rebuild all views. Readers serve a view
   only when its manifest entry, column families, and schema match.

   The container holds the transition record of decision 6 and the replay-stop
   marker of decision 8. A release resumes only transition records it can
   decode. Transparent address activity and delta transaction IDs use 32
   internal-order bytes. Explorer responses render them in RPC hex order.

### Transitions in this layer

6. **A transition writes whole heights for the views in shared replay and
   records its progress as post-batch state.** Shared replay dispatches to
   the block-keyed views that follow the shared chain-event cursor: every view
   the registry drives by replay or by a backfill that joins the live tail,
   and a separately built view, such as the transparent-address ranking, only
   once it is active. A separately built view's own progress and the
   event-derived views' cursors stay outside every transition. A transition
   applies one retained chain event, or a synthetic transition the
   materializer derives at its admitted fence to build unmaterialized heights
   or to recover an expired cursor, to the views in shared replay. Its target
   fence is the resulting tip and the settled tip (each a height and hash)
   and the event cursor those views advance to. Each batch reads the blocks
   at its heights from canonical storage at the admitted fence and applies
   whole heights in height order; when a height cannot be read, the batch
   writes nothing and replay retries. Replay applies a retained event only
   while its target tip is canonical at the admitted fence, so the heights it
   reads hold that event's branch. When the next retained event's target tip
   is not canonical, replay applies no retained event and recovers from
   canonical heights (decision 8), with or without a transition record. A
   recovery that yields with a record continues on the next pass under
   decision 7, even while the displaced event is still retained.
   The first batch of a reverting transition removes every reverted row, from
   view-local rows and undo, in the same write that applies the first
   replacement heights. Every batch but the last writes, in the same write as
   its rows, undo changes, and view states, a version 1 transition record of
   the state after that batch:
   - the target fence;
   - the phase, `apply`;
   - the surviving tip, the last block the batch applied, whether or not any
     view wrote a row for it;
   - the next height, one above the surviving tip;
   - the dirty height, a conservative watermark: no row below it differs from
     the last completed transition, and it only falls while the record
     exists, even when rows return to their earlier values; and
   - whether any batch since the last completed transition removed rows.

   A record whose surviving tip is not below its target tip, whose next height
   is not one above its surviving tip, whose dirty height is above its
   surviving tip, or whose settled tip is above its tip does not decode. The
   dirty height and the revert indicator carry forward until a transition
   completes. The last batch advances the cursors of the views in shared
   replay to the target and deletes the record in the same write. A
   transition with no heights left to apply completes in one metadata-only
   write, including a recovery whose views already hold every canonical
   height up to its fence. This layer writes only the `apply` phase and
   refuses any other with the stop in decision 8.
7. **A restart resolves the record before it chooses any block work.**
   Replay's next transition is the retained event strictly after the views'
   unanimous cursor while retained events still cover that cursor, and
   otherwise a synthetic transition at the admitted fence. A record matches a
   transition when their target fences are equal: the same tip and
   settled-tip heights and hashes and the same event cursor bytes. Version 1
   stores no origin; whether the next transition is retained or synthetic
   follows only from the cursor and retention. A recorded block is canonical
   when canonical storage at the admitted fence holds its hash at its
   recorded height in the visible best chain. Each recorded state has one
   meaning:
   - No record: each view's cursor and state describe its last completed
     transition.
   - An `apply` record whose surviving tip is canonical: when the next
     transition matches the record and its target tip is canonical, replay
     continues it at the next height without reverting again. When the next
     transition is synthetic, does not match, and starts exactly at the next
     height without a revert, replay continues toward that synthetic target
     and keeps the record's dirty height and revert indicator. Any other
     pairing stops replay.
   - Any other record stops replay (decision 8).

   Replay stops at the first transition it cannot finish in a pass, and starts
   no later transition until that one completes.
8. **A recorded state this release cannot continue stops replay instead of
   reconciling.** A record whose surviving tip, or the target tip of a
   matching transition, is not canonical stops block replay with
   `InterruptedTransitionReplaced`. A record in any phase but `apply` stops it
   with `InterruptedRollbackUnsupported`, a record this release cannot
   decode, such as a later record version, stops it with a decode error, and
   any other pairing of a record with the next transition stops it with
   `TransitionRecordMismatch`. A write that a view refuses in a way no retry
   can heal, such as a revert whose undo entry is missing or a row the view
   cannot decode, stops it with `ViewWriteRefused`; a failure that `RocksDB`
   or the canonical secondary raised anywhere in the refusal's cause is not
   one, and replay retries it, as it retries a block it cannot read. On a
   stop, the materializer writes a
   replay-stop marker with the reason into the view store in a batch of its
   own and reports it in `zinder_materialized_view_replay_stopped`. The
   marker is terminal: no later write clears it, and every later pass stops
   on it before reading the record and writes no block-derived rows, even
   when the stopped branch becomes canonical again. The operator rebuilds the
   views on a fresh path, as the
   [Explorer runbook](../runbooks/deploying-on-a-vm.md#add-the-explorer)
   describes. A revert that finds any view's undo entry for a height missing
   fails the whole write, so no view's rows, state, or cursor moves. When
   retained events no longer cover the views' cursor, the views have no
   unanimous cursor, or the next retained event's target tip is not
   canonical, the materializer checks the newest block the views applied:
   when it is canonical, it applies the canonical heights above it toward a
   target at its admitted fence; when it was replaced, it reverts the reorg
   window below it and reapplies from canonical heights. Either way the
   recovery completes at that fence. That trusts the newest applied block for
   every row below it.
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

10. **View work runs only while the canonical writer follows the tip.**
    Block replay, event-derived replay, cursor seeding, the per-view
    backfills, and the transparent-address ranking build write view rows only
    while `IngestControl.WriterStatus` reports `FOLLOWING_TIP`, the memory
    governor permits, and, on the `rocksdb` topology, the volume holds more
    than `explorer_materializer.min_free_bytes`. Replay checks these gates between
    event pages, after it reads a batch's blocks, and again under the view
    write lock before every write, and pauses while the writer constructs,
    catches up, or cannot answer. The ranking build checks them under the
    same lock before each step's write. Cursor seeding runs once at startup,
    after the gates first admit view work. The per-view backfills also wait
    until the newest block the views applied is the visible tip, by height
    and hash. The ranking build runs beside block replay over settled heights
    no higher than the views' and joins them at a settled height.
    Undo-index pruning is exempt, because it only deletes undo below the
    reorg window and frees space. Canonical storage alone cannot tell catch-up
    from tip follow, so the phase comes from the writer
    ([ADR-0009](0009-ingest-lifecycle-and-construction.md)).
11. **Readers see each view as its last batch left it, under the existing
    admission rules, unless replay stopped on a record.** The Explorer reads
    the views from its own secondary, and every view write is one atomic
    batch, so a reader sees a view before or after each batch, never inside
    one. A transition's first batch removes every reverted row together with
    its first replacement heights, and later batches append whole heights.
    Between batches, each view's state names the last block applied, on the
    target branch, stamped with the target epoch. A view therefore trails the
    canonical tip during a multi-batch transition, but never holds rows of
    both branches above their common ancestor; this is the visibility the
    views had when ingest wrote them. The admission rules that already apply
    keep applying: a response reads the view rows, state, and coverage it
    uses from one snapshot
    ([ADR-0003](0003-epoch-bound-reads-and-storage-roles.md)), claims
    completeness only with verified coverage through a view tip whose epoch,
    height, and hash match the admitted canonical tip, and binds its cursor
    as [ADR-0019](0019-explorer-plane.md) decision 6 states. The replay-stop
    marker is part of the view state a response reads, and a marker that
    cannot be read counts as present. A response that reads views from one
    snapshot checks the marker in that snapshot. Any other view-backed
    response records the marker and the secondary's catch-up generation when
    it starts, and is refused if a secondary catch-up during the request
    observed the marker appear or clear; a writer-side batch boundary alone
    does not order a reader's check before its row reads. A response that
    combines several views without one snapshot, such as `RecentTransactions`,
    is also refused when any catch-up lands between its view reads. A failed
    secondary catch-up withdraws the views as the marker does, until a
    catch-up succeeds. While the views are withdrawn, a request that requires
    a view fails as retryably unavailable, an optional view-backed field is
    left empty and named unavailable (ADR-0019 decision 4), and view
    capabilities are withheld. The view store never refuses a canonical
    method: a method whose required payload is canonical and whose view
    contribution is optional, such as freshness or enrichment, reads its
    canonical payload once and drops that contribution when a view read fails
    or the views change state during the request, and `ServerInfo` then withholds view
    capabilities and status instead of failing. The reader guarantee does not depend on the marker: every
    response that serves view rows as data of the chain it reports passes one
    admission. Its watch compares a view-data revision that every commit but
    the status refresh moves, so a response whose view rows span any view
    write, or the view store's attachment, is refused. Its views must be on
    the reported epoch's chain, as `WalletQuery` answers for that epoch,
    because equal heights cannot tell a displaced view from a current one. A
    method that reads only through a height, its range end or the reported
    tip, whichever is lower, is admitted when the views' block at that height
    is the reported chain's, however far the views extend above it, and reads
    nothing above it. A method that reads an aggregate it cannot fence is
    admitted only while the views end on the reported chain. While the epoch
    `WalletQuery` publishes trails the views, as when all its generation
    slots are pinned, those methods are therefore unavailable and retryable,
    and the fenced methods keep serving. Every response reports the epoch
    `WalletQuery` published. When membership cannot be established, the response is refused as
    retryably unavailable. Methods that join on canonical block identity and
    block summaries that mark other rows non-canonical are exempt.
    `ServerInfo` advertises each view capability only while its method's
    admission passes, within the two seconds it gives wallet capability
    discovery, and reports views live only while they are admitted, end at
    the reported tip, and carry a status younger than 30 seconds; the materializer reports them live only while their
    newest block is the canonical tip by height and hash. A secondary
    catch-up that holds the view store's catch-up barrier for more than 100
    ms counts as stalled. Each view read waits up to that long for a catch-up
    in progress, so a response whose reads straddle the start of a catch-up
    can be refused even when it does not stall; once a catch-up stalls, the
    views are withdrawn, no read waits behind it, the readiness report lists
    the views as degraded until it returns, and shutdown waits at most one
    second for it. A canonical catch-up has no such bound: canonical reads
    wait for one in progress.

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

## Planned contracts, not yet decided

Each item states requirements the design reviews of
[#790](https://github.com/ZcashFoundation/zinder/pull/790) established and the
question its implementing pull request must answer. None of them is in force
until that pull request decides it in its owning ADR: this one, or
[ADR-0019](0019-explorer-plane.md) for paging continuity.

- **Paged rollback and reconciliation
  ([#812](https://github.com/ZcashFoundation/zinder/issues/812)).** Page a
  rollback deeper than one batch with a durable phase handoff; give every
  transition an exact target fence bound to one source fence that stays
  admitted through publication; reconcile from view-local rows and undo to a
  common ancestor within an explicit revert bound; recover expired cursors
  from verified intervals; prune undo only against the published settled tip.
  Open: which undo must be kept, and against which fence, when recovery runs
  more than a reorg window ahead of the published settled tip.
- **Reader publication and dependency admission
  ([#813](https://github.com/ZcashFoundation/zinder/issues/813)).** Keep a
  published fence separate from work in progress; admit each result by a
  dependency domain defined independently of the rows found, including
  absence and aggregate inputs; define scoped completeness once and use it for
  `ServerInfo`, time windows, and whole-view capabilities. Open: whether the
  absence proof comes from the query shape or from snapshot metadata.
- **Tip-first coverage and scheduling
  ([#814](https://github.com/ZcashFoundation/zinder/issues/814)).** Seed a
  fixed boundary, its parent hash, and the tail's replay position from one
  admitted fence after materializing that fence's visible tail; join
  cumulative views at a verified settled fence; give live work positive, fair
  service under an explicit budget. Open: whether history gets a reserved
  quantum under sustained overload.
- **Event-stream identity, gaps, and transfer
  ([#815](https://github.com/ZcashFoundation/zinder/issues/815)).** Bind each
  event-derived cursor to a durable stream identity from canonical storage,
  record only nonempty gaps, and transfer rows only with their cursor and
  coverage. Open: which component mints the identity and how both read
  interfaces expose it.
- **Paging continuity across reorgs
  ([#817](https://github.com/ZcashFoundation/zinder/issues/817)).** Keep
  cursors valid across reorgs and appends that cannot change their results,
  and reject a frozen tip replaced and restored between pages. Open:
  settled-only scan scopes, retained per-revert affected heights, or both.

## Conformance cases

Each case names the durable state a crash or race leaves and what a reader
observes in this layer.

- **A reorg interrupted after its first batch.** The store holds the reverted
  rows' removal, the first replacement heights, their undo, the views' states
  at the surviving tip, and the transition record, all from one write; the
  cursors still name the previous event. A reader sees the views trailing the
  canonical tip on the target branch. A restart resumes at the next height
  without reverting again, and the result equals a fresh store that applied
  only the winning branch.
- **A surviving tip replaced while stopped.** A second reorg replaces the
  surviving tip and retention expires the old cursor. Replay stops with
  `InterruptedTransitionReplaced` before any expired-cursor recovery, leaves
  the record and cursors unchanged, and writes the replay-stop marker; the
  Explorer reports view-backed methods as retryably unavailable and
  unadvertises their capabilities.
- **A rollback-phase record.** Replay stops with
  `InterruptedRollbackUnsupported`, writes the replay-stop marker and no view
  rows, and leaves the record and cursors unchanged; the Explorer reports
  view-backed methods as retryably unavailable and unadvertises their
  capabilities.
- **An expired-cursor rebuild interrupted partway.** A synthetic transition
  commits through block 105 toward target 110 and stops; 105 stays
  canonical, the chain grows to 111, and the old cursor stays expired. The
  restart's next transition is synthetic, starts at 106 without a revert,
  does not match the record, and continues toward 111 with the record's
  dirty height; the result equals a fresh store at 111.
- **An append on a replaced branch.** The views hold A through 104, a
  retained append names A105, and a reorg has replaced A104 and A105 before
  the views apply either. Replay applies neither retained event, recovers
  from canonical heights, and never writes the replacing branch's rows above
  A's; the result equals a fresh store on the replacing branch.
- **A reorg settled while the materializer was paused.** When the
  replacement's blocks are readable at the admitted fence and the displaced
  rows' undo is present, the views revert the displaced rows and equal a
  fresh store on the winning branch. When a block cannot be read, the batch
  writes nothing and replay retries; when any view's undo entry is missing,
  the whole write fails and no view's rows, state, or cursor moves
  (decision 8).
- **A stopped branch that wins again.** Replay stopped with
  `InterruptedTransitionReplaced`, and a later reorg makes the stopped
  branch canonical again. Replay stays stopped on the marker, writes no
  rows, and keeps the record and cursors.
- **A recovery that yields over a displaced event.** The views hold A, a
  retained event names B, and C has replaced B. Recovery writes its first
  page toward C and yields while B's event is still retained; the next pass
  continues the recovery instead of selecting B, and the result equals a
  fresh store on C.
- **A branch that returns before replay sees the reorg.** The views hold A,
  and the chain moves to B and back to A before replay applies B's event.
  Recovery finds every canonical height already applied and completes in a
  metadata-only write that moves the cursors to its fence.
- **A view on a replaced block.** The views hold A, the chain replaced it
  with B at the same height or with a longer branch, and no marker is
  present, as when the marker's write failed. Every admitted method, such as
  `RecentTransactions`, `OverviewSnapshot`, `FeeSummary`, and
  `TransparentAddressDeltas`, refuses with `UNAVAILABLE` instead of serving
  A's rows beside B, whether the Explorer's canonical secondary is absent or
  still sees A, and `ServerInfo` neither advertises the views nor reports
  them live.
- **Views ahead of the reported tip.** WalletQuery holds its prior tip P
  while the views move to a block A above it. Methods that read through a
  height serve the rows at or below P and report P's epoch, and aggregates
  refuse with `UNAVAILABLE` until WalletQuery publishes A or the views
  replay its replacement.
- **A view write during a canonical method.** A backfill page lands while
  `MempoolSnapshot` walks `WalletQuery`; the response returns that walk's
  page without its view-derived parts, and the walk is not repeated.
- **A replay write during a wallet call.** A view catch-up lands while a
  method awaits `WalletQuery` between its view reads; the response is
  refused instead of pairing one view state's rows with another's freshness.
- **A revert whose undo entry is missing.** The write fails without moving
  any view's rows, state, or cursor, replay stops with `ViewWriteRefused`,
  and the Explorer withdraws the views.
- **A view fault in a running Explorer.** The view store disappears or stops
  validating. The Explorer withdraws the views, lists the view catch-up
  under `degraded`, and stays ready on its canonical methods.
- **A record that skips its successor.** A record whose next height is not
  one above its surviving tip does not decode; replay stops and writes no
  rows.
- **A writer that is not following the tip.** No view rows are written until
  `WriterStatus` reports `FOLLOWING_TIP`.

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
- Decision 5 is a judgment. Rebuilding unrelated views discards event
  history that canonical blocks cannot reproduce. A shared encoding change
  that makes another view unreadable requires a container change.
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
- An interrupted transition whose branch canonical storage replaced needs an
  operator rebuild until #812 lands.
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

## Revision history

- 2026-12-14. Decision 12 updates fee and transaction views to compute
  `logical_actions` and `zip317_conventional_fee_zat` in `apply_block` from
  canonical transparent byte counts and the admitted `NetworkUpgradeActivations`
  under [ADR-0028](0028-zip317-revision-3-action-counting.md).

- 2026-12-13. Decisions 1 and 10 name the `explorer-materializer` role and its `[explorer_materializer]` section ([ADR-0027](0027-plugin-architecture.md) decision 16).
- 2026-12-13. Decision 2 reads spent outputs from the canonical record persisted per block ([ADR-0027](0027-plugin-architecture.md) decision 9), replacing the materializer's own cache and producing-block fallback.
- 2026-12-13. Decision 1 has the unified supervisor restart an exited materializer with backoff, following ADR-0015 decision 12 ([#1233](https://github.com/ZcashFoundation/zinder/issues/1233)).
- 2026-12-13. Decision 1 limits the group drain to the exits of ingest, the projector, and the wallet readers, and keeps the Explorer beside `zinder-query` out of the supervisor's `/readyz`, following ADR-0015 decision 12 ([#1196](https://github.com/ZcashFoundation/zinder/issues/1196)).

- 2026-12-12. Decision 12 specifies fee availability across settlement, the
  canonical rebuild, and how views report incomplete totals ([#816](https://github.com/ZcashFoundation/zinder/issues/816)).
- 2026-12-12. Decision 5 scopes 1.x rebuilds to the changed views unless the container changes.

- 2026-11-29. Decision 1 drops the Explorer's wait for the view store: the Explorer attaches it once it is admissible, keeps view work off its listener startup and canonical refresh, and view faults never make it unready. Decision 8 stops replay with `ViewWriteRefused` on a write a view refuses deterministically. Decision 11 withdraws the views while a secondary catch-up fails or stalls, admits view rows within one view-data revision and only on the reported chain, through a fence height where the method has one, keeps the view store from refusing canonical methods, and limits `ServerInfo` capabilities and health to what the handlers' admissions allow.

- 2026-11-29. Decision 1 starts the Explorer once the view store's manifest is recorded. Decision 6 validates the record's height invariants and continues a recovery over a displaced retained event. Decision 8 makes the replay-stop marker terminal, fails the whole write on a missing undo entry, and completes every recovery at its fence. Decision 10 rechecks the gates after a batch's reads and under the write lock, gates the backfills on the views' tip identity, and runs the ranking build beside replay. Decision 11 refuses a multi-view response that spans a catch-up.
- 2026-11-29. Decision 1 states that a separate service gives the materializer its own cgroup but not a memory limit, which the operator sets, and that every layout bounds the Explorer's wait for the view store.
- 2026-11-29. Decision 1 moves the writer into the `zinder-materializer`
  process, scopes its RocksDB secondary and lock to that topology, and keeps
  wallet serving independent of it, with isolation stated per deployment
  layout. Decision 5 adds container format 2, the
  locked fresh-store decision, and record versions. Decisions 6 to 9 define
  the first layer's shared-replay scope, transition record, restart matching
  by target fence and canonical membership, stop conditions, and undo
  retention. Decision 10 gates all view work on the writer's phase, and
  decision 11 states what readers see under the existing snapshot,
  coverage, and cursor rules. Decisions 2, 12, and 13 settle the
  spent-output fallback, the fee-fact prerequisite, and the mempool source.
  Contracts later layers implement are tracked as planned contracts
  (#812 to #817).
- 2026-11-24. Decision 7 specifies the format 1 container and binary transparent transaction IDs.
