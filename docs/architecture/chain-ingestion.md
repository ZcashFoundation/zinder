# Chain ingestion

This page explains how `zinder-ingest` builds and maintains the canonical
store, the block facts and indexes that every other runtime reads. It is for
operators and contributors who need to predict what ingest does on first start,
at the tip, on a reorg, after a restart, and when a node fails.

`zinder-ingest` is the only process that writes the canonical store. It works in
two phases:

1. **Fresh construction.** With no store on disk, ingest bulk-builds one from
   genesis to one reorg window below the node's tip at that moment, in a
   staging directory. Readers see nothing until the build is published.
2. **Continuous following.** With a published store, ingest polls the node and
   appends one block at a time, or replaces recent blocks after a reorg.

Ingest picks the phase from what is on disk, not from a setting. It moves from
construction to following once, when it publishes the build. Following then
appends the newest window of blocks and those mined during construction.

## Startup sequence

1. Acquire the canonical build lock (`<parent>/<name>.build-lock`) for
   `storage.path` before inspecting store or staging state, upgrading the
   schema, or deleting anything. A second writer targeting the same canonical
   path refuses with `CanonicalStoreError::BuildInProgress` naming the lock and
   path. See [Storage backend](storage-backend.md#build-lock).
2. Check every configured node endpoint. See
   [What ingest checks before it writes](#what-ingest-checks-before-it-writes).
3. Admit the canonical store: open the published store at `storage.path`, or
   install a published build left in staging, or discard unpublished staging
   and construct a fresh store.
4. Record the node's activation table and the configured reorg window in the
   store when they extend what it already holds.
5. Start the mempool owner, when the private control listener is configured,
   and, with fallback endpoints, the standby monitor.
6. Follow the chain and serve the private control API to the projector and
   readers.

An existing store whose network, raw-blob retention, build plan, or schema
does not match fails startup unchanged. So does a configured reorg window
smaller than the store's. See
[Reorgs and the reorg window](#reorgs-and-the-reorg-window).

Network-upgrade activation heights come from the node. A node table that only
adds or moves activations above the store's tip becomes a new schedule
revision. A change at or below the tip fails startup. See
[ADR-0008](../adrs/0008-consensus-parameters-from-the-node.md).

## Fresh construction

Construction fixes its target before it loads data: one reorg window
(`ingest.reorg_window_blocks`) below the node's tip at that moment, or
`ingest.run_overrides.target_height` if lower. When the node's chain is
shorter than the window, the target is the first block the store retains. It
starts at genesis unless `ingest.run_overrides.checkpoint_height` names a
checkpoint.

Stopping a window below the tip keeps a reorg of the node's newest blocks from
orphaning the build. The build tip is the published store's settled tip.
Without a lower run target, that is the settled tip the store would have had if
construction built to the node's tip. Following then appends the remaining
newest blocks one at a time, as in
[Continuous following](#continuous-following), before ingest reports ready.

Ingest fetches blocks in bounded batches, prepares them in parallel, and writes
them in order. For a JSON-RPC `getblock` batch, each requested ID must appear
once in the reply. A short reply or a repeated ID causes ingest to report
`SourceProtocolMismatch` for the batch before assigning any reply to a height.

Preparing a block decodes it with `zinder_source::decode::decode_block`, which
refuses a block whose transaction IDs do not hash to the header's Merkle root
or repeat an ID. The coinbase height, header hash, parent hash, and time must
then match what the node reported.
Construction, following, and reorg replacement share this preparation, so a
block that fails it stops ingest before any write. For version 5 and later
transactions the Merkle root commits to the transaction ID, which leaves out
signatures and proofs (ZIP 244).

Ingest rebuilds the note commitment trees from the blocks. It stores
tree-state checkpoints at the heights the
[construction checkpoint policy](#tree-state-densification) selects, including
the build tip. The loader refuses a checkpoint that does not carry a frontier for exactly the pools the
node's activation table makes active at its height, including a pool whose
tree is still empty.

The loader appends each block to the trees and writes it to the store in
height order. Each stored checkpoint's canonical encoding must decode to
exactly the appended frontier, and the root derived from that encoding must
equal the root derived from the frontier. With
`ingest.construction.tree_hashing_workers` above one, a dedicated tree-staging
thread drains bounded batches of up to 64 prepared blocks, appends their note
commitments across all worker threads (including parallel subtree hashing for
dense commitment batches), and cross-checks only the distinct pool frontiers
that changed across the batch in parallel while reusing unchanged pool
checkpoints without re-encoding or re-deriving their depth-32 roots. Completed
blocks — still holding their preparation memory permits — stream through a
bounded one-batch queue to the `RocksDB` SST stager thread so SST encoding,
hashing, and disk writes for batch `N` overlap with commitment-tree hashing for
batch `N + 1`, while the preparation watermark still bounds total in-flight
block memory. The stored trees, checkpoints, final roots, and subtree roots do
not depend on the worker count.

With [history proofs](wallet-data-plane.md#verify-a-historical-tree-state)
enabled, each block from Heartwood needs the final roots for all active
pools. Construction checks the selected checkpoints first and reuses their
roots. Between checkpoints, it hashes only changed frontiers. Each worker
handles up to four roots together, combining pairs at the same tree level
with the pool's batch primitive. Orchard and Ironwood use the same primitive
but retain separate frontiers. A block's history leaf includes the resulting
roots, and the next header authenticates the updated history tree.

Before publishing, construction compares its derived tree state at the build
tip, and every subtree root the loaded blocks complete, with the node's.
If the roots disagree on the first comparison, ingest repeats the reads and
authenticates them against the fixed build tip again. Each read has bounded
retries even with a single configured endpoint. A confirmed mismatch stops
construction before publication. Publication validates the whole build and
installs it in one step.

The `[ingest.construction]` settings bound batch size, request concurrency, and
the memory held by blocks in flight. See
[Configuration](../reference/configuration.md) and
[ADR-0009](../adrs/0009-ingest-lifecycle-and-construction.md).

### Restart during construction

Ingest holds the canonical build lock before it inspects `storage.path`,
inspects staging, removes unpublished staging or block-load staging, runs a
RocksDB schema upgrade, constructs a fresh store, publishes the baseline, or
installs a staged build. Two starts targeting the same canonical path cannot
race cleanup or publication; the second refuses with
`CanonicalStoreError::BuildInProgress` naming the contended lock file.

A restart during construction starts the build over. Any stop before
publication discards staging, and the next start rebuilds from genesis.
Within a running build, an admitted standby can take over under the
[node endpoint failover rules](#node-endpoint-failover).

Once published, the canonical store does not depend on the wallet build. The
projector opens it read-only and discards only its own unfinished wallet build,
so stopping or killing the projector leaves the canonical store unchanged. On
the next start, ingest reopens that store without constructing it again, and
the projector builds the wallet from its current fence. Wallet-serving readers
wait until the wallet store is READY.

Ingest never discards a published store. If a store at `storage.path` fails
verification when ingest opens it, startup fails and leaves it there for the
operator to repair or move aside. See
[Initial sync](../runbooks/initial-sync.md#restarts-during-the-first-sync).

## Continuous following

The follower polls the node's tip every `ingest.follow.poll_interval_ms`
(1,000 ms by default). With the RocksDB storage engine, when the primary
node's `node.indexer_grpc_addr` is set, ingest also subscribes to that node's `ChainTipChange` stream, and each
notification ends the wait at once, so a new block is observed as soon as the
node accepts it. The notification only starts the observation: the follower
reads the tip and the block from the node as on a poll. While the stream is
down, ingest subscribes again with a backoff from 1 to 30 seconds, and the
poll alone finds new tips. With [node fallbacks](#node-endpoint-failover) the stream
follows the primary node, so a follower switched to a fallback relies on the
poll. On each observation:

- When the next block connects to the store's tip, ingest appends it.
- When the node's chain differs within the reorg window, ingest replaces the
  differing blocks.
- When nothing changed, it waits for the next poll.

Each append or replacement is one atomic commit of the block facts, the
indexes, the next chain epoch (the store version readers pin), and a
[chain event](chain-events.md). Readers see the old state or the new state,
never a mix.

Each append also authenticates the note commitment trees. Ingest derives the
block's tree state and requires it to equal the node's, byte for byte. It asks
for the node's tree state by block hash, so a node that switched chains in
between refuses instead of answering for another block. For a block that
completes a shielded subtree, ingest also compares the derived root with the
node's. A contradiction stops the writer with `SourceCheckpointMismatch` or
`SourceSubtreeRootMismatch`, and nothing is committed for that block.

A committed tip reaches wallets along independent paths: the chain-event
stream, the wallet projector, and the readers that publish it.
[`zinder_chain_tip_visibility_delay_seconds`](../reference/metrics.md#chain-tip-visibility)
times each stage, from the node tip poll that found the block to a reader
serving it, so a slow tip can be traced to the stage that held it. Only the
RocksDB storage engine records these stages today.

Ingest is ready when the store is within `ingest.follow.lag_threshold_blocks`
(1 by default) of the node's tip and the mempool owner, when it runs, has
loaded its snapshot. See [Readiness](../reference/readiness.md).

### Reorgs and the reorg window

Ingest replaces blocks within the newest `ingest.reorg_window_blocks` blocks,
1,000 by default. The block at the bottom of that window is the settled tip, and
ingest never rewrites it or anything below it.
[ADR-0010](../adrs/0010-reorg-window-and-displaced-blocks.md) explains why the
default matches the node's own finalization bound.

On a reorg, ingest walks back to the last block both chains share, prepares the
replacement suffix in memory, and commits it atomically. The memory held is
capped by `ingest.follow.max_replacement_bytes` (2 GiB by default). A larger
replacement stops the writer with an error that names the setting. The settled
tip does not move in a replacement, so a longer branch is committed only up to
one window above it. Ingest appends the remaining blocks, which settles the
oldest ones. When the
walk reaches the cap after the node's branch has already left the settled tip,
the fork is deeper than the window, and ingest parks as described next.

A fork at or below the settled tip is deeper than the window. Ingest then
parks: it stops following, keeps its control API open, and reports
`reorg_window_exceeded`. Readers refuse requests with `REORG_WINDOW_EXCEEDED`.
A parked writer needs an operator. A node whose tip is an older block of the
store's own chain is behind, not forked, so ingest reports `node_unavailable`
and waits.

A PostgreSQL deployment has no writer control API, so readers learn of the
fork from the store. Before it releases its lease, the parked writer records
the required depth, the configured window, and the depth the window covered
in the `canonical_writer_reorg_halt` table, in the same transaction as its
lease check. A failed write stops the writer with the storage error and logs
`canonical_reorg_halt_record_failed`, so the next start finds the fork again.
The record outlives the lease, a takeover, and a restart. A writer that takes
the lease logs `canonical_reorg_halt_recorded_earlier` and keeps the record.
It clears the record, and logs `canonical_reorg_halt_cleared`, only once its
node confirms the stored tip or it commits a replacement within the window. A
node that is behind or unreachable confirms nothing, so the record stays.

Raising `ingest.reorg_window_blocks` takes effect on the next start. The
settled tip then holds until the visible tip is a full new window above it.
The projector raises the wallet store's window to match, and readers require
the exact recorded window. Lowering the window fails startup. A release that
does not know the raised format refuses the store, so a raise cannot be undone
without a rebuild.

### Node failures while following

A node failure does not stop the writer. Ingest keeps its committed state,
reports `node_unavailable` with the failure class, backs off, and resumes from
its last commit. It logs `canonical_source_recovery` and counts retries in
`zinder_ingest_canonical_source_recoveries_total`. The writer stops if the
follower encounters storage corruption, a schema mismatch, a reorg beyond
the window, a block that fails to decode for a reason no network upgrade
explains, or a broken internal invariant.

A [background payload scan](storage-backend.md#admission-and-background-verification)
can fail while the writer continues following the chain. Readers still
check unverified rows on first use. If the writer saves the failure marker,
the next start must verify the unrecorded strides before serving.

While it waits on the node, the follower still answers read-only control
commands such as `WriterStatus` at once. Writes, such as mempool appends, queue
(up to 64) and apply when the wait ends.

### Blocks this release cannot decode

A node can activate a network upgrade whose blocks the running Zinder release
does not decode. Ingest holds the writer below the first such block rather
than stop, so readers keep serving the chain below it until an operator
upgrades Zinder.

The upgrade schedule holds the writer first. Before it reads any block, ingest
finds the lowest height at which its admitted network-upgrade table, or the
node's current table, activates a consensus branch this release does not
decode, one that neither of its
[decoding libraries](node-source-boundary.md#decoding-blocks-and-transactions)
knows. It never reads, prepares, or commits a block at or above that height.
Ingest reads the node's table when it starts following and again every 30
seconds, because a node can learn an upgrade after ingest started. The
node's table only holds the writer and is never admitted while following
([ADR-0008](../adrs/0008-consensus-parameters-from-the-node.md)). A failed
read keeps the table read before, logs `node_upgrade_table_read_failed`, and
never lifts a hold.

A decoder refusal is the second trigger, for an upgrade the tables ingest has
read do not name yet. When the decoder refuses a block because it names a
consensus branch or a transaction version newer than this release supports,
the refusal holds the writer only when a table explains it: the table
activates, at the block's height, a consensus branch this release does not
decode, and a refused consensus branch is that same branch. Ingest checks the
admitted table first and otherwise reads the node's table again at once; a
failed read there counts as a node failure. A refusal neither table explains,
such as a corrupt block or a node bug, stops the writer. A refused append or
replacement leaves the store as it was, whether it holds or stops the writer.

A [refused transaction format](node-source-boundary.md#decoding-blocks-and-transactions)
can also hold the writer under a branch it decodes. A table must show a
branch active at the block height that admits the refused transaction
version. NU8 admits version 7. Ingest reads the held block again every 30
seconds and follows a replacement only up to the block below it.
`upgrade_not_decodable` names the branch and transaction version, and
`canonical_upgrade_not_decodable` records the decoder's refusal.

At or above a height where a table activates a branch this release cannot
decode, ingest reads no blocks, so it cannot tell a corrupt block in the newer
format from a valid one. Both hold the writer.

While it holds, ingest commits nothing at or above the held block, reports
`upgrade_not_decodable` with the block's height and consensus branch, and logs
`canonical_upgrade_not_decodable`. A RocksDB writer keeps its control API open
and applies control commands, including mempool and maintenance writes. Each
`CanonicalControl.WriterStatus` answer reports the fence, tip confirmation,
and hold from the same observation of the writer. A PostgreSQL writer keeps
renewing its lease and records the held block in the
`canonical_writer_park` table, in the same transaction as its lease check. The
record outlives the writer. A hold on a still-undecodable branch or a
refused transaction format bounds the next writer from its first iteration.
When a new release decodes the consensus branch that triggered a branch
hold, the writer can read and commit through the held height. It clears
that record once the node confirms the stored tip or the writer commits a
replacement. A record that marks the tip unconfirmed keeps readers refusing
traffic until then.

RocksDB keeps the hold in writer memory. On reopen, the writer starts with
an unconfirmed tip and can detect the hold again as it follows the node.

Every 30 seconds a held writer rechecks the node's upgrade table, its tip,
and the block at the writer's own tip. A hold on a refused transaction format also retries the held block.
Once a node observation confirms the visible tip, readers can serve below
the held block. A reorganization onto a branch that leaves the visible tip
replaces it with that branch's blocks below the held block. When that branch's
first new block is at or above the held block, ingest holds with an
unconfirmed tip, so readers refuse traffic rather than serve the abandoned
branch. When ingest cannot decode a block of that branch during the
replacement, it holds below that block with an unconfirmed tip and, without
waiting for the next recheck, replaces the visible tip with the branch's
blocks below it.

A node outage or a sync wait reports its own readiness cause while the held
block stays in writer status and in the PostgreSQL record. During following,
ingest clears an active hold and logs `canonical_upgrade_park_released`
when it commits a block at or above the held height. A consensus-branch
hold also clears once neither the node table read in this run nor the
admitted table activates an undecodable branch at or below that height.
See [Upgrading the node](../runbooks/upgrading-the-node.md#when-zinder-cannot-decode-a-new-upgrade)
for how to resume on a compatible release.

A store can already hold blocks at or above the first undecodable block,
committed by an earlier release before ingest learned of the upgrade. Ingest
then commits nothing more, logs `canonical_store_past_undecodable_upgrade`,
and reports `upgrade_not_decodable`. Upgrade Zinder, then rebuild the
canonical store and every store derived from it.

With a confirmed tip, readers serve below the held block and refuse
requests that depend on the chain tip. See [Readiness](../reference/readiness.md#upgrade-not-decodable).

### Tree-state densification

The PostgreSQL `light-wallet` preset writes a checkpoint for every constructed
block. The `explorer` preset and ingest configured without a deployment preset
write checkpoints every 100 blocks and at the build tip. For a writer started
with `zinder run ingest --config`, set `profile = "light-wallet"` under
`[deployment]` to select dense construction. Existing sparse history uses
replay until the store is rebuilt from block 1.

Each PostgreSQL checkpoint adds a row and a height index entry. Its frontier
payload stores a presence byte per pool, plus a 32-byte root, a four-byte
length, and the encoded frontier for each active pool. Disk use also depends on
PostgreSQL row and index overhead and compression.

PostgreSQL accepts `ingest.tree_state_densification.enabled = false` for
configuration compatibility. The remaining densification settings apply to
RocksDB, and PostgreSQL rejects them.

For RocksDB, the `[ingest.tree_state_densification]` settings control initial
construction checkpoint coverage and the background densification pass.

- With `wallet-serving` coverage and Explorer views off,
  `during_construction` defaults to `true`. With the default `enabled = true`
  and `selection = "every-block"`, fresh construction stores a checkpoint for
  every block through the build tip, including the final partial stride, so
  every constructed height is served from a stored checkpoint at READY. Ingest
  cross-checks and stores each frontier during construction on its
  tree-hashing workers. Completed strides already satisfy the background pass,
  avoiding a second replay of their commitments. The rows are estimated at
  about 2.4 GB before compression.
- With Explorer views on or `explicit` coverage, `during_construction`
  defaults to `false`, and the first sync stores one checkpoint every 100
  blocks and at the build tip. Once ingest follows the tip, the background
  pass fills missing checkpoints in settled strides. A full Mainnet backfill is
  estimated at 4 to 5 CPU-hours. Set `during_construction = true` before the
  first sync to apply the selection during construction, or set it to `false`
  in a wallet-serving deployment to keep construction sparse.
- The `commitment-budget` selection stores a checkpoint once at least
  `commitment_budget` note commitments across all pools have accumulated since
  the previous checkpoint. The budget defaults to 1,024. Setting the budget
  without a `selection` chooses this policy. With `during_construction = true`,
  the rule applies during fresh construction alongside the 100-block cadence
  and build tip. A read between checkpoints replays fewer commitments than
  the budget and at most 99 blocks. Each cadence checkpoint resets the count.
- Setting `enabled = false` keeps fresh construction sparse (every 100 blocks
  and at the build tip) and disables the background pass.

When construction stores checkpoints beyond the cadence and build tip, or
when `storage.engine = "postgres"`, `ingest.construction.tree_hashing_workers`
defaults to the detected logical CPU count, at most 8, or to 1 when the count
cannot be detected. In the
measured Mainnet builds, with 6 hashing workers on 8 physical cores and one
thread per core, `every-block` and `commitment-budget` at a budget of 256
reached READY within the three-hour budget of
[ADR-0009](../adrs/0009-ingest-lifecycle-and-construction.md). Hosts with
fewer logical CPUs take longer, and ingest logs
`every_block_construction_below_qualified_cpus` when every-block construction
starts on fewer than 8.
[Bulk-catchup resource tuning](../runbooks/bulk-catchup-resource-tuning.md#first-sync-on-fewer-than-8-logical-cpus)
gives estimates and faster settings for smaller hosts.

Live following already stores one checkpoint per block. Once ingest follows
the tip, and Explorer views have caught up when they are enabled, the
background pass runs for existing sparse stores, `commitment-budget` stores,
and to check checkpoint-height coverage and advance the watermark on freshly
constructed stores.
Heights in a sparse store's stride that the settled tip has not yet passed,
such as 301 to 359 while the tip is settled at 360, still replay from the
nearest checkpoint until the tip crosses the stride's end.

The pass works one stride at a time, from one stored checkpoint to the next
multiple of 100. When the selected heights already have rows, the pass skips
replay. For an incomplete stride, it replays compact blocks from the first
checkpoint with the per-block step a tree-state rebuild runs, checks every
replayed block against the canonical header at its height, and accepts the result
only when the replay reproduces every checkpoint already stored in the stride,
including the one that ends it, byte for byte. The writer then adds the stride's rows in one batch between live
commits, after checking that the stride ends at or below the settled tip, that
the replay ended at the block stored at the stride's end, that both stored
checkpoints are unchanged, and that a row already stored at one of its heights
holds the same bytes. A checkpoint row holds no block hash, so the end block is
what ties the replayed blocks to the writer's chain. A stride that fails a check is not written:
ingest logs `tree_state_densification_integrity_failure`, counts it, and reads
there keep replaying.

Only settled history is densified, so no reorg reaches a densified row. A
stride commits whole or not at all, and its commit is synced before the writer
answers. A stride commit leaves the writer's fence where it is, so a reader
that already has the store open sees the new rows from its next refresh after
the commit, which for the wallet-serving pair follows the next live commit.
Until then its reads in that stride replay from the cadence checkpoint and
return the same tree states. The pass scans settled strides in chunks of 200 reads, checking every gap
between stored checkpoints, and queues the strides that do not satisfy the
selection. It records how far every stride satisfies the selection in
`tree-state-densification-watermark.json` inside the canonical store
directory, together with the store's construction manifest digest and the
selection, and never past a stride it has not committed or found satisfied,
or one it skipped as damaged.

When ingest starts, the pass resumes at that height if the file names this
store and the configured selection and the stride that ends at it still holds
the selected checkpoints; otherwise it ignores the file, logs
`tree_state_densification_watermark_discarded`, and scans from the start, as
it does after a change of selection. The file is written only after the
commits it covers are durable. Only the stride that ends at the recorded
height is checked again on start, so the pass does not look for damage below
it; the [verification pass](#tree-state-verification) does. A read there
serves its stored row as written, as every stored read does
([Wallet data plane](wallet-data-plane.md#tree-states-and-subtree-roots)). A
missing densification row only makes that read replay, but a missing cadence
checkpoint is store damage: a read at its height is refused, as is any read
above it that would replay from below it. The background pass commits through
the writer's command queue, so it runs only when `ingest_control.listen_addr`
is set, as it is for wallet serving. Fresh construction writes `every-block`
checkpoints directly into its SSTs when `during_construction = true`,
`enabled = true`, and `selection = "every-block"`, even without `ingest_control.listen_addr`.

`ingest.tree_state_densification.workers` (2 by default) bounds how many
strides the pass replays at once, each on one CPU, and `max_blocks_per_second`
(500 by default) bounds, on average, how many stored blocks it replays per
second, including replays the writer could not commit and the pass retries; a scan is charged one block for every two reads it makes, counting each checkpoint row it visits and each compact block it reads as one read. A replayed block costs
about two reads, its compact block and its header, and adds at most one row,
so the defaults hold the pass near 1,000 reads per second on average, with
short bursts of up to one stride per worker. A scan stops after the stride that
brings its reads to 200, the charge of one replayed stride, so densified
history is scanned a stride or two at a time and the pass paces each chunk. A
scan that fails is charged 350 reads before its retry, the 199 reads a chunk
makes before its last stride plus the 150 reads the costliest stride adds, so
repeated failures stay within the configured rate. Progress is reported by the
`zinder_ingest_tree_state_densification_*` metrics in
[Metrics](../reference/metrics.md). A canonical rebuild uses the same
construction settings as a first sync. Changing those settings on an
existing store preserves its checkpoint rows.

### Tree-state verification

A stored tree-state read serves its row after checking only the row's
framing, so a row rests on the checks made when it was written and on the
storage engine's own checksums. A second background pass checks every settled
row again, as a writer checks a row it stores, on RocksDB and PostgreSQL
alike:

- Each frontier parses with the official Zcash codec and is its canonical
  encoding.
- Each frontier derives the root stored beside it.
- The row carries a frontier for exactly the pools active at its height, even
  when a pool's tree is still empty.
- The row's block time is the time in the canonical block header at its
  height. The history predecessor has no stored header, so its row carries
  the block time recorded for it when the store was built. A row at any other
  height fails this check when its header is missing, does not decode, or
  sits in a table block that fails its checksum when read.

Verification normally runs during tip follow once Explorer views catch up.
When replay fails to read canonical history or rebuild commitment state, it
requests one verification step. During tip follow, this lets the verifier
resume its paced scan from its existing position while the views are behind.
Repeated failures share one pending step. A successful replay pass or a
resource pause clears an unused request.

On restart, ingest rechecks recorded damage as described below. Verification
reads through its own canonical secondary and writes nothing to the store, so it runs
without `ingest_control.listen_addr`; without that listener, no reader
attests the store, and ingest readiness alone reports the damage.

The pass works in cycles. A cycle checks every row from the history
predecessor through the settled tip, including rows that densification or
live following added since the previous cycle. The next cycle starts 5
minutes after one ends. The pass never reads an entry above the settled tip,
including a key that is not a height just past it, so a row above the tip is
checked in the first cycle that starts after the tip passes it.

`ingest.tree_state_verification.max_rows_per_second` (25 by default) bounds
how many rows the pass checks per second, on average. The pass reads 100 rows
at a time and then waits until it is back under that rate, counting the rows
a step checked before a store error stopped it, which it does not check
again. A row with three pools costs about 4.3 ms of CPU to check, so the
default holds the pass near a tenth of one CPU and checks about 2.2 million
rows a day.

The rate also sets the detection bound: a damaged row is found within one
cycle after it is written or damaged. The waits alone take the settled row
count divided by the rate, plus 5 minutes between cycles, so a Mainnet store
with a row for each of about 3.5 million blocks needs an idealized 39 hours
per cycle at the default rate. A real cycle takes longer: checking adds up to
4.3 ms per row, the pass waits while historical work is closed, a store error
costs a 30-second retry, and a restart can check up to a minute of rows again.

The verification secondary bypasses the RocksDB block cache for checkpoint
and header rows. For rows stored in table files, each read checks the
checksum of the data block again. A block that fails its checksum is damage,
reported like a row that fails a check, at the first height it may hold. A
table file that the writer's compaction deleted under the pass's secondary is
not damage: the step stops, and the pass retries it after catching up.

The pass records the height its current cycle continues from in
`tree-state-verification-watermark.json` inside the canonical store
directory, together with the store's construction manifest digest and any
damage it found. It writes the file at most once a minute and at the end of
each cycle, so a restart checks again at most a minute of rows. When ingest
starts, the pass resumes at that height if the file names this store.
Otherwise it logs `tree_state_verification_watermark_discarded` and starts a
new cycle. A resumed scan starts just after the row below that height, so it
also reaches a key that is not a height and sorts between the two.

A row that fails a check is store damage. The pass then does five things, in
this order:

1. It reports the damage to the canonical control plane, so every
   `CanonicalControl.WriterStatus` answer carries it in
   `canonical_store_damaged`, with the row's height and, when one pool's
   frontier failed, that pool.
2. It parks ingest readiness with `canonical_store_damaged`, unless the
   writer is already parked on a reorg deeper than its window, whose
   `reorg_window_exceeded` stays the cause. Ingest stays not ready until it
   stops.
3. It logs `tree_state_verification_mismatch` with the row's height, the pool
   whose frontier failed (`sapling`, `orchard`, `ironwood`, or `none` when the
   row fails outside any frontier), and the check that failed, and counts the
   row in `zinder_ingest_tree_state_verification_mismatches_total`.
4. It records the damage and its height in its progress file. That write
   waits on two syncs, which is why the report comes first. A write that
   fails is logged as `tree_state_verification_damage_record_failed` and
   tried again after 1 second, then after twice as long each time, up to 30
   seconds, until it succeeds or ingest stops. The damage stays reported
   meanwhile.
5. Once the record is written, it stops.

The writer keeps following the tip. Wallet-serving readers, and
compatibility in light-wallet mode, refuse traffic with
`canonical_store_damaged` on their next writer-status read, without the
staleness allowance, and keep refusing through a writer-status outage. The
projector keeps following, as it does behind a parked writer.

When ingest starts over a store whose progress file records damage, its
control plane reports that damage from its first `WriterStatus` answer, so no
reader attests the store again. The pass then opens its secondary as soon as
the store is published, without waiting for historical work, and checks the
damage again:

- Damage recorded at a row clears only once a row stored at that height
  passes. A row that is gone stays damage, because the store never drops a
  settled row and every reconstruction that seeds from it fails without it.
- Damage recorded where the pass could not read an entry as a row, such as a
  key that is not a height, clears once the verification step that starts at
  that height passes.

Damage that is still there parks readiness again and the pass stops. Damage
that clears stops being reported, which ingest logs as
`tree_state_verification_recorded_damage_cleared`, and the cycle continues.
Damage recorded for another store is discarded.

A progress file that ingest cannot read or parse, or that another version
wrote, is damage at an unknown height, logged as
`tree_state_verification_record_unreadable`. `WriterStatus` reports
`canonical_store_damaged` without a height from its first answer, and the
pass runs a full cycle from the history predecessor without waiting for
historical work. The damage clears once that cycle passes, and it is
confirmed at the row the cycle finds damaged. A missing file only starts a
new cycle. With the pass disabled, recorded damage, and damage behind an
unreadable file, stays reported. Rebuild the canonical store, as
[Recovery](service-operations.md#recovery) describes.

#### On PostgreSQL

The same pass runs against a PostgreSQL canonical store, with the same checks,
cycles, rate, damage order, and recheck rules. It differs in how it reads and
where it records:

- It reads through one database connection of its own, one bounded range
  query per step, joined to the stored block header of each row. It decodes
  the header bytes as readers do, and each row must also name the decoded
  block hash.
- Every read and record write runs under the pool's statement timeout and a
  client deadline just past it, so a connection that stops answering fails
  the call, which the pass retries. Shutdown abandons a call in flight.
- A step that PostgreSQL refuses with a data-corruption error, SQLSTATE
  `XX001` or `XX002`, is damage at the step's first height.
- It records its progress and damage in the `tree_state_verification` table
  of the store's schema instead of a file. Each write is fenced by the
  writer's lease and renews it, so a writer that lost its lease cannot record
  or clear damage. A canonical rebuild empties the table.
- PostgreSQL has no `WriterStatus`. The lightwalletd compatibility shim and
  the Explorer read the record together with the writer fence on every
  refresh, and refuse traffic with `canonical_store_damaged` while it names
  damage, without the staleness allowance. A record they cannot decode is
  damage at an unknown height. Every record write raises the record's
  revision. A reader keeps the newest revision it has read, and only a
  strictly newer record clears damage it has seen. It also refuses while the
  endpoint it is reading names damage, or holds a record older than the one
  that cleared damage the reader saw, because an endpoint that has not
  replayed a repair, such as a lagging standby, still serves the damaged row.
  A record PostgreSQL refuses to read as corrupt is damage at an unknown
  height.

The pass checks each row on its own and does not replay blocks. It cannot see
two kinds of damage:

- A row that holds valid trees of another height.
- An Orchard frontier stored in the Ironwood position with its own root, or
  the reverse, because both pools hash alike.

Construction derives checkpoints from the loaded blocks and compares the build-tip
tree state with the node. Live following compares each new checkpoint with the
node's tree state. Densification compares existing checkpoints with replayed
values only when a stride needs more checkpoints. A stride that already meets
the selection passes the coverage check without that comparison.

### Spent-output recording

A live commit stays block-local: it never reads the outputs its block spends.
The writer records them afterwards in the canonical store's
[spent-output record](storage-backend.md#spent-outputs), so readers get each
input's value, script or post-quantum lock, and creating height without
resolving it again. Both engines record the same rows by the same rules.

A background pass reads the store through its own view: a canonical secondary
on RocksDB and a reader snapshot on PostgreSQL. It resolves runs of up to
1,024 blocks above the recorded heights, starting at the first retained
block. A RocksDB writer commits each run through its command queue between
live commits. On PostgreSQL the pass commits each run on its own connection
and holds the writer's fence only for a final check and `COMMIT`, which
orders it with block commits
([PostgreSQL spent outputs](storage-backend.md#postgresql-spent-outputs)).

A run ends after the first block that brings it to 16,384 spent inputs or
64 MiB of transactions and recorded rows. Both limits keep a whole block
together. The input limit bounds how much resolution a restart can lose
even when scripts are short. The pass plans the next range from the previous
run's bytes and inputs per block and reads ahead by at most eight blocks.
A RocksDB writer serves its queue even without `ingest_control.listen_addr`.

On Linux, the RocksDB pass holds itself to one eighth of a core while it
competes for CPU. It samples the blocking thread's CPU time and time
waiting for CPU. A sample shows contention when the thread waited for a
CPU at least 150 microseconds and at least one sixteenth of the CPU time
in that sample. Two such samples within 80 ms start pacing. While paced, a
wait of at least 20 microseconds and one sixteenth of the sample's CPU time
renews contention, so the short paced samples keep detecting a steady share
of queueing. The counters carry across sleeps, so a wait for a CPU on waking
counts in the next sample. While paced, the pass keeps a debt of wall time:
each sample adds eight times the CPU time it used and subtracts the wall
time since the debt last moved, whether the thread spent it running,
waiting for a CPU, on a disk, asleep, or between steps. The debt never goes
below zero, so an idle stretch or an I/O stall repays debt but banks no
credit for a later burst. Eight times the CPU used is then at most the wall
time plus the debt still owed, and the pass repays its whole debt before it
resumes. The pass samples after 2 ms of work, or 500 microseconds under
contention, and waits out its debt between scan blocks, learned blocks,
encoded blocks, creating blocks, batches, every 4,096 outputs an eviction
visits, and location reads of up to 512 transactions. Each step also
charges the secondary's catch-up before its run, and charges the CPU time a
run, or a step that ends without one, used after its last check, so the
commit is not delayed. The next step waits out that debt, less the time
since. A step that ends without a run, because the pass caught up or
failed, keeps no baseline for the next. A wait sleeps toward a fixed
deadline at most 20 ms at a time, checking cancellation between sleeps; a
cancelled wait keeps the rest of the debt. Pacing ends, and drops the debt,
only after 16 ms of the pass's CPU time without renewed contention, so
neither disk waits nor the pause between steps end it. The pass skips these
waits if scheduler counters are unavailable. The writer and PostgreSQL
recording pass never wait on this pacing rule, and a PostgreSQL batch
locates its transactions in one read.

The pass resolves each batch through the block that brings it to 4,096
inputs. It looks for each spent output in the run itself, then among unspent
outputs of earlier runs, and finally in the block that created it. When it
reads a creating block, it can also keep outputs for up to 12,288 later
inputs in this run. It keeps only post-quantum locks and scripts of at most
32 bytes this way. Before reuse, the transaction ID, block height, hash, and
transaction position must match the canonical location. Other requests use
the ordinary lookup. The pass discards these answers at the end of the run.

Across runs the pass keeps up to 1,600,000
unspent outputs whose scripts total at most 32 bytes per output of that
bound, about 260 MB, and drops those created at the oldest heights first, so
the bound changes only how many creating blocks it reads, never a result. A
store built from a checkpoint records a marker for an output created below its
first retained block, and no reader can complete a block that spends one.

On RocksDB, the recorder caches headers for settled blocks that created
spent outputs. RocksDB verifies checksums when it reads from table files
and reuses the verified contents on cache hits. A header index can exceed
1 MiB, so the recorder divides its private 64 MiB block cache into 16 shards.
Smaller budgets use fewer shards to keep at least 4 MiB per shard. The
recorder still skips cache insertion for sequential scans and live-tail reads.

The pass runs while ingest follows the tip, as the tree-state passes do.
Shutdown ends it without waiting for a run: the run being resolved ends after
the block it is reading, a lookup stops within 32 creating blocks and drops
its batch, and a commit in flight is abandoned whole, since the
RocksDB writer applies a queued run in one batch and PostgreSQL rolls back a
transaction whose connection closes before `COMMIT`. A PostgreSQL commit whose
response does not arrive within its statement timeouts fails, and the pass
retries it. After fresh construction it records the whole retained history
once. The store
refuses a run that does not extend the recorded heights with the blocks it
holds, as after a reorg replaced a block the run read, and the pass then
resolves again from the recorded heights. A reorg replacement deletes the rows
and scripts of the heights it replaces in its own batch or transaction. Progress is reported by the `zinder_ingest_spent_output*`
metrics in [Metrics](../reference/metrics.md).

## Node endpoint failover

You can list fallback nodes after `[node]` as `[node_fallbacks.1]`,
`[node_fallbacks.2]`, and so on; see
[Configuration](../reference/configuration.md#the-node-sections) for the format. Ingest reads
from one active endpoint at a time and switches when it fails.
[ADR-0007](../adrs/0007-node-failure-recovery-and-transport-policy.md) records
the rules.

| Situation | Failover |
| --- | --- |
| Continuous following | Ingest switches between follow iterations. |
| Broadcast from `zinder-query` or wallet-mode compatibility, and `GetStandardFee` in wallet-mode compatibility | Moves to the next verified endpoint within the request. |
| Fresh construction | Ingest switches after bounded retries on a transport or node-not-ready failure, once it has fixed the build tip. |
| Explorer | None. It reads only `[node]`. |

**At startup**, ingest checks every endpoint concurrently and starts on the
first one in list order that passes, without waiting for slower higher
positions. An endpoint is excluded until restart when its retained history
does not meet [the archive storage check](#what-ingest-checks-before-it-writes),
it lacks a required capability, has another genesis block, or advertises
another activation table. Only `[node]` can introduce a new table. An endpoint
that does not answer is checked again later. With an existing store, a
fallback must also be ready, reach the store's tip, and hold the store's tip
or settled tip. When no
endpoint passes, startup fails with the readiness `[node]` alone would report.

**While following**, a standby monitor checks every endpoint each
`[node.health]` poll interval (30 seconds by default). A standby must be ready,
advertise the required capabilities and the store's activation table, have the
configured genesis block, have a tip at or above ingest's tip, and, when it
prunes, retain block bodies from the follower's current recovery floor.

The follower switches after either:

- three consecutive recoveries of the same transport class, either
  `node_unreachable` or `stream_disconnected`;
- 300 seconds of the active endpoint reporting not ready.

Other failure classes, such as a malformed response to a strict chain read
([Node source boundary](node-source-boundary.md) lists them), never switch,
because switching would hide the problem behind whichever node answers. The
storage-mode sample before each commit reads `getblockchaininfo` leniently:
a reply it cannot read is a `node_unreachable` failure that counts toward a
switch, while a readable reply with an unverifiable horizon or no storage
mode holds ingest instead. A node that
refuses calls with HTTP 429 (`node_rate_limited`) is up, so the follower backs
off and retries it instead. The follower
tries standbys that hold ingest's tip first, in list order, then standbys on
another branch above the settled tip, which it handles as a reorg. It logs
`node_endpoint_switched`, restarts the mempool stream from the new endpoint,
and stays not ready until that snapshot loads.

**During fresh construction**, ingest checks candidates in configured order
when a source request exhausts its retries for transport or node-not-ready failures. A candidate
must pass admission, report ready and `pruned: false`, and hold the exact
build-tip block at its height. A standby may have a higher chain tip. Ingest
drops outstanding prefetches, keeps blocks already handed to preparation
and ordered loading, and fetches from the next height in that pipeline. If a
failure occurs while reading the subtree roots or fixed-tip checkpoint,
ingest repeats those reads on the new endpoint.

Ingest exits if no candidate qualifies or the failure does not allow a switch.
Chain and protocol mismatches, malformed data, and exhausted HTTP 429 retries
do not trigger failover. A restart discards unpublished staging. The
`ingest_run_failed` event names the source request that failed, the heights
it covered, how many attempts it made, and the node's error, such as the gRPC
status of a dropped connection. A failure while preparing or positioning a
block names that block's height.

Failover rules:

- Ingest stays on its new endpoint until another eligible failure. Construction
  skips endpoints that exhausted their retries without further progress. Each
  switch and process restart considers endpoints from position 0 in order.
- Every endpoint must advertise the same activation table.
- Each endpoint keeps its own `request_timeout_secs` and `max_response_bytes`.

[Metrics](../reference/metrics.md) lists the endpoint state gauge.

## What ingest checks before it writes

Before it opens storage, ingest checks each endpoint it will read:

- **Archive storage, or enough retained history to follow.** Fresh
  construction reads every block, so without a READY store the node must
  report `pruned: false`, and a pruned node is refused with readiness cause
  `node_capability_missing`. With a READY store, a pruned node is admitted
  when its `getblockchaininfo.pruneheight`, the first height of the block
  bodies it retains through its tip, is at or below the store's recovery
  floor: the settled tip minus the effective reorg window, never below the
  store's first retained height. A pruned node above the floor, or one whose
  horizon is missing, malformed, or above its tip, is refused with readiness
  cause `node_retained_history_insufficient`. A node that does not report its
  storage mode cannot become active; with fallbacks, ingest checks it again
  later. The floor at startup uses the reorg window the writer opens the
  store with, and a configured window below the persisted one refuses
  startup. While following, ingest checks the active node's horizon again
  once per `[node.health]` poll interval as work in flight allows, after
  every switch and failed read, and right before every append or replacement
  commits, and holds
  without committing chain updates while the horizon is short, as
  [Readiness](../reference/readiness.md#ingest) describes. A switch checks
  the candidate's horizon before it becomes active.
- **Capabilities.** The node must provide the JSON-RPC methods ingest needs;
  see [Node source boundary](node-source-boundary.md).
- **Network identity.** Block 0 must have the configured network's genesis
  hash. The chain name a node reports cannot replace this check, because Zebra
  reports `test` for both Testnet and Regtest.

The genesis check runs on `[node]` in a single-endpoint deployment, on every
endpoint checked at startup, and on every standby evaluation. A fallback that
startup had not reached when it chose an endpoint is logged as
`node_endpoint_deferred` and skips the startup check; the standby monitor runs
it before the endpoint can become a candidate. The diagnostic
`zinder-ingest probe` command does not run it.

When `[node]` fails the genesis check and no endpoint passes, startup fails and
logs `node_endpoints_unavailable`, and `/readyz` reports `node_unavailable`
with failure class `configuration`. A failed block 0 read, for example while
the node is starting, is not evidence of another chain. Startup then fails with
that read's own failure class.

## Mempool ownership

Ingest owns the live mempool when its private control listener
(`[ingest_control]`) is configured. The mempool owner starts once a published
store is open, not during construction. It streams from the node's indexer
gRPC when `node.indexer_grpc_addr` is set, and polls JSON-RPC otherwise. It
loads a full snapshot before ingest reports ready, then applies added, mined,
and invalidated events. Mempool state is not part of block commits. Readers get it
through the private control API. See
[ADR-0012](../adrs/0012-mempool-topology-and-retention.md).

Zebra's `MempoolChange` stream has no replay. On a stream error or unexpected
end, ingest withdraws the live view and reconnects with backoff. It subscribes
before fetching `getrawmempool` from the same node, buffers changes during
hydration, and checks that the tip stayed stable. This assumes Zebra's mempool
is active. During initial sync, an empty response alone cannot establish that.

The snapshot can restore current membership even if a removal was missed.
A transaction that entered and left during the gap may never be observed.
The [mempool metrics](../reference/metrics.md#mempool) report stream
terminations and how long it takes to certify a replacement.

When a new snapshot replaces the served one, ingest appends events only for
the transactions that left or joined: a removal for each transaction the node
no longer lists, and an `Added` event for each new one. A removal the node
reports while the snapshot loads takes the transaction out of that snapshot,
and the appended removal keeps the reported block or eviction reason. A
transaction that left without a reported removal gets an `Invalidated` event
with reason `Unknown`. On either storage engine, a loading snapshot keeps at
most 16,384 reported removals. A removal past that limit still takes its
transaction out of the snapshot, the transaction gets reason `Unknown`, and
ingest logs one `mempool_staged_removals_capped` warning for that snapshot. A
removal of a transaction that is not live, or a second addition of one that is,
appends nothing. A client that follows events from an earlier snapshot
therefore stays in sync, on either storage engine.

Ingest uses the block decoder to hydrate each added transaction. The
[opaque mempool rules](wallet-data-plane.md#opaque-mempool-entries) define
when it keeps raw bytes and when a hydration failure ends the generation.

After a tip change, the certified mempool can serve at its own tip for up to
30 seconds while ingest stages a replacement. Further tip changes do not
restart the clock. At expiry, ingest withdraws mempool readiness and live
reads return `NODE_UNAVAILABLE`. The owner keeps following the source and
resumes serving when a complete snapshot matches the canonical tip.

Live mempool reads and ingest readiness use the same endpoint certification.
After a switch, snapshot and transaction reads and the caught-up event stream
refuse with `NODE_UNAVAILABLE` until the new active endpoint certifies.
Retained events remain available for replay.

Ingest control bounds a read, including time waiting for the owner, by the
caller’s `grpc-timeout`. It reserves 10% of that budget, up to one second,
to return a typed refusal.
Wallet clients send `x-zinder-mempool-events-open-timeout-ms` on
`MempoolEvents` so the 15-second opening budget ends when the stream opens.
When both budgets are present, the shorter applies.

## Supported networks

Ingest indexes Zcash Mainnet, Testnet, and Regtest, each with a fixed genesis
hash. Custom activation heights work, because ingest reads them from the node.
Ingest requires one of these genesis hashes, so it refuses to start on a Zebra
or Zakura test network with its own genesis block, checkpointed builds
included.

A chain that keeps a network's genesis block but activates upgrades
differently, such as a test fork copied from public Testnet that activates
NU8, is indistinguishable from that network by genesis. Give such a fork its
own store, never one built from the public network: its own data directory on
RocksDB, or its own `storage.postgres.schema` on PostgreSQL. Ingest
guards an existing store only through its admitted activation schedule:

- When the node's table differs from the admitted schedule at or below the
  store's tip, ingest refuses to open the store and leaves it unchanged. The
  error reads `node activation table differs from admitted schedule revision`.
- When the tables differ only above the store's tip, the fork's table looks
  like a node release that announces an upgrade. Ingest admits it as a new
  schedule revision and follows the fork from then on.

## Invariants

- Only `zinder-ingest` opens the canonical store for writes.
- Construction publishes nothing before it validates the whole build.
- Following never replaces a block at or below the settled tip.
- Canonical commits hold block-local facts and direct indexes, not wallet or
  explorer query models.
- Node failures are recoverable readiness states. Integrity failures stop the
  writer.
- Node credentials never appear in logs or `--print-config` output.
