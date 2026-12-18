# Proposal: construction checkpoints

> **Status: proposal, pending human approval.** Nothing on this page is
> implemented. [ADR-0009](../adrs/0009-ingest-lifecycle-and-construction.md)
> decision 2 still applies: a restart during construction starts the build
> over. The named human owner of
> [#1386](https://github.com/ZcashFoundation/zinder/issues/1386) must approve
> this design before [#1387](https://github.com/ZcashFoundation/zinder/issues/1387)
> or [#1388](https://github.com/ZcashFoundation/zinder/issues/1388) starts.

This proposal defines what a restarted first build may reuse, for the canonical
store and the wallet store on RocksDB. It covers the record on disk, the state
machine, the checks before reuse, and what an operator sees when reuse is
refused.

## Summary

- Each component writes its own checkpoint record. Ingest owns the canonical
  record and the projector owns the wallet record. Both use one envelope.
- A resume trusts only a record and the files that record names. It never
  trusts rows in an unpublished RocksDB database, and never infers progress
  from the highest stored block.
- Canonical construction resumes at a sealed segment stride. Wallet
  construction resumes at a completed build stage, pinned to one settled
  canonical height.
- READY stays the only publication signal. Readers never read a record.
- When a check fails, the process stops and keeps all retained progress. Only
  publication or an explicit reset command deletes it.

## Why reconsider restarting from scratch

ADR-0009 rejected resuming on the basis of a 45-minute build. The cost of a
restart depends on the host:

| Build | Time lost by a stop near the end |
| --- | ---: |
| Canonical, 8 cores, v0.41.0, Mainnet height 3,593,347 | 25 min |
| Wallet, same host and height | 14 min |
| Canonical, 4 cores, every-block checkpoints, older build | 2 h 34 min |
| Canonical, 2 cores, every-block checkpoints, older build | 4 h 28 min |

The last two rows come from the
[ADR-0009 evidence](../adrs/0009-ingest-lifecycle-and-construction.md#evidence).
Resume matters most on small hosts, which are also the likeliest to be stopped
by a memory limit.

## What exists today

Two facts about the current build decide the shape of this design:

- **The unpublished canonical database holds no block rows until the load
  ends.** Segment files are written and synced as the build runs. Index rows go
  to SST files and sort runs beside the database. Ingestion into RocksDB
  happens at the end, one column family at a time, so a crash can leave some
  families loaded and others empty.
- **Wallet progress has a height only while it scans.** The scan reads settled
  canonical blocks in 4,096-block chunks. The stages after it sort by outpoint
  and by address, so their partial output belongs to no height.

The projector starts building only after the canonical store is READY. A
finished canonical store already survives an interrupted wallet build.

## The record

### Location

| Component | Writer | Record |
| --- | --- | --- |
| Canonical | `zinder-ingest` | `<canonical>.building.block-load-staging/construction-checkpoint.json` |
| Wallet | `zinder-projector` | `<wallet>.projection-load-staging/construction-checkpoint.json` |

The records are separate because each store has one writing process. A shared
file would need two. Both locations are outside the store directory, so a
published store, a backup, or a snapshot never contains a record.

A record is replaced atomically: write a temporary file, sync it, rename it
over the old one, and sync the directory. It carries a SHA-256 of its own
contents.

### Fields in both records

"Fixed" means the first checkpoint writes the field and every later checkpoint
must carry the same bytes. The owner is the component whose record it is.

| Field | Content | Advance rule |
| --- | --- | --- |
| `format_version` | Version of this record | Fixed |
| `component` | `canonical` or `wallet` | Fixed |
| `construction_id` | Random 16 bytes naming this build | Fixed |
| `generation` | Counter, from 1 | Plus 1 at each checkpoint |
| `network` | Network and activation-table fingerprint | Fixed |
| `schema_version` | Store schema, plus the artifact, segment, and replay-digest versions | Fixed |
| `settings_digest` | Digest of the output-affecting settings, stored next to the settings themselves | Fixed |
| `boundary` | The component's resume boundary, defined below | Moves forward only |
| `files` | Every retained file: relative path, length, row count, and checksum | Replaced as a whole. Canonical only appends |
| `record_sha256` | Checksum of the fields above | Recomputed at each checkpoint |

The settings are stored in clear as well as digested so that a mismatch can
name the setting and both values.

**Output-affecting settings** change the bytes of the published store. For
canonical they are raw block retention, light-client proofs, the tree-state
checkpoint selection, the reorg window, and the first height with its
predecessor. For the wallet they are the supported reorg depth and the sort
partition layout. The partition layout does not change the published rows, but
retained runs are unreadable under another layout. On resume the projector
therefore takes the layout from the record instead of deriving it again.

Worker counts, memory budgets, batch sizes, SST target sizes, and node
addresses are not output-affecting. An operator can change them between runs,
for example to recover from an out-of-memory stop.

### Canonical boundary

The boundary is the last block `H` of a complete 4,096-block segment stride, at
or below the sealable ceiling (the fixed build tip minus the reorg window). A
segment that splits early inside a stride is not a boundary.

| Field | Why a resume needs it | Advance rule |
| --- | --- | --- |
| `build_tip` | Fixed target height and hash | Fixed |
| `height`, `block_hash` | Parent of the next block, checked against the node | To the new `H` |
| `sequence_checkpoint` | Block count, replay bytes, and running digest through `H` | Extended through `H` |
| `tree_frontiers` | Sapling, Orchard, and Ironwood frontiers and tree sizes after `H` | Replaced by the values after `H` |
| `subtree_roots` | Roots completed so far, which the build holds only in memory | Appends |
| `history_tree_peaks` | Present only with light-client proofs | Replaced by the peaks after `H` |
| `segments` | Index entry of every sealed segment: range, length, and SHA-256 values | Appends |

Tree hashing runs ahead of the store loader. The frontiers must therefore
travel with block `H` to the loader. Reading the hasher's current frontiers at
checkpoint time would record a later height.

`files` lists the finished SST files and the block-hash and
transaction-location sort runs. The unsettled live-tail families hold only
blocks above the ceiling and are never part of a checkpoint.

### Wallet boundary

The boundary is a pair: a pinned settled height `S`, and the last completed
stage at `S`.

| Stage | Durable output | Saved on resume, 8-core Mainnet run |
| --- | --- | ---: |
| `outputs_scanned` | Outpoint runs, block-hash rows, and counters for every replay chunk through `S` | 2 min 15 s |
| `outpoints_resolved` | Primary SST files, address runs, the projection accumulator, and the UTXO summary | About 9 min |
| `rows_prepared` | Every SST file the load needs | About 14 min |

| Field | Why a resume needs it | Advance rule |
| --- | --- | --- |
| `canonical_lineage` | The `StoreLineageId` of the canonical store it reads | Fixed |
| `canonical_checkpoint` | Height `S`, block hash, block count, and sequence digest | Fixed |
| `last_chunk` | Last replay chunk in the scan, always the chunk that ends at `S` | Fixed |
| `stage` | Last completed stage | To the next stage |
| `row_counts`, `accumulator`, `utxo_summary` | Evidence that cold validation checks | Written by the stage that completes them |

The batch boundary is the whole scan through `S`. The design has no checkpoint
in the middle of a scan. Runs from different chunks interleave, so each would
need a full flush and a fan-in increase, to save at most about two minutes on
the measured host.

The savings come from one benchmark run on 2026-12-14, whose wallet build took
about 16 minutes.

Undo rows are not checkpointed. They depend on the canonical tip at
publication, so the final tail step always derives them again.

## State machine

The state is derived from what is on disk. No field stores it, so no field can
contradict the files.

| State | Meaning | How it is recognized |
| --- | --- | --- |
| `building` | Work has started and nothing is reusable | BUILDING control or staging files, no record |
| `checkpointed` | Work through the boundary is reusable | BUILDING or absent control, valid record |
| `resuming` | A process is checking a record | Build lock held, checks not finished |
| `published` | The store is complete | READY control |
| `failed` | Construction stopped and retained its progress | Process exited with a refusal, record unchanged |

| From | To | Trigger |
| --- | --- | --- |
| None | `building` | Construction starts |
| `building` | `checkpointed` | The first record is durable |
| `building` | None | The process stopped. The next start discards the unfinished files |
| `checkpointed` | `checkpointed` | The next record is durable |
| `checkpointed` | `resuming` | Restart |
| `checkpointed` | `failed` | The running build hits a storage or validation error |
| `checkpointed`, `building` | `published` | READY is durable |
| `resuming` | `checkpointed` | Every check passes |
| `resuming` | `failed` | A check fails |
| `failed` | `resuming` | Restart |
| `failed` | None | Operator reset |

READY always wins. If a READY store and a record both exist, the process
stopped during cleanup. The next start removes the record and staging.

### Durability order: canonical checkpoint

Ingest takes a checkpoint at the first stride end at least 120 seconds after
the previous one. A stop loses at most that interval plus one stride.

1. Stop feeding the loader after block `H`. Wait until every segment through
   `H` is sealed. Sealing already syncs each file, renames it into place, and
   syncs its directory.
2. Finish the open SST files. Write each sorter's buffered rows as a run and
   sync the run. Runs are not synced today.
3. Sync the staging directory. Creating files is not durable without this.
4. Replace the record as described above.
5. Log `canonical_construction_checkpointed` and continue with `H + 1`.

Until step 4 finishes, the previous record stays valid. It names only files
that this checkpoint did not change. A failed sync ends the process. Ingest
does not retry it, because the kernel may already have dropped the dirty pages.

### Durability order: canonical publication

1. Load the final live tail and finish all files.
2. Create the RocksDB database and ingest the SST files by hard link, so the
   originals stay in staging. Merge sort runs without deleting them.
3. Flush, reopen, validate, write the construction manifest, and commit READY,
   as today.
4. Rename `<canonical>.building` to `<canonical>` and sync the parent
   directory. The parent is not synced today.
5. Delete the record, then the staging directory.

A crash in step 2 or 3 returns to the last record. The partly loaded database
is discarded and created again beside the retained segments. Its new cursor key
is harmless, because an unpublished store has never issued a cursor.

### Durability order: wallet

A stage checkpoint syncs the stage's files, syncs the staging directory, and
replaces the record. Only then may the projector delete the previous stage's
inputs. Publication keeps its current order: load, flush, reopen, cold
validation, then the tail, undo rows, and READY in one synced batch. Clearing
the header's rebuild byte, the record, and staging follow in that order.

A crash after `rows_prepared` discards the BUILDING wallet database, loads the
retained SST files again, and repeats cold validation.

## Resume

### Checks, in order

Every check runs before any new work. Steps 1 to 6 change no build files.

| # | Step | Canonical | Wallet |
| ---: | --- | --- | --- |
| 1 | Exclusive access | Take `<canonical>.build-lock`, a new lock | Take the existing `<wallet>.build-lock` |
| 2 | Record | Checksum, format, and component | Same |
| 3 | Identity | Network, schema, and settings | Same |
| 4 | Retained files | Re-read each segment and compare SHA-256. Re-read each SST file and run | Re-read each SST file and run |
| 5 | Source | Hash at `H` and at the build tip match the archive node. The frontiers at `H` match the node's tree state | Lineage matches, `S` is not above the canonical settled tip, and the sequence digest at `S` matches |
| 6 | Next input | Block `H + 1` names the block at `H` as its parent | The tail links to `S` |
| 7 | Unrecorded tail | Delete files the record does not name | Same |

Re-reading the SST files also rebuilds the running per-family digests, which
cannot be saved mid-stream. The resumed build then passes the same publication
checks as an uninterrupted one.

Step 7 deletes only files inside the component's own staging directory and
segment directory. It cannot remove reusable work, since a file outside the
record was never part of a checkpoint.

The resumed build keeps its original build tip. Both builds then produce the
same store, and normal following covers the blocks mined since.

### How the two boundaries agree

The canonical record never mentions the wallet. The wallet record names its
canonical source. Canonical is always durable first, because the projector
builds only from a READY canonical store.

| Situation at restart | Outcome |
| --- | --- |
| Canonical has a record, no wallet exists | Ingest resumes. The projector waits for READY, as today |
| Canonical is READY, wallet has a record, all checks pass | The projector resumes at its stage |
| Canonical is READY and has moved past `S` | Normal. The wallet finishes at `S`, then catches up |
| Canonical settled tip is below `S` | Disagreement. The wallet stops |
| Canonical lineage or digest at `S` differs | Disagreement. The wallet stops |
| Canonical is unpublished but a wallet record exists | Disagreement. The canonical store was replaced. The wallet stops once canonical is READY and its lineage is compared |
| Both are READY and the wallet lags | Not construction. The projector replays events from its durable cursor, as today |

Canonical is authoritative in every disagreement. The resolution never changes
the canonical store. The operator resets the wallet, which is rebuilt from
canonical.

### Catching up a resumed wallet

Today the build publishes everything from `S` to the current canonical tip in
one batch, limited by `MAX_WALLET_PROJECTION_TRANSITION_LOGICAL_BYTES`. After a
long stop that span can exceed the limit.

A resumed wallet advances in several bounded batches while its control still
says BUILDING. The last batch writes READY. Readers see nothing until then.
A crash between batches returns to `rows_prepared`. Catch-up reads canonical
blocks, not retained events, so event expiry cannot strand a paused build.

## Stop or restart

| Condition | Action | Retained progress |
| --- | --- | --- |
| No record | Discard the unfinished build and start over, as today | None existed |
| Clean stop, crash, or out of memory | Resume on the next start | Kept |
| Node unavailable or still syncing | Wait or exit as ingest does today | Kept |
| Disk full or I/O error | Stop | Kept |
| Record damaged, or a retained file missing or damaged | Stop | Kept |
| Network or setting differs | Stop | Kept |
| Schema or record format differs | Stop | Kept |
| Node reports another hash at `H` or at the build tip | Stop | Kept |
| Wallet disagrees with canonical | Stop the projector only | Kept |

Zinder does not fall back to an earlier checkpoint. Only the newest record
exists, and silently losing progress would hide a failing disk.

### Deleting retained progress

Retained progress is deleted in exactly three cases:

1. The store is READY, and installed in the canonical case.
2. The operator runs the reset command.
3. A newer durable record supersedes an older stage's inputs.

A restart, a failed check, or a new Zinder release never deletes it. The
current schema-upgrade path, which discards unfinished staging, must leave
staging with a record in place.

### Failure messages

Each refusal logs one error event and exits with a nonzero status. The event is
`canonical_construction_resume_refused` or
`wallet_construction_resume_refused`. It carries `reason`, `resume_height`,
`generation`, `expected`, and `observed`.

Every message ends with the same two sentences, shown once here:

> Retained progress through height {H} was not changed. To discard it and
> rebuild, run `zinder construction reset --component {component}`.

When the record itself is unreadable, the first sentence reads "Retained
progress was not changed; its height is unknown."

| From | `reason` | Message |
| --- | --- | --- |
| `resuming` | `build_in_progress` | Another process is building {path}. Stop it before starting this one. (No reset sentence.) |
| `resuming` | `record_damaged` | The construction record at {path} failed its checksum. |
| `resuming` | `record_format_unsupported` | The construction record uses format {observed}; this release reads {expected}. Run the release that started the build to continue it. |
| `resuming` | `network_mismatch` | The build at {path} is for {expected}, but this process is configured for {observed}. Check the network and the data directory. |
| `resuming` | `schema_mismatch` | The build uses schema {expected}; this release writes {observed}. Run the release that started the build to continue it. |
| `resuming` | `settings_mismatch` | `{setting}` was {expected} when the build started and is now {observed}. Restore the setting to continue. |
| `resuming` | `file_missing` | The build needs {file}, which is missing. |
| `resuming` | `file_damaged` | {file} failed its checksum: expected {expected}, found {observed}. Check the disk before rebuilding. |
| `resuming` | `node_hash_mismatch` | The build has block {expected} at height {height}; the node reports {observed}. Check that the node follows the right chain. |
| `resuming` | `node_tree_state_mismatch` | The build's note commitment trees at height {height} differ from the node's. |
| `resuming` | `parent_mismatch` | Block {height} names parent {observed}; the build ends at {expected}. |
| `resuming` | `canonical_replaced` | The wallet build reads canonical store {expected}; the store at {path} is {observed}. |
| `resuming` | `canonical_behind` | The wallet build needs canonical blocks settled through {expected}; they are settled through {observed}. |
| `resuming` | `canonical_digest_mismatch` | The canonical blocks through height {height} differ from those the wallet build read. |
| `checkpointed` | `storage_full` | No space left on {volume}. Free space and restart to continue from height {H}. |
| `checkpointed` | `storage_io` | Writing {file} failed: {error}. Restart to continue from height {H}. |
| `checkpointed` | `validation_failed` | The finished build failed validation: {error}. |
| `building` | `storage_full`, `storage_io`, `validation_failed` | Same as above, but the last sentences read "No checkpoint was reached. The next start rebuilds from the beginning." |

The three `checkpointed` failures log `canonical_construction_failed` or
`wallet_construction_failed` instead, because no resume was refused.

A successful resume logs `canonical_construction_resumed` or
`wallet_construction_resumed`, with the resume height, generation, and the
number and bytes of discarded unrecorded files.

## Reset command

```text
zinder construction status [--data-dir PATH | --config PATH] [--json]
zinder construction reset --component canonical|wallet [--data-dir PATH | --config PATH] [--yes]
```

`status` is read-only. It prints each component's state, boundary, generation,
retained bytes, and the result of steps 2 and 3.

`reset` follows these rules:

- It takes the component's build lock, and refuses while a writer runs.
- It refuses a READY store, including one waiting in staging to be installed.
- It prints the paths, height, and bytes it will delete. Without `--yes` it
  deletes nothing and exits with a nonzero status.
- It deletes the record first, then the files. An interrupted reset leaves a
  build without a record, which the next start discards.
- It deletes only the named component's unpublished files. Resetting the wallet
  never touches canonical. Resetting canonical leaves a wallet record alone;
  the lineage check then refuses it.

## Readers

A reader admits a store by its header and READY control, and this design
changes neither. An interrupted canonical build has no store at the published
path. An interrupted wallet build keeps its header's rebuild byte set and its
control at BUILDING. Opening either staging path directly still returns
`StoreNotReady`. Tests must cover each reader against a store with a valid
record and no READY.

## Costs to measure

These figures are estimates or bounds. #1387 and the wallet follow-up must
measure them before the feature becomes the default.

| Cost | Estimate | Proposed limit |
| --- | --- | --- |
| Canonical build time | About 12 checkpoints in a 25-minute build, each with a short loader stall | 3% |
| Checks on resume | One read of the retained files, at most about 33 GB at the end of a Mainnet build | 10% of a full build |
| Canonical disk | Hard-linked SST files cost nothing extra. Sort runs stay until READY | Report the peak |
| Wallet disk | Retained inputs can overlap the next stage. Measured peaks of 37 GB and 39 GB could in the worst case add up | Report the peak |

## Alternatives rejected

- **Resume from the highest stored block.** Segments, index rows, tree
  frontiers, and wallet rows advance separately, so no single height describes
  them.
- **Commit each block transactionally during construction.** It gives a simple
  resume point but gives up the bulk load that makes construction fast.
- **Store the checkpoint in the unpublished database.** The files it would
  describe live outside RocksDB, and column families are loaded one by one, so
  the database cannot commit them together.
- **One record for both components.** It needs two writers for one file, and a
  wallet failure could then block a canonical resume.
- **Discard automatically on a mismatch.** A wrong `--network` or a changed
  setting would delete hours of work that restoring the setting recovers.

## Out of scope

Materialized views, PostgreSQL construction, and per-block construction commits
are not covered. PostgreSQL defers its WAL flush to the end of the baseline
load, so it needs its own design.

## Open questions for the human owner

Each question has a recommendation. Approval without comment accepts all of
them.

1. **Should Zinder resume first builds at all?** This reverses ADR-0009
   decision 2 and adds recovery state that must be tested. It saves up to 25
   minutes of canonical work on 8 cores, and hours on 2 to 4 cores.
   *Recommendation: yes, canonical first.*
2. **When should wallet checkpoints ship?** They save at most about 14 minutes
   on 8 cores, more on smaller hosts, and can raise peak disk use. *Recommendation: approve the wallet
   design now, and build it after canonical resume passes the crash tests. Until
   then an interrupted wallet build restarts alone, as today.*
3. **Are wallet stage boundaries enough?** The alternative adds checkpoints
   inside the scan, at some build-time cost. *Recommendation: stages only.*
4. **Should damaged or unreconcilable wallet progress stop the projector?**
   Stopping protects evidence and follows
   [#1374](https://github.com/ZcashFoundation/zinder/issues/1374). Rebuilding
   automatically would restore service sooner, since canonical holds everything
   the wallet needs. *Recommendation: stop.*
5. **What happens when a release changes the schema during a build?** The
   choices are to stop until the operator resets or returns to the old release,
   or to rebuild automatically. *Recommendation: stop.*
6. **Are a 120-second interval and a 3% build-time limit acceptable?** A shorter
   interval loses less work and costs more. *Recommendation: yes, as fixed
   constants with no configuration.*
7. **Is `zinder construction status|reset` the right command, with `--yes`
   required to delete?** *Recommendation: yes.*

## On approval

The approver records the decision on #1386, including an answer to each open
question. The change that implements each part then moves its content to the
owning page:

- ADR-0009: decision 2, its evidence, the consequence about stopping a first
  sync, the rejected alternative on resuming, and the revision history.
- [Chain ingestion](chain-ingestion.md#restart-during-construction) and
  [Storage backend](storage-backend.md): the resume behavior, the record
  layout, and the durability order.
- [Initial sync](../runbooks/initial-sync.md#restarts-during-the-first-sync):
  the restart table, refusals, and reset steps.
- [Service operations](service-operations.md), [Features](../features.md), and
  the [log event reference](../reference/metrics.md).

This page is deleted when the last part ships.
