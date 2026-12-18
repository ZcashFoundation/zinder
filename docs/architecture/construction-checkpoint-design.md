# Proposal: construction checkpoints

> **Status: proposal, pending human approval.** Nothing on this page is
> implemented. [ADR-0009](../adrs/0009-ingest-lifecycle-and-construction.md)
> decision 2 still applies: a restart during construction starts the build
> over. The gate is that the owner has accepted the recorded design: a comment
> on [#1386](https://github.com/ZcashFoundation/zinder/issues/1386) states the
> decisions and names the commit of this page they refer to.
> [#1387](https://github.com/ZcashFoundation/zinder/issues/1387) and
> [#1388](https://github.com/ZcashFoundation/zinder/issues/1388) start after
> that comment.
>
> **This page is temporary.** `docs/` does not keep plans or dated evidence.
> Each part moves to its owning page when it ships, and this page is deleted
> with the last part or when the proposal is rejected.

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
- Retained files live outside the database directory, so an unpublished
  database can be discarded after any crash.
- READY stays the only publication signal. Readers never read a record.
- When a check fails, the process stops and keeps all retained progress. Only
  publication or an explicit reset deletes it.
- A resumed wallet always replays forward from its checkpoint, however far
  behind it is. It never discards progress on its own.
- A wallet build never fails for lack of space because of a checkpoint it could
  have skipped. It checks free space first.
- Canonical resume ships first. Wallet checkpoints follow the
  [delivery order](#delivery-order).

## Why reconsider restarting from scratch

ADR-0009 rejected resuming on the basis of a 45-minute build. The cost of a
restart depends on the host:

| Mainnet build | Time lost by a stop near the end |
| --- | ---: |
| Canonical, 8 cores | 25 min |
| Wallet, 8 cores | 14 min |
| Canonical, 4 cores, every-block checkpoints, older build | 2 h 34 min |
| Canonical, 2 cores, every-block checkpoints, older build | 4 h 28 min |

The last two rows come from the
[ADR-0009 evidence](../adrs/0009-ingest-lifecycle-and-construction.md#evidence).
Resume matters most on small hosts, which are also the likeliest to be stopped
by a memory limit.

## What exists today

These facts about the current build decide the shape of this design:

- **The unpublished canonical database holds no block rows until the load
  ends.** Index rows go to SST files and sort runs beside the database.
  Ingestion happens at the end, one column family at a time, so a crash can
  leave some families loaded and others empty.
- **Sealed segments are written inside that database directory**, in
  `<canonical>.building/segments/`. Discarding the database would discard them.
- **Ingestion takes the SST files away.** Both stores ingest with
  `move_files`, which unlinks the originals. Sort merges delete their inputs.
- **Wallet progress has a height only while it scans.** The scan reads settled
  canonical blocks in 4,096-block chunks. The stages after it sort by outpoint
  and by address, so their partial output belongs to no height.

The projector starts building only after the canonical store is READY. A
finished canonical store already survives an interrupted wallet build.

## Prerequisites

Four gaps must close before any checkpoint is written. They block #1387.

| # | Gap today | Required change |
| ---: | --- | --- |
| P0-1 | Canonical construction has no external lock. Only the wallet has one | Extract one shared `BuildLock` from `WalletBuildLock` and use it for both stores. Ingest takes it before it inspects, discards, builds, installs, or resets anything, and holds it through installation. Schema upgrade takes it too |
| P0-2 | `install_staged_store` renames the store without syncing the parent directory | Sync the parent after the rename |
| P0-3 | Sort runs are flushed but not synced | Sync every run a checkpoint names before the record commits |
| P0-4 | Ingestion, merges, and cleanup delete their inputs | Apply the [ownership rules](#who-may-delete-a-retained-file) |

P0-2 is a durability defect in the current release. A power loss can undo the
rename. The next start then finds the READY store in staging and installs it
again, so no data is lost today. Deleting staging after the rename, as this
design does, makes the sync mandatory.

## On-disk layout

| Path | Content | After a crash |
| --- | --- | --- |
| `<canonical>.building/` | Unpublished RocksDB database, then hard links to the segments | Disposable unless its control is READY |
| `<canonical>.building.block-load-staging/` | Record, sealed segments, SST files, and sort runs | Kept if it holds a record |
| `<canonical>.build-lock` | Build lock file | Kept |
| `<wallet>/` | Unpublished RocksDB database until READY | Disposable unless its control is READY |
| `<wallet>.projection-load-staging/` | Record, SST files, and sort runs | Kept if it holds a record |
| `<wallet>.build-lock` | Build lock file | Kept |

During construction, the sealer writes segments under
`<canonical>.building.block-load-staging/segments/`. Publication hard-links
them into `<canonical>.building/segments/`. The database directory then never
holds the only copy of reusable work. It can be deleted and recreated without
first deciding whether a directory that holds segments but no database is a
store, which admission reports as `Unrecognized`. A hard link shares the
file's inode, so fs-verity protection carries over.

A process that creates a staging directory syncs the directory and its parent
before it writes a record there.

### Who may delete a retained file

Both ingestion paths, `block_load.rs` in `zinder-store` and `store.rs` in
`zinder-wallet-rocksdb`, use these options:

| Option | Value | Why |
| --- | --- | --- |
| `set_move_files` | `false` | Moving unlinks the retained original |
| `set_link_files` | `true` | Adds a hard link and leaves the original |
| `set_failed_move_fall_back_to_copy` | `false` | The RocksDB default is `true`, which would silently double disk use |
| `set_allow_global_seqno` | `false`, as today | Ingestion must not need to assign a sequence number to a linked file |

With the copy fallback off, construction needs hard links between sibling
directories. Today a filesystem without them still builds, by copying. A build
therefore tests a hard link before it fetches blocks and stops with
`hard_link_unsupported` if the test fails.

Other deletion rules:

- The canonical build keeps the sort runs that a record names until READY. A
  merge deletes only its own intermediate outputs.
- The wallet build keeps the files a record names until the next stage's record
  is durable, then deletes them at once. It removes staging only after READY.
  Today it removes staging before. Files that no record names are deleted as
  soon as they are consumed, as today.
- Cleanup of unreferenced segments takes its list of referenced segments from
  the store's index. It must never run on a store without READY, where that
  index can be empty.

## The record

Each component's record is `construction-checkpoint.json` in its staging
directory. The records are separate because each store has one writing process.
A record is outside the store directory, so a published store, a backup, or a
snapshot never contains one.

To replace a record, the writer writes a temporary file, syncs it, renames it
over the old one, and syncs the directory.

### Fields in both records

"Fixed" means the first checkpoint writes the field and every later checkpoint
must carry the same bytes. The owner of every field is the component whose
record it is.

| Field | Content | Advance rule |
| --- | --- | --- |
| `format_version` | Version of this record | Fixed |
| `component` | `canonical` or `wallet` | Fixed |
| `construction_id` | Random 16 bytes naming this build | Fixed |
| `generation` | Counter, from 1 | Plus 1 at each checkpoint |
| `network` | Network and activation-table fingerprint | Fixed |
| `schema_version` | Store schema, plus the artifact, segment, and replay-digest versions | Fixed |
| `settings`, `settings_digest` | The output-affecting settings, and their digest | Fixed |
| `boundary` | The component's resume boundary, defined below | Moves forward only |
| `files` | Every retained file: path, length, SHA-256, row count, logical bytes, and first and last key | Canonical appends. Wallet replaces the list at each stage |
| `record_sha256` | Checksum of the fields above | Recomputed at each checkpoint |

The published construction manifest also stores `construction_id`. Cleanup uses
it to tell a leftover record of the same build from another build's progress.

**Output-affecting settings** change the published rows or decide whether
retained files can be read. Storing them in clear lets a mismatch name the
setting and both values.

| Component | Settings |
| --- | --- |
| Canonical | `target_height`, first height and its predecessor, raw-blob policy, light-client proofs, reorg window, and tree-state checkpoint selection, including the commitment budget when one applies |
| Wallet | `first_retained_block`, supported reorg depth, canonical replay contract (identity, replay format, block-digest, and sequence-digest versions), and sort partition layout |

`target_height` and the wallet's partition layout are derived, not configured.
A resume takes both from the record. Retained wallet runs are unreadable under
another layout, although the layout does not change the published rows.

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
| `first_height`, `first_parent_hash`, `first_hash` | Start of the loaded range, reported in the load evidence | Fixed |
| `height`, `block_hash` | Parent of the next block, checked against the node | To the new `H` |
| `sequence_checkpoint` | Block count, replay bytes, and sequence digest through `H` | Extended through `H` |
| `sequence_counters` | Every running total in `BlockSequence`: blocks, transactions, segment entries, blobs, tree-state checkpoints, proofs, and logical bytes per family | Added to |
| `tree_frontiers`, `tip_metadata` | Sapling, Orchard, and Ironwood frontiers and tree sizes after `H` | Replaced by the values after `H` |
| `checkpoint_tree_sizes` | Tree sizes at the last stored tree-state checkpoint. A stride end is rarely one, and a commitment budget counts from there | Replaced when a checkpoint row is stored |
| `subtree_roots` | Roots completed so far, which the build holds only in memory | Appends |
| `history_tree` | One of three forms: `disabled`, `before_heartwood`, or the epoch (start height, branch ID, encoding version), `through_height`, and peaks | Replaced by the state after `H` |
| `segments` | Index entry of every sealed segment: range, length, and digests | Appends |

Tree hashing runs ahead of the store loader. The frontiers must therefore
travel with block `H` to the loader. Reading the hasher's current frontiers at
checkpoint time would record a later height.

`files` lists the finished SST files and the block-hash and
transaction-location sort runs. The unsettled live-tail families hold only
blocks above the ceiling and are never part of a checkpoint.

**One type holds all of this state.** The loader starts from a single
resume-state value, and a fresh build passes the empty value at the history
predecessor. The record is built by taking that value apart without a
catch-all pattern. A field added to the loader then fails to compile until the
record carries it. The wallet build follows the same rule.

### Wallet boundary

The boundary is a pair: a pinned settled height `S`, and the last completed
stage at `S`.

| Stage | Durable output | Saved on resume, 8-core Mainnet run |
| --- | --- | ---: |
| `outpoints_resolved` | Block-hash and primary SST files, address runs, the projection accumulator, and the UTXO summary | 7 to 9 min |
| `rows_prepared` | Every SST file the load needs | 10 to 14 min |

The complete builds took 12 to 16 minutes.

| Field | Why a resume needs it | Advance rule |
| --- | --- | --- |
| `canonical_lineage` | The `StoreLineageId` of the canonical store it reads | Fixed |
| `canonical_checkpoint` | The complete sequence checkpoint at `S`: block, count, replay bytes, and digest | Fixed |
| `last_chunk` | Last replay chunk in the scan, always the chunk that ends at `S` | Fixed |
| `stage` | Last completed stage | To the next stage |
| `row_counts`, `accumulator`, `utxo_summary` | Evidence that cold validation checks | Written by the stage that completes them |

The batch boundary is the whole scan through `S`. There is no checkpoint inside
the scan or right after it. The scan takes about two minutes, and keeping its
outpoint runs would add up to 37 GB at the moment the build already uses the
most disk. See [Wallet disk](#wallet-disk).

Undo rows are not checkpointed. They depend on the canonical tip at
publication, so the tail step always derives them again.

## State machine

### States on disk

The files define the state. No field stores it, so no field can contradict
them.

| State | Meaning | How it is recognized |
| --- | --- | --- |
| `absent` | Nothing has started | No store and no staging |
| `building` | Work has started and nothing is reusable | Staging or a BUILDING database, no record |
| `checkpointed` | Work through the boundary is reusable | A record, no READY control |
| `published` | The store is complete | READY control |

`resuming` is `checkpointed` while a live process holds the build lock and runs
its checks. The operating system releases the lock when the process dies, so
the state after a crash is `checkpointed`.

### Runtime outcomes

`failed` is how a process ended, not a state on disk. The process logs an
error, exits with a nonzero status, and leaves the on-disk state as it was.

| From | To | Trigger |
| --- | --- | --- |
| `absent` | `building` | Construction starts |
| `building` | `checkpointed` | The first record is durable |
| `building` | `absent` | The next start discards a build that stopped without a record |
| `checkpointed` | `checkpointed` | The next record is durable |
| `checkpointed` | `resuming` | A process takes the lock and starts the checks |
| `resuming` | `checkpointed` | The checks pass and building continues, or the process stops |
| `building`, `checkpointed` | `published` | READY is durable |
| `building`, `checkpointed` | `absent` | Operator reset |
| `building`, `checkpointed`, `resuming` | Unchanged, process `failed` | A check, storage operation, or validation fails |

### Recovery when READY exists

A crash around publication can leave READY beside staging or a record. Each
case has one outcome:

| Found on start | Action |
| --- | --- |
| READY in `<canonical>.building`, nothing at `<canonical>` | Validate it as any writer open does, rename it into place, sync the parent, then clean staging |
| READY at `<canonical>`, record with the same `construction_id` | Open it. Delete the record, sync, and delete staging |
| READY at `<canonical>`, record with another `construction_id` | Open it. Leave the other build's files and log a warning with the reset command |
| A store at `<canonical>` and READY in `<canonical>.building` | Stop. Change nothing. An operator must choose one |
| Wallet READY, header rebuild byte still set | Open and validate it, clear the byte durably, then clean the record and staging |
| READY with an unreadable, damaged, or incompatible store, in either place | Stop with the store's own error. Change nothing, including staging |
| Control unreadable, so READY cannot be ruled out | Same as the previous row |

Only a control record that reads as BUILDING makes a database directory
disposable. An open that fails for any other reason never leads to a deletion.

### Durability order: canonical checkpoint

Ingest takes a checkpoint at the first stride end that is both at least 120
seconds after the previous one and at least 256 MiB of logical replay bytes
past it. The byte floor avoids many tiny files when blocks are small. Ingest
also takes one at the last eligible stride, before the final load phases.

1. Stop feeding the loader after block `H`. Wait until every segment through
   `H` is sealed. Sealing already syncs each file, renames it into place, and
   syncs its directory.
2. Finish the open SST files. Write each sorter's buffered rows as a run and
   sync the run.
3. Compute the SHA-256 of each new SST file and run.
4. Sync the staging directory.
5. Replace the record.
6. Log `canonical_construction_checkpointed` and continue with `H + 1`.

Until step 5 finishes, the previous record stays valid. It names only files
that this checkpoint did not change. A failed sync ends the process. Ingest
does not retry it, because the kernel may already have dropped the dirty pages.

The interval and the floor are provisional fixed constants. No configuration
key or environment variable changes them. Tests inject a checkpoint trigger
through a test-only constructor, for example "after stride 3", so they do not
depend on the clock.

### Durability order: canonical publication

1. Load the final live tail, finish all files, and sync staging.
2. Delete any BUILDING database at `<canonical>.building` and create a new one.
   Hard-link the segments into it and sync the segment directories.
3. Merge the sort runs and ingest the SST files by hard link.
4. Flush, reopen, validate, write the construction manifest, and commit READY.
5. Rename `<canonical>.building` to `<canonical>` and sync the parent.
6. Delete the record and sync the staging directory.
7. Delete staging and sync the parent.

A crash in steps 1 to 3, or before READY is durable in step 4, returns to the
last record. The new database's cursor key is harmless, because an unpublished
store has never issued a cursor. A crash after READY follows the recovery table
above.

### Durability order: wallet

A stage checkpoint syncs the stage's files, syncs the staging directory,
replaces the record, and syncs the directory again. Only then may the projector
delete the previous stage's files.

`outpoints_resolved` has a condition. The projector writes it only if the
volume has enough free space, as [Wallet disk](#wallet-disk) describes.
Otherwise it logs `wallet_construction_checkpoint_skipped` with the required
and available bytes, and continues without it. `rows_prepared` has no condition,
because it keeps only files that the finished store needs anyway.

Publication loads by hard link, flushes, reopens, runs cold validation, and
applies the tail. The last tail batch writes READY. Then, in order, the
projector clears the header's rebuild byte, deletes the record, syncs the
staging directory, deletes staging, and syncs the parent.

A crash after `rows_prepared` discards the BUILDING database, loads the
retained SST files again, and repeats cold validation.

## Resume

### Checks, in order

Every check runs before any new work. Steps 1 to 6 change no build files.

| # | Step | Canonical | Wallet |
| ---: | --- | --- | --- |
| 1 | Exclusive access | Take the build lock | Same |
| 2 | Record | Checksum, format, and component | Same |
| 3 | Identity | Network, schema, and settings | Same |
| 4 | Retained files | Authenticate every segment, SST file, and run | Authenticate every SST file and run |
| 5 | Source | Wait until the node's tip reaches the build tip. Then its hashes at `H` and at the build tip, and its tree state at `H`, must match | Lineage matches. Wait until canonical is settled through `S`. Then the complete sequence checkpoint at `S` must match |
| 6 | Next input | Block `H + 1` names the block at `H` as its parent | The next canonical block, if any, names `S` as its parent |
| 7 | Unrecorded tail | Delete staging files the record does not name, and a BUILDING database | Same |

Step 7 deletes nothing reusable, since a file outside the record was never part
of a checkpoint.

**Waiting is not a mismatch.** A node whose tip is below `H` or below the build
tip may be restarting or still syncing. Ingest reports `node_unavailable` or
`upstream_not_ready`, as it does today, and tries again. `node_hash_mismatch`
applies only when the node has a block at that height with another hash.
A canonical store below `S` with the right lineage, such as a restored backup,
is also still catching up, so the projector waits.

The resumed build keeps its original build tip. Both builds then produce the
same store, and normal following covers the blocks mined since.

### Authenticating retained files

Step 4 compares each file's length and SHA-256 with the record. It does not
decode SST rows, because the pinned `rust-rocksdb` 0.54.1 has no SST reader.

For a sealed segment with active fs-verity, the kernel's measured digest can
replace the full read. The digest must equal the one in the record. Damage to
the payload then appears as a read error when the block is used, not during
step 4. Files without fs-verity are always read in full.

After step 4, each SST writer and sorter continues from the next unused file
number, so a resumed build never reuses the name of a recorded file.

### Certifying a resumed build

The manifest needs one digest per column family over all its rows. The running
digest cannot be saved in the middle of a file sequence, so a resumed process
does not have it for rows written before the restart.

A resumed build therefore always publishes through a cold scan of the finished
database. An uninterrupted build keeps the faster path it uses today.

The existing `prepare_cold_certified_publication` cannot be used unchanged. It
compares its scan with family digests from the same writer process. #1387 adds
a variant for resumed builds:

- It takes the family digests from the cold scan.
- It checks row counts and logical bytes per family against
  `sequence_counters` and the `files` list.
- It checks the sequence digest, the segment digests, and the final tree state
  as the existing path does.
- It still compares digests for the families that the resumed process wrote in
  full: block hash, transaction location, live tail, and subtree roots.

### What equivalence means

#1388 compares an interrupted build with an uninterrupted one by logical
content:

| Must match | May differ |
| --- | --- |
| Rows of every column family | SST file boundaries and names |
| Segment files and digests | Construction manifest digest |
| Sequence digest and counts | `construction_id` |
| Tree states and subtree roots | Cursor key |
| Wallet rows, accumulator, and UTXO summary | Store lineage ID |

The tests place stops with the injected checkpoint trigger and the existing
`crash_point` hooks, never with elapsed time.

### How the two boundaries agree

The canonical record never mentions the wallet. The wallet record names its
canonical source. Canonical is always durable first, because the projector
builds only from a READY canonical store.

| Situation at restart | Outcome |
| --- | --- |
| Canonical has a record, no wallet exists | Ingest resumes. The projector waits for READY, as today |
| Canonical is READY, the wallet has a record, all checks pass | The projector resumes at its stage |
| Canonical is READY and has moved past `S` | Normal. The wallet finishes at `S`, then catches up |
| Canonical has the right lineage and is settled below `S` | The projector waits |
| Canonical lineage or sequence checkpoint at `S` differs | Disagreement. The projector stops |
| Canonical is unpublished and a wallet record exists | The canonical store was replaced. The projector waits for READY, then stops on the lineage |
| Both are READY and the wallet lags | Not construction. The projector replays events from its durable cursor, as today |

Canonical is authoritative in every disagreement. The resolution never changes
the canonical store. The operator resets the wallet, which is rebuilt from
canonical.

### Catching up a resumed wallet

A resumed wallet is complete only through `S`, while canonical has moved on.
Today the build publishes everything from `S` to the canonical tip in one batch
of at most 1 GiB of logical bytes
(`MAX_WALLET_PROJECTION_TRANSITION_LOGICAL_BYTES`). After a long stop that span
can exceed the limit.

**Recommendation: replay forward in bounded batches while the control still says
BUILDING, whatever the lag, and write READY in the last batch.** There is no lag
at which Zinder discards the checkpoint on its own.

#### Options compared

| | A. Replay forward (recommended) | B. Rebuild when behind | C. Hybrid with a lag threshold |
| --- | --- | --- | --- |
| Behavior | Keep the checkpoint and replay from `S` | Above a small lag, discard it and rebuild at the current tip | Replay below the break-even lag, rebuild above it |
| Time to READY | About 2 min plus lag | 12 to 16 min | The lower of the two |
| Peak wallet disk | About 21 GB from `rows_prepared`, up to 88 GB from `outpoints_resolved` | 57 to 61 GB | Either |
| Reorg safety | One fixed source fence. Only settled blocks are written before the last batch | Same as a fresh build | Both paths to prove |
| Code | One loop over the existing transition planner | A threshold and a deletion path | Both, plus a threshold that depends on the host |
| What the operator sees | Height rising toward the tip | Progress discarded without being asked | Either, decided by a constant |
| Tests | Vary the lag and the batch limit | Both sides of the threshold | Both sets, and the boundary |

The times come from four Mainnet builds on 8 cores. In each, the tail step
replayed 1,000 blocks in 21 to 25 seconds, or 40 to 49 blocks per second. At 43
blocks per second, resuming from `rows_prepared` compares with a 16-minute
rebuild as follows:

| Canonical is ahead by | Replay | Total to READY |
| --- | ---: | ---: |
| 1 day, 1,152 blocks | 27 s | About 2.5 min |
| 7 days | 3 min | About 5 min |
| 30 days | 13 min | About 15 min |
| 90 days | 40 min | About 42 min |

The total includes about 2 minutes to check the files, load them, run cold
validation, and replay the reorg window. These totals are estimates from
measured stages, not a measured resume.

The break-even lag was 21 to 31 days from `rows_prepared`, and 13 to 19 days
from `outpoints_resolved`. A build interrupted for that long is rare, and then
A costs some extra minutes but still finishes correctly. B would discard work
in the common case, a restart within a day, where A is five times faster. C
gains only in the rare case, and adds a second path and a fourth reason to
delete retained progress.

A has a precedent. The PostgreSQL wallet build replays canonical blocks in
bounded batches, splits a batch that exceeds the limit, and writes READY with
the last one.

**Advisory threshold.** When the lag at the start of catch-up exceeds 15,000
blocks, about 13 days, the projector logs
`wallet_construction_catch_up_long`. The event carries the lag and the reset
command, and says that a rebuild may be faster. It changes nothing else. The
number is the lowest break-even measured, rounded down.

#### Steps

1. Refresh the canonical secondary. Compare its lineage and its complete
   sequence checkpoint at `S` with the record.
2. Load the retained rows and run cold validation at `S`, as a fresh build does.
3. Replay from `S` to the canonical settled tip, 1,000 blocks at a time. Every
   batch is written with a sync and leaves the control at BUILDING. A batch that
   exceeds the byte limit is split in half and planned again, down to one block.
   These blocks are settled, so no undo rows remain after a batch.
4. Refresh canonical once more. Confirm the lineage and the sequence checkpoint
   at the height reached, and fix the source fence: visible tip, settled tip,
   sequence digest, and event position, all from this one refresh.
5. Replay any newly settled blocks as in step 3.
6. Replay the unsettled blocks up to the fence in one batch, with their undo
   rows and READY.

A canonical secondary changes only when the projector refreshes it, so the
source cannot change between steps 4 and 6 and no retry loop is needed. A reorg
of the unsettled branch before step 4 is simply part of what step 4 reads. A
reorg after it arrives as an ordinary event, and the undo rows written with
READY cover it. A changed tip is therefore never a disagreement. Only a changed
lineage or settled prefix is, and it stops the projector.

Undo rows cover exactly the unsettled blocks, so none exist beyond the
supported reorg depth. The last batch has the same size limit as today, because
it spans the reorg window and not the lag.

Catch-up reads canonical blocks, not retained events, so event expiry cannot
strand a paused build. Catch-up batches are not checkpoints. A crash returns to
`rows_prepared` and repeats the load, cold validation, and catch-up.

#### What the operator sees

The projector stays `syncing`. `current_height` rises after each batch, from `S`
toward `target_height`. Its log reports the start, with the lag and the number
of blocks to replay, and the end. `zinder construction status` shows the fixed
height and how far canonical is ahead:

```text
Component:  wallet
Store:      /var/lib/zinder/wallet (not published)
Progress:   rows_prepared at height 3,593,347, generation 2
Record:     valid (files are verified on resume)
Canonical:  settled at 3,601,411, 8,064 blocks ahead
On resume:  replays forward from height 3,593,347
```

#### Tests

- Resume with a lag of zero, one batch, and several batches. The wallet rows
  must match a fresh build at the same tip.
- Repeat with a tiny byte limit that forces splits. The rows must not change.
- Stop after each batch, then resume.
- Replace the unsettled branch before step 4 and after READY.
- Change the lineage, and the digest at `S`. Both must stop the projector and
  delete nothing.

The batch size and byte limit are constructor arguments in tests, not
configuration.

## Stop or restart

| Condition | Action | Retained progress |
| --- | --- | --- |
| No record | Discard the unfinished build and start over, as today | None existed |
| Clean stop, crash, or out of memory | Resume on the next start | Kept |
| Node unavailable, syncing, or behind the build | Wait and retry | Kept |
| Canonical still settling toward `S` | The projector waits | Kept |
| Disk full or I/O error | Stop | Kept |
| Record damaged, or a retained file missing or damaged | Stop | Kept |
| Network or setting differs | Stop | Kept |
| Schema or record format differs | Stop | Kept |
| Node has another block at `H` or at the build tip | Stop | Kept |
| Wallet disagrees with canonical | Stop the projector only | Kept |

Zinder does not fall back to an earlier checkpoint. Only the newest record
exists, and silently losing progress would hide a failing disk.

### Deleting retained progress

Retained progress is deleted in exactly three cases:

1. The build it belongs to is READY, and installed in the canonical case.
2. The operator runs the reset command.
3. A newer durable record supersedes an older wallet stage's files.

In every case the record that names a file stops being durable before the file
is deleted. The process deletes or replaces the record, syncs its directory,
and only then deletes files.

A restart, a failed check, or a new Zinder release never deletes retained
progress. The current schema-upgrade path, which discards unfinished staging,
must leave staging with a record in place.

### Failure messages

Each refusal logs one error event and exits with a nonzero status. The event is
`canonical_construction_resume_refused` or
`wallet_construction_resume_refused`. It carries `reason`, `resume_height`,
`generation`, `expected`, and `observed`.

Unless the table says otherwise, a message ends with these two sentences:

> Retained progress through height {H} was not changed. To discard it and
> rebuild, run `{reset command}`.

`{reset command}` is the complete command, with the component, the paths this
process resolved, and `--yes`. When the record is unreadable, the first
sentence reads "Retained progress was not changed; its height is unknown."

| While | `reason` | Message |
| --- | --- | --- |
| Resuming | `build_in_progress` | Another process is building {path}. Stop it before starting this one. (No ending.) |
| Resuming | `record_damaged` | The construction record at {path} failed its checksum. |
| Resuming | `record_format_unsupported` | To rebuild with this release, run `{reset command}`. To keep the progress through height {H}, run the release that started the build: the record uses format {expected} and this release reads {observed}. (No ending.) |
| Resuming | `schema_mismatch` | To rebuild with this release, run `{reset command}`. To keep the progress through height {H}, run the release that started the build: it uses schema {expected} and this release writes {observed}. (No ending.) |
| Resuming | `network_mismatch` | The build at {path} is for {expected}, but this process is configured for {observed}. Check the network and the data directory. |
| Resuming | `settings_mismatch` | `{setting}` was {expected} when the build started and is now {observed}. Restore the setting to continue. |
| Resuming | `file_missing` | The build needs {file}, which is missing. |
| Resuming | `file_damaged` | {file} failed its checksum: expected {expected}, found {observed}. Check the disk before rebuilding. |
| Resuming | `node_hash_mismatch` | The build has block {expected} at height {height}; the node has {observed}. Check that the node follows the right chain. |
| Resuming | `node_tree_state_mismatch` | The build's note commitment trees at height {H} differ from the node's. |
| Resuming | `parent_mismatch` | Block {height} names parent {observed}; the build ends at {expected}. |
| Resuming | `canonical_replaced` | The wallet build reads canonical store {expected}; the store at {path} is {observed}. |
| Resuming | `canonical_digest_mismatch` | The canonical blocks through height {S} differ from those the wallet build read. |
| Starting | `hard_link_unsupported` | The filesystem at {path} does not support hard links, which construction needs. Use another volume. (No ending.) |
| Building | `storage_full` | No space left on {volume}. Free at least {required} and restart to continue from height {H}. |
| Building | `storage_io` | Writing {file} failed: {error}. Restart to continue from height {H}. |
| Building | `validation_failed` | The finished build failed validation: {error}. |

The `Starting` and `Building` failures log `canonical_construction_failed` or
`wallet_construction_failed`, because no resume was refused. If no record
exists, they end with "No checkpoint was reached. The next start rebuilds from
the beginning."

A successful resume logs `canonical_construction_resumed` or
`wallet_construction_resumed`, with the resume height, generation, and the
number and bytes of discarded unrecorded files.

## Status and reset commands

```text
zinder construction status [--config PATH] [--data-dir PATH]
                           [--storage-path PATH] [--wallet-path PATH] [--json]
zinder construction reset --component canonical|wallet|all
                          [--config PATH] [--data-dir PATH]
                          [--storage-path PATH] [--wallet-path PATH] [--yes]
```

Both commands must find the same stores as the standalone roles. Each path
comes from the first source that sets it:

1. `--storage-path` or `--wallet-path`.
2. `ZINDER_STORAGE__PATH` or `ZINDER_WALLET__PATH`.
3. `storage.path` or `wallet.path` in the `--config` file.
4. The data directory, from `--data-dir`, the environment, the file, or the
   default, in that order.

The output always prints the resolved paths.

### Status

`status` is read-only and takes no lock, so it works while a build runs. It
prints each component's state, boundary, generation, and retained bytes, and
whether a process holds the build lock.

It reads the record but not the retained files, so it reports one of these and
never says a build is resumable:

| Record | Meaning |
| --- | --- |
| `none` | No record |
| `valid` | Checksum and format are correct. The files are not verified; that happens on resume |
| `invalid` | The record is damaged or uses another format |

| Exit code | Meaning |
| ---: | --- |
| 0 | The assessment was printed, whatever it says. `zinder migrate status` works the same way |
| 1 | A path could not be resolved or read |
| 2 | The command line is invalid |

### Reset

Without `--yes`, `reset` prints a preview and deletes nothing:

```text
Component:  canonical
Store:      /var/lib/zinder/canonical (not published)
Progress:   height 2,469,887, generation 14
Deletes:    /var/lib/zinder/canonical.building
            /var/lib/zinder/canonical.building.block-load-staging (21.4 GB)
Keeps:      the wallet build (none found)

Nothing was deleted. To delete these files, run:
  zinder construction reset --component canonical --storage-path /var/lib/zinder/canonical --yes
```

- It takes the build lock of every named component before it deletes anything,
  and refuses if any lock is held.
- It never deletes a READY store, including one waiting in staging, or a store
  whose control it cannot read. It can delete another build's leftover staging
  beside a READY store.
- It deletes the record, syncs the containing directory, deletes the files, and
  syncs the parent. An interrupted reset leaves a build without a record, which
  the next start discards.
- `--component all` resets the wallet, then canonical. A rebuilt canonical
  store has a new lineage, so wallet progress made from the old one can never
  resume. `--component canonical` leaves wallet progress alone and, if any
  exists, recommends `all`.

| Exit code | Meaning |
| ---: | --- |
| 0 | The files were deleted, or there was nothing to delete |
| 1 | Nothing was deleted: preview, a held lock, or a READY or unreadable store. Also a deletion that failed partway, which is safe to run again |
| 2 | The command line is invalid |

## Readers

A reader admits a store by its header and READY control, and this design
changes neither. An interrupted canonical build has no store at the published
path. An interrupted wallet build keeps its header's rebuild byte set and its
control at BUILDING. Opening either staging database directly still returns
`StoreNotReady`. Tests must cover each reader against a store with a valid
record and no READY.

## Costs

### Work lost by a stop

| Stop during | Repeated work |
| --- | --- |
| Canonical block load | Up to the longer of 120 seconds and the time to load 256 MiB, plus one stride |
| Canonical final load, merge, ingestion, validation, or publication | All of these phases, from the last eligible stride |
| Wallet build, before `outpoints_resolved` or if it was skipped | The wallet build so far |
| Wallet build, after `outpoints_resolved` | The address stage |
| Wallet load, cold validation, or catch-up | All of these phases, from `rows_prepared` |

A stop also costs the checks on resume and, for canonical, the cold scan at
publication.

### Build time

A 25-minute canonical build takes about 12 checkpoints. A 4.5-hour build on 2
cores takes up to about 134. Each checkpoint adds up to 4 SST files and 2 sort
runs, so the longer build gains up to about 800 files, or 1,000 with allowance
for merge outputs. That is 134 runs per sorter. One merge pass opens at most 256
runs, and fewer when the open-file limit is low, so a constrained host can need
an extra pass.

The proposed limit is 3% of build time. #1387 must measure it on hosts with 2
and 4 cores, where builds are longest, and not only on 8. The 120-second
interval, the 256 MiB floor, and the 3% limit stay provisional until then.

### Checks on resume

The worst case is a stop near the end of a Mainnet build:

| `raw_blob_policy` | Retained files, at most | Read in full at 1 GB/s |
| --- | ---: | ---: |
| `none` | About 33 GB | Under 1 min |
| `all` (`storage.full_blocks = true`) | About 306 GB | About 5 min |

The rate is an example. At 200 MB/s, the second row takes about 25 minutes,
which is as long as the 8-core build it protects. fs-verity avoids most of that
read when it is active, because segments hold nearly all of the added bytes.
The cold scan at publication reads the store again and has not been measured on
a resumed build.

### Canonical disk

Hard links cost no extra space. The sort runs stay until READY.

### Wallet disk

**The problem.** The wallet build sorts more data than it keeps. It first sorts
every output and spend, then every address entry, and writes both sorts to
temporary files. Today it deletes each file as soon as it has been used. A
checkpoint works only if its files stay, so every checkpoint makes the build
hold files it would otherwise have deleted.

That matters most on a small volume. A build that fits today could run out of
space only because it kept files for a restart that never happens. The
checkpoint would then cause the failure it exists to soften.

**What the build uses today.** Four Mainnet builds were sampled every 5 seconds.
Sizes are above the canonical store's 32.5 GB:

| Phase | Highest disk use |
| --- | ---: |
| Scan and outpoint sort | 35 GB |
| Resolving outpoints, where outpoint runs and address runs overlap | 57 to 61 GB |
| Address sort and rows | 42 to 47 GB |
| Load, validation, and publication | 21 GB |

The often quoted 76 GB is not a disk measurement. It adds the separate peaks of
two sorters, 37 GB for outpoints and 39 GB for address transactions, and leaves
out the finished SST files. The two sorts already overlap today.

**What keeping files adds.** The retained columns are upper bounds: today's
highest use in a phase plus the largest size of the files kept through it.

| Option | Kept files | Peak | Average time saved per stop |
| --- | --- | ---: | ---: |
| No wallet checkpoints | None | 61 GB | 0 |
| `rows_prepared` only | Files the store needs anyway | 61 GB | 1.4 min |
| **`outpoints_resolved` and `rows_prepared`, each released when the next is durable (recommended)** | Address runs | Up to 88 GB | 3 to 4 min |
| Also a checkpoint after the scan, each released when the next is durable | Plus outpoint runs | Up to 98 GB | 4 to 5 min |
| The same three, all kept until READY | All runs | Up to 125 GB | 4 to 5 min |

The last column assumes that a stop is equally likely at any moment of a 12 to
16 minute build. Without checkpoints, such a stop loses 6 to 8 minutes on
average. Builds on smaller hosts take longer, and the savings grow with them.

**Mitigations compared.**

| Mitigation | Effect | Verdict |
| --- | --- | --- |
| Release each stage's files as soon as the next stage is durable | Cuts the worst case from 125 to 98 GB and loses nothing, because a resume needs only the newest stage | Adopt |
| Limit which stages are kept | Dropping the scan checkpoint removes its 37 GB from the phase that already peaks, for about one minute of average savings | Adopt |
| Refuse to start, or ask the operator to opt in, when space is short | Protects the build but blocks or questions a build that would succeed without the checkpoint | Reject |
| Check free space when the checkpoint is due, and skip it if space is short | The build continues exactly as today. Nobody has to decide anything | Adopt |

**Recommendation.** Keep two stages, release each one promptly, and check free
space before keeping the address runs:

- When `outpoints_resolved` is due, the projector knows the exact size of the
  address runs. It writes the checkpoint if the volume has at least twice that
  size free. That leaves room for a merged copy and the output files.
- Otherwise it skips the checkpoint, logs it, and deletes files as it uses them.
  The build has today's peak and today's restart cost until `rows_prepared`.
- No setting controls this, and no build is refused because of it.

With a Mainnet canonical store on the same volume, the check should pass on
volumes of roughly 135 to 160 GB. On the 120 GB that
[Mainnet disk](../runbooks/deploying.md#mainnet-disk) recommends, the build
normally skips the first checkpoint and still succeeds. The documented minimum
therefore does not change. The larger size is worth documenting as the size that
makes wallet builds resumable midway.

Other processes can still fill the volume after the check. The build then stops
with `storage_full` and keeps its progress. Freeing space continues it. If that
is not possible, a wallet reset starts a build that skips the checkpoint.

The factor of two and the upper bounds must be measured before wallet
checkpoints become the default.

## Delivery order

1. The four [prerequisites](#prerequisites) and the new layout, with no
   checkpoints.
2. Canonical checkpoints and resume (#1387), the commands, and the crash tests
   (#1388).
3. Wallet checkpoints, the free-space check, and catch-up, off by default.
4. Wallet checkpoints on by default, once the canonical crash tests and the
   wallet resume tests pass, and the measured peak confirms the free-space rule.

Until step 4, an interrupted wallet build restarts alone, as today.

## Alternatives rejected

- **Resume from the highest stored block.** Segments, index rows, tree
  frontiers, and wallet rows advance separately, so no single height describes
  them.
- **Keep only the segments and derive the index rows again.** It needs no
  retained SST files or sort runs. But tree-state rows come from hashing the
  note commitment trees, which takes most of the loader's time in a dense
  build. A resume would repeat the most expensive work.
- **Commit each block transactionally during construction.** It gives a simple
  resume point but gives up the bulk load that makes construction fast.
- **Store the checkpoint in the unpublished database.** The files it would
  describe live outside RocksDB, and column families are loaded one by one, so
  the database cannot commit them together.
- **One record for both components.** It needs two writers for one file, and a
  wallet failure could then block a canonical resume.
- **Rebuild a wallet that has fallen far behind.** See
  [the comparison](#options-compared).
- **Publish the wallet at `S` and let normal following catch up.** Following
  needs a retained event that names the wallet's position. No event names `S`,
  and the events after it may have expired.
- **Discard automatically on a mismatch.** A wrong network or a changed setting
  would delete hours of work that restoring the setting recovers.

## Out of scope

Materialized views, PostgreSQL construction, and per-block construction commits
are not covered. PostgreSQL defers its WAL flush to the end of the baseline
load, so it needs its own design.

## Decisions for the owner

### Accepted so far

The owner has accepted these. They take effect with the comment on #1386.

1. **Resume first builds, canonical first.** This reverses ADR-0009 decision 2.
2. **Accept the wallet record now.** Wallet checkpoints stay off by default
   until [their conditions](#delivery-order) are met.
3. **Use stage boundaries only for the wallet.**
4. **Stop on damaged or unreconcilable wallet progress.**
5. **Stop when the schema changes.** The message offers the reset first and the
   earlier release second.
6. **Use 120 seconds, 256 MiB, and 3% as provisional fixed constants,** with a
   test-only override and measurements on hosts with 2 and 4 cores.
7. **Add `zinder construction status` and `reset`,** with `--yes` required to
   delete.
8. **Stop on a filesystem without hard links,** with `hard_link_unsupported`.
   Copying would double disk use without warning.

### To accept

1. **Wallet catch-up replays forward at any lag.** The only threshold is an
   advisory log event at 15,000 blocks. See
   [Catching up a resumed wallet](#catching-up-a-resumed-wallet).
2. **Wallet disk: two stages, released promptly, with a free-space check that
   skips the first one.** This raises the peak from about 61 GB to at most about
   88 GB above canonical, and only when the space is there. The alternative is
   `rows_prepared` only, which adds no disk but saves 1.4 minutes per stop
   instead of 3 to 4. See [Wallet disk](#wallet-disk).

## On approval

The design is approved when the owner has accepted it as recorded on #1386. The
comment there lists the decisions above and the commit of this page. The change
that implements each part then moves its content to the owning page:

- ADR-0009: decision 2, its evidence, the consequence about stopping a first
  sync, the rejected alternative on resuming, and the revision history.
- [Chain ingestion](chain-ingestion.md#restart-during-construction) and
  [Storage backend](storage-backend.md): the resume behavior, the record
  layout, and the durability order.
- [Initial sync](../runbooks/initial-sync.md#restarts-during-the-first-sync):
  the restart table, refusals, and reset steps.
- [Service operations](service-operations.md), [Features](../features.md), and
  the [log event reference](../reference/metrics.md).
