# ADR-0001: Store chain data in RocksDB

Status: Accepted

## Context

`zinder-ingest` keeps the durable copy of the chain that every other Zinder runtime reads: block headers, compact blocks, transaction locations, tree-state checkpoints, chain epochs, and retained chain events. The storage engine has to fit that workload:

- Writes are append-heavy and ordered by height, both during a first sync and while following the tip.
- Wallet sync reads long ranges of consecutive heights.
- A reorg replaces a short suffix of recent blocks.
- One block commit changes several logical tables at once. The commit must land atomically and survive a crash.
- A Mainnet deployment holds hundreds of gigabytes, so backup, checkpoint, compaction, and recovery tooling matter in production.

Each store has exactly one writer process, and readers run in other processes on the same host ([ADR-0003](0003-epoch-bound-reads-and-storage-roles.md)). Zinder therefore does not need several processes to write one database file. It does need an engine with a long production record.

The candidates were RocksDB through `rust-rocksdb`, `fjall`, `redb`, and LMDB through `heed`.

## Decision

1. Zinder stores its canonical chain data in RocksDB through `rust-rocksdb`. The wallet store and the materialized-view container use the same engine. Each of the three stores has its own 1.x header under [ADR-0004](0004-storage-and-deployment-topologies.md) decision 9. A change to one store's schema does not change the others' versions.
2. Column families and external settled segment files separate artifact sets by access pattern. One RocksDB write batch commits everything a new chain epoch changes (together with pre-staged, fsynced aligned settled segments when crossing a settled stride boundary), so a crash leaves either the previous epoch or the new one. The canonical schema binds the initial activation schedule in the same batch as READY. Fixed control fields carry the admitted schedule revision and digest and the effective reorg window, so admission can validate all three together. The live commit stays block-local. The outputs each block spends are resolved once, after the block commits, and recorded in their own batch, which the store accepts only when it extends the recorded heights with the blocks it holds. A reorg replacement deletes the rows of the heights it replaces, so readers find a row for a block or none, never a row for another block.
3. RocksDB stays inside the storage crates. Runtimes and public APIs see chain epochs, typed artifacts, and typed errors, never RocksDB handles, options, or errors.
4. Store checkpoints use RocksDB's own checkpoint primitive alongside pinned external settled segment files (`segments-manifest.json` and `segments/`). A wallet-serving backup binds a canonical and a wallet checkpoint together ([ADR-0004](0004-storage-and-deployment-topologies.md)). [Private backups](../runbooks/private-backups.md) describes capture and restore of the pair.

5. The canonical schema keeps the 32-byte serialized transaction digest in the 72-byte `transaction_location` index so readers can verify node-forwarded or segment-sliced transaction bytes with a point lookup. RocksDB uses LZ4 on hot families, LZ4 on upper levels with Zstandard level 3 on the bottommost level and bulk SSTs for cold checkpoint, displaced-fact, live raw-block, and spent-output families, and uncompressed hash indexes with partitioned hybrid Ribbon filters.

[Storage backend](../architecture/storage-backend.md) describes the stores, their column families, and their layout.

## Evidence

- 2026-12-13. Decisions 2 and 5 add the `block_spent_outputs` and `block_spent_output_scripts` families in Canonical Schema v5, which record the outputs each block spends after the block commits.

- Decision 1 is a judgment. Separate versions let a projection change without rewriting canonical history. A projection change that also requires different canonical facts reopens that boundary.

## Consequences

- Building Zinder needs a C++ toolchain. Cold builds take longer, and binaries are larger than with a pure-Rust engine.
- CI caches the native build. Each new release target needs its own native build validation.
- RocksDB tuning is part of Zinder's operational surface. Zinder keeps it small by exposing a curated resource budget instead of raw options ([ADR-0005](0005-bounded-process-memory.md)).
- Every new store API must be domain-shaped, so that RocksDB concepts do not leak into callers.

## Alternatives rejected

- **`fjall`.** It is the strongest pure-Rust challenger and separates large values well. Its file-format track record, backup story, and production evidence are weaker than RocksDB's. Zinder reconsiders it only if all of these hold: it passes the same real-fixture replay and crash-recovery tests, stays within twice RocksDB's disk footprint, matches RocksDB on bulk catch-up and reorg replacement, and the RocksDB native build blocks normal contributor or CI work.
- **`redb`.** It has a clean API and ACID transactions. Its evidence for append-heavy writes, reorg replacement, and disk efficiency is weaker than RocksDB's and `fjall`'s. It remains a candidate for small coordination state, not for chain data.
- **LMDB through `heed`.** It excels at memory-mapped, read-heavy access from several processes. Zinder does not need several processes to open one database as primary, and LMDB fits append-heavy, frequently replaced data less well.

## Revision history

- 2026-12-12. Decision 1 separates RocksDB store versions under the 1.x upgrade policy.

- 2026-11-27. Updated decisions 2, 4, and 5 for Canonical Schema v2 (12 active data column families plus external `ZSHRNG02`/`ZSTSUP01`/`ZSBLKB01` settled segments and `live_tail_block`/`live_tail_raw_block` unsealed tail).

- 2026-11-24. Added canonical transaction digests and per-family SST compression to decision 5.

- 2026-11-24. Decision 2 binds the initial activation schedule to READY in canonical schema v1.

- 2026-11-20. Updated the checkpoint decision to reference private recovery of the canonical and wallet pair.
