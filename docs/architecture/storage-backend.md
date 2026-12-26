# Storage backend

This page explains Zinder's three RocksDB stores and the PostgreSQL engine:
what each holds, who writes it, how readers get a consistent view, and how
memory stays bounded. It is for
contributors and for operators who size or recover a deployment.

Each store has one writer process, which opens it as the RocksDB primary.
Every other process opens it read-only as a RocksDB secondary on the same
filesystem. A canonical store at an older schema upgrades in place when the
binary has the [schema steps](#running-a-schema-step) for it. Any other store
whose identity or layout does not match the binary is refused, and you
rebuild it.
[ADR-0004](../adrs/0004-storage-and-deployment-topologies.md) records the
two topologies: `rocksdb` on one host, and `postgres`, which keeps the
canonical catalog (`settled_segment_catalog`), live tail, and active mempool
(`mempool_tx`) in PostgreSQL and settled segments in a
content-addressed `SegmentBlobStore`. [PostgreSQL engine](#postgresql-engine)
describes how the `postgres` writer and readers use them.
[ADR-0003](../adrs/0003-epoch-bound-reads-and-storage-roles.md) records the
epoch-bound read and secondary model.

## Stores at a glance

| Store | Writer | Location | Holds | Rebuildable from |
| --- | --- | --- | --- | --- |
| Canonical | `zinder-ingest` | `storage.path` | Chain truth and chain event history | The node |
| Wallet | `zinder-wallet-projector` | `wallet.path` | Transparent address indexes | The canonical store |
| Materialized views | `zinder-explorer-views` | `materialized-views` under `storage.path` | Explorer aggregates | The canonical store |

The canonical and wallet paths must be separate directories. When running through the unified `zinder` CLI (`zinder serve` or `zinder index`), setting `storage.data_dir` (`ZINDER_STORAGE__DATA_DIR`, defaulting to `/var/lib/zinder`) automatically derives isolated subdirectories (`canonical`, `canonical-secondary/<role>`, `wallet`, `wallet-secondary/<role>`, `checkpoints`, and `materialized-views` under `canonical`). When configuring standalone binaries explicitly, each reader (including `zinder-wallet-projector` and `zinder-explorer-views`) needs its own `storage.secondary_path` metadata directory and shares `storage.path`, with `wallet.secondary_path` added for wallet-serving readers. The [configuration reference](../reference/configuration.md) lists every key.

New RocksDB SSTs use block-based table format 7, the bundled engine's current
default. The explicit setting keeps SST output at format 7 if a future engine
changes its default.

## Canonical store

`RocksDbCanonicalStore` is the writer's handle, and
`RocksDbCanonicalSecondary` is a reader's handle. The store's identity is
`canonical`. Its [header file](#rocksdb-header-file) holds its schema, and
`CANONICAL_STORE_SCHEMA_VERSION = 1` versions the control record and the
encodings of existing rows, which a [schema step](#running-a-schema-step)
never changes. Callers use domain operations; column family names and
keys stay internal to `zinder-store`, while the pure sans-I/O segment codecs
(`ZSHRNG01`, `ZSTSUP01`, `ZSBLKB01`), byte-interval planners, SHA-256
authenticators, and portable `SegmentCatalog` live in `zinder-segments`.

The store separates compact hot indexes and unsealed recent blocks (in RocksDB)
from immutable settled block payloads stored in external aligned segment files
under `<store_root>/segments/`:

| Column family | Contents |
| --- | --- |
| `default` | Store control (`store_control`: identity, schema `v1`, network, activation binding, retention, reorg window, manifest binding, READY evidence, cursor auth key) |
| `block_header` | Fixed `184`-byte header (including `32`-byte `commitment_bytes`) keyed by height BE |
| `light_client_proof` | One row per height when enabled. Stores the history leaf, internal nodes completed at that height, authorization root from NU5, and the solution if full blocks are absent. Before Heartwood only header material is needed. |
| `block_hash_index` | `4`-byte height BE keyed by `32`-byte block hash |
| `transaction_location` | `72`-byte location and serialized-transaction SHA-256 digest keyed by `32`-byte txid |
| `live_tail_block` | Versioned `ZSLVTL01` (`V1`) record for unsealed heights `> sealed_tip`: pre-encoded `DEFAULT_RANGE` shielded wire payload, `PoolPresenceMask`, optional Tag-1/Tag-2 supplement, and optional `CanonicalBlockFacts` |
| `live_tail_raw_block` | Split versioned `ZSLVRB01` (`V1`) full block bytes and per-tx slice descriptors/SHA-256 digests for unsealed heights `> sealed_tip` when `storage.raw_blob_policy = "all"` (`0` rows when `none`) |
| `settled_segment_index` | `SettledSegmentIndexEntry` (`V1`) keyed by segment start height BE, pinning core `ZSHRNG01` and optional `ZSTSUP01` digests (`sha256`, `index_sha256`, optional `fs_verity_sha256`) and cumulative `end_sequence_checkpoint` |
| `settled_raw_block_segment_index` | Decoupled `RawBlockSegmentIdentity` (`V1`) keyed by raw-block segment start height BE, pinning `ZSBLKB01` digests (`sha256`, `index_sha256`, optional `fs_verity_sha256`) when `storage.raw_blob_policy = "all"` (`0` rows when `none`) |
| `tree_state_checkpoint` | Commitment tree frontier checkpoints (`V1`) stored at least every `100` blocks (`TREE_STATE_CHECKPOINT_STRIDE`) |
| `subtree_root` | Completed shielded subtree roots per pool (`Sapling`, `Orchard`, `Ironwood`) |
| `chain_epoch` | Retained chain epochs |
| `chain_event` | Authenticated append and reorg history |
| `mempool_event` | Retained mempool history. Decoded entries group compact and post-quantum facts in one payload. [Opaque entries](wallet-data-plane.md#opaque-mempool-entries) omit this payload. |
| `displaced_block_facts` | Full `CanonicalBlockFacts` archived for blocks replaced by a reorg |
| `block_spent_outputs` | The output each input of a block spends, without scripts, one row per block keyed by height BE (see [Spent outputs](#spent-outputs)) |
| `block_spent_output_scripts` | The scripts of those outputs, in chunks keyed by height BE and chunk index BE |

With `storage.light_client_proofs = false` the
family or table stays empty. An enabled store binds proof retention to the
canonical build. It checks each history commitment before publishing the
block. A reorg replaces proof rows above the fork together with the blocks.
The writer caches the peaks for the current tip. After a restart or reorg,
it restores one peak per set bit in the surviving upgrade's leaf count.
PostgreSQL checks the writer fence and the surviving block hash in the
transaction that reads the peaks.

Both engines check the schema version before they require the proof family
or table. The RocksDB control record and construction manifest record the
proof setting. An enabled build must have one row per retained height from
genesis, with the same first and last heights as the header family.
PostgreSQL enforces the genesis requirement in store metadata. An edge
snapshot must match the new store's proof setting.

Both readers check the named anchor before fetching proof material. A
request can still use a retained view of an earlier branch. They deduplicate
the heights needed across all paths and share the [history read limits](wallet-data-plane.md#verify-a-historical-tree-state).

RocksDB uses a two-level index for `light_client_proof`. It can read a
small index partition instead of the entire index of each file a path
touches. The family has a row at every retained height, so it needs no
membership filter.

Most historical leaves see little reuse. A row completing a subtree of
at least 2,048 blocks can serve many paths. RocksDB reads those rows in
one sorted batch that can populate the existing block cache. It reads
the remaining rows in a second batch that can reuse cached blocks but
adds none. When free space is at or below 16 MiB or one eighth of the
cache, whichever is larger, one batch reads all rows without adding any.
This check counts evictable blocks as occupied space. On a busy reader
the cache can remain full indefinitely. Such readers, and all readers
with at most 16 MiB of cache, rely on the smaller index reads alone.
There is no reserved proof cache. Concurrent reads can still evict
wallet data.

PostgreSQL pipelines the branch check, headers, proof rows, and raw
block locations in one repeatable-read transaction. On Mainnet and
Testnet both writers require 1,344-byte Equihash solutions in lean proof
rows. PostgreSQL returns them only for rows that supply a committing
header. The reader checks the length of
every shorter row against the encoded solution length. Regtest returns
complete rows because its header producers use two solution sizes.

With full blocks enabled, both readers reconstruct the consensus header
from the raw block. A settled read starts with at most 1,491 bytes of an
uncompressed frame or 131,104 bytes of a zstd frame, including the frame
length. If a valid compressed prefix cannot yield the header, the reader
checks the complete frame. A matching block hash authenticates the header
alone. PostgreSQL separately caches up to 16 checked settled headers by
segment and block identity, so repeated proofs can reuse activation headers
without fetching the same object ranges. A later body read still requires
full verification. Up to four header decoders run at once per reader cache.
A cancelled request retains its decoder slot until the worker finishes.

`ZSLVTL01` records in the header whether the supplement has a fee wider
than the lightwalletd `u32` field (`1 << 3`) and whether Tag 1 carries
post-quantum transparent inputs or outputs (`1 << 2`). A shielded read
verifies the whole row digest and skips parsing the supplement and facts when
the flag permits.

A `ZSLVTL01` supplement holds the facts `ZSTSUP01` Tag `2` holds in its own
fixed-field encoding. A version 7 transaction's public facts carry its explicit
fee. After its explicit transparent facts comes a presence byte, followed, when
the transaction has a post-quantum input or a lockbox deposit, by the lists of
them. Earlier transactions have no presence byte, and the codec refuses these
facts on them and refuses a present but empty list pair.

At `READY` publication, fresh construction stages SSTs for the eight bulk
families (`block_hash_index`, `block_header`, `light_client_proof`, `live_tail_block`,
`live_tail_raw_block`, `settled_segment_index`, `transaction_location`,
`tree_state_checkpoint`), verifies `canonical-construction-manifest.v1.json`
(`CANONICAL_CONSTRUCTION_MANIFEST_FORMAT_VERSION = 1`), and verifies zero
initial rows across the six post-publication families (`chain_epoch`,
`chain_event`, `mempool_event`, `displaced_block_facts`,
`block_spent_outputs`, `block_spent_output_scripts`).

The store retains the `72`-byte value for each `32`-byte transaction
ID in `transaction_location`: `4`-byte big-endian block height, `32`-byte block
hash, `4`-byte big-endian transaction index, and the `32`-byte SHA-256 digest of
the exact serialized transaction bytes. A location lookup returns this digest
even when `storage.raw_blob_policy = "none"`.

Replay format 1 carries each block's `CanonicalBlockFacts`, including
schedule-independent [canonical fee facts](#canonical-fee-facts) and the
disjoint serialized sizes of legacy and post-quantum transparent inputs and
transparent outputs used to [count logical actions](explorer-plane.md#fees). It
carries a version 7 transaction's explicit fee, optional ZIP 233 NSM removal
amount, post-quantum inputs and outputs, and lockbox deposits. The encoder and
decoder reject payloads that put version 7 facts (including non-zero PQ input
bytes) on other transaction versions. Each transparent size is zero when the
corresponding count is zero. Otherwise, pre-v7 legacy inputs require at least 41
bytes per counted input, version 7 legacy or PQ inputs require at least 43 bytes
per counted input, and outputs require at least 9 bytes per counted output, with
mixed legacy and PQ input bytes fitting within `transparent_input_count`. Replay
readers require format 1.

Facts digest version 1 hashes the fee facts and disjoint transparent sizes. It
encodes each version 7 field, including any ZIP 233 NSM removal amount, under
its own tag when present. For each output it hashes the value, index, and lock.
A script lock contributes the script bytes directly. Readers reject other
digest versions.

### Spent outputs

A block's facts name each spent output only by its outpoint. The
`block_spent_outputs` family records, for each block, the output every input
spends: its value, its script length or post-quantum lock, and the height of
the block that created it. The `block_spent_output_scripts` family holds the
scripts. A reader gets a block's input values, scripts, lock hashes, and fees
without reading the creating blocks, and a reader of values reads no script.

The live commit stays block-local and writes no row. Ingest
[records the rows afterwards](chain-ingestion.md#spent-output-recording), and
the store accepts a run of rows only when it starts right above the highest
recorded height, or at the first retained block when none is recorded, and
each row names the block the store holds at its height. A reorg replacement
deletes the rows of the heights it replaces in the same batch. The recorded
heights are therefore always a gapless prefix of the visible chain, and a row
and its scripts never outlive their block. Settled and live blocks read the
same rows, so both return identical facts.

Each row starts with format byte `1`, the spending block's 32-byte hash, a
big-endian `u32` entry count, and a big-endian `u32` count of script chunks.
Entries follow the block's transactions in order. A coinbase has none. Every
other transaction lists its transparent inputs, then its post-quantum inputs,
each in input order. A resolved entry is tag `0`, the value as a big-endian
`u64`, the creating height as a big-endian `u32`, and the lock. A script lock
is tag `0` and the script's big-endian `u32` length. A post-quantum lock is
tag `1`, its format and scheme bytes, and its 32-byte commitment. A store
whose history starts at a checkpoint cannot resolve an output created below
its first retained block, so it records tag `1` for that entry.

The block's scripts follow in entry order in `block_spent_output_scripts`,
under keys of the height and a big-endian `u32` chunk index. A chunk ends
after the script that brings it to 64 KiB, so the script lengths in the row
locate every script, and a reader with a script budget reads only the chunks
the budget reaches.

`RocksDbCanonicalStore` and `RocksDbCanonicalSecondary` read the record with
`resolved_block_facts_in_range` and `visit_resolved_block_facts_in_range`,
which pair each block's facts with the value, lock hash, and creating height
of every output it spends. They hash each script inside the chunk that holds
it, so a block holds one chunk at a time and never its scripts, and read at
most eight settled blocks ahead of the block they hand over. They check the
row's block hash and entry count against the block, fail with
`SpentOutputBelowRetainedFloor` on an entry below the retained history, and
fail with `SpentOutputsNotRecorded` above the recorded heights. The
`block_spent_outputs_at_heights`, `block_spent_outputs_within_budget`, and
`block_spent_output_values_at_heights` reads check the row's block hash
against the stored header instead, and read a block as `None` when it is
outside the retained visible chain, not recorded yet, or spends an output
below the retained history. The PostgreSQL engine stores the same rows and
chunks and reads them by the same rules
([PostgreSQL spent outputs](#postgresql-spent-outputs)).

RocksDB applies these codecs per data column family:

| Canonical column families | Upper levels | Bottommost level and bulk SSTs | Filter |
| --- | --- | --- | --- |
| `displaced_block_facts`, `live_tail_raw_block`, `block_spent_outputs`, `block_spent_output_scripts` | LZ4 | Zstandard level 3 | None |
| `tree_state_checkpoint` | LZ4 | Zstandard level 3 | Partitioned hybrid Ribbon (`10` bits/key) + two-level index (top-level blocks pinned) |
| `block_hash_index`, `transaction_location` | None | None | Partitioned hybrid Ribbon (`10` bits/key) + two-level index (top-level blocks pinned) |
| `chain_epoch`, `chain_event` | LZ4 | LZ4 | Full-table Bloom (`10` bits/key) |
| `block_header`, `subtree_root`, `live_tail_block`, `settled_segment_index`, `settled_raw_block_segment_index`, `mempool_event` | LZ4 | LZ4 | None |

A control record binds the store to its network, raw-blob retention
(`none` or `all`), reorg window,
network-upgrade activation schedule, `canonical-construction-manifest.v1.json`
digest, and current chain event. Admission checks all of them, as described under
[schema admission](#schema-admission).

### Build lock

Canonical and wallet `RocksDB` lifecycles share one advisory file-lock helper,
`zinder_rocksdb_bulk_load::BuildLock`. For any store path `<parent>/<name>`,
the lock resolves `<parent>` through `canonicalize` (creating missing parent
directories only when absent) and opens `<canonical_parent>/<name>.build-lock`
with a non-blocking `try_lock`. Every equivalent spelling of a store path locks
the same file, and the lock file stays in place so concurrent processes share
one inode. When the owning process drops the lock or exits, the operating
system releases the advisory lock and an unlocked lock file remains reusable.

`CanonicalBuildLock` wraps `BuildLock` for canonical paths. Writers acquire
it before reading store or staging state, deleting unpublished staging or
block-load staging, upgrading the RocksDB schema, constructing a fresh store,
publishing a baseline, or installing a staged store. Contention returns
`CanonicalStoreError::BuildInProgress`, naming the canonical path and resolved
lock file. `run_canonical_writer` and `run_canonical_writer_with_control` hold
the lock for the full writer lifetime, including continuous following.
`RocksDbCanonicalStore::read_ready_summary` stays lock-free because readers
call it while the writer runs.

`WalletBuildLock` wraps `BuildLock` for wallet paths with the same lock-file
path convention and returns `RocksDbWalletError::WalletBuildInProgress` on
contention.

A fresh store is built in an inactive staging path and published once as a
validated baseline. After that, each live block commit or reorg applies atomically:
any newly completed aligned `4,096`-block settled boundary is sealed into external
segment files under `segments/` first (staged in `segments/.staging`, fsynced,
renamed into `segments/{shielded,supplement,raw_block}/`, with parent directories
synced), and one RocksDB `WriteBatch` then inserts `settled_segment_index`,
deletes the newly sealed `live_tail_block` and `live_tail_raw_block` rows, and
advances indexes, chain epoch, chain event, and sequence digest together before
updating `segments-manifest.json` (`CANONICAL_SEGMENTS_MANIFEST_SCHEMA_VERSION = 1`).
Because `live_tail_block` holds only unsealed heights above `sealed_tip` — at most
`4,095` settled-but-unsealed blocks (up to `settled_tip`) plus the live reorg
suffix through the visible tip (at most `reorg_window_blocks + 4,095` physical rows
in total),
bounded compaction keeps unsealed tail storage small while reorg eligibility
remains strictly bounded by `settled_tip` / `reorg_window_blocks`. On primary
reopen, crash recovery cleans stale `segments/.staging` files and any
unreferenced segment files, then resynchronizes `segments-manifest.json` from
`settled_segment_index`. [Chain ingestion](chain-ingestion.md) describes
construction and following.

`settled_segment_index` alone sets `sealed_tip`, so admission checks it
against evidence it does not produce. The writer never deletes index rows and
rewrites the manifest only after they are durable. Primary, secondary, and
read-only probe opens therefore read the manifest before the index, and each
stride it records must still lead the index. An open secondary repeats the
check on each catch-up whose manifest file stamp changed, which happens once
per seal: it reads the manifest before catching up and checks it against the
index whether or not new rows arrived. A refused catch-up installs nothing,
keeps the strides the reader held, and refuses again until the index covers
the manifest. A manifest that is absent, unreadable, or behind the index
proves nothing and is rewritten as before.
Cold admission has no writer, so it also requires every file in
`segments/{shielded,supplement,raw_block}/` named like a segment to belong to an
indexed stride. Any of these refusals returns
`CanonicalStoreError::SealedSegmentNotIndexed` and changes no file, instead of
admitting a shortened `sealed_tip` that would expose unpruned `live_tail_block`
rows at sealed heights. A primary does not apply the file check, because a crash
between promoting files and committing their rows leaves uncovered files that
reopen must remove.

### Compact witness reads

A reader with full blocks and light-client proofs can serve
[authenticated shielded scans](wallet-data-plane.md#authenticate-a-shielded-scan).
There is no additional persisted witness or writer setting. The existing
canonical commit publishes the proof row and raw block together, including
during a suffix replacement.

For each page, RocksDB reads the proof rows in one sorted batch without
filling the block cache. PostgreSQL reads them in height order and checks
the pinned branch in the same repeatable-read transaction. The first
history node at each height supplies the block identity and per-pool
transaction counts. Blocks with no shielded activity require no raw read.

The reader loads consecutive missing blocks in batches of up to eight,
allowing at most 32 MiB of raw block payload per page. Hashing and
decompression run off the asynchronous worker threads. A reader shares
up to 16 MiB of transaction opening bytes across its published views,
evicting the least recently used entries first. The cache starts empty.
Each lookup takes the height and hash from a freshly pinned history leaf.
A hit can skip reading the raw block. It cannot replace pin validation,
provide the pool roots, or answer for a different block at that height.

### External settled segments and cache

Pure sans-I/O segment codecs, deterministic pre-compression stride splitters
(`zinder_segments::splitter`), `ByteRange` interval planners, page-level
SHA-256 authenticators, and the portable `SegmentCatalog` reside in
`zinder-segments` (with `zstd` gated behind a host feature so `ZSHRNG01`,
`ZSBLKB01`, `SegmentCatalog`, `splitter`, and `ZSTSUP01` index planning compile on
`wasm32-unknown-unknown` without C dependencies or `fs-verity`). `zinder-store`
owns the RocksDB `settled_segment_index` and `settled_raw_block_segment_index`
column families, file descriptor management, `pread` I/O, Linux `fs-verity`,
and `SettledSegmentReaderCache`.

Settled blocks (`height <= sealed_tip` snapped to the absolute
`aligned_segment_end_height` grid with `DEFAULT_SETTLED_SEGMENT_BLOCKS = 4,096`)
reside outside RocksDB as immutable, `fs-verity`-compatible files under
`<store_root>/segments/` (and as content-addressed `SegmentBlobStore` blobs
pinned by `settled_segment_catalog` and `settled_raw_block_segment_catalog` on
PostgreSQL). Both engines drive core `(ZSHRNG01, ZSTSUP01)` rollovers from
`CoreStrideSplitter` and optional `ZSBLKB01` rollovers independently from
`RawStrideSplitter` at `DEFAULT_MAX_SETTLED_SEGMENT_BYTES = 128 MiB` while
readers admit valid v1 segments up to `HARD_MAX_SETTLED_SEGMENT_BYTES = 256 MiB`.
Because `RawStrideSplitter` rolls over independently and neither splitter
depends on local spool budgets or compressed Zstd byte lengths, `ZSHRNG01` and
`ZSTSUP01` blobs are byte-identical across RocksDB and PostgreSQL and across
`raw_blob_policy = "none"` and `"all"`:

- **`ZSHRNG01` (`segments/shielded/<start:010>-<end:010>.zshrng01`, always present):** Pre-encoded gRPC-framed `DEFAULT_RANGE` lightwalletd `CompactBlock` payloads with an `index_sha256`-authenticated per-block index (distinguishing Sapling spends/outputs, Orchard, and Ironwood) and trailer. Supports `O(index)` opening, coalesced `ByteRange` planning, nullifier slab skipping, and on-the-fly pool/nullifier projection without decoding full blocks (`crates/zinder-segments/src/shielded/`).
- **`ZSTSUP01` (`segments/supplement/<start:010>-<end:010>.zstsup01`, supplement module):** 16-block Zstd-compressed chunks of compact transparent/post-quantum supplements (tracking script and PQ transparent presence separately) plus canonical replay metadata and version-7 explicit facts (rejecting v7 facts or PQ outputs on earlier versions). Spliced with `ZSHRNG01`, `splice_compact_block_wire` yields byte-identical transparent-inclusive `CompactBlock` frames (`crates/zinder-segments/src/supplement/`). The splice path decodes only Tag 1 while still checking envelope identity, section framing, tag uniqueness, Tag-2 bounds, and row flags. Decoded chunks stay in a `16 MiB` (`1,024`-entry) LRU keyed by monotonic reader ID and chunk index; under kernel `fs-verity` (`IndexPageIntegrity::ExternallyAuthenticated`), disk chunk and row SHA-256 digests are skipped, while portable mode checks both digests on every disk read and skips row SHA-256 only for already-validated rows served from the in-memory chunk cache.
- **`ZSBLKB01` (`segments/raw_block/<start:010>-<end:010>.zsblkb01`, when `storage.full_blocks = true` / `raw_blob_policy = "all"`):** Single-copy full consensus block vault with authenticated on-demand per-transaction slicing, paired with `live_tail_raw_block` (`crates/zinder-segments/src/raw_block/`).

`SettledSegmentReaderCache` holds a thread-safe bounded-LRU lazy cache (default
`1,024` segments per cache) keyed by `(start_height, SettledSegmentKind)` with miss
singleflight deduplication. Opening `ZSHRNG01` never touches `ZSTSUP01` or
`ZSBLKB01`, and opening `ZSTSUP01` never touches `ZSBLKB01`.

Every `ZSHRNG01` read checks the frame length against the row index. The
first read of a row also checks the `CompactBlock` height, block hash,
previous block hash, time, and pool presence against the index. PostgreSQL
readers and file readers without kernel `fs-verity` check the payload's
SHA-256 digest on every read. With `fs-verity`, a reader checks each row's
digest on first use unless the primary already verified the file in full.

The primary tracks verified files in its reader cache. A secondary loads the
primary's verification record at open and refreshes it on catch-up when the
record changes or the corpus grows. The wallet and light-wallet publishers
also call `RocksDbCanonicalSecondary::refresh_segment_verification` on the
blocking pool during their periodic memory sweep. This picks up a completed
scan even when the chain tip stays still, without advancing the reader's
fence or adding a file lookup to each request.

If a secondary cannot read the primary's database identity or verification
record, it keeps first-read checks and retries on a later refresh. A new
reader can skip these checks only if the pinned entry and the shielded
file's inode, length, and modification time match. A secondary reader opened
before verification keeps its first-read checks for its lifetime, even when
later generations share it.

Supplement readers reuse a Zstd decompressor on each reader thread. They share
an LRU that retains up to 16 MiB and 1,024 entries of decompressed chunk
payloads across the process. Each reader verifies the compressed chunk from its
own source before caching it. Reads continue to authenticate row-index bytes and
verify the requested row payload. Shielded-only unary block reads skip
supplement chunk planning when a block has no transparent or post-quantum
supplement rows. Explicit full-payload verification reads the source directly.

#### Admission and background verification

Opening one segment reader authenticates its index in `O(index)`. Store
admission also checks boundary blocks and links between core strides, checks
contiguous coverage of `settled_raw_block_segment_index` from `first_height` to
the same `sealed_tip` when full blocks are retained, and verifies each
supplement or raw-block file without kernel `fs-verity` via a full payload
scan.

The RocksDB primary stores the SHA-256 of each verified stride's pinned
index entry and each file's inode, length, and modification time in
`segments-verification-record.json` in the store root. Baseline publication
writes this record for the strides it just constructed, so the first reopen
after construction enters the rolling rotation with zero deferred strides
instead of re-streaming the newly built corpus. The record omits the
device ID and inode change time so block-level restores and ownership
changes can reuse it. A changed pin or file stamp invalidates that stride.
A missing, unreadable, foreign, older-format, or inconsistent record
invalidates all entries.

The primary decides when to scan the shielded payloads (`ZSHRNG01`) for
each stride.

- On every reopen it scans the oldest 1/32 of recorded strides, rounded up.
  Other matching strides skip the payload scan and the raw-block cross-check.
  Damage that preserves file stamps can escape detection for up to 32
  successful admissions. Served reads still check the payload digest or
  rely on the kernel to reject pages that differ from the pinned file.
- Only the canonical writer can defer an unrecorded stride's shielded
  payload scan, and only when Linux `fs-verity` authenticates every file in
  the stride. This lets the writer start serving after an upgrade or restore
  without first reading all shielded payloads. If any file lacks kernel
  verification, the writer scans the stride before readiness.
- The ingest probe checks the READY publication and every referenced segment
  on one read-only handle. It applies the rolling checks and scans unrecorded
  strides synchronously. It leaves the verification record and derived
  manifest unchanged, so probing does not advance the rotation.
- Edge snapshot export and bootstrap also scan unrecorded strides
  synchronously. Export signs a fresh checkpoint without the source's record,
  so it scans every stride before signing. Cold checkpoint admission and
  certification ignore the record and always scan all strides.

If admission cannot replace the record, it removes the stale file. Failure
to remove it or sync the directory stops admission, since reusing old scan
ages would defeat the rolling verification bound.

After the writer accepts the store and checks retained history, one
`zinder-vouch` thread scans deferred strides in height order. For each
16 MiB of payloads, it pauses for at least three times the read and
verification time and targets an average of at most 64 MiB/s. It saves new
progress at most once every five seconds and flushes any remaining progress
on exit. Only fully verified strides enter the record. The scan refreshes
resident shielded readers without evicting other readers or changing their
order in the cache.

On shutdown the writer wakes the worker if it is waiting. The worker checks
for shutdown after each shielded frame. An interrupted stride stays out of
the record for a later start to retry. The writer joins the worker before
releasing the RocksDB lock.

Only recorded strides enter the 32-admission rotation. Repeated short runs
can postpone the first full scan indefinitely. If the worker cannot start
or open the segment directories, the writer logs
`settled_segment_payload_verification_not_started` and continues serving.
Unverified strides retain first-read digest checks and remain eligible for a
later scan. The [deferred stride gauge](../reference/metrics.md#settled-segment-readers)
counts them until verification succeeds or the writer closes.

If a stride fails verification, the writer logs
`settled_segment_payload_verification_failed`, leaves the stride out of the
record, and keeps first-read checks in force. It creates an empty
`segments-verification-failed` file in the store root. While the marker
exists, admission scans every unrecorded stride synchronously and refuses
the store if verification still fails. A successful admission clears the
marker. If creation fails, the worker logs
`settled_segment_payload_verification_failure_not_recorded` and retries
after each later stride and at exit. Without a persisted marker, the next
start can defer the stride again.

### Canonical fee facts

`CanonicalTransactionFacts::fee_facts()` exposes the same schedule-independent
facts before and after sealing. The record carries the full paid fee, the
ZIP 233 burn, the transparent value delta, and signed pool changes in zatoshis;
ZIP 317 logical actions are derived on demand from `TransactionComponentCounts`,
transaction version, and node-admitted `NetworkUpgradeActivations` so canonical
facts stay schedule-independent.
Each value has its own presence bit. A known zero burn includes transactions
without a burn bundle. A missing value means unknown. The ordered pool entries
use stable identifiers for transparent (1), Sprout (2), Sapling (3), Orchard
(4), and Ironwood (5). Positive changes increase the pool balance. Script and
post-quantum coins share the transparent pool.

A spend needs previous-output values to establish the transparent change.
The canonical record keeps that change unknown even after settlement. The
[fee view](explorer-plane.md#fees) resolves those values when it needs them
to calculate a paid fee. A version 7 transaction states the fee directly.
The compact wallet field carries only known fees that fit in 32 bits.

The transaction digest and replay payload both use field 8 for the same
encoded record. Each block's digest commits these facts to the canonical
sequence digest. The live tail and settled supplement Tag 2 store the record
after the compact fee and raw burn fields, prefixed by a four-byte big-endian
length. Canonical readers verify the record against the recovered transaction
before returning its facts. A different value or presence bit fails the read.

### Canonical read path

Construction and every transition verify each block's compact block and
supplement against its canonical header before committing. Reads first validate
every requested height against retained history: a height below the first
retained block or above the visible tip fails as an unavailable artifact even
when an unsealed or historical row is present on disk.

Heights are routed in memory via `O(log N)` binary search over the contiguous
`settled_segment_index` vector (for settled heights `<= sealed_tip`) and batched
`MultiGet` point lookups into `live_tail_block` / `live_tail_raw_block` (for
unsealed heights `> sealed_tip`):

- Direct lightwalletd shielded and nullifier streaming
  (`encoded_compact_block_range_up_to`) reads `ZSHRNG01` `Slab 0` through
  `SettledSegmentReaderCache` (using sans-I/O `ByteRange` plans) and
  `live_tail_block`, verifying frame lengths, digests, and `(height, block_hash,
  previous_block_hash)` linkage across segment and tail boundaries. Segment
  readers cache each segment's 128-byte endpoint link hashes, extract interior
  chunk linkage directly from the read slab without extra boundary-link reads,
  and pass contiguous ascending slabs straight into
  `EncodedBlockBatcher::push_preframed_batch` without an extra copy. Each
  secondary lazily caches validated shielded frames above `sealed_tip` for
  its current READY generation. The cache retains up to 24 MiB, counting
  each frame and an upper bound on its height-ordered map's node memory,
  and serves admitted rows without another MultiGet. When it is full, a new
  frame displaces the lowest cached frames at or below `settled_tip` that
  sit below its own height; frames above `settled_tip` are never displaced,
  and a frame that would not fit leaves the cache unchanged. A catch-up
  whose chain events each committed blocks directly above the tip before
  them, reverting none, and whose replay tail followed them incrementally
  keeps the frames that were already at or below the previous
  `settled_tip` and above the new `sealed_tip`. Any other READY change,
  including a replacement (even of a block appended since the previous
  view), the replay tail's periodic full authentication, an unreadable
  event, a failed catch-up, or a reopen, starts with an empty cache. Before
  row sizes are known, encoded range reads request up to 16 rows in their
  first batch.
- Settled `zinder_core::CompactBlock` reads combine `ZSHRNG01` and `ZSTSUP01`.
  When a single-block read finds its shielded reader uncached and claims
  the cache's open of its supplement reader, it opens the supplement reader
  on a scoped thread while the calling thread opens the shielded reader.
  Concurrent reads of the same stride wait on that claimed open, so they
  start at most one thread between them, and every open still passes
  through the cache's singleflight and identity checks. After a cold open,
  a reader asks the kernel to read ahead the index slice, slab, row index,
  and chunk the block needs, so those dependent reads are in flight before
  the read reaches them; a block that needs no supplement chunk reads ahead
  nothing from the supplement. A cold read still waits for one full reader
  open: the header read, then the read and SHA-256 authentication of the
  whole row index, about 320 KiB per file for a 4,096-block segment.
- Settled canonical replay reconstructs `CanonicalBlockFacts` from
  `block_header` and `ZSTSUP01`. Range replay scans consecutive headers
  in batches of up to 256 blocks and checks each header's height, hash,
  parent hash, and timestamp against the authenticated supplement envelope.
- Unsealed compact-block and canonical-facts reads decode `ZSLVTL01` rows
  in `MultiGet` batches:
  - An unbounded range read fetches up to `1,024` unsealed tail heights per batch.
  - Tree-state replay fetches up to `16` heights per batch and checks for
    cancellation after each block. Wallet queries at the same height and chain
    fence share a reconstruction; the last caller to leave cancels the work.
    Each query runtime caches up to `256` settled answers scoped to the epoch,
    sequence digest, and retained history.
  - A byte-bounded artifact read fetches one row to learn its size, then
    adapts subsequent batches from `1` to `16` within the remaining budget.
    For settled segments with a supplement, it charges the native length
    recorded in the index. For shielded-only segments, it measures the
    reconstructed block.

Reads verify block height linkage across every decoded row and fail on missing
rows inside retained history as store damage. Compact-block payload range reads
never construct RocksDB iterators over range data families (preventing L0 SST open
amplification during range sweeps and limiting secondary invalidation on those
reads to `MultiGet` lookups into compacted-away SSTs); checkpoint-at-or-before
lookups on `tree_state_checkpoint` still use a reverse RocksDB `iterator_cf` and
can therefore also trigger secondary invalidation, which reader-pair replacement
handles cleanly as recorded in [ADR-0015](../adrs/0015-wallet-runtime-composition.md).

Three [settled-segment reader metrics](../reference/metrics.md#settled-segment-readers)
show where a settled read spends its time. The reader-open histogram, with the
cache hit and miss counters, gives the cost of a reader cache miss. The
single-block phase histogram splits a settled `GetBlock` into getting its
readers, reading its shielded slab, and splicing its supplement. When a read
opens both readers, the two reader phases can overlap, so the phases can add
up to more than the read took. The
frame-check histogram splits per-block verification into payload hashing and
wire validation, labelled by whether `fs-verity`, in-process page digests, or
PostgreSQL resident pages authenticate the segment.

A transaction byte lookup by ID reads the `72`-byte `transaction_location` row
once through the active handle (seeing one immutable chain view). When
`storage.raw_blob_policy = "all"`, it reads the exact transaction slice from the
indexed `ZSBLKB01` segment (for settled heights) or `live_tail_raw_block`
(`ZSLVRB01`, for unsealed heights) and verifies the slice's `tx_sha256`; when
`none`, callers fetch bytes from the verified primary node and compare against
the indexed `32`-byte SHA-256 digest. A caller-supplied location check compares
first against `transaction_location` and returns no bytes if the row is missing
or differs in height, block hash, index, or digest.

## Wallet store

The wallet store holds transparent address data. Shielded data, such as
compact blocks and tree states, stays in the canonical store. The wallet store
is versioned by `WALLET_ROCKSDB_SCHEMA_VERSION` (`WALLET_PROJECTION_SCHEMA_VERSION = 1`) for its layout and
`WALLET_PROJECTION_VALUE_ENCODING_VERSION` (`1`) for its row values. A store at another schema is upgraded in place when the binary declares a [schema step](#running-a-schema-step) from it, and otherwise fails closed on open and requires a fresh wallet rebuild. Its control
record binds the store to the engine-neutral canonical contract identity
(`REQUIRED_CANONICAL_CONTRACT_IDENTITY = "canonical"`) and replay contract
(`REQUIRED_CANONICAL_REPLAY_FORMAT_VERSION`,
`REQUIRED_CANONICAL_FACTS_DIGEST_VERSION`, and
`REQUIRED_CANONICAL_SEQUENCE_DIGEST_VERSION`), and holds one of two states. `BUILDING` names the canonical target of an
unpublished build. `READY` binds the store to one canonical source identity and
records the chain event it has reached and a digest of its rows.

| Column family | Key | Block size | Upper levels / bottommost & bulk SSTs | Filter |
| --- | --- | --- | --- | --- |
| `transparent_unspent_output` | `txid ‖ output_index_be` (36 bytes) | 8 KiB | LZ4 / Zstandard level 3 | Partitioned hybrid Ribbon (`10` bits/key) + two-level index (top-level blocks pinned) |
| `transparent_spent_output` | `txid ‖ output_index_be` (36 bytes) | 8 KiB | LZ4 / Zstandard level 3 | Partitioned hybrid Ribbon (`10` bits/key) + two-level index (top-level blocks pinned) |
| `transparent_unspent_output_by_address` | `lock_hash ‖ height_be ‖ txid ‖ output_index_be` (72 bytes) | 16 KiB | LZ4 / Zstandard level 3 | Partitioned hybrid Ribbon (`10` bits/key) + two-level index (top-level blocks pinned) |
| `transparent_address_transaction` | `lock_hash ‖ height_be ‖ tx_index_be` (40 bytes) | 16 KiB | LZ4 / Zstandard level 3 | Partitioned hybrid Ribbon (`10` bits/key) + two-level index (top-level blocks pinned) |
| `transparent_address_balance` | `lock_hash` (32 bytes) | 4 KiB | LZ4 / Zstandard level 3 | None |
| `reorg_undo` | `height_be` (4 bytes) | 4 KiB | LZ4 / Zstandard level 3 | None |
| `block_hash_by_height` | `height_be` (4 bytes) | 4 KiB | None / None | None |

Address rows are keyed by the output's `TransparentLockHash`, so a script output and a post-quantum output never share an address key ([Public interfaces](public-interfaces.md) defines the hash). The store keeps canonical block hashes in `block_hash_by_height` (`4`-byte big-endian height to `32`-byte block hash) and compacts spend and undo rows. `transparent_address_transaction` stores only the `32`-byte `txid` (`WalletAddressTransaction`), `transparent_unspent_output` (`StoredWalletUnspentOutput`) stores a `1`-byte lock-kind header, encodes `value_zat`, heights, and `tx_index_in_block` as canonical LEB128 varints, and collapses standard P2PKH (kind `1`) and P2SH (kind `2`) scripts to `20`-byte `hash160` tags; any other script is kind `0`. A post-quantum output is kind `3` and stores its lock as the format byte, the scheme byte, and the `32`-byte commitment. Readers derive the lock hash from the lock. `transparent_spent_output` (`StoredWalletSpentOutput`) stores only spending coordinates (`spent_at` and `input_index`, stripping redundant creator fields), followed by one `0x01` byte when the spending input is post-quantum, in which case `input_index` counts within the transaction's post-quantum inputs. A spend whose input kind does not match the spent output's lock (a script input naming a post-quantum output, or the reverse) fails the transition as a contract violation. Finally, `reorg_undo` (`WalletReorgUndo`) embeds displaced `StoredWalletUnspentOutput` rows inline. Compressible wallet column families use LZ4 in upper levels and Zstandard level 3 (`window_bits = -14`) for bottommost compaction and bulk-loaded SSTs, while `block_hash_by_height` stays uncompressed (`None`). `RocksDbWalletStore` pairs `block_hash_by_height` with a bounded FIFO `BlockHashChunkCache` of `128`-block chunks protected by `parking_lot::RwLock` (budgeted at `clamp(block_cache_capacity / 4, 1 MiB, 128 MiB)`): warm page reads resolve cached block hashes under one shared read lock, while misses are sorted and grouped by `128`-block chunk (`resolve_missing_block_hashes`) and populated via forward ordered `iterator_cf` range scans over `block_hash_by_height` (`load_block_hash_chunk`, bounded to each chunk's `[start_height, end_height]` span; missing heights fail closed as `AdmissionChanged`). Transitions and secondary catch-up call `invalidate_from` at the previous settled tip height, evicting chunks from that chunk ID upward.

The filters let the projector prove quickly that a new output, spend, or
history row does not exist yet. They use about 10 bits per key, for roughly a
1% false-positive rate. Flushed and level-0 files use Bloom filters, and deeper
files use Ribbon filters, which are about 30% smaller. Point-lookup families
enable `TwoLevelIndexSearch`, partitioned filters, and pinned top-level index
and filter blocks; filters share the store's block cache. Materialized-view
stores and canonical families other than `block_hash_index`,
`transaction_location`, `chain_epoch`, and `chain_event` use no filters.

**Construction.** `WalletBuildLock` (backed by the shared
[`BuildLock`](#build-lock)) acquires an operating-system file lock
beside `wallet.path` and removes any unpublished `BUILDING` staging directory
left by a crashed build. Before it creates anything, it refuses a `wallet.path`
that is a mount point with `WalletPathIsMountPoint`, because the lock and
staging would sit outside the mounted volume and a rename cannot replace a
mount. A mount point is a path on a different device from its parent or, on
Linux, a mount point listed in `/proc/self/mountinfo`, which also finds a
same-filesystem bind mount. On Linux an unreadable mount table refuses the
path with `MountTableUnavailable` rather than passing it. Other Unix systems
compare devices only, and non-Unix systems refuse nothing.
`RocksDbWalletStore::open_resumable` still opens a READY wallet at a mount
point. It refuses an unfinished build there, or a location with no wallet
header such as a fresh volume holding only `lost+found`, and leaves it
unchanged.
Construction pins the canonical `settled_tip`
sequence checkpoint (`1..=settled_tip`), bulk-loads the settled rows into
external SSTs with zero `reorg_undo` rows, reopens the store cold, and reads
every row back to verify the `LtHash16` row digest, per-family row counts, and
that address balances sum to the unspent total. When building from a canonical
secondary, it then refreshes the secondary (`try_catch_up_following`),
verifies that the canonical store still attests the identical settled-prefix
checkpoint (`CanonicalSourceFenceMismatch` refuses any rewritten prefix), and
applies the unsettled live tail (`(settled_tip + 1)..=visible_tip`) with its
self-contained `reorg_undo` rows and the `READY` control record in one
synchronous batch bounded by the transition logical-byte limit.

**Row digest and hashing.** `LtHash16` (1,024 mod-2^16 lanes, BLAKE2b-256 final digest, versioned domain separation) commits every row across the seven wallet families independently of hashing order; the UTXO set commitment uses the same construction with its own domain. Changing `WALLET_PROJECTION_ACCUMULATOR_VERSION` changes the schema version and requires a rebuild ([ADR-0017](../adrs/0017-transparent-wallet-queries.md)). Construction scans settled prefixes with bounded sharded outpoint sorters and hashes rows on at most 64 `wallet_projector.build.accumulator_hashing_workers` threads within a fixed per-worker batch budget ([ADR-0005](../adrs/0005-bounded-process-memory.md)), offloading SST writes and dual SHA-256 evidence hashing onto bounded queues and cold-validating rows in parallel. A thread-start failure fails the build and releases its lease. See `crates/zinder-wallet-projection/src/{digest,lthash16}.rs` and `crates/zinder-wallet-rocksdb/src/{accumulator_hashing,projection_load}.rs` for byte layouts and batch arithmetic. Any worker count publishes the same rows and
evidence.

**Following.** The projector plans each canonical chain event through
`zinder-wallet-projection`'s `plan_wallet_transition` (see
[Wallet projection construction](wallet-data-plane.md#wallet-projection-construction)).
In `zinder-wallet-rocksdb`, a read-only `RocksDbTransitionStoreView` implements
`WalletTransitionRead` (with `read_encoded` returning raw column-family bytes
without decode/re-encode), and the production store assembles one coalesced
`WriteBatch` directly from the planner's `PlannedWalletTransition` across
column families and the `READY` control record, advancing the wallet's source
position atomically. `RocksDB` exposes `WalletTransitionStore` only as a
`cfg(test)` adapter, which syncs every write; the production `WriteBatch`
path does not use `WalletTransitionStore`. A transition that would hold more
than `wallet_projector.follow.max_transition_logical_bytes` is refused before it writes
anything, and the wallet stays unchanged. Production writes the batch without
waiting for its write-ahead log to reach the disk, so wallet readers can see it
at once; the projector syncs the log right after it records the transition, and
every transition syncs an earlier one still pending before it plans, so at most
one published transition is unsynced. A crash of the process keeps that
transition. A crash of the host before the sync can lose it: the wallet then
reopens at its last synced READY control, an earlier consistent state, and
following replays the lost events from the canonical store, whose writes are
synced, as for any wallet that trails the writer.

**Reorgs.** `reorg_undo` rows cover exactly the unsettled blocks. Each row's
starting digest equals the previous row's resulting digest.
`WalletTransitionPlanner` checks the whole chain of undo rows (reading via
`inspect_reorg_undo`, which `RocksDB` fulfills in place via `get_pinned_cf`
without value copies) on its first transition after opening the store, after a
failed write, on every rollback, and on every reconciliation.

## Materialized-view store

`MaterializedViewStore` holds explorer view rows, consumer cursors, coverage,
and schema metadata, separate from the canonical and wallet stores.
The schema in its [header file](#rocksdb-header-file) versions the container,
and each consumer versions its own rows through `MaterializedViewConsumerSchema`.
`zinder-explorer-query` reads it as a secondary. See the
[materialized-view plane](materialized-view-plane.md).

## Primary and secondary roles

A secondary is a read-only view of a primary that the reader process advances
by catching up. A secondary:

- never writes the primary;
- checks the store's identity and schema again after each catch-up, including
  the manifest version and digest in the canonical READY evidence;
- reports a failed catch-up, or lag beyond
  `storage.secondary_replica_lag_threshold_chain_epochs` (default 4), to
  readiness, as listed in the [readiness reference](../reference/readiness.md);
- belongs to one process and is never shared.

### How readers pin a consistent view

`zinder-query` and `zinder-lightwalletd` in wallet mode each keep
canonical and wallet secondaries in pairs. To publish a new pair, the reader
catches both up, then checks that they share the network and reorg window,
that the wallet was built from this canonical store, and that both have reached
the same canonical chain event. Only then do new requests switch to the pair. A
request keeps the pair it started on until it finishes.

A reader tries to publish every `storage.secondary_catchup_interval_ms`.
`zinder-lightwalletd`, in both serving modes, also tries as soon as its
`IngestControl.VisibleChainEvents` subscription receives a newer chain event,
and the interval remains its fallback. The event only starts the catch-up; the
same checks admit the new view
([ADR-0003](../adrs/0003-epoch-bound-reads-and-storage-roles.md) decision 4).
A wallet-serving reader woken by the event usually finds the projector a few
milliseconds behind it. It retries the pair after 2 ms, doubling the delay up
to the catch-up interval and at most 100 ms, until both secondaries reach the
same event or `pair_convergence_attempts` run out.

The reader rotates through four generation slots. The current pair holds one.
The others hold the next candidate, replaced pairs, or pairs still in use by
in-flight requests. A slot is reused only once no pair and no storage read in
flight holds its secondaries, because a read on the blocking pool can outlive
the request that started it. While no slot is free, the reader does not publish, and
its next publication jumps to the writer's latest chain event. How long a
replaced pair stays readable is in
[Wallet data plane](wallet-data-plane.md#how-reads-stay-consistent).

A lightwalletd `GetBlockRange` or `GetBlockRangeNullifiers` stream uses one
published view at a time while it reads its next chunk. The stream ends if a
chunk does not link by block hash to the previous one. In light-wallet mode,
the publisher alternates between two canonical secondaries. See [Block range methods](../reference/lightwalletd-compatibility.md#getblockrange-and-getblockrangenullifiers).

Serving generations in one process share one block cache per store. The
configured `block_cache_bytes` applies across those generations. Each
generation keeps its own table cache and memtables.

On Unix, canonical generations opened with the same secondary resources can
reuse the settled segment readers still in the cache. A read opens a reader
only if the cache lacks one for that stride and module, for example after
sealing, eviction, or the first request for a previously unread stride.
Each cache holds up to 1,024 segments. Older caches stay alive until their
generations close.

Each generation checks that every admitted file is a regular file without
following symlinks and samples the memory budget again. Sharing requires the
same store key, path, directory device and inode, memory budget, and full
identity of every previously measured stride, including evicted and unread
strides. A replacement directory at the same path gets a new cache. Other
platforms cannot verify directory identity and use a separate cache for each
generation. Only a successful admission can update the shared cache.

Each secondary replays the primary's write-ahead log into its own memtables.
It can release those memtables after catch-up sees that the primary has flushed
their contents and any reads holding the old view finish. A secondary cannot
flush them itself. Its memory can therefore exceed `memtable_budget_bytes`.
For each store role, the reader reports the sum of the budgets and the sum of
usage across its open generations.

During active-writer following, a missing live-tail row can trigger one
canonical secondary reopen during catch-up or wallet replay. The fresh
secondary shares the projector's block cache and must validate READY and the
previous fence. The projector checks the writer's fence and network upgrade
schedule before it applies replay. If recovery fails, it stops without
publishing the transition.

A secondary handle can also stop revealing the writer's events while its
catch-ups succeed. When the writer answers that it is ahead and the wallet has
not advanced for one minute, the projector opens the secondary again under the
same READY and fence checks, then converges on the writer as usual. The wait
before the next reopen doubles, up to 16 minutes, until the wallet advances.
The minute starts over when the writer is busy or silent for more than
30 seconds. A [parked transition](../reference/readiness.md#projector) never
causes a reopen.
If the reopen fails, the projector logs `stalled_secondary_reopen_failed` and
keeps following on the current secondary. PostgreSQL following has no secondary:
it reads a new snapshot on every step.

### In-process primary readers

`zinder-store` and `zinder-wallet-rocksdb` also provide opt-in, in-process
primary publication handles (`CanonicalPrimaryShare` and `WalletPrimaryShare`)
so a single-process runtime can serve readers directly from the primary
`RocksDB` handle without opening secondary instances.

Both handles coordinate publication with an even/odd `epoch_gen` seqlock, a
monotonic `reorg_gen` counter that advances only on reorgs or rollbacks, and a
fail-closed `poisoned` flag. Any dropped unfinished write guard leaves
`epoch_gen` odd and sets `poisoned`, so both subsequent writes and reads fail
closed with `ReaderInvalidated`.

Both publications measure epoch retention strictly from `superseded_at` (the
instant an append replaces the epoch), never from initial publication time.
The current epoch never expires. A superseded handle stays valid only while it
remains inside the bounded retained ring (so ring eviction also invalidates
existing handles) and within the retention window.

- **Canonical primary snapshot binding:** Every serving read executed through
  `RocksDbCanonicalPrimarySnapshot` acquires a short-lived
  `BoundedReadSnapshot` (60 seconds default lifetime) paired with the exact
  published `storage_epoch` matching that snapshot's physical layout.
  `SnapshotBoundCanonicalRead` keeps `logical_epoch` (the handle's captured
  `ready_evidence`, `chain_epoch`, `visible_tip`, `visible_event_sequence`,
  activation schedule, and reorg policy) separate from `storage_epoch` (used
  for settled-vs-live tier routing). Blocks at or below `logical_epoch`'s
  visible tip that are sealed and deleted from the live tail after the handle
  was captured are read seamlessly from `storage_epoch`'s newly sealed
  segments, while every point and range read clamps logical visibility to
  `logical_epoch`. `SegmentStoreContext` binds every `ReadOptions` instance
  (including `settled_prefix_checkpoint`, spent-output rows, script chunks,
  recorded-height iterators, displaced-archive scans, event-lifecycle queries,
  wallet chain-event reads, and resident range reads) to that snapshot and
  checks `check_expired()` at batch and segment boundaries inside long loops
  (including encoded compact ranges, bounded settled compact reads, grouped raw
  transaction reads, replay scans, and tree-state verification).
  `CanonicalPrimaryShare::snapshot_at` and `WalletPrimaryShare::snapshot_at`
  enforce exact `Arc::ptr_eq` identity against their own publication's current
  epoch or retained ring and return `None` for foreign, evicted, displaced, or
  poisoned epochs. `CanonicalPrimaryPublication` retains only epoch metadata in
  a bounded ring (64 entries, 60 seconds default retention) with zero idle
  `RocksDB` snapshots. Primary-backed `densify_tree_state_stride` reads
  checkpoints and headers via the shared snapshot with `set_fill_cache(false)`
  for checkpoint scans and standard serving reads for replay blocks.
  Primary-backed `resolve_spent_output_run` binds replay, row, and script-chunk
  reads to the acquired snapshot using the store's serving read options rather
  than a separate uncached secondary. Primary-backed tree-state verification
  (`verify_tree_state_checkpoints` and `verify_tree_state_checkpoint_at`)
  clamps reads to the logical epoch's visible tip (returning `Absent` above it
  in `verify_tree_state_checkpoint_at`) and uses `set_verify_checksums(true)`
  and `set_fill_cache(false)`: blocks already resident in the shared primary
  block cache are checked semantically, while uncached SST blocks recheck
  checksums from disk.
- **Wallet primary hybrid retained snapshots:** Query shares can only be
  enabled on an admitted `RocksDbWalletStore` (not on
  `RocksDbWalletFollowingStore`). `RocksDbWalletPrimarySnapshot` executes
  current-epoch reads in parallel with per-call `BoundedReadSnapshot` handles
  (60 seconds default lifetime, checked mid-scan with `check_expired()`).
  Odd-generation reads fail closed with `ReaderInvalidated` instead of falling
  back to retained snapshots, and unfinished write guards poison the
  publication and immediately trigger ring invalidation so uncommitted captures
  are dropped. When an ordinary append supersedes an epoch,
  `WalletPrimaryPublication` captures the pre-append `RocksDB` snapshot on a
  dedicated owner thread (`zinder-wallet-snap-owner`) with zero `unsafe` code,
  storing `superseded_at` and `expires_at` on the outer ring slot so
  `MarkSuperseded` always records the deadline even while worker threads hold
  `Arc` clones. Control commands (`Capture`, `MarkSuperseded`, `InvalidateAll`,
  `ActiveCount`, and `Shutdown`) execute immediately on the owner thread
  without stalling behind slow retained reads, while read closures run on a
  bounded queue served by up to four lazily spawned scoped worker threads
  (`zinder-wallet-snap-worker`). Worker panics are caught, logged, and returned
  as `ReaderInvalidated`. Retained reads enforce the stricter of the epoch's
  replacement-based retention deadline and the per-call
  `max_snapshot_lifetime`, including a final expiry check before returning
  results. Retained snapshots are bounded by entry count (16 default) and
  retention TTL (60 seconds default), swept once per second, and dropped from
  the ring immediately when a reorg or rollback advances `reorg_gen`; each
  underlying `RocksDB` snapshot drops physically once both ring eviction or
  expiry and any in-flight worker `Arc` clones complete. Reads against a
  displaced, evicted, poisoned, unmarked, or expired epoch return
  `ReaderInvalidated`. When the last clone of `WalletPrimaryPublication` drops
  (including all shares, snapshots, and the store), the owner thread receives
  `Shutdown` and joins all spawned worker threads cleanly.

## Read interfaces

`zinder-query` and `zinder-lightwalletd` read stored data only through
two asynchronous interfaces in `zinder-query`: `CanonicalReader` for canonical
data and `WalletProjectionReader` for the wallet projection. Each reader holds
one admitted fence and never moves it. Its accessors return what it admitted,
such as the network, the network-upgrade schedule, the event fence, the chain
epoch, or the wallet READY evidence, without reading storage. Every other
method reads storage.

The methods answer the questions the serving runtimes ask, so a request makes
one read where it needs several lookups:

- `mined_transaction` returns a transaction's location, its block's header,
  and its bytes, or proves the transaction absent.
  `mined_transaction_without_body` answers the same without reading the
  bytes, so a status-only lookup never fails on a body read.
- `block_header_by_hash` and `compact_block_by_hash` resolve a block hash
  through `block_hash_index` and read the block (`ZSHRNG01` + `ZSTSUP01` or
  `live_tail_block`) it names. A resolved hash whose compact block the store
  lacks fails `compact_block_by_hash` as that block's unavailable artifact, so
  it never reads as an unknown hash.
- `total_address_balance` sums up to 256 addresses.
- `outpoint_spend_statuses` classifies a batch of outpoints. On checkpointed
  history a missing outpoint fails the request, so there the read ends at the
  first one and reads none after it.

No signature names a storage engine, and an engine builds every value the
interfaces carry from what its writer stored, with constructors such as
`CanonicalEventFence::new`, `CanonicalActivationSchedule::first_revision`, and
`TreeStateReplay::new`. A tree-state rebuild built with `TreeStateReplay::new`
proves nothing about its seed, so a reader rebuilds it from the seed it reads
itself. Only a rebuild that a `RocksDB` lookup issued, on a store showing the
same visible chain, is replayed from the seed it names.

`RocksDbCanonicalReader` and `RocksDbWalletReader` implement the interfaces
over admitted secondaries. They run each read on the blocking pool inside the
caller's tracing span, because a direct-I/O cache miss is a synchronous
`pread`. A caller that already holds a blocking thread drives a read with
`read_on_blocking_thread`, and the reader then reads on that thread. For
shielded compact-block ranges, `try_read_encoded_compact_block_range_without_waiting`
shares the range planner with `encoded_compact_block_range_up_to` and reads
only already-open `ZSHRNG01` readers (via Linux `preadv2` with `RWF_NOWAIT`,
caching `EOPNOTSUPP` and `ENOSYS` per file) and cached `live_tail_block` rows,
never opening files, waiting on in-flight loads, or latching rows invalid on a
miss. It returns `None` whenever `sealed_segments` is absent, transparent or
supplement data is requested, the live tail is not fully cached across the
sealed tip, a segment reader or page is not resident, or portable payload
re-verification would exceed `256 KiB` of planned payload bytes, so the caller
falls back to the blocking read. Opening, catching up, and retiring secondaries
stays engine-specific: the wallet-serving pair publisher and the two-generation
light-wallet canonical refresh own it. A light-wallet range chunk therefore
reads through `CanonicalReader` on a blocking thread that captures the current
generation itself, drives the read there, and releases the generation before
encoding the chunk, so a chunk holds a generation only during its storage read.

A storage read can outlive the request that started it. A tree-state rebuild
therefore runs in a task of its own that holds its rebuild slot until the
rebuild ends, even when its request is cancelled.

A read that returns no value fails with `StorageReadError`. `QueryError`
converts each variant without changing the public outcome. A storage failure
becomes `QueryError::CanonicalStore` or `QueryError::WalletStore`, after the
interface that failed, so the `error_class` of the `zinder_query_request_*`
metrics stays `canonical_store` or `wallet_store`:

| `StorageReadError` | Meaning | Reason on the wire |
| --- | --- | --- |
| `ArtifactUnavailable` | The read named an artifact the reader does not hold, such as a height outside retained history | `ARTIFACT_UNAVAILABLE` |
| `CanonicalHistoryUnavailable` | A lookup missed in a store whose history starts after a checkpoint, so absence is unproven | `CANONICAL_HISTORY_UNAVAILABLE` |
| `ChainEventCursorExpired` | A chain-event cursor points before retained events | `CHAIN_EVENT_CURSOR_EXPIRED` |
| `ChainEventCursorInvalid` | A chain-event cursor is malformed or names another stream family | `CHAIN_EVENT_CURSOR_INVALID` |
| `ChainEventStoreReplaced` | A chain-event cursor carries another store's lineage, or its event committed a different block in this store's history | `STORE_REPLACED` |
| `ReaderInvalidated` | The reader's view of storage was invalidated under it, by a `RocksDB` compaction that deleted a file it read or a PostgreSQL reorg that replaced its pinned tip; a reader admitted afresh can answer | `STORAGE_UNAVAILABLE`, or `CHAIN_EPOCH_PIN_UNAVAILABLE` for a request pinned to an epoch the fresh reader no longer serves |
| `ReadTaskFailed` | The task running the read panicked or was shut down | `BLOCKING_TASK_FAILED` |
| `Unavailable` | Storage failed to answer | `STORAGE_UNAVAILABLE` |

A conformance suite in `services/zinder-query/tests/integration/read_conformance/`
defines how every implementation answers, including bounded pages, range
ends, proven absence, a reader that keeps its fence while the writer appends,
and reorg replacement. Its chain event cases fix how the visible and settled
[chain event streams](chain-events.md) start, page, resume on another reader,
hold or advance settlement across a reorg, hand off from a resume point
exactly once, and refuse pruned cursors and cursors from a replaced store. It is
written only against the interfaces and a harness that stores a chain the
testkit describes. An engine runs it by implementing the harness and
registering the shared canonical, chain event, coverage, and `ChainIndex`
cases with one macro. Both persistent engines also run the segment sealing,
store lineage, spent-output, and `FollowBlocks` cases. Only an engine with a wallet projection registers the wallet cases. The
`ChainIndex` cases serve the engine's canonical reader through the
`ChainIndex` gRPC service, as a deployment without a wallet projection does,
and require the same wire answers from every engine. The `FollowBlocks` cases
follow the chain through reorgs of 1, 2, and 50 blocks, an equal-height fork,
and a shorter winning branch, both live and after a restart from a saved
checkpoint, and require a `Rewind` to the exact common ancestor each time. They
also require a quiet stream to relay the writer's freshness until it expires
and the stream to refuse a checkpoint another store issued.

A reader opened before a reorg never answers from the replacement chain. Each
harness declares which of two outcomes its engine guarantees, and the reorg
cases require that outcome for every read:

| Engine | Reader opened before the reorg | Request pinned to the replaced epoch |
| --- | --- | --- |
| `RocksDB`, and the in-memory reader | Answers from the chain it opened on | Answers from that epoch's chain while the query retains the epoch |
| PostgreSQL | Fails every read with `ReaderInvalidated` | Fails with `FAILED_PRECONDITION` and `CHAIN_EPOCH_PIN_UNAVAILABLE` |

The `RocksDB` harness runs every case in the default test tiers. A canonical
reader that holds its chain in memory runs the shared cases, which shows the
canonical interface can be implemented without `RocksDB`. The PostgreSQL
reader runs its cases in the
[PostgreSQL gate](../runbooks/testing.md#postgresql-gate). The
[nextest selector check](../runbooks/testing.md#default-validation-gate) fails
when an engine lacks a shared case, when the persistent engines register
different cases in a family only they run, or when an engine's CI job does not
select one of its cases.

## Resource bounds

The store budget sets the block cache, write-ahead log (WAL), open files,
write buffers, and background jobs. Primaries and secondaries apply the
configured write-buffer size and count to every column family, including
`default`. Read-only admission probes keep RocksDB's write-buffer defaults for
non-default families. The memtable budget applies to each open instance.
[ADR-0005](../adrs/0005-bounded-process-memory.md#decision) describes primary
flushes and secondary WAL replay.

| Role | Block cache | WAL | Open files | Write buffer | Memtable budget |
| --- | --- | --- | --- | --- | --- |
| Canonical writer (construction) | 512 MiB | 256 MiB | 512 | 16 MiB | 256 MiB |
| Canonical writer (live follow) | 64 MiB | 64 MiB | 512 | 8 MiB | 32 MiB |
| Canonical reader | 1/8 of the container memory limit, from 128 to 512 MiB (128 MiB without a limit) | 32 MiB | 1024 to 2048, scaled with the block cache (2048 without a limit) | 8 MiB | 16 MiB |
| Wallet writer | 256 MiB | 32 MiB | 512 | 16 MiB | 512 MiB |
| Wallet reader | 64 MiB | 16 MiB | 1024 | 4 MiB | 16 MiB |
| Materialized-view writer | 256 MiB | 256 MiB | 512 | 16 MiB | 512 MiB |
| Materialized-view reader | 64 MiB | 16 MiB | 64 | 4 MiB | 16 MiB |
| Read-only admission probe | 4 MiB (or caller's shared cache) | — | 32 (or caller's budget) | — | — |

After fresh construction finishes, `zinder-ingest` reopens the canonical writer
with the live-follow defaults (`64 MiB` block cache, `64 MiB` WAL, `8 MiB`
write buffer, and `32 MiB` memtable budget) while holding the build lock. When
reopening an existing ready store at startup, it uses the live-follow budget
immediately. Explicit `[storage.canonical.rocksdb]` overrides for
`block_cache_bytes`, `max_wal_bytes`, `write_buffer_bytes`, and
`memtable_budget_bytes` take precedence and are never lowered by the
live-follow defaults. Unset fields are capped at `min(base, live_follow_default)`,
so smaller budgets are never raised.

Ingest opens a separate canonical secondary for each active background
pass that densifies checkpoints, verifies tree states, or records spent
outputs. Each uses the writer's budget with its block cache capped at
64 MiB, its write buffer capped at 8 MiB, and its memtable budget capped at
16 MiB. The verifier bypasses that cache for checkpoint and block-header
data. When caught up or waiting for historical work, the passes release their
idle secondary handles and reopen them on demand (spent-output recording also
releases idle PostgreSQL readers and skips reopening an idle RocksDB secondary
while the writer's published event fence is unchanged). Cache capacities
describe limits on cached data. Process memory also includes memtables, table
readers, and each pass's working data.

The wallet writer caps its live WAL at 32 MiB so primary flushes bound WAL
replay memtables across retained serving secondary generations. Secondary and
read-only probe opens shard each store's RocksDB table cache into four shards
(`table_cache_numshardbits = 2` instead of RocksDB's 64-shard default) so hash
skew does not evict live SST handles while total capacity remains free. The
canonical reader keeps 1,024 to 2,048 SST handles open (2,048 without a
container limit; 254 to 510 table readers per shard) and the wallet reader
keeps up to 1,024 open (254 per shard), retaining Mainnet and Testnet SST files
while index and filter blocks remain bounded in each store's shared block
cache.

Read-only admission probes open existing stores through the same bounded open
path with single-threaded table-file opens, index and filter blocks charged to
the probe cache, and direct reads with buffered fallback.

You can override any field in `[storage.canonical.rocksdb]`,
`[storage.materialized_views.rocksdb]`, or `[wallet.rocksdb]`. The
[bulk catch-up tuning runbook](../runbooks/bulk-catchup-resource-tuning.md)
explains when to change them. Store memory metrics carry a `store_role` label;
the [metrics reference](../reference/metrics.md) lists them.

## Schema admission

Every RocksDB open first reads the store's
[header file](#rocksdb-header-file). Every open then validates the store before it returns a handle. Existing canonical and materialized-view stores use a bounded
read-only probe before a primary opens for writes. Their secondaries validate
through the bounded secondary handle. The open fails without changing anything when any of these
differ from what the process expects:

- the store identity or layout version (`CANONICAL_STORE_SCHEMA_VERSION = 1`);
- the canonical replay contract (`REQUIRED_CANONICAL_REPLAY_CONTRACT`:
  `REQUIRED_CANONICAL_CONTRACT_IDENTITY = "canonical"`, replay format `1`,
  facts digest `1`, and sequence digest `1`), which canonical READY evidence
  records on RocksDB, the admitted PostgreSQL schema implies, and
  `CanonicalEventFence::replay_contract()` reports, and which the wallet
  store's control record pins;
- the network;
- the required retained data (`CanonicalStoreRequirements`) and its historical floor for a canonical reader;
- the exact `raw_blob_policy` (`none` or `all`) for a writer or recovery checkpoint (a store with any other policy or schema version fails closed);
- the network-upgrade activations at or below the visible tip;
- the reorg window;
- for the wallet store, the canonical source it was built from.

Schema 1 requires all 15 data column families plus `default` listed
above, `canonical-construction-manifest.v1.json`, and `segments-manifest.json`
together with every `settled_segment_index`-referenced external segment file
(`ZSHRNG01`, plus `ZSTSUP01` and `ZSBLKB01` according to the admitted
modules). The construction manifest must bind the same raw-blob and proof retention and
build plan as the control record and carry evidence for the full family
inventory, including zero-row checks on post-publication families (`chain_epoch`,
`chain_event`, `mempool_event`, `displaced_block_facts`, `block_spent_outputs`,
`block_spent_output_scripts`) and on
`live_tail_raw_block` when `raw_blob_policy = "none"`.

The manifest records a random 16-byte `construction_id` encoded as 32
lowercase hexadecimal characters naming the build, and the construction
`tree_state_checkpoint_policy` as `cadence-and-tip`, `every-block`, or
`commitment-budget` with its resolved budget. Admission requires both fields,
validates `construction_id` strictly, and authenticates the original manifest
bytes (so READY's `construction_manifest_sha256` binds `construction_id`).
Background densification can add checkpoint rows without rewriting the
manifest.

`CanonicalStoredSet` derives retained block data and its history floor from
the build plan. Readers specify minimum data and a starting height with
`CanonicalStoreRequirements` (checked by `CanonicalStoredSet::require`). A richer
store (such as `raw_blob_policy = "all"`) satisfies a `none` requirement when it
covers the requested history. Missing data or an insufficient history floor
returns `CanonicalStoreError::MissingStoredData`.
The native query and compatibility listeners keep their first admitted
stored set across generation changes. Restart the process to
admit a different stored set that meets its requirements.

An admitted stored set also carries authenticated subtree-root coverage from
the construction manifest. A reader can require a complete subtree-root
prefix from index zero in every pool. A retained-range load meets this
requirement when its predecessor has no completed roots. Otherwise, a
complete-prefix load is required. Insufficient coverage returns
`CanonicalStoreError::IncompleteSubtreeRootPrefix`. Light-wallet serving
requires this prefix and block history from height one at admission. Native
wallet query and full-wallet compatibility serve retained-range stores and
report an unavailable historical root on the affected request. Pool activation still
governs final roots, and event retention still governs event streams. Serving capabilities also depend on
the installed handlers and their admitted dependencies.

The canonical writer publishes activation schedule revision 1 with the first
READY control record. Readers validate the schedule digest and revision in
control against the journal, then adopt the admitted schedule. Only the writer
records future revisions. See [ADR-0008](../adrs/0008-consensus-parameters-from-the-node.md).

The recorded reorg window can grow but never shrink; see
[Chain ingestion](chain-ingestion.md#reorgs-and-the-reorg-window).

Each format has its own version constant, and every one starts at 1 in the
1.x baseline: the store schemas, the replay format and facts digest, the live
tail and settled-segment records, the construction and segments manifests,
stream cursors, each view's rows, and the state bundle. Compare a version only
with earlier values of the same constant.

A version says nothing about an earlier store, which can record the same number
over different bytes. What separates the two is the
name of the store's header, as [Header admission](#header-admission)
describes, so no version is read from a store that lacks it.

Both engines enforce ZIP 317 Revision 3 input-size splits and
schedule-independent [canonical fee facts](#canonical-fee-facts) in live and
settled history.

### Header admission

`zinder_store::schema_admission` implements one pure admission decision shared by writers, readers, the schema owner, restore, readiness, health probes, and `zinder migrate` on both engines. An engine reads only the frozen header, any migration journal, and any derived-store rebuild state as a `StoreObservation` (returning transient read/I/O errors directly without turning them into an observation).

- **Frozen header shape:** `identity` (`canonical`, `wallet`, or `materialized-views`), `network`, `schema_version` (`S`), and `compat_floor` (`F`). On RocksDB, `store-header.v1.bin` begins with `ZNDRSH01`; on PostgreSQL, each 1.x store keeps one row in `store_header_v1` (canonical and wallet stores also keep `schema_migrations_v1`). Exported artifacts validate the same v1 manifest and header names before decoding rows.
- **Classification order:** Check identity and network first (including recognizable fields on a `DefectiveHeader`), then journal and rebuild state, then `S` and `F`. Any non-empty location lacking 1.x metadata is `Unrecognized` (`REBUILD_REQUIRED`, left untouched); a missing header beside 1.x metadata is `InvalidHeader` (`missing_header`, `REBUILD_REQUIRED`).
- **Admission rule:** A binary built for schema `B` opens a store with no unfinished step when `F <= B <= S`. Each binary declares a contiguous chain of adjacent `MigrationStep`s ending at `B` with non-decreasing floors. A step defaults to `blocking` (`StepCompatibility::Blocking`); an `online` step must keep the store's floor unchanged and prove every reader admitted at that floor reads safely during and after the step.
- **Unfinished journals:** A recorded journal fences new opens until finished (an unreadable or inconsistent ledger/journal refuses with `MIGRATION_IN_PROGRESS` / `recover_journal`). A journal is resumed only when its source, target, floor, 32-byte checksum, and compatibility class match the binary's first step. A reader already holding an `AdmittedSchema` continues serving via `serving_reader_disposition` only when the journal records `online`, the engine, header, and binary schema match the held admission, and the finished step still admits `B`.
- **Roles and estimates:** `AdmissionDecision` drives both `disposition(AdmissionRole)` and the `zinder migrate status --json` document. Pending forward-migration and initialization work picks its actor (RocksDB: the store's own writer; PostgreSQL: the schema owner via the owner job or `zinder migrate apply`), while PostgreSQL derived replacement requests are recorded by the derived writer. Work that reads inputs returns `CheckInputs` until the acting process observes them; measured space estimates (`AtMost`) sum conservatively (overflow or unmeasured reports `null` in JSON while still checking measured shortfalls), and `downtime_seconds` sums every step's duration except an `online` first step.

The shared `schema_admission` state machine also models staged derived generations, rebuild triggers, source evidence, and writer-to-owner replacement requests (summarized below). Shipped RocksDB and PostgreSQL engines currently run declared forward steps in place without sibling generations or active-generation pointers; when no forward step applies, operators rebuild derived stores on a fresh path or schema. See `crates/zinder-store/src/schema_admission/` (`assess.rs`, `header.rs`, `plan.rs`, `report.rs`, `source.rs`) for exact rule evaluation and unit tests.

#### RocksDB header file

A 1.x RocksDB store keeps its header in `store-header.v1.bin`, a file beside
the database files. Admission decides whether a process may open a store, so
it reads this file and never opens the database to decide.
`RocksDbCanonicalStore`, `RocksDbWalletStore`, and `MaterializedViewStore`
each provide `observe_schema`, which reads at most 370 bytes, takes no
lock, changes nothing, and runs beside a live writer. Damage to the
database, a large write-ahead log, or a writer that is flushing cannot
affect it.

| Part | Bytes |
| --- | --- |
| Header | The encoded `StoreHeader`, `ZNDRSH01` first. |
| Rebuild | One byte: `1` while a wallet's data is still being built or a view store is still being created, otherwise `0`. A canonical store always records `0`. |
| Journal, only while a step is unfinished | The magic `ZNDRMJNL`; the step's source, target, and floor as big-endian u16s; its 32-byte checksum; its class, `0` for `blocking` or `1` for `online`; and a progress tag, `0` for unknown progress or `1` followed by the completed and total units as big-endian u64s. |
| Checksum | SHA-256 of `zinder.store-header.file.v1\0` followed by the parts above. |

Only the store's exclusive writer replaces the file, always whole: it syncs
a temporary file, renames it, then syncs the directory. RocksDB's own lock
does not exist until RocksDB opens the store, so a fresh build must own the
directory another way before its first header: it creates the directory and
fails if one exists, or it holds a lock outside it or on the directory
itself. A reader
sees the old record or the new one, and its parts always belong
together. The writer follows four rules, so a crash never leaves changed
data beside a record that does not mention the change:

1. Record the header before RocksDB creates its first file.
2. Record a step's journal before the step changes anything.
3. Remove the journal, and record the new schema, only after the step's
   writes are durable.
4. Clear the rebuild byte of a wallet or view store only after the built data
   is durable.

An owner checkpoint writes the header into the copy last, so an interrupted
copy has no header and is refused. State bundles, recovery archives, and edge
snapshots are made from owner checkpoints, so each carries the header.

A location without the file is classified by what is there:

- A missing path or an empty directory is empty. So is a directory that
  holds only the regular temporary file of an interrupted first header.
- Anything else is unrecognized, including a 1.x store that lost its header
  file.

Unrecognized stores are refused with `REBUILD_REQUIRED` and
never changed. A symbolic link whose target is missing is a read error, never
an empty location, because the volume may only be unmounted. `CanonicalStoreError::is_transient_read_failure` says
whether a bounded retry can help.

An observation describes the header, not the database beside it. Every
RocksDB open applies it as follows, through
`zinder_store::header_admission`:

1. Read the file and apply the shared decision for the role. Anything but
   open stops here, before RocksDB opens. The canonical store returns
   `CanonicalStoreError::SchemaNotAdmitted`, whose `awaits_schema_admission`
   is true only for a wait. The wallet store returns
   `RocksDbWalletError::StoreNotReady` while its build is unfinished,
   `SchemaStepPending` for a finished wallet that a schema step has to
   upgrade or finish upgrading, and `SchemaAdmission` for a refusal. The view
   store returns `StoreNotReady` and `SchemaAdmission` of
   `MaterializedViewStoreError`.
2. Read the file again: a writer once it holds RocksDB's lock, and a
   secondary after its first catch-up and every later one. A different
   header refuses the open or the catch-up. A journal makes a secondary wait.
   Because a journal is durable before its step changes anything, a secondary
   that can see a step's writes also sees its journal.
3. Run the control, column-family, manifest, and READY checks in
   [Schema admission](#schema-admission).

Step 3 refuses a column family or a `default` key that the binary does not
know, even when a newer header admits the binary. A step that adds either
must therefore raise the floor to its own schema. The wallet store requires
the family set of the schema its header records: the baseline families and
the family of every step up to that schema, and no other.

A fresh canonical build requires an empty location and creates the store
directory itself, so it refuses a path that exists, even an empty directory. It
records the header before RocksDB creates a file, and reads it again when it
reopens the store for publication. If the build stops before READY, the header
admits the store, but the control checks refuse to serve it.

Ingest holds the [canonical build lock](#build-lock) and builds in a staging
directory beside the store. If it stops after the header and before RocksDB
creates a file, the next start acquires the lock first, removes that directory,
and builds again. It installs a published build by renaming the staging
directory to the store path, then syncs the parent directory before it reopens
the store. Syncing a file does not persist the entry that names it, so without
that sync a power loss could undo an install that ingest had already acted on.
A failed sync stops ingest. The next start either installs the staged build
again or finds the installed store, and it syncs the parent directory before it
upgrades, admits, or writes that store, which completes an install whose sync
never succeeded. A canonical or wallet build that creates missing directories
above its store syncs the parent of each one it creates, so a new data directory
survives a power loss along with the store in it.

`RocksDbCanonicalStore::read_ready_summary`, which roles call before they open
a store, applies the same decision to the network the header names. An edge
snapshot without the header file is refused.

A wallet build holds the wallet's build lock. It records the header, with the
rebuild byte set, in an initialization directory before RocksDB creates a
file, renames that directory into place, and syncs the parent directory before
it goes on. After the `READY` control record
is synced, it clears the rebuild byte. The header file alone decides whether
the build finished: `RocksDbWalletSecondary::primary_is_ready` reads only that
file, and the projector discards a wallet whose rebuild byte is set, even when
a crash in between left a durable `READY` record. A discard removes the header
file last, so an interrupted one can be repeated. It never removes a finished
wallet, or a directory without a header. A finished wallet that awaits a
schema step, or that stopped inside one, is a finished wallet:
`RocksDbWalletStore::open_resumable`, which the projector calls at every
start, returns `SchemaStepPending` for it and removes nothing.

The view store's writer creates it in place, under a lock on the store
directory. Its rebuild byte is set only until the empty container exists, so it
never says how far the views are built
([Materialized-view plane](materialized-view-plane.md#schema-versions)).

#### Rebuild triggers and source evidence

`zinder_store::schema_admission::source` models rebuild triggers (`replay_contract_changed`, `source_cursor_expired`, `source_history_replaced`, `fence_diverged`), staged-generation `SourceEvidence` (`history`, fence/replay binding, `replay_stopped` marker for materialized views, `active_cursor`, optional `transition` progress, and `consumer_history` proof for independent-cursor consumers such as `reorg_incidents`), and the ordered `SourceStanding` evaluation (`replay_stopped`, history/binding/cursor errors, `fence_reorganized`, `transition_unfinished`, `behind_active`, `unknown`, `behind_source`, `consumer_history_behind`, `consumer_history_unproven`, `current`). Ordinary reorgs are never triggers while retained transitions connect the active fence to the current branch.

Under this model, a `READY` active derived generation continues serving readers while a trigger retires it; only current, verified evidence allows `promote_derived` (otherwise `check_staged_source`, `catch_up_derived`, or `replace_derived` runs). No shipped engine currently reports triggers or source evidence or runs sibling staged generations. See `crates/zinder-store/src/schema_admission/source.rs` for the full standing precedence table and unit tests.

#### Writer requests to the schema owner

On PostgreSQL, the schema owner never reads the canonical source, so the `schema_admission` model routes source-driven derived replacements through a `ReplacementRequest` (exact target header plus `rebuild_trigger` or `staged_source` reason) recorded atomically by the derived writer on the active-generation pointer (`request_replacement`). The owner stages exactly the recorded target and clears the request in one transaction (`prepare_rebuild`), or clears an invalid/orphaned request (`clear_replacement_request`: `foreign_target`, `trigger_beside_stage`, `schema_differs`, `floor_differs`, `floor_below_active`). No shipped engine currently records replacement requests. See `crates/zinder-store/src/schema_admission/assess.rs` for guard conditions and unit tests.

#### Reason codes and the status document

| Code | Outcome | Cause | Remedy |
| --- | --- | --- | --- |
| `STORE_UNINITIALIZED` | Pending or blocked | The location is empty. The actor initializes it at B's schema and this binary's declared floor. The RocksDB writer of a derived store is blocked when its rebuild requirements are unmet. | None, or the unmet requirement's remedy. |
| `MIGRATION_REQUIRED` | Pending or blocked | B is above S and the plan is complete. | None, or the unmet requirement's remedy. |
| `MIGRATION_REQUIRED` | Refused | B is above a canonical store's S and this binary has no steps from S, or the first would lower F or change it while online. | `obtain_migration_path` |
| `MIGRATION_IN_PROGRESS` | Pending or blocked | A matching journal resumes. | None, or the unmet requirement's remedy. |
| `MIGRATION_IN_PROGRESS` | Blocked | Another release must finish a recorded step that admits B. | `resolve_recorded_step` |
| `MIGRATION_IN_PROGRESS` | Refused | The journal is unreadable, contradicts the header (including an online step that changes F), or skips a schema. | `recover_journal` |
| `MIGRATION_IN_PROGRESS` | Refused | The journal records a step that differs from this binary's, or that it does not know. | `resolve_recorded_step` |
| `REBUILD_REQUIRED` | Pending or blocked | An obsolete derived store that no step of this binary starts at, an unfinished or staged generation at exactly B, a READY RocksDB staged store at exactly B awaiting validation, catch-up, or promotion, a READY active generation that a trigger or a writer's request retires, or a PostgreSQL writer's request for a fresh generation. Readers of a retired active generation keep serving it. | None, or the unmet requirement's remedy. |
| `REBUILD_REQUIRED` | Blocked | An unfinished derived generation, or a staged one awaiting its rebuild or, on RocksDB, its validation, catch-up, or interrupted promotion, whose S is above B, which F admits. Also the replacement of a READY active generation that a trigger retires, or of a staged one that can never become current, whose S is above B. | `run_rebuild_schema`: the writer, or the PostgreSQL owner, built for that S finishes the rebuild, promotion, or replacement. |
| `REBUILD_REQUIRED` | Refused | An unrecognized location, an invalid header, an unreadable readiness record, or a journal, unfinished rebuild, or staged generation where none can exist. | `rebuild_on_fresh_path` |
| `REBUILD_REQUIRED` | Refused | A staged generation this binary depends on is damaged or contradicts the active one. | `retire_staged_generation` |
| `REBUILD_REQUIRED` | Refused | A PostgreSQL replacement request this binary would act on does not fit the pair it is bound to. Readers of a READY active generation that admits them keep serving it. | `clear_replacement_request`: the schema owner clears the request from the active-generation pointer, which changes no generation. |
| `STORE_IDENTITY_MISMATCH` | Refused | Either generation's header, valid or defective, names another lineage. | `check_store_path` |
| `CHAIN_EPOCH_NETWORK_MISMATCH` | Refused | Either generation's header, valid or defective, names another network. | `check_store_path` |
| `STORE_NEWER_THAN_BINARY` | Refused | F, or a recorded step's floor, is above B. A READY active derived generation's F decides whatever is staged. | `use_compatible_binary` |
| `INSUFFICIENT_SPACE` | Actor refuses blocked work | The reservation of the plan's measured steps, or of the measured rebuild, exceeds the actor's free space. | `free_space` |
| `UPGRADE_INPUT_MISSING` | Actor refuses blocked work | A step or rebuild reads an input the actor lacks. | `provide_inputs` |

A refusal is permanent for the running process and stops retrying. An
unknown non-empty location is never treated as a fresh destination.

The status document has the same keys in every outcome, each once:
`engine`, `identity`, `network`, `binary_schema`, `store`, `journal`,
`rebuild`, `rebuild_trigger`, `staged`, `staged_source`, `staged_standing`,
`replacement_request`, `proposed_replacement_request`, `outcome`, `code`, `serving`, `actor`, `command`, `work`, `target`, `plan`,
`rebuild_requirements`, `unmet`, `remedy`, and `refusal`. `store`,
`journal`, and `rebuild` describe the active generation, and
`rebuild_trigger` is its observed trigger. `staged` holds the staged
generation's own `store`, `journal`, and `rebuild`, and is `null` when
there is none. `staged_source` is the staged generation's source evidence
as observed, and `staged_standing` is its standing. Without a staged
generation both are `null`. Inspection reports the standing it can
observe, so a process that cannot read the canonical store reports
`unknown`. `replacement_request` is the PostgreSQL writer's request recorded
against the observed pair, and `null` when there is none. It holds the
`target` header, with `identity`, `network`, `schema`, and `compat_floor`,
and the `reason`, `{"rebuild_trigger": ...}` or `{"staged_source": ...}`.
`proposed_replacement_request` is the request that pending or blocked
`request_replacement` work would record, in the same form. It is `null`
for any other work. The status document never reports a proposed request
as a recorded one. `serving` is the schema and floor of the READY active generation
readers keep serving while a trigger's or request's replacement is
decided, or while a request that does not fit is refused. In that case
`outcome`, `code`, `actor`, and `work` describe the replacement or the
refusal. For `request_replacement` and for `prepare_rebuild` on a recorded
request, `target` is the request's target, also when the work is blocked
for an older binary.
`rebuild_requirements` lists the sources and measured space of derived
work, with `null` space for `catch_up_derived`, and is `null` for an
upgrade, `check_staged_source`,
`promote_derived`, or no work. Each step in `plan`, and a recorded
`journal`, carries its `compatibility`: `blocking` or `online`. `outcome` is `open`, `pending`, `blocked`, or `refused`. For blocked work, `code` stays the store's code, `unmet` lists
each requirement with its code and remedy, and `remedy` and `refusal` give
the acting role's refusal. A key that does not apply is `null`, and an
unmeasured estimate, or a sum of estimates above `u64::MAX`, is `null`.

### Running a schema step

A schema step creates one new column family or table and fills it
from an existing one, a row per source row. It never changes or deletes an
existing row. The canonical store runs steps on both engines, and the
[PostgreSQL wallet schema](#wallet-schema-and-roles) runs them on PostgreSQL. Each step declares its source and target schema, the
compatibility floor the store records when it finishes, and a checksum of its
definition. Both engines record the step first and the new schema last, so a
store that stops partway reports `MIGRATION_IN_PROGRESS` and the next run
resumes after the last row it committed.

**RocksDB.** The canonical store and the wallet store run their steps
through one runner, `zinder_store::family_backfill`. Each store's writer runs
its own store's pending steps when it starts, holding the database's
exclusive lock: ingest runs the canonical store's before it becomes ready,
and the projector runs the wallet store's before it opens the wallet or
waits for the canonical writer. `zinder index` and `zinder serve` start both.
A step proceeds in this order:

1. Write the journal to the [header file](#rocksdb-header-file).
2. Create the column family.
3. Write the new rows in synced batches, and record the progress after each.
4. Check that the new family holds one row for each source row.
5. Replace the header with one that records the new schema and no journal.

A reader process of the earlier release that is already serving keeps
answering from its last view while the step runs. It stops serving when it next
catches up with the upgraded store, and refuses to start on it. Restart readers
on the new release once the writer is ready.

The projector never rebuilds a wallet that has a step to run. It removes only
a wallet whose header records an unfinished build, and a wallet with a
pending step or a recorded journal is a finished wallet. If the projector
stops inside a step, its next start continues after the last batch it
synced. Until the step finishes, the wallet readiness probe of `zinder serve`
reports the wallet as not ready, and a reader of the new release that starts
on its own stays unready and retries the open until the step finishes.

The canonical construction manifest keeps the column families the store was
built with. Admission accepts the family set of any schema in this binary's
chain of steps there, and requires the current set in the database itself.

**PostgreSQL.** The [schema owner](../runbooks/shared-index.md#initialize-postgresql-as-the-schema-owner)
runs `zinder migrate apply` with `storage.postgres.migrate_url` or
`migrate_url_path`. It initializes or upgrades the canonical schema first.
With the `wallet` preset it then does the same for the wallet schema,
printing a separate result for each. The writer and projector wait for the
owner when a schema is uninitialized.

Every upgrade transaction assumes the role
that owns that schema's `store_header_v1`, so the migrate role is a member of
the canonical owner role and, in such a deployment, of the wallet's
`SchemaOwner`. Every transaction also turns `row_security` off for itself. A
row-level security policy that would filter the owner's rows, as under
`FORCE ROW LEVEL SECURITY`, therefore fails the statement and the step,
which never counts or copies a filtered subset. Remove the policy, or stop
forcing it on the owner, and run the command again. The canonical store's
step runs this way:

1. In one transaction, end the canonical and mempool writer leases, lock
   `store_header_v1`, insert the step's `schema_migrations_v1` row, create the
   table, and make its grants equal the source table's: it revokes whatever
   the owner's default privileges granted on the new table, then repeats
   each of the source table's grants, with its grant option. From that
   commit, writers of the earlier release cannot commit, and its readers
   stop serving.
2. Copy the rows in batches. Each batch commits with its progress in the
   ledger.
3. In one transaction, check the row count, finish the ledger row, and record
   the new schema in `store_header_v1`.

A wallet step runs in `wallet.postgres.schema` with the wallet's own header,
ledger, and writer fence, and the same three transactions:

1. In one transaction, end the projector's term in `wallet_writer_fence`,
   lock `store_header_v1`, insert the step's `schema_migrations_v1` row, create the
   table, and make its grants equal the source table's. The owner writes the fence
   row whether or not a projector ever claimed it, so it waits for a first
   claim in progress. Every wallet write locks that row and checks its term
   in the same transaction, so from that commit the running projector cannot
   commit or renew. A projector that then claims the wallet finds the
   unfinished step in the same transaction and gives the claim up.
2. Copy the rows in batches. Each batch commits with its progress in the
   ledger.
3. In one transaction, check the row count, finish the ledger row, record
   the new schema in `wallet_control.schema_version`, and record it in
   `store_header_v1` last.

`wallet_control.schema_version` always equals the header's schema. Every
pinned read and every writer commit requires the schema of its own binary
there, so the control row and the header change in one transaction. Every
wallet step raises the compatibility floor to its target schema, so a binary
opens a wallet only at its own schema: a projector that does not fill the new
table and a reader that expects another layout are both refused with
`STORE_NEWER_THAN_BINARY`. A step also runs on a wallet whose build is
unfinished. The projector of the new release then starts that build again in
the upgraded schema.

Runtimes of the new release that start before or during a step wait and
continue when it finishes. On the wallet schema, the projector reports
`storage_unavailable`, logs `postgres_wallet_schema_waiting` with
`STORE_UNINITIALIZED`, `MIGRATION_REQUIRED`, or `MIGRATION_IN_PROGRESS`, and looks again every
second. The query and lightwalletd readers stay unready and retry the same
way they wait for a wallet that is still building. No runtime exits, and
none asks for a new schema name. `zinder index` and `zinder serve` pass `migrate_url*` to no role, and
`zinder serve --readers-only` rejects it, so configure it only where
`zinder migrate apply` runs. On RocksDB, `apply`
changes nothing and names `zinder index` as the process that upgrades the
store.

[The schema upgrade rehearsal](../runbooks/testing.md#schema-upgrade-rehearsal)
runs a sample canonical step and a sample wallet step on both engines with
the `zinder` binary. On RocksDB the wallet step adds
`rehearsal_block_hash_copy`, a copy of `block_hash_by_height` that the
upgraded projector maintains on every transition and reorg. On PostgreSQL it
adds `rehearsal_settled_block`, a copy of `settled_block_hash`.

### Inspecting with `zinder migrate`

Use `zinder migrate status` for the schema decision and `zinder migrate plan`
for the work it requires. Both commands inspect the chain index first and
then the wallet index when the preset uses one.

```bash
zinder migrate status --json --config zinder.toml
zinder migrate plan --data-dir /var/lib/zinder
```

Set the network and store location as you would for `zinder index`.
Environment variables override `--config`, and `--data-dir` overrides
the configured data directory.

Pass the same `--preset` as the writer. All three commands use
`deployment.preset` if you omit the flag and default to `wallet` if neither
is set. On RocksDB, `wallet` and `explorer` keep a wallet index. On
PostgreSQL, only `wallet` does. Other presets skip the wallet settings and
store entirely, so the PostgreSQL owner needs access only to the canonical
schema in those deployments.

- On RocksDB, `status` and `plan` read `store-header.v1.bin` through `observe_schema` without opening the database or taking locks (`wallet` and `explorer` also inspect the wallet store).
- On PostgreSQL, `status` and `plan` connect only via `storage.postgres.read_url*` (and `wallet.postgres.read_url*` for `wallet`), never `write_url*` or `migrate_url*`. Existing schemas require `USAGE` and `SELECT` on the metadata tables read (with no applicable row-level security); a missing schema reads as empty. Transient read failures retry twice; serialization failures retry once inside `inspect_canonical_store`; `57014` (`query_canceled`) and `40P01` (`deadlock_detected`) fail immediately without retry.
- `apply` runs the schema owner's forward steps (and empty-schema initialization) on PostgreSQL via `migrate_url*` (or `deploy/kubernetes/postgres-migrate-job.yaml`); on RocksDB it changes nothing and names `zinder index` as the upgrade actor.
- `status --json` emits the status document above (adding a `wallet` object when the preset keeps a wallet); text `status` and `plan` render `Scope` ("schema admitted", never runtime readiness), target schema/floor, next actor, steps, downtime/space estimates, unmet requirements, and `Remedy` lines from the same document without printing credentials. Exit 0 prints an assessment; exit 1 reports invalid configuration or unreadable storage.

See `services/zinder/src/migrate.rs` for exact text formatting. For `rebuild_on_fresh_path`, set `storage.path` / `wallet.path` (RocksDB) or `storage.postgres.schema` / `wallet.postgres.schema` (PostgreSQL) to an absent or empty location. For an empty PostgreSQL schema, [run the owner step](../runbooks/shared-index.md#initialize-postgresql-as-the-schema-owner) before starting the writer.

## Checkpoints

A state bundle binds a canonical and a wallet checkpoint at one chain event,
because independently timed copies can describe different chain states.
A private recovery archive binds every payload file to that bundle.
[Private backups](../runbooks/private-backups.md) describes how to verify and restore it.

## PostgreSQL engine

With `storage.engine = "postgres"`, the `zinder-postgres` crate stores
canonical and mempool data in PostgreSQL, and settled segments in the
deployment's `SegmentBlobStore`. One fenced `zinder index` writer commits, and
stateless readers serve from the database and the segment store.
The `wallet` preset also reads a [wallet projection](#postgresql-wallet-projection). Each role checks the
[header and migration history](#postgresql-runtime-admission) before opening the store.
The required `canonical_writer_reorg_halt` table keeps a deep-fork halt
across a writer restart or lease takeover. A missing table refuses the open.
The schema owner grants the writer `SELECT`, `INSERT`, and `UPDATE` on this
table and grants each reader `SELECT`.

When the node rolls back without a replacement branch, the writer records
`AWAITING_REPLACEMENT` and the lower `upstream_committed_height` in
`writer_freshness`. The writer stops if it cannot record the change. Grant
`SELECT` on this table to restricted wallet writers and readers before
upgrading. No schema migration is required.

Readers check the recorded height against `store_metadata.visible_tip_height`
even after a writer restart or lease change. They refuse disconnected blocks
until the node confirms the stored tip or the writer commits a replacement
or append. That commit clears the refusal in the same transaction. The
freshness attestation in `ChainView` still applies only to the current lease.

For a missing or empty schema, `zinder migrate apply` creates the tables,
header, and migration ledger in one transaction. The schema owner then
[grants access](../runbooks/shared-index.md#grant-access-to-the-index).
Runtime roles need no `CREATE` privilege. They never add a header to an
existing store.

If an existing store lacks a header, Zinder returns `REBUILD_REQUIRED`.
Build the canonical store and each dependent projection in fresh PostgreSQL
schemas. Keep the
previous schema, segment blobs, and projections together for rollback.
Schedule downtime to drain traffic, switch the writer and readers together,
and check readiness before restoring traffic. Roll back by switching all
roles to the previous binaries and their matching stores.

[Stateless readers on PostgreSQL](../runbooks/shared-index.md)
describes the deployment.

`zinder-bench` also has a PostgreSQL benchmark arm, which builds canonical
and wallet data on PostgreSQL to compare it with RocksDB on the same captured
corpus. The [storage benchmark environment](../../deploy/storage-benchmark.md)
and `deploy/bench/docker-compose.storage-benchmark.yml` run it.

The displaced-block summary stores coinbase outputs in a single ordered list
of output indices, amounts, and tagged locks. Each lock carries the script
bytes or the post-quantum format, scheme, and commitment.

### PostgreSQL schema admission inspection

`inspect_canonical_store(&PostgresPoolConfig)` and `PostgresProbePool::inspect_canonical_store()` report a canonical schema as a `StoreObservation` for [header admission](#header-admission) without taking the writer lease, running DDL, or reading writer control records.

Inspection runs in one repeatable-read, read-only transaction with transaction-local `search_path = pg_catalog, pg_temp`, `row_security = off`, and `quote_all_identifiers = off` (safe behind transaction-pooling PgBouncer). Because DDL is not MVCC-safe, it takes transaction-scoped `ACCESS SHARE` locks on the metadata tables it reads, verifies OID, `relfilenode`, column `attnum`/type, non-virtual storage, and `pg_locks` bindings before and after each read (inside savepoints), and retries once on `SerializationFailure` (SQLSTATE `40001`, including hot-standby replay cancellations) within its read budget. It does not retry `ReadDeadlineElapsed`, `57014` (`query_canceled`), or `40P01` (`deadlock_detected`).

| Table | Column | Type | Meaning |
| --- | --- | --- | --- |
| `store_header_v1` | `identity`, `network` | `text` | Store lineage (`canonical`, `wallet`, etc.) and Zinder-native chain name. |
| `store_header_v1` | `schema_version`, `compat_floor` | `integer` | Store schema `S` and compatibility floor `F`. |
| `schema_migrations_v1` | `from_schema`, `to_schema`, `compat_floor` | `integer` | Step source schema, target schema, and resulting floor. |
| `schema_migrations_v1` | `step_checksum` | `bytea` | 32-byte checksum of the step definition. |
| `schema_migrations_v1` | `step_compatibility` | `text` | `blocking` or `online`. |
| `schema_migrations_v1` | `completed_units`, `total_units` | `bigint` | Work-unit progress (both `NULL` when untracked, otherwise `0 <= completed <= total` and `total > 0`). |
| `schema_migrations_v1` | `finished_at` | `timestamp with time zone` | `NULL` while the step is unfinished. |

Classification order (mutually exclusive):

1. Missing schema, or existing schema with no objects (requiring `USAGE` when it exists) -> `Empty`.
2. Existing schema with objects but neither `store_header_v1` nor `schema_migrations_v1`, or a `store_header_v1` that lacks the permanent ordinary table shape (`relpersistence = 'p'`, no partitions/inheritance, required stored columns) or holds more than one row, or a `schema_migrations_v1` without `store_header_v1` that lacks the ledger shape -> `Unrecognized`.
3. Valid `store_header_v1` shape with zero rows, or recognizable `schema_migrations_v1` ledger with no `store_header_v1` -> `InvalidHeader` (`missing_header`, `REBUILD_REQUIRED`).
4. Valid single header row failing `StoreHeader::from_postgres_row` -> `DefectiveHeader` (first defect in identity/network/schema/floor order; foreign identity or network checked before journal).
5. Valid header -> for canonical/wallet stores, verify `schema_migrations_v1` (missing relation, invalid table shape, invalid row values, broken contiguous chain, mismatch with `S`/`F`, or multiple unfinished rows -> unreadable journal, `MIGRATION_IN_PROGRESS` / `recover_journal`).

The inspecting role needs `USAGE` on the schema, `SELECT` on `store_header_v1`, and (for canonical/wallet stores) `SELECT` on `schema_migrations_v1` with no applicable row-level security (`42501` is returned as a `PostgresStoreError`, never an observation). See `crates/zinder-postgres/src/schema_inspection.rs` for the full SQL, savepoint, and `InitPlan` proof comments and tests.

#### PostgreSQL runtime admission

The canonical builder, writer, reader, and readiness probe check the store
header against its migration ledger. If the ledger records completed steps,
they must form a consistent history ending at the schema and compatibility
floor in the header. Only the owner can initialize or migrate the schema.

The checks use the pinned `search_path`, `row_security` off, quoted schema,
`ONLY` reads, and relation checks described above. Only `Disposition::Open` continues. A refusal returns
`PostgresStoreError::SchemaAdmissionRefused` with its `RefusalReason`; a
wait, such as an unfinished step, returns
`PostgresStoreError::SchemaAdmissionWait` with its reason code. Either
leaves every catalog fact and row unchanged, the writer fence included.

A writer, or a builder, inspects and assesses as `AdmissionRole::Writer` before
it takes the writer lease or reads any control record. An admitted writer
then claims the fence. The preflight reads its own snapshot, so the owner
can overtake it. The claim's first observation of the fence locks the row
`FOR UPDATE`, so it waits for an owner transaction that holds the row and
observes the term that transaction commits. After the claim, the same
read-committed transaction inspects and assesses again. Relations the claim
already locked pass the inspection's binding proofs. The claim commits only
when that assessment opens the writer on exactly the preflight's admission
and a later statement of the claim finds every required canonical table.
Each statement reads the latest committed state, so an owner transaction
that commits between two of them can mix two states. A mixed or changed
observation, a refusal or wait included, rolls the claim back with a
retryable `SerializationFailure`. The next open assesses the store again and
reports the typed refusal or wait itself. A required table missing in the
claim's transaction refuses the claim with `AdmissionRefused`. A builder
also refuses a store it must not reset there, so the refusal leaves the
lease term as it was. The claim keeps its fence observation to itself until
only the commit remains, and then saves it to the writer instance, because
from that point the commit can apply without its acknowledgement. It also
saves it when the connection is lost anywhere before that, so a retry cannot
displace a replacement that claimed the fence in between. Any other claim that rolls back, or an open its caller
drops before that point, leaves the saved observation as it was, so a retry
with the same configuration observes the fence again.

This binds the admission to the fence only when the owner keeps one rule. A
transaction that records a blocking step or changes the header ends both
writer terms in that transaction, and takes its locks in this order:

1. The fence row. The owner advances `lease_term` and expires the canonical
   lease.
2. The mempool writer row. The owner advances the mempool `writer_term`,
   expires its heartbeat, and withdraws its tip certification.
3. When it records a blocking step, `store_header_v1` `ACCESS EXCLUSIVE`, as
   the reader below requires. Only then does it record the step.

Mempool writes and heartbeats check only the mempool term, so ending the
canonical term alone leaves the active mempool writer writing and certified.
The order matches every writer's: a mempool lease acquisition takes the
fence row before the mempool row, a mempool write or heartbeat takes only
the mempool row, and a claim holds the fence row while its recheck
locks `store_header_v1` `ACCESS SHARE`. An owner that took the header before
the fence row would deadlock with such a claim.

The owner's transaction thereby orders every writer against its blocking
work. Writer work that committed before the owner took a row is visible to
the owner's step. An owner transaction that held the fence row before a
claim is visible to the claim's observation and recheck, and one that takes
it afterwards ends the claimed term. A claim or a mempool lease acquisition
that reaches the fence row while the owner holds it waits for the owner's
commit and then observes the ended term. A mempool write's final fenced
statement, or a heartbeat, that waits for the mempool row then finds a newer
term and fails with `WriterFenceLost`, and the write rolls back. After the
commit, every write, renewal, or heartbeat under an ended term fails with
`WriterFenceLost`, and a mempool lease is acquired again only under a newer
canonical term, which a writer claims only once the store admits
it. Ending the terms alone does not fail a waiting claim; another live
writer holding the fence still does. An `online` step needs no fence: a
writer admitted before it keeps writing, and new opens wait until the step
finishes.

A reader decides admission as the first statements of the repeatable-read
transaction of an open or a refresh. The steps run in this order:

1. The transaction locks `store_header_v1` `ACCESS SHARE` with `LOCK TABLE`,
   which takes no snapshot. The lock is held until the transaction ends.
2. Inspection takes the snapshot and the decision assesses it. Nothing
   reads a canonical relation before this point.
3. The transaction checks that `store_metadata` and the rest of the
   canonical inventory exist, in the same snapshot.
4. Only then does the transaction read control records or payload rows.

A read of a retained `PostgresCanonicalSnapshot` does not repeat the
inspection, which takes some twenty round trips. It checks, in the database
snapshot it reads from, that the header is exactly the one its snapshot was
issued on, that the finished steps agree with the header, that no step
is unfinished, and that both tables are ordinary tables without row-level
security, which could hide a step. The check takes the same `ACCESS SHARE` lock before that database
snapshot. A single-statement read carries the check in its own statement,
and a multi-statement read runs it before any other. When the check does not
hold, or a name no longer resolves, the read returns no rows from that
transaction and runs again behind the four steps' lock and inspection, which
readmit the snapshot or give the typed wait or refusal. Reads during an
`online` step take that path until the step finishes.

A mempool read decodes only rows it reads itself, so it does not depend on
the header its handle was opened on. Its statement or transaction checks,
under the same lock, that the header admits the binary, that no blocking
step is unfinished, and that both tables are ordinary ones. Otherwise it
returns `MempoolUnavailable`.

A schema or header table that does not exist cannot be locked. Inspection
still runs and reports what the snapshot holds. If a header appeared after
the lock was refused, the transaction returns the retryable `StoreNotReady`
instead of admitting a header it does not hold.

An open assesses as `AdmissionRole::Reader`. A refresh, and every read of a
retained snapshot, assesses with `serving_reader_disposition` on the
admission it holds. Refreshes are serialized, and the held admission is
replaced only after the refresh's snapshot passes every check. A retained
snapshot keeps the admission it was issued on. A serving reader keeps
serving through an `online` step on its header and adopts the header of a
finished step that still admits it. A snapshot that admits an older header,
lower in schema or floor than the held one, comes from a replica that has
not replayed the held header or from a replaced store. It returns
`StoreNotReady` and keeps the held admission. While a blocking step is
unfinished, a refresh and every retained snapshot read return
`SchemaAdmissionWait`. This holds for a snapshot issued before the step was
recorded, and after a refresh has already waited.

The lock binds a reader's transaction to the owner only when the owner
keeps the rule above. A transaction that records a blocking step takes
`store_header_v1` `ACCESS EXCLUSIVE` after the fence and mempool writer rows,
in the transaction that ends both writer terms, and before it records the
step. That lock conflicts with every reader's `ACCESS SHARE`, which gives
two guarantees:

- The owner waits for every reader transaction already admitted. Those
  readers finish on the state they admitted before the step commits.
- A reader that asks for the lock while the owner holds it waits until the
  owner commits. Its snapshot is taken after that commit, so it sees the
  step and waits instead of reading the state before it.

The owner may start blocking work only after that transaction commits. An
`online` step needs no header lock, because readers keep serving through
it.

On a hot standby, the primary's `ACCESS EXCLUSIVE` lock is replayed. A
reader that asks for the lock during replay waits until the owner's commit
is replayed, and then sees the step. Replay does not wait indefinitely for
a reader that already holds the lock. After `max_standby_streaming_delay`,
the standby cancels that reader's transaction. The reader returns a
retryable error and has served nothing from a partly replayed state.

A refusal, such as a raised floor, is latched, so every later call returns
`AdmissionRefused`. A reader confirms a refusal before it latches it. A
standby that has not replayed through the reader's opening position can
show an older store that the decision refuses, such as one without its
header. The opening position is the WAL position the reader recorded at
admission, the same one a replacement on a standby is compared with. When a
refresh or a retained snapshot read is refused, the reader runs the read
again on a backend that has replayed through that position. The backend
samples its replay position in a committed transaction of its own before
the confirming transaction takes its snapshot:

- A standby still behind returns `StoreNotReady`, and nothing is latched.
- A primary, or a standby that has caught up, assesses again from the
  header lock. Only a refusal this confirming read returns is latched. A
  replacement that a standby shows is confirmed the same way, from the
  header admission first.

The sample and the confirming transaction must reach the same server. A
pool behind a pooler that balances across several servers does not give
that guarantee.

### PostgreSQL spent outputs

The `block_spent_output` table holds the [spent-output](#spent-outputs) row of
each block in `row_bytes`, keyed by `height`, and `block_spent_output_script`
holds its script chunks in `chunk_bytes`, keyed by `height` and `chunk_index`.
Row and chunk bytes are those of the RocksDB families, so both engines read a
block's record through one decoder and return identical facts.

Ingest resolves runs from a reader snapshot of its own and commits each run
on its own connection. The commit checks the run against the retained floor,
the recorded heights, the visible tip, and the stored block hashes, then
inserts the rows without the writer fence, so block commits and lease
renewals never wait for that work. It then locks the fence row `FOR SHARE`,
as the live-tail prune does, confirms the lease, and checks the run again
before `COMMIT`. The lock orders the commit with block commits and
replacements: a replacement that committed while the rows were inserted
deleted none of them, so the second check refuses the run. From the lock
through `COMMIT`, PostgreSQL limits each statement, and each pause between
statements, to an eighth of the lease renewal interval or of the lease time
left, whichever is shorter. The commit therefore releases the lock within
half of either, even when its client stops responding, and a renewal that
waits for the lock still finds the lease held. A replacement deletes the rows and chunks of the heights it
replaces in its own transaction. Readers
check each row's block hash against the stored header in the same
`REPEATABLE READ` view as the pinned branch. A values read selects no chunk,
and a budgeted read selects only the chunks the budget reaches.

On a least-privilege deployment, the schema owner grants the writer
`SELECT`, `INSERT`, `DELETE`, and `TRUNCATE` on both tables and the reader
`SELECT`.

#### Segment sealing and live-tail reads

When a live append seals new segments, PostgreSQL commits the segment catalog
with the new epoch, keeps the newest sealed span in `live_tail_block`, and
prunes older rows in separate bounded transactions (skipping locked rows to
retry on a later append; lease and cleanup budgets are enforced server-side in
`crates/zinder-postgres/src/writer.rs`).

Point reads and unbounded ranges use the live copy of the newest segment when
it covers the requested heights; byte-limited pages fall back to immutable
segments at gaps, and earlier segments always serve their own blocks. Both
decoded and encoded pages charge each compact block's stored size (including
post-quantum fields even when omitted), always admit the first block of an
empty page, and verify the snapshot pin in request order.
It stops at a gap or when the running total reaches the budget. If the
last block would overflow a nonempty page, the query returns only its
height. Decoded reads omit the wire payload for every block.

The settled segment index supplies block sizes before the reader fetches
payloads. When an ascending page starts in older segments, the reader
defers the live tail until it knows how many bytes remain. It releases
the database connection during segment reads and checks the same pin
when planning the rest of the page. A concurrent seal can move those
blocks into settled history. A replaced tip invalidates the read.

Decoded and encoded compact block pages check consecutive heights in request
order and verify parent links at segment boundaries and in the live tail.
A page that reaches a missing settled segment fails with `ARTIFACT_CORRUPT`
at the first missing height. A missing live row within retained history
fails with `STORAGE_UNAVAILABLE`. Neither case can send blocks past the gap.
A page that fills before the gap still succeeds.

The reader appends newly sealed descriptors to its cached catalog when the
sealed tip advances. It reloads the catalog on an epoch regression or a
discontinuity at the append boundary within the admitted generation. Compact
ranges strictly below the newest cached segment plan from that catalog.

#### Reader generation, standby replay, and retained epochs

A reader stays bound to its admitted store generation and cursor key. A
confirmed ready replacement generation or cursor key rotation permanently
refuses further reads and refreshes through that reader. The serving
process exits with an admission error and the supervisor or deployment
platform restarts it. Lightwalletd serves operational probes and reports
syncing while it waits for a building store to become ready. Lightwalletd
and Explorer exit during admission if the configured schema has no
`store_metadata` relation.

A PostgreSQL reader meets the same [stored-data requirements](#schema-admission)
as a `RocksDB` reader. The writer stores the subtree roots its retained
history completes, so a store holds a complete subtree-root prefix only when
its history starts before any shielded pool completes a subtree. The
light-wallet `zinder-query` and lightwalletd readers also require history from
height 1, so they refuse a store built from a checkpoint with an admission
error before they serve it.

Send fresh admissions to the primary or to a physical standby that has
replayed the primary's latest rebuild. An endpoint that alternates between
the rebuilt primary and a standby still serving the previous construction
can cause repeated exits until replay catches up.

A reader records the WAL position at admission. A physical standby that
reports a different generation remains retryably unready until it has
replayed through that position. Once replay reaches the admission position,
a ready replacement generation also requires restart when observed on a
standby. Compare WAL positions only within one WAL history. Restart readers
after failover or any timeline change, and route fresh admissions to endpoints
that follow the same WAL history. See [PostgreSQL timelines](https://www.postgresql.org/docs/18/continuous-archiving.html#BACKUP-TIMELINES)
and [WAL position functions](https://www.postgresql.org/docs/18/functions-admin.html#FUNCTIONS-ADMIN-BACKUP).

SQL-backed and cached snapshot reads check readiness, store generation,
epoch, and the opening tip in the same PostgreSQL view as any queried data.
A replica in the same generation that has yet to replay the pinned epoch
returns a retryable error. A reorg can return to the same tip hash under
a later epoch, so even a matching hash cannot confirm that epoch. The
original pin remains usable once the replica catches up.

To pair a canonical snapshot with a lagging wallet projection at an older epoch
`E_w`, `PostgresCanonicalReader` also provides `open_at_epoch`,
`open_at_epoch_with_reorg_policy`, and `snapshot_at_epoch`. In one
`REPEATABLE READ` transaction, the reader verifies `E_w` is present and
unreplaced (`StoreNotReady` ahead of `visible_epoch_id`; `SnapshotInvalidated`
if absent or displaced), rebuilds `ChainEpoch` and `CanonicalEventFence` from
the stored visible sequence digest, and reads the current
`settled_segment_catalog` (sealed segments are immutable). Time-based event
retention (`retention.chain_event_retention_hours`) prunes only `chain_event`,
`displaced_block`, and `displaced_root` rows (leaving epochs, headers, segment
catalog, checkpoints, subtree roots, transaction locations, and spent outputs
intact), and config validation enforces a floor of
`storage.serving_pair_staleness_ceiling_ms + query.epoch_pin_retention_seconds`
when those sections are loaded together.

Retained mempool handles check the header, readiness, generation, and cursor key before reading.
Mempool snapshot, point, and event reads require certification for the
current canonical tip. Point lookups and initial snapshot pages can wait for
[the certification window described under `GetTransaction`](../reference/lightwalletd-compatibility.md#gettransaction).
Open lightwalletd streams close cleanly on a tip change. Construction
revokes the previous writer's mempool certification before publishing a
replacement store. Mempool lease acquisition checks the current canonical
owner and lease term in the same transaction.

A transaction batch lookup reads its distinct IDs in one read transaction,
at most 1,000 IDs per statement, and checks the snapshot pin in that
transaction. A batch that needs transaction bodies fetches each live block
once, even when IDs in different statements refer to that block. The reader
checks each transaction's offset and length against the shared block bytes.
It reads settled transaction bytes after the transaction ends.
Object-store reads therefore hold no pooled connection. A batch answers
`None` for each ID that retained history does not mine, even on history that
starts after a checkpoint. A single-ID lookup there fails with
`CanonicalHistoryUnavailable` instead, because the transaction may be mined
below the first retained height.

The store generation is the UUID in `store_metadata`. Construction
publishes a fresh UUID on every rebuild, including one with the same tip.
Keep a publisher and its logical subscriber in separate reader pools.

Displaced block summaries persist one ordered list of coinbase outputs,
with the lock kind of each output.

#### Construction sealing and reset

Fresh construction stages only unsealed blocks in `live_tail_block`, sealing
each full chunk at or below `build tip − reorg window` from memory on a
background task (at most one additional chunk buffered). Catalog rows commit in
order after their blobs upload; a failed or cancelled seal poisons subsequent
batches and publication, and chunk boundaries, segment bytes, and catalog rows
match staged sealing (`crates/zinder-postgres/src/writer/construction_seal.rs`).

If row 1 of `store_metadata` is missing, the writer refuses construction
unless every required table except `canonical_writer_fence` is empty.
It checks before claiming the lease and again in the reset transaction
under the fence. The lease commits separately, so a fence alone can remain
after an interrupted first construction. A halt row alone is enough to
refuse a reset.

Construction truncates the canonical tables and resets
the build metadata in one transaction, with a five-second lock timeout and a
two-minute statement timeout for the reset. Under the writer fence, the
reset checks the stored network, schema version, and READY flag before it
changes any rows. A separate writer role needs the `TRUNCATE` privilege on
those tables, which the reset checks before issuing the command. Construction
batch writes and overlapping seal catalog commits use `synchronous_commit = off`.
The synchronous ready commit flushes every earlier commit before readers see
the store.

#### Writer and mempool leases

The `zinder index` writer holds its lease for 30 seconds. While it waits for
its node, it renews the lease every 10 seconds. This covers each node
request, the wait at the tip, and the backoff after a failed request. A node
request can therefore take longer than the lease. Each commit also renews the
lease in its own transaction. A renewal or commit under an expired or
superseded term fails and stops the writer.

The fence identifies a writer slot by `owner_id`. By default each process
chooses a random name. With `storage.postgres.writer_id` set, a replacement
process can reclaim the same slot before the lease expires. A different slot
must wait for release or expiry. Each takeover advances the lease term.
The previous process cannot renew, write, or release the replacement's leases.

Before its first claim, the writer generates its `instance_id` UUID and reads
the slot's current term and UUID, or records that the slot is empty. The
first claim and any retry can take the slot only if that observation still
matches or the row already carries the writer's UUID. A disconnect before
the write returns or after it commits cannot let a retry displace a
replacement. After a confirmed claim, only the matching UUID permits
recovery, even after expiry.

If the database connection fails or a writer read exceeds its client deadline,
ingest retries in process with a one-second delay. Ingest reopens the
published tip under a new term and recertifies the mempool, so it can observe
a commit whose acknowledgement was lost. If construction never published a
ready store, ingest starts construction again.

The mempool worker holds a separate mempool lease for the same 30 seconds
and renews it every 10 seconds. Renewals continue while the worker waits for
its node, between source generations, and while it writes a source event to
PostgreSQL. Renewals use a connection of their own outside the
`storage.postgres.max_connections` pool, so a write that holds every pooled
connection does not block them. A mempool write checks the lease without
locking it when it starts, and locks, checks, and renews it in its final
statement, just before it commits, even when it changes no rows. A renewal
therefore waits only for that final statement and the commit, not for the
whole write. A write that waits on the database for longer than the lease
therefore keeps the lease, and readers keep serving the certified mempool
meanwhile. A renewal succeeds
only while its term holds an unexpired lease. If a renewal or a write finds
that the lease expired or that a newer term holds it, ingest stops.

On orderly shutdown or when ingest reaches its target height, the writer stops
the mempool worker and attempts to release both leases within three seconds,
which outlasts the server-side timeout of an abandoned cleanup delete.
A construction builder stops its in-flight seal before releasing its lease. If
the writer future is dropped, its mempool task is aborted and any remaining
leases expire at their recorded deadlines.

#### Reader segment caches

The reader keeps up to 100 MiB of authenticated index bytes and decoded
descriptors across three least-recently-used caches for shielded, supplement,
and raw-block indexes. Reads reuse the index bytes and verify fetched payloads.
Each PostgreSQL reader also shares a 32 MiB FIFO cache of verified segment byte
ranges across its snapshots. Concurrent fills of the same object range share
one fetch. The reader warms the newest sealed indexes in the background on
open and refresh. An encoded range read can fetch one upcoming segment while
processing the current one, within the remaining response byte budget.

Trace events under `zinder::postgres` report settled range cache hits and
misses. The `zinder::segment_store` target reports S3-compatible range GET
attempts, including retries.

### PostgreSQL wallet projection

#### Wallet schema and roles

The `zinder-postgres` wallet schema (`WALLET_SCHEMA_FORMAT_VERSION = 1`) lives
in `[wallet.postgres].schema` (defaulting to `wallet`) and must stay distinct
from `[storage.postgres].schema` (both configuration resolution and runtime
startup reject matching schema names). It defines three least-privilege roles in
`WALLET_ROLE_INVENTORY`: `SchemaOwner` (DDL ownership), `WalletWriter`
(`zinder-wallet-projector`, DML on wallet tables and `SELECT` on canonical read tables,
no DDL authority), and `Reader` (`SELECT`-only across wallet tables and
canonical admission metadata).

The schema's `store_header_v1` row records the `wallet` identity, the network, and
the schema, and its `schema_migrations_v1` ledger records every schema step, in
the [canonical ledger's shape](#postgresql-schema-admission-inspection).
`render_wallet_schema_ddl` writes both with the tables, and only
`SchemaOwner` may change them. Both runtime roles hold `SELECT` on them and
nothing else: the DDL revokes every other privilege that a default-privilege
grant gave a non-owner role on the two tables, by the name the server's
catalog lists it under, so PostgreSQL 17's `MAINTAIN` goes with the rest.
Every open,
every reader refresh, and every build start admits the header and the ledger
in the same transaction that then reads `wallet_control`. A projector's claim
of `wallet_writer_fence` admits them again in the claiming transaction.
One query checks the header and the entire migration history when both
tables are ordinary tables without row-level security, as for a
[retained canonical snapshot](#postgresql-runtime-admission). Otherwise,
full inspection runs with `row_security` off. A policy that would hide
a step causes the check to fail.

For a missing or empty wallet schema, the projector waits for the owner
to run `zinder migrate apply --preset wallet`. The projector checks for every
table in `WALLET_REQUIRED_TABLES` before building the projection.

A wallet at an earlier schema that this release's steps start at, or with an
unfinished step, waits for the schema owner, as
[Running a schema step](#running-a-schema-step) describes. This release
declares no wallet step, because schema 1 is the only wallet schema.

Any other schema is refused and left unchanged: a wallet without a header or
a ledger, at a schema this release neither reads nor steps from, or on
another network. To rebuild a wallet, set `wallet.postgres.schema` to a new name,
have `SchemaOwner` initialize the new schema with `zinder migrate apply --preset wallet`,
and restart the projector, which builds the wallet from the canonical store.
The previous schema is untouched, so the previous projector and readers can keep
running on it until the new wallet is ready. Drop it when nothing uses it.

Settled projection state lives in `settled_unspent_output`,
`settled_spent_output`, `settled_address_tx_chunk` (packing up to 128 entries of
40 bytes each), `settled_address_balance`, and `settled_block_hash`. Unsettled
and displaced live blocks live in `live_block` with `ON DELETE CASCADE` child
tables (`live_created_output`, `live_spent_output`, `live_address_transaction`,
and `live_address_balance_delta`). Each `live_block` row carries
`source_sequence_digest_before`, `source_sequence_digest_after`, and
`same_block_created_outpoints` so `PostgresWalletSnapshot` reconstructs
`WalletReorgUndo` rows without a separate undo table. Displaced `live_block`
rows remain readable (`displaced = TRUE`) for concurrent pinned snapshots until
`prune_displaced_live_blocks` deletes rows at `height <= settled_tip_height`
past the grace period. `wallet_control` row 1 stores the network,
`supported_reorg_depth`, `writer_generation`, `build_state`, logical family row
counts, and `WalletProjectionAccumulator` (from which `projection_digest` is
derived on read).

`PostgresWalletSnapshot` opens at the current READY `source_tip` (`open`) or at
a retained historical or displaced tip (`open_at_tip`), and `PostgresWalletStore`
wraps it with a `PostgresWalletWriterFence` for `WalletTransitionStore` writes,
fenced `initialize_checkpointed`, and `prune_displaced_live_blocks`. Every read
runs in a `REPEATABLE READ READ ONLY` transaction that verifies the pinned fork
back to `settled_tip`; separate snapshot calls do not share one database
snapshot, so multi-read planning goes through `read_transaction` (which caches
the pinned fork's block hashes once per transaction, passes
`block_hash = ANY(...)` to queries, aggregates `reorg_undo_logical_bytes` in one
query, validates `wallet_control` and `pinned_tip` on every SQL statement, and
retries once on `SQLSTATE 40001`). `read_control` supports only snapshots
admitted at the current tip and refuses historical pins with
`PostgresStoreError::InvalidRequest`. Wallet adapter failures surface as
`PostgresStoreError::WalletContract`, `WalletSnapshotInvalidated`,
`WalletWriterGenerationMismatch`, `WalletTransitionRejected`, and
`WalletProjectionCorrupt`.

#### Wallet writer fence

`wallet_writer_fence` (singleton row `id = 1` in the wallet schema) serializes
all wallet writes (`begin_cold_build`, `apply_transition_batch_async`,
`initialize_checkpointed`, and `prune_displaced_live_blocks`). Each row tracks
`owner_id`, `instance_id` UUID, monotonic `lease_term`, and database-clock
`lease_expires_at`. `zinder-wallet-projector` takes `owner_id` from
`wallet.postgres.writer_id` when configured, or generates a random per-process
`zinder-wallet-projector-<hex>` ID.

Both cold build and continuous following claim a 30-second lease and renew it on
a background heartbeat every 10 seconds (`lease_ttl / 3`, minimum 250 ms). A new
process sharing the same `wallet.postgres.writer_id` reclaims the slot
immediately and advances `lease_term`, fencing out the previous process. When
another active owner holds a non-expired lease (for example, after an ungraceful
restart with a random or different `writer_id`), `zinder-wallet-projector` waits with
exponential backoff (100 ms up to 1 second), reports `Syncing` readiness, and
honors cancellation instead of exiting. Once a process holds the fence, losing
that lease to expiration or preemption mid-build or mid-follow is fatal: the
projector marks readiness `StorageUnavailable` and exits with `WriterFenceLost`.

#### Build-then-follow lifecycle

Under `storage.engine = "postgres"`, `zinder-wallet-projector` reuses two
`PostgresProbePool` instances (for `[storage.postgres]` and `[wallet.postgres]`)
through the following lifecycle:

1. **Schema and canonical readiness**: Refuses identical canonical and wallet
   schema names, polls canonical readiness via `probe_ready_store` (failing
   immediately on fatal admission errors such as wrong network, and retrying
   recoverable connection or `StoreNotReady` errors while reporting `Syncing`
   or `StorageUnavailable`), and admits the owner-initialized wallet schema
   (waiting on `STORE_UNINITIALIZED` until `zinder migrate apply --preset wallet` runs).
2. **State inspection**: Reads `wallet_control` via `inspect_wallet_control_state`.
   An absent row or `BUILD_STATE_BUILDING` enters cold build; `BUILD_STATE_READY`
   skips directly to continuous following.
3. **Fenced cold build**: `build_postgres_wallet_from_canonical_with_cancellation`
   admits a fixed READY canonical snapshot, verifies the replay contract and
   reorg depth, claims `wallet_writer_fence`, truncates any partial prior
   `BUILDING` rows, writes `BUILD_STATE_BUILDING`, and replays settled and live
   chunks within `max_transition_logical_bytes` (adaptively splitting dense
   chunks). Only the final batch reaching `visible_tip` transitions
   `wallet_control` atomically to `BUILD_STATE_READY` with full
   `WalletProjectionReadyEvidence`, after which the build releases
   `wallet_writer_fence`. Cooperative cancellation before `READY` leaves
   `BUILD_STATE_BUILDING` intact and releases the fence so a subsequent run
   rebuilds cleanly.
4. **Fenced continuous following**: `PostgresWalletFollowSession` claims
   `wallet_writer_fence`, admits the READY wallet and canonical reader, aligns
   cursors, and loops on `secondary_catchup_interval` (default 250 ms) or
   external wake hints. Each transition plans from the wallet's admitted source
   position, applies an append, a reorg rollback plus winning-branch replay, or
   a settlement in one fenced compare-and-swap transaction (advancing
   `writer_generation`), and prunes displaced live blocks past the grace period.
   The follower retries recoverable canonical refresh errors with backoff while
   preserving the last READY generation, parks without mutating the wallet when
   the canonical event floor has passed its cursor (`WalletRebuildRequired`) or a
   transition exceeds `max_transition_logical_bytes`
   (`WalletTransitionLimitExceeded`), and releases `wallet_writer_fence` on
   orderly shutdown.
