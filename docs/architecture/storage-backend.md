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
canonical catalog (`canonical_settled_segment`), live tail, and active mempool
(`mempool_active_entry`) in PostgreSQL and settled segments in a
content-addressed `SegmentBlobStore`. [PostgreSQL engine](#postgresql-engine)
describes how the `postgres` writer and readers use them.
[ADR-0003](../adrs/0003-epoch-bound-reads-and-storage-roles.md) records the
epoch-bound read and secondary model.

## Stores at a glance

| Store | Writer | Location | Holds | Rebuildable from |
| --- | --- | --- | --- | --- |
| Canonical | `zinder-ingest` | `storage.path` | Chain truth and chain event history | The node |
| Wallet | `zinder-projector` | `wallet.path` | Transparent address indexes | The canonical store |
| Materialized views | `zinder-materializer` | `materialized-views` under `storage.path` | Explorer aggregates | The canonical store |

The canonical and wallet paths must be separate directories. When running through the unified `zinder` CLI (`zinder serve` or `zinder index`), setting `storage.data_dir` (`ZINDER_STORAGE__DATA_DIR`, defaulting to `/var/lib/zinder`) automatically derives isolated subdirectories (`canonical`, `canonical-secondary/<role>`, `wallet`, `wallet-secondary/<role>`, `checkpoints`, and `materialized-views` under `canonical`). When configuring standalone binaries explicitly, each reader (including `zinder-projector` and `zinder-materializer`) needs its own `storage.secondary_path` metadata directory and shares `storage.path`, with `wallet.secondary_path` added for wallet-serving readers. The [configuration reference](../reference/configuration.md) lists every key.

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
(`ZSHRNG02`, `ZSTSUP01`, `ZSBLKB01`), byte-interval planners, SHA-256
authenticators, and portable `SegmentCatalog` live in `zinder-segments`.

The store separates compact hot indexes and unsealed recent blocks (in RocksDB)
from immutable settled block payloads stored in external aligned segment files
under `<store_root>/segments/`:

| Column family | Contents |
| --- | --- |
| `default` | Store control (`store_control`: identity, schema `v9`, network, activation binding, retention, reorg window, manifest binding, READY evidence, cursor auth key) |
| `block_header` | Fixed `184`-byte header (including `32`-byte `commitment_bytes`) keyed by height BE |
| `light_client_proof` | One row per height when enabled. Stores the history leaf, internal nodes completed at that height, authorization root from NU5, and the solution if full blocks are absent. Before Heartwood only header material is needed. |
| `block_hash_index` | `4`-byte height BE keyed by `32`-byte block hash |
| `transaction_location` | `72`-byte location and serialized-transaction SHA-256 digest keyed by `32`-byte txid |
| `live_tail_block` | Versioned `ZSLVTL01` (`V3`) record for unsealed heights `> sealed_tip`: pre-encoded `DEFAULT_RANGE` shielded wire payload, `PoolPresenceMask`, optional Tag-1/Tag-2 supplement, and optional `CanonicalBlockFacts` |
| `live_tail_raw_block` | Split versioned `ZSLVRB01` (`V1`) full block bytes and per-tx slice descriptors/SHA-256 digests for unsealed heights `> sealed_tip` when `storage.raw_blob_policy = "all"` (`0` rows when `none`) |
| `settled_segment_index` | `SettledSegmentIndexEntry` (`V1`) keyed by segment start height BE, pinning module flags (`supplement`, `raw_bodies`), external `ZSHRNG02`/`ZSTSUP01`/`ZSBLKB01` digests (`sha256`, `index_sha256`, optional `fs_verity_sha256`), and cumulative `end_sequence_checkpoint` |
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
than the lightwalletd `u32` field (`1 << 4`) and whether Tag 1 carries
post-quantum transparent inputs or outputs (`1 << 3`). A shielded read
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
`tree_state_checkpoint`), verifies `canonical-construction-manifest.v2.json`
(`CANONICAL_CONSTRUCTION_MANIFEST_FORMAT_VERSION = 2`), and verifies zero
initial rows across the six post-publication families (`chain_epoch`,
`chain_event`, `mempool_event`, `displaced_block_facts`,
`block_spent_outputs`, `block_spent_output_scripts`).

The store retains the `72`-byte value for each `32`-byte transaction
ID in `transaction_location`: `4`-byte big-endian block height, `32`-byte block
hash, `4`-byte big-endian transaction index, and the `32`-byte SHA-256 digest of
the exact serialized transaction bytes. A location lookup returns this digest
even when `storage.raw_blob_policy = "none"`.

Replay format 5 carries each block's `CanonicalBlockFacts`, including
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
readers require format 5.

Facts digest version 5 hashes the fee facts and disjoint transparent sizes. It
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
| `block_header`, `subtree_root`, `live_tail_block`, `settled_segment_index`, `mempool_event` | LZ4 | LZ4 | None |

A control record binds the store to its network, raw-blob retention
(`none` or `all`), reorg window,
network-upgrade activation schedule, `canonical-construction-manifest.v2.json`
digest, and current chain event. Admission checks all of them, as described under
[schema admission](#schema-admission).

A fresh store is built in an inactive staging path and published once as a
validated baseline. After that, each live block commit or reorg applies atomically:
any newly completed aligned `4,096`-block settled boundary is sealed into external
segment files under `segments/` first (staged in `segments/.staging`, fsynced,
renamed into `segments/{shielded,supplement,raw_block}/`, with parent directories
synced), and one RocksDB `WriteBatch` then inserts `settled_segment_index`,
deletes the newly sealed `live_tail_block` and `live_tail_raw_block` rows, and
advances indexes, chain epoch, chain event, and sequence digest together before
updating `segments-manifest.json` (`CANONICAL_SEGMENTS_MANIFEST_SCHEMA_VERSION = 2`).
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

Pure sans-I/O segment codecs, `ByteRange` interval planners, page-level
SHA-256 authenticators, and the portable `SegmentCatalog` reside in
`zinder-segments` (with `zstd` gated behind a host feature so `ZSHRNG02`,
`ZSBLKB01`, `SegmentCatalog`, and `ZSTSUP01` index planning compile on
`wasm32-unknown-unknown` without C dependencies or `fs-verity`). `zinder-store`
owns the RocksDB `settled_segment_index`, file descriptor management, `pread`
I/O, Linux `fs-verity`, and `SettledSegmentReaderCache`.

Settled blocks (`height <= sealed_tip` aligned to `DEFAULT_SETTLED_SEGMENT_BLOCKS = 4,096`)
reside outside RocksDB as immutable, `fs-verity`-compatible files under
`<store_root>/segments/` capped at `<= 256 MiB` (`DEFAULT_MAX_SETTLED_SEGMENT_BYTES`)
per segment across all three formats so each segment also fits single-object
PostgreSQL `BYTEA STORAGE EXTERNAL` and object-storage bounds (oversized strides
presplit deterministically):

- **`ZSHRNG02` (`segments/shielded/<start:010>-<end:010>.zshrng02`, always present):**
  128-byte fixed big-endian header, `Slab 0` containing 5-byte gRPC-framed
  pre-encoded `DEFAULT_RANGE` lightwalletd `CompactBlock` payloads, an `80`-byte
  per-block row index (block hash, `payload_sha256`, `block_time`, slab offset,
  `native_bytes` budget, `PoolPresenceMask` distinguishing Sapling spends from Sapling
  outputs plus Orchard and Ironwood, and row flags — with wire frame lengths derived
  by `frame_span` from adjacent slab offsets or the slab end), and a 32-byte whole-body SHA-256 trailer. Reader
  opening validates `index_sha256` in one positioned read (`O(index)`),
  retaining `12 B/block` compact rows (`+ 0.5 B/block` 64-row page digests when
  not backed by kernel `fs-verity`). Sans-I/O `ByteRange` planning groups short
  rows (`< 32 KiB`) into `512 KiB` slabs, isolates large rows (`>= 32 KiB`), skips
  `Slab 0` on unmatched/empty blocks for `GetBlockRangeNullifiers`, and projects
  narrowed pool subsets or nullifier wire payloads on the fly without decoding
  full blocks.
- **`ZSTSUP01` (`segments/supplement/<start:010>-<end:010>.zstsup01`, supplement module):**
  `16`-block `Zstd` level-3 (or uncompressed) compressed chunks of per-block
  tagged sections: Tag `1` (version 2) compact transparent supplement (`tx.index`, `txid`,
  `fee_zat`, legacy `vin`/`vout`, and v7 post-quantum `pq_vin`/`pq_vout`, with `ROW_FLAG_HAS_PQ_TRANSPARENT = 0x08` tracked separately from script `ROW_FLAG_HAS_TRANSPARENT = 0x01`) and Tag `2` (version 2) extensible canonical block/tx metadata
  (ZIP 229/258/248/226/270/272 fields, transparent serialized sizes,
  explicit anchors, `paid_fee`, and `burn_zat`), with `O(index)`
  `index_sha256` reader opening and sans-I/O `ByteRange` planning. Tag `2`
  stores a version 7 transaction's explicit fee, and its per-transaction
  extension `0x0002` holds that transaction's post-quantum inputs and lockbox
  deposits. The supplement and live tail use version 2 for explicit
  transparent facts. The shared transaction-version kind uses 7 for version 7
  and 8 for unsupported versions. Each explicit transparent output starts with a 4-byte
  output index and an 8-byte value, both big-endian. The lock encoding starts with a
  lock-kind byte, followed by either a length-prefixed `scriptPubKey` or the
  post-quantum lock's format, scheme, and 32-byte commitment. A reader rejects
  a post-quantum output or these version 7 facts on an earlier transaction
  version. Together with
  `ZSHRNG02` `Slab 0`, `splice_compact_block_wire` yields byte-identical
  transparent-inclusive `CompactBlock` frames. The supplement also provides
  the transaction facts for canonical replay.
- **`ZSBLKB01` (`segments/raw_block/<start:010>-<end:010>.zsblkb01`, when `raw_blob_policy = "all"`):**
  single-copy full consensus block vault storing each block once (`Zstd` level 3
  or uncompressed), a flat `40`-byte per-transaction slice table `(tx_offset,
  tx_len, tx_sha256)` read on demand without retaining an in-memory tx vector, a
  `128`-byte per-block row index, and a 32-byte trailer, with `O(index)`
  `index_sha256` reader opening and sans-I/O `ByteRange` planning. Setting
  `storage.full_blocks = true` (`storage.raw_blob_policy = "all"`) enables
  `ZSBLKB01` + `live_tail_raw_block` with one copy of full block bytes instead
  of separate transaction and block blob copies.

`SettledSegmentReaderCache` holds a thread-safe bounded-LRU lazy cache (default
`1,024` segments per cache) keyed by `(start_height, SettledSegmentKind)` with miss
singleflight deduplication. Opening `ZSHRNG02` never touches `ZSTSUP01` or
`ZSBLKB01`, and opening `ZSTSUP01` never touches `ZSBLKB01`.

Every `ZSHRNG02` read checks the frame length against the row index. The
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
an LRU that retains up to 4 MiB of decompressed chunk payloads across the
process. Each reader verifies the compressed chunk from its own source before
caching it. Reads continue to authenticate row-index bytes and verify the
requested row payload. Explicit full-payload verification reads the source
directly.

#### Admission and background verification

Opening one segment reader authenticates its index in `O(index)`. Store
admission also checks boundary blocks and links between strides and modules.
For an unrecorded stride with both `ZSTSUP01` and `ZSBLKB01`, admission
decodes every supplement chunk and cross-checks the raw-block digests before
it returns. Each supplement or raw-block file without kernel `fs-verity`
also needs a full payload scan.

The RocksDB primary stores the SHA-256 of each verified stride's pinned
index entry and each file's inode, length, and modification time in
`segments-verification-record.json` in the store root. The record omits the
device ID and inode change time so block-level restores and ownership
changes can reuse it. A changed pin or file stamp invalidates that stride.
A missing, unreadable, foreign, older-format, or inconsistent record
invalidates all entries.

The primary decides when to scan the shielded payloads (`ZSHRNG02`) for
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
  (`encoded_compact_block_range_up_to`) reads `ZSHRNG02` `Slab 0` through
  `SettledSegmentReaderCache` (using sans-I/O `ByteRange` plans) and
  `live_tail_block`, verifying frame lengths, digests, and `(height, block_hash,
  previous_block_hash)` linkage across segment and tail boundaries. Each
  secondary lazily caches validated shielded frames above `sealed_tip` for
  its current READY generation. The cache retains up to 5 MiB, counting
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
- Settled `zinder_core::CompactBlock` reads combine `ZSHRNG02` and `ZSTSUP01`.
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

**Construction.** `WalletBuildLock` acquires an operating-system file lock
beside `wallet.path` and removes any unpublished `BUILDING` staging directory
left by a crashed build. Construction pins the canonical `settled_tip`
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

**Row digest.** The row accumulator is a 2,048-byte `LtHash16` accumulator
over every row of the seven families (`WalletProjectionRowFamily` tags `1..=7`,
including `BlockHashByHeight = 7`): 1,024 little-endian 16-bit lanes, summed
modulo 2^16. The row digest is the 32-byte BLAKE2b-256 hash of it. Each row
contributes 2,048 bytes derived from its preimage. The preimage is the
domain `zinder:wallet-projection:row:v1\0`, the accumulator version
`WALLET_PROJECTION_ACCUMULATOR_VERSION` (1), the value encoding version
`WALLET_PROJECTION_VALUE_ENCODING_VERSION` (1), the
family tag, and the key and value, each prefixed with its 32-bit big-endian
length. An unkeyed 44-byte BLAKE2b hash of the preimage with the
personalization `ZinderWProjRoot1` supplies a ChaCha12 key (32 bytes) and
nonce (12 bytes). The first 2,048 keystream bytes are the row's lanes, and
removing a row subtracts the same lanes. The control record keeps the full
accumulator. The UTXO set commitment uses the same expansion over its own
element encoding and personalization.
[ADR-0017](../adrs/0017-transparent-wallet-queries.md) records the choice and
its security limits. A store written under another accumulator version carries
another schema version. The projector refuses to open it, and the wallet must
be rebuilt.

The row digest and the UTXO set commitment are sums of per-row hashes, so they
do not depend on the order rows are hashed in. Construction also scans the
settled canonical replay prefix in `4,096`-block
height chunks across
`projector.build.accumulator_hashing_workers` threads into sharded outpoint
sorters that split `projector.build.max_outpoint_sort_memory_bytes` evenly
while sharing `projector.build.max_temporary_file_bytes_per_sorter`, bounding
in-flight chunk digests to at most `min(4W, 64)` chunks while verifying every
chunk boundary and the ordered sequence digest against the pinned settled
checkpoint. Construction hashes
rows on `projector.build.accumulator_hashing_workers` threads, in batches,
while the build thread drains its sorters and writes SST files (and, above 1 worker,
overlaps the secondary address-index/balance and address-transaction sort-and-drain
branches, sharing the build's hashing worker pool and global batch budget between them, while offloading `SstFileWriter`
writes and dual SHA-256 evidence hashing onto bounded-memory worker queues capped
at `clamp(sst_target_logical_bytes / 8, 64 KiB, 4 MiB)` per open bulk SST writer,
at most 12 MiB across the 3 concurrent secondary writers). Each batch is allocated
once with room for 256 KiB of keys, values, and scripts, 4,096 rows, and 2,048
unspent outputs, and is handed to a worker before an entry would overflow it.
A batch takes 512 KiB on 64-bit targets and less on 32-bit ones, whose row and
output descriptors hold smaller offsets. A row or script larger than a batch is hashed on the build
thread instead. At most twice the worker count of batches, never more than 64,
wait for or run on the workers or sit hashed in their replies, and the build
thread holds two more. With W workers, hashing therefore holds at most
(min(2W, 64) + 2) × 512 KiB of batches: at most 5 MiB at 4 workers and 33 MiB
at 64.
Each completed batch also carries two 2 KiB partial accumulators, and each
worker builds one row's hash input at a time, at most 256 KiB plus 45 bytes.
None of this grows with the number of rows, as
[ADR-0005](../adrs/0005-bounded-process-memory.md) requires. Cold validation reads the unspent and spent output families and the address-transaction family back in up
to the same number of hash-prefix key ranges, at most one per 65,536 of each
scan's rows, each on its own thread, and checks every row as one scan would. The
setting is at most 64; a build that asks for more is refused before it creates
any wallet state. A thread that cannot start fails the build like any other
error, so its lease is released. Any worker count publishes the same rows and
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
than `projector.follow.max_transition_logical_bytes` is refused before it writes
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
`zinder-explorer` reads it as a secondary. See the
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

`zinder-query` and `zinder-compat-lightwalletd` in wallet mode each keep
canonical and wallet secondaries in pairs. To publish a new pair, the reader
catches both up, then checks that they share the network and reorg window,
that the wallet was built from this canonical store, and that both have reached
the same canonical chain event. Only then do new requests switch to the pair. A
request keeps the pair it started on until it finishes.

A reader tries to publish every `storage.secondary_catchup_interval_ms`.
`zinder-compat-lightwalletd`, in both serving modes, also tries as soon as its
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

All generations in one process share one block cache per store. The configured
`block_cache_bytes` therefore bounds the process, not each generation. Each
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

## Read interfaces

`zinder-query` and `zinder-compat-lightwalletd` read stored data only through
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
  through `block_hash_index` and read the block (`ZSHRNG02` + `ZSTSUP01` or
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
`read_on_blocking_thread`, and the reader then reads on that thread. Opening,
catching up, and retiring secondaries stays engine-specific: the
wallet-serving pair publisher and the two-generation light-wallet canonical
refresh own it. A light-wallet range chunk therefore reads through
`CanonicalReader` on a blocking thread that captures the current generation
itself, drives the read there, and releases the generation before encoding
the chunk, so a chunk holds a generation only during its storage read.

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

| Role | Block cache | WAL | Open files | Memtable budget |
| --- | --- | --- | --- | --- |
| Canonical writer | 512 MiB | 256 MiB | 512 | 256 MiB |
| Canonical reader | 1/8 of the container memory limit, from 128 to 512 MiB | 32 MiB | 1024 to 2048, scaled with the block cache (2048 without a limit) | 16 MiB |
| Wallet writer | 256 MiB | 32 MiB | 512 | 512 MiB |
| Wallet reader | 64 MiB | 16 MiB | 1024 | 16 MiB |
| Materialized-view writer | 256 MiB | 256 MiB | 512 | 512 MiB |
| Materialized-view reader | 64 MiB | 16 MiB | 64 | 16 MiB |
| Read-only admission probe | 4 MiB (or caller's shared cache) | — | 32 (or caller's budget) | — |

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
  `REQUIRED_CANONICAL_CONTRACT_IDENTITY = "canonical"`, replay format `5`,
  facts digest `5`, and sequence digest `1`), which canonical READY evidence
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
above, `canonical-construction-manifest.v2.json`, and `segments-manifest.json`
together with every `settled_segment_index`-referenced external segment file
(`ZSHRNG02`, plus `ZSTSUP01` and `ZSBLKB01` according to the admitted
modules). The construction manifest must bind the same raw-blob and proof retention and
build plan as the control record and carry evidence for the full family
inventory, including zero-row checks on post-publication families (`chain_epoch`,
`chain_event`, `mempool_event`, `displaced_block_facts`, `block_spent_outputs`,
`block_spent_output_scripts`) and on
`live_tail_raw_block` when `raw_blob_policy = "none"`.

The v2 manifest records the construction `tree_state_checkpoint_policy` as
`cadence-and-tip`, `every-block`, or `commitment-budget` with its resolved
budget. Admission requires this field and authenticates the original
manifest bytes. Background densification can add checkpoint rows without
rewriting the manifest.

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

Each format has its own version constant. Compare a version only with earlier
values of the same constant.

Both engines enforce ZIP 317 Revision 3 input-size splits and
schedule-independent [canonical fee facts](#canonical-fee-facts) in live and
settled history. RocksDB refuses schemas below 7 and PostgreSQL refuses schemas
below 9 at open, before reading those records. Rebuild the canonical store, the
wallet projection, and any Explorer materialized views on fresh storage. Capture
new state bundles and edge snapshots after the rebuild.

### Header admission

Every RocksDB store uses header admission: every build records a
[header file](#rocksdb-header-file), and every open requires one before it
applies the checks in [Schema admission](#schema-admission). The PostgreSQL
canonical store uses header admission for every open, as
[PostgreSQL runtime admission](#postgresql-runtime-admission) describes, and so
does the [PostgreSQL wallet](#wallet-schema-and-roles). Canonical stores
on both engines run upgrade steps, as
[Running a schema step](#running-a-schema-step) describes. No release declares
a step yet. The PostgreSQL wallet holds one store per schema and has no staged
generation. The staged generations of derived PostgreSQL stores in this section
describe planned behavior for later derived stores.

`zinder_store::schema_admission` defines one admission decision for
writers, readers, the schema owner, restore, readiness, health probes, and
`zinder migrate` inspection on both engines. An engine reads only the frozen
header, any migration journal, and any derived-store rebuild state, without
decoding any layout-specific record, and reports them as a
`StoreObservation`. For a derived store the observation pairs the active
generation with any staged one, each a `GenerationObservation` with its own
contents, journal, and rebuild state, read in one snapshot. Every role
passes the same pair. The decision is pure and never changes the store.
Every observation describes persisted state. A transient failure to read
it, such as a lost connection or an I/O error, is the engine's own error,
returned to its caller before any assessment, and never becomes an
observation.

The header has a fixed shape. It records the identity (`canonical`, `wallet`,
or `materialized-views`), the network, the store's schema S, and the
compatibility floor F. The byte form is the magic `ZNDRSTHD`, a one-byte
identity length, the identity, the network identifier as a big-endian u32,
then S and F as big-endian u16s. On PostgreSQL every 1.x store, canonical
or derived, keeps the same four fields in its own single-row header table,
with the network as its Zinder-native chain name in `TEXT`, which
`StoreHeader::from_postgres_row` reads. Creating the schema
writes that row, and the schema owner changes S and F only in an upgrade step;
it is immutable to every runtime role and separate from the writer's
control records.

A non-empty location without any of this 1.x metadata is `Unrecognized` and is
refused with `REBUILD_REQUIRED`. That includes every 0.x store: admission does
not look for earlier layouts, and no release converts one.
A canonical store whose active header is missing, although the store
holds metadata only a 1.x store writes, such as a migration journal, is
missing a required record. It is neither unrecognized nor empty. The
engine reports `InvalidHeader` with the `missing_header` defect beside
the journal state it observed. The writer, the reader, and the schema
owner each refuse the store with `REBUILD_REQUIRED` and
`rebuild_on_fresh_path`, and `zinder migrate` inspection reports that
refusal without acting on it.

An engine classifies the record with `StoreContents::from_encoded_header`
or `StoreContents::from_postgres_header_row`. A record whose magic, length,
or checksum is wrong names nothing and is `InvalidHeader` with that defect. A record
whose frame is intact, and every PostgreSQL header row, is read field by
field. When a field is defective, the record is `DefectiveHeader` with the
first defect in identity, network, schema, floor order. It keeps each
identity and network recognized on its own. For example, a row with
schema 0 still names its lineage and network. Both report the
`invalid_header` state with their `defect`. A `DefectiveHeader` also carries
`identity` and `network`, each `null` when not recognized.
`StoreHeader::decode` and `StoreHeader::from_postgres_row` report the same
defect but keep no fields.

The decision checks identity, network, journal and rebuild state, S, and F
in that order, reading the identity and network of a defective header as
well as a valid one, and only then lets the engine validate the admitted inventory
strictly. A binary built for schema B opens the store when `F <= B <= S` and
nothing unfinished is recorded. When S is above B, the writer keeps the newer
fields and leaves the header unchanged. Each engine numbers its schemas
independently. A binary declares its schema, its floor for fresh stores, and
one contiguous chain of adjacent `MigrationStep`s ending at B in a
`SchemaSupport`. Each step goes from one schema to the next and never skips
one. Floors never decrease along the chain, the last step's floor
is the fresh-store floor, and a plan never lowers the store's floor.

A derived store declares steps the same way. A READY active generation
whose schema a step starts at, with no staged generation beside it and no
trigger or writer's request for a fresh one, is upgraded in place by the store's schema actor, and its readers wait as they
do for a canonical step. Every other older generation is rebuilt: one that
never finished its build holds nothing a step could keep, and a schema no
step starts at has no path.

A recorded journal fences every new open until its step finishes. A step
is blocking by default. The release that declares a step may classify it as
`online` (`StepCompatibility::Online`), and only when its tests show that
every reader binary the step's floor admits reads the source correctly
during and after the step. An unchanged floor alone never makes a step
online, but an online step always keeps the floor of the store it runs on,
so the finished step admits exactly the readers the source admitted. A
declaration whose online step changes its predecessor's floor, or whose
first online step has a floor above its source schema, is invalid. A plan
whose first step is online, including one that starts partway along the
chain, exists only when the observed store's floor equals the step's. A
blocking step may still raise the floor. An older reader cannot know a newer release's step. It learns the
class only from the recorded journal, which the step's runner copies from
its declaration. An engine whose journal record carries no class reports
`blocking`. The PostgreSQL canonical ledger records every step's class, so
it never reports a step as unclassified. A binary resumes a journal only when its recorded class equals
the step's declared class. A step declared online therefore needs an engine
that records the class, or the binary that declares it refuses its own
journal as a mismatch. A recorded journal whose class is online but whose
floor differs from the header's contradicts itself. The decision refuses it
as inconsistent with the header, with `recover_journal`, before any binary
resumes it or any serving reader continues through it. A backfill that runs under supervision on an already
admitted schema is not a step and records no journal here.

The engine validates the journal before it reports it, and the decision
trusts that report. `absent` means the engine verified that no step is
unfinished. On the PostgreSQL canonical store and the PostgreSQL wallet
schema the `schema_migrations`
ledger is the journal, so `absent` also means that the ledger exists and
its finished history is consistent with the header. That history is empty
for a store the owner provisioned directly at its header, and otherwise
leads exactly to the header. A missing ledger, a
malformed row, a history that contradicts the header, or more than one
unfinished step is `unreadable`. The decision refuses an unreadable journal
with `MIGRATION_IN_PROGRESS` and `recover_journal` before it compares
schemas or plans work, so no role opens or upgrades an incomplete or
corrupt store. Identity and network mismatches are still reported first.

`SchemaAssessment` holds one `AdmissionDecision`, which drives both the
status document and `disposition(AdmissionRole)`:

| Decision | Actor's role | Other writer, reader, or owner | Inspector |
| --- | --- | --- | --- |
| Open | Opens. | Opens. | Reports. |
| A trigger, or a PostgreSQL writer's replacement request, retires a READY active generation that admits B | Performs, checks inputs, or refuses as for the replacement's own decision. | Readers open the active generation. The writer and owner follow the replacement's decision. | Reports. |
| Pending work | Performs it once this process observed every input the work reads; otherwise checks them first (`CheckInputs`). | Waits and assesses again. A PostgreSQL owner beside a derived writer's rebuild or request has no work. | Reports. |
| Blocked: this process lacks the actor's space or inputs, or the schema of an unfinished rebuild | Refuses with the first unmet requirement. | Waits and assesses again. A PostgreSQL owner beside a derived writer's rebuild or request has no work. | Reports. |
| Awaiting a recorded step this binary cannot run | Refuses. | Waits and assesses again. A reader already serving the step's unchanged source keeps serving when the step is online. | Reports. |
| Refused | Refuses. | Refuses. | Reports. |

An open decision yields `Open` for every role. The only other `Open` is a
reader's admission to a READY active derived generation that an observed
rebuild trigger or a writer's replacement request retires, described under
[Rebuild triggers and source evidence](#rebuild-triggers-and-source-evidence).
In both cases the `AdmittedSchema` is the header the active generation
records. While a PostgreSQL derived writer's
rebuild or replacement request is pending or blocked, the schema owner,
with or without an owner job, gets `NoOwnerWork`: it finishes without
opening the store, and the generation being built admits no role.

A reader that is already serving calls
`serving_reader_disposition(admitted)` when it assesses the store again,
and a new open calls `disposition(AdmissionRole::Reader)`. The two differ
only for a recorded step that this binary cannot run. The serving reader
keeps serving with `Open` when all of these hold:

- The journal records the step as `online`, which keeps the header's floor.
- The admission came from an assessment on the same engine.
- The observed header is exactly the header the reader was admitted at.
- The reader's binary schema is this assessment's.
- The finished step still admits the reader's binary.

In every other case, including a blocking, unclassified, mismatched, or
unreadable journal, the serving reader gets the new-open disposition, so
it waits or refuses. The caller passes the admission it holds for the same
store the assessment observed. The admission binds the engine, header, and
binary schema but not the store's location, so a process serving several
stores keeps each admission with its own store. The actor still resumes or refuses the step as before,
and inspection only reports.

Pending work is initializing an empty location, upgrading or resuming a
plan, building a fresh or obsolete derived store, replacing a derived
generation with a fresh one, or validating, catching up, or promoting a
finished RocksDB staged store. A replacement at the active schema keeps the
active header, F included; a replacement of a newer stage gets the header
of the binary built for that stage's schema, whose F can differ from the
stage's. The engine and the kind of work
pick the actor:

| Work | RocksDB | PostgreSQL |
| --- | --- | --- |
| Initialize, upgrade, or resume | The store's writer on its normal start. | The schema owner: the configured owner job, or else an operator running `zinder migrate apply`. |
| Prepare an obsolete derived store | Not separate: the writer rebuilds. | The schema owner (`prepare_rebuild`), as a new staged generation schema. |
| Rebuild derived data | The store's writer, beside the active store, switching at READY. | The projector or materializer (`derived_writer`), under its own role, in the staged generation, switching the active-generation pointer at READY. |
| Replace a generation with a fresh one (`replace_derived`) | The store's writer built for exactly the target schema, building a fresh store beside the active one, READY or unfinished, and discarding any staged store. An older binary blocked on a newer stage's replacement reports the observed stage header with its F raised to a READY active generation's F above it. That target is provisional: only the published F bounds the header that writer builds, whose F can be below the stage's. That writer reports its own exact header, even when it is blocked on space or inputs. | Not separate: the writer requests a fresh generation at an exact target (`request_replacement`), and the schema owner stages that target (`prepare_rebuild`). |
| Request a fresh generation (`request_replacement`) | Never: the writer stages its own replacement. | The projector or materializer (`derived_writer`), with DML on the active-generation pointer, when only it observed why. |
| Validate a READY staged store's source (`check_staged_source`) | The store's writer built for exactly the staged schema. It records source evidence and switches nothing. | Never: a READY staged generation is refused. |
| Catch up a READY staged store (`catch_up_derived`) | The store's writer built for exactly the staged schema. | Never. |
| Finish an interrupted promotion (`promote_derived`) | The store's writer built for exactly the staged schema, on current source evidence only. | Never: promotion is one transaction, so a READY staged generation is refused. |

On PostgreSQL every schema change, including provisioning, DDL, grants, S
and F, and the `schema_migrations` ledger, belongs to the schema owner. The
ingest, projector, materializer, and serving roles hold no schema
privileges, run no DDL, and never perform schema work.

To initialize a store, the owner provisions the schema, writes its header
row, and grants the runtime roles their table privileges; it writes no
control record. What follows depends on the store:

- A canonical store is then open for its writer, which creates its
  construction and control records and marks it READY. The canonical engine
  never reports a rebuild, so its readers are admitted by the header and
  wait for READY through their normal epoch checks.
- A derived store is provisioned as its first generation, already named by
  its active-generation pointer and not yet READY. Its writer populates it
  as `RebuildDerived` work while readers wait. With no earlier generation to
  protect, the first population needs no switch.

A derived store is never rebuilt in the generation readers serve. Each
PostgreSQL derived store has an active-generation pointer, a control row
that the owner provisions with the store, which names the active generation
schema and any staged one. For an obsolete wallet or materialized-view
store, the owner's `PrepareRebuild` provisions a new generation schema in
one transaction. It writes the generation's header row at the new header
with no READY control record, grants the writer DML on the generation's
data and control tables and the readers `SELECT` on them, and names it as
the staged generation. The wallet owner role has no access to the canonical
schema, so it never rebuilds wallet data itself. On RocksDB the writer
builds the replacement store beside the active one and swaps it in at
READY.

The projector or materializer rebuilds the data in the staged generation
from its sources and verifies it, then promotes it. Outside the
generation's own tables, the writer holds DML only for that `UPDATE` on the
pointer and for the active generation's writer fence row; it never changes a header row and never drops or recreates a
schema. Readers find the new generation already granted to them. The
previous generation stays intact, and only the owner retires it. Until
promotion the staged generation serves nothing, and readers the active
generation admits keep serving from it. A failed or interrupted rebuild
leaves the active generation intact, and the writer resumes in the staged
one.

Each change to a derived store's generations is fenced in the transaction
that makes it, so an actor working from a superseded assessment changes
nothing:

- Promotion marks the staged generation READY and makes it active in one
  transaction. It commits only while the pointer still names, as its staged
  generation, exactly the generation this writer built, at the header it
  built, records no replacement request, and while the writer's fence is
  still the current one. `request_replacement` updates the same pointer row,
  so it cannot record a request between that check and the commit. When a
  guard fails, the transaction rolls back both changes and the writer
  assesses again. Without the request guard, a switch would leave an orphan
  request that refuses the writer and owner.
- The first population of an initialized derived store marks it READY only
  while the pointer still names it as active with no staged generation
  beside it, records no replacement request, and the writer's fence holds.
  No release records a request there, and the decision refuses one before
  the population starts
  ([Writer requests to the schema owner](#writer-requests-to-the-schema-owner)),
  so a request that appears afterwards fails the guard instead of retiring
  the generation the moment it is published.
- The owner's `PrepareRebuild` updates the pointer only while it still
  names the active and staged generations the owner assessed, records
  exactly the replacement request the owner observed, or none when it
  observed none, and the active generation's readiness is still the one
  the owner observed. Naming a new staged generation invalidates every
  writer fence taken on the one it replaces, so a writer still building a
  stale staged generation, or still populating a superseded first
  generation, can never promote it. The same update clears the observed
  request.
- The first population's READY mark and the owner's staging are
  serialized: each commits only under a guard the other also takes, such
  as a lock on the pointer row, so exactly one of them commits on a given
  pair. The readiness guard matters because the owner's target depends on
  it. For example, a schema-3 owner whose own F is 1 finds an unfinished
  S2/F2 first generation and plans S3/F1. If it stages first, the schema-2
  population never marks READY, and the schema-3 writer builds S3/F1. If
  the population marks S2/F2 READY first, the staging fails its readiness
  guard, and the owner's next assessment stages S3/F2, because F2 is now
  published.
- The writer's `RequestReplacement` is one atomic `UPDATE` of the pointer.
  It commits only while the writer's fence is the current one, the pointer
  still names the active and staged generations the writer assessed, and
  the pointer records no request, as the writer observed. The request is
  therefore bound to that pair, a writer that another writer superseded
  records nothing, and no writer overwrites a request or records a second
  one.
- Generation names are never reused, so a pointer that still names the
  assessed pair was not staged again in between.
- When any of these guards fails, the update changes nothing and the role
  assesses again.

- RocksDB marks a staged store READY durably and then switches the
  separate active-set pointer. A crash between the two leaves a READY
  staged store. Its READY record and header alone never switch readers to
  it. The writer built for exactly its schema performs `PromoteDerived`
  only on current source evidence, as described under
  [Rebuild triggers and source evidence](#rebuild-triggers-and-source-evidence).
  It never rebuilds the finished data and reserves no rebuild space.

Building or validating a generation is separate from switching to it.
Whatever the writer validated earlier, at the switch it holds the store's
exclusive writer ownership, or on PostgreSQL the switching transaction,
and revalidates all of these:

- the staged generation's header, READY record, identity, network, schema,
  and floor;
- that the staged cursor resumes the serving canonical history: it carries
  the serving store's lineage, and the event it numbers committed its tip
  there ([ADR-0013](../adrs/0013-chain-event-streams.md) decision 8). In a
  materialized-view generation this holds for the shared replay cursor and
  for every consumer that follows its own cursor, with or without a READY
  active generation;
- the canonical source's fence and replay contract against the ones the
  staged generation binds;
- that the source still retains the event after the staged generation's
  cursor;
- the staged generation's position against the READY active generation:
  not behind it by event number when both cursors are verified in the
  serving history, at or ahead of its fence when the active history
  differs, or, when the active fence is off the source's branch, at the
  event that committed the source's tip;
- for a materialized-view generation, that its replay-stop marker is
  absent, read in the same snapshot or transaction as the staged
  generation. A marker the writer cannot read stops the switch;
- for a materialized-view generation that replaces a READY active one,
  that its `consumer_history` still proves the history as described
  under [Rebuild triggers and source evidence](#rebuild-triggers-and-source-evidence), read
  in the same snapshot or transaction as both generations. A proof the
  writer cannot read, or one the active generation has outdated, stops the
  switch;
- that the pointer still names the active and staged generations it
  assessed and, on PostgreSQL, records no replacement request, and that its
  fence is still current.

On PostgreSQL, the active generation can have another writer, such as an
older binary that is still running. Before the switching transaction reads
the active generation's position or rows, it takes that generation's writer
fence, which every one of its commits takes, and holds it through the
commit. The reads happen after the fence is granted, so a commit that
landed first is seen. The switch also ends that writer's term in the same
transaction, by advancing the fence token. A writer that was waiting for the
fence then finds its token superseded and writes nothing, so the previous
generation stays as the switch left it. On RocksDB, one exclusive writer owns both
generations.

The derived writer's own guards do not protect the source checks. The
canonical writer can commit after the checks and before the switch
commits. An ordinary append moves the source's tip, so a stage the checks
placed at the tip of an abandoned active fence is `behind_source` once the
next block commits. A reorganization moves the branch, pruning raises the
oldest retained event, and the replay contract or the history itself can
change. The switch therefore holds a canonical source fence from its
source checks through its commit:

- The fence is a guard that every canonical commit also takes, ordinary
  appends included, so none of them can commit while the switch holds it.
  An equivalent is a validation that commits atomically with the switch
  and fails when any canonical commit landed after the source checks.
- On PostgreSQL, the switching transaction takes the fence. Taking a lock
  does not refresh a snapshot taken before it, so the transaction runs at
  `READ COMMITTED` and reads everything a fence protects, for both the
  active generation's writer fence and the source fence, in statements that
  start after it holds that fence. At `REPEATABLE READ`, a commit that
  landed while it waited would stay invisible to the checks.
- On RocksDB, another process writes the canonical store, so the
  canonical writer grants the fence.
- A writer that cannot hold the fence, or finds that it moved, does not
  switch.

The source fence stops canonical ingestion, so the switch holds it only for
checks of bounded size. It compares retained consumer history, which grows
without a limit, after it has fenced the active generation and before it
takes the source fence. Neither generation can change after that
comparison, but the canonical store can, so the proof stands only while the
cursor verdicts it used do. The switch then takes the source fence, verifies
every cursor of both generations again, one per independent consumer plus
the shared one, checks retention, replay contract, fence, and tip, and
commits. A verdict that changed since the comparison stops the switch. Optional explorer
work therefore never holds up canonical commits for longer than those
checks ([ADR-0004](../adrs/0004-storage-and-deployment-topologies.md)
decision 1).

The fence covers `rebuild_derived`, `replace_derived`, and
`promote_derived`. A canonical change that commits after the switch
reaches the promoted generation as it reaches any active generation: its
writer follows an ordinary reorg, and a rebuild trigger retires it
otherwise.

When any check fails, the writer switches nothing and assesses again, and
the active generation keeps serving. These are the engine's guards; the
decision itself only names the work. No 0.x engine implements them.

The pair decides the work. After both generations' identity and network
and the active generation's journal and readiness record are checked, a
READY active generation decides first, whatever the staged generation
holds. One that admits B opens for every role, so readers keep serving
through any rebuild. One whose F is above B refuses every role with
`STORE_NEWER_THAN_BINARY` at that F and `use_compatible_binary`, because
no staged work, healthy or damaged, makes an older binary usable.
Otherwise:

- With a staged generation, it decides. At exactly B its writer
  (`derived_writer`, `store_writer` on RocksDB) acts and the readers wait on
  it, and the status document names no owner command, because the owner's
  work is done. On RocksDB a READY staged store is validated, caught up,
  or promoted by its source evidence, and an unfinished one is
  `RebuildDerived`. Above B with a
  floor that admits B, it blocks like any unfinished rebuild above B,
  READY or not. One whose floor excludes B is refused with
  `STORE_NEWER_THAN_BINARY`. One below B is stale: a newer binary never
  resumes it, and its owner stages a fresh generation in its place, or on
  RocksDB its writer rebuilds afresh.
- Without one, an unfinished active generation that admits B is its first
  population, which only a writer built for exactly its S performs. An
  active generation older than B is replaced at B's header.

A READY active generation has published its F: it admits exactly the
binaries at or above it. Every fresh generation that replaces it at a newer
S, whether it supersedes the active generation directly, a stale stage, or
a newer stage that can never become current, takes the higher of the READY
active F and B's own fresh-store F, on both engines. A stale or failed stage
was never published, so its F binds nothing, and an unfinished active
generation never served, so its F binds nothing either. A newer stage whose
F is below the READY active F is never resumed or promoted: the writer and
owner refuse with `REBUILD_REQUIRED` and `retire_staged_generation`
(`staged_floor_below_active`). A binary newer than that stage replaces it as
stale instead, at the READY active F or above.

On PostgreSQL the owner's `Initialize` leaves a derived store's first
generation active and unfinished. A newer binary's owner may stage a
replacement beside it before the first population finishes. That pair is
valid: every role then waits on the writer built for the staged schema,
nothing serves the unfinished active generation, and the superseded writer
never finishes it, refusing with `run_rebuild_schema` when the staged floor
admits it and `STORE_NEWER_THAN_BINARY` otherwise.

Both generations' identity and network are checked first, before readiness,
journals, schemas, or any header defect, so no role writes either
generation beside a foreign one, and no actor builds a valid stage beside an
active generation from another network. A defective header that names
another lineage or network is foreign in either generation, so a READY
active generation never hides a foreign stage whose schema or floor is
invalid. An unrecognized field names nothing and never makes a header
foreign. A staged generation is refused with
`REBUILD_REQUIRED` and `retire_staged_generation` when it has no usable
header, an unreadable readiness record, any journal, or a schema not above
the active one. A trigger, or on PostgreSQL a writer's replacement request,
also admits a staged generation at the active schema. On PostgreSQL a READY record is also refused. That refusal reaches every role whose admission depends on the
staged generation, readers included, while roles the READY active
generation admits keep serving. A staged generation beside an empty
location or a canonical store is refused as `REBUILD_REQUIRED` with
`rebuild_on_fresh_path` unless either generation names another lineage or
network.

The engine projects `rebuild` from each generation's persisted readiness
record, never from a separate flag. For a derived store it is `absent`
when the generation is READY and `unfinished` while it is not; for a
canonical store it is always `absent`. An active readiness record that
exists but cannot be decoded is `unreadable` on either kind of store and at
any schema, including one older than the binary. Every role but inspection
refuses it with `REBUILD_REQUIRED` and `rebuild_on_fresh_path` before any
schema comparison or work, and inspection reports that refusal. It is never
resumed as unfinished, because a writer would build over state it cannot
interpret.

An owner whose binary an unfinished generation admits never provisions it
again over the work in progress. It gets `NoOwnerWork`, because its own
work is done, and holds no admission to the generation. Only a binary built
for exactly the unfinished generation's S builds it. An older binary that F still admits cannot write
the target layout. As the actor it refuses with `REBUILD_REQUIRED` and
`run_rebuild_schema`, the status document reports the work as blocked and
names no command, and its readers wait. It still opens any READY store it
admits. A journal in a derived store's READY active generation, with no
staged generation beside it, is an unfinished step and decides as it does in
a canonical store. A journal, readable or not, in a generation that is not
READY or that has a staged generation beside it belongs to no step and is
refused as `REBUILD_REQUIRED`, as is an unfinished rebuild in a canonical
store.

A derived store's `SchemaSupport` carries its `RebuildRequirements`: the
sources the rebuild reads, always including the canonical store
(`canonical_store`), and the space it adds, measured for this store by the
engine and unknown until then. The data actor checks them with the same
input and space check as an upgrade before every first population, resumed
rebuild, and replacement, on both engines, including the RocksDB writer's
initialization of an empty derived store. A shortfall blocks only that
actor, which refuses with `UPGRADE_INPUT_MISSING` or `INSUFFICIENT_SPACE`.
Readers keep waiting, and a PostgreSQL owner still initializes or prepares
the generation, because its own work reads no canonical data. The status
document reports rebuild requirements when requesting, preparing, building,
replacing, or catching up a generation. Catching up reads the rebuild's
sources but reserves no rebuild space, so its requirements report
`space_bytes` as `null`. Validating or promoting a READY staged store reads
only the canonical store and reserves no rebuild space, so
`rebuild_requirements` is `null` for that work.

The status document names the owner command only when no owner job is
configured and the schema owner's disposition on the same assessment is to
perform pending work. It names none while the owner first has to check
inputs its process never observed (`CheckInputs`), because running the
command would then check them instead of performing the work. It never
names a command for blocked work or for a recorded step this binary cannot
run.

A journal is resumed only when its source is the header's schema and its
target, floor, step checksum, and compatibility class match this binary's
first step exactly.
The remaining plan's inputs and space are then checked again. A journal is
compared with this binary's own step from the same source even when no plan
from the header exists, so a recorded step that differs from it is refused
with `StepMismatch` rather than awaited as unknown. A journal that skips a
schema was written by no release and is refused with `recover_journal`. A binary that
cannot resume the step never opens past it. Readers wait only when the
finished step will admit them; a step whose floor excludes the binary is
refused with `STORE_NEWER_THAN_BINARY`.

Estimates are measured per store and stay unknown until measured. A
measured estimate (`AtMost`) is an upper bound, so every sum of estimates
is a conservative reservation. It is the most the measured work can need,
not the least it will consume. Admission may therefore refuse work that
would in fact have fit. A plan's total space is unknown when any step's is
or when the sum exceeds `u64::MAX`, because a saturated sum would understate
the bound. The actor's free space is still checked against the reservation
of the measured steps, when starting or resuming, so neither an unmeasured
step nor an overflowing sum hides a measured shortfall. A rebuild reserves
its measured bound in the same way, and an unmeasured rebuild never blocks
on space. The check is exact for any sum, and an `INSUFFICIENT_SPACE`
refusal whose reservation is above `u64::MAX` reports `u64::MAX`.
A duration never changes the actor. Each step reports its own
`duration_seconds`, its elapsed time, and new opens wait through every
step. A plan's `downtime_seconds` is a conservative bound on how long the
steps interrupt a reader already admitted at the plan's source whose binary
the plan's target floor still admits. It is the sum of every step's
duration except an online first step's, and it is unknown when any counted
step is unmeasured or the sum exceeds `u64::MAX`. A plan with a single
online step reports zero. Later online steps count because the header
changes when each step finishes: a reader that misses the journal-free gap
before the next step, or that is still waiting, no longer holds an
admission at that step's source, so it waits through the step. A plan that
resumes a journal is bounded from the header the journal was recorded on,
with the recorded step's full duration. The bound excludes time before and
between steps and the delay before a waiting reader assesses again,
including scheduling and retries. A reader whose binary a raised floor
excludes is refused with `use_compatible_binary` and serves again only
through a compatible binary, so the bound promises it no return. The
policy for which forward steps a 1.x release ships, and so which steps
this bound describes, is
[ADR-0004](../adrs/0004-storage-and-deployment-topologies.md) decision 9.
Free space and inputs are measured by the
assessing process and bind only the actor. When the acting process lacks
space or an input, it refuses with `INSUFFICIENT_SPACE` or
`UPGRADE_INPUT_MISSING`, while other roles keep waiting with the store's
code. Unmeasured space never blocks, but an unobserved input is not
evidence that the input exists. An actor whose process assessed without
recording its inputs gets `CheckInputs` with every input its pending work
reads, performs nothing, and assesses again after recording the inputs it
has, which then performs the work or refuses. Recording an empty list is an
observation that nothing is available, so it refuses. This covers upgrades,
resumed plans, and every derived first population, resumed rebuild, and
replacement, including the RocksDB writer's initialization of an empty
derived store, and every step on a READY RocksDB staged store, which
reads the canonical store. Work that reads no input performs without the
check: canonical initialization, PostgreSQL owner work, and the derived
writer's replacement request, which records what it already observed. The decision and every other
role are the same whether or not inputs were recorded, and so is the
status document, except for `command`, which appears only where the
schema owner's disposition is to perform the work, as described above. The status document keeps the plan or rebuild requirements, target,
actor, and work, and lists every unmet requirement. Nothing is fetched, pruned, or
rebuilt in its place.

#### RocksDB header file

A 1.x RocksDB store keeps its header in `store-header.bin`, a file beside
the database files. Admission decides whether a process may open a store, so
it reads this file and never opens the database to decide.
`RocksDbCanonicalStore`, `RocksDbWalletStore`, and `MaterializedViewStore`
each provide `observe_schema`, which reads at most 370 bytes, takes no
lock, changes nothing, and runs beside a live writer. Damage to the
database, a large write-ahead log, or a writer that is flushing cannot
affect it.

| Part | Bytes |
| --- | --- |
| Header | The encoded `StoreHeader`, `ZNDRSTHD` first. |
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
- Anything else is unrecognized, including any 0.x store and a 1.x store that
  lost its header file.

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

Ingest builds in a staging directory beside the store. If it stops after the
header and before RocksDB creates a file, the next start removes that
directory and builds again.

`RocksDbCanonicalStore::read_ready_summary`, which roles call before they open
a store, applies the same decision to the network the header names. An edge
snapshot without the header file is refused.

A wallet build holds the wallet's build lock. It records the header, with the
rebuild byte set, in an initialization directory before RocksDB creates a
file, and renames that directory into place. After the `READY` control record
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

A READY active derived generation whose header admits B opens, even beside
a staged generation at its own schema. The decision never infers from S or
F that such a generation must be rebuilt. Only an observed rebuild trigger
(`RebuildTrigger`) retires it. A trigger is evidence the engine reads
beside the headers in the same snapshot, never a header field:

- `replay_contract_changed`: the canonical replay contract differs from the
  one the active generation binds.
- `source_cursor_expired`: the canonical store no longer retains the event
  after the active generation's cursor.
- `source_history_replaced`: the active generation's cursor no longer
  resumes the serving canonical store's history. Its cursor carries another
  store's lineage, the event it numbers did not commit its tip in this
  store, or its cursor record lacks the lineage or tip it was committed
  with (`unrecorded`). An unrecorded cursor can never be verified, so the
  engine treats it as one from a replaced history; a failed lookup is
  omitted evidence, never `unrecorded`. A cursor resumes only the history that
  numbered it ([ADR-0013](../adrs/0013-chain-event-streams.md) decision 8),
  so this trigger applies even when the replay contract matches, the next
  event is retained, and the tip block is still on the source's branch.
- `fence_diverged`: the active generation's recorded fence left the
  source's branch, and no retained transition leads from it back to the
  current branch.

An ordinary reorg is no trigger. While the source retains the transitions
from the active fence to the current branch, the writer follows them by
unwinding to the fork point.

The engine keeps reporting a trigger until a replacement is promoted. A
trigger beside a canonical store or an empty location is refused with
`REBUILD_REQUIRED` and `rebuild_on_fresh_path`. Beside a derived generation
that is not READY, or that B does not admit, it changes nothing, because
that generation is already being built or replaced.

With a trigger, readers keep serving the READY active generation, and the
writer replaces it side by side. Identity, network, the active journal,
and the active floor are checked first, as without a trigger. The trigger
grants readers only the header admission they already had, and every
serving check after it, such as the wallet's source binding, still runs.
The replacement then follows the rules above, with one difference: a
staged generation may have the active generation's schema.

- Without a staged generation, a binary built for exactly the active S
  replaces it at the active header, F included, even when B's own fresh
  header has a higher F. A replacement never changes which binaries the
  store admits. On RocksDB the writer builds a fresh store
  beside the active one (`replace_derived`). On PostgreSQL the writer
  requests a fresh generation and the owner stages it, as described under
  [Writer requests to the schema owner](#writer-requests-to-the-schema-owner).
- An unfinished staged generation at B is filled by its writer
  (`rebuild_derived`), and a PostgreSQL owner has no work.
- A READY staged generation at B is validated, caught up, or promoted on
  RocksDB as described below. On PostgreSQL it is refused with
  `retire_staged_generation`.
- A staged generation at the active S, below B, is an interrupted
  replacement and stale for B, whether or not the role observes the trigger
  or a request. A binary built for B replaces it at B's header through the
  ordinary path: on RocksDB by `rebuild_derived`, and on PostgreSQL by the
  owner's `prepare_rebuild`, with no writer request. B's readers wait.
  Beside an active generation that is not READY, the same stage is refused
  with `retire_staged_generation`.
- A staged generation at the active S whose F differs from the active F
  is refused with `retire_staged_generation`
  (`replacement_floor_differs`), unfinished or READY, because promoting it
  would change which binaries the store admits. A binary built for a
  schema above S replaces it as stale instead.
- A staged generation at the active S that can never become current is
  replaced by a fresh one at the active header, F included.
- A damaged staged generation, one below the active schema, or on
  PostgreSQL one already marked READY, refuses the writer and owner with
  `retire_staged_generation`.
- An older binary that the active floor admits never replaces newer data
  at its own lower schema. Its actor refuses with `run_rebuild_schema`
  for the active S, and the status document reports the work the active
  S's writer or owner would perform next.

In every case, readers keep serving the active generation. Like the rest
of header admission, this is planned 1.x behavior: no 0.x engine reports a
trigger or source evidence, and no 0.x runtime performs the work.

A staged generation's source evidence (`SourceEvidence`) is what the
derived writer validated against the canonical store in the same snapshot
as that generation. It records these facts:

- the stage cursor's history (`history`), which the engine always states:
  `verified` when the cursor carries the serving store's lineage and the
  event it numbers committed the cursor's tip there, and otherwise
  `lineage_differs`, `event_differs`, or `unrecorded`;
- the binding of the generation's recorded fence and replay contract:
  `matches`; `fence_reorganized`, when the fence left the source's branch
  in a reorg the writer can follow because the source retains every
  transition from the fence to the current branch and the generation keeps
  the undo data to unwind to the fork point; `fence_diverged`, when the
  fence left the branch and the generation cannot follow the source back,
  or is ahead of the source; `replay_contract_differs`; or
  `replay_stopped`, described below;
- the last source event the generation applied;
- the oldest event the source retains, which is never zero;
- optionally, the event that committed the source's tip
  (`source_tip_event`);
- the READY active generation's cursor (`active_cursor`): its own history
  verdict, the last event it applied in the history that numbered it, and,
  optionally, a `fence_order`. `at_or_ahead` and `behind` compare the
  staged fence with the active fence on the source's current branch.
  `active_off_branch` states that the active fence is not on the source's
  current branch, so no height on that branch orders it. The engine
  compares published positions: the block a generation's rows end at,
  which for a materialized-view generation partway through a multi-batch
  transition is the last block that transition applied, not the fence its
  cursor records;
- for a materialized-view generation, optionally, each generation's
  transition progress (`transition`, on the stage and on `active_cursor`):
  `finished` when the engine read no transition record in the same snapshot
  as the cursor, and `unfinished` when a record shows that the generation
  published rows of the event after its cursor. A wallet generation applies
  each event in one commit, so its engine reports no progress. The status
  document omits the field when the engine reported none;
- for a materialized-view stage beside a READY active generation,
  optionally, its consumer-history proof (`consumer_history`), described
  below. The status document omits the field when the engine reported
  none.

Event numbers compare only inside one history. The decision compares the
stage's applied event with the retained floor only when the stage's
history is `verified`. It compares the stage's applied event with the
active generation's only when the active cursor is `verified` too, and
then a strictly lower or higher event decides. When the active cursor
belongs to another history, only a fence order places the stage. A
`behind` fence order keeps any stage from switching, whatever the event
numbers say.

A level or later verified event places a wallet stage, because a wallet
cursor is its position. A materialized-view transition wider than one
replay batch publishes rows batch by batch and advances the cursor only
with its last batch, and one synthetic transition can span several events
([Materialized-view plane](materialized-view-plane.md#replay-and-coverage)),
so two view generations can publish positions their events do not order.
A materialized-view stage is therefore current only when it reports
`finished` itself, with or without a READY active generation; wherever it
would otherwise be current, a stage that reports no progress is `unknown`.
Beside a level verified view cursor, the stage is placed only by an
`at_or_ahead` fence order, or by the active generation's `finished`
progress. An `active_off_branch` fence order places it against the
source's tip, as below. An `unfinished` active generation leads the
stage, which is `behind_active`. Past a verified view cursor, the later
event places the stage only when the active generation reports
`finished`. Beside an `unfinished` or unreported active transition, whose
rows can lead its cursor past the stage's event, only an `at_or_ahead`
fence order, or `active_off_branch` with the source's tip, places it.
Without any of these the stage's position is `unknown`. A lower verified
event is always `behind_active`. For example, a replacement at event 50 of
a new history can be current beside an active generation at event 1000 of
the replaced one.

When that fence order is `active_off_branch`, the stage is placed against
the source's tip instead, whose event the serving history numbered like the
stage's own. Consider an active generation at block 105 of fork A, beside a
canonical store restored from block 100 and extended on fork B through
block 104. The replacement is current once it applied the event that
committed block 104B, although it is shorter than the abandoned fence, and
it catches up while it applied less. Without the source's tip, or with one
below the stage's own event, its position stays unknown, so divergence
alone never promotes a stage. A source tip changes nothing anywhere else:
an irrecoverable fork inside one history leaves the active cursor
`verified`, and the stage's later events already place it, except a view
stage past an active transition that is not `finished`, which the tip
places as above. The engine compares recorded
identifiers to reach these verdicts. It does no cryptographic work, and the
status document shows only the verdicts, never a lineage or a tip.

A materialized-view generation writes a terminal replay-stop marker when
its replay meets a transition it can never finish
([Materialized-view plane](materialized-view-plane.md#replay-and-coverage)).
Its cursor, fence, and replay contract can still match the source
afterwards, so the marker is a binding outcome of its own. For a
materialized-view stage, the engine reads the marker in the same snapshot
as the stage's cursor:

- When the marker is present, the binding is `replay_stopped`, whatever
  the fence and replay contract say.
- Every other binding means that the engine read the marker and found it
  absent.
- When the engine cannot read the marker, it omits the evidence.

A wallet generation has no replay-stop marker, so its engine never reports
`replay_stopped`.

Some view consumers follow their own event cursor instead of the shared
replay cursor, and keep rows after the canonical store prunes the events
they came from. The reorg-incident log keeps every incident it recorded
past chain-event retention
([Materialized-view plane](materialized-view-plane.md#bundled-consumers)).
A replacement view generation replays only the events the source still
retains, so it can lack incidents the READY active generation serves, which
no replay can rebuild, and its shared cursor says nothing about them. The
engine therefore compares the rows the active generation retains for each
such consumer with the stage's, in the same snapshot as both generations.

A verified shared cursor says nothing about the history of these consumers'
own cursors. For example, `reorg_incidents` can reach event 20 while shared
replay is at event 10. If the canonical store is then restored at event 10,
the shared cursor still verifies, but the incidents from events 11 to 20
belong to the abandoned history. The engine therefore verifies each such
consumer's cursor separately, in both generations.

A staged generation's history is `verified` only when its shared cursor and
every such consumer's cursor verify. Otherwise the engine reports the failing
verdict as the stage's, and the stage is replaced like any other stage from
another history, with or without a READY active generation.

When such a consumer's cursor in the active generation does not verify, the
rules below for an active cursor from another history
apply to that consumer, whatever the shared cursor's verdict, and the engine
never reports `covered` or `behind`. When a consumer's cursor verifies, the
engine also compares it in the two generations. It reports one of these:

- `covered`: the stage's own replay covers that history. Every row the
  active generation retains is in the stage, and each such cursor in the
  stage is at or past the active generation's.
- `transferred`: the stage holds a verified copy of every retained row its
  replay could not rebuild, and its replay brought each such consumer
  through the serving history up to the stage's position. Beside an active
  cursor verified in the serving history, each such cursor in the stage is
  also at or past the active generation's. Beside an active cursor from
  another history, the engine verifies only that the stage preserves every
  retained row. Each consumer keeps its own cursor in the serving history,
  and the engine neither copies nor compares event numbers from the old
  history. Across histories, the proof also requires row keys that name the
  history. A key that is only an event number can be overwritten when the
  serving history reaches that number. `reorg_incidents` has such a key, so
  its rows cannot be transferred across histories, and the engine reports
  `incomplete`.
- `behind`: such a cursor in the stage is behind the active generation's,
  and every row the stage lacks comes from an event the source still
  retains, so the stage's replay can still reach it.
- `stale`: the proof describes an earlier state of the active generation,
  which has since recorded rows or advanced such a cursor.
- `incomplete`: the stage lacks retained rows whose events the source no
  longer retains, so no replay rebuilds them.

Such a cursor need not be level with the stage's shared replay cursor: the
reorg-incident log can lead block replay. The proof compares what each
consumer holds, never the two cursors with each other. Replay rebuilds
only the history that numbered the active cursor, so beside an active
cursor from another history, such as a generation retired by
`source_history_replaced`, only `transferred` proves anything; `covered`
and `behind` count as no proof. Nothing transfers the history implicitly.
The engine omits the proof when it could not make the comparison. Only a
view stage beside a READY active generation needs it. A wallet engine
reports none, and the decision ignores one there.

The engine omits evidence it could not validate. A role that cannot read
the canonical store, such as a PostgreSQL schema owner, omits all of it.
Evidence describes only the pair it was validated against. The engine
reports it after both generations, and observing a staged generation,
even one with an identical header, or the active generation's readiness
discards evidence reported before it. Evidence reported without a staged
generation is dropped. A replacement request is a recorded fact instead,
and the decision keeps it even beside no staged generation
([Writer requests to the schema owner](#writer-requests-to-the-schema-owner)).
The decision classifies the evidence in this order:

| Standing | Condition |
| --- | --- |
| `replay_stopped` | The binding is `replay_stopped`. A stopped replay describes the stage itself, so it decides before any verdict on the source. |
| `lineage_differs`, `cursor_event_differs`, or `cursor_unrecorded` | The stage cursor's history is not `verified`. |
| `fence_diverged` or `replay_contract_differs` | The binding is `fence_diverged` or `replay_contract_differs`. |
| `cursor_exhausted` | The applied event is the largest event sequence, so the cursor cannot advance. |
| `cursor_expired` | The oldest retained event is above the applied event plus one. |
| `fence_reorganized` | The binding is `fence_reorganized`. |
| `transition_unfinished` | The stage reports `unfinished` transition progress: it is partway through a multi-batch view transition, whatever its position. |
| `behind_active` | The fence order is `behind`, the applied event is below the verified active cursor's, or a materialized-view active generation at the stage's verified event reports `unfinished` without an `at_or_ahead` or `active_off_branch` fence order. |
| `unknown` | No evidence, or evidence beside a READY active generation that omits its cursor, or whose cursor is from another history and has no fence order, or whose fence order is `active_off_branch` without a source tip at or above the applied event. For a materialized-view stage, also a stage at the active generation's verified event without an `at_or_ahead` or `active_off_branch` fence order and without the active generation's `finished` progress; a stage past it without that progress and without either fence order; and any stage that would otherwise be `current` but does not report `finished` itself. |
| `behind_source` | The fence order is `active_off_branch`, it decides the stage's position, and the applied event is below the source tip's. |
| `consumer_history_behind` | A materialized-view stage beside a READY active generation whose cursor is `verified`, that reports `finished` and would otherwise be `current`, whose `consumer_history` is `behind`. |
| `consumer_history_unproven` | A materialized-view stage beside a READY active generation that reports `finished` and would otherwise be `current`, whose `consumer_history` is missing, `stale`, or `incomplete`, or, when the active cursor is not `verified`, anything but `transferred`. |
| `current` | Every other case. A materialized-view stage is `current` only when it reports `finished`, and beside a READY active generation only with `consumer_history` `transferred`, or `covered` when the active cursor is `verified`. |

At exactly B, a stage whose standing is `replay_stopped`, `lineage_differs`,
`cursor_event_differs`, `cursor_unrecorded`, `fence_diverged`,
`replay_contract_differs`, `cursor_exhausted`, or `cursor_expired` can
never become current. A `replay_stopped` stage is replaced even when its
cursor, binding, and position all match. It is replaced by a fresh
generation at B's header,
or at the active header when the stage has the active S,
whether it is finished or not: on RocksDB by `replace_derived`, with its
rebuild requirements checked, and on PostgreSQL by the owner's
`prepare_rebuild`, which fences off the stale stage's writer, at the
target the writer requested. The active generation stays in place until the
replacement's switch, READY or unfinished, such as a first generation the
failed stage superseded. Only a READY active generation keeps serving the
readers it admits meanwhile; beside an unfinished one they wait. An older
binary that the stage's F admits is blocked on this replacement. Until a
request is recorded it reports the observed stage header as its target,
its identity, network, and S unchanged and its F raised to a READY active
generation's F when that is higher, because B's writer never builds below
the published F. That target is provisional: it describes the stage, not
the header B's writer will build. Only the published F is a minimum for
that writer's F, which can be below the stage's. For example, a schema-3
binary beside a READY S2/F2 active generation and a failed S4/F1 stage
reports S4/F2, and beside a READY S2/F1 active generation and a failed
S4/F3 stage it reports S4/F3, while a schema-4 writer whose fresh F is 1
builds S4/F1. On PostgreSQL, once a request that fits the pair is
recorded, the blocked binary reports that request's exact target, like
every role.

On PostgreSQL the owner cannot read that evidence, so the writer requests
the fresh generation as described under
[Writer requests to the schema owner](#writer-requests-to-the-schema-owner).

Otherwise an unfinished stage resumes, because its writer validates the
source as it builds and again at the switch. That includes a
`fence_reorganized` stage, whose writer follows the reorg as the active
generation's writer does. A READY RocksDB stage at B
switches only on evidence:

- `unknown` or `consumer_history_unproven`: the writer performs
  `check_staged_source`, which records evidence and switches nothing. A
  view stage whose history is `incomplete`, or that replaces a generation
  from another history without a `transferred` proof, therefore stays
  unpromoted while the READY active generation keeps serving, and is
  never replaced for that alone, because a fresh generation would replay
  the same retained events. No work transfers that history yet, so such
  a stage is promoted only once its engine reports a verified transfer.
- `behind_active`, `behind_source`, `fence_reorganized`,
  `transition_unfinished`, or `consumer_history_behind`: the writer
  performs `catch_up_derived`, because switching would move readers
  backwards, serve a position the source has already passed, serve a
  branch the source abandoned, serve a view transition partway through,
  or drop consumer history the stage can still replay. A reorganized stage is unwound to the fork
  point first, and it catches up even when its applied event is level with
  or past the active generation's, or no active generation is READY,
  because until it follows the reorg it has no position on the current
  branch. A stage partway through a transition finishes it first, under
  the same rule, and its position is then checked again.
- `current`: the writer performs `promote_derived`, and revalidates under
  exclusivity before it switches.

All three read the canonical store. An actor that has not observed it gets
`CheckInputs`, and one that lacks it refuses with `UPGRADE_INPUT_MISSING`.
None reserves rebuild space. An older binary that a READY stage's floor
admits is blocked on the same work its standing names, or on
`replace_derived` for a stage that can never become current, and never on a
promotion its evidence does not allow.

#### Writer requests to the schema owner

On PostgreSQL only the derived writer reads the canonical source, so only
it observes a trigger or a staged generation's source evidence. The schema
owner never reads either. When one of them requires a fresh generation that
only the owner can stage, the two hand off through a replacement request
(`ReplacementRequest`) on the active-generation pointer:

1. The writer performs `request_replacement`. In one atomic `UPDATE` of
   the pointer, guarded by its current fence, the assessed pair, and the
   absence of a recorded request, it records exactly the request its work
   carries: the target
   header the owner stages, identity, network, S, and F, and the reason.
   The target is the active header, F included, when the replacement has
   the active S, and the writer's own fresh header, with F raised to a
   READY active F above it, when it replaces a newer stage at the
   writer's S. The reason is `staged_source`, with
   the standing that rules the stage out, whenever a staged generation can
   never become current, even while the writer also observes a trigger.
   It is `rebuild_trigger`, with the trigger, when a trigger retires the
   READY active generation and no stage exists. A newer stage's request
   therefore never retires the active generation that older binaries
   still serve.
   The owner has no work until then and gets `NoOwnerWork`. Readers keep
   serving a READY active generation the request retires, and otherwise
   wait.
2. The engine reports the request to every role beside the pair it was
   recorded against. The owner performs `prepare_rebuild` at exactly the
   recorded target, and the writer waits instead of requesting again. The
   owner never recomputes the header from its own binary: a writer and an
   owner built for the same S may declare different F, and the store gets
   the F the writer asked for.
3. The owner's pointer update stages the fresh generation and clears the
   request in the same transaction. It commits only while the pointer
   still names the pair and records exactly the request the owner
   observed; otherwise it changes nothing and the owner assesses again. The writer then fills the fresh stage
   with `rebuild_derived`. A later trigger or failed source check on that
   stage starts a new request, bound to the new pair.

A `rebuild_trigger` request retires the READY active generation it was
recorded beside, as the trigger does for the writer. A `staged_source`
request names only the stage, so it retires the active generation only when
the stage has the active schema, which exists only to replace it. Beside a
newer stage with a valid header, such as a newer binary's upgrade, the
active generation keeps opening for the writer, owner, and readers of every
binary it admits, and only an owner built for the stage's schema acts on
the request. No newer binary can claim any other `staged_source` request,
so the binaries the READY active generation admits settle it. Beside no
stage at all the request is an orphan, and they refuse it as described
below. Their readers keep serving, and no owner stages on such a request.

Whenever a trigger or a request retires the READY active generation beside
a stage, the decision validates the stage before it weighs the request,
because retiring the stage also ends every request bound to it. A stage
with no valid header, an unexpected journal, an unreadable readiness
record, a schema below the active S, or, at the active S, an F that
differs from the active F, is refused with `retire_staged_generation` for
that stage. The remedy is the same whether a trigger, a request, or both
retire the active generation, and whether or not the request fits. For
example, beside a READY S2/F2 active generation and an S2/F1 stage, a
`staged_source` request for S2/F1 leaves the schema-2 writer and owner
refusing with `replacement_floor_differs`, as a trigger alone would, and a
`rebuild_trigger` request beside a stage with no header, or below the
active S, refuses on the stage rather than as `trigger_beside_stage`.
Beside a valid stage the request is then checked against it, as described
below.

A request beside an unfinished active generation and no staged generation
is never recorded by any release. The decision refuses it before the
first population starts, as `staged_source_without_stage`,
`trigger_beside_unfinished`, or `foreign_target`, so the writer never
populates a generation that the request would retire the moment it is
marked READY. Readers, who have nothing to serve yet, refuse with the same
reason. A binary newer than that generation still supersedes it through the
ordinary path, and a newer staged generation beside it still decides as
usual.
A binary newer than a same-schema stage replaces it through the ordinary
path without a request, so no writer requests across versions. Observing
the active generation's readiness discards a request reported before it,
as it discards evidence. The decision never drops any other request the
engine reports, an orphan included.

Before anything honors a request, the decision checks its target against
the pair it is bound to. The target must name the store's identity and
network. A `rebuild_trigger` request must be recorded beside a READY
active generation and no staged generation, and target exactly the active
header, F included. A
`staged_source` request must be recorded beside a staged generation. Beside
a stage at the active S it must target exactly the active header, and
beside a newer stage it must target that stage's S, at any F that is not
below a READY active F. No release records a request that fails these
checks, so nothing honors one. The writer and owner that would act on it
refuse with `REBUILD_REQUIRED` and `clear_replacement_request`, also when
the writer observes a trigger, and the refusal names the defect:
`foreign_target`, `trigger_beside_stage`, `trigger_beside_unfinished`,
`staged_source_without_stage`, `schema_differs`, `floor_differs`, or
`floor_below_active`. Readers of a READY active generation that admits them keep
serving it. A request on a newer stage never concerns the binaries the
active generation serves, so they keep opening it whether or not the
request fits. A binary newer than both generations replaces them through
the ordinary path, which clears the request.

A request is not evidence. It never changes `staged_standing`, never admits
or promotes a generation, and grants the owner no access to the source. A
request beside a canonical store or an empty location is refused with
`REBUILD_REQUIRED` and `rebuild_on_fresh_path`. RocksDB writers stage their
own replacements, so a RocksDB engine never records one and the decision
ignores one there. Like the rest of header admission, this is planned 1.x
behavior: no 0.x engine records or reports a request.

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

**PostgreSQL.** The schema owner runs `zinder migrate apply` with
`storage.postgres.migrate_url` or `migrate_url_path`. It upgrades the
canonical store first and then, in a deployment that
[keeps a wallet on PostgreSQL](#inspecting-with-zinder-migrate), the wallet
schema, and prints one line for each. Every transaction assumes the role
that owns that schema's `store_header`, so the migrate role is a member of
the canonical owner role and, in such a deployment, of the wallet's
`SchemaOwner`. Every transaction also turns `row_security` off for itself. A
row-level security policy that would filter the owner's rows, as under
`FORCE ROW LEVEL SECURITY`, therefore fails the statement and the step,
which never counts or copies a filtered subset. Remove the policy, or stop
forcing it on the owner, and run the command again. The canonical store's
step runs this way:

1. In one transaction, end the canonical and mempool writer leases, lock
   `store_header`, insert the step's `schema_migrations` row, create the
   table, and make its grants equal the source table's: it revokes whatever
   the owner's default privileges granted on the new table, then repeats
   each of the source table's grants, with its grant option. From that
   commit, writers of the earlier release cannot commit, and its readers
   stop serving.
2. Copy the rows in batches. Each batch commits with its progress in the
   ledger.
3. In one transaction, check the row count, finish the ledger row, and record
   the new schema in `store_header`.

A wallet step runs in `wallet.postgres.schema` with the wallet's own header,
ledger, and writer fence, and the same three transactions:

1. In one transaction, end the projector's term in `wallet_writer_fence`,
   lock `store_header`, insert the step's `schema_migrations` row, create the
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
   `store_header` last.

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
`MIGRATION_REQUIRED` or `MIGRATION_IN_PROGRESS`, and looks again every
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

`zinder migrate status` and `zinder migrate plan` print this decision in the
inspector role: for the canonical store, and also for the wallet schema in a
deployment that keeps a wallet on PostgreSQL. Every `zinder` binary includes them,
and the release archive check fails one that does not.

```bash
zinder migrate status --json --config zinder.toml
zinder migrate plan --data-dir /var/lib/zinder
```

Both commands load configuration the same way as `zinder index`: `--config`,
then `ZINDER_*` variables, then `--data-dir`. They need `network.name` and the
store location, and nothing else.

All three `zinder migrate` commands decide whether the deployment keeps a
wallet on PostgreSQL as the supervisor does. The profile is `--preset`, else
`deployment.profile`, else `wallet`, and on PostgreSQL only the `wallet`
profile runs the projector and reads the wallet schema. Under `light-wallet`
or `explorer`, no command resolves `wallet.postgres.*`, connects to the
wallet schema, or reports it, so the canonical schema may carry any name,
including the wallet schema's default, and the migrate role needs only the
canonical owner role. Pass `--preset` wherever `zinder index` gets it.

- On RocksDB they inspect `storage.path`, or `<data_dir>/canonical`, through
  `RocksDbCanonicalStore::observe_schema`, which reads the
  [header file](#rocksdb-header-file) and never opens the database.
- On PostgreSQL they connect only through `storage.postgres.read_url*`, with the
  configured schema and TLS settings, and call `inspect_canonical_store`. They
  never use `storage.postgres.write_url*` or `storage.postgres.migrate_url*`. A missing
  schema needs no grant. An existing schema, even an empty one, needs
  `USAGE` for the reader role. Beyond that, the role needs `SELECT` only on
  the metadata tables inspection reads: `store_header` when it is an ordinary
  table with the header columns and no inheriting or partition child, and
  `schema_migrations` when that header is canonical and the ledger is such a
  table with the ledger columns. The catalogs and `pg_locks`, which
  inspection also reads, need no grant. No row-level security policy on a
  table it reads may apply to the role, as
  [PostgreSQL schema admission inspection](#postgresql-schema-admission-inspection)
  describes. Without them the read fails: the command exits 1 with nothing on
  stdout, and never reports the schema as empty or open. A schema dropped
  after inspection's snapshot is a concurrent change, never a denied grant.
- Under the `wallet` profile on PostgreSQL they then inspect
  `wallet.postgres.schema` the same way,
  through `wallet.postgres.read_url*`, or
  `storage.postgres.read_url*` when the wallet has none. The same grant rules
  apply to that schema. A wallet schema that does not exist yet reads as
  empty and needs no grant. Neither command inspects a RocksDB wallet
  store.

Neither command creates, repairs, or migrates a store, and neither contacts
the node. Neither takes a RocksDB store's exclusive lock or the PostgreSQL
writer lease. On PostgreSQL, inspection holds a transaction-scoped
`ACCESS SHARE` lock on each metadata table it reads. That lock conflicts
only with `ACCESS EXCLUSIVE`, which commands such as `DROP TABLE`,
`TRUNCATE`, and most `ALTER TABLE` forms take. Inspection waits for such a
command in progress on the table, and such a command issued during
inspection waits until inspection ends. A transient read failure is
retried twice: on RocksDB, a failure that `is_transient_read_failure`
reports; on PostgreSQL, a connection failure, which includes the client
read deadline `ReadDeadlineElapsed`. Each retry is a fresh inspection call.
When a metadata table, a column it reads, or its schema was dropped,
renamed, replaced, or rewritten after the snapshot, inspection itself
retries once with a fresh snapshot if its statement-timeout budget allows.
If that retry also fails, or no budget remains, the command exits 1 with the
serialization failure. A query cancellation (SQLSTATE `57014`), such as a
statement timeout, and a deadlock with a concurrent schema change (SQLSTATE
`40P01`) are not connection failures, so the command never retries them
and exits 1. Running the command again is safe after any of these. No
deployment runs an owner job yet, so a PostgreSQL report names the
`owner_command` actor.

`status --json` prints the status document above for the canonical store,
unchanged and in its key order. Where the deployment keeps a wallet on
PostgreSQL, the document has one more member, `wallet`, last: the wallet
schema's status document, with the same keys and `"identity": "wallet"`. No
other document has a `wallet` member.
`status` prints a short text summary, and `plan` its plan; with a wallet on
PostgreSQL each prints the canonical store's block, an empty line, and the
wallet schema's block. `apply` prints `Upgraded the canonical store to schema N.` or
`The canonical store needs no upgrade.`, and then, with a wallet on
PostgreSQL, the same line for `the wallet schema`. When the canonical upgrade
fails, `apply` exits before it touches the wallet. Both text forms describe only
whether this candidate binary admits the store's schema. A `Scope` line in
each says so, and says that inspection checks neither the store's inventory
nor runtime readiness. The readiness effect in `plan` follows that scope:

- An `open` outcome reads `schema admitted`, never ready, because a store
  with a valid header can still lack the data a role needs.
- A `pending`, `blocked`, or `refused` outcome reads `not admitted` by this
  candidate binary.

Both text forms print the
`target` schema and compatibility floor of any pending or blocked work, and
name the next actor; a RocksDB writer is named for the store it writes, so
derived work never names the canonical writer. `plan` adds the steps, the
readiness effect, downtime and space estimates, node use, and rollback
limits. The text is derived from the same document. Both text forms
label a recorded journal `blocking` or `online`, and print the refusal's
detail, such as the rebuild or journal cause, the minimum schema, or the
schema whose writer or owner can finish a rebuild, a replacement, or an
interrupted promotion. They print one line for each unmet requirement, with
the reserved and available bytes or the missing inputs. A journal conflict names the recorded class, so a step this
binary declares with another class, or an online step that changes the
floor, reads as such.

Both text forms also print the derived-generation keys when the document
carries them, although a canonical store has none, so inspection always
reports them as `null`:

- `rebuild_trigger` as a `Trigger` line naming the observed trigger,
  including `source_history_replaced` and `fence_diverged`.
- `staged` as a `Staged` line, and an unusable stage's cause, including a
  replacement whose floor differs from the active generation's and a newer
  stage whose floor is below the READY active floor
  (`staged_floor_below_active`).
- `staged_source` and `staged_standing` as one `Evidence` line: the stage
  cursor's history verdict, the binding, the applied and oldest retained
  events, the event that committed the source's tip, the active cursor's
  history verdict, applied event, and fence order, and what the standing
  permits, including `behind_source`, `fence_reorganized`,
  `transition_unfinished`, and the history standings. A `fence_diverged`
  binding reads as a fence the stage cannot follow back, and a
  `fence_reorganized` one as a fence on a branch the source abandoned in a
  reorg the writer can follow. The `at_or_ahead` and `behind` fence orders
  read as the stage's published position against the active one. Each
  cursor's `transition` progress follows its applied event only where the
  document carries it: `finished` reads as rows that stop at the cursor,
  and `unfinished` as rows that lead it into the next event. The `current`
  meaning says that a materialized-view stage also needs its own finished
  transition and, level with or past the verified active cursor, the
  active generation's finished transition, a published position at or
  ahead, or the source's tip when the active fence left the source's
  branch, and the
  `behind_active` meaning includes a level active generation partway
  through a transition. Without evidence it
  reads `none observed` with the `unknown` standing, on which nothing
  switches.
- `replacement_request` as a `Request` line naming the exact target the
  writer recorded, with its identity, network, schema, and floor, and the
  trigger or standing.
- `proposed_replacement_request` as a separate `Proposed` line, marked not
  yet recorded, naming the target and the trigger or standing that the
  pending or blocked `request_replacement` would record, and whether it
  replaces the active or the staged generation.
- `serving` as a `Serving` line. `plan` then adds to the readiness effect
  that readers keep serving that READY generation until a replacement is
  promoted, and reports no downtime for the readers it admits.

The `Work` line describes every derived work, including `replace_derived`,
which builds at the reported target rather than at the replaced
generation's header, `check_staged_source`, `catch_up_derived`, and `request_replacement`, and
says that `promote_derived` switches only on current evidence the writer
revalidates under exclusivity, and that `catch_up_derived` extends a stage
behind the active generation, or behind the source's tip when the active
fence left the source's branch. For a `transition_unfinished` stage, the
line says that `catch_up_derived` first finishes the stage's view
transition, then checks its position again. For a `fence_reorganized` stage, the line
says that the writer unwinds the stage to the fork point and follows the
source's current branch: `catch_up_derived` for a READY stage, and
`rebuild_derived` at the stage's schema for an unfinished one, which the
writer resumes. A `rebuild_derived` target above the stage's schema comes
from a newer binary. That binary builds a fresh generation that supersedes
the stage, READY or unfinished, so the line says it rebuilds and resumes
nothing. A `fence_diverged` stage is replaced instead.

For `request_replacement`, and for an owner's `prepare_rebuild` on a
recorded request, a `Handoff` line describes the exchange:

- For `request_replacement`, the source-blind owner has no work until the
  writer records the request, and then stages exactly the recorded target.
- For `prepare_rebuild` at a target schema no higher than the active or
  the staged schema, the owner stages exactly the recorded target, even
  when its own release declares another floor, and the writer waits.
- For `prepare_rebuild` at a target schema above both the active and the
  staged schema, the ordinary upgrade of a newer binary supersedes the
  stale request, and the line names the target the request recorded. This
  holds even when a foreign or malformed request names the same schema and
  floor as the upgrade, because the owner never honors such a request.

When a binary older than the active generation is blocked on a trigger with no
staged generation, the reason names the active generation as the one being
replaced. A binary blocked on `request_replacement` names the generation its
proposed request replaces, so a trigger beside a newer stage that can never
become current names the staged generation. Such a binary, and an older
RocksDB writer blocked on `replace_derived` of a newer stage, reports the
observed stage header as `target`, its floor raised to a READY active
generation's floor. That floor is provisional: the writer built for the
stage's schema may declare another floor, which it raises to the READY
active floor, so only the active floor bounds it, and the stage's own floor
can be above or below it. The `Target` and `Proposed` lines therefore name
only the schema and, when the active generation is READY, that bound. The
`Target` line also gives the provisional target's floor and the floor the
stage's own header records.
Once the writer has recorded its request, a binary blocked on the owner's
`prepare_rebuild` reports the recorded target exactly, floor included,
because the owner stages that header.

A request that does not fit the pair it is bound to prints a `Reason` line
naming its defect: `foreign_target`, `trigger_beside_stage`,
`schema_differs`, `floor_differs`, or `floor_below_active`. The `Remedy`
line says that the schema owner clears the request, which changes no
generation. The `Request` line still shows the recorded target. When the
request would retire the READY active generation, the `Serving` line names
it; a request on a newer stage never does.

`plan` labels each step `blocking` or `online` with its own elapsed
estimate. An online step lets readers that hold an admission at its own
source schema keep serving, and other readers built for its floor or later
wait. A reader that waited through an earlier step, or missed the
journal-free gap before this one, waits through it too. A blocking step
makes readers built for its floor or later wait, and one that raises the
floor refuses readers built below it once it is recorded.

`plan` prints the plan's `downtime_seconds` as an upper bound on how long
the steps interrupt readers already admitted at the plan's source and built
for the target's compatibility floor or later. The bound counts only the
steps' own elapsed times, a resumed step's in full rather than the
remainder its progress suggests. It excludes scheduling, retries,
reassessment, and delays between steps. It is unknown when a counted step
is unmeasured or the total overflows. Only a plan of one online step reports
no interruption; a blocking step measured at zero seconds prints a bound of
zero seconds. A resumed plan is bounded from the header its journal was
recorded on. A reader admitted at the source is built for a schema from the
source floor through the source schema. When the target raises the floor,
`plan` says that readers built below the target floor are refused once a
step raising the floor above theirs is recorded, and serve again only
through a compatible binary. When the target floor is above the source
schema, no admitted reader can return, so `plan` prints that no bound
applies instead of the number; `status --json` still carries
`downtime_seconds`. New opens built for the target floor or later wait
through every step.

When another release must finish a recorded step, `plan` describes that
step alone, because this binary knows neither its elapsed time nor any
later step. For an online step it names the source schema at which readers
holding an admission keep serving. For a blocking step it says that readers
built for the step's floor or later wait, and, when the step raised the
floor, that readers built below it are already refused. New opens built
for the step's floor or later wait at least until the step finishes.

Space is the conservative reservation the actor must have free before it
starts, the sum of the measured upper bounds, so the work may use less;
when a step is unmeasured, `plan` prints the measured part the actor still
reserves. `check_staged_source`, `catch_up_derived`, and `promote_derived`
reserve no space. `check_staged_source` and `promote_derived` read only the
canonical store, and `catch_up_derived` reads the rebuild's sources.
On a PostgreSQL derived store, `initialize`, `prepare_rebuild`, and
`request_replacement` reserve nothing themselves; `plan` attributes the
rebuild's reservation to the derived writer, which reserves it later,
before it rebuilds. An unmeasured estimate prints as unknown. When every
step is measured but the bounds sum past `u64::MAX`, the plan's space is
`null`, and `plan` prints it as unknown with the exact sum the actor still
reserves. An `INSUFFICIENT_SPACE` reservation reported as `u64::MAX` prints
as at least that many bytes. Node use comes from the plan's steps or a rebuild's sources. It is not applicable when
neither runs, and unknown for a recorded step, whose inputs only the release
that started it declares. Both commands exit 0 whenever they print an
assessment, whatever its outcome. They exit 1, print nothing on stdout, and
name the failure on stderr when configuration is invalid or the store cannot
be read. A blank or `[REDACTED]` `storage.data_dir`, from `--data-dir` or
configuration, is refused on either engine before any connection, and so is
such a `storage.path` before RocksDB is read. Connection URLs and passwords
never appear in either output.

This build's support is the 1.x baseline: schema 1 with no steps. A
PostgreSQL schema, and a RocksDB store built before the header file existed,
report `unrecognized` with `REBUILD_REQUIRED` and name no command.

For `rebuild_on_fresh_path`, the `Remedy` line of both text forms names the
empty location that this candidate binary needs:

- On PostgreSQL, set `storage.postgres.schema` to a schema that is absent or
  empty. A wallet store uses `wallet.postgres.schema` instead.
- On RocksDB, set `storage.path`, or the `storage.data_dir` whose
  `canonical` subdirectory the store uses, to a location that is absent or
  empty. A wallet store uses `wallet.path` or the `wallet` subdirectory
  instead.

The line also says that the existing store stays untouched. An empty PostgreSQL schema reports the 1.x initialization by the
schema owner, and the text says that the owner runs nothing yet, because the
PostgreSQL writer still provisions an empty schema itself.

## Checkpoints

A state bundle binds a canonical and a wallet checkpoint at one chain event,
because independently timed copies can describe different chain states.
A private recovery archive binds every payload file to that bundle.
[Private backups](../runbooks/private-backups.md) describes how to verify and restore it.

Each of these artifacts and the signed edge snapshot has a read-only
inspection: `StateBundleManifest::inspect`, `inspect_private_backup`, and
`EdgeSnapshotManifest::inspect`. A bare state bundle is unattested: no outer
record authenticates its manifest bytes, so its inspection reports what those
bytes record without proving where they came from. A backup and an edge
snapshot are authenticated before anything is reported.
An edge snapshot needs a trusted signature over its exact bytes. A publisher
signs the format identifier, a NUL byte, and those bytes, so inspection checks
the lengths, reads only the `format` field of the manifest's JSON object, and
checks the signature under that format. The format must be
`zinder-edge-snapshot.v` and a decimal version of one to ten ASCII digits,
either `0` alone or with no leading zero, so every version has one spelling;
any other identifier is refused. This release decodes only `v1`; a correctly
signed manifest in any other format, `v0` included, is reported by its format
string and never decoded or admitted. A backup's outer manifest
needs its retained SHA-256, and its outer fields are checked first, as
verification checks them. The backup inspection then reads the inner
state-bundle manifest once, as a regular file that is neither a symlink nor a
hard link, and checks those bytes against the SHA-256 the outer manifest
commits before decoding them. Every inner fact and refusal comes from those
same bytes. The inner fields and the archive's top-level entries are checked
once, and the backup reports that one result: unless the outer manifest is
refused first, an inner refusal is the backup's refusal, and an admitted inner
manifest is the one bound to the outer manifest and the sidecar. An entry that
changes after that check is not seen, so the two reports never disagree,
though they need not match a later read. When the outer manifest is refused
and the inner one cannot be read, authenticated, or decoded, inspection
reports the outer refusal and no inner facts. When no earlier check refuses the backup, inspection reads the
canonical construction-manifest sidecar once, under the same file rules and
the sidecar's 64 MiB limit. On Unix, a backup inspection and a bare
bundle read or inspection each open their root once and hold it open until
they return. The root's parent is resolved first, following any symlink
among the ancestors, such as a symlinked temporary directory, so the
ancestors are trusted. Only the path's spelling is checked before that, and
the root's own name is then opened beneath the resolved parent without
following it: relative to a path-only (`O_PATH`) handle on Linux, Android,
and FreeBSD, and through the resolved parent's path on other Unix systems.
The parent therefore needs only search permission, so a root beneath another
user's `0711` directory can be read, while the root itself must be readable.
A root that is a symlink, dangling or not, or any other non-directory is
refused as an unsafe path whatever separators end its name, as is a symlink
that replaced the root after its parent was resolved. A missing root is an
I/O error. Backup verification and restore admit the archive path through
the same open before they read or write anything, then read the archive by
its canonical path, which is why the archive must stay immutable while they
run. Both backup manifests are checked and opened
relative to the archive handle, the checkpoint directories and top-level
entries are checked through it, and the checkpoint directory holding the
sidecar is opened relative to it, so renaming or replacing the archive path
during inspection cannot redirect a read or mix two directories into one
report. Inspection checks the sidecar's domain-separated SHA-256 against the
digest the inner manifest commits before decoding those
bytes, so a sidecar other than the committed one is refused on its digest
whatever it holds. Verification decodes the sidecar before comparing digests,
so it can refuse the same sidecar as undecodable. Decoding refuses sidecar
bytes past the 64 MiB limit before parsing them, wherever they came from.
Each state-bundle report names its attestation: unattested for a bare bundle,
or bound to the retained outer SHA-256 inside a backup. Either covers the
manifest bytes, never the payload.

Backup inspection requires exactly one link for the outer manifest, the inner
state-bundle manifest, and the construction sidecar. On non-Unix platforms,
the hard-link check fails before inspection can open the outer manifest.
Verification uses a separate reader for the construction sidecar and checks
for hard links during the payload walk.

Backup inspection and the standalone state-bundle reader check for a regular
file within the byte limit before opening it and check the opened file again
before allocating the read buffer. On Unix they use `O_NOFOLLOW` and
`O_NONBLOCK` to reject a swapped symlink or FIFO without waiting for a
writer. On Unix the standalone reader also holds the bundle directory open
from the manifest read through the checkpoint and top-level entry checks.
`StateBundleManifest::read` and `StateBundleManifest::inspect` do not
check link counts. On non-Unix platforms their ordinary read-only open can
follow a symlink substituted after the first check. Keep the artifact under
exclusive control throughout the read.

Inspection then reads the artifact's format before the rest of the manifest,
from the manifest's top-level JSON object. A manifest that is not an object,
such as a positional array, is refused as undecodable whatever version it
holds. Admission decodes only that object too: edge snapshot verification and
bootstrap, backup verification and restore, and a state-bundle read refuse a
manifest that is not an object as undecodable, even a complete array of every
field in order, so admission and inspection agree. The signature or trusted
SHA-256 is checked first, so bytes that fail it are refused on it, and a
refused backup restore writes nothing. Zinder writes every manifest as an
object, so the artifacts it emitted stay readable.
A state bundle or backup in a format this release cannot decode is reported by
its identifier and version number. An edge snapshot names its format with one
string and is reported by that string. Neither report orders the format
against the current one, because numbers from before and after a format reset
can coincide.

A decoded manifest reports three facts separately:

- the artifact format;
- the schema of each store it captured;
- the canonical binding: network, checkpoint identity, replay contract, and
  sequence digest. A state bundle reports its recorded network name exactly,
  even an unknown spelling that has no typed network or a bundle refused
  for an earlier reason. A bundle has the current replay contract only when its
  canonical contract identity, replay format, block digest version, and
  every sequence digest version it records (fence, canonical settled, and
  wallet source) match this release. Inspection reports each of those
  versions. An edge snapshot names its boundary by
  height and block hash in canonical store byte order.

An edge snapshot records no replay contract or sequence digest. Its canonical
schema fixes both. Inspection also returns the first refusal that the
manifest checks give: the manifest fields, the bindings between manifests,
and the artifact's top-level entries. No refusal does not admit the artifact.
Inspection does not check payload bytes, the receiving deployment's
configuration, or cold admission of either database, and a bare state bundle
has no outer attestation. Inspection never opens a checkpoint database, walks
or copies a payload, or changes the artifact. No conversion between artifact formats
exists, so an artifact that records another format or schema is refused,
never converted.

## PostgreSQL engine

With `storage.engine = "postgres"`, the `zinder-postgres` crate stores
canonical and mempool data in PostgreSQL, and settled segments in the
deployment's `SegmentBlobStore`. One fenced `zinder index` writer commits, and
stateless `light-wallet` and canonical Explorer readers serve from the
database and the segment store. The store's
[header](#postgresql-runtime-admission) decides whether a role opens it.
The required `canonical_writer_reorg_halt` table keeps a deep-fork halt
across a writer restart or lease takeover. A missing table refuses the open.
The schema owner grants the writer `SELECT`, `INSERT`, and `UPDATE` on this
table and grants each reader `SELECT`.

Constructing a store creates its tables, header, and ledger when the schema
is missing or empty. `render_schema_ddl` gives an operator the same
statements to run as the schema owner, so the writer role needs no `CREATE`
privilege. The statements fail on a schema that already has any of the
tables, so an existing store never gains a header. Opening a constructed
store runs no DDL.

A schema without a header, which includes every one created by a 0.x
release, is refused with `REBUILD_REQUIRED`. Build a fresh PostgreSQL
canonical store and any dependent projections in a new schema. Keep the
previous schema, segment blobs, and projections together for rollback.
Schedule downtime to drain traffic, switch the writer and readers together,
and check readiness before restoring traffic. Roll back by switching all
roles to the previous binaries and their matching stores.

[Stateless readers on PostgreSQL](../runbooks/deploying.md#stateless-readers-on-postgresql)
describes the deployment.

`zinder-bench` also has a PostgreSQL benchmark arm, which builds canonical
and wallet data on PostgreSQL to compare it with RocksDB on the same captured
corpus. The [storage benchmark environment](../../deploy/storage-benchmark.md)
and `deploy/bench/docker-compose.storage-benchmark.yml` run it.

The displaced-block summary stores coinbase outputs in a single ordered list
of output indices, amounts, and tagged locks. Each lock carries the script
bytes or the post-quantum format, scheme, and commitment.

### PostgreSQL schema admission inspection

`inspect_canonical_store(&PostgresPoolConfig)` and
`PostgresProbePool::inspect_canonical_store()` report a canonical schema as a
`StoreObservation` for [header admission](#header-admission).
`canonical_schema_support()` gives this binary's support: the 1.x baseline,
with no steps. Every canonical open and refresh runs the same inspection, as
[runtime admission](#postgresql-runtime-admission) describes. The tables
below are the shape that creating a store gives them and that inspection
reads.

Inspection runs in one repeatable-read, read-only transaction. It reads the
system catalogs, the header table, and the ledger. It never takes the writer
lease, runs DDL, writes a row, or reads writer control records. Before its
first query, the transaction sets `search_path` to `pg_catalog, pg_temp`, and
`row_security` and `quote_all_identifiers` off, for itself only. No table,
function, or operator in the role's path or the session's temporary schema can
stand in for a catalog, a row-level security policy cannot hide a header or
ledger row, and column types compare by their unquoted names. The settings end
with the transaction, so they hold behind a transaction-pooling PgBouncer and
never reach the next user of the connection.

DDL is not MVCC-safe. A statement resolves schema, table, and column names
against the current catalog and reads the storage there now. A snapshot
taken before a `TRUNCATE`, a rewriting `ALTER TABLE`, a table renamed away
and replaced, a column renamed or retyped without a rewrite, or a renamed
schema commits could read an empty table, a replacement table, or another
column under the snapshot's name. Inspection learns the table names from its
own snapshot, so it cannot lock them first. It records each table's OID,
`relfilenode`, and each read column's `attnum` and type in the snapshot.
Immediately before it reads a table, it takes an `ACCESS SHARE` lock on that
table alone. That lock conflicts only with `ACCESS EXCLUSIVE`, which
`TRUNCATE`, a table rewrite, a rename or retype of the table or a column, a
dropped column or table, and a changed generation expression all take. The
lock waits for such an operation in progress and blocks new ones, so the
table's storage and read columns cannot change until inspection ends.
Operations that take a weaker lock or none, such as `CREATE INDEX` or a
grant, still proceed. It then checks the current catalog: the qualified name still resolves to
the snapshot's OID, that relation still has the snapshot's `relfilenode`,
which `ALTER TABLE ... SET LOGGED` and `SET UNLOGGED` also replace,
each column the snapshot found still has its name at its `attnum`, and each
name still resolves to the snapshot's type.

`ALTER SCHEMA ... RENAME` takes no lock on the tables, so a schema can be
renamed, replaced, and renamed back between those checks and the read.
PostgreSQL keeps every relation lock a statement takes until the transaction
ends, and a statement locks each relation its names resolve to while it is
parsed, planned, or replanned, before it runs. After the check, and again
after every read that completes, inspection requires its transaction to
hold relation locks only on catalogs and on the metadata tables it has
checked, with their indexes and TOAST tables. The check after the read is
the guarantee: it is a statement of its own, so it runs whatever plan the
read got, and a read whose name led to any other relation fails the
attempt, even when it returned no row or the name leads back by then. An
index created on a metadata table after the snapshot fails the check the
same way. The row description of a read does not serve as this proof: a
computed column names no table, and the client does not expose it when the
read returns no row.

The read also carries the requirement inside itself, as a subquery in its
`WHERE` clause that refers to nothing the read scans, so that another
relation's rows are not read in the first place. PostgreSQL does not
promise where it runs such a subquery. On PostgreSQL 17 and 18, the planner
places it in these single-table reads as an `InitPlan` that a `One-Time
Filter` above the scan evaluates before the scan begins, so the scan of
another relation never starts and none of the read's casts or functions
runs over its rows. A test checks that no replacement table is scanned on
each supported version. Inspection does not depend on that placement for
its result, only for not reading the rows.

Neither proof can run before PostgreSQL parses and plans the read against
the relation its name leads to at that moment, and SQL has no way to read a
table by its OID. Parsing resolves the read's casts and functions against
that relation's column types without running them. Planning expands a
view's definition and simplifies any of its expressions, or a partial
index's predicate, whose arguments are all constants, which can call a
function its owner declared immutable and can fail a built-in conversion of
a view's constant. Only the owner of the store's schema, or a superuser,
can rename the schema and lead the name elsewhere, so inspection trusts
them: the proofs reject what such a swap leads the read to, but cannot undo
what parsing and planning ran.

A read whose name led to another relation can fail while it is parsed or
planned, before either proof runs, with that relation's error: a type with
no cast, a table the role may not read, or a value planning computes from
the relation's definition. Once the lock is held, the snapshot's own table
cannot fail a conversion. Each
table's lock, checks, and read therefore run inside a savepoint. When one of
them fails with a data exception (SQLSTATE class `22`) or an access rule
violation (class `42`), inspection rolls back to the savepoint and asks the
current catalog for the snapshot's table by OID, which needs no grant and
takes no lock. A table that no longer has its schema and name, or no longer
exists, makes the failure a change; otherwise the error is returned, such
as a grant revoked after the lock. A deadlock, a statement timeout, a
cancellation, or a lost connection is returned as it is, without another
statement.

The header is locked, checked, and read first; the ledger only when the
header is canonical, just before the ledger read. Each lock is held until
inspection ends. A table that was dropped, renamed away, replaced, or
rewritten, a read column renamed or retyped, or a schema dropped or renamed
after the snapshot fails the attempt with a retryable
`PostgresStoreError::SerializationFailure`, and so does a schema, table,
column, or function over a column's type that a statement no longer finds.
The read retries once with a fresh snapshot when its statement-timeout
budget still allows the retry delay; a second failure, or one with no budget
left, returns the `SerializationFailure` to the caller, which may inspect
again. Each attempt reads every fact from its own snapshot, so a retry never
combines the header of one schema with the ledger of another, and a ledger
is never reported empty because of a concurrent change.

A transaction that holds `ACCESS EXCLUSIVE` on the ledger while it waits
for the header, which inspection already holds, deadlocks with inspection.
PostgreSQL cancels one of them with SQLSTATE `40P01`
(`deadlock_detected`); inspection returns that error and never retries it.

On a physical hot standby, WAL replay applies the same DDL by taking the
primary's `ACCESS EXCLUSIVE` lock. Replay that finishes before inspection
locks a table changes what the checks see, so the attempt fails and retries
as on the primary. Replay that reaches a table inspection has locked waits
for that lock for up to `max_standby_streaming_delay`, then the standby
cancels inspection's statement or, when it cannot cancel only that, such as
between statements or inside a savepoint, ends the session. Either way the
server sends an error with SQLSTATE `40001`. What inspection returns
depends on what its connection sees first, not on where the session was.
When the closed connection is seen first, such as an error sent while no
statement was waiting for a response, inspection returns
`PostgresStoreError::Connect`, a connection failure that it does not retry.
When a statement receives the `40001` error itself, inspection returns a
`SerializationFailure` and retries it once, like a change, when the read
budget allows. Inspection never reads the replayed storage under its
earlier snapshot.

The only retry inside inspection is the single `SerializationFailure`
retry, and it stays within the original read budget: when its backoff would
not fit, or the budget has run out after it, inspection returns the first
failure. Inspection retries none of these three outcomes:

- `PostgresStoreError::ReadDeadlineElapsed` is the client deadline. The
  whole inspection, retry included, has one budget equal to the statement
  timeout, measured from the call. The standalone `inspect_canonical_store`
  also spends that budget initializing its pool, and cancels an
  initialization still queued behind a busy blocking pool. The error is
  returned when the budget runs out while initializing the pool, acquiring
  a connection, or setting up the transaction, or when the whole operation
  exceeds the budget plus a short grace for the transaction's response. The
  statements inside the snapshot are not checked against the deadline one
  by one.
- `PostgresStoreError::Sql` with SQLSTATE `57014` (`query_canceled`) is a
  query cancellation, such as the server's statement timeout or an explicit
  cancel request.
- `PostgresStoreError::Sql` with SQLSTATE `40P01` (`deadlock_detected`) is
  the deadlock above.

Only `ReadDeadlineElapsed` counts as a connection failure
(`is_connection_failure`); the caller decides whether to retry any of them
with a fresh inspection.

The header table `store_header` holds one row. The ledger
`schema_migrations` holds one row per schema step. Inspection matches each
column by name and catalog type and ignores added columns. Each column it
reads must be stored: a PostgreSQL 18 virtual generated column is computed
on every read, and `ALTER COLUMN ... SET EXPRESSION` changes its values
without changing the table's storage or the column's name, number, or type.
A stored generated column is read like any other, because changing its
expression rewrites the table. An added column may be virtual.

| Table | Column | Type | Meaning |
| --- | --- | --- | --- |
| `store_header` | `identity` | `text` | Store lineage, such as `canonical`. |
| `store_header` | `network` | `text` | Zinder-native chain name. |
| `store_header` | `schema_version` | `integer` | The store's schema, S. |
| `store_header` | `compat_floor` | `integer` | The compatibility floor, F. |
| `schema_migrations` | `from_schema`, `to_schema` | `integer` | The step's source and target schema. |
| `schema_migrations` | `compat_floor` | `integer` | The floor the store records when the step finishes. |
| `schema_migrations` | `step_checksum` | `bytea` | The step definition's 32-byte checksum. |
| `schema_migrations` | `step_compatibility` | `text` | The step's declared class, `blocking` or `online`, which the step's runner copies from its declaration. |
| `schema_migrations` | `completed_units`, `total_units` | `bigint` | Progress in work units. Both are null when the step does not track progress, including a step with no work units. Otherwise `total_units` is above 0 and `completed_units` is from 0 to `total_units` inclusive, equal to it once the step finishes. |
| `schema_migrations` | `finished_at` | `timestamp with time zone` | Null while the step is unfinished. |

Inspection classifies the schema in this order:

1. A missing schema is `Empty`. An existing schema is classified only when
   the inspecting role has `USAGE` on it, even when it is empty. The grant
   is checked in the current catalog, where a schema the snapshot lists but
   that was dropped since has no grant at all. That is a retryable change,
   and the retry sees the schema missing, never a denied grant.
2. An existing schema that holds no object is `Empty`. Any relation,
   function, type, collation, operator, operator class or family,
   conversion, extension, statistics object, or text search object in it
   counts, and so does any other object that records a dependency on the
   schema. Default privileges and a publication of the schema's tables only
   refer to it, so they leave it empty.
3. A schema with no relation named `store_header` or `schema_migrations` is
   `Unrecognized`, a 0.x schema included. The names alone do not prove a 1.x
   store.
4. Only a table with the owner's frozen shape proves a 1.x store. That
   shape is a permanent ordinary table, with `pg_class.relpersistence`
   `p`, and no inheriting or partition child. PostgreSQL empties an
   `UNLOGGED` table after a crash while a logged table keeps its rows, so
   an unlogged ledger could lose an unfinished step beside a header that
   remains. The table has every required column from the table above at
   its catalog type, and each of those columns is stored, not virtual.
   Inspection ignores additional columns. A schema is `Unrecognized` when any of these holds:
   - Its `store_header` relation lacks the header shape, whatever else the
     schema holds.
   - It has no `store_header` relation, and its `schema_migrations`
     relation lacks the ledger shape.
   - Its header table holds more than one row.
5. A store whose 1.x metadata proves it requires a header it lacks is
   `InvalidHeader` with the `missing_header` defect. Either of these proves
   it:
   - A `store_header` table with the header shape holds zero rows.
   - The schema has no relation named `store_header`, and its
     `schema_migrations` relation has the ledger shape.

   A missing header names no lineage, so inspection never locks or reads
   the ledger behind it. The journal is unreadable when a relation named
   `schema_migrations` exists, whatever its shape, and absent otherwise.
   The writer, the reader, and the schema owner each refuse the store with
   `REBUILD_REQUIRED` and `rebuild_on_fresh_path`. Inspection reports that
   refusal.
6. A header row that fails `StoreHeader::from_postgres_row` is
   `DefectiveHeader`, built by `StoreContents::from_postgres_header_row`,
   with its first defect and the identity and network it names on their
   own. A null text column reads as an empty name and a null number as
   schema 0, so a null is a defect, never a known value. A defective
   header, like a missing one, names no lineage the decision can trust, so
   inspection never locks or reads the ledger behind it and needs no grant
   on it. The journal is unreadable when a relation named
   `schema_migrations` exists, whatever its shape, and absent otherwise.
   The decision refuses a defective header that names another lineage or
   network with `check_store_path` before it looks at the journal or the
   defect.
7. A valid header is reported as `Header`, whatever its identity. The
   decision then refuses a header of another identity or network with
   `check_store_path` before it reads any journal. A materialized-view
   header reports no journal. If a ledger relation exists beside it, the
   journal is unreadable. Inspection never locks or reads that ledger.
8. A canonical or wallet header without a permanent `schema_migrations` ordinary
   table that has the ledger columns, none of them virtual, and no
   inheriting or partition child has an unreadable journal, even when an
   unlogged ledger is empty. The store refuses with `MIGRATION_IN_PROGRESS` and
   `recover_journal`.

For a canonical or wallet header, inspection reads the whole ledger and checks it.
The journal is unreadable when any of these holds:

- A row has a null or out-of-range schema, `from_schema` not below
  `to_schema`, a floor above `to_schema`, a checksum that is not exactly 32
  bytes, a `step_compatibility` other than exactly `blocking` or `online`,
  including a null, or progress that is one-sided, negative, past its
  total, or has a total of 0. A `0/0` row is unreadable, finished or not; a step with no
  work units leaves both progress columns null.
- A finished row's progress is not complete.
- The finished rows do not form one contiguous chain of adjacent steps,
  each raising the schema by exactly one. A duplicate, gap, overlap, or
  skipped schema breaks the chain, and so does a floor that decreases. A
  finished online step kept the floor it ran on, so one whose floor
  differs from the previous finished row's breaks the chain too, and so
  does a first finished online row whose floor is above its source
  schema.
- The last finished row does not end at the header's S and F.
- More than one row is unfinished.

A store the owner provisioned directly at its schema has no finished rows,
and that is valid at any schema. One well-formed unfinished row is reported
as the recorded journal, with its class, and the
[header admission](#header-admission) decision judges whether it continues
the header, keeps the header's floor when it is online, and is a step this
binary can resume. An already serving older reader keeps serving through
it only when the class is `online`.

Every read is bounded. Header text is read up to 64 characters, which is
longer than every known name, and a step class up to 16 characters, longer
than every known class. The ledger read returns at most S + 1 rows,
because a consistent ledger holds at most S − 1 finished rows and one
unfinished row. The read is unordered, so it stops after those rows;
inspection orders the history itself. A checksum is fetched only when it is
exactly 32 bytes. Every value is read as a built-in type, so a name that
leads to another table cannot make the client look up a custom type, which
would prepare a named statement that outlives the transaction.

The inspecting role needs `USAGE` on the schema and `SELECT` on
`store_header`. It needs `SELECT` on `schema_migrations` only when the
header is canonical or wallet, because only then is the ledger locked and
read; a materialized-view, malformed, missing, or duplicated header is
classified without it. The `SELECT` grant also covers the `ACCESS SHARE` locks, which a
read-only transaction may take. Every role can read the catalogs and
`pg_locks`.
A runtime role needs `SELECT` on both tables: the check on each retained
read always reads the ledger.
Inspection also fails when row-level security on a table it reads applies
to the inspecting role. Inspect as a role it does not apply to: the table
owner without `FORCE ROW LEVEL SECURITY`, a role with `BYPASSRLS`, or any
granted role when the tables do not enable row-level security. A missing grant, an applicable
policy, or any other read failure is a `PostgresStoreError`, never an
observation. A denied grant or policy reports SQLSTATE `42501`
(`insufficient_privilege`).
A header or ledger value the client cannot decode, such as text the server
sends in a session `client_encoding` other than UTF-8, is such a read
failure, with no SQLSTATE. It names the column, never the value. Inspection decodes every
field of every row it read before judging any, so a malformed field or an
earlier malformed row never turns it into a defective header or an
unreadable journal.

#### PostgreSQL runtime admission

The canonical builder, writer, reader, and readiness probe admit a store by
its header alone. Construction first creates the schema when inspection
reports it empty, and the transaction that creates it checks again that it
is. No other open runs DDL, and no runtime role changes the header or the
ledger.

Both roles use the inspection above, with its pinned `search_path`,
`row_security` off, quoted schema, `ONLY` reads, and relation-binding
proofs, and assess its observation with the shared decision. Only
`Disposition::Open` continues. A refusal returns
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
3. When it records a blocking step, `store_header` `ACCESS EXCLUSIVE`, as
   the reader below requires. Only then does it record the step.

Mempool writes and heartbeats check only the mempool term, so ending the
canonical term alone leaves the active mempool writer writing and certified.
The order matches every writer's: a mempool lease acquisition takes the
fence row before the mempool row, a mempool write or heartbeat takes only
the mempool row, and a claim holds the fence row while its recheck
locks `store_header` `ACCESS SHARE`. An owner that took the header before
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

1. The transaction locks `store_header` `ACCESS SHARE` with `LOCK TABLE`,
   which takes no snapshot. The lock is held until the transaction ends.
2. Inspection takes the snapshot and the decision assesses it. Nothing
   reads a canonical relation before this point.
3. The transaction checks that `store_metadata` and the rest of the
   canonical inventory exist, in the same snapshot.
4. Only then does the transaction read control records or payload rows.

A read of a retained `PostgresCanonicalSnapshot` does not repeat the
inspection, which takes some twenty round trips. It checks, in the database
snapshot it reads from, that the header is exactly the one its snapshot was
issued on, that no ledger step is unfinished or goes past that header, and
that the header and the ledger are ordinary tables without row-level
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
`store_header` `ACCESS EXCLUSIVE` after the fence and mempool writer rows,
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

When a live append seals new segments, PostgreSQL commits the segment catalog
with the new epoch. It keeps the newest sealed span in `live_tail_block` and
prunes older rows in separate transactions of up to 256 rows. The writer skips
locked rows and retries them on a later append. The five-second cleanup budget
starts after the writer locks and verifies its fence. The lock wait is
limited to four seconds. The prune holds the lock without renewing the
lease, and PostgreSQL ends its session after any pause between statements
longer than the configured timeout, two seconds, or an eighth of the
remaining lease, whichever is shortest. PostgreSQL rechecks the lease during each
delete and limits the statement to the configured timeout, two seconds, or
the remaining lease and cleanup budget, whichever is shortest. A delete
timeout halves the batch and allows one smaller retry when at least 100 ms
of cleanup time remains. Eight consecutive full deletes taking at most
250 ms each increase the batch size by one row.

Point reads and unbounded ranges use the live copy of the newest segment
when it covers every requested height in that segment. A byte-limited page
checks only the heights it reaches. If the live copy has a gap before the
page fills, the reader takes that part of the range from the immutable
segment. Earlier segments always supply their own blocks.

PostgreSQL charges both decoded and encoded pages for the stored size of
each compact block, including post-quantum fields even when the response
omits them. An empty page always admits its first block. The live query
checks the snapshot pin and walks consecutive heights in request order.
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
`REPEATABLE READ` transaction, the reader checks `store_metadata` and
`chain_epoch` at `E_w` (returning `StoreNotReady` when `E_w` exceeds
`visible_epoch_id`, and `SnapshotInvalidated` when the row is absent or a reorg
displaced `E_w`'s tip), rebuilds `ChainEpoch` and `CanonicalEventFence` from
`chain_epoch`'s stored `visible_sequence_digest_version`,
`visible_sequence_block_count`, and `visible_sequence_digest` (separate from
the sealed checkpoint in `sequence_digest_*`), and
reads the current
`settled_segment_catalog` (because sealed segments are immutable and blocks
from `E_w`'s live tail may have since been sealed and pruned). `chain_epoch`,
`block_header`, settled-segment catalog, checkpoint, subtree-root,
transaction-location, and spent-output rows are never pruned by time-based event
retention, so `E_w` remains readable as long as its branch stays canonical.
Chain-event pruning (`retention.chain_event_retention_hours`) deletes only
`chain_event`, `displaced_block`, and `displaced_root` rows; config validation
refuses non-zero windows shorter than
`storage.serving_pair_staleness_ceiling_ms + query.epoch_pin_retention_seconds`
when those sections are loaded together, while cross-writer pruning leases for
independently configured writer and reader processes remain a later slice.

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

Fresh construction stages only the blocks it may leave unsealed in
`live_tail_block`. It seals every full segment chunk that ends at or below
`build tip − reorg window` from the blocks it holds in memory, so those blocks
never pass through the table, and it encodes their `live_tail_block` columns
only for the blocks it stages. One chunk at a time is encoded, uploaded, and
recorded in the segment catalog on a task that runs while later batches load,
so at most one more chunk waits in memory. Each catalog row commits after its
blobs upload and after the previous chunk's row. A failed seal fails a later
batch, or publication at the latest, because publication joins the running
seal before it seals the staged tail. Once a seal has failed, or a call was
cancelled while it waited on one, the builder refuses further batches and
publication. Chunk boundaries, segment bytes, and catalog rows
match staged sealing.

If row 1 of `store_metadata` is missing, the writer refuses construction
unless every required table except `canonical_writer_fence` is empty.
It checks before claiming the lease and again in the reset transaction
under the fence. The lease commits separately, so a fence alone can remain
after an interrupted first construction. A halt row alone is enough to
refuse a reset. The writer only adds a missing `writer_freshness` table
to a store with a matching schema version.

Construction truncates the canonical tables and resets
the build metadata in one transaction, with a five-second lock timeout and a
two-minute statement timeout for the reset. Under the writer fence, the
reset checks the stored network, schema version, and READY flag before it
changes any rows. A separate writer role needs the `TRUNCATE` privilege on
those tables, which the reset checks before issuing the command. Construction
batch writes and overlapping seal catalog commits use `synchronous_commit = off`.
The synchronous ready commit flushes every earlier commit before readers see
the store.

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
(`zinder-projector`, DML on wallet tables and `SELECT` on canonical read tables,
no DDL authority), and `Reader` (`SELECT`-only across wallet tables and
canonical admission metadata).

The schema's `store_header` row records the `wallet` identity, the network, and
the schema, and its `schema_migrations` ledger records every schema step, in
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
One query decides the common case, and only while both are ordinary tables
without row-level security, as for a
[retained canonical snapshot](#postgresql-runtime-admission). On
any other wallet the full inspection decides with `row_security` off, so a
policy that would hide an unfinished step from the projector or a reader
fails its open and its claim instead. A missing or empty schema is a
wallet that is yet to be built: the projector creates it, and readers wait. A
schema that `SchemaOwner` created in advance needs no DDL from the projector,
which also checks that every table in `WALLET_REQUIRED_TABLES` exists.

A wallet at an earlier schema that this release's steps start at, or with an
unfinished step, waits for the schema owner, as
[Running a schema step](#running-a-schema-step) describes. This release
declares no wallet step, because schema 1 is the only wallet schema.

Any other schema is refused and left unchanged: a wallet without a header or
a ledger, at a schema this release neither reads nor steps from, or on
another network. To rebuild a wallet, set `wallet.postgres.schema` to a new name and
restart the projector, which builds the wallet from the canonical store. When
the projector's role cannot create schemas, `SchemaOwner` first creates the new
schema with its tables, header, and grants.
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
`lease_expires_at`. `zinder-projector` takes `owner_id` from
`wallet.postgres.writer_id` when configured, or generates a random per-process
`zinder-projector-<hex>` ID.

Both cold build and continuous following claim a 30-second lease and renew it on
a background heartbeat every 10 seconds (`lease_ttl / 3`, minimum 250 ms). A new
process sharing the same `wallet.postgres.writer_id` reclaims the slot
immediately and advances `lease_term`, fencing out the previous process. When
another active owner holds a non-expired lease (for example, after an ungraceful
restart with a random or different `writer_id`), `zinder-projector` waits with
exponential backoff (100 ms up to 1 second), reports `Syncing` readiness, and
honors cancellation instead of exiting. Once a process holds the fence, losing
that lease to expiration or preemption mid-build or mid-follow is fatal: the
projector marks readiness `StorageUnavailable` and exits with `WriterFenceLost`.

#### Build-then-follow lifecycle

Under `storage.engine = "postgres"`, `zinder-projector` reuses two
`PostgresProbePool` instances (for `[storage.postgres]` and `[wallet.postgres]`)
through the following lifecycle:

1. **Schema and canonical readiness**: Refuses identical canonical and wallet
   schema names, polls canonical readiness via `probe_ready_store` (failing
   immediately on fatal admission errors such as wrong network, and retrying
   recoverable connection or `StoreNotReady` errors while reporting `Syncing`
   or `StorageUnavailable`), and runs `ensure_wallet_schema_initialized`.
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
