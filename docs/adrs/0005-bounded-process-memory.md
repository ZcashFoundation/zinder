# ADR-0005: Bound process memory independently of store size

Status: Accepted

## Context

Zinder's stores grow with chain history. Its processes run in containers with a memory limit, so resident memory must not grow with the size of the stores on disk.

Several mechanisms break that rule by default:

- Buffered RocksDB reads and canonical settled-segment scans fill the host page cache. Under cgroup v2, that cache can count against the container's memory limit.
- Per-column-family write buffers do not bound total memtable memory, because the total grows with the number of column families.
- A memory-pressure signal that includes active file cache throttles background work while the kernel could still reclaim that memory.
- A serving process keeps several secondary generations of a store open. A cache per generation multiplies memory by the generation count and caches the same blocks several times.

Allocation is the other half. Explorer view replay reads canonical data on up to 16 threads, and every read allocates in RocksDB and in Zinder. Glibc malloc gives each arena one lock, and containers often cap the arena count with `MALLOC_ARENA_MAX`. On a Mainnet deployment with a cap of two, replay advanced 16 to 37 blocks per minute and ingest spent about four times as much CPU in the kernel as in user space. A local reproduction advanced 1,816 blocks per minute with the cap and 39,835 without it. Zinder does not control that setting.

## Decision

1. **One bounded open path.** Canonical, wallet, and materialized-view stores use a common open path. A typed resource budget sets the block cache, WAL ceiling, open files, write buffers, and total memtable budget. Configuration validates each setting against a minimum. A read-only admission probe uses the caller's shared block cache or a private 4 MiB cache. It applies the open-file budget and opens table files on one thread.
2. **Direct I/O first for RocksDB.** Every production RocksDB open tries direct reads, and primaries also use direct I/O for flush and compaction. If the direct open fails, the process logs the RocksDB error and retries once with buffered I/O.
3. **One write-buffer manager per open database.** Each instance shares its manager across column families. On a primary, approaching the memtable budget triggers flushes. The wallet primary also caps its live WAL at 32 MiB so flushes bound the WAL backlog that retained secondary generations replay into memtables. A secondary replays the primary's WAL and can exceed its budget until it catches up with the primary's flush and releases the old read view.
4. **Metadata is charged to the cache.** Column families, including each store's default family, charge index and filter blocks to the bounded block cache. Canonical `block_hash_index`, `transaction_location`, and `tree_state_checkpoint` use partitioned hybrid Ribbon filters and two-level indexes whose small top-level index and filter blocks stay pinned in the block cache while partition leaf blocks remain evictable. Ingest's tree-state verification secondary bypasses that cache for the checkpoint and block-header families. Each read from their table files checks the data block's checksum again.
5. **One serving cache per store per process.** Overlapping serving generations share the configured block cache. The canonical and wallet stores keep separate caches. The cache stays non-strict, so one generation's pinned blocks cannot fail another generation's catch-up. Ingest's background passes each have a [bounded private cache](../architecture/storage-backend.md#resource-bounds) to keep one-pass reads from displacing the writer's working set.
6. **Pressure means non-reclaimable memory.** Throttling of rebuildable work, such as materialized-view replay, uses anonymous memory against the cgroup limit, not working set.
7. **Container-scaled fresh wallet build budgets.** The projector derives its default external sort and reorg-undo ceilings from the detected cgroup v2 memory limit (40% outpoint sort clamped to 64 MiB..=4 GiB, 10% per secondary sorter clamped to 32 MiB..=1 GiB, and 5% reorg undo clamped to 16 MiB..=512 MiB; keeping 4 GiB, 1 GiB, and 512 MiB without a container limit). Parallel key-prefix drain shards are clamped by a 256 MiB per-shard sort-memory floor and active `MAX_MERGE_FAN_IN` headroom, and total pipelined SST writer queue memory across all concurrently open writers in a phase is capped at 16 MiB.
8. **Startup waits out lag, and later lag is not a failure.** A wallet-serving reader starts once the wallet store is READY, so it can start behind the canonical writer or the projector. Until it publishes its first serving pair, it runs convergence rounds bounded by `storage.initial_catchup_timeout_ms` and the configured pair convergence attempts, and starts another after each one that ends in lag, a writer-status failure, or a table file compaction deleted. A store whose reorg window is still smaller than the reader's also retries until the writer first answers writer status, because a writer restarted with a larger window raises the store's window before it answers. Any other failure, including every other admission refusal, exits before the reader opens its public or ops listeners. After the first pair is published, a reader that falls behind keeps running, and readiness reports the lag. The light-wallet reader applies the same rules to its first canonical generation, because it can start while the canonical writer reopens its store.
9. **Service binaries allocate through jemalloc on Linux.** `zinder-runtime` links jemalloc with unprefixed symbols, so RocksDB's C allocations use it too, and every service binary installs it as the Rust global allocator. Operators tune it through `MALLOC_CONF`. Release builds fix jemalloc's page size and address width so one binary runs on every supported kernel. Other platforms keep the system allocator.
10. **Release settled-segment pages only after one-pass scans.** Compare the admitted file lengths with the effective cgroup v2 budget sampled at canonical open. When newly admitted files push the corpus above the budget, replace cached readers with readers that use the constrained policy. On Linux, constrained readers release consumed pages in batches during reads that visit each page once: cold admission and full-payload verification, the admission scans of block hashes and segment linkage, and the multi-block canonical replay that projection construction and catch-up read. These scans release payload pages only. Segment row indexes, chunk indexes, and transaction tables stay cached, because every process that opens the segment reads them again, and drop-behind acts on the file's shared page cache: a constrained writer that released them would leave an unconstrained reader on the same host to read each index from disk on first touch. Served reads, such as compact-block ranges, supplement splices, raw blocks, and single-block replay, never release pages and keep the kernel's readahead, so kernel reclaim decides which of their pages stay cached. Background passes that read compact-block ranges, such as tree-state densification, use the served path and keep their pages too. The default page-cache policy applies when the corpus fits the budget or no finite limit is detected.

[Storage backend](../architecture/storage-backend.md) describes the budget, its defaults, and the fixed RocksDB options. [Configuration](../reference/configuration.md) lists the budget keys.

## Evidence

**Decision 5 (judgment).** Serving generations reread the same hot blocks.
Ingest's background passes scan history, and the verifier must detect damage
even after a successful read. Each private cache adds to the writer process's
memory budget. Revisit this split if measured memory pressure during concurrent
passes delays tip follow. The [verification tests](../../crates/zinder-store/src/canonical_store/tree_state_verification_tests.rs)
check cache use and repeat a scan after a table file changes.

## Consequences

- RocksDB direct reads bypass the page cache. Buffered RocksDB fallback and canonical settled-segment reads (`ZSHRNG01`, `ZSTSUP01`, and `ZSBLKB01`) can charge file pages to the cgroup. Under a budget smaller than the corpus, served reads fill the page cache up to the limit, and the kernel reclaims the least recently used pages. Drop-behind is advisory and acts on the file's shared page cache, so it also releases pages that served reads cached inside a range a one-pass scan consumed, and the next served read of such a page reads it from disk once more. The [metrics reference](../reference/metrics.md#storage) describes the admission warning and capacity gauges.
- A serving process's block-cache memory is the configured canonical plus wallet cache size, not that sum times the number of generations. Memtables and table readers remain per generation. Because data-family index and filter blocks charge to the shared block cache, each cached `BlockBasedTable` reader holds only ~1.2–2.3 KiB in `zinder_store_table_reader_memory_bytes` (~287 KiB for Mainnet's 243 canonical SSTs; in the 243-block canonical secondary integration harness, raising `max_open_files` from 128 to 1,024–2,048 across 4 table-cache shards moves `zinder_store_table_reader_memory_bytes` from 277,371 B to 579,888 B, a +302,517 B / ~295 KiB delta, bounded below ~5 MiB per generation even if all 2,048 slots fill).
- Ingest's verification secondary keeps the index blocks of its open checkpoint and block-header table files in table-reader memory, outside `block_cache_bytes`. The open-file limit bounds that memory.
- With jemalloc and the arena cap still set, the local reproduction advanced 44,333 blocks per minute instead of 1,816, and its peak resident memory was 8 to 11 percent higher than glibc's with the cap.
- Glibc malloc variables such as `MALLOC_ARENA_MAX` have no effect on a Linux service binary, and glibc's memory reports no longer describe it.
- Building a service binary needs a C compiler and `make`. AArch64 builds use 64 KiB jemalloc pages, which can raise resident memory on 4 KiB-page hosts.

## Alternatives rejected

- **A direct-I/O toggle.** Automatic detection with buffered fallback keeps the same invariant, and a toggle adds a way to break it.
- **Only block-cache and open-file caps.** They bound RocksDB's own memory but not the page cache that buffered reads fill.
- **Exiting when a published reader falls behind.** After the first pair, replica lag is a readiness condition, not a liveness failure.
- **A deadline for the first pair.** A reader that starts while the writer reopens or the projector catches up would exit, and its exit drains the supervised group, so a slow projector would turn into a restart loop. A reader that can never converge still exits, because divergence, a schema mismatch, and a store that is not READY are not lag.
- **Dividing a reader budget among generations.** Each generation would cache its own copy of the same blocks, and the current pair would get a fraction of the configured cache.
- **One cache for the canonical and wallet stores.** One store's scans would evict the other's index and filter blocks, and the two budgets would lose their meaning.
- **Verifying checkpoints through the shared cache with `fill_cache` off.** That flag only stops a read from inserting blocks. RocksDB still returns a block another read cached, so a verification read could pass a block whose table file has been damaged since.
- **Removing the arena cap from deployments.** Replay recovers, but throughput would still depend on a variable that operators set for unrelated reasons.
- **Fewer read threads.** It gives up the overlap of storage waits on network-attached volumes.
- **mimalloc.** It also avoids shared arena locks, but it was not measured. `tikv-jemallocator` is maintained by a project that runs RocksDB on it.
- **Releasing pages after served range reads.** Wallets reread the tip region and popular ranges, so a released page costs a disk read on the next request. On a Mainnet fixture with a 28.46 GB corpus, releasing them made 200 clients rereading a few ranges take about 45 seconds per period instead of 6.5 at a 4 GiB reader, and read 17.6 GB from disk in every period where keeping them read 0.13 GB in the first period and none after. At 16 GiB, compact-block range throughput fell 71 to 88 percent while the reader used about 520 MiB of its limit.
- **Releasing pages for served scans that are large relative to the budget.** A request does not show whether other wallets will reread its range. At 16 GiB the served working set exceeded the budget, and keeping pages still read 63 percent less from disk per period than releasing them.
- **Disabling readahead on constrained readers.** The advice belongs to the open file description that served reads share, so it changes how every cold served read fetches pages, and it releases none.
