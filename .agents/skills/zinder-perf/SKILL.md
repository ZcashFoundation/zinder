---
name: zinder-perf
description: >-
  Guides Zinder hot-path primitive selection, cache and lock discipline,
  blocking offload, RocksDB read policy, transport hygiene, and
  PostgreSQL/RocksDB parity. Use when adding or modifying caches, storage
  scans, RPC handlers, codecs, or serving paths.
---

# Zinder Primitive and Performance Engineering Checklist

1. **Cache bounds, MRU promotion, and invalidation lineage**:
   - Bound every in-memory cache by both entry count and accounted bytes, charging fixed per-entry overhead. Never introduce caller-keyed unbounded maps (`RwLock<BTreeMap<String, _>>` or `HashMap<String, _>` without an explicit `MAX_*_ENTRIES` ceiling and eviction policy).
   - Always promote on cache hits (`LruCache::get` or `.peek()` paired with `.promote()`). Calling `.peek()` inside `fn get` turns an LRU cache into FIFO eviction.
   - Key caches only on identity that actually invalidates the cached value (for example, settled segment identity or content lineage), not ephemeral reader IDs or moving tip hashes that orphan or wipe the cache on every new block or concurrent epoch.

2. **Single-flight coalescing**:
   - Coalesce concurrent cold misses (segment decompression, upstream RPC fetches, and expensive view computations) behind a keyed single-flight map (`WeakShared` / in-flight registry).
   - Never hold a global `Mutex<()>` across network or disk I/O to serialize refreshes.

3. **Lock discipline**:
   - Use `parking_lot::{Mutex, RwLock}` for short synchronous critical sections with zero disk or network I/O under the guard.
   - Use `ArcSwap` for read-mostly published snapshots.
   - Use `tokio::sync::Mutex` only when a guard must genuinely cross an `.await` point. Avoid timed `try_read_for` barriers on async workers, and capture read barriers (such as `replay_stop_watch()`) once per RPC instead of per helper call.

4. **Blocking offload at 64 KiB decoded size**:
   - Gate inline versus blocking-pool execution on the **decoded** payload size (or a provable upper bound on decoded size), not the compressed wire size. Offload decompression, hex decoding (`const_hex` for payloads >= 64 KiB), protobuf conversion, and RocksDB reads once decoded work can reach 64 KiB or touch disk.
   - Use `run_abandonable_on_blocking_thread` for cancellable request work so dropped clients stop waiting promptly; never use `tokio::task::block_in_place` or nested `Handle::block_on` on worker threads.

5. **RocksDB `ReadOptions`, upper bounds, and scan cache policy**:
   - Construct `ReadOptions` through named per-store helpers for point reads, bounded range reads (setting an explicit iterate upper bound), and sequential scans (`set_fill_cache(false)`).
   - Do not add new `ReadOptions::default()` calls, bare `iterator_cf`/`raw_iterator_cf` calls, or `IteratorMode::Start` scans that pollute the block cache.
   - Keep `verify_checksums` enabled (the RocksDB default) and name helpers for their actual policy rather than misleading names.

6. **`*_into` batchers, compression reuse, and allocation discipline**:
   - On per-block planner and serving loops, prefer `*_into` reuse APIs, batched `MultiGet`, and batch commitment/digest methods over per-key allocating loops.
   - Override all 8 batched `WalletTransitionRead` methods whenever `prefers_batched_reads()` returns `true`.
   - Reuse `zinder_segments::zstd_codec` or a long-lived writer-owned `Compressor`; never construct per-call `zstd::bulk::Compressor::new`, `zstd::stream::{decode_all,encode_all}`, or `zstd::stream::read::Decoder::{new,with_buffer}` on hot paths.
   - Avoid `Vec::try_reserve_exact` inside `fn push`; use geometric growth with capacity-honest memory accounting.

7. **`jsonrpsee`, JSON, and socket hygiene**:
   - Check pinned dependency source defaults before relying on or overriding them. On `jsonrpsee 0.26.2`, always call `.set_rpc_middleware(` on `HttpClientBuilder` and omit `.rpc_logger(`, because `rpc_logger` serializes full RPC payloads even when tracing is disabled.
   - Use typed `Serialize`/`Deserialize` structs or `Box<RawValue>` instead of `serde_json::Value` on response and RPC paths.
   - Set `set_nodelay(true)` (or `disable_nagle`) on accepted and dialed TCP sockets, and wrap every collected HTTP response body in `http_body_util::Limited::new`.

8. **PostgreSQL and RocksDB parity plus `max_blocking_threads(1)` warm-hit proofs**:
   - Ship tip wakeups (`SourceTipWake`), live-tail cache invalidation keys, and blocking-offload policy on both PostgreSQL and RocksDB in the same change so neither backend silently falls behind.
   - For every zero-storage warm-hit route, add a test on a Tokio runtime configured with `max_blocking_threads(1)` that parks the single blocking thread and proves the warm hit completes without touching the blocking pool.
   - Keep work proportional to what changed, preserve fail-closed validation boundaries unless proven equivalent, and benchmark before refactoring suspected hot paths (see [zinder-bench](../zinder-bench/SKILL.md)).
