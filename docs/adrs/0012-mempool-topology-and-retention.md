# ADR-0012: Ingest owns the one live mempool, and readers proxy it

Status: Accepted

## Context

The mempool differs from chain state in three ways that shape where it lives:

- The live set changes with network behavior, not with block commits. Snapshot reads and conflict checks must answer in microseconds, and the set can be rebuilt from the node at any time.
- Readers open the RocksDB stores as secondaries ([ADR-0003](0003-epoch-bound-reads-and-storage-roles.md)). An in-process mempool index in the writer is invisible to them without a control-plane call.
- Wallets that reconnect after a disconnect need history: whether a transaction they sent was mined or evicted. Different events answer that question over different time scales.

The lightwalletd `GetMempoolStream` contract also requires the stream to close when the chain tip changes, so the compatibility runtime needs mempool events and tip changes from the same writer.

## Decision

1. **Live state is in memory on `rocksdb` and in `mempool_active_entry` on `postgres`; history is durable on both.** On `rocksdb`, `zinder-ingest` holds the live mempool index in process memory and commits every `Added`, `Invalidated`, and `Mined` event to the canonical store before any consumer sees it, rebuilding from retained events and the node on restart. Under the decided `postgres` topology ([ADR-0004](0004-storage-and-deployment-topologies.md) decision 6), ingest persists certified live mempool entries in `mempool_active_entry` alongside `mempool_event` and a freshness heartbeat so stateless readers query PostgreSQL directly without calling `IngestControl`.
2. **One mempool per deployment.** Under `rocksdb`, native query and lightwalletd compatibility read the mempool through the writer's `IngestControl` endpoint, which already serves writer status and chain events; under `postgres`, stateless readers read `mempool_active_entry` and `mempool_event` directly from PostgreSQL within the writer heartbeat ceiling. No reader opens its own mempool connection to the node. The compatibility runtime closes `GetMempoolStream` on each tip change, using the writer's chain events.
3. **Only a certified snapshot serves.** Ingest serves a node snapshot only once it is complete and certified at the canonical tip. When the tip moves, ingest can serve the previous snapshot at its own tip for up to 30 seconds while the next one hydrates. A node endpoint switch withdraws the previous endpoint’s snapshot immediately. A read that would mix tips waits up to five seconds for the replacement, then fails with `CHAIN_EPOCH_PIN_UNAVAILABLE`.
4. **Mempool size is admitted, never truncated.** Ingest admits at most `ingest.mempool.max_transaction_count` transactions and `ingest.mempool.max_total_raw_transaction_bytes` raw bytes. The defaults, 8,000 transactions and 80,000,000 bytes, match Zebra's default mempool cost limit. A node mempool above either limit withdraws the snapshot, and mempool reads stay unavailable until it fits or the operator raises the limit.
5. **Retention has two tiers.** `Mined` events are kept for at least 60 minutes, long enough for a mobile wallet to reconnect and see its transaction mined. `Invalidated` events are kept for at least 24 hours, long enough for a user who returns the next day to learn that a transaction was evicted. An `Added` event is kept as long as its transaction is still live.
6. **Mempool conditions do not create readiness causes.** Source, hydration, and retention problems are reported through metrics. Ingest reports `syncing` until a snapshot is first certified, and again when a replacement misses its certification bound or the certified snapshot trails the canonical tip for 30 seconds. A normal block arrival changes no readiness state.
7. **Expired cursors require a fresh snapshot (native contract revision 11).** A cursor below the retained floor fails with `MEMPOOL_EVENT_CURSOR_EXPIRED`. A snapshot page cursor ahead of the writer’s applied events, or one whose pinned multi-page snapshot is no longer retained after the writer’s applied events moved on, fails with `SNAPSHOT_PAGE_CURSOR_EXPIRED`. In either case the wallet discards partial pages and takes a fresh snapshot. Subscribing from that snapshot’s event cursor keeps the wallet’s starting state and the subsequent updates in sync.
8. **A transaction in a newer protocol than this build decodes stays pending as an opaque entry.** When the decode boundary refuses a node mempool transaction's raw bytes because they name a consensus branch ID the build does not know, an Overwintered version above every version it decodes, version 7 under a version group ID it does not decode, a version 7 bundle type or bundle variant it does not decode, or a version 7 post-quantum output format and scheme pair it does not define, ingest keeps the transaction as an opaque `MempoolEntry`. The entry holds the node-reported transaction ID and authorization digest, the raw bytes, and the first-seen time and epoch, with no decoded facts. Ingest admits, persists, serves, and removes it like any other entry, and `zinder_mempool_opaque_entries_total` counts it. It never withdraws the snapshot and never reads as absent. Readers that need decoded facts, such as compact mempool streams, transparent address and outpoint overlays, conflict checks, and Explorer summaries, omit it rather than invent facts. Ingest also keeps a decoded transaction opaque when its entry would not fit an otherwise empty snapshot page, so any admitted entry fits one empty page and every snapshot walk can finish.

   Every other refusal fails hydration in both writer backends: malformed, truncated, or empty bytes, bytes followed by trailing data, and decoded bytes that contradict the node-reported transaction ID or authorization digest. Ingest ends the generation and reopens the node's mempool after the 10-second backoff for malformed source data. A build that decodes an entry an earlier build kept opaque replaces it with the decoded entry through one `Added` event, and a decoded entry is never replaced by an opaque one.

   The native wire marks an opaque entry by omitting `compact_transaction_data`, from contract revision 18. Servers that can return one advertise `wallet.read.transaction_by_id_v3`, `wallet.snapshot.mempool_v4`, `wallet.events.mempool_v3`, and the matching `ingest.control` mempool capabilities, so a client written for decoded entries only refuses the server at its capability check.

   Ingest trusts the node-reported ID of an opaque entry as it trusts the node's mempool membership, because nothing in the bytes can confirm it. The trust is bounded: Zinder serves the bytes unchanged and indexes nothing from them, a consumer can recompute the ID from the bytes it receives, and the canonical commit path verifies the transaction against the block's Merkle root once it is mined. The node's `Mined` or `Invalidated` event removes the entry by the same ID.

[Chain ingestion](../architecture/chain-ingestion.md) describes mempool ownership. [Configuration](../reference/configuration.md) lists the limit and retention keys. [Opaque mempool entries](../architecture/wallet-data-plane.md#opaque-mempool-entries) lists how each reader treats an opaque entry.

## Consequences

- `IngestControl` is the one privileged path for writer status, chain events, and the mempool on `rocksdb`; on `postgres`, stateless readers consume those tables directly from PostgreSQL without calling `IngestControl` ([ADR-0004](0004-storage-and-deployment-topologies.md) decision 6). Its bearer token ([ADR-0011](0011-ingest-control-transport-security.md)) covers every `IngestControl` mempool method.
- A wallet sees the same pending transactions whichever reader answers it.
- The node serves one mempool subscription, however many readers run.
- A process crash loses only the live index, which restart rebuilds.
- Retention windows are minimum residence times. A long-lived transaction keeps later events past their own windows, so retained row count is a capacity signal. Raising the windows grows the event history on disk.
- Raising the admission limits admits more memory and event-log work. Lowering them makes mempool reads unavailable during large bursts.
- Wallet reads may wait briefly at block boundaries while the next snapshot hydrates.
- A transaction in a format the build cannot decode stays visible by ID and raw bytes but adds nothing to compact streams, address and outpoint overlays, conflict checks, or Explorer summaries until an upgraded build decodes it.
- A node that relays malformed bytes withdraws the mempool every 10 seconds until the transaction leaves the node's mempool.
- `zinder_mempool_opaque_entries_total` counts each hydration of a transaction kept opaque, labeled by `reason`, so a transaction that outlives several snapshot generations counts once per generation.
- A valid transaction with enough inputs or outputs reads as opaque, without compact data or transparent overlays, for as long as it is pending.

## Alternatives rejected

- **Each reader runs its own mempool source.** Two indexes diverge under load, so pending-transaction visibility would depend on which reader answered. It also multiplies the node's mempool subscriptions.
- **Persist the live index in RocksDB.** It cannot match in-memory latency, and every index change would cost a write on a hot path that needs no durability, because retained events rebuild it.
- **One retention window for every event.** `Mined` and `Invalidated` events answer different questions. One window either under-serves eviction detection or bloats the event history.
- **Truncate a mempool above the limits.** A truncated mempool silently reports transactions as absent.
- **Fail hydration for bytes in a newer protocol, or for an entry too large for a snapshot page.** The node relays the same transaction in every snapshot, so ingest would withdraw and rebuild the snapshot indefinitely, and the transaction would read as absent.
- **Admit an entry larger than a snapshot page.** No page could hold it, so every snapshot walk would fail at it.
- **Keep every refused transaction as an opaque entry.** Malformed or trailing bytes signal a node or transport fault, not a newer format. No build could decode them, and serving them would hide the fault.
- **Withdraw the mempool at each block until the next snapshot is certified.** Every block would briefly make ingest and native query unready.
- **Let lightwalletd clients cope with streams that do not close on tip changes.** The lightwalletd contract requires the close, even though some clients tolerate its absence.

## Revision history

- 2026-12-08. Decision 8 also keeps a decoded transaction opaque when its entry would not fit an otherwise empty snapshot page.
- 2026-12-06. Added decision 8: a node mempool transaction in a newer protocol than the build decodes is kept as an opaque entry instead of failing hydration, and a build that decodes it replaces the entry.

- 2026-11-27. Noted the decided `postgres` `mempool_active_entry` persistence exception ([ADR-0004](0004-storage-and-deployment-topologies.md) decision 6) for stateless readers while keeping `IngestControl` on `rocksdb`.

- 2026-11-20. Bind serving to the active endpoint and limit the time a replacement may stage behind a certified snapshot.
