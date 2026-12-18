# Wallet data plane

<!-- description: Learn which queries ChainIndex and WalletIndex support, how reads stay consistent, and which work belongs in the wallet. -->

Use `ChainIndex` for blocks, events, and broadcasts. Use `WalletIndex` for transparent address history and spend tracking. The [Rust quickstart](../reference/integration-surfaces.md#quickstart) reads a snapshot. For a lightwalletd wallet, see [CompactTxStreamer](../reference/lightwalletd-compatibility.md) instead.

Your wallet keeps its keys, scans for notes, and builds transactions. Check [server capabilities](../reference/capabilities.md) before requesting optional data, and use [error reasons](../reference/error-vocabulary.md) to decide when to retry.

## How reads stay consistent

Zinder publishes the chain as a sequence of numbered, immutable snapshots called chain epochs. Each time ingest commits new blocks or a reorg, it creates a new epoch, and `zinder-query` starts serving it. An epoch names one visible tip, one settled tip, and the stored data that belongs to that chain.

Each stored chain lookup answers from exactly one epoch. A unary response carries it in `chain_view.chain_epoch`. A range or transparent-address stream sends it once in a leading header message. `FullBlocksInRange` repeats it on every chunk. One response therefore never mixes data from two branches of a reorg.

To make several reads agree, pin them to one epoch:

1. Make the first read without a pin. The server answers from the current epoch.
2. Copy `chain_view.chain_epoch.visible_tip` from that response.
3. Send it as `at_visible_tip` on every later read in the same workflow.

A pinned read answers from an epoch with exactly that visible tip height and hash, or fails with `CHAIN_EPOCH_PIN_UNAVAILABLE`. It never answers from a newer chain instead. A block hash commits to every block below it, so the pin names the same chain on every reader: a read that a load balancer sends to another replica, or that reaches a rebuilt store, answers from the same chain or fails. Servers that accept this pin advertise `chain.read.visible_tip_pin_v1`. A server without it ignores `at_visible_tip` and answers unpinned, so `zinder-client` sends a pinned read, including each retry, only to a server that advertises the capability and otherwise fails with `IndexerError::FailedPrecondition`. A `ChainSnapshot` pins its reads this way.

The older `at_epoch_id` pin takes `chain_view.chain_epoch.chain_epoch_id`. That id counts epochs within one canonical store: every store numbers its first epoch 1 and adds one per commit, so another store, or the same store after a rebuild, can give the same id to a different chain. Use `at_epoch_id` only with one reader that shares its stores. A request that sends both pins reads the epoch its id names, if that epoch is current or retained and has the pinned visible tip, and otherwise fails with `CHAIN_EPOCH_PIN_UNAVAILABLE`. A reorg can restore an earlier visible tip in a newer epoch, and a request with only `at_visible_tip` then reads the newest epoch with that tip. On this page, a method's `at_epoch_id` parameter stands for either pin.

The response reports the answering reader's epoch, including its own `chain_epoch_id` and settled tip. A reader configured with a different `reorg_window_blocks` reports a different settled tip for the same visible tip. `zinder-client` accepts that difference and keeps the lowest settled tip it saw for a pinned range: a `ChainSnapshot` range and its settlement cutoff never report a settled tip above the one any answering reader reported. Two settled tips at the same height with different hashes cannot both be ancestors of the pinned visible tip, so the client rejects that response as malformed.

The settled tip is the height at or below which ingest never replaces a block. The gap between the visible and settled tips is the reorg window, reported as `reorg_window_blocks` in `ServerInfo` (1,000 blocks by default). Wallets scan to the visible tip and use the settled tip for decisions that must not be reversed.

### How long an epoch stays readable

A replaced epoch that a response exposed stays readable for the [configured epoch-pin retention window](../reference/configuration.md#environment-variables) after replacement. An epoch that no response exposed has nothing to pin, so the server releases it as soon as a newer one replaces it. `GetLatestBlock` and `GetLightdInfo` on the compatibility listener expose no epoch, so polling them never extends retention. No other compatibility response exposes one either, so a wallet-serving compatibility reader keeps a replaced epoch only while a request that captured it still reads by it, and never longer than 60 seconds. A workflow that finishes within that window completes across new blocks. After it, a pinned read fails with `FAILED_PRECONDITION` and `CHAIN_EPOCH_PIN_UNAVAILABLE`. The client takes a new snapshot and restarts the whole workflow, not only the failed read. `zinder-client` reports this as `IndexerError::ChainEpochPinUnavailable` with `RetryPolicy::RefreshChainEpoch`.

A retained epoch still answers after a reorg replaces its blocks, because a pin promises that epoch's view, not the current best chain.

A server that has not yet published the pinned epoch, or no longer retains it, refuses the pin with `CHAIN_EPOCH_PIN_UNAVAILABLE`. A visible-tip pin can move between servers backed by different stores, because each server checks the tip itself.

### Reads at one height during a reorg

Reads pinned to one epoch describe one chain. `BlockHeaderBySelector`, `CompactBlock`, and `TreeStateAtHeight` at the same height and epoch return the same block hash, and the tree state is the one after that block. The example below follows one client through a reorg that replaces height 6. The responses come from the test `a_pinned_epoch_keeps_one_snapshot_through_a_reorg_until_its_pin_is_released`, which uses a synthetic Regtest chain, so the hashes repeat a pattern. Protobuf messages are shown as JSON, `payload_bytes` is shown decoded, and `finalState` values are shortened.

The client first reads the tree state at height 6 without a pin:

```json
{
  "chain_view": {
    "chain_epoch": {
      "chain_epoch_id": 1,
      "network_name": "zcash-regtest",
      "artifact_schema_version": 1,
      "created_at_millis": 1774668408000,
      "visible_tip": { "height": 8, "hash": "c8cdbbf1c8cdbbf1c8cdbbf1c8cdbbf1c8cdbbf1c8cdbbf1c8cdbbf1c8cdbbf1" },
      "settled_tip": { "height": 4, "hash": "e4e6dd78e4e6dd78e4e6dd78e4e6dd78e4e6dd78e4e6dd78e4e6dd78e4e6dd78" },
      "sapling_commitment_tree_size": 9,
      "orchard_commitment_tree_size": 6,
      "ironwood_commitment_tree_size": 3
    }
  },
  "height": 6,
  "block_hash": "56da4cb556da4cb556da4cb556da4cb556da4cb556da4cb556da4cb556da4cb5",
  "payload_bytes": {
    "sapling": { "commitments": { "finalState": "011715609d0001…" } },
    "orchard": { "commitments": { "finalState": "0178dde6e40102…" } },
    "ironwood": { "commitments": { "finalState": "01daa66d2b0003…" } }
  },
  "block_time_seconds": 1774668406
}
```

It then sends `at_epoch_id: 1` to `BlockHeaderBySelector` and `CompactBlock` for height 6. Both responses carry the same `chain_view`. The header's `block_id` and the compact block name height 6 with hash `56da4cb5…`, the same hash as the tree state.

Ingest now replaces heights 6 through 8 and publishes epoch 2. An unpinned read at height 6 answers from the new chain. This excerpt shows only the epoch, tips, and block identity:

```json
{
  "chain_view": {
    "chain_epoch": {
      "chain_epoch_id": 2,
      "visible_tip": { "height": 8, "hash": "c9cdbbf1c9cdbbf1c9cdbbf1c9cdbbf1c9cdbbf1c9cdbbf1c9cdbbf1c9cdbbf1" },
      "settled_tip": { "height": 4, "hash": "e4e6dd78e4e6dd78e4e6dd78e4e6dd78e4e6dd78e4e6dd78e4e6dd78e4e6dd78" }
    }
  },
  "height": 6,
  "block_hash": "57da4cb557da4cb557da4cb557da4cb557da4cb557da4cb557da4cb557da4cb5"
}
```

The same three reads with `at_epoch_id: 1` still return exactly the responses they returned before the reorg, while epoch 1 is retained. After the retention window, the pinned read fails:

```json
{
  "code": "FAILED_PRECONDITION",
  "message": "chain-epoch pin is unavailable: ChainEpochId(1)",
  "details": [
    {
      "@type": "type.googleapis.com/google.rpc.ErrorInfo",
      "reason": "CHAIN_EPOCH_PIN_UNAVAILABLE",
      "domain": "zinder.dev",
      "metadata": {}
    },
    {
      "@type": "type.googleapis.com/google.rpc.PreconditionFailure",
      "violations": [
        {
          "type": "CHAIN_EPOCH_PIN_UNAVAILABLE",
          "subject": "chain_epoch:1",
          "description": "requested chain epoch is not retained"
        }
      ]
    }
  ]
}
```

An id the server never served fails the same way. A `CompactBlocksInRange` stream that ends with this reason also carries the settled tip in its metadata, as [Error vocabulary](../reference/error-vocabulary.md) describes.

An epoch pin makes the server answer related reads from the same view. The client can compare the returned heights and block hashes and follow each parent link. To [verify a historical tree state](#verify-a-historical-tree-state) independently, use a proof under a later block whose hash you trust. Lightwalletd clients have no epoch pin or proof call. [Lightwalletd compatibility](../reference/lightwalletd-compatibility.md#gettreestate-and-getlatesttreestate) describes the checks they can make.

`TransparentAddressUnspentOutputs`, `TransparentAddressesUnspentOutputs`, `CompactNullifiersInRange`, and `FullBlocksInRange` hold their epoch across many storage reads. If one of these streams is still running 30 seconds after its epoch leaves retention, the server ends it with `CHAIN_EPOCH_PIN_UNAVAILABLE` after the items it already sent. Those items are not a complete answer. Discard them and read again at a newer epoch, or for a nullifier range [resume it](#resume-a-range-on-one-branch). `CompactBlocksInRange` holds no epoch between its reads, so retention never ends it; [Compact blocks](#compact-blocks) describes how it stays on its header epoch. Every other read is one bounded storage read and finishes on its own.

A reader keeps at most three replaced epochs open. While retained epochs and slow streams hold all of them, it postpones publishing new blocks. After the last retained epoch expires, streams have up to 30 seconds to release their read views. All generations share the configured block cache for each store. The [storage backend](storage-backend.md#how-readers-pin-a-consistent-view) describes the per-generation memory. A burst of blocks that no workflow reads by epoch does not wait on retention, and on a compatibility reader only requests still running when a block arrives can postpone it.

## Data coverage

A server that advertises `chain.read.data_coverage_v1` states which data it holds, so a client can tell missing data from data that does not exist. It states it in two places: an endpoint policy in `ServerInfo.data_coverage`, and the coverage of each response's epoch in `chain_view.coverage`.

The policy names the data classes the endpoint serves:

| Data class | Data | Served |
| --- | --- | --- |
| `BLOCK_HEADERS` | Block identities and headers | Always |
| `COMPACT_BLOCKS` | Compact blocks and compact nullifiers | Always |
| `FULL_BLOCKS` | Consensus-serialized blocks | With `storage.raw_blob_policy = "all"` |
| `TREE_STATES` | Note commitment tree states and subtree roots | Always |
| `POST_QUANTUM_DATA` | Post-quantum inputs and outputs of version 7 transactions | With full blocks |
| `TRANSPARENT_ADDRESS_INDEX` | `WalletIndex` address balances, unspent outputs, history, and spend status | Where the endpoint serves `WalletIndex` |

It also says whether history starts at genesis or at a checkpoint (`history_retention`), and lists the methods that leave a data class out of their responses (`method_omissions`). For complete post-quantum coverage, read full blocks. Native [compact ranges](#compact-blocks) include post-quantum inputs and outputs only when you leave the pool filter empty.

A response's coverage describes its own epoch:

- `history_floor_height` is the first height the store holds.
- `classes` gives the first height each served class covers. Every class is contiguous from that height through the epoch's visible tip.
- `sealed_tip` is the highest settled block stored in an immutable settled segment, or `nothing_sealed` when no block is. It is never above the settled tip. Settled blocks are sealed in segments of up to 4,096 blocks, so the sealed tip usually trails the settled tip. How far it trails depends on the storage engine: RocksDB segments end at multiples of 4,096, and PostgreSQL segments start after the last sealed block.
- `event_floors` gives the oldest retained event of each chain event family, as of the server's newest admitted epoch. A cursor whose next event is below the floor has expired. The store can prune again before its next epoch, so a cursor at or above the floor can still expire, and resuming it then fails with `CHAIN_EVENT_CURSOR_EXPIRED`. Both families share one floor.

Absent coverage means unknown, never complete. A server states coverage only from a reader that holds the response's epoch, current or retained for pins. It leaves coverage out when no reader does: the writer answered at an epoch the reader has not admitted or has moved past, as mempool snapshots, value pools, and pending transactions can, or a chain event comes from an epoch the reader no longer retains. `zinder-client` reads it as `ChainSnapshot::coverage`, and treats coverage that contradicts its epoch, such as a sealed tip above the settled tip, as unknown. `DataCoverage::require` fails on unknown coverage, so a consumer that checks before reading never mistakes missing metadata for complete history:

```rust,ignore
snapshot
    .coverage()
    .require(&[DataClass::CompactBlocks, DataClass::TreeStates], range)?;
```

## Wallet projection construction

The projector bulk-loads the retained canonical block facts through the settled tip and validates the loaded rows after a cold reopen. It refreshes its canonical secondary and applies the remaining replay tail with the shared wallet transition planner (`WalletTransitionPlanner` and `plan_wallet_transition` in `zinder-wallet-projection`). `zinder-wallet-projection` owns the engine-independent transition planning, rollback reversal, `reorg_undo` construction and retention/pruning, settlement fold, `LtHash16` accumulator updates, and accounted byte budgeting behind the `WalletTransitionRead` and `WalletTransitionStore` seam. Storage engines implement synchronous, single-snapshot `WalletTransitionRead` point and batched reads (with default loop implementations on the batched methods, plus optional `read_encoded` and `inspect_reorg_undo` overrides to avoid decode/re-encode copies) and either commit `PlannedWalletTransition` directly (as `zinder-wallet-rocksdb` does in production to assemble its `WriteBatch` with deferred WAL sync) or implement `WalletTransitionStore` to commit each compare-and-swap `WalletTransitionPublication` (`expected_previous_writer_generation`, domain-typed `WalletTransitionBatch`, and updated `READY` control record) atomically. Following starts at the authenticated canonical cursor in that record.

A spent-output row stores the spending transaction ID, block height, transaction index, and input index. The outpoint is the row key. The reader resolves the spending block hash from the wallet's height index. Above the settled tip, undo records carry the source sequence digests before and after the block, created outpoints, unspent outputs displaced by spends of prior blocks' outputs, and inserted address-transaction keys. A rollback restores displaced outputs and their address indexes directly from the undo record. Settlement prunes the undo records at and below the new settled tip.

## Methods

One `zinder-query` listener serves two services. `ChainIndex` serves canonical chain reads, the mempool, broadcast, and discovery, and runs on every deployment that serves the native protocol. `WalletIndex` serves transparent-address reads from the wallet projection, and runs only where a wallet projection is served. Both share one listener, one `ChainIndex.ServerInfo` capability list, and one set of chain epochs, so a visible-tip pin taken from a `ChainIndex` response pins a `WalletIndex` read to the same chain, and the other way around. A pin that a reader cannot honor fails with `CHAIN_EPOCH_PIN_UNAVAILABLE`, whichever service received it. `zinder-client` reaches both through one `RemoteChainIndex` handle.

A `postgres` deployment can hold an optional PostgreSQL wallet projection alongside its canonical store. When no wallet store is configured, `zinder-query` serves `ChainIndex` alone; when a wallet store is configured, `zinder-query` converges canonical snapshots at the wallet's ready source position `E_w` and mounts both `ChainIndex` and `WalletIndex`. It has no ingest control, so it reads the live mempool from the writer's mempool tables, as [Mempool](#mempool) describes, and reads chain value pools from its own `[node]`. Its reader keeps only the best chain, so after a reorg a request pinned to the replaced epoch fails with `CHAIN_EPOCH_PIN_UNAVAILABLE`, where a `rocksdb` reader can still answer it during the pin retention window. Both answers come from the pinned chain or not at all.

The listener advertises a method's capability string only when this deployment can answer it. Call `ServerInfo` and check the capability before you rely on a method. A method that is not advertised fails with `FAILED_PRECONDITION` and `ENDPOINT_CAPABILITY_UNAVAILABLE` before it reads anything.

`ChainIndex` methods:

| Method | Returns | Advertised when |
| --- | --- | --- |
| `VisibleTipBlock`, `SettledTipBlock` | Block identity at the visible or settled tip | Always |
| `BlockIdBySelector` | Height and hash for a height or hash selector | Always |
| `BlockHeaderBySelector` | Typed header at a height or hash | Always. Consensus bytes require `chain.read.consensus_header_v1`. |
| `CompactBlockWitnesses` | Pinned evidence for an ascending shielded compact range | `chain.read.compact_block_witnesses_v1` |
| `HistoryProof` | History paths for one to eight blocks below a trusted anchor | `chain.read.history_proof_v1` |
| `CompactBlock`, `CompactBlocksInRange` | Compact blocks | Always |
| `CompactNullifiersInRange` | Shielded nullifiers per block | Always |
| `FollowBlocks` | Compact blocks, rewinds, and settlement from a height or checkpoint | Always |
| `FullBlock`, `FullBlocksInRange` | Consensus-serialized blocks | Ingest retains block blobs (`storage.raw_blob_policy = "all"`) |
| `TreeStateAtHeight`, `LatestTreeStateCheckpoint` | Sapling, Orchard, and Ironwood tree states | Always |
| `SubtreeRoots` | Completed shielded subtree roots | Always |
| `NetworkUpgradeActivations` | Network-upgrade schedule | Always |
| `Transaction` | Mined or mempool status of one transaction | Always; mined bytes need retained full blocks or a `[node]` endpoint |
| `ChainEvents` | Replayable chain events | Always |
| `ChainEventsResumePoint` | A snapshot and the chain-event cursor that resumes exactly after it | Always |
| `MempoolSnapshot`, `MempoolEvents` | Live mempool contents and changes | Always |
| `ChainValuePoolsAtTip` | Chain value-pool totals at the node tip | Ingest control serves them, or, on PostgreSQL storage, a `[node]` endpoint is configured |
| `StandardFee` | Recommended marginal fee and estimator version | A `[node]` endpoint is configured |
| `BroadcastTransaction` | Typed broadcast outcome | A `[node]` endpoint is configured |
| `ServerInfo` | Network, contract revision, capabilities of both services, broadcast node | Always, not gated |

`WalletIndex` methods:

| Method | Returns | Advertised when |
| --- | --- | --- |
| `TransparentAddressUnspentOutputs`, `TransparentAddressesUnspentOutputs` | Unspent outputs of one or more transparent addresses | Always |
| `TransparentAddressBalances` | Confirmed balance across transparent addresses | Always |
| `TransparentAddressTxIdsInRange` | Transaction ids that touch one transparent address | Always |
| `TransparentOutpointSpendStatus` | Spend status of up to 1,024 outpoints | Always |
| `TransparentAddressChainEvents` | Chain events filtered to blocks that touch 1 to 256 transparent addresses | Always |

"Always" means in the release `zinder-query` binary, for every service it serves. Over RocksDB storage it requires ingest control and a wallet-serving store and serves both services; over PostgreSQL storage it serves `ChainIndex` alone unless a wallet store is configured, in which case it serves both `ChainIndex` and `WalletIndex`. `Transaction`, `MempoolSnapshot`, and `MempoolEvents` also need the writer's live mempool, which a release `zinder-ingest` always serves; [Capabilities](../reference/capabilities.md) lists each condition. Hashes in native messages are 64-character hex strings in RPC byte order. Compact transaction ids are 32 bytes in protocol byte order. [Public interfaces](public-interfaces.md#wire-conventions) owns these conventions.

## Compact blocks

`CompactBlock(height, at_epoch_id)` returns one stored compact block. `CompactBlocksInRange(start_height, end_height, at_epoch_id)` streams every block from the first endpoint through the last: first one header message (`body.header`) with the `ChainView` that answers the whole range, then one `CompactBlock` per height (`body.item`). A server that advertises `chain.read.wide_compact_block_range_v1` accepts any range inside retained history up to the visible tip, so one call can cover a whole first sync. The server reads about 2 MiB of stored blocks at a time and queues at most 16 blocks beyond that read, so a slow client does not make it hold the whole range. A range outside retained history or an unavailable epoch pin fails before the header. One process serves at most 100 compact-block and nullifier streams at once and refuses more with `RESOURCE_EXHAUSTED` and `COMPACT_BLOCK_STREAM_LIMIT_REACHED`; retry after the `grpc-retry-pushback-ms` delay. A stream keeps its place until it sends its last block or fails. A stream its client cancels or drops keeps its place until the read it has already started ends. A stream that keeps reading has no lifetime limit. At the default limit of four range calls per `connection` key, which includes the source port, 25 connections, even from one host, can hold all 100 places. The lightwalletd listener has its own admission. The public listener also applies per-client range admission to `CompactBlocksInRange`, `CompactNullifiersInRange`, and `FullBlocksInRange` together, and refuses an excess call with `UNAVAILABLE` and `BLOCK_RANGE_ADMISSION_REFUSED`; [Wallet block-range admission](../reference/configuration.md#wallet-block-range-admission) gives the defaults and settings.

The header epoch fixes the chain the stream sends, without the stream holding that epoch while it waits for its client. At or below the header's settled tip, ingest never replaces a block, so the server reads those heights from whichever epoch is current. When the stream opens, the server records the hash the header epoch holds at each requested height above the settled tip, at most one per block of the reorg window. A block above the settled tip is sent only when it matches that hash. The server checks a whole read of up to about 2 MiB at once: if a reorg has replaced any block in it, or the current chain no longer reaches the rest of the requested tail, it sends none of that read and ends the stream with `FAILED_PRECONDITION` and `CHAIN_EPOCH_PIN_UNAVAILABLE` after the blocks already sent. Blocks of that read that still match are therefore not sent. [ADR-0003](../adrs/0003-epoch-bound-reads-and-storage-roles.md) decision 8 records this contract.

Set `start_height` above `end_height` to scan from newest to oldest. With `pool_types`, each block carries only the selected Sapling, Orchard, Ironwood, or transparent scan fields and transactions that contribute those fields. The chain metadata still gives the full block's commitment-tree sizes. An empty selection includes every pool. Check the [range capability](../reference/capabilities.md) before sending descending endpoints or a pool selection.

Use `CompactNullifiersInRange` for spend detection without downloading note commitments, ciphertexts, or transparent fields. Each block carries its identity and the selected shielded nullifiers in transaction order. The server reads those nullifiers from canonical `ZSHRNG02` settled segments and the live tail. A nullifier range covers at most 1,000 blocks and reads every page from the epoch it opened on, so a scan pinned to an epoch finishes on that epoch's branch after a reorg while the epoch stays retained. Both range methods share the same stream admission limit.

| Condition | Status and reason |
| --- | --- |
| Nullifier range wider than 1,000 blocks, or a compact-block range that wide on a server without `chain.read.wide_compact_block_range_v1` | `INVALID_ARGUMENT`, `BLOCK_RANGE_TOO_LARGE` |
| More than four pool entries, an unknown pool, or transparent selected for a nullifier scan | `INVALID_ARGUMENT` |
| Height above the visible tip or below the retained history | `NOT_FOUND`, `ARTIFACT_UNAVAILABLE` naming the first missing height |
| Block missing inside retained history | `UNAVAILABLE`, `STORAGE_UNAVAILABLE` (store damage) |
| During a compact-block stream, a block above the header's settled tip replaced or no longer visible | `FAILED_PRECONDITION`, `CHAIN_EPOCH_PIN_UNAVAILABLE` with `settled_tip_height` and `settled_tip_hash`, after the blocks already sent; [resume on one branch](#resume-a-range-on-one-branch) |
| During a nullifier stream, its epoch left retention | `FAILED_PRECONDITION`, `CHAIN_EPOCH_PIN_UNAVAILABLE`, after the blocks already sent; [resume on one branch](#resume-a-range-on-one-branch) |

Canonical history never contains height 0. A complete store retains blocks from height 1.

A compact transaction's `data.fee_zat` holds the fee in zatoshis when Zinder derived one while indexing the block. An absent field means the fee is unknown, not zero. [`CompactTx.fee`](../reference/lightwalletd-compatibility.md#compacttxfee) owns the derivation and lists the transactions that carry no fee.

A compact transaction carries shielded pools alongside script and version 7 post-quantum transparent inputs and outputs (`CompactTransactionData.post_quantum_inputs` and `post_quantum_outputs`, contract revision 22), so post-quantum-only transactions survive in `CompactBlock`. Because `CompactPool` covers only Sapling, Orchard, Ironwood, and script `Transparent` and has no post-quantum variant, native `WalletQueryApi` and `ChainIndex.CompactBlocksInRange` return `post_quantum_inputs` and `post_quantum_outputs` only when `pool_types` is empty and omit them when any explicit `CompactPool` filter is supplied. On the compatibility listener, the lightwalletd adapter accepts `PoolType.PQ_TRANSPARENT` and serves post-quantum compact data when `LightdInfo.pqCompactSupport` is true ([Post-quantum addresses and compact pools](../reference/lightwalletd-compatibility.md#post-quantum-addresses)). Default shielded compatibility ranges (`DEFAULT_RANGE` / `DEFAULT_NULLIFIERS`) still omit post-quantum-only and script-only transactions. A wallet also reads indexed post-quantum coins through [transparent address data](#transparent-address-data).

`zinder-client` validates the range stream. It fails with `IndexerError::MalformedResponse` when the server sends a block before the header, a second header, no header, a header for another network or another pinned epoch, a skipped, repeated, or extra height, a short stream, or a block above the header's visible tip. The client requires contract revision 20 or later and caches the initial validated `ServerInfo` descriptor for capability checks while keeping explicit `server_info()` calls live. For a compact-block range wider than 1,000 blocks, it requires `chain.read.wide_compact_block_range_v1` and sends the range as one call, failing closed with `IndexerError::FailedPrecondition` if the endpoint does not advertise it. Use `ChainSnapshot::scan_compact_blocks` to select pools or scan descending, and `ChainSnapshot::scan_compact_nullifiers` for spends. The remote SDK checks the endpoint's exact capability before it requests either extension.

### Resume a range on one branch

Every range's header carries its epoch's settled tip, in `chain_epoch.settled_tip`. That tip is a settlement cutoff, not the last block the stream sent, and it can lie above or below every sent block. Every later epoch keeps the cutoff block and every block below it. A block sent above the cutoff matched the header epoch when it was sent, but a later reorg can replace it, including blocks sent before the stream ended. A compact-block stream that ends because of a changed block repeats the cutoff in its `ErrorInfo` metadata as `settled_tip_height` and `settled_tip_hash` (RPC byte order). A stream that ends without that status, as on a dropped connection, reports nothing on the wire; take the cutoff from its header. Never substitute a newer epoch's settled tip, which can cover heights a reorg replaced after the stream sent them.

To finish a range that stopped early, whatever the cause:

1. Keep the blocks the stream sent at or below the cutoff height.
2. Discard every block it sent above the cutoff, and any state derived from them.
3. Take a new snapshot and read every requested height you did not keep from it.

Step 3 reads from one epoch whose chain contains the cutoff block, so the result never mixes two branches. Besides the heights the stream never sent, it reads again only sent blocks above the cutoff, at most one reorg window of them. `zinder-client` keeps the header's cutoff for its caller, including on an unpinned call. A range that loses its epoch ends with `IndexerError::CompactRangeEpochUnavailable { settled_tip }`, checked against the header; so does a nullifier range whose epoch left retention, since such a range sent only blocks of its header epoch. Any other server or transport failure after the header ends with `IndexerError::CompactRangeInterrupted { settled_tip, cause }`. Its retry policy is `RefreshChainEpoch` when `cause` can be retried, so a caller resumes from a new snapshot instead of retrying the same pin, after the backoff the cause asks for; a terminal cause keeps its own policy. `IndexerError::compact_range_settled_tip` returns the cutoff from either error when the blocks can be kept by it. It returns `None` when the range ended before its header, or when the server broke the stream contract, whether as a bare `MalformedResponse` or one nested as an interruption's cause: the cutoff establishes settlement for the opening chain, but a response that broke the contract may already have sent wrong blocks below it. Discard the partial range then, or verify it independently; the nested error still carries the cutoff for diagnostics. A settled tip a server reports before a call's header is never used as that call's cutoff, because such a call sent no blocks; the client ends such a call as a plain unavailable pin. The client does not read the epoch a status names in its precondition detail.

The client learns an unpinned range's cutoff only when the range ends. To save progress durably while a range runs, pin it to a snapshot, whose settled tip is known before the first block, and verify the saved block against the chain before keeping state built on it after a restart.

### Restore newest-first

A restoring wallet can scan from the tip down to its birthday and learn which of its notes are unspent before the oldest blocks arrive. No request names a nullifier, a note, or a transaction ID, so the server learns only which heights and pools the wallet read. Zinder never accepts a wallet's shielded nullifiers; [ADR-0014](../adrs/0014-consumer-neutral-wallet-data-plane.md) decision 13 explains why.

1. Read `CompactBlocksInRange` with `start_height` above `end_height` and `pool_types` set to the pools the wallet holds. Trial-decrypt each block's outputs and actions, and keep each block's commitments of those pools.
2. Keep every nullifier you scan, whether or not it belongs to a note you have found yet. Newest-first, a spend arrives before the note it spends, so a note found later is checked against nullifiers already scanned.
3. Defer a range that is too dense to scan now, and continue below it. Record the deferred range.
4. Treat a note as known unspent only after its nullifier has been checked against every block above its height. This is the skipped-range rule: a note found below a deferred range stays pending until that range is checked. `CompactNullifiersInRange` checks a deferred range for spends without downloading outputs.
5. Scan each deferred range for outputs before treating the balance as complete, because a deferred range can hold notes the wallet received.

A note found above every deferred range is known unspent as soon as the scan passes it, unless a scanned nullifier spends it.

A known-unspent note becomes spendable once the wallet holds its witness, the note's Merkle authentication path at an anchor the wallet accepts, such as a block a chosen number of confirmations below the tip. Build the witness forward, in ascending height order:

1. Take the lowest height of the scanned interval that contains the note and the anchor. Read `TreeStateAtHeight` for the block just below it, which gives each pool's commitment tree after that block, as [Tree states and subtree roots](#tree-states-and-subtree-roots) describes.
2. Append that pool's commitments from every block from the interval's first block through the anchor, in ascending height and transaction order, and mark the note's position as it is appended. Each block's `chain_metadata` gives the pool's tree size after the block, so check the appended count against it.
3. The tree after the anchor block gives the note's witness at that anchor. Keep appending as new blocks arrive to move the anchor forward.

A pool-filtered range still carries every commitment of the selected pools, so a newest-first scan already holds the commitments the witness needs. A nullifier pass does not: a note below a deferred range needs that range's commitments, or the subtree roots that cover it, before it can be witnessed at an anchor above the range.

Pin each range to one snapshot and [resume on one branch](#resume-a-range-on-one-branch) after an interruption, exactly as for an ascending scan.

<a id="follow-blocks"></a>

## Handle forks with FollowBlocks

Use `ChainIndex.FollowBlocks` to keep a local copy of the chain up to date. If a fork replaces blocks, the server tells you how far to rewind. For an app that only needs the ranges that changed, [subscribe to chain events](chain-events.md).

Call `FollowBlocks(start, family)` with the first height to apply or a checkpoint the stream issued earlier. The stream stays open and sends four kinds of steps.

| Step | Meaning |
| --- | --- |
| `Apply { block, checkpoint }` | The next compact block. It extends the last applied block. |
| `Rewind { fork_point, checkpoint }` | A reorg replaced applied blocks. Undo every block above `fork_point`, the exact common ancestor of the applied branch and the chain. The new branch follows as `Apply` steps, from the stream's first height when `fork_point` is below it. |
| `Settle { settled_tip }` | Applied blocks at or below `settled_tip` are below the reorg window and will never be rewound. A stream settles only blocks it applied, never below its first height. |
| `Idle { freshness }` | The stream sent no other step for 10 seconds. `freshness` is the writer's current [chain freshness](#chain-freshness). |

Apply each step's effects and save its checkpoint in one transaction, then resume from that checkpoint after a restart or a dropped stream. The checkpoint is an opaque, versioned token that names the network, the family, and the last applied block. The store's cursor key authenticates it, so only the store that issued it accepts it. A checkpoint from another store, another network, or the other family fails with `INVALID_ARGUMENT` and `FOLLOW_CHECKPOINT_INVALID` before anything is sent.

On every pass, the server checks the caller's last block against the current chain. A block still on the chain continues the stream above it. A block a reorg displaced is looked up in the displaced-block archive and walked back to the first ancestor still on the chain, which the `Rewind` names, so the same rewind arrives after a restart from a saved checkpoint as on a live stream. A block above this reader's visible tip, as after a failover to a lagging replica, waits until the reader reaches it. A block that is neither on the chain nor in the archive gets two more passes, one per new chain epoch or idle interval, for a reader that has not yet reached the epoch that issued it. When the archive no longer reaches the common ancestor, or those passes do not resolve the block, the stream fails with `FAILED_PRECONDITION` and `RESNAPSHOT_REQUIRED`, at open or as its last item, and the consumer rebuilds its state from a fresh snapshot.

The `SETTLED` family sends only blocks at or below the settled tip and never rewinds. If a block it sent leaves the chain, it ends with `RESNAPSHOT_REQUIRED`. `zinder-client` exposes the stream as `RemoteChainIndex::follow_blocks`, which also fails with `IndexerError::MalformedResponse` when the server sends a block that does not extend the last one, a rewind that does not go below it or goes below a settled tip, or a settled tip that is above the last block, another block at the last block's height, below an earlier settled tip, or, once the stream's first height is known, before its first block or below that height. Only the first block after a rewind below the caller's first height may skip ahead, and only to that height.

An upgrade hold lets `FollowBlocks` continue on the last decodable chain. A reorg halt ends an open stream with `REORG_WINDOW_EXCEEDED`. After recovery, reopen the stream from the last saved checkpoint.

A stream holds one of the process's compact-block stream places, described under [compact blocks](#compact-blocks), while it reads blocks and until the client has read every step it queued, including the failure that ends it. A caught-up stream holds none and reads again when its reader publishes a new chain epoch. A stream that opens while every place is taken fails with `RESOURCE_EXHAUSTED` and `COMPACT_BLOCK_STREAM_LIMIT_REACHED`. A later pass waits for a place and keeps sending `Idle` steps while it waits. An open stream also counts against its client's block-range quota until it closes, and an excess stream fails with `UNAVAILABLE` and `BLOCK_RANGE_ADMISSION_REFUSED`.

## Authenticate a shielded scan

For a Rust example, see [how to choose a trusted block and verify a range](../reference/verified-scans.md).

A server can leave a note commitment unchanged while altering the ciphertext
a wallet needs to recognize the payment. Checking the tree state alone
would miss that change. With the `history-proofs` SDK feature, call
`index.authenticated_scan(range, &anchor, pin)` to check the shielded scan
fields before passing any compact block to the wallet.

Choose a later height and hash independently of the server. Request 1 to
1,000 ascending blocks, inclusive. The first block's parent must be at or
after Heartwood and the last block must be below the anchor. Use a wallet
checkpoint to establish the starting tree sizes. ZIP 221 commits to roots
without separately committing to absolute tree sizes.

`AuthenticatedScan` returns the verified prior state, shielded compact
blocks, and verified end state. Each block carries its height, hash, parent,
time, and running tree sizes. The SDK checks transaction positions and IDs,
nullifiers, note commitments, ephemeral keys, and the first 52 bytes of each
encrypted note. It checks the size increments from the starting frontiers
through the final state. A wallet should compare its own final roots and
sizes before committing scan progress.

The result excludes transparent data, fees, memos, and transaction
authorization. The caller still chooses the chain and the anchor. A valid
scan gives no assurance that the anchor is current or on the most-work
chain. Ordinary compact reads and lightwalletd keep their existing behavior.

### How the range is checked

1. Request one `HistoryProof` for the parent of the first block and the
   final block. Pin both tree states, the shielded stream, and every witness
   page to the same visible tip. Check both paths against the trusted anchor.
2. Count the transactions that touch each shielded pool in each block. Use
   those counts, block identity, time, target, and final roots to reconstruct
   the history leaves. The boundary paths, peaks, and upgrade bridges cover
   the range with complete subtrees. Fold the leaves and compare every
   subtree with the authenticated node in the proof.
3. For each block with activity, check the header against its proven hash
   and rebuild every transaction ID in order, including transactions without
   shielded fields. Compare the resulting Merkle root with the header.
   Check the disclosed version 4 transactions against the compact fields
   only after their IDs match the authenticated root.
4. Bind both states to their proven leaves. Reject a gap, duplicate,
   changed field, invalid witness, or inconsistent tree size before returning
   any part of the range.

### Compact witness encoding

`CompactBlockWitnesses` requires `at_visible_tip` and 1 to 128 consecutive
heights. It returns a nonempty prefix of the range, up to 3.5 MiB. Resume
at the first omitted height with the same pin. One block's transaction
evidence can occupy up to 3 MiB.

Each witness carries the height and `bits`. `final_roots` concatenates the
32-byte roots in history-node byte order for Sapling, Orchard, and Ironwood,
in that order. On upgrade activation it includes all active pools. At other
heights it includes only pools with at least one transaction. The wallet
counts each pool's transactions from the compact fields and carries the
previous root forward for every omitted pool. A block with no shielded
transactions has empty `transactions`. Hiding an active pool would change
the authenticated history leaf.

For an active block, `transactions` starts with the consensus header, the
CompactSize transaction count, and one opening per transaction in block
order. Compact transaction indices identify which slots have scan fields.
The wallet rejects unused bytes, duplicate IDs, and a 64-byte legacy
preimage that could stand for a Merkle branch. All integers in the
transaction format use consensus little-endian encoding.

| Version | Opening |
| --- | --- |
| 4 | Byte `04`, CompactSize byte length, and the serialized transaction. |
| 5 or 6 | First 20 header bytes of the transaction, 32-byte transparent digest, then the complementary fields of the nonempty shielded bundles in pool order. The header includes the version and branch ID. |

A nonempty Sapling bundle adds its eight-byte balance, the 32-byte
noncompact spend digest if it has spends, and the memo and noncompact
output digests if it has outputs. Each action bundle adds its memo and
noncompact digests, one flags byte, and its eight-byte balance. A version
5 Orchard bundle also adds its 32-byte anchor. Version 6 permits Ironwood.

If a block has shielded activity, even a transparent version 7 transaction
requires an opening. Zinder cannot produce that opening, so
`CompactBlockWitnesses` returns `FAILED_PRECONDITION` with the reason
[`ENDPOINT_CAPABILITY_UNAVAILABLE`](../reference/error-vocabulary.md#failed_precondition).
This can happen even when the server advertises
`chain.read.compact_block_witnesses_v1`. Any range that includes the same
block will fail. This limit affects authenticated scans only. Wallets can
still request [post-quantum compact data](../reference/post-quantum.md#scan-without-sending-an-address)
over lightwalletd.

### Range limits and recovery

The SDK buffers at most 64 MiB of decoded transaction fields and 64 MiB of
witness payload per call. On `IndexerError::AuthenticatedScanTooLarge`,
request a shorter range from the same start. If a caller pin expires, discard
the range. Without a caller pin the SDK can repeat the entire attempt once.
A displaced anchor requires a decision by the caller. No failure switches
the wallet to an unchecked stream.

The method needs `storage.full_blocks` and `storage.light_client_proofs`.
See [canonical read costs](storage-backend.md#compact-witness-reads) and
[shared proof admission](#reorgs-and-limits).

## Full blocks

`FullBlock(height, at_epoch_id)` returns one consensus-serialized block. `FullBlocksInRange(start_height, end_height, at_epoch_id)` streams an inclusive range of at most 1,000 blocks and repeats the `ChainView` on every chunk. The server reads 16 blocks at a time and buffers at most 4 chunks, so a slow client does not make it hold the whole range.

Full blocks exist only when ingest writes raw block segments, which requires `storage.raw_blob_policy = "all"` (`storage.full_blocks = true`). Under `none` the methods are not advertised. A missing block inside an `all` store returns `NOT_FOUND` with `ARTIFACT_UNAVAILABLE`. Changing an existing store to `all` requires a rebuilt store.

## Block identity and tips

`VisibleTipBlock` and `SettledTipBlock` return the block at the epoch's visible or settled tip.

`BlockIdBySelector` resolves a height or a block hash against the best chain of the answering epoch. A hash that is unknown or belongs to a displaced block returns `NOT_FOUND` with `BLOCK_NOT_IN_BEST_CHAIN`. So does a height above the visible tip. A hash never resolves to the replacement block at the same height.

`BlockHeaderBySelector` resolves a height or hash against the canonical best chain in the request's epoch. For the header fields and how to get the consensus-serialized header, see [Capabilities](../reference/capabilities.md#native-index-capabilities).

## Chain freshness

Every native `ChainView`, every chain event, and every `Idle` step of `FollowBlocks` carries the canonical writer's attestation as `ChainFreshness`, so a client can tell a quiet chain from a stalled index. Each view carries the attestation current when the server sends it, so every `FullBlocksInRange` chunk and chain event has its own, and a range that states its view once, in its header, states it as of that header. It holds the time of the writer's last node observation, the age of that observation in milliseconds rounded up, the block the writer confirmed against its node, and the node's committed and estimated heights. Its state is one of:

| State | Writer condition |
| --- | --- |
| `CURRENT` | Ready, and the node has no block the writer has not committed. |
| `CATCHING_UP` | Committing, but the node reports blocks the writer has not committed, or the node reports that it is still syncing from its peers. |
| `AWAITING_REPLACEMENT` | The writer has not yet confirmed that its node still holds the stored tip: while it starts, while it replaces a tip its node abandoned, or after it switches to another node. |
| `DISCONNECTED` | The writer cannot reach its node, or the node lacks a required capability. |
| `PARKED` | The writer stopped committing and needs an operator, as after a reorg deeper than its window or below an upgrade this build cannot decode. |
| `UNKNOWN` | No writer observation, or one older than 20 seconds, twice the `Idle` interval. |

Only `CURRENT` and `CATCHING_UP` carry the confirmed block. When conditions overlap, `PARKED` comes first, then `DISCONNECTED`, then `AWAITING_REPLACEMENT`. A node that only reports an old tip does not make the writer `CATCHING_UP`, because a quiet chain reports the same.

Over `rocksdb` storage, the reader takes the attestation from the writer's ingest-control `WriterStatus`. A status without a usable attestation keeps the last one, which keeps aging, only while the writer reports the same schedule; a status with another revision or table makes the reader forget it. Over `postgres` storage, the writer publishes it to the `writer_freshness` table every second while it holds the writer lease, and the reader measures its age with the database clock, so the two hosts' clocks do not need to agree. The reader reuses one read of the table for 500 milliseconds and ages it from the moment it sent the query, so the database round trip always counts toward the age. It refreshes the read one request at a time, so a slower earlier read never replaces a later one. The reader counts an attestation only while its lease term is the current one, so a writer that takes the lease, including a release that publishes no attestation, never inherits its predecessor's. Clients decide whether to accept a stale tip from its freshness state.

A reorg deeper than the writer's window closes the traffic gate. A PostgreSQL writer records the halt before it releases the lease. Once a reader sees the halt, it refuses requests with `REORG_WINDOW_EXCEEDED` even after the freshness attestation expires. [Readiness](../reference/readiness.md) describes recovery.

### Confirm a tip before publishing

A plugin publishes output built through a tip only after `zinder-client`'s `RemoteChainIndex::confirm_current(candidate_tip)` confirms that tip. The call reads the block at the candidate's height with `BlockIdBySelector` and decides from the block and the attestation in the same `ChainView`:

| Result | Condition |
| --- | --- |
| `Withheld(Displaced)` | The chain the writer confirmed has another block at the candidate's height: the confirmed block itself, or the served block there when the writer confirmed a block above it on the served chain. The reason names that block. |
| `Withheld(AboveServedTip)` | The served chain ends below the candidate, as on a replica that has not caught up, while the attestation still confirms a block and is under 20 seconds old. |
| `Withheld(StaleWriter)` | The attestation confirms no block: its state is neither `CURRENT` nor `CATCHING_UP`, or it is at least 20 seconds old. A server that relays no attestation always lands here, even for a candidate above its tip. |
| `Withheld(Unconfirmed)` | The writer has not confirmed the served chain through the candidate's height: its confirmed block is below the candidate, or not on the chain this reader serves, as on a replica that lags its writer, or it changed during the check. Ask again shortly. |
| `Current` | The served chain holds the candidate, and the writer confirmed the candidate or a block above it on the same chain. |

When the confirmed block is above the candidate and below the served tip, the client reads the confirmed block's height a second time, pinned to the first read's epoch, so both reads see one chain. A reader that no longer retains that epoch leaves the candidate `Unconfirmed`. The pinned reply carries the writer's latest attestation: one that confirms no block returns `StaleWriter`, and one that confirms another block returns `Unconfirmed`. When the first read finds no block at the candidate's height, the client reads the visible tip and its attestation, and reads the block once more if the tip has reached the candidate. A `Current` confirmation expires when the attestation turns 20 seconds old, the age at which a reader stops vouching for it, counted from when the first read was sent. A check whose first read ends after that returns `StaleWriter`, and so does one whose second read has not answered by then, without waiting for it. The client checks the attestation before the served block, so a lagging replica never reports a block its writer abandoned as the replacement. Publish before its `valid_until`, or confirm again.

## Verify a historical tree state

To verify the state after Mainnet block 903,000, a wallet needs an
independently trusted block at height 903,001 or later. Each header commits
to history through its parent. Heartwood activation at 903,000 is the first
provable Mainnet height.

Use `ChainIndex::verified_tree_state_at(height, &anchor, None)` with the Rust SDK's
`history-proofs` feature. The SDK pins `HistoryProof` and `TreeStateAtHeight`
to one view. It checks the returned height, block hash, and time, then
recomputes the final Sapling, Orchard, and Ironwood roots from the frontiers
for the pools active at that height. It returns a `VerifiedTreeState` only if
they match the authenticated history leaf. The anchor must come from a source
your wallet already trusts, such as a locally validated chain or a checkpoint.
An endpoint can otherwise prove a consistent fork of its own choosing.

For a scan from height B through E, pass B minus one and E to
`ChainIndex::verified_tree_states_at` with the same anchor. The SDK requests
one proof, reads the tree states under the same pin, and returns both in the
requested order. If a read loses an implicit pin, the SDK discards every
state and can retry the whole batch once. With an explicit pin, the caller
decides when to restart. Zally compares the scan's final block, roots, and
tree sizes with the returned end state before committing. The size check
establishes agreement with the downloaded frontiers. ZIP 221 commits to
the roots without separately authenticating the number of leaves.

A reader that advertises `chain.read.data_coverage_v1` reports the pinned
epoch's coverage on proof and header responses. `BLOCK_HEADERS` and
`TREE_STATES` describe the retained data. Check
`chain.read.history_proof_v1` separately to discover whether the reader can
prove a historical block. Neither the sealed tip nor the visible tip serves
as a trusted anchor by itself.

### Read both responses in the same view

For example, the [Mainnet birthday proof](../../crates/zinder-client/tests/fixtures/history-proof/mainnet-birthday.bin)
authenticates block 1,687,103 under block 1,687,120. Pass the proof response's
`chainView.chainEpoch.visibleTip` to `TreeStateAtHeight` as `atVisibleTip`.
The following excerpt shows the tree-state response in the
[SDK replay](../../crates/zinder-client/tests/integration/history_proof/replay.rs).
The visible tip happens to equal the anchor in this example. In a newer view,
the tip can be later than the anchor.

```json
{
  "chainView": {
    "chainEpoch": {
      "visibleTip": {
        "height": 1687120,
        "hash": "0000000000cfe1f0e40f455a959238fa0d067f0105abe278fb6c6fe69edf0576"
      }
    }
  },
  "height": 1687103,
  "blockHash": "000000000162bdf56998ca7703adad22cdce21252f6354c077e82ccf434e761f",
  "blockTimeSeconds": 1654019287
}
```

The excerpt omits `payloadBytes` and unrelated view metadata. The
[decoded payload](../../crates/zinder-client/tests/fixtures/history-proof/mainnet-birthday.json)
contains the Sapling frontier. To verify it, derive its root and compare it
with the root proven for 1,687,103. Checking the visible tip alone only
establishes which view answered.

### Example across NU7

A Mainnet wallet with an anchor at 3,593,347 can request two blocks together.
The hash uses RPC display order. A caller that also reads tree states should
include the same `at_visible_tip` pin on each call.

```json
{
  "anchor": {
    "height": 3593347,
    "blockHash": "00000000012407f887b96d34c09ec5982db59a81d5a527de3c27bea41496ed70"
  },
  "leafHeights": [3543404, 3593346]
}
```

The response contains the serving `chain_view` and two `epochs`, oldest
first. The [complete Mainnet fixture](../../crates/zinder-core/tests/fixtures/history-proof/mainnet-nu7-crossing.json)
encodes proof bytes in hex for offline verification. Its hash fields are in
consensus byte order.

| Tree | Committing header | Paths | Shared peaks |
| --- | --- | --- | --- |
| NU6.3 | 3,543,405 | 3,543,404 | 9 |
| NU7 | 3,593,347 | 3,543,405 and 3,593,346 | 7 |

Header 3,543,405 closes the NU6.3 tree. The first path in the NU7 tree proves
that activation block under the trusted anchor. A verifier uses the trusted
network schedule to derive the branch IDs, node versions, spans, and left or
right positions. It checks each leaf and sibling path against the shared
peaks and the resulting root against the committing header. From NU5 the
header commitment also covers that block's authorization root and the fixed
zero terminator. The SDK checks each committing header's declared target,
network limit, and Equihash solution. This does not establish contextual
difficulty, most-work chain selection, or the completeness of compact blocks.

### Reorgs and limits

A retained view can still prove its original branch. If the view is gone,
`CHAIN_EPOCH_PIN_UNAVAILABLE` means the wallet must restart the read in a fresh
view. On PostgreSQL a reorg can displace the pin before the next reader
refresh. A request using that pin returns the pin error even if the requested
header or anchor is above the cached tip or the anchor names a replacement
block at that tip. If a fresh view no longer contains the named anchor,
`HISTORY_ANCHOR_UNAVAILABLE` means the wallet should check its trusted source
and the server's sync progress. Never switch to a server-supplied replacement
hash automatically. A proof failure never returns an unchecked tree state.

The request accepts one to eight distinct heights from Heartwood through
the anchor's parent. The response has at most 16 committing headers, 512
encoded nodes including repeated siblings, and 256 KiB. The server combines
lookups for the same height, so it reads at most 528 distinct proof rows.
Reduce the batch on `HISTORY_PROOF_TOO_LARGE`.

Proof, compact witness, and consensus-header reads share a limit across published views of
one reader. Each reader accepts up to six requests including waiters.
At most two storage reads run at once. Cancelling a waiting request frees
its place immediately. Once admitted, a read keeps its slot until the
storage operation finishes, even if the client disconnects.

A reader shares 16 credits across those requests and recovers one every 5 ms.
A consensus header costs one credit. A witness page costs four credits.
A proof costs one per 32 distinct
rows, rounded up and capped at four. Nearby heights can share most of
their rows. Under sustained load this allows up to 200 small reads or
50 large proofs per second, subject to storage latency. The 150 ms
admission deadline includes both the queue and pacing. Retry with backoff on
`HISTORY_PROOF_LIMIT_REACHED`. Ordinary header and tree-state reads use
their own limits.

## Tree states and subtree roots

`TreeStateAtHeight(height, at_epoch_id)` returns the Sapling, Orchard, and Ironwood note commitment tree states after the block at exactly `height`. The response height always equals the requested height. The server never asks the node.

RocksDB first sync stores a checkpoint at every height by default with
`wallet-serving` coverage and Explorer views off. PostgreSQL writes a
checkpoint at every constructed height with the `light-wallet` deployment
profile. PostgreSQL Explorer and ingest without a deployment profile, and
RocksDB with Explorer views or `explicit` coverage, default to checkpoints
every 100 blocks and at the build tip. Live following stores one per block.
The RocksDB background pass fills missing settled checkpoints according to
the selected policy. See [Chain ingestion](chain-ingestion.md#tree-state-densification).

A height with a checkpoint is read directly: the stored frontier bytes are served as written, with only their framing checked, no hashing, and the stored roots left unread. Every checkpoint is validated when it is written: each frontier is a canonical encoding, derives its stored root, and belongs to the pool it is stored for. The bytes and root cannot show that last binding on their own, because every empty tree encodes as the same bytes and Orchard and Ironwood trees share a hash function. RocksDB block checksums, and PostgreSQL page checksums when the cluster enables them, detect corruption at rest. On both engines, ingest checks every settled row again in the background, as [Chain ingestion](chain-ingestion.md#tree-state-verification) describes. Any other height is rebuilt from the nearest checkpoint below it and the stored compact blocks in between, which replays at most 99 blocks. A rebuild parses that seed checkpoint in full and re-derives its roots before it appends to it.

Two reads that replay the same number of blocks can use different amounts of CPU. Each shielded note commitment updates its pool's Merkle tree, so blocks with more commitments take more hashing. Before serving the result, the reader decodes each canonical frontier and compares its position, leaf, and other frontier nodes with the tree it just rebuilt. Wallet responses carry only the frontier bytes, so this check requires no final root computation. Concurrent requests for the same height on one reader generation can share this work, including verification of the seed checkpoint. A replacement reader rebuilds against its own storage. The reader can also reuse up to 1,024 settled answers within an 8 MiB budget via a settled-chain LRU cache that survives tip appends with one canonical header check on settled-tip advance and resets on forks, schedule revisions, or retention changes.

The query hands each tree state to its adapters as typed per-pool frontier bytes. Native `TreeStateAtHeight` and `LatestTreeStateCheckpoint` encode them as the `z_gettreestate`-shaped JSON `payload_bytes`, with an entry only for each pool active at that height. The lightwalletd adapter hex-encodes the same bytes into its per-pool strings and returns an empty string for an inactive pool.

| Condition | Status and reason |
| --- | --- |
| Height above the visible tip, or below the parent of the store's first retained block | `NOT_FOUND`, `BLOCK_NOT_IN_BEST_CHAIN` |
| A request needs reconstruction and its admission deadline expires, or every waiting place is taken | `RESOURCE_EXHAUSTED`, `TREE_STATE_REPLAY_LIMIT_REACHED` |
| A required seed checkpoint or retained header is missing, or replayed history does not link or reach the recorded tree sizes | `UNAVAILABLE`, `STORAGE_UNAVAILABLE` (store damage) |

Stored checkpoints and settled cache hits bypass rebuild admission. Each process has one rebuild slot per available CPU. The default wait for a slot is 2 seconds, with a maximum setting of 5 seconds. The same deadline applies across reader replacements. Set `query.tree_state_replay_wait_ms` for native query or `compat.tree_state_replay_wait_ms` for wallet-serving lightwalletd.

On PostgreSQL light-wallet deployments, preparation admits one replay per
available CPU, with a minimum of two slots to overlap reads with hashing.
Preparation reads the target header and projects shielded commitments without
reading transparent supplements. A prepared replay gets a fresh wait of
`compat.tree_state_replay_wait_ms` for a hashing slot. It releases its
preparation slot when the hashing worker starts or when its last caller
disconnects while it waits for hashing.

A reorg can replace the pinned tip between seed selection and the PostgreSQL
replay-plan read. The plan checks the pin again before reading the replay
inputs. A missing pinned header at or below the published tip is storage damage.
See [lightwalletd tree-state statuses](../reference/lightwalletd-compatibility.md#gettreestate-and-getlatesttreestate)
for the retry response when a reorg invalidates the pin.

The default waiting capacity is 64 requests per hashing slot. A request joining an existing rebuild uses one waiting place, including while the rebuild is running. Set `query.tree_state_replay_waiters_per_slot` or `compat.tree_state_replay_waiters_per_slot` to a value from 1 to 256. A disconnect releases the caller's place. Other callers keep their place in the queue and can still receive the answer. When the last caller leaves, the worker can stop at its next cancellation check. The slot becomes available when the worker exits.

A single rebuild in dense history can exceed the default 2-second wait. Retry a refused request after a short delay. `zinder_query_tree_state_replay_refusals_total` counts refusals by reason.

`LatestTreeStateCheckpoint(at_epoch_id)` returns the newest stored checkpoint at or below the visible tip.

`SubtreeRoots(shielded_protocol, start_index, max_entries, at_epoch_id)` returns completed subtree roots in ascending index order. `max_entries` must be 1 to 1,024. Zero fails with `INVALID_ARGUMENT`, and a larger value with `INVALID_ARGUMENT` and `SUBTREE_ROOT_RANGE_TOO_LARGE`. A start index at or past the number of completed subtrees returns an empty list. A checkpointed store can serve roots from before its checkpoint when it has complete-prefix coverage. Requesting an earlier root that the store lacks returns `NOT_FOUND` with `ARTIFACT_UNAVAILABLE`. See [Schema admission](storage-backend.md#schema-admission). `root_hash` carries raw bytes.

Both engines return `UNAVAILABLE` with `STORAGE_UNAVAILABLE` if a completed root is missing within the store's coverage. PostgreSQL also returns this error if the completing block's header is missing. It reads the completing hash from that header. `RocksDB` stores the completing hash with the root.

## Network-upgrade schedule

`NetworkUpgradeActivations` returns the consensus branch id, name, and activation height of each network upgrade, in ascending height order. This is the schedule ingest admitted from its node when it started, served with the current epoch; a node that changes its table takes effect at the next ingest restart. From contract revision 23, a request that sets `include_chain_view` also receives `chain_view` at field tag 2, because `activations` holds tag 1, and the endpoint advertises `chain.read.network_upgrade_schedule_v1`. Only that request keeps the serving pair readable for pins once it is replaced, because its answer names the epoch; a request without the field gets the table alone, so a client that polls the table holds no generation. The server reads the schedule and the view from one serving pair, so `chain_view.chain_epoch` is the epoch the schedule was served with, even across a writer restart that admits a new schedule revision. A wallet decides whether each upgrade is active by comparing its activation height with `chain_view.chain_epoch.visible_tip.height`, without a second request that could see another epoch. `zinder-client` returns both from `ChainIndex::network_upgrade_schedule`, with the view's `freshness`. That is the canonical writer's attestation as the reader relays it, not a check of the returned tip: a reader can serve an older or replaced tip while its writer reports `Current` or `CatchingUp`. The writer can admit a schedule revision without moving its tip, and revisions count from 1 in each store, so a writer restarted against a rebuilt store can report the revision an older serving pair holds for a different table. Each attestation therefore names the schedule it was made with by revision and activation-table fingerprint: the writer's status on RocksDB, and the store's admitted schedule read with the attestation on PostgreSQL, where the read is also bound to the reader's store generation. The server relays the attestation on a schedule answer only when the serving pair holds that revision of that table, and otherwise relays it as `Unknown` without a confirmed block, so a `Current` attestation never vouches for an older or rebuilt-away table at an unchanged tip. A wallet treats the returned tip as current, before it treats a difference from its own schedule as a divergence, only while `NetworkUpgradeSchedule::current_tip_deadline` returns a deadline: the state is `Current`, `confirmed_block` is that tip, and the attestation's remaining lifetime under the 20-second bound, counted from a monotonic time taken before the request, has not run out. The method requires `chain.read.network_upgrade_schedule_v1` on the admitted channel and on every retry channel, and refuses an endpoint without it with `FailedPrecondition`; `ChainIndex::network_upgrade_activations` still reads the table alone from revision 20. Wallets compare the schedule with their own consensus parameters before they open or migrate wallet state. [ADR-0008](../adrs/0008-consensus-parameters-from-the-node.md) explains where the schedule comes from.

## Transactions and status

`Transaction(transaction_id, at_epoch_id)` returns where a transaction is, as a `TransactionLocation` with one of two arms:

- `mined`: block height, hash, and position; `chain_context` with the consensus branch id, block time, and confirmations computed against the answering epoch's visible tip; and `raw_transaction_bytes`. The server reads retained full blocks or retrieves the exact bytes from the verified cold-byte source and checks them against the indexed digest. A located body the cold-byte source does not return fails the lookup with `TRANSACTION_BODY_UNAVAILABLE`. `chain.read.transaction_bytes_v2` says every body is available now; see [Capabilities](../reference/capabilities.md#native-index-capabilities).
- `in_mempool`: the live `MempoolEntry`, including raw bytes. The [opaque-entry rules](#opaque-mempool-entries) describe when decoded facts are available.

Without an epoch pin, the server reads the canonical chain first. On a miss, it asks the writer's live mempool: through ingest control with a 15-second timeout over RocksDB storage, or in the writer's mempool tables over PostgreSQL storage. With a pin, the lookup locates the transaction in that epoch's canonical chain and skips the mempool. To learn whether a transaction is pending, make an unpinned lookup.

A caller that needs only where a transaction is, such as a wallet asking whether a payment is mined, sets `status_only` on the request. The `mined` arm then carries the block location and `chain_context` without `raw_transaction_bytes`, the server never reads the body, and a located transaction is never answered with `TRANSACTION_BODY_UNAVAILABLE`, even on a store that follows a pruned node. Pinning, the mempool fall-through, and absence work as without it. Servers advertise `chain.read.transaction_status_v1` from contract revision 19. A server without it ignores the field and reads the body, so `zinder-client`'s `transaction_status` checks the capability first and refuses with `FailedPrecondition` when it is missing. It also rejects a status-only answer that carries `raw_transaction_bytes` with `IndexerError::MalformedResponse`, because such a server ignored the selector or read the body. A request without `status_only` answers exactly as before.

### Absence

"Not found" is an answer, and the server returns it only when it can prove it. The response is `NOT_FOUND` with `TRANSACTION_NOT_FOUND` when all of these hold:

- the answering epoch's canonical chain has no record of the transaction, searched from height 1 through its visible tip;
- the store retains complete history from height 1;
- for an unpinned lookup, the writer's mempool, answering at the same epoch, has no record either.

`ErrorInfo.metadata` carries `chain_epoch_id`, `first_covered_height` (always `1`), `visible_tip_height`, `visible_tip_hash`, and `covers_mempool`. The genesis coinbase at height 0 is never indexed and reads as absent. The mempool half of an unpinned absence is best effort around block boundaries; the canonical half is exact. [ADR-0018](../adrs/0018-transaction-facts-status-and-broadcast.md) records why.

Every other miss is an error. Treat none of these as "the transaction does not exist":

| Condition | Status and reason |
| --- | --- |
| Store history starts after a checkpoint; unpinned lookups reach this only after a mempool miss | `FAILED_PRECONDITION`, `CANONICAL_HISTORY_UNAVAILABLE`, `metadata["first_available_height"]` |
| Pinned epoch no longer served, or the writer's mempool is not yet coherent with its epoch | `FAILED_PRECONDITION`, `CHAIN_EPOCH_PIN_UNAVAILABLE` |
| The mempool answered at a different epoch than the canonical read | `NOT_FOUND`, `CHAIN_EPOCH_MISSING`; retry |
| The writer answered the mempool miss without a typed absence | `NOT_FOUND`, `ARTIFACT_UNAVAILABLE` without `ResourceInfo` |
| Storage fault on a visible transaction | `NOT_FOUND`, `ARTIFACT_UNAVAILABLE` with `ResourceInfo`, or another storage reason |
| Mempool view hydrating, rebuilding, or unreachable | `UNAVAILABLE` |

On a store whose history starts after a checkpoint, an unpinned lookup still reports a pending transaction as `in_mempool`. Only a mempool miss there becomes `CANONICAL_HISTORY_UNAVAILABLE`.

## Chain events

`ChainEvents` streams commits and reorgs with resumable cursors, so a wallet learns about new blocks without polling. `WalletIndex.TransparentAddressChainEvents` streams the same events, skipping commits that touch none of the given transparent addresses. Start positions, families, the address filter, retention, and errors are in [Chain events](chain-events.md).

## Mempool

The writer, `zinder-ingest`, owns the live mempool view, and `zinder-query` keeps no mempool copy of its own. Over RocksDB storage, `zinder-query` forwards mempool reads to the writer through ingest control. Over PostgreSQL storage, the writer publishes its certified view, its event log, and a heartbeat to mempool tables, and `zinder-query` reads them there. [ADR-0012](../adrs/0012-mempool-topology-and-retention.md) describes the topology and retention.

`MempoolSnapshot(max_entries, from_cursor)` returns one page of the current mempool:

- A page holds at most `max_entries` entries (clamped to 1,024; zero means 256) and at most 3.5 MiB (`3,670,016` bytes) of encoded protobuf response, which fits the 4 MiB receive limit most gRPC clients default to.
- `next_cursor` is set when more entries remain, whether bounded by `max_entries` or by the response byte budget. Pass it as `from_cursor` for the next page; a multi-page walk serves from the point-in-time mempool membership anchored when the walk began (retaining up to 64 concurrent multi-page walks for 30 seconds at the active chain epoch).
- Every admitted entry fits an otherwise empty page, so a walk always reaches the end of the snapshot. Ingest reserves 4 KiB of each page for the chain view, cursors, source tip, and age. See [opaque mempool entries](#opaque-mempool-entries) for how ingest enforces the entry budget.
- `source_tip` equals `chain_view.chain_epoch.visible_tip` by height and hash. When the chain tip moves, the writer waits up to five seconds for the mempool to catch up. A view still not coherent then fails with `CHAIN_EPOCH_PIN_UNAVAILABLE`. A view with no certified generation yet, or one being rebuilt, fails with `UNAVAILABLE`. The server never returns a stale or falsely empty page.
- `snapshot_age_millis` is the time since the current mempool view was certified.
- `events_resume_cursor` is the same on every page of one walk. Pass it as `after_cursor` to `MempoolEvents` to follow changes after the walk. Replay from it is at-least-once, so apply events idempotently. It is empty when the writer has applied no event yet; then subscribe with `earliest_retained`.
- A tampered page cursor fails with `SNAPSHOT_PAGE_CURSOR_INVALID`. A cursor ahead of the writer's applied events, or one whose pinned multi-page snapshot is no longer retained after the writer's applied events moved on, fails with `SNAPSHOT_PAGE_CURSOR_EXPIRED`.

`MempoolEvents(start)` streams `Added`, `Invalidated`, and `Mined` envelopes with cursors. `start` works as in `ChainEvents`. `Mined` carries the mined height and block hash as the node reported them. A new block keeps the live stream open while the replacement mempool certifies, for up to 30 seconds. If the replacement misses that bound, or its node endpoint becomes inactive, snapshot and transaction reads return `NODE_UNAVAILABLE`. While the writer awaits a certified view, the stream replays retained events and then ends with `UNAVAILABLE` and `NODE_UNAVAILABLE`, so silence never looks like an unchanged mempool. Resubscribe from the last delivered cursor with backoff. Follow `ChainEvents` for tip changes.

Over PostgreSQL storage, the same rules hold with four differences:

- A multi-page walk keeps its entries while new transactions arrive. It fails with `SNAPSHOT_PAGE_CURSOR_EXPIRED` once an entry is removed or replaced, or the writer starts a new view, rather than after 30 seconds.
- `MempoolEvents` reads the event table every 250 milliseconds once it has caught up, so an event reaches the stream up to 250 milliseconds after the writer commits it. Each `zinder-query` process reads once per interval for all of its streams at the same cursor, so open streams that have caught up cost one read per interval however many there are. Streams at the tip keep receiving new events while another stream replays older ones.
- The 30-second bound runs from the new tip, or from the moment the writer last lost its certified view, such as when it starts or reconnects to its node. Within the bound, snapshot and transaction reads fail with `CHAIN_EPOCH_PIN_UNAVAILABLE` and the stream delivers nothing. After it, they fail with `NODE_UNAVAILABLE` and the stream ends with it.
- Every mempool read fails with `NODE_UNAVAILABLE` while the writer's heartbeat has expired.

Mempool events are retained for 60 minutes after mining and 24 hours after invalidation by default. An expired cursor fails with `MEMPOOL_EVENT_CURSOR_EXPIRED`.

A mempool entry's `compact_transaction_data.fee_zat` carries the fee a version 7 transaction states, when it fits `uint32`, as the mined transaction's compact data will. Every other mempool entry leaves it absent, because Zinder derives those fees when it indexes a block.

A client that watches transparent addresses filters the `transparent_outputs` and `transparent_spends` of decoded mempool entries. The mempool has no lookup by address or outpoint. Shielded mempool interest is found the same way, by scanning `compact_transaction_data` locally. A pending version 7 transaction lists its post-quantum outputs after its script outputs, numbered from the script output count, and its post-quantum spends after its script spends. A post-quantum output carries a post-quantum lock instead of a `script_pub_key`, and a post-quantum spend sets `post_quantum_input`. See the [chain data catalog](../reference/chain-data-catalog.md#post-quantum-transparent-coins) for compact coverage.

### Opaque mempool entries

An opaque entry keeps a pending transaction in the mempool with its raw bytes,
identifiers, first-seen time, and chain epoch. Ingest uses this form in two cases.

- The decoder classifies the transaction as [newer protocol](node-source-boundary.md#decoding-blocks-and-transactions). The entry carries the node-reported transaction ID and authorization digest.
- The decoded entry exceeds the budget of an otherwise empty snapshot page. Ingest verifies the transaction ID and authorization digest before applying this limit. Each input and output appears in the decoded entry, so it can exceed the raw transaction size by more than a factor of two.

In Rust, `MempoolEntry::decoded` returns the decoded fields, including
`compact_transaction_data`, only for a decoded entry. On the native wire, the
absence of `compact_transaction_data` marks an opaque entry. The
`zinder_mempool_opaque_entries_total` counter distinguishes the cases with
`reason="newer_protocol"` and `reason="entry_too_large"`. Ingest logs
`mempool_transaction_kept_opaque`.

Every other refusal fails hydration, in the RocksDB and PostgreSQL writers alike. That covers malformed, truncated, or empty bytes, bytes followed by trailing data, and decoded bytes that contradict the node-reported transaction ID or authorization digest. A transaction longer than 2,000,000 bytes, the largest a block can hold, fails hydration before it is decoded, so every opaque entry fits one snapshot response. Ingest ends the mempool generation, logs `mempool_transaction_hydration_failed`, counts the failure in `zinder_mempool_hydration_failures_total` with the step as `reason`, and reopens the node's mempool after 10 seconds.

Each reader treats an opaque entry as follows. None of them reports it as absent or invents facts for it.

| Reader | Behavior |
| --- | --- |
| `MempoolSnapshot`, `MempoolEvents`, `Transaction` | Included like any other entry. `Transaction` answers `in_mempool`, never `TRANSACTION_NOT_FOUND`. An `Invalidated` or `Mined` event removes it. |
| Transparent address and outpoint overlays, conflict checks | Excluded, because the entry does not list its outputs and spends. A conflicting spend from an opaque entry is not detected. |
| Lightwalletd `GetMempoolTx` | Omitted, because it has no compact form. |
| Lightwalletd `GetMempoolStream`, `GetTransaction` | Included with its raw bytes, at height 0 like any pending transaction. |
| Explorer `MempoolSummary`, `MempoolSnapshot`, `MempoolActivity`, `OverviewSnapshot` | Omitted from rows and totals. |
| Explorer `TransactionDetail` | Fails with `FAILED_PRECONDITION` and `EXPLORER_PRECONDITION_UNSATISFIED`. |
| Cipherscan `/api/tx/:txid`, `/api/mempool/tx/:txid` | HTTP 501 with `code` `pending_transaction_opaque`, `inMempool: true`, `status: "mempool"`, the first-seen time, and the raw size. [Cipherscan](cipherscan-adapter.md) describes the body. |
| Cipherscan realtime WebSocket | No `mempool_tx` frame. Its removal still sends `mempool_removed`. |

An entry kept opaque for its size stays opaque until the transaction leaves the mempool. An entry kept opaque for a newer protocol stays opaque while the running build cannot decode it. After an upgrade to a build that decodes it, the next mempool generation replaces the stored opaque entry with the decoded one and emits one `Added` event for it, in both writer backends. The decoded entry keeps the opaque entry's first-seen time and chain epoch, because the transaction never left the mempool. A decoded entry is never replaced by an opaque one. A consumer that needs an opaque entry's contents decodes `raw_transaction_bytes` itself or waits for the transaction to be mined.

## Transparent address data

Transparent addresses and their outputs are public on chain. These reads still reveal which addresses a client cares about, so a privacy-sensitive wallet should send them over a channel it trusts. [ADR-0017](../adrs/0017-transparent-wallet-queries.md) explains which consumers each method serves.

An address is given as an `AddressLookup`: either the 32-byte lock hash its outputs are indexed by, or the address text. [Public interfaces](public-interfaces.md#chain-state) defines the lock hash, which keeps a script address and a post-quantum key from ever sharing a balance or a history, and the receivers a post-quantum lookup string may hold.

Address text is one of:

- A P2PKH or P2SH address in base58 form, at most 64 bytes.
- A post-quantum lookup string, at most 256 bytes, in all-lowercase or all-uppercase text holding a single post-quantum receiver (`0x04`) and optional valid metadata. Any companion data receiver is refused.

Text is taken exactly as sent: leading or trailing whitespace is refused, never trimmed, and oversized text is refused before decoding. Any other text, an invalid address, a TEX address, or an address for another network fails with `INVALID_ARGUMENT` and `INVALID_ADDRESS`. `zinder_client::TransparentLockHash::of_address` applies the same rules before a request is sent, and its `TransparentAddressError` tells a wrong network, an address without a transparent lock, and malformed text apart. Balance, unspent outputs, history, and spend status read script and post-quantum coins alike.

These reads come from the wallet store that `zinder-projector` writes. Its history matches the canonical store's. A wallet-serving store starts at height 1. Wallets that restore from an old birthday need a store with complete history, because a store built from a recent checkpoint lacks older rows.

### Unspent outputs

`TransparentAddressUnspentOutputs(address, start_height, at_epoch_id)` streams every unspent output of one address mined at or above `start_height`: first a `ChainView` header, then one `TransparentUnspentOutput` per output. There is no cursor and no entry cap, so a client cannot truncate the set by ignoring pagination.

Each `TransparentUnspentOutput` carries its outpoint, value, mining block, lock hash, and the lock itself in the `lock` field: the `scriptPubKey` of a script output, or a `PostQuantumLock` with the format, scheme, and commitment of a post-quantum output. A post-quantum output has no script, so the message never carries one for it. The outpoint index of post-quantum output `j` of a transaction with `n` script outputs is `n + j`.

Each output, script or post-quantum, also carries `tx_index_in_block`, the position of its creating transaction in its block, read from the wallet projection's stored position. It equals the position `TransparentAddressTxIdsInRange` reports for that transaction, and position 0 marks a coinbase output, so a wallet can exclude immature coinbase outputs or select them for shielding without fetching each transaction. Servers advertise this with `wallet.address.transparent_unspent_output_tx_index_v1` from contract revision 19. The field has explicit presence: an earlier server leaves it absent, and `zinder-client` reports that as `None`, never as position 0. The lightwalletd-compatible `GetAddressUtxosReply` has no such field.

The server reads the set in pages of 1,024 outputs and reads the next page only when the client has taken the previous one. It holds at most three pages per stream. A client that stops reading stalls the storage reads. Cancelling the stream releases them. A stream ends without an error only after the address's last output.

Use `TransparentAddressesUnspentOutputs` to read several addresses at one epoch. The request takes 1 to 256 selectors before deduplication. The stream groups outputs by the first occurrence of each distinct address. The same page buffer serves the entire batch.

An in-process caller that opens many of these streams for one request can use `WalletQueryApi::transparent_address_unspent_outputs_on_demand` instead. It returns the same outputs in the same order at the same pinned epoch, but reads nothing until the stream is first polled and never reads ahead: it reads the next page only when the caller has taken every output of the previous one. The caller chooses the first page's size, at most 1,024 outputs, from how many streams it holds. Later pages double up to 1,024 as the caller consumes them, so such a stream holds at most the page its caller is reading, and a stream not yet polled holds none.

The compatibility adapter uses one on-demand stream per distinct address.
`TransparentAddressUnspentOutputs::next_with_tx_index` advances that same stream
and includes the persisted block-local transaction index. The adapter uses the
index to order one height at a time for [height-complete pages](../reference/lightwalletd-compatibility.md#getaddressutxos-and-getaddressutxosstream).

### Transaction history

`TransparentAddressTxIdsInRange(address, start_height, end_height, max_entries, from_cursor)` streams the transactions that touch an address within an inclusive height range, in ascending mined order: a `ChainView` header, then one `TransparentAddressTxId` per transaction.

- One call returns one page. `max_entries` of 0 means 1,000, and larger values are clamped to 1,000.
- Only the last item of a page carries a cursor. It is non-empty when more entries may follow. Pass it as `from_cursor` to read the next page.
- If the connection drops mid-page, request the page again from its start.
- A cursor resumes on the epoch that issued it. Once that epoch is released, the next page fails with `CHAIN_EPOCH_PIN_UNAVAILABLE`. Restart the history from its first page.
- The request has no epoch pin. `zinder-client` checks the header epoch against its snapshot instead and reports a mismatch as `ChainEpochPinUnavailable`.

History is in ascending order. For newest-first address history, use `ExplorerQuery.TransparentAddressActivity`.

### Outpoint spend status

`TransparentOutpointSpendStatus(outpoints, at_epoch_id)` reports, for each of 1 to 1,024 outpoints, whether a mined transaction spends it. A wallet uses it to resolve spends of outputs it already tracks without reading each address's history. The response has one entry per requested outpoint, in request order, including duplicates:

| Status | Meaning |
| --- | --- |
| `unspent` | A mined transaction created the output, and no mined transaction spends it. |
| `spent_by` | A mined transaction spends it. The entry names the spending transaction, the input, and the block. |
| `not_found` | No mined transaction created this outpoint, including the coinbase input sentinel and the unspendable genesis coinbase output. |

The status covers mined transactions from height 1 through the epoch's visible tip. A spend that is only in the mempool leaves the output `unspent`; pending spends appear on mempool entries.

The request reveals which outpoints the wallet tracks, and the server can link them to the addresses that own them. It is not a privacy improvement over reading address history.

A request with no outpoints or more than 1,024 fails with `INVALID_ARGUMENT` and `TRANSPARENT_OUTPOINT_COUNT_OUT_OF_RANGE`. On a store whose history starts after a checkpoint, a request in which any outpoint is not found fails with `FAILED_PRECONDITION` and `CANONICAL_HISTORY_UNAVAILABLE`, because absence cannot be proven there.

The status covers script outputs and the post-quantum outputs of version 7 transactions alike. A version 7 transaction lists its script inputs and its post-quantum inputs separately, and only an input of the matching kind spends an output: a script input spends a script output, and a post-quantum input spends a post-quantum output. `spent_by` names the input by `input_index` within its own list, and `post_quantum_input` is true when that list is the post-quantum inputs. `zinder-client` splits a longer list into requests of at most 1,024 and pins them all to the first response's epoch.

### Balance

Call `TransparentAddressBalances` with 1 to 256 selectors to sum confirmed unspent balances at a single epoch. Duplicate addresses count once. The response gives the total in zatoshis and the number of distinct addresses. Explorer clients use `ExplorerQuery.TransparentAddressActivity` for address activity.

## Standard fee

`StandardFee` returns the upstream node's recommended [ZIP 317](https://zips.z.cash/zip-0317) fee per logical action and the estimator version. The server queries only verified nodes and tries a verified fallback when an earlier node is unavailable, rate-limited, or lacks the method. Estimator version zero identifies the static estimate.

## Value pools

`ChainValuePoolsAtTip` returns the value-pool totals the writer's node reports in `getblockchaininfo`. `source_tip` is the node tip those totals describe, and the chain view is the writer's latest epoch, which can be ahead of the epoch this replica serves. `zinder-query` forwards the call to ingest control and advertises it only when ingest control does ([Capabilities](../reference/capabilities.md)). A query over PostgreSQL storage has no ingest control, so it reads the totals from its own `[node]` as `StandardFee` reads the fee, binds them to the epoch it serves, and advertises the method whenever a `[node]` is configured. A node that does not report value pools fails the call with `FAILED_PRECONDITION` and `NODE_CAPABILITY_MISSING`. Without the capability, a call fails with `FAILED_PRECONDITION` and `ENDPOINT_CAPABILITY_UNAVAILABLE` without contacting ingest control or a node.

## Broadcast

`BroadcastTransaction(raw_transaction)` forwards a serialized transaction to the node and returns a typed outcome: `accepted`, `duplicate`, `invalid_encoding`, `rejected` with a `BroadcastRejectionReason`, `queued`, or `unknown`. Broadcast never writes chain state. The transaction appears in mempool and chain reads once ingest observes it from the node.

- The method is advertised when `[node]` is configured. The query does not contact its nodes at startup. It verifies each endpoint on first contact, and a broadcast fails with the retryable `NODE_UNAVAILABLE` until one passes.
- With `[node_fallbacks.N]` configured, a broadcast tries the verified endpoints in order and moves to the next one when an endpoint is unreachable or rejects the transaction's consensus branch. If an earlier endpoint was unreachable, a later `duplicate` or `queued` answer is reported as `accepted`, because the unreachable endpoint may have accepted the transaction.
- A transaction larger than 2,000,000 bytes fails with `INVALID_ARGUMENT` and `BROADCAST_TRANSACTION_TOO_LARGE`.
- The process forwards at most 16 MiB of transactions at once. A broadcast that does not fit fails at once with `UNAVAILABLE` and `BROADCAST_BUDGET_EXHAUSTED` and reaches no node. `zinder_query_broadcast_budget_refusals_total` counts refusals.

A node verdict is a successful response, not a gRPC error:

| Outcome | Meaning | Send the same bytes again? |
| --- | --- | --- |
| `accepted` | The node accepted the transaction. `transaction_id` names it. | No |
| `duplicate` | The node already has the transaction in its mempool or chain. | No |
| `invalid_encoding` | The node could not decode the bytes. | No. Fix the encoding. |
| `queued` | An earlier submission of the same bytes is still queued for download or verification. The node accepts or rejects it later. | No. Watch `Transaction` or the mempool for it. |
| `rejected` | The node refused the transaction for the `kind` below. | Only for `MEMPOOL_FULL` |
| `unknown` | The node returned an error without an error code, so Zinder could not classify it. `message` carries the node's text. | Not determined. Look the transaction up before you submit it again. |

| `BroadcastRejectionReason` | Meaning |
| --- | --- |
| `INVALID_SIGNATURE` | The node rejected one or more signatures. |
| `BAD_EXPIRY_HEIGHT` | `nExpiryHeight` is at or below the visible tip. |
| `BAD_CONSENSUS_BRANCH` | The consensus branch ID does not match the current network upgrade. The query tries the next verified endpoint before it reports this. |
| `MEMPOOL_FULL` | The node's mempool is full. The only reason to retry with the same bytes. |
| `UNSUPPORTED_TRANSACTION_VERSION` | The next block's network upgrade does not allow this transaction version. Rebuild the transaction; re-signing cannot fix it. |
| `EXCEEDS_BLOCK_ACTION_LIMIT` | The transaction alone exceeds a ZIP 218 per-block shielded action limit, so no block can include it. Split the payment. |
| `UNKNOWN` | The node's message matched no known reason. A client that decodes an unrecognized value treats it the same way. |

Without `[node]`, `chain.broadcast.transaction_v1` is not advertised, and a broadcast fails with `FAILED_PRECONDITION` and `ENDPOINT_CAPABILITY_UNAVAILABLE`.

`ServerInfo.node` describes the first verified endpoint in preference order and is empty until one is verified. It can change while the query runs, so read it from a fresh `ServerInfo`. [Node endpoint failover](chain-ingestion.md#node-endpoint-failover) covers endpoint selection.

## Readiness and node outages

A reader that is not ready rejects new requests with `UNAVAILABLE` and `SERVICE_NOT_READY`; `ErrorInfo.metadata["readiness_cause"]` names the cause. If the canonical writer stopped because a reorg exceeded its window, requests fail with `REORG_WINDOW_EXCEEDED` instead until an operator recovers the writer. During a node outage, stored reads keep working while the tip stops advancing. [Readiness](../reference/readiness.md) lists the causes and what stays ready.
