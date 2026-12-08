# Chain data catalog

This table lists the public chain data Zinder stores or derives, which component writes it, and which service methods serve it. Use it to find where a piece of data comes from before you read the method's own reference. Each row is a family of data, not a single method.

The "Stored in" column names where the data lives. `zinder-ingest` writes the canonical store and owns the live mempool, and `zinder-materializer` writes the optional materialized views that `zinder-explorer` reads. `zinder-projector` writes the wallet store from the canonical store. [Overview](../architecture/overview.md) explains the roles, and [Storage backend](../architecture/storage-backend.md) the layout.

| Data | Stored in | Served through | Notes |
| --- | --- | --- | --- |
| Block identity, headers, and best-chain hash index | Canonical and materialized views | `WalletQuery` tips, `BlockIdBySelector`, and `BlockHeaderBySelector`; lightwalletd `GetLatestBlock`, `GetBlock`; `ExplorerQuery.BlockDetail` | See [Capabilities](capabilities.md#wallet-capabilities) for the typed header fields. `ExplorerQuery.BlockDetail` requires both materialized views and `WalletQuery`. |
| Compact blocks | Canonical (`ZSHRNG02` + `ZSTSUP01`, `live_tail_block`) | `WalletQuery.CompactBlock`, `CompactBlocksInRange`; lightwalletd `GetBlock`, `GetBlockRange`, nullifier variants | Built at commit, never on request |
| Full serialized blocks | Canonical (`ZSBLKB01`, `live_tail_raw_block`) | `WalletQuery.FullBlock`, `FullBlocksInRange` | Only when `storage.raw_blob_policy = "all"` (`storage.full_blocks = true`) |
| Tree states (Sapling, Orchard, Ironwood) | Canonical | `WalletQuery.TreeStateAtHeight`, `LatestTreeStateCheckpoint`; lightwalletd `GetTreeState`, `GetLatestTreeState` | Historical checkpoints follow the [construction and backfill policy](../architecture/chain-ingestion.md#tree-state-densification); live following stores one per block; other heights rebuilt from compact blocks |
| Shielded subtree roots | Canonical | `WalletQuery.SubtreeRoots`; lightwalletd `GetSubtreeRoots` | |
| Note commitment tree roots per block | Canonical (`tree_state_checkpoint`, `displaced_block_facts`) and materialized views | `ExplorerQuery.CommitmentRootSearch` | Advertised once both `RocksDbCanonicalSecondary` and `MaterializedViewStore` are open; results are qualified by view backfill/catch-up and displaced-archive coverage |
| Network-upgrade schedule | Canonical, from the node | `WalletQuery.NetworkUpgradeActivations`; lightwalletd `GetLightdInfo`; `ExplorerQuery.NetworkUpgradeStatus` | |
| Transaction location and status | Canonical | `WalletQuery.Transaction`; lightwalletd `GetTransaction`; `ExplorerQuery.TransactionDetail` | Absence is reported only when proven |
| Raw transaction bytes | Canonical (`ZSBLKB01` / `live_tail_raw_block` slice) or node-verified | `WalletQuery.Transaction`; lightwalletd `GetTransaction`, `GetTaddressTransactions` | Stored locally only when `storage.raw_blob_policy = "all"` (`storage.full_blocks = true`); under `none`, fetched from a verified node and checked against `transaction_location`'s 32-byte SHA-256 digest |
| Transaction facts: components, value balances, transparent inputs and outputs | Canonical and materialized views | `ExplorerQuery.TransactionDetail`, `BlockTransactions` | `BlockTransactions` requires materialized views alongside `RocksDbCanonicalSecondary` (and optional `WalletQuery` fallback for network-upgrade activations); missing optional facts mean unknown, not zero |
| Version 7 post-quantum inputs and outputs | Canonical, wallet, and materialized views | The `WalletQuery` transparent address methods, `TransparentOutpointSpendStatus`, and mempool entries; `ExplorerQuery.TransactionDetail`, `BlockTransactions`, `Search`, the transparent address methods, the block production coinbase summaries, and the displaced-block methods | Rule 4 lists the surfaces that serve post-quantum coins and those that leave them out |
| Lockbox deposits of a version 7 coinbase | Canonical | None | Stored with the coinbase's canonical facts; no method returns them |
| Chain events (commits and reorgs) | Canonical | `WalletQuery.ChainEvents` | Cursor-resumable, retention-bounded |
| Reorg incident history | Materialized views, derived from canonical chain events | `ExplorerQuery.ChainReorgHistory` | Requires the materialized-view store |
| Displaced blocks | Canonical | `ExplorerQuery.DisplacedBlockHistory`, `DisplacedBlockDetail` | Archive of blocks a reorg replaced; served from `RocksDbCanonicalSecondary` without materialized views or `WalletQuery` |
| Live mempool and mempool events | Ingest's mempool view and event log | `WalletQuery.MempoolSnapshot`, `MempoolEvents`; lightwalletd `GetMempoolTx`, `GetMempoolStream`, `GetTransaction`; `ExplorerQuery.MempoolSummary`, `MempoolSnapshot`, `MempoolActivity` | Events kept 60 minutes after mining, 24 hours after invalidation, by default |
| Mempool event counts | Materialized views | `ExplorerQuery.MempoolEventCounts` | Not advertised; no runtime indexes mempool event counts |
| Transparent unspent outputs by address | Wallet | `WalletQuery.TransparentAddressUnspentOutputs`, `TransparentAddressesUnspentOutputs` (batched); lightwalletd `GetAddressUtxos`, `GetAddressUtxosStream` | |
| Transparent spent outputs | Wallet | `WalletQuery.TransparentOutpointSpendStatus` | |
| Transparent address transaction history | Wallet | `WalletQuery.TransparentAddressTxIdsInRange`; lightwalletd `GetTaddressTxids`, `GetTaddressTransactions` | Ascending only |
| Transparent address balance | Wallet | `WalletQuery.TransparentAddressBalances`; lightwalletd `GetTaddressBalance`, `GetTaddressBalanceStream` | The native method sums up to 256 addresses at one epoch |
| Address activity, deltas, and ranking | Materialized views | `ExplorerQuery.TransparentAddressActivity`, `TransparentAddressDeltas`, `TransparentAddressRanking` | Ranking is advertised only after its view is built |
| Block summaries, production, and activity distribution | Canonical and materialized views | `ExplorerQuery.BlockSummariesInRange`, `BlockProductionSeries`, `BlockProductionInTimeRange`, `BlockActivityDistribution` | `BlockProduction*` require both materialized views (catch-up/backfill coverage) and `RocksDbCanonicalSecondary`; `BlockSummariesInRange` and `BlockActivityDistribution` require views and `WalletQuery` |
| Transaction history and recent transactions | Materialized views | `ExplorerQuery.TransactionHistory`, `RecentTransactions`, `TransactionComponentSummary` | |
| Fees | Materialized views | `ExplorerQuery.FeeSummary`, `ConventionalFeeDistribution` | ZIP-317 conventional fees; `PaidFeeDistribution` is not advertised |
| Value-pool balances and flows | Materialized views | `ExplorerQuery.ValuePoolFlowHistory`, `ValuePoolFlowEventsInRange`, `ValuePoolFlowSummary`, `ValuePoolFlowAmountThresholdSummary`, `ValuePoolFlowRoundedAmountSummary`, and `ValuePoolBalanceHistory` | `ValuePoolBalanceHistory` is not advertised |
| Value-pool totals at the node's tip | Not stored | None | `WalletQuery.ChainValuePoolsAtTip` is not advertised. `ExplorerQuery.ValuePoolSummary` reads it, so both fail with `ENDPOINT_CAPABILITY_UNAVAILABLE` |
| Dashboard overview | Materialized views, canonical, and ingest's mempool view | `ExplorerQuery.OverviewSnapshot` | One response anchored on one tip. Its value pools are absent; see the value-pool totals row |
| Orchard-to-Ironwood migration | Materialized views | `ExplorerQuery.MigrationOverview`, `MigrationCohorts`, `MigrationDenominations` | |
| Broadcast outcomes | Not stored | `WalletQuery.BroadcastTransaction`; lightwalletd `SendTransaction` | Forwarded to the node |

## Rules that apply to every row

1. Check the method's capability in `ServerInfo` before you rely on it. [Capabilities](capabilities.md) lists the strings.
2. An absent optional fact means unknown or unavailable. Zinder does not turn missing retention, unresolved prevouts, inactive pools, or incomplete backfill into zero.
3. A materialized-view response is bounded by that view's own checkpoint and coverage, which its freshness envelope reports. The canonical tip does not prove that a view is complete. [Explorer plane](../architecture/explorer-plane.md) explains freshness.
4. A post-quantum output has no script, so no Base58 transparent address derives from it. Every address index keys it by its lock hash instead, and a request names it by its post-quantum lookup string.
   - The wallet projection tracks post-quantum coins like script coins: unspent outputs, spends, history, balances, and `WalletQuery.TransparentOutpointSpendStatus`.
   - Explorer address activity, deltas, and ranking count post-quantum coins under their key. Transaction detail, block transactions, and coinbase summaries list them in their own `post_quantum_inputs` and `post_quantum_outputs`, and displaced-block archives keep post-quantum coinbase outputs in `post_quantum_coinbase_outputs`.
   - Value totals include post-quantum values: `BlockSummary.coinbase_reward_zat`, the mempool `transparent_output_total_zat`, and Cipherscan's transaction totals.
   - A native `MempoolEntry` lists a pending transaction's post-quantum outputs and spends after its script ones, and `WalletQuery.MempoolSnapshot` and `MempoolEvents` serve them.
   - Native and lightwalletd compact transactions, including a mempool entry's `compact_transaction_data` and lightwalletd `GetMempoolTx`, leave post-quantum inputs and outputs out. The lightwalletd address methods refuse a post-quantum address with `UNIMPLEMENTED`.
   - A post-quantum input that names a script output, or a script input that names a post-quantum coin, fails the wallet projection and the materializer.

   A version 7 transaction's explicit fee is its paid fee on every fee surface.
