# Chain data catalog

This table lists the public chain data Zinder stores or derives, which component writes it, and which service methods serve it. Use it to find where a piece of data comes from before you read the method's own reference. Each row is a family of data, not a single method.

The "Stored in" column names where the data lives. `zinder-ingest` writes the canonical store and owns the live mempool, and `zinder-explorer-views` writes the optional materialized views that `zinder-explorer-query` reads. `zinder-wallet-projector` writes the wallet store from the canonical store. [Overview](../architecture/overview.md) explains the roles, and [Storage backend](../architecture/storage-backend.md) the layout.

| Data | Stored in | Served through | Notes |
| --- | --- | --- | --- |
| Block identity, headers, and best-chain hash index | Canonical and materialized views | `ChainIndex` tips, `BlockIdBySelector`, and `BlockHeaderBySelector`; lightwalletd `GetLatestBlock`, `GetBlock`; `ExplorerQuery.BlockDetail` | See [Capabilities](capabilities.md#native-index-capabilities) for the typed header fields. `ExplorerQuery.BlockDetail` requires both materialized views and `ChainIndex`. |
| Compact blocks | Canonical (`ZSHRNG01` + `ZSTSUP01`, `live_tail_block`) | `ChainIndex.CompactBlock`, `CompactBlocksInRange`; lightwalletd `GetBlock`, `GetBlockRange`, nullifier variants | Built at commit, never on request |
| Full serialized blocks | Canonical (`ZSBLKB01`, `live_tail_raw_block`) | `ChainIndex.FullBlock`, `FullBlocksInRange` | Only when `storage.raw_blob_policy = "all"` (`storage.full_blocks = true`) |
| Tree states (Sapling, Orchard, Ironwood) | Canonical | `ChainIndex.TreeStateAtHeight`, `LatestTreeStateCheckpoint`; lightwalletd `GetTreeState`, `GetLatestTreeState` | Historical checkpoints follow the [construction and backfill policy](../architecture/chain-ingestion.md#tree-state-densification); live following stores one per block; other heights rebuilt from compact blocks |
| Wallet verification | Canonical | `ChainIndex.HistoryProof` and `CompactBlockWitnesses` | [History proofs](../architecture/wallet-data-plane.md#verify-a-historical-tree-state) require proof storage. [Shielded scan verification](../architecture/wallet-data-plane.md#authenticate-a-shielded-scan) also requires full blocks. |
| Shielded subtree roots | Canonical | `ChainIndex.SubtreeRoots`; lightwalletd `GetSubtreeRoots` | |
| Note commitment tree roots per block | Canonical (`tree_state_checkpoint`, `displaced_block_facts`) and materialized views | `ExplorerQuery.CommitmentRootSearch` | Advertised once both `RocksDbCanonicalSecondary` and `MaterializedViewStore` are open; results are qualified by view backfill/catch-up and displaced-archive coverage |
| Network-upgrade schedule | Canonical, from the node | `ChainIndex.NetworkUpgradeActivations`; lightwalletd `GetLightdInfo`; `ExplorerQuery.NetworkUpgradeStatus` | |
| Transaction location and status | Canonical | `ChainIndex.Transaction`; lightwalletd `GetTransaction`; `ExplorerQuery.TransactionDetail` | Absence is reported only when proven |
| Raw transaction bytes | Canonical (`ZSBLKB01` / `live_tail_raw_block` slice) or node-verified | `ChainIndex.Transaction`; lightwalletd `GetTransaction`, `GetTaddressTransactions` | Stored locally only when `storage.raw_blob_policy = "all"` (`storage.full_blocks = true`); under `none`, fetched from a verified node and checked against `transaction_location`'s 32-byte SHA-256 digest |
| Transaction facts: components, value balances, transparent inputs and outputs | Canonical and materialized views | `ExplorerQuery.TransactionDetail`, `BlockTransactions` | `BlockTransactions` requires materialized views alongside `RocksDbCanonicalSecondary` (and optional `ChainIndex` fallback for network-upgrade activations); missing optional facts mean unknown, not zero |
| Version 7 post-quantum inputs and outputs | Canonical, wallet, and materialized views | The `WalletIndex` transparent address methods, `TransparentOutpointSpendStatus`, and `ChainIndex` mempool entries; `ExplorerQuery.TransactionDetail`, `BlockTransactions`, `Search`, the transparent address methods, the block production coinbase summaries, and the displaced-block methods | See [Post-quantum transparent coins](#post-quantum-transparent-coins) for surface coverage |
| Lockbox deposits of a version 7 coinbase | Canonical | None | Stored with the coinbase's canonical facts; no method returns them |
| Chain events (commits and reorgs) | Canonical | `ChainIndex.ChainEvents` | Cursor-resumable, retention-bounded |
| Reorg incident history | Materialized views, derived from canonical chain events | `ExplorerQuery.ChainReorgHistory` | Requires the materialized-view store |
| Displaced blocks | Canonical | `ExplorerQuery.DisplacedBlockHistory`, `DisplacedBlockDetail` | Archive of blocks a reorg replaced; served from `RocksDbCanonicalSecondary` without materialized views or `ChainIndex` |
| Live mempool and mempool events | Ingest's mempool view and event log | `ChainIndex.MempoolSnapshot`, `MempoolEvents`; lightwalletd `GetMempoolTx`, `GetMempoolStream`, `GetTransaction`; `ExplorerQuery.MempoolSummary`, `MempoolSnapshot`, `MempoolActivity` | Events kept 60 minutes after mining, 24 hours after invalidation, by default |
| Mempool event counts | Materialized views | `ExplorerQuery.MempoolEventCounts` | Not advertised; no runtime indexes mempool event counts |
| Transparent unspent outputs by address | Wallet | `WalletIndex.TransparentAddressUnspentOutputs`, `TransparentAddressesUnspentOutputs` (batched); lightwalletd `GetAddressUtxos`, `GetAddressUtxosStream` | |
| Transparent spent outputs | Wallet | `WalletIndex.TransparentOutpointSpendStatus` | |
| Transparent address transaction history | Wallet | `WalletIndex.TransparentAddressTxIdsInRange`; lightwalletd `GetTaddressTxids`, `GetTaddressTransactions` | Ascending only |
| Transparent address balance | Wallet | `WalletIndex.TransparentAddressBalances`; lightwalletd `GetTaddressBalance`, `GetTaddressBalanceStream` | The native method sums up to 256 addresses at one epoch |
| Address activity, deltas, and ranking | Materialized views | `ExplorerQuery.TransparentAddressActivity`, `TransparentAddressDeltas`, `TransparentAddressRanking` | Ranking is advertised only after its view is built |
| Block summaries, production, and activity distribution | Canonical and materialized views | `ExplorerQuery.BlockSummariesInRange`, `BlockProductionSeries`, `BlockProductionInTimeRange`, `BlockActivityDistribution` | `BlockProduction*` require both materialized views (catch-up/backfill coverage) and `RocksDbCanonicalSecondary`; `BlockSummariesInRange` and `BlockActivityDistribution` require views and `ChainIndex` |
| Transaction history and recent transactions | Materialized views | `ExplorerQuery.TransactionHistory`, `RecentTransactions`, `TransactionComponentSummary` | |
| Fees | Materialized views | `ExplorerQuery.FeeSummary`, `ConventionalFeeDistribution` | ZIP-317 conventional fees; `PaidFeeDistribution` is not advertised |
| Value-pool balances and flows | Materialized views | `ExplorerQuery.ValuePoolFlowHistory`, `ValuePoolFlowEventsInRange`, `ValuePoolFlowSummary`, `ValuePoolFlowAmountThresholdSummary`, `ValuePoolFlowRoundedAmountSummary`, and `ValuePoolBalanceHistory` | `ValuePoolBalanceHistory` is not advertised |
| Value-pool totals at the node's tip | Not stored; read from the writer's node on each request | `ChainIndex.ChainValuePoolsAtTip`, `ExplorerQuery.ValuePoolSummary` | Advertised when the writer's node reports value pools ([Capabilities](capabilities.md#native-index-capabilities)) |
| Dashboard overview | Materialized views, canonical, and ingest's mempool view | `ExplorerQuery.OverviewSnapshot` | One response anchored on one tip. Its value pools follow the value-pool totals row |
| Orchard-to-Ironwood migration | Materialized views | `ExplorerQuery.MigrationOverview`, `MigrationCohorts`, `MigrationDenominations` | |
| Broadcast outcomes | Not stored | `ChainIndex.BroadcastTransaction`; lightwalletd `SendTransaction` | Forwarded to the node |

## Rules that apply to every row

1. Check the method's capability in `ServerInfo` before you rely on it. [Capabilities](capabilities.md) lists the strings.
2. An absent optional fact means unknown or unavailable. Zinder does not turn missing retention, unresolved prevouts, inactive pools, or incomplete backfill into zero.
3. A materialized-view response is bounded by that view's own checkpoint and coverage, which its freshness envelope reports. The canonical tip does not prove that a view is complete. [Explorer plane](../architecture/explorer-plane.md) explains freshness.

## Post-quantum transparent coins

Use a [post-quantum lookup string](../architecture/wallet-data-plane.md#transparent-address-data)
to name a post-quantum lock. Address indexes use the lock hash as the key.

| Surface | Post-quantum data |
| --- | --- |
| Native wallet | Address balances, history, UTXOs, and outpoint spend status. Decoded mempool entries list pending post-quantum outputs and spends after their script counterparts. |
| Explorer | Address activity, deltas, and ranking include post-quantum keys. Transaction and block detail use separate post-quantum fields. The canonical store keeps one ordered coinbase output list for each displaced block. Explorer puts its post-quantum outputs in the response’s `post_quantum_coinbase_outputs` field. |
| Cipherscan | Address reads and ranking use lookup strings. Transaction arrays list post-quantum inputs and outputs after their script counterparts. [Cipherscan fields](../architecture/cipherscan-adapter.md#post-quantum-transparent-coins) describes the response fields. |
| Compact transactions | Leave the pool filter empty for [native compact ranges](../architecture/wallet-data-plane.md#compact-blocks). For lightwalletd `GetBlockRange` and `GetMempoolTx`, check [`pqCompactSupport`](lightwalletd-compatibility.md#post-quantum-addresses) and request `PQ_TRANSPARENT`. |
| lightwalletd address methods | Check [`pqTransparentSupport`](lightwalletd-compatibility.md#post-quantum-addresses) before requesting a balance, mined history, or UTXOs for a single-receiver address. RocksDB (`wallet` or `explorer`) and PostgreSQL `wallet` use the wallet index, RocksDB `light-wallet` forwards to a compatible node, and PostgreSQL `light-wallet` does not serve these lookups. |

Coinbase rewards and transparent value totals include post-quantum values.
The wallet projection and materializer reject a spend when the input kind
does not match the output's lock.
