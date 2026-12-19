# Capabilities

This page explains how a client learns what a Zinder server supports, and
lists every capability string with the condition under which a server
advertises it. It is for developers of wallets, explorers, and other clients
of the native `ChainIndex`, `WalletIndex`, and `ExplorerQuery` APIs.

## What a capability string is

A capability string names one operation, or one optional field, that a server
supports. Clients check for it before they call, instead of parsing a Zinder
version. Every string has this shape:

```text
{surface}.{noun}.{operation}_v{N}
```

For example, `chain.read.compact_block_range_v2` gates
`ChainIndex.CompactBlocksInRange`.

- Match strings exactly. The `_vN` suffix is part of the identity, so
  `_v2` is a different capability from `_v1`, not an upgrade of it.
- A server advertises a capability only when the endpoint it composed can
  serve it: the method, the stored data it needs, and the providers behind
  it. Wallet capabilities describe the admitted runtime. A temporary outage
  can cause a wallet request to fail while its capability remains advertised.
  The Explorer also checks view coverage and the wallet descriptor for methods
  that require them.
- A method can exist in the protobuf schema without its capability being
  advertised. On `ChainIndex` and `WalletIndex`, calling such a method fails with
  `ENDPOINT_CAPABILITY_UNAVAILABLE`.
- Field capabilities, such as `chain.read.transaction_bytes_v2`, gate an
  optional field on another method. Without the capability, the field is
  absent, and absence says nothing about the chain. One case differs: a
  store without transaction bodies whose `[node]` is not a verified archive
  withholds `chain.read.transaction_bytes_v2`, yet `Transaction` still
  carries the bodies that node returns and fails with
  `TRANSACTION_BODY_UNAVAILABLE` for one it does not. That capability is
  also the only one that can change while `zinder-query` runs, so read it
  from `ServerInfo`, which reports it per request, rather than caching it.
  `chain.read.transaction_bytes_v1` is advertised only by a store that
  retains every body, together with `_v2`.
  A client that needs bytes requires `_v2` and reads it per request, or
  requires `_v1` when it checks once and caches the answer for its process
  lifetime.
- Capability names describe meaning, not implementation. They never name a
  storage engine, a transport, or a consumer product.

## How a client discovers capabilities

| Client | Where to read the list |
| --- | --- |
| Native wallet client | `ChainIndex.ServerInfo`, in `info.common.capabilities` |
| Rust SDK (`zinder-client`) | `ChainIndex::server_info()`, in `ServerInfo.capabilities` |
| Explorer client | `ExplorerQuery.ServerInfo`, in `info.common.capabilities` |
| Operator or dashboard | The `capabilities` field of `/healthz` on the operational endpoint. The Explorer and `zinder-query` report their startup snapshot here. A `zinder-query` on PostgreSQL reports an empty list until it opens the store. Use `ServerInfo` for current capabilities |
| Lightwalletd client | None. `CompactTxStreamer` has no capability strings. Its post-quantum support is the `pqTransparentSupport` and `pqCompactSupport` flags of `GetLightdInfo`; see [Post-quantum addresses](lightwalletd-compatibility.md#post-quantum-addresses). |

The same `ServerInfo` also carries `contract_revision`, which increases when
the meaning of an existing wire surface changes. A client can require a
minimum revision as well as specific capabilities. `zinder-query` and
`zinder-compat-lightwalletd` admit ingest control only at their own contract
revision, so the runtimes of one deployment must share a revision; see
[Upgrading the node](../runbooks/upgrading-the-node.md#before-you-start).

In Rust, check the typed `Capability` instead of copying a string. A string
the client does not know arrives as `Capability::Unknown`, so a newer server
does not break an older client:

```rust
use zinder_client::{Capability, CapabilityDescriptor, ChainIndex};

let info = index.server_info().await?;
if info.supports(Capability::Broadcast) {
    // The server can broadcast transactions.
}
```

The transaction-bytes strings have typed variants. Check
`Capability::TransactionBytes` (`chain.read.transaction_bytes_v2`) on the
`ServerInfo` you fetch for each request, and
`Capability::TransactionBytesForProcessLifetime`
(`chain.read.transaction_bytes_v1`) when you check once at startup and cache
the answer:

```rust
// Per request: re-read ServerInfo, because this one can change while the server runs.
if info.supports(Capability::TransactionBytes) {
    // `Transaction` carries raw bytes for this request.
}

// Startup preflight whose answer is cached for the process lifetime.
if info.supports(Capability::TransactionBytesForProcessLifetime) {
    // The store retains every transaction body.
}
```

These wallet strings have no typed variant and arrive as
`Capability::Unknown`: `chain.read.block_header_by_selector_v1`,
`chain.read.compact_block_at_v2`, and
`chain.read.latest_tree_state_checkpoint_v2`. To check one, call
`info.has("chain.read.compact_block_at_v2")` with the exact string.

`IndexServerInfo.node` is a different list. It holds the capabilities that
the first verified broadcast node reported, and it stays empty until a node
passes verification. [ADR-0015](../adrs/0015-wallet-runtime-composition.md)
records how a wallet runtime composes its capability set.

## Capability list

The list below holds every public capability string. Private `ingest.*`
capabilities of the control API are not listed.

<!-- capability-list:public-interfaces:start -->
```text
chain.read.visible_tip_block_v1
chain.read.settled_tip_block_v1
chain.read.block_id_by_selector_v1
chain.read.block_header_by_selector_v1
chain.read.consensus_header_v1
chain.read.history_proof_v1
chain.read.compact_block_witnesses_v1
chain.read.compact_block_at_v2
chain.read.compact_block_range_v2
chain.read.compact_block_range_v3
chain.read.wide_compact_block_range_v1
chain.read.visible_tip_pin_v1
chain.read.data_coverage_v1
chain.read.compact_nullifier_range_v1
chain.read.standard_fee_v1
chain.read.compact_block_ironwood_v2
chain.read.full_block_at_v1
chain.read.full_block_range_v1
chain.read.tree_state_at_height_v2
chain.read.latest_tree_state_checkpoint_v2
chain.read.subtree_roots_in_range_v1
chain.read.subtree_roots_ironwood_v1
chain.read.transaction_by_id_v3
chain.read.transaction_status_v1
chain.read.transaction_bytes_v1
chain.read.transaction_bytes_v2
chain.read.server_info_v2
chain.read.network_upgrade_activations_v1
chain.read.network_upgrade_schedule_v1
chain.broadcast.transaction_v1
chain.events.chain_v1
chain.events.resume_point_v1
chain.follow.blocks_v1
chain.snapshot.mempool_v4
chain.events.mempool_v3
chain.read.chain_value_pools_at_tip_v1
wallet.address.transparent_balances_v2
wallet.address.transparent_batch_unspent_outputs_v2
wallet.address.transparent_unspent_outputs_v2
wallet.address.transparent_unspent_output_tx_index_v1
wallet.address.transparent_history_v2
wallet.read.transparent_outpoint_spend_status_v2
wallet.events.transparent_address_chain_v1
explorer.server_info_v1
explorer.transaction.detail_v5
explorer.block.summary_v1
explorer.block.production_series_v2
explorer.block.production_time_range_v1
explorer.block.detail_v1
explorer.block.transactions_v2
explorer.block.final_note_commitment_roots_v1
explorer.block.activity_distribution_v1
explorer.search_v2
explorer.commitment_root.search_v1
explorer.commitment_root.displaced_matches_v1
explorer.mempool.summary_v1
explorer.mempool.snapshot_v1
explorer.mempool.activity_v1
explorer.transparent_address.activity_v3
explorer.transparent_address.deltas_v2
explorer.fee.summary_v1
explorer.fee.conventional_distribution_v1
explorer.fee.paid_distribution_v1
explorer.value_pool.summary_v1
explorer.network_upgrade.status_v1
explorer.value_pool.flow_history_v1
explorer.value_pool.flow_events_in_range_v1
explorer.value_pool.flow_summary_v1
explorer.value_pool.flow_amount_threshold_summary_v1
explorer.value_pool.flow_rounded_amount_summary_v1
explorer.value_pool.balance_history_v1
explorer.chain.reorg_history_v1
explorer.chain.displaced_block_history_v1
explorer.chain.displaced_block_detail_v1
explorer.mempool.event_counts_v1
explorer.transaction.fees_v1
explorer.transaction.history_v1
explorer.transaction.recent_v1
explorer.transaction.history_v2
explorer.transaction.intrinsic_value_balances_v1
explorer.transaction.component_summary_v2
explorer.transparent_address.ranking_v2
explorer.overview.snapshot_v1
explorer.migration.overview_v1
explorer.migration.cohorts_v1
explorer.migration.denominations_v1
```
<!-- capability-list:public-interfaces:end -->

## Native index capabilities

`zinder-query` advertises the `chain.*` strings of `ChainIndex` and the
`wallet.*` strings of `WalletIndex` in one list, from
`ChainIndex.ServerInfo`. It derives that capability set once, after it admits its
storage and, on RocksDB storage, its ingest control connection, and keeps it
for the life of the process, with one exception: on a store without transaction bodies,
`chain.read.transaction_bytes_v2` follows its node's current standing and
can appear or go away while the query runs. The admitted storage and
dependencies determine the set.
`storage.raw_blob_policy` on the reader sets minimum retention. An admitted
primary may retain additional blobs, and capabilities reflect the primary's
persisted retention.

"Always" below means every `zinder-query` that starts advertises it, and
"With `WalletIndex`" means every `zinder-query` over RocksDB storage or over
PostgreSQL storage with a configured wallet store. A `ChainIndex`-only
PostgreSQL query serves `ChainIndex` alone and advertises no `wallet.*` string.
A `CompactBlocksInRange` request that asks for a descending range or a
pool filter fails with `ENDPOINT_CAPABILITY_UNAVAILABLE` on a server that
does not advertise `chain.read.compact_block_range_v3`.

| Capability | Gates | Advertised when |
| --- | --- | --- |
| `chain.read.visible_tip_block_v1` | `VisibleTipBlock` | Always |
| `chain.read.settled_tip_block_v1` | `SettledTipBlock` | Always |
| `chain.read.block_id_by_selector_v1` | `BlockIdBySelector` | Always |
| `chain.read.block_header_by_selector_v1` | `BlockHeaderBySelector` | Always |
| `chain.read.consensus_header_v1` | `BlockHeaderBySelector` with `include_consensus_header` | Canonical store built with `storage.light_client_proofs` |
| `chain.read.compact_block_witnesses_v1` | `CompactBlockWitnesses` | Canonical store built with both `storage.light_client_proofs` and `storage.full_blocks` |
| `chain.read.history_proof_v1` | `HistoryProof` | Canonical store built with `storage.light_client_proofs` |
| `chain.read.compact_block_at_v2` | `CompactBlock` | Always |
| `chain.read.compact_block_range_v2` | `CompactBlocksInRange` | Always |
| `chain.read.compact_block_range_v3` | Descending ranges and pool filters on `CompactBlocksInRange` | Always |
| `chain.read.wide_compact_block_range_v1` | Ranges wider than 1,000 blocks on `CompactBlocksInRange` | Always |
| `chain.read.visible_tip_pin_v1` | `at_visible_tip` epoch pins on every pinnable method ([How reads stay consistent](../architecture/wallet-data-plane.md#how-reads-stay-consistent)) | Always |
| `chain.read.data_coverage_v1` | `coverage` on each `ChainView` whose epoch the answering reader can vouch for, and the `data_coverage` policy on `ServerInfo` ([Data coverage](../architecture/wallet-data-plane.md#data-coverage)) | Always |
| `chain.read.compact_nullifier_range_v1` | `CompactNullifiersInRange` | Always |
| `chain.read.standard_fee_v1` | `StandardFee` | With a configured upstream node; reads require verification |
| `wallet.address.transparent_balances_v2` | `TransparentAddressBalances` | With `WalletIndex` |
| `wallet.address.transparent_batch_unspent_outputs_v2` | `TransparentAddressesUnspentOutputs` | With `WalletIndex` |
| `chain.read.compact_block_ironwood_v2` | Ironwood fields on compact blocks | Always |
| `chain.read.full_block_at_v1` | `FullBlock` | The admitted canonical store retains all raw blobs |
| `chain.read.full_block_range_v1` | `FullBlocksInRange` | The admitted canonical store retains all raw blobs |
| `chain.read.tree_state_at_height_v2` | `TreeStateAtHeight` | Always |
| `chain.read.latest_tree_state_checkpoint_v2` | `LatestTreeStateCheckpoint` | Always |
| `chain.read.subtree_roots_in_range_v1` | `SubtreeRoots` | Always |
| `chain.read.subtree_roots_ironwood_v1` | Ironwood protocol on `SubtreeRoots` | Always |
| `chain.read.transaction_by_id_v3` | `Transaction` | The live mempool serves transaction lookups |
| `chain.read.transaction_status_v1` | `status_only` on `Transaction`, which answers a mined transaction without reading its body | As above |
| `chain.read.transaction_bytes_v1` | `raw_transaction_bytes` on `Transaction`, for the life of the process | As above, and the admitted query retains every transaction body itself |
| `chain.read.transaction_bytes_v2` | `raw_transaction_bytes` on `Transaction` | As above, and the admitted query retains transaction bodies, or its `[node]` currently passes verification against the served chain and reports archive storage, re-evaluated once per `[node.health].poll_interval` |
| `chain.read.server_info_v2` | `ServerInfo` | Always |
| `chain.read.network_upgrade_activations_v1` | `NetworkUpgradeActivations` | Always |
| `chain.read.network_upgrade_schedule_v1` | `include_chain_view` on `NetworkUpgradeActivations`, which returns `chain_view`, the epoch its activations were read from ([Network-upgrade schedule](../architecture/wallet-data-plane.md#network-upgrade-schedule)) | Always |
| `chain.broadcast.transaction_v1` | `BroadcastTransaction` | A `[node]` endpoint is configured |
| `chain.events.chain_v1` | `ChainEvents` | Always |
| `chain.events.resume_point_v1` | `ChainEventsResumePoint` | Always |
| `chain.follow.blocks_v1` | `FollowBlocks` | Always |
| `chain.snapshot.mempool_v4` | `MempoolSnapshot` | The live mempool serves snapshots |
| `chain.events.mempool_v3` | `MempoolEvents` | The live mempool serves events |
| `chain.read.chain_value_pools_at_tip_v1` | `ChainValuePoolsAtTip` | Ingest control serves chain value pools, which it does when its node lists `getblockchaininfo` ([Node source boundary](../architecture/node-source-boundary.md#capabilities)). On PostgreSQL storage, a `[node]` endpoint is configured |
| `wallet.address.transparent_unspent_outputs_v2` | `TransparentAddressUnspentOutputs` | With `WalletIndex` |
| `wallet.address.transparent_unspent_output_tx_index_v1` | `tx_index_in_block` on `TransparentAddressUnspentOutputs` and `TransparentAddressesUnspentOutputs` outputs | With `WalletIndex` |
| `wallet.address.transparent_history_v2` | `TransparentAddressTxIdsInRange` | With `WalletIndex` |
| `wallet.read.transparent_outpoint_spend_status_v2` | `TransparentOutpointSpendStatus` | With `WalletIndex` |
| `wallet.events.transparent_address_chain_v1` | `TransparentAddressChainEvents` | With `WalletIndex` |

The live mempool is the writer's ingest control over RocksDB storage and
the writer's mempool tables over PostgreSQL storage. `zinder-ingest` serves
every mempool read through both, so the three live-mempool conditions hold in
every deployment that runs `zinder-query`. The query reads which methods
ingest control serves once, when it admits ingest control at startup. A query
over PostgreSQL storage admits no ingest control, so it reads chain value pools
from its own node instead. It advertises
`chain.read.chain_value_pools_at_tip_v1` only when a `[node]` is configured.

The four `wallet.address.*_v2` capabilities accept a post-quantum address
as well as a script address, and their unspent outputs carry a post-quantum
output's lock rather than a script; see
[Transparent address data](../architecture/wallet-data-plane.md#transparent-address-data).

Every lock hash is tagged, so a script's lock hash differs from the plain
SHA-256 of its `scriptPubKey`. `chain.read.transaction_by_id_v3`,
`chain.snapshot.mempool_v4`, and `chain.events.mempool_v3` carry tagged
output lock hashes in mempool entries, and so do ingest control's
`ingest.control.mempool_snapshot_v4`, `ingest.control.mempool_transaction_v3`,
and `ingest.control.mempool_events_v3`.
`wallet.read.transparent_outpoint_spend_status_v2` reports an `input_index`
that can number a post-quantum input. The Explorer capabilities that carry
lock hashes are listed under [Explorer capabilities](#explorer-capabilities).

Broadcast is advertised as soon as a node endpoint is configured, before any
endpoint is verified; see
[Node source boundary](../architecture/node-source-boundary.md#capabilities)
for verification.

`BlockHeaderBySelector` returns the block identity, previous block hash,
transaction Merkle root, raw commitment bytes, block time in Unix seconds,
compact difficulty target, nonce, and version. Hashes and the Merkle root use
lowercase hex in RPC byte order. Ordinary reads omit the Equihash solution.
With `chain.read.consensus_header_v1`, set `include_consensus_header = true`
to receive the complete consensus serialization, including the solution, in
`block_header.consensus_header`. The SDK exposes `consensus_header_by_selector`.

With `chain.read.history_proof_v1`, [verify a tree state](../architecture/wallet-data-plane.md#verify-a-historical-tree-state)
against a later block whose hash you trust. The proof includes all required
headers. You do not need a separate header lookup or a wallet projection.
The `BLOCK_HEADERS` and `TREE_STATES` coverage classes alone do not imply
proof support. The proof and both kinds of header response carry the
coverage of their own epoch when the reader can state it.

`chain.read.compact_block_witnesses_v1` adds evidence for an
[authenticated shielded scan](../architecture/wallet-data-plane.md#authenticate-a-shielded-scan).
Use `ChainIndex::authenticated_scan` with the `history-proofs` SDK feature.
The endpoint must support visible-tip pins, history proofs, tree states,
and shielded compact range filters. A store retaining only proofs still
serves verified tree states. Stop the scan if the witness capability is
missing. Even with this capability, Zinder cannot prove a [block with both
shielded activity and a version 7 transaction](verified-scans.md#which-blocks-can-you-verify).

## Explorer capabilities

`zinder-explorer` computes its set from what it has open, each time it
answers `ServerInfo`. For `ValuePoolSummary`, it also checks the wallet
endpoint's advertised capabilities. It caches a successful probe for 60
seconds. A probe has two seconds to connect and read the descriptor. When a
probe fails, the Explorer omits the capability and can retry after five seconds. In the table, "wallet query" means
`explorer.wallet_query_endpoint` is set, "views" means the Explorer
materialized-view store is open (which requires a running
`zinder-materializer`), and "canonical store" means the read-only canonical secondary
for `storage.path` is open.

| Capability | Gates | Advertised when |
| --- | --- | --- |
| `explorer.server_info_v1` | `ServerInfo` | Always |
| `explorer.search_v2` | `Search` | Wallet query |
| `explorer.mempool.summary_v1` | `MempoolSummary` | Wallet query |
| `explorer.mempool.snapshot_v1` | `MempoolSnapshot` | Wallet query |
| `explorer.mempool.activity_v1` | `MempoolActivity` | Wallet query |
| `explorer.value_pool.summary_v1` | `ValuePoolSummary` | Wallet query that advertises `chain.read.chain_value_pools_at_tip_v1` |
| `explorer.network_upgrade.status_v1` | `NetworkUpgradeStatus` | Wallet query |
| `explorer.chain.reorg_history_v1` | `ChainReorgHistory` | Views |
| `explorer.chain.displaced_block_history_v1` | `DisplacedBlockHistory` | Canonical store |
| `explorer.chain.displaced_block_detail_v1` | `DisplacedBlockDetail` | Canonical store |
| `explorer.transaction.detail_v5` | `TransactionDetail` | Views and wallet query |
| `explorer.transaction.fees_v1` | Input values and paid fee on `TransactionDetail` | Views and wallet query |
| `explorer.transaction.intrinsic_value_balances_v1` | `intrinsic_value_balances` on `TransactionDetail` and `TransactionHistory` | Views, wallet query, and canonical store |
| `explorer.transaction.recent_v1` | `RecentTransactions` | Views and wallet query |
| `explorer.transaction.component_summary_v2` | `TransactionComponentSummary` | Views and wallet query |
| `explorer.transaction.history_v1` | `TransactionHistory` | Wallet query, and the transaction history view has data |
| `explorer.transaction.history_v2` | `TransactionHistory` | Wallet query, canonical store, and complete transaction-history coverage matching the canonical tip |
| `explorer.block.summary_v1` | `BlockSummariesInRange` | Views and wallet query |
| `explorer.block.production_series_v2` | `BlockProductionSeries` | Views and canonical store |
| `explorer.block.production_time_range_v1` | `BlockProductionInTimeRange` | Views, canonical store, and the block production time view covers the chain |
| `explorer.block.detail_v1` | `BlockDetail` | Views and wallet query |
| `explorer.block.transactions_v2` | `BlockTransactions` | Views, wallet query, and canonical store |
| `explorer.block.final_note_commitment_roots_v1` | `final_note_commitment_roots` on `BlockTransactions` | Views, wallet query, and canonical store |
| `explorer.block.activity_distribution_v1` | `BlockActivityDistribution` | Views and wallet query |
| `explorer.commitment_root.search_v1` | `CommitmentRootSearch` | Views and canonical store |
| `explorer.commitment_root.displaced_matches_v1` | Displaced matches and coverage on `CommitmentRootSearch` | Views and canonical store |
| `explorer.transparent_address.activity_v3` | `TransparentAddressActivity` | Views and wallet query, and the address ranking is built |
| `explorer.transparent_address.ranking_v2` | `TransparentAddressRanking` | Views and wallet query, and the address ranking is built |
| `explorer.transparent_address.deltas_v2` | `TransparentAddressDeltas` | Views and wallet query |
| `explorer.fee.summary_v1` | `FeeSummary` | Views and wallet query |
| `explorer.fee.conventional_distribution_v1` | `ConventionalFeeDistribution` | Views and wallet query, and the distribution covers the chain |
| `explorer.fee.paid_distribution_v1` | `PaidFeeDistribution` | Unadvertised. The materializer builds the `paid_fee_distribution` view, but `zinder-explorer` does not serve it |
| `explorer.value_pool.flow_history_v1` | `ValuePoolFlowHistory` | Views and wallet query |
| `explorer.value_pool.flow_events_in_range_v1` | `ValuePoolFlowEventsInRange` | Views and wallet query |
| `explorer.value_pool.flow_summary_v1` | `ValuePoolFlowSummary` | Views and wallet query |
| `explorer.value_pool.flow_amount_threshold_summary_v1` | `ValuePoolFlowAmountThresholdSummary` | Views and wallet query |
| `explorer.value_pool.flow_rounded_amount_summary_v1` | `ValuePoolFlowRoundedAmountSummary` | Views and wallet query |
| `explorer.value_pool.balance_history_v1` | `ValuePoolBalanceHistory` | Unadvertised. No runtime writes balance history |
| `explorer.mempool.event_counts_v1` | `MempoolEventCounts` | Unadvertised. No runtime indexes mempool event counts |
| `explorer.overview.snapshot_v1` | `OverviewSnapshot` | Views and wallet query |
| `explorer.migration.overview_v1` | `MigrationOverview` | Views and wallet query |
| `explorer.migration.cohorts_v1` | `MigrationCohorts` | Views and wallet query |
| `explorer.migration.denominations_v1` | `MigrationDenominations` | Views and wallet query |

These explorer capabilities are defined on the wire but a Zinder deployment never advertises them:

- `explorer.fee.paid_distribution_v1`
- `explorer.value_pool.balance_history_v1`
- `explorer.mempool.event_counts_v1`

`explorer.search_v2`, `explorer.transparent_address.activity_v3`,
`explorer.transparent_address.deltas_v2`, `explorer.transparent_address.ranking_v2`,
and `explorer.transaction.detail_v5` take and return tagged lock hashes and
name post-quantum keys.

[Explorer plane](../architecture/explorer-plane.md) describes what each
explorer method returns.

## Capabilities by preset

The deployment preset and storage engine decide which runtimes start, so they
decide which capability strings a server can advertise.
See [Features](../features.md#deployment-profiles) for what each preset stores.

| Preset | Advertised strings |
| --- | --- |
| `light-wallet` on `rocksdb` | None. It runs no `zinder-query` and no `zinder-explorer`, and `CompactTxStreamer` has no capability strings. |
| `light-wallet` on `postgres` | The `chain.*` strings in [Native index capabilities](#native-index-capabilities), under the conditions in that table, and no `wallet.*` string. Its `zinder-query` serves `ChainIndex` without `WalletIndex`. |
| `wallet` | The `chain.*` and `wallet.*` strings in [Native index capabilities](#native-index-capabilities), under the conditions in that table. |
| `explorer` on `rocksdb` | The `chain.*` and `wallet.*` strings, plus the explorer strings whose conditions in [Explorer capabilities](#explorer-capabilities) hold. |
| `explorer` on `postgres` | Only [explorer reads from the canonical store](integration-surfaces.md#explorer-and-analytics-backends). |

A `ChainIndex`-only PostgreSQL deployment has no wallet projection, so it
advertises no `wallet.*` string. When a PostgreSQL wallet store is configured,
`zinder-query` mounts `WalletIndex` and advertises every `wallet.*` capability. It reads the live mempool from the writer's mempool tables,
so it advertises the transaction and mempool strings as a RocksDB deployment
does. It has no ingest control, so it reads chain value pools from its own
node. With a `[node]`, it advertises `chain.read.chain_value_pools_at_tip_v1`,
`chain.read.standard_fee_v1`, and `chain.broadcast.transaction_v1`.

On RocksDB with `wallet` and `explorer`, a default store retains no raw blobs, and these
presets then require a `[node]`. As a result:

- `chain.read.standard_fee_v1` and `chain.broadcast.transaction_v1` are
  advertised.
- `chain.read.transaction_bytes_v2` needs that `[node]` to pass verification
  and report archive storage.
- `chain.read.full_block_at_v1`, `chain.read.full_block_range_v1`, and
  `chain.read.transaction_bytes_v1` are absent. `--full-blocks` sets
  `storage.raw_blob_policy = "all"`, which advertises them.

Several explorer conditions need the materialized views to cover the chain, so
a freshly started `explorer` preset advertises fewer strings until the views
catch up. Read `ServerInfo` for the live set instead of copying a list.
