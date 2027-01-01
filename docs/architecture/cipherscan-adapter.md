# Cipherscan adapter

This page explains what `zinder-cipherscan` does, where its responsibilities end, and what each Cipherscan route returns. It is for operators deciding whether to point Cipherscan at Zinder and for developers changing the adapter.

## What it is

Cipherscan is a Zcash block explorer with its own REST and WebSocket API. `zinder-cipherscan` keeps Cipherscan's routes and JSON shapes and answers them from Zinder's native `ExplorerQuery` and `ChainIndex` services. Cipherscan can switch its API base URL to the adapter without frontend changes.

Cipherscan is now called [ZecBlock](https://zecblock.com). This page and the adapter keep the earlier name. The adapter implements the unversioned `/api/*` routes. ZecBlock marks those routes as deprecated on its own mainnet host and publishes a versioned API at `https://api.zecblock.com/v1`, which uses different paths and wraps each payload in `data` and `meta`. The adapter does not serve `/v1`.

```text
Cipherscan UI
    -> zinder-cipherscan     REST and WebSocket routes, Cipherscan JSON
        -> ExplorerQuery            zinder-explorer-query
        -> ChainIndex               zinder-query
        -> market-price provider    CoinGecko by default
```

The adapter is optional. Enable it via `zinder serve --preset explorer` (or `zinder run cipherscan`) from the unified `zinder` binary and `ghcr.io/zcashfoundation/zinder` OCI image. It pairs with [Explorer](explorer-plane.md) and `zinder-query`, opens no storage of its own, and keeps only bounded in-memory caches, so it restarts without a backfill. The [service README](../../plugins/zinder-cipherscan/README.md) documents flags and environment variables.

## Boundaries

- **Zinder** owns chain facts, views, coverage, epoch-consistent reads, and explicit absence. Native names stay product-neutral.
- **The adapter** owns HTTP routing, request coercion, Cipherscan field names, address encoding, display units, bounded product calculations, and caches. It never turns a missing value into zero or an empty successful result.
- **Sidecars**, which are services Cipherscan would run beside the adapter, own data that is not a Zcash chain fact: labels, prices beyond the built-in provider, mining-pool branding, node monitoring, names, bridges, and identity or risk analytics. The adapter answers those routes with a stable unavailable or degraded response.

When a page needs a reusable chain fact that the native APIs cannot supply, the fact is added to Zinder as a narrow native surface. The adapter never calls the node directly and never stores chain data.

## How failures reach Cipherscan

`zinder-explorer-query` serves the canonical-backed explorer methods (`BlockProductionSeries`, `BlockProductionInTimeRange`, `BlockTransactions`, `CommitmentRootSearch`, `DisplacedBlockHistory`, and `DisplacedBlockDetail`), plus `intrinsic_value_balances` and `explorer.transaction.history_v1` once its canonical secondary and view coverage match the canonical tip ([Explorer plane](explorer-plane.md)). `PaidFeeDistribution`, `ValuePoolBalanceHistory`, and `MempoolEventCounts` are not advertised. Routes that call `ValuePoolSummary` without checking a capability first, such as `/api/supply`, `/api/supply/transparent-breakdown`, `/api/network/stats`, and `/api/migration/overview`, answer 502 `upstream_error` when the wallet query does not serve chain value pools, which happens when the writer's node does not report them ([Explorer capabilities](../reference/capabilities.md#explorer-capabilities)). When a route's required capability is unadvertised or the canonical/view coverage is not ready yet, it responds in one of three ways:

- If the adapter calls the method directly, a native `FAILED_PRECONDITION` becomes HTTP 502 with code `upstream_error`. The one exception is a pending transaction whose format this Zinder build cannot decode, described under [Pending transactions](#pending-transactions).
- If the adapter checks the capability first, it returns HTTP 503 with code `upstream_field_unavailable`.
- If a weaker native source exists, the route answers HTTP 200 with `degraded: true` and an `unavailable` list.

A route whose data belongs to a sidecar answers with `degraded: true` and an `unavailable` list that names the missing source, in one of three shapes:

- HTTP 503 with `success: false`, for labels, cross-chain analytics, name lookup, Crosslink consensus and finalizer data, fork-monitor reports, and uncle reports.
- HTTP 200 with empty, zero, or null placeholders. This covers mining ranking, hashrate share, miner behavior, and the ZODL leaderboard; peers, nodes, and node history; chain size history; privacy risks, linkage edges, batch risks, clusters, graph, patterns, and recommended swap amounts; uncle nodes; name events; and Crosslink divergence history and bootstrap information.
- HTTP 404 with `success: false`, for shield batch-pattern lookups (`/api/privacy/shield/:txid/batch`).

<a id="while-the-writer-holds-at-an-upgrade"></a>

## While the writer holds at an upgrade

When the canonical writer holds below the first block of a network upgrade this release cannot decode ([Chain ingestion](chain-ingestion.md#blocks-this-release-cannot-decode)), the adapter reports `upgrade_not_decodable` ([Readiness](../reference/readiness.md#cipherscan-adapter)). A route whose answer depends on the chain tip returns HTTP 503 with code `upgrade_not_decodable` instead of `upstream_unavailable`:

- Routes that report the visible tip: `/api/info`, `/api/blockchain-info`, `/api/blocks`, `/api/blocks/list`, `/api/network/blocks/recent`, `/api/network/halving`, `/api/network/mining-metrics`, `/api/mining/rewards`, `/api/network/fees`, `/api/network/protocol-stats`, `/api/circulating-supply`, `/api/crosslink/fork-monitor`, and `/api/analytics/usage-clock`.
- Routes that report value pools at the tip: `/api/supply`, `/api/supply/transparent-breakdown`, `/api/network/stats`, `/api/network/emission`, `/api/pools/overview`, `/api/privacy-stats`, and `/api/migration/overview`.
- The mempool: `/api/mempool`, and `/api/mempool/tx/{id}` for a transaction the served chain does not hold.
- The transaction routes, `/api/tx/{id}` and its verbose, raw, and linkability variants, and `/api/scan/orchard`, for a transaction the served chain does not hold. A mined transaction keeps serving.

`/api/tx/raw/batch` keeps its partial-success shape instead. It answers HTTP 200 and lists each transaction the served chain does not hold under `failed`, with the upstream refusal's message as its `error`. A batch in which every transaction fails therefore carries no `upgrade_not_decodable` code.

The realtime WebSocket loses its mempool event source, so the adapter closes open connections with code 1013, as [Realtime WebSocket](#realtime-websocket) describes, and closes new ones the same way while the hold lasts. Every other route keeps serving the chain below the held block.

## Coverage matrix

Status is what each route family does against the current Explorer runtime when both the materialized-view store and the canonical secondary are open. Routes are GET unless marked otherwise. Any `/api/*` route not listed returns 404 with a "not implemented" error.

| Routes | Status | Native source |
| --- | --- | --- |
| `/api/info`, `/api/blockchain-info`, `/api/network/health` | Works | `VisibleTipBlock`, `ServerInfo`, readiness |
| `/api/blocks`, `/api/blocks/list`, `/api/network/blocks/recent`, `/api/block/:heightOrHash` | Works (`BlockDetail` / `BlockTransactions` / `DisplacedBlockDetail` for orphaned hashes) | `BlockProductionSeries`, `BlockTransactions`, `DisplacedBlockDetail` |
| `/api/tx/:txid`, `/api/tx/:txid/raw`, `/api/tx/raw/batch` (POST), `/api/tx/:txid/verbose` | Works for retained bytes and for [pending transactions](#pending-transactions). Verbose decoding is degraded. Output `spent` is `null` while the spend view does not cover the response epoch. See [Transaction fees](#transaction-fees) for `fee` and `feeSource` | `TransactionDetail`, `ChainIndex.Transaction` |
| `/api/tx/broadcast` (POST) | Works | `ChainIndex.BroadcastTransaction` |
| `/api/transactions/list`, `/api/tx/shielded` | Works once transaction history covers the canonical tip (`explorer.transaction.history_v1`) | `TransactionHistory` |
| `/api/scan/orchard` (POST) | Works under the same condition. Answers 503 with code `candidate_scan_unavailable` when transaction-history coverage does not include the requested range, such as a range above the indexed tip, when the range exceeds the bounded scan, or when a candidate lacks retained raw bytes | `TransactionHistory`, `ChainIndex.Transaction` |
| `/api/search/anchor/:root` | Works, including retained displaced matches | `CommitmentRootSearch` |
| `/api/mempool`, `/api/mempool/tx/:txid` | Works. See [Pending transactions](#pending-transactions) | `MempoolSnapshot`, `TransactionDetail`, `ChainIndex.Transaction` |
| Root WebSocket | Works (`mempool_tx`, `mempool_removed`, `new_block`, and `privacy_stats` frames). See [Realtime WebSocket](#realtime-websocket) | `ChainIndex.ChainEvents`, `ChainIndex.MempoolEvents`, `BlockProductionSeries` |
| `/api/address/:address`, `/api/rich-list` | Works | `TransparentAddressActivity`, `TransparentAddressRanking` |
| `/api/labels`, `/api/label/:address` | Unavailable: needs a label sidecar | None |
| `/api/supply`, `/api/supply/transparent-breakdown` | Works when the wallet query serves chain value pools; otherwise 502 `upstream_error` | `ValuePoolSummary`, `TransparentAddressRanking` |
| `/api/circulating-supply`, `/api/network/halving` | Works | Visible tip height and local consensus rules |
| `/api/network/emission`, `/api/pools/overview`, `/api/network/pool-history` | 503 while the Explorer omits `explorer.value_pool.balance_history_v1` | `ValuePoolSummary`, `ValuePoolBalanceHistory` |
| `/api/network/stats` | Works when the wallet query serves chain value pools; otherwise 502 `upstream_error` | `ValuePoolSummary`, `BlockProductionSeries` |
| `/api/network/fees` | Works. The fee tiers use the [marginal fee](explorer-plane.md#fees) for the block after the summarized range | `FeeSummary` |
| `/api/network/fee-distribution` | Degraded to conventional fees, because `PaidFeeDistribution` is never advertised | `ConventionalFeeDistribution` |
| `/api/shielded/list`, `/api/pools/flows` | Works | `ValuePoolFlowHistory`, `ValuePoolFlowSummary` |
| `/api/mining/rewards`, `/api/network/mining-metrics` | Works | `BlockProductionSeries` |
| `/api/mining/pool-distribution` | Works once block production time view has coverage | `BlockProductionInTimeRange` |
| `/api/mining/pool-ranking`, `/api/mining/hashrate-share`, `/api/mining/miner-behavior`, `/api/mining/zodl-leaderboard` | Degraded: needs a sidecar | None |
| `/api/network/protocol-stats`, `/api/stats/shielded-count`, `/api/stats/shielded-daily`, `/api/analytics/usage-clock`, `/api/analytics/anonymity-set`, `/api/analytics/shielding-distribution` | Works once the underlying views have coverage | `TransactionComponentSummary`, `BlockActivityDistribution`, `ChainIndex.NetworkUpgradeActivations`, value-pool methods |
| `/api/blend-check`, `/api/blend-check/split`, `/api/privacy/common-amounts`, `/api/tx/:txid/linkability` | Works once coverage is complete. Results are heuristics, not identity or safety claims | Value-pool flow summaries, `TransactionDetail` |
| `/api/privacy-stats` | Works when the wallet query serves chain value pools and the underlying views have coverage; without chain value pools, 502 `upstream_error` | `ValuePoolSummary`, `ValuePoolBalanceHistory`, `TransactionComponentSummary` |
| Other `/api/privacy/*` routes: risks, linkage edges, batch risks, clusters, graph, patterns, and `/api/privacy/recommended-swap-amounts` | Degraded: needs a sidecar | None |
| `/api/privacy/shield/:txid/batch` | 404 with `degraded: true`: batch-pattern detection needs a sidecar | None |
| `/api/pools/turnstile` | 503 "rebuilding" response, as Cipherscan returns | None |
| `/api/price`, `/api/price/at` | Works through the configured price provider | None |
| `/api/crosschain/*`, `/api/name/:name` | Unavailable: needs a sidecar | None |
| `/api/name/:name/events` | Degraded: empty history | None |
| `/api/uncles/stats`, `/api/uncles/forks` | Degraded: observed reorgs without explicit external uncle counts | `ChainReorgHistory` |
| `/api/uncles`, `/api/uncle/:hash` | Works | `DisplacedBlockHistory`, `DisplacedBlockDetail` |
| `/api/crosslink/block-hash/:height` | Works. Answers 404 when the height has no canonical block | `ChainIndex.BlockIdBySelector` |
| `/api/crosslink/fork-monitor`, `/api/crosslink/fork-monitor/check` (POST) | Degraded: canonical hashes only, with no external comparison | `ChainIndex.BlockIdBySelector` |
| `/api/crosslink/divergence-history`, `/api/crosslink/bootstrap-info`, `/api/uncles/nodes`, `/api/network/peers`, `/api/network/nodes*`, `/api/network/node-history` | Degraded: needs crawler, fork-monitor, or Crosslink data | None |
| `/api/uncle/report` (POST), `/api/crosslink/fork-monitor/report` (POST), `/api/crosslink/fork-monitor/report/:node` (DELETE), `/api/crosslink`, other `/api/crosslink/*`, `/api/finalizers*`, `/api/finalizer/:pubkey*` | Unavailable: needs a registry, fork-monitor, or Crosslink consensus sidecar | None |
| `/api/migration/overview` | Works when the wallet query serves chain value pools; otherwise 502 `upstream_error` | `ValuePoolSummary`, `TransactionHistory` |
| `/api/migration/cohorts`, `/api/migration/denominations` | Works once transaction history covers the canonical tip with intrinsic value balances | `TransactionHistory` |
| `/api/lightwalletd/scan` | 404: not implemented. Compact-block scans belong to `zinder-lightwalletd` | None |
| `/api/network/chain-size-history` | Degraded: needs operational telemetry | None |

## Transaction fees

`/api/tx/:txid` and the rows of `/api/transactions/list` show one fee and name its source in `feeSource`:

- `paid-fee`: `fee` is the [paid fee](explorer-plane.md#fees), which `paid_fee_zat` also carries. A proven zero fee shows as `0`.
- `zip317-conventional`: the paid fee is unknown, so `fee` is the [conventional fee](explorer-plane.md#fees). `/api/tx/:txid` reads the conventional fee only while the Explorer advertises `explorer.transaction.detail_v1`.
- `unavailable`: neither fee is known, and `fee` is `null`.
- `coinbase`: `fee` is `null`.

For `zip317-conventional` and `unavailable`, `zinderUnavailable` says why `fee` is not the paid fee. `/api/tx/shielded` rows keep Cipherscan's own shape: `fee` is the paid fee with `feeSource` `paid`, or `null` for both, and `zip317ConventionalFee` carries the conventional fee.

Block lists, block detail, and recent blocks use the same `feeSource` labels
for `total_fees` or `fees`. Only complete totals qualify. When any paid fee is
unknown, the adapter can show a complete conventional total. When neither total
is available, the field is `null` and `feeSource` is `unavailable`. The network
fee response also returns `null` for a conventional total that covers only
a known subset.

If a block has neither total, mining metrics return `null` for `txFees` in
each rolling window that includes the block. Mining rewards return `null`
for `totalFeesZat` on that UTC day. Both responses retain the other metrics,
set `degraded` to `true`, explain the gap in `unavailable`, and count the
affected blocks in `coverage.unavailableFeeBlocks`.

## Post-quantum transparent coins

A version 7 transaction can create and spend post-quantum transparent coins. In each array, post-quantum rows follow the script rows and carry `post_quantum: true`.

- `/api/tx/:txid` returns `inputs`, `outputs`, `totalInput`, and `totalOutput`. Both totals include post-quantum values. `totalInput` is `null` if any listed input value is unknown.
- The canonical transaction rows from `/api/block/:heightOrHash` return `inputs` and `outputs` and omit both totals.
- `/api/mempool/tx/:txid` returns `outputs` and `totalOutput`, including post-quantum output values. It reports `vinCount` and omits `inputs` and `totalInput`.

A post-quantum output's index is its outpoint index, which follows the script outputs. Transaction detail and block rows call it `vout_index` and set `script_pubkey` to `null`. Mempool detail calls it `n` and omits `script_pubkey` from all output rows. The output's `address` is its [post-quantum lookup string](wallet-data-plane.md#transparent-address-data). A lookup string names only lock format 0, so an output of another format has a `null` address, and `zinderUnavailable` says so.

A post-quantum input's `vout_index` is its position after the script inputs. Its `script_pubkey` and `address` are `null` because Explorer leaves the spent lock unresolved.

The realtime `mempool_tx` event includes post-quantum output values in `totalOutput`.

`/api/address/:address` accepts a post-quantum lookup string, and `/api/rich-list` ranks post-quantum keys by their lookup string with P2PKH and P2SH addresses. A ranked key whose lock format has no lookup string keeps its row with a `null` address, and the page's `unavailable` says so. A block production point and an uncle's `miner_address` name a coinbase's miner by its first payout, which is a post-quantum lookup string when the coinbase pays no script.

Post-quantum coins count toward the transparent value pool, so `/api/supply/transparent-breakdown` lists a third address type, `PostQuantum`, after `P2PKH` and `P2SH`, and counts its balance in `indexedStandardTotal`. `/api/tx/:txid/linkability` builds a shielding transaction's `transparentAddresses` from the coins its inputs spend. It cannot name the coin a post-quantum input spends, so when a listed shielding transaction has post-quantum inputs, the response sets `degraded` and its `unavailable` says that those inputs are not listed.

A version 7 coinbase states its height and miner data in a coinbase bundle instead of a coinbase input. Its `vinCount` is `0`, but `coinbaseHex` and `coinbaseText` still carry its miner data, and shielded history classifies it like an earlier coinbase.

## Pending transactions

`/api/tx/:txid` serves a pending transaction like a mined one, with `status` `mempool`, `mempoolTime`, and no block fields. `/api/mempool/tx/:txid` answers HTTP 200 with `inMempool: false` for a transaction that is not pending.

Both routes return HTTP 501 for an [opaque mempool entry](wallet-data-plane.md#opaque-mempool-entries). The body has this shape.

```json
{
  "success": false,
  "source": "zinder-cipherscan",
  "code": "pending_transaction_opaque",
  "error": "Zinder keeps this pending transaction opaque",
  "txid": "<txid>",
  "inMempool": true,
  "status": "mempool",
  "mempoolTime": 1700000000,
  "size": 412,
  "zinderUnavailable": ["..."]
}
```

`/api/tx/:txid/raw` still serves the transaction's raw bytes.

## Realtime WebSocket

The root WebSocket is live only. A new connection receives frames from the moment it connects and gets no replay of earlier blocks or mempool events.

- `new_block` follows each committed range. After a reorg, the adapter sends `new_block` for the replacement range only and sends no frame that removes the displaced blocks.
- `privacy_stats` follows each committed range when the privacy statistics route can answer, and is skipped otherwise.
- `mempool_tx` and `mempool_removed` follow the wallet mempool event stream. A removal frame carries the reason, `mined` or `invalidated`. An [opaque mempool entry](wallet-data-plane.md#opaque-mempool-entries) sends no `mempool_tx` frame, but its removal still sends `mempool_removed`.

The adapter closes a connection with code 1013 when the client takes more than 5 seconds to accept a frame or falls behind the event buffer, and when the adapter loses its event source. It closes with code 1001 when the adapter shuts down. When the client closes first, the adapter echoes the client's close code and reason before it ends the connection.

## Consensus economics

The adapter computes consensus economics itself instead of reading them from the node: block subsidy, funding-stream and lockbox amounts, halving height, emission, target spacing, and difficulty. These appear on `/api/network/stats`, `/api/network/halving`, `/api/network/emission`, and `/api/circulating-supply`.

It takes them from the `zebra-chain` release Zinder is built with. Mainnet and Testnet use that release's built-in parameters. Regtest uses its default Regtest parameters, not the activation heights the node reports. The values can therefore differ from what the node pays when:

- the node runs Regtest or a test network with its own activation heights, funding streams, or lockbox disbursements; or
- the node release, such as a Zakura release, applies consensus or fee rules that this `zebra-chain` release does not.

Routes that cover a duration never assume a fixed block time. `/api/analytics/usage-clock` converts its period to a height window with the target spacing of the upgrade active at each height. It reads the activation heights from the table the writer admitted, through `ChainIndex.NetworkUpgradeActivations`, and takes only each upgrade's target spacing from the pinned `zebra-chain` cohort, as [ADR-0008 decision 1](../adrs/0008-consensus-parameters-from-the-node.md#decision) assigns. A period that crosses NU7 therefore counts 75-second blocks before the node's NU7 height and 25-second blocks after it, NU8 included, on every network, Regtest included. An active upgrade the cohort has no spacing for fails the request instead of guessing. The window holds at most 20,000 blocks, the Explorer's `BlockActivityDistribution` limit. When that cap cuts the period short, the response sets `periodCapped`, reports the covered block time in `coveredSeconds` and `dateRange`, and names the cap in `unavailable`. The 8,064-block limit on `/api/scan/orchard` is a cost bound on the scanned height range, not a duration: `startHeight` and `endHeight` are both inclusive, so the widest accepted range holds exactly 8,064 blocks.

### Chain supply from value pools

`/api/privacy-stats`, the realtime `privacy_stats` frame, `/api/pools/overview`, `/api/network/stats`, `/api/network/pool-history`, and `/api/network/emission` derive chain supply from the chain value pools the node reports. The adapter requires six pool IDs, `transparent`, `sprout`, `sapling`, `orchard`, `ironwood`, and `lockbox`, and also knows the supply semantics of `fdldf`, the ZIP 1018 FDLDF lockbox, which only some node releases report. It sums those pools and counts an unreported `fdldf` as zero. The current supply and each daily history point follow the same rules.

A pool with any other ID may hold value the node excludes from issued supply, such as the NU7 NSM reserve (ZIP 235 and ZIP 237), so the adapter never adds it to chain supply. When such a pool is zero, or is unmonitored and reports no value, the adapter ignores it. When it is non-zero and every known pool has a value, chain supply is unavailable: `chainSupply` and the values derived from it, such as `shieldedPercentage`, `shieldedSupplyPct`, `circulating`, and `circulatingPct`, are null, the response carries `degraded: true`, and `unavailable` says that a non-zero pool has unknown semantics. On `/api/network/pool-history` this applies to each daily point that holds such a pool. `/api/network/emission` withholds its supply history and daily emission arrays when any point in the requested period holds one. A missing required pool, or a required or monitored pool without a value, takes precedence and keeps each route's existing behavior, such as the missing-field error on `/api/network/stats` and `/api/network/emission`. `/api/supply` lists every reported pool as it is and sums none of them, and `/api/circulating-supply` computes supply from the subsidy schedule, so neither is affected.

## Rules for changing the adapter

1. Cipherscan route names and presentation stop at the adapter. Native contracts carry only chain facts, freshness, coverage, and absence.
2. A response that cannot prove its data exposes the capability, coverage, or unavailable state. It never invents rows, zeroes, finality, prices, labels, or risk conclusions. A sidecar placeholder is not invention: it is empty, zero, or null, and it carries `degraded: true` and an `unavailable` list.
3. A reusable durable fact belongs in a Zinder view, with reorg and restart semantics. A product-only join stays in the adapter or a sidecar.
4. Sidecar and unavailable rows are deliberate scope boundaries. A new Cipherscan route does not by itself justify new Zinder storage or a product-specific native API.
