# Explorer plane

This page explains what the optional `zinder-explorer` runtime serves through `ExplorerQuery`, how to turn it on, what it needs, and the rules every response follows. It is for operators deciding whether to run the Explorer and for developers building explorer pages, dashboards, or adapters on it. [ADR-0019](../adrs/0019-explorer-plane.md) records why the Explorer is shaped this way.

## What the Explorer is

A wallet asks what changed for its keys since a given height. A block explorer asks what is in a block, what happened to a transaction, which transparent addresses hold the most value, what is in the mempool, and how fresh the answer is. `zinder-explorer` answers those questions through the gRPC service `zinder.v1.explorer.ExplorerQuery`, defined in `crates/zinder-proto/proto/zinder/v1/explorer/explorer.proto`.

The Explorer is optional, and wallet serving never depends on it. `zinder-explorer` serves `ExplorerQuery` by composing three dependencies:

- **Canonical secondary (`RocksDbCanonicalSecondary`).** `zinder-explorer` reads canonical blocks, headers, transaction locations, note-commitment roots, and displaced blocks directly from the canonical store. The canonical-only displaced-block RPCs (`DisplacedBlockHistory`, `DisplacedBlockDetail`) require only an opened `READY` canonical secondary.
- **Materialized Explorer views (`zinder-materializer`).** The materializer, which `--preset explorer` starts, builds a separate RocksDB store of explorer-shaped indexes and aggregates from the canonical chain ([Materialized-view plane](materialized-view-plane.md)). `BlockDetail`, `BlockProductionSeries`, `BlockProductionInTimeRange`, `BlockTransactions`, `CommitmentRootSearch`, history filters, fee distributions, value-pool flows, and transparent rankings require materialized views and report availability qualified by their view catch-up and backfill coverage (canonical `READY` alone does not enable them).
- **`WalletQuery` composition and optional `zinder-compat-cipherscan`.** `zinder-explorer` reads `WalletQuery` (`explorer.wallet_query_endpoint`) for methods that compose wallet state (`BlockDetail`, `BlockSummariesInRange`, `Search`, `TransactionDetail`, `MempoolSummary`/`Snapshot`/`Activity`, `NetworkUpgradeStatus`, transparent address queries, `FeeSummary`, etc.), so their availability also requires a reachable ready `WalletQuery` endpoint. `--preset explorer` runs both `zinder-explorer` and `zinder-compat-cipherscan`.

The Explorer serves public chain facts only. It never receives viewing keys or spending keys, never scans shielded data, and answers a shielded address with a typed refusal.

## Turn it on

Run with the `explorer` preset (`--preset explorer` or `ZINDER_DEPLOYMENT__PROFILE=explorer`), or run `zinder run materializer` and `zinder run explorer` yourself beside the wallet roles. The materializer refuses a canonical store whose history does not start at height 1, because cumulative address views would under-report without the blocks below a checkpoint.

| Deployment | What to run |
| --- | --- |
| Docker Compose | Set `ZINDER_DEPLOYMENT__PROFILE=explorer` in your runtime `zinder.env` (referenced by `DEPLOY_ZINDER_ENV`) with `deploy/docker-compose.yml`. `zinder-index` runs `zinder-materializer` beside ingest and the projector, and `zinder-serve --readers-only` runs `zinder-explorer` (`:9068`) and `zinder-compat-cipherscan` (`:9070`) alongside wallet readers. |
| Single-volume container or Kubernetes | Run `ghcr.io/zcashfoundation/zinder` with `ZINDER_DEPLOYMENT__PROFILE=explorer` (for example in the `zinder-config` `ConfigMap` in [Kubernetes StatefulSet](../../deploy/kubernetes/statefulset.yaml), whose `args: ["serve"]` defers to `ZINDER_DEPLOYMENT__PROFILE`; or pass `zinder serve --preset explorer` on standalone CLI runs; see also [Single-volume deployment](../runbooks/deploying-single-volume.md)). |
| Standalone roles | Run `zinder run materializer` and `zinder run explorer` (or `zinder-materializer` and `zinder-explorer`) against `storage.path` (or `storage.data_dir`) via `ZINDER_*` environment variables or an optional `--config` TOML file; [Deploying on a VM](../runbooks/deploying-on-a-vm.md) lists what a non-container host needs. |

The Explorer reads these settings. [Configuration](../reference/configuration.md) lists them with their environment variables.

| Setting | Meaning |
| --- | --- |
| `storage.path` | The canonical store root. The materializer writes the views in its `materialized-views` subdirectory. |
| `storage.secondary_path` | The Explorer's private RocksDB secondary metadata. |
| `explorer.listen_addr` | The `ExplorerQuery` listener. Default `127.0.0.1:9068`. A public address needs `security.allow_public_bind = true`. |
| `explorer.wallet_query_endpoint` | The `zinder-query` gRPC endpoint. Without it, every method that composes wallet reads is unadvertised and fails with `DEPENDENCY_NOT_CONFIGURED`. |
| `explorer.bearer_token_path` | Optional. When set, every request must carry `authorization: Bearer <token>`. `explorer.bearer_token` sets the token inline instead. |
| `explorer.grpc_web`, `explorer.cors_origins` | Optional. gRPC-Web framing, on by default, and the browser origins granted CORS access, none by default. See [Browser access](../reference/configuration.md#browser-access). |
| `explorer.tls`, `explorer.response_compression`, `explorer.trust_proxy_client_address` | Optional. TLS on the listener, response compression, and the proxy client-address header. Each is off by default and described in [Configuration](../reference/configuration.md). |
| `[node]` | Optional. Used only to report the node's tip in freshness. The Explorer ignores `[node_fallbacks.N]`. |

## What it needs

Plan disk, build time, and memory for the Explorer. [Deploying Zinder](../runbooks/deploying.md) sizes the whole host.

- **Disk.** The views live in `<storage.path>/materialized-views`, on the canonical store's volume. The materializer pauses view work while that volume has less free space than `materializer.min_free_bytes` (10 GiB by default, `0` disables the check), logs `materialized_view_replay_volume_space_low`, and resumes once a tenth more is free. Canonical ingest and wallet serving keep running.
- **Build time.** A new or rebuilt view store replays the canonical chain from height 1, so view-backed answers cover only the heights replayed so far, as their freshness and coverage report. Check `ExplorerQuery.ServerInfo` for the capabilities available now. Canonical-only displaced-block RPCs (`DisplacedBlockHistory`, `DisplacedBlockDetail`) become available once `zinder-explorer` opens a `READY` canonical primary as a secondary. Methods backed by materialized views (`BlockDetail`, `BlockProductionSeries`, `BlockProductionInTimeRange`, `BlockTransactions`, `CommitmentRootSearch`, fee/flow/ranking aggregates) require a running `zinder-materializer` and track view catch-up and backfill coverage (`freshness.chain_view.indexed_tip` and method coverage envelopes); `WalletQuery`-composed methods also require `explorer.wallet_query_endpoint` (`zinder-query`) to be configured and ready.
- **Memory.** Budget extra RAM for `zinder-materializer`'s spent-output caches (up to about 375 MB each for replay and for a ranking build) and RocksDB caches, and for `zinder-explorer`'s RocksDB caches, alongside wallet serving; see [Deploying Zinder](../runbooks/deploying.md) for host memory sizing.

## How the Explorer reads data

`zinder-explorer` owns no primary store. It reads four sources:

- The canonical store at `storage.path`, opened read-only as a RocksDB secondary under `<storage.secondary_path>/canonical` and caught up continuously on `storage.secondary_catchup_interval` whenever the canonical primary is READY.
- The view store at `<storage.path>/materialized-views`, opened as a RocksDB secondary under `<storage.secondary_path>/materialized-views` and caught up on the same cadence.
- `WalletQuery` on `zinder-query`, for transaction status, tips, the mempool, and the network-upgrade table. Each wallet read is pinned to one chain epoch, the consistent chain snapshot the wallet reader serves ([Wallet data plane](wallet-data-plane.md)).
- Optionally, the node in `[node]`, polled in the background for the upstream tip. It never supplies a chain fact.

The Explorer opens its canonical secondary at startup and never waits for view work to serve: its refresh task attaches the view store once the materializer has recorded the store's manifest, and retries every five seconds while it cannot admit one. Views built after the Explorer started therefore attach without a restart. The canonical secondary is opened only at startup, so an Explorer started while the canonical primary is still constructing must be restarted after the primary reaches `READY` to advertise canonical-backed capabilities. A view store whose recorded views differ from the bundled set is refused with `materialized_view_store_refused`, and the Explorer keeps serving its canonical methods until rebuilt views appear. After a generation switch, the Explorer detaches the old secondary during catch-up and opens the selected generation on its next refresh. Requests spanning the switch retry. See [Add the Explorer](../runbooks/deploying-on-a-vm.md#add-the-explorer) for recovery from a terminal replay stop.

During a scoped repair, `ServerInfo` lists only readable view identities and withholds each capability that needs a pending view. A method that needs the view returns `UNAVAILABLE` with reason `SERVICE_NOT_READY` and cause `derived_store_rebuilding` until the reader observes the final repair page. The [refusal](../reference/readiness.md#explorer) identifies `store=view:<consumer>` and reports replay progress when available. For example, a block-summary repair withdraws `BlockDetail` and `BlockSummariesInRange` while `ChainReorgHistory` can still serve recorded incidents.

## Query families

Each method has a capability string. `ExplorerQuery.ServerInfo` lists only the capabilities the running Explorer can serve now, so a client checks it before calling. It lists each view capability only while the admission its method runs passes: every view capability while the views end on the chain `WalletQuery` reports; every view capability except the aggregates that cannot fence their reads, and the transaction history, while the views are ahead of its tip (see [Epoch pins](#epoch-pins)); and the transaction-history capabilities only while the history's recorded epoch also resolves through `WalletQuery`. It gives these admissions the two seconds it gives wallet capability discovery and withholds what it cannot establish in time, so a stalled `WalletQuery` delays it by at most that long. A `ServerInfo` whose view reads fail or span a view change answers without view capabilities or view status instead of failing. It reads the view status, and checks its age, after its last wait, so the status it reports is the one current when it answers. The reorg-incident log records observed reorgs and needs only current views. Its view health is `LIVE` only while the views are admitted, end at the reported tip, and the materializer's status is younger than 30 seconds; withdrawn views and an older status report `MATERIALIZED_VIEW_HEALTH_UNSPECIFIED`, and admitted views below the reported tip report `MATERIALIZED_VIEW_HEALTH_CATCHING_UP`. Every freshness envelope reports the same health. The 30 seconds bound what the Explorer can observe, not the views: a status written just before a long replay page, or before a writer exited without a marker, still reads as live until it ages out. [Capabilities](../reference/capabilities.md) lists every string and the condition that enables it.

In the table, "canonical" means the canonical secondary store, "views" means the view store, and "wallet" means `WalletQuery`. A range above its cap is rejected with `INVALID_ARGUMENT`. A page size above its cap is clamped.

| Methods | Returns | Source and limits |
| --- | --- | --- |
| `ServerInfo` | Capabilities, view store identities, and view health (live, catching up, paused, or unspecified) | Always served, even before views exist |
| `BlockSummariesInRange`, `BlockDetail` | Block summaries by height; one block by height or hash with its transaction ids | Views and wallet. At most 1,024 summaries per request |
| `BlockProductionSeries`, `BlockProductionInTimeRange` | Block summaries enriched with header `nBits` and canonical coinbase summary over a height range or bounded time window | Views and canonical. Up to 1,024 blocks per series or 1,000 candidates per time-range page |
| `BlockTransactions` | Canonical block summary, ordered block transactions with public facts, outputs, and resolved transparent inputs, plus final note-commitment roots | Views and canonical. Optional wallet fallback for network-upgrade activations |
| `BlockActivityDistribution` | Transactions and blocks by weekday and hour over a height range, with a missing-row count | Views and wallet. At most 20,000 blocks |
| `RecentTransactions`, `TransactionHistory` | Newest-first canonical transactions. `TransactionHistory` adds filters, a read fence, coverage, and intrinsic value balances when canonical is open | Views, wallet, and optional canonical. History pages up to 256 rows |
| `TransactionDetail` | Parsed public facts, mined or mempool location, transparent inputs and outputs, paid and conventional [fees](#fees), spent-by relations, and intrinsic value balances when canonical is open | Wallet, plus views for fees/spends and canonical for intrinsic balances. See [Transaction detail](#transaction-detail) |
| `Search` | Typed candidates for a height, block hash, transaction id, or address | Wallet. Input up to 4 KiB |
| `CommitmentRootSearch` | Canonical and displaced block matches for a 32-byte final note-commitment root plus coverage | Views and canonical. Up to 1,024 matches per request |
| `MempoolSummary`, `MempoolSnapshot`, `MempoolActivity` | Mempool totals; a summary and one page from a single snapshot; newest-first entries with component counts and [fees](#fees) | Wallet, computed per request. Snapshot reads up to 4,096 entries; activity pages up to 256 |
| `MempoolEventCounts` | Added, mined, and invalidated counts over a 60 to 3,600 second window | Views and wallet. Unadvertised; see [Methods that return no data](#methods-that-return-no-data) |
| `TransparentAddressActivity`, `TransparentAddressDeltas`, `TransparentAddressRanking` | Per-address transaction rows and summary; per-output and per-spend value events; addresses ordered by balance | Views and wallet. See [Transparent addresses](#transparent-addresses) |
| `FeeSummary` | [Conventional fees](#fees) over a block range, each priced at its block's height, excluding coinbase | Views and wallet. At most 256 blocks |
| `ConventionalFeeDistribution` | Exact conventional-fee frequencies by UTC day over a time range | Views and wallet, with coverage |
| `PaidFeeDistribution` | Per-UTC-day miner-collected fee frequencies | Unadvertised (`DEPENDENCY_NOT_CONFIGURED`). The materializer builds the `paid_fee_distribution` view, but the Explorer does not serve it; Cipherscan falls back to `ConventionalFeeDistribution` |
| `TransactionComponentSummary` | Transparent, Sapling, Orchard, Ironwood, and Sprout component totals by UTC day | Views and wallet, with coverage |
| `ValuePoolSummary` | The pool totals the node reports in `getblockchaininfo`, bound to one tip | Wallet. Unadvertised with `zinder-query`; see [Methods that return no data](#methods-that-return-no-data) |
| `ValuePoolFlowHistory`, `ValuePoolFlowEventsInRange`, `ValuePoolFlowSummary`, `ValuePoolFlowAmountThresholdSummary`, `ValuePoolFlowRoundedAmountSummary` | Per-transaction value moving into or out of the shielded pools, and aggregates by time, amount threshold, or rounded amount | Views and wallet. Summaries fail above 500,000 scanned events |
| `ValuePoolBalanceHistory` | Pool balances at UTC-day boundaries | Views and wallet. Unadvertised; see [Methods that return no data](#methods-that-return-no-data) |
| `NetworkUpgradeStatus` | The network-upgrade table ingest admitted, with the current tip and active upgrade | Wallet |
| `ChainReorgHistory` | Observed reorgs from the reorg-incident view | Views. Up to 1,024 events per request |
| `DisplacedBlockHistory`, `DisplacedBlockDetail` | Archived non-canonical blocks displaced by reorgs and their current canonical counterparts | Canonical. History pages up to 4,096 blocks |
| `MigrationOverview`, `MigrationCohorts`, `MigrationDenominations` | Orchard-to-Ironwood migration totals, cohorts by shared anchor, and amount bins | Views and wallet. Cohort and denomination ranges up to 4,096 blocks |
| `OverviewSnapshot` | One dashboard bundle: tip time, mempool, fee summary, recent blocks, and recent transactions, anchored on one tip. Value pools are absent with `zinder-query` | Views and wallet |

## Event coverage

Check `freshness.unavailable` for `UNAVAILABLE_NOT_INDEXED` before treating event history as complete. A rebuild can recover only retained events. The entries describe missing history even when some rows are present.

- On `ChainReorgHistory`, the `events` entry names the first continuously covered chain event sequence, or reports that no coverage exists yet. The warning also appears on empty pages.
- On a populated `MempoolEventCounts` window that starts before coverage, the entries for `added_count`, `mined_count`, and `invalidated_count` give the first covered source timestamp in Unix milliseconds. `OverviewSnapshot` reports the same gap under `mempool_events`. Without indexed events, the [existing absence behavior](#methods-that-return-no-data) applies.

## Transaction detail

`TransactionDetail` reads the transaction's location and raw bytes from `WalletQuery.Transaction` and parses them with the parser ingest uses.

The Explorer gRPC server and the Cipherscan client use
`zinder_proto::MAX_EXPLORER_TRANSACTION_DETAIL_RESPONSE_BYTES` as their response
limit. Its 64,000,000 bytes are 32 times the serialized block limit, allowing
one response to carry the raw transaction, its outputs, and their spend records.

- **Inputs.** Mined inputs carry the spent outpoint and, when the fee view resolved it, the previous output's value, but never its script.
- **Post-quantum coins.** A version 7 transaction's post-quantum inputs and outputs have no script, so `post_quantum_inputs` and `post_quantum_outputs` list them apart from the script lists. They map onto the draft lightwalletd protocol's `pqVin` and `pqVout`. A post-quantum output carries its lock (format, scheme, and commitment), and its `output_index` continues after the script outputs, so it is also the outpoint index. A post-quantum input carries its spent outpoint and, when the fee view resolved it, the spent value. Its `input_index` counts within the post-quantum inputs, and so does the `input_index` in a post-quantum output's `spent_by`. Block transactions list both parts with resolved values and no `spent_by`, and coinbase summaries list the post-quantum outputs. Displaced-block summaries and their canonical counterparts list post-quantum coinbase outputs in `post_quantum_coinbase_outputs`, with value and lock.
- **Outputs.** Outputs carry their value and script. A mined output carries `spent_by` when a canonical transaction spent it at the response's epoch. When the spend view does not cover exactly that epoch, or no view store is attached, every `spent_by` is omitted and `freshness.unavailable` lists `transparent_outputs.spent_by` with `UNAVAILABLE_STALE`. Unknown spent state is never reported as unspent.
- **Fees.** `paid_fee_zat` is the [paid fee](#fees). A mined transaction carries it once the fee view resolved every transparent input, whatever its privacy shape. A version 7 transaction carries the fee it states from its own bytes, also when no view store is attached, the fee view has not reached it, or the response withholds what it read from the views. `zip317_conventional_fee_zat` is the [conventional fee](#fees) at the block height.
- **Mempool transactions** carry their inputs and outputs but no resolved parents or spent state. The Explorer resolves no previous output for them, so they carry a paid fee only when it needs no previous-output value, and a conventional fee priced at the next block height. The fee view never supplies a pending transaction's fee. An [opaque mempool entry](wallet-data-plane.md#opaque-mempool-entries) has no published transaction facts, so its detail request fails with `FAILED_PRECONDITION` and `EXPLORER_PRECONDITION_UNSATISFIED`.

## Fees

The Explorer reports two different fees. A field holds one or the other, never both.

- **Paid fee.** The fee a transaction paid: its transparent input values, plus its Sprout, Sapling, Orchard, and Ironwood value balances, minus its transparent output values. A transaction without transparent inputs needs no previous-output value, so its paid fee is known from its own bytes. Otherwise it is known once every transparent input's previous output is resolved, for every privacy shape. A version 7 transaction states its fee, so its paid fee is that stated value, known from its own bytes whatever its inputs. A surface that does not resolve previous outputs reports the paid fee only when it needs none. A coinbase has none, and a transaction whose version or sections Zinder does not model, or whose facts list a null previous output, has an unknown paid fee. Fields named `paid_fee_zat` and `paid_fees_collected_zat` hold it, and `CompactTx.fee` holds it in [compact blocks](../reference/lightwalletd-compatibility.md#compacttxfee).
- **Conventional fee.** The [ZIP 317](https://zips.z.cash/zip-0317) fee a wallet should attach to a transaction of that shape: the marginal fee times the larger of 2 and the transaction's logical actions. It is not what the transaction paid. Fields named `zip317_conventional_fee_zat`, the `FeeSummary` and `ConventionalFeeDistribution` results, and, despite its name, `BlockSummary.fees_collected_zat` hold it.

A transaction's logical actions are the sum of these parts:

- the transparent part, described below;
- two for each Sprout JoinSplit;
- the larger of the Sapling spend and output counts;
- one for each Orchard and Ironwood action.

The transparent part follows [ZIP 317](https://zips.z.cash/zip-0317). Zinder divides the total serialized size of the transparent inputs by 150 bytes and the total serialized size of the transparent outputs by 34 bytes, rounds each quotient up, and takes the larger. An input's serialized size covers its outpoint, its length-prefixed script, and its sequence number. An output's serialized size covers its value and its length-prefixed script. A post-quantum input in a version 7 transaction also counts its 2-byte `sighashInfo`. It takes 42 bytes plus its length-prefixed script. A post-quantum output takes 42 bytes.

For example, one 148-byte P2PKH input and two 34-byte P2PKH outputs are 2 logical actions. Seventeen 32-byte P2SH outputs take 544 bytes, which is 16 logical actions. The component counts on the wire carry no serialized sizes. Answers that carry component counts report the count in a `logical_actions` field beside them. You can reproduce the count from the transaction's bytes.

The marginal fee depends on the network and the height. [ZIP 2009](https://zips.z.cash/zip-2009), as ZIP 317 Revision 2, lowers it from 5,000 to 1,000 zatoshis per logical action at `FEE_REDUCTION_HEIGHT`:

| Network | `FEE_REDUCTION_HEIGHT` |
| --- | --- |
| Mainnet | 3,590,000 |
| Testnet | 4,465,026, the NU7 activation height |
| Regtest | Genesis |

ZIP 2009 names no Regtest height. Zinder applies 1,000 from genesis there, because both certified node runtimes report it at every Regtest height ([`GetStandardFee`](../reference/lightwalletd-compatibility.md#getstandardfee)). A mined transaction is priced at its block height. A mempool transaction is priced at the next block height, the height a node prices.

`zinder_core::transaction_fee_zat` and `zinder_core::zip317_conventional_fee_zat` are the only derivations of the two fees, so every method and view reports the same value for the same transaction. An unknown fee is absent, never zero. The conventional fee is unknown for a transaction whose version or sections Zinder does not model. Facts whose outputs exceed their inputs cannot come from valid chain data. Every field and view reports them as an unknown fee, and the paid-fee distribution view counts the transaction as unavailable.

## Block view shape

Block listing and block detail share one view: a `BlockSummaryRecord` per canonical block, keyed by big-endian height. Each record holds a `BlockSummary` and the block's transaction ids in block order, coinbase first.

`BlockSummary` carries the height, block hash and previous hash (in RPC byte order), header time, transaction count, size, conventional and paid [fee](#fees) totals, coinbase reward, and shielded output and action counts. The coinbase reward is the value of every transparent output of the coinbase, post-quantum outputs included. A paid-fee total spends no previous-output budget on a transaction whose fee is known from its own bytes, so a block whose fees are all known that way keeps its total when the request's budget runs out. `confirmations` and `is_canonical` are computed per request against the epoch the read resolved ([Epoch pins](#epoch-pins)).

`BlockSummariesInRange` returns summaries in ascending height without transaction ids, so long ranges stay cheap. `BlockDetail` resolves a height, or a hash through `WalletQuery.BlockIdBySelector` at the resolved epoch, and adds the transaction ids. A reorg deletes replaced records in the same write that adds their replacements, so the view never serves a summary for a height that left the canonical chain.

## Search and privacy refusals

`Search` classifies the raw input locally, then confirms candidates through `WalletQuery`:

- A number becomes a block candidate if a block exists at that height.
- 64 hex characters are checked as a block hash and a transaction id. Two matches each get confidence 0.5.
- Transparent, ZIP-320 TEX, and ZIP-316 unified addresses decode locally. Transparent receivers become address candidates.
- A post-quantum lookup string goes through the parser the address reads use. It becomes a transparent address candidate keyed by its lock hash, with its canonical lookup string and its key in `post_quantum`. When an Orchard or unrecognized receiver sits beside the post-quantum receiver, a unified address candidate follows that lists the post-quantum receiver as routable, refuses the Orchard one, and reports an unrecognized one as unknown.
- Sapling and Sprout addresses, shielded receivers inside a unified address, and viewing keys return the typed `NotPubliclyIndexable` arm with a reason. A viewing key is never echoed back.
- Unparseable input returns an unclassified candidate with a hint.

Shielded input is refused without any lookup. A refusal is a typed answer, never an empty result or an error.

## Transparent addresses

The address readers key every address by its `TransparentLockHash`. A request names the address by lock hash or by text: a P2PKH or P2SH address, or a post-quantum lookup string, the ZIP 316 Revision 2 unified address (`tu1`, `tutest1`, or `turegtest1`) that carries a post-quantum receiver. [Public interfaces](public-interfaces.md) defines both.

`TransparentAddressActivity` returns one newest-first row per transaction that touched an address, paged by cursor or by an `offset` of at most 100,000 rows. Rows carry the address's net value, not other inputs, outputs, or scripts. The response adds a summary from the address ranking: balance, lifetime received and sent, transaction count, first and last activity, and coverage. The summary names the address's lock as `script_pub_key` for a script address or `post_quantum` for a post-quantum key. A valid address with no history returns a zero summary.

The answer is pinned to the epoch of `WalletQuery.VisibleTipBlock`. The views usually run a few blocks ahead of the wallet reader, so the Explorer rewinds the summary through per-block undo records and drops rows above the visible tip. The read fails with `FAILED_PRECONDITION` and `EXPLORER_PRECONDITION_UNSATISFIED` when the views and the epoch disagree about a block, or when the rewind would exceed 1,000 blocks. A retry at a newer epoch can succeed. Ranking coverage, such as `balance_complete_through_height`, says whether the summary is complete for the epoch.

`TransparentAddressDeltas` returns one row per received output and per resolved spend, oldest first, with a signed `value_zat` and a `RECEIVED` or `SPENT` kind. An address's net activity over a range equals the sum of its deltas. A spend whose previous output did not resolve produces no delta rather than a wrong value.

`TransparentAddressRanking` returns positive-balance addresses ordered by balance, then by lock hash, in pages of up to 500. Each entry carries its lock: the raw `script_pub_key` of a standard P2PKH or P2SH script, or the `post_quantum` lock of a post-quantum key. It includes totals, top-10 and top-100 sums, P2PKH, P2SH, and post-quantum aggregates, and coverage. Check for `explorer.transparent_address.ranking_v2` before calling the method. The materializer builds and activates the ranking without an operator step.

## Freshness envelope

Every `ExplorerQuery` response carries `ExplorerFreshness` at field tag 1:

| Field | Meaning |
| --- | --- |
| `chain_view.chain_epoch` | The wallet chain snapshot the response was built from. Absent on `ServerInfo`. |
| `chain_view.indexed_tip` | How far the views have replayed. Absent means unknown, never "at tip". |
| `chain_view.upstream_tip` | The node's tip from the background probe. Absent without `[node]` or before the first probe. |
| `chain_view.materialized_views` | View health: live, catching up, or paused, with lag in blocks. |
| `snapshot_age_millis` | Age of the mempool snapshot. Zero when the response does not read the mempool. |
| `capability_version` | The exact capability string that produced the response. |
| `unavailable` | Field paths deliberately left absent, each with a structured `reason` and a `human_reason` sentence a UI can show as is. |

View lag is the visible tip height minus the indexed tip height. Lag is reported per response. It is not a readiness cause.

## Epoch pins

A request that declares `at_epoch_id` is answered at that chain epoch or rejected. A pinned read never falls back to an unpinned one. Methods differ in the store that resolves the pin, and so in the reason a rejected pin carries:

| Methods | Pin resolved by | Rejected pin |
| --- | --- | --- |
| `BlockDetail`, `BlockSummariesInRange`, `TransactionDetail`, `TransparentAddressActivity`, `TransparentAddressDeltas`, `MigrationCohorts`, `MigrationDenominations` | The wallet reader, through `WalletQuery` | `FAILED_PRECONDITION` and `CHAIN_EPOCH_PIN_UNAVAILABLE` |
| `BlockTransactions`, `BlockProductionSeries`, `BlockProductionInTimeRange` | The Explorer's canonical secondary | `FAILED_PRECONDITION` and `EXPLORER_PRECONDITION_UNSATISFIED` |

For the wallet-resolved methods, a pin succeeds for the current epoch or an earlier epoch the wallet reader still retains ([Wallet data plane](wallet-data-plane.md#how-reads-stay-consistent)). The Explorer resolves the epoch through `WalletQuery.VisibleTipBlock` and uses it for every wallet-derived part of the response, including `freshness.chain_view.chain_epoch`. Without `at_epoch_id`, the read uses the wallet reader's current epoch. `CHAIN_EPOCH_PIN_UNAVAILABLE` means this reader does not know the epoch or no longer retains it. Do not retry the same pin: read the current epoch again and restart the operation at it.

For the canonical-secondary methods, a pin succeeds for the secondary's current epoch, or for an earlier epoch it still retains whose tip no reorg has replaced. `EXPLORER_PRECONDITION_UNSATISFIED` covers a pin the secondary has not caught up to, a pin it no longer retains, and a pin a reorg superseded. A short retry can succeed only in the first case. Otherwise read again without a pin or at a newer epoch.

The view store keeps one row per height, not per epoch, so the view rows a pinned read returns are the current ones. `BlockDetail`, `BlockSummariesInRange`, and `OverviewSnapshot.recent_blocks` count a row as part of the epoch only when its block is the epoch's block at that height. Such a row has `is_canonical` set and confirmations counted from the epoch's tip. Any other row, including one above the epoch's tip, has `is_canonical` unset and zero confirmations. `OverviewSnapshot.tip_block_time_unix_seconds` comes from the header of the epoch's tip, read through `WalletQuery`, not from a view row, so views that trail the tip or hold a replaced block at its height never supply the tip time. `BlockDetail` by hash fails with `EXPLORER_PRECONDITION_UNSATISFIED` when the view holds another block at the height the epoch gives that hash, as when the views have not yet replayed the epoch's branch or a later reorg replaced the block; read again at the current epoch. [`TransparentAddressActivity`](#transparent-addresses) rewinds its rows to the epoch.

During block-summary repair, Explorer checks surviving views against the shared replay head. If that head is above the requested height, Explorer checks the coinbase row in `recent_transactions` at that height against the pinned wallet epoch. The response includes rows only through the verified height. A missing proof or a different block hash returns `UNAVAILABLE`.

The flags on individual `OverviewSnapshot.recent_blocks` rows do not replace the check on the whole response. `fenced_view_freshness` still rejects the snapshot with `UNAVAILABLE` if it cannot establish that the views belong to the reported chain.

Methods that require view admission check the views through `WalletQuery` for the reported epoch. A method that reads through a height, the lower of its range end and the reported tip, is admitted when the views' block at that height is the reported chain's, however far the views extend above it; it reads nothing above that height and, when the views extend past it, reports the views' block there as their indexed tip. `RecentTransactions`, `OverviewSnapshot`, and `FeeSummary` read through the reported tip, and `TransparentAddressDeltas`, `BlockActivityDistribution`, `MigrationCohorts`, `MigrationDenominations`, and `MigrationOverview` with an `end_height` read through their range end; blocks above the height count as missing. A method that reads an aggregate it cannot fence is admitted only while the views end on the reported chain. While `WalletQuery`'s publication trails the views, as when all its generation slots are pinned, those methods fail with `UNAVAILABLE` and can be retried, and the fenced methods keep serving. Every response reports the epoch `WalletQuery` published. When membership cannot be established, the method fails with `UNAVAILABLE` instead of returning rows, so a reorg the views have not replayed never surfaces as current data, whether or not a replay-stop marker was written. Admission covers `RecentTransactions`, `OverviewSnapshot`, `FeeSummary`, `ConventionalFeeDistribution`, `BlockActivityDistribution`, `TransactionComponentSummary`, `TransparentAddressDeltas`, `TransparentAddressRanking`, the migration methods, every value-pool flow method including `ValuePoolFlowEventsInRange`, and `ValuePoolBalanceHistory`. `TransactionHistory` requires its views on the current chain and its recorded epoch to resolve. Exempt are the methods that join on canonical block identity (`BlockTransactions`, block production, and `CommitmentRootSearch`) and `BlockDetail` and `BlockSummariesInRange`, which mark other rows `is_canonical` unset as described above. Every response whose view rows are its payload is also refused when a secondary catch-up during it brings in any view write, which a persisted view-data revision records, so its rows, coverage, and freshness come from one view state. A method whose payload is canonical and whose view contribution is optional, such as `TransactionDetail`, `Search`, the mempool methods, `ValuePoolSummary`, `NetworkUpgradeStatus`, and the displaced-block methods, instead answers with the canonical payload it read, once, without its view-derived parts, as it does when one of its view reads fails. Each view read waits up to 100 milliseconds for a catch-up in progress, so a view method whose reads straddle the start of a catch-up can fail with `UNAVAILABLE` even when the catch-up completes. A catch-up that runs longer counts as stalled: the views are withdrawn, view methods refuse with `UNAVAILABLE` without waiting behind it, canonical methods keep serving, `/readyz` lists the views under `degraded` until it returns, and the Explorer still exits promptly on `SIGTERM`. A canonical catch-up has no such bound: canonical reads wait for one in progress.

The mempool methods (`MempoolSummary`, `MempoolSnapshot`, and `MempoolActivity`) take no pin. They always read the current mempool observation, and their freshness names the epoch that observation was taken at. They and the `OverviewSnapshot` mempool totals omit [opaque mempool entries](wallet-data-plane.md#opaque-mempool-entries), which publish no decoded facts.

<a id="while-the-writer-holds-at-an-upgrade"></a>

## While the writer holds at an upgrade

When the canonical writer holds below the first block of a network upgrade this release cannot decode ([Chain ingestion](chain-ingestion.md#blocks-this-release-cannot-decode)), the Explorer reports `upgrade_not_decodable` and keeps serving the chain below that block ([Readiness](../reference/readiness.md#explorer)). The chain view it serves then ends below the chain's tip, so a method whose answer depends on the chain tip fails with the `WalletQuery` refusal: `UNAVAILABLE`, `SERVICE_NOT_READY`, the `undecodable_height` and `consensus_branch_id` metadata, and `grpc-retry-pushback-ms: -1`.

| Refused while held | Why |
| --- | --- |
| `OverviewSnapshot`, `NetworkUpgradeStatus`, `BlockActivityDistribution`, and `MempoolEventCounts` | They answer with the visible tip. |
| `MempoolSummary`, `MempoolSnapshot`, and `MempoolActivity` | The mempool builds on the node's tip above the held block. |
| `ValuePoolSummary` | It reports the value pools at the tip. |
| `TransactionDetail` without `at_epoch_id`, and `Search`, for a transaction the served chain does not hold | The transaction may be pending or mined above the held block. A pinned `TransactionDetail` answers at its epoch, and `Search` still returns a block that a hash or height names. |

Every other method keeps serving. Without `at_epoch_id`, a wallet-resolved method answers at the epoch `WalletQuery.SettledTipBlock` reports, which is the held chain view, instead of resolving it through `VisibleTipBlock`. A pinned request answers at its epoch, and the canonical-secondary methods read the Explorer's own copy of the held store.

If the writer's node then abandons the block the writer holds at, nothing confirms the served tip, and `WalletQuery` refuses every call with `canonical_tip_unconfirmed`. The Explorer then refuses every call with the same cause, including the canonical-secondary methods, until `WalletQuery` answers again. At startup, a RocksDB Explorer with a canonical copy and a configured `WalletQuery` waits for the [bounded first tip probe](../reference/readiness.md#explorer) before admitting local reads.

## Coverage and absence

Methods over long history, such as `TransactionHistory`, the distributions and summaries, the value-pool flow methods, and `TransparentAddressRanking`, return a coverage envelope beside the data. A result is complete only when its coverage says so, so a client checks coverage before presenting a result as the whole history.

Missing data is reported as absent, through an `unavailable` entry or incomplete coverage.

## Cursors

Cursors are opaque bytes. Their lifetime depends on the method:

- Most cursors, such as those of `RecentTransactions` and the transparent-address methods, encode the last row returned and resume after it. They do not detect a reorg between pages.
- `TransactionHistory` binds its cursor to the filter and the view's read fence: epoch, revision, and view tip. `BlockProductionInTimeRange` binds its cursor to the time bounds and the same fence. Any view change, including a new block, makes the next page fail with `FAILED_PRECONDITION` and `EXPLORER_PRECONDITION_UNSATISFIED`. Restart from a new anchor, and include the fence in any cache key.
- Mempool pages can interleave with new arrivals. Use `MempoolSnapshot` when totals and rows must come from one snapshot.

The proto defines a `CursorExpiredError` message, but no method returns it.

## Unadvertised methods

`zinder-explorer` does not advertise `PaidFeeDistribution`, `MempoolEventCounts`, or `ValuePoolBalanceHistory`. The Explorer does not serve the `paid_fee_distribution` view the materializer builds, no materialized view supplies daily value-pool balance history, and no runtime indexes mempool event counts. [Methods that return no data](#methods-that-return-no-data) lists what a direct call returns.

`BlockDetail`, `BlockSummariesInRange`, `BlockProductionSeries`, `BlockProductionInTimeRange`, `BlockTransactions`, `CommitmentRootSearch`, `DisplacedBlockHistory`, and `DisplacedBlockDetail` fail with `FAILED_PRECONDITION` and `DEPENDENCY_NOT_CONFIGURED` when a canonical secondary store, view store, or `WalletQuery` endpoint they need is absent. That includes a canonical store that was not yet `READY` at Explorer startup: start or restart `zinder-explorer` once `storage.path` has a `READY` canonical primary. The [Query families](#query-families) table lists what each method needs.

When a method that also reads views runs without a view store, it fails with the same reason first. With a store that lacks the exact view manifest, it fails with `UNIMPLEMENTED` and `EXPLORER_METHOD_DISABLED`. [Error vocabulary](../reference/error-vocabulary.md) lists every reason.

## Failure isolation and operations

An Explorer or materializer crash stops neither `zinder-ingest` nor `zinder-query` when they run as separate processes, as the native systemd units run them, and standalone Explorer readiness never feeds wallet readiness. Under `zinder index --preset explorer` or `zinder serve --preset explorer`, the supervisor drops an exited materializer without stopping the other roles, and never waits for it before starting any role; [Who writes the views](materialized-view-plane.md#who-writes-the-views-and-when) describes the memory and exit limits of that shared process group. The Explorer starts on its canonical methods and attaches the view store once the materializer has recorded its manifest, retrying every five seconds, so it never needs a restart to pick up views built after it started. A store it cannot admit, such as one in a different format or with a partial view set, logs `materialized_view_store_refused`, and the Explorer keeps serving its canonical methods and retrying until rebuilt views appear. A view fault never makes the Explorer unready, so it never takes the supervisor's aggregated `/readyz`, and the wallet listeners behind it, out of rotation. Under `zinder serve --preset explorer`, Explorer and Cipherscan still share the supervisor's aggregated `/readyz` gate for faults in what their canonical methods read, and its fail-fast drain boundary on unexpected exit; for an isolated readiness and process failure boundary over a shared store, keep writers in `zinder index --preset explorer`, run wallet readers in `zinder serve --readers-only --preset wallet` with distinct secondary paths and listener addresses, and run `zinder-explorer` and `zinder-compat-cipherscan` outside the writer supervisor so Explorer exits neither drain writers nor gate wallet readiness. A damaged view store never changes canonical or wallet state; rebuild it on a fresh path.

The Explorer serves `/healthz`, `/readyz`, and `/metrics` on its ops listener, `127.0.0.1:9069` by default. `/readyz` fails while the latest canonical secondary catch-up failed, with `schema_mismatch` or `storage_unavailable`, and recovers on the next successful catch-up. A failed view catch-up withdraws the view-backed methods and appears under `degraded` as `materialized_view_catchup` while `/readyz` stays ready. [Add the Explorer](../runbooks/deploying-on-a-vm.md#add-the-explorer) lists the checks that confirm the views are serving. [Readiness](../reference/readiness.md) and [Metrics](../reference/metrics.md) describe the endpoints and the `zinder_explorer_*` metrics.

<a id="methods-that-return-no-data-in-this-release"></a>

## Methods that return no data

| Method or field | Behavior |
| --- | --- |
| `PaidFeeDistribution` | Never advertised; fails with `FAILED_PRECONDITION` and `DEPENDENCY_NOT_CONFIGURED`. |
| `MempoolEventCounts` | No runtime indexes mempool event counts. A direct call for a window with no indexed counts fails with `NOT_FOUND` and `ARTIFACT_UNAVAILABLE`. |
| `OverviewSnapshot.mempool_events` | Absent for a window with no indexed counts. `freshness.unavailable` lists `mempool_events` with `UNAVAILABLE_NOT_INDEXED`. |
| `ValuePoolBalanceHistory` | No runtime writes balance history. A direct call returns no points and reports incomplete coverage. |
| `ValuePoolSummary` | `zinder-query` does not serve `ChainValuePoolsAtTip`. A direct call fails with `FAILED_PRECONDITION` and `ENDPOINT_CAPABILITY_UNAVAILABLE`. |
| `OverviewSnapshot.value_pools` | Always empty with `zinder-query`. `freshness.unavailable` lists `value_pools` with `UNAVAILABLE_UPSTREAM_NOT_SUPPORTED`. |
| Previous-output scripts on mined `TransactionDetail` inputs | Never returned. |
