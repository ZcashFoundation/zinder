# Materialized-view plane

This page explains how Zinder builds the Explorer's indexes and aggregates: who writes them, the contract each one follows, which ship, how they replay, and how their schemas change. It is for developers changing a view and operators running one. [ADR-0020](../adrs/0020-materialized-views.md) records why the plane works this way. [Explorer plane](explorer-plane.md) describes the queries that read it.

## What a materialized view is

A materialized view is a query-shaped index or aggregate that Zinder can rebuild at any time from the canonical chain. Block summaries, address activity, fee distributions, and reorg incidents are views. Each view is written by one consumer, a piece of code that receives committed blocks and writes rows for them.

A fact belongs in canonical storage instead when it is immutable, needed by more than one consumer, needed for wallet correctness, or needed to rebuild a view without the node. Rankings, rolling windows, presentation, and product-specific formulas belong in views.

```text
Immutable, reusable source fact?
├── yes -> canonical storage
└── no
    └── deterministic, query-specific? -> materialized-view consumer
```

A consumer never imports `zinder-source` or calls a node. If a view needs a fact that canonical storage lacks, the canonical artifact is extended first.

Views are optional and rebuildable. A view failure never changes canonical or wallet state. The wallet projection is a different system, owned by `zinder-projector` and `zinder-wallet-rocksdb`, and does not depend on `zinder-materialized-views`.

## Who writes the views and when

`zinder-materializer` (`zinder run materializer`) is the only writer of the views. It runs as its own process, and the `explorer` preset starts it beside `zinder-ingest` and `zinder-projector`. `zinder-ingest` never opens the view store and never waits on it, so view work cannot block a canonical commit, and the projector and wallet readers never wait for the materializer. How far a materializer fault reaches depends on the deployment layout:

- **Separate services**, such as the native systemd units or one container per role: the materializer has its own crash, restart, and cgroup. Its crash leaves canonical ingest and wallet serving running, and a canonical writer restart does not restart it; view work pauses until `IngestControl.WriterStatus` answers again. Its out-of-memory kill stays its own only when its service has a memory limit, which the shipped native units do not set; with `MemoryHigh` set, its memory governor also takes that value as its budget and pauses replay before the limit.
- **A unified supervisor** (`zinder index` or `zinder serve`, as the Compose and single-volume presets run them): the roles share one process group and one container memory limit. The supervisor drops an exited materializer without stopping the other roles and does not restart it, and its `/readyz` never requires the materializer. The materializer raises its own `oom_score_adj` to 1000, so the kernel's out-of-memory killer picks it before any other role in the container (where the host forbids that write it logs `materializer_oom_score_unchanged` and keeps the default), and its memory governor pauses replay and releases its spend caches as the container's non-reclaimable memory approaches the limit. Neither caps the materializer's memory. Any other role's exit, ingest's included, still drains the whole group with the materializer: the shared exit boundary is a limit of the single-process-group presets.

The materializer works in this order:

1. It waits until the canonical store is published, then opens its own canonical secondary and the view store as a primary. It refuses a canonical store whose history does not start at height 1.
2. It checks the manifest, repairs missing or incompatible bundled views (see [Schema versions](#schema-versions)), and reports ready on admission of the container. A replacement container must first replay through the canonical tip.
3. It asks the canonical writer for its phase through `IngestControl.WriterStatus` every second. View work runs only while the writer reports `FOLLOWING_TIP`, memory permits, and the volume holds `materializer.min_free_bytes`, and pauses while the writer constructs, catches up, or cannot be reached. Cursor seeding, block replay, the reorg-incident replay, the backfills, and the ranking build all obey this gate. Replay checks it between event pages, after it reads a batch's blocks, and again under the view write lock before every write; the ranking build checks it under the same lock before each step's write, and cursor seeding runs once at startup, after the gate first admits view work. Undo-index pruning is exempt, because it only deletes undo below the reorg window.
4. It replays committed blocks into every view and then follows new blocks.
5. Once the newest block the views applied is the canonical tip, by height and hash, it runs the historical backfills for the conventional-fee distribution and the transaction-component summary.

The view store is a separate RocksDB instance at `<storage.path>/materialized-views`, on the canonical volume. The materializer pauses while that volume has less free space than `materializer.min_free_bytes`, as [What it needs](explorer-plane.md#what-it-needs) describes, and also slows or pauses under memory pressure.

`zinder-explorer` reads the store as a RocksDB secondary. A secondary validates the store after every catch-up and never writes. The Explorer serves canonical methods during view construction. It attaches a fresh store after manifest publication and a replacement after cutover. Its view catch-up runs apart from its canonical one, and a failed view catch-up withdraws the views until the next one succeeds without making the Explorer unready.

## Consumer contract

Most views implement `BlockKeyedConsumer`. It applies and reverts one `BlockCommitContext`, which carries the block's network, identity, time, parsed transaction facts, and resolved spends. The host builds each context once and shares it across consumers. `MaterializedViewConsumer` is the event-level interface for views that need only the chain event, and `MaterializedViewMempoolConsumer` is the interface for views fed by mempool events.

Each consumer declares a `MaterializedViewConsumerSchema`:

- a stable `MaterializedViewConsumerName`, persisted in the store, so renaming one is a storage change;
- a schema version;
- the column families it owns, which no other consumer may share; and
- the single row version its reader accepts.

These rules keep every view rebuildable and reorg-safe:

- One write batch holds a consumer's rows, its view state, and its cursor advance or transition record. A crash cannot publish a cursor past the rows it describes; process-abort tests reopen a store at every batch boundary. The store does not sync each batch to disk, so a host power loss can lose the newest batches; replay derives them again from their recorded progress, but power-loss durability is not tested.
- Persisted keys use codecs from `zinder-core::wire` for heights, positions, timestamps, lock hashes, and outpoints.
- Reverting a block deletes exactly the rows it wrote. Height-prefixed layouts use range deletes. Other layouts keep a per-height undo index, retained for one reorg window. A revert that finds any consumer's undo entry missing fails the whole write, so no consumer's rows, state, or cursor moves.
- A reorg leaves the same bytes as a fresh apply of the replacement chain, however blocks were batched. A conformance test checks this for every registered chain-event consumer except the reorg-incident log, which records the reorg itself.

## Bundled consumers

`bundled_materialized_view_consumer_definitions()` is the closed list of views a release ships. The store's manifest, its cursor lists, and the materializer's dispatch all derive from it, so a registered consumer cannot be left out of replay.

The dispatch column says how a consumer receives data. "Replay" consumers follow the shared replay cursor. "Backfill join" consumers follow the same cursor but track their own historical coverage. "Snapshot" means the consumer joins after its own build publishes a snapshot. [Capabilities](../reference/capabilities.md) says when each method is advertised.

| Consumer | Dispatch | Read by |
| --- | --- | --- |
| `block_summary` | Replay | `BlockSummariesInRange`, `BlockDetail`, `FeeSummary`, `BlockActivityDistribution`, `OverviewSnapshot` |
| `recent_transactions` | Replay | `RecentTransactions` |
| `transaction_history` | Replay | `TransactionHistory`, `OverviewSnapshot` |
| `transaction_fees` | Replay | Paid fees and input values in `TransactionDetail` and history rows |
| `transparent_outpoint_spend` | Replay | `spent_by` in `TransactionDetail` |
| `transparent_address_activity` | Replay | `TransparentAddressActivity` |
| `transparent_address_deltas` | Replay | `TransparentAddressDeltas` |
| `transparent_address_ranking` | Snapshot | `TransparentAddressRanking`, the summary in `TransparentAddressActivity` |
| `ironwood_migration` | Replay | `MigrationOverview`, `MigrationCohorts`, `MigrationDenominations` |
| `conventional_fee_distribution` | Backfill join, with a historical backfill | `ConventionalFeeDistribution` |
| `transaction_component_summary` | Backfill join, with a historical backfill | `TransactionComponentSummary` |
| `value_pool_flow_history` | Backfill join | The `ValuePoolFlow*` methods |
| `block_production_time` | Backfill join | `BlockProductionInTimeRange` |
| `commitment_root_search` | Backfill join | `CommitmentRootSearch` |
| `paid_fee_distribution` | Backfill join | `PaidFeeDistribution`, which the Explorer does not advertise |
| `reorg_incidents` | Chain-event envelope only | `ChainReorgHistory` |
| `value_pool_balance_history` | Backfill only | `ValuePoolBalanceHistory` |
| `mempool_event_counts` | Mempool events | `MempoolEventCounts`, `OverviewSnapshot` |

Two registered views receive no rows. `zinder-ingest` stores mempool events in the canonical store, but the materializer never dispatches them to a consumer, so `mempool_event_counts` stays empty. No backfill exists for `value_pool_balance_history`, so it stays empty too.

`reorg_incidents` reads chain-event envelopes directly. When first created, it backfills from the oldest retained chain event and then keeps incidents after chain-event retention drops them. It cannot recover incidents pruned before it existed.

## Replay and coverage

Replay feeds retained chain events in order, hydrates the blocks each event names, and writes them through `MaterializedViewStore::write_chain_event_page`. Hydration resolves each transparent input's previous output from the blocks in hand, then from an in-memory cache of recent outputs, and last from canonical storage. After a restart partway through history, the host first warms that cache from earlier blocks. The `commitment_root_search` index reads each block’s final note-commitment roots from its stored tree-state checkpoint. For heights without a checkpoint, replay derives the roots from the preceding checkpoint and the intervening blocks’ commitments. Other views do not use roots, so hydration skips this work for the transaction-component and conventional-fee views, in both their historical backfill and their startup tail seed, and for the transparent-address ranking build described below.

If replay cannot read canonical history or rebuild commitment state, it logs the failure and retries on its next pass; ingest's tree-state verification runs on its own schedule and reports damage when it confirms it. A well-formed stored root that disagrees with its frontier can enter the search index before background verification detects the mismatch. If you replace a damaged canonical store, rebuild the views from the replacement on a fresh view-store path. [Tree-state verification](chain-ingestion.md#tree-state-verification) and [the Explorer rebuild procedure](../runbooks/deploying-on-a-vm.md#add-the-explorer) describe detection and recovery.

A transition wider than one replay batch writes whole heights in several batches. The first batch commits the whole revert together with the first rows it applies. Every batch but the last also writes a transition record of the state after that batch: the fence the transition publishes (its tip, settled tip, and event cursor), its phase, the last block applied, the next height, the lowest height whose rows differ from the last completed transition, and whether any batch removed rows. A record whose next height is not one above its last applied block, or that breaks another height invariant, does not decode. Only the last batch advances the consumer cursors and clears the record.

A replay-stop marker ends each pass before replay reads the record. Otherwise each pass resolves the record before it chooses any block work. Replay continues at the recorded next height without reverting again: toward the recorded target when that transition is next, or toward a new target at its admitted fence when the transition's event has expired. Replay stops, and writes nothing more, when:

- the surviving block, or the recorded target when that transition is next, is no longer canonical (`InterruptedTransitionReplaced`);
- the record is in the rollback phase, which replay never writes (`InterruptedRollbackUnsupported`), or cannot be decoded;
- the record does not match the transition replay reaches next (`TransitionRecordMismatch`); or
- a view refuses a write in a way no retry can heal, such as a revert whose undo entry is missing or a row it cannot decode (`ViewWriteRefused`). A failure that `RocksDB` or the canonical secondary raised is not a refusal: replay retries it each pass, as it retries a block it cannot read.

A stopped replay writes a replay-stop marker into the view store and sets `zinder_materialized_view_replay_stopped`. The marker is terminal: no later write clears it, and every later pass stops on it, even when the stopped branch becomes canonical again, until an operator rebuilds the views ([Recover views stopped on a transition](../runbooks/deploying-on-a-vm.md#recover-views-stopped-on-a-transition)). Replay also stops at the first transition it cannot finish in a pass and starts no later one until that one completes.

Readers see each view as its last batch left it. During a multi-batch transition a view trails the canonical tip on the target branch, and it never holds rows of both branches above their common ancestor. While the replay-stop marker is present or cannot be read, or the latest secondary catch-up failed, the Explorer serves no view as current: view-backed methods fail with `UNAVAILABLE`, optional view-backed fields are left empty and named unavailable, and view capabilities are unadvertised. A response that reads views from one snapshot checks the marker in that snapshot. Every other view-backed response records the views' state generation when it starts and is refused with `UNAVAILABLE` if a catch-up during the request brought in a replay write, a marker, or a catch-up failure, so its rows and freshness come from one view state.

The reader guarantee does not depend on the marker. Every commit to the view store except the once-a-second status refresh stamps a new view-data revision in the same batch, so a response whose reads span any view write, a backfill page included, is refused. A method whose payload is canonical drops its optional view-derived parts instead of failing. Heights alone cannot tell a lagging view from a displaced one, so every method that serves view rows as data of the chain it reports admits the views against that chain, as `WalletQuery` answers for the reported epoch: they must end on it, or hold its block at the height the method reads through, and the method serves nothing above that height. A method that cannot fence its reads at a height refuses views ahead of the reported tip. [Explorer plane](explorer-plane.md#epoch-pins) lists the methods it covers and the ones exempt because they join on canonical identity or mark displaced rows. The materializer reports its views `LIVE` only while their newest block is the canonical tip by height and hash and replay is not stopped, and no Explorer response reports `LIVE` for views it has not admitted, or a status older than 30 seconds.

When the shared cursor has expired, the consumers disagree about it, or the next retained event's target is no longer canonical, retained events cannot show whether a reorg replaced rows the views hold. Replay then rebuilds from canonical heights instead, with or without a transition record, toward a target at its admitted fence. It first reverts the reorg window below the newest materialized height, unless the last checkpointed block is still canonical. A recovery that spans several passes continues its record even while the displaced event is still retained, and every recovery completes at its fence, in a metadata-only write when the views already hold every canonical height.

The transparent-address ranking cannot join partway through history, because its totals are cumulative. On a store with no materialized heights, the materializer activates an empty ranking at genesis and it replays with the other views. On a store whose views were built without it, the materializer builds the ranking from genesis beside replay and activates it once it reaches the other views' height. Settled heights only enter the build, so a reorg cannot leave the inactive build on a replaced branch.

A cursor position is progress, not proof of completeness. Views that make completeness claims persist a `MaterializedViewState` beside their rows: the canonical epoch, the view tip, a revision, and an optional contiguous `MaterializedViewCoverage`. The Explorer reports that coverage, and advertises some capabilities only once it exists. `MaterializedViewStore::read_snapshot` binds the state and the rows to one store sequence, so a multi-read response cannot mix data from before and after a catch-up. Consumer readers accept any `MaterializedViewRead`, either the live store or one snapshot, so the materializer and the Explorer share one read path.

## Schema versions

`MATERIALIZED_VIEW_STORE_FORMAT_VERSION` versions the shared container: manifest layout, cursor encoding, the transition record, the replay-stop marker, and metadata families. Each consumer versions its own rows. The [store header](storage-backend.md#schema-admission) admits compatible container versions before the manifest is read. The container and all bundled consumer schemas start at version 1. The transition record also carries its own version, and replay stops on a record version it does not implement.

A primary decides that a path is fresh only while it holds the RocksDB lock, so a store another writer created after an unlocked probe is validated, never relabelled. A path whose column families cannot be listed fails to open; it is never treated as fresh.

The materializer opens the view store, replaces column families, and removes interrupted staging data on the blocking pool. Operational probes remain responsive during this work. If shutdown arrives during preparation, the materializer waits for the operation to finish and releases the reservation without starting replay or switching generations.

A fresh store records its complete manifest at creation. Ordinary opens require the exact names, versions, and column families. A recorded consumer outside the bundled set fails with `ConsumerNotDeclared`. The materializer handles a missing bundled entry or a mismatched declaration by taking the primary lock and checking the manifest again. It replaces only the affected column families, cursors, and coverage records. It refuses to remove families owned by a matching view or the container.

Before replacing any column family, the materializer saves the original schema, compatibility floor, and pending block views in `migration_journal`. The same synced batch sets the temporary header's floor to 2 and its schema to at least 2. A reader that checks only the header refuses the incomplete store. A reader that checks the journal but cannot resume the repair returns `MIGRATION_IN_PROGRESS`. A repair-aware reader serves matching views only when the header and journal agree.

Matching views stay in shared replay. The SDK can write a subset of block views, leaving the shared checkpoint absent or ahead of other views. During manifest repair the materializer resumes at the earliest surviving block consumer cursor and replays those views forward with their rows intact. An unfinished shared page keeps its own transition record and checkpoint until the tailer resolves it. It checks consumer checkpoints and reads the newest block summary and recent transaction rows for views that store no checkpoint. Views ahead of that cursor rebuild separately. If a recorded cursor has no corresponding tip or the block hashes disagree at the same cursor, the materializer rebuilds the affected block views before serving them. Event and independent backfill views keep their data.

Changed block views replay canonical history separately, with their own durable transition record. Each pass applies at most one repair page before releasing the canonical reader so matching views can follow new blocks. If a reorg replaces that page's surviving tip, the materializer clears only the pending group and replays it from the beginning. A displaced transition in shared replay still stops the container.

While a repair is pending, replay learns spent-output cache entries from resumed pages and reads misses from canonical storage. Switching groups discards the cache, so warming it from the first retained height on every pass could prevent progress after repeated pauses.

The last page publishes the new cursors, restores the original header, and removes the journal in one batch at the same canonical fence. An event-only repair restores the header with its manifest commit. Independently built views follow their registered snapshot or backfill paths.

When the **container** returns `REBUILD_REQUIRED`, the materializer opens a sibling and replays canonical history. The replay checkpoint must match the admitted canonical epoch ID, tip height, and tip hash. A reorg can return to the same block in a later epoch. Before switching, the materializer refreshes its canonical secondary under an exclusive lock. It holds that lock while it compares the checkpoint with the refreshed epoch under the view write lock. If the writer advanced, replay must catch up again. A partial transition, pending repair, or terminal stop prevents publication. Once the checkpoint matches and replay is complete, the materializer syncs the WAL and publishes the generation. A stopped generation stays unpublished even if its branch becomes canonical again. Historical backfills keep their separate coverage gates. See [Add the Explorer](../runbooks/deploying-on-a-vm.md#add-the-explorer) for manual recovery and [schema admission](storage-backend.md#schema-admission) for retiring the old directory.

Event views persist the first and last contiguous source sequence with each cursor advance. A gap starts a new coverage record. Reorg history can cover only retained events. Mempool coverage also records the first source observation time. No production worker supplies mempool events yet. [Explorer event coverage](explorer-plane.md#event-coverage) describes how clients distinguish missing history from zero activity.

Any change to a consumer's keys or payloads, including an added field, raises that consumer's version. The release must provide a rebuild for the affected view before readers use those rows. A change to shared metadata, the cursor encoding, or the transition record raises the container format.

## Adding a consumer

1. Name the complete canonical source the view rebuilds from, and its retention limit.
2. Choose a stable consumer name and the column families it owns.
3. Add any new key codec to `zinder-core::wire`.
4. Implement apply and revert in one atomic batch, with index payloads in a deterministic order.
5. Add one registry entry declaring the schema and dispatch.
6. Persist coverage if the public method makes a completeness claim.
7. Test the view's recovery source and replay alongside an unchanged view.
8. Expose the query on `ExplorerQuery` under a new capability ([Capabilities](../reference/capabilities.md)).
9. Test replay, crash recovery, secondary catch-up, and refusal on incomplete coverage. Extend the reorg conformance fixture until the consumer writes comparable rows.
