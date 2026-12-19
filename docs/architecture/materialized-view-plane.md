# Materialized-view plane

<!-- description: See how Zinder builds and updates the Explorer’s indexes, from block summaries and address activity to fee distributions. -->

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

Views are optional and rebuildable. A view failure never changes canonical or wallet state. The wallet projection is a different system, owned by `zinder-wallet-projector` and `zinder-wallet-rocksdb`, and does not depend on `zinder-explorer-views`.

## Who writes the views and when

`zinder-explorer-views` (`zinder run explorer-materializer`) is the only writer of the views. It runs as its own process, and the `explorer` preset starts it beside `zinder-ingest` and `zinder-wallet-projector`. `zinder-ingest` never opens the view store, never waits on it, and never deletes canonical data because of view state; the materializer holds neither a construction lease nor a canonical retention lease. The projector and wallet readers never wait for the materializer. How far a materializer fault reaches depends on the deployment layout:

- **Separate services**, such as the native systemd units or one container per role: the materializer has its own crash, restart, and cgroup. Its crash leaves canonical ingest and wallet serving running, and a canonical writer restart does not restart it; view work pauses until `IngestControl.WriterStatus` answers again. Its out-of-memory kill stays its own only when its service has a memory limit, which the shipped native units do not set; with `MemoryHigh` set, its memory governor also takes that value as its budget and pauses replay before the limit.
- **A unified supervisor** (`zinder index` or `zinder serve`, as the Compose and single-volume presets run them): the roles share one process group and one container memory limit. The supervisor restarts an exited materializer with backoff without stopping the other roles, and its `/readyz` never requires the materializer. The materializer raises its own `oom_score_adj` to 1000, so the kernel's out-of-memory killer picks it before any other role in the container (where the host forbids that write it logs `materializer_oom_score_unchanged` and keeps the default), and its memory governor pauses replay as the container's non-reclaimable memory approaches the limit. Neither caps the materializer's memory. An exit of ingest, the projector, or `zinder-query`, or lightwalletd compatibility that stops restarting, still drains the whole group with the materializer: the shared exit boundary is a limit of the single-process-group presets. [Core and bundled roles](overview.md#core-and-bundled-roles) gives the exit rule for every role.

The materializer works in this order:

1. It waits until the canonical store is published, then opens its own canonical secondary and the view store as a primary. It refuses a canonical store whose history does not start at height 1.
2. It admits the view store only if the recorded consumers match the bundled set exactly (see [Schema versions](#schema-versions)), and reports ready once the store is admitted.
3. It asks the canonical writer for its phase through `IngestControl.WriterStatus` every second. View work runs only while the writer reports `FOLLOWING_TIP`, memory permits, and the volume holds `explorer_materializer.min_free_bytes`, and pauses while the writer constructs, catches up, or cannot be reached. Cursor seeding, block replay, the reorg-incident replay, the backfills, and the ranking build all obey this gate. Replay checks it between event pages, after it reads a batch's blocks, and again under the view write lock before every write; the ranking build checks it under the same lock before each step's write, and cursor seeding runs once at startup, after the gate first admits view work. Undo-index pruning is exempt, because it only deletes undo below the reorg window.
4. It replays committed blocks into every view and then follows new blocks.
5. Once the newest block the views applied is the canonical tip, by height and hash, it runs the historical backfills for the conventional-fee distribution and the transaction-component summary.

The view store is a separate RocksDB instance at `<storage.path>/materialized-views`, on the canonical volume. The materializer pauses while that volume has less free space than `explorer_materializer.min_free_bytes`, as [What it needs](explorer-plane.md#what-it-needs) describes, and also slows or pauses under memory pressure.

`zinder-explorer-query` reads the store as a RocksDB secondary. A secondary validates the store after every catch-up and never writes. The Explorer never waits for view work to serve and attaches the store once the materializer has recorded its manifest. Its view catch-up runs apart from its canonical one, and a failed view catch-up withdraws the views until the next one succeeds without making the Explorer unready.

## Consumer contract

Most views implement `BlockKeyedConsumer`. It applies and reverts one `BlockCommitContext`, which carries the block's network, identity, time, parsed transaction facts, and resolved spends. The host builds each context once and shares it across consumers. `MaterializedViewConsumer` is the event-level interface for views that need only the chain event, and `MaterializedViewMempoolConsumer` is the interface for views fed by mempool events.

Each consumer declares a `MaterializedViewConsumerSchema`:

- a stable `MaterializedViewConsumerName`, persisted in the store, so renaming one is a storage change;
- a schema version;
- the column families it owns, which no other consumer may share; and
- the single row version its reader accepts.

These rules keep every view rebuildable and reorg-safe:

- One write batch holds a consumer's rows, its view state, and its cursor advance or transition record. A crash cannot publish a cursor past the rows it describes; process-abort tests reopen a store at every batch boundary. The store does not sync each batch to disk, so a host power loss can lose the newest batches; replay derives them again from their recorded progress, but power-loss durability is not tested.
- Persisted keys use codecs from `zinder-core::wire` for heights, positions, timestamps, lock hashes, and outpoints. Transparent-address activity and delta transaction IDs are stored as 32 internal-order bytes and rendered as RPC hex in Explorer responses.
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

`reorg_incidents` reads chain-event envelopes directly. When first created, it backfills from the oldest retained chain event and then keeps incidents after chain-event retention drops them. It cannot recover incidents pruned before it existed. It follows its own event cursor, apart from the shared replay cursor, so a replacement view generation can lack incidents the serving one keeps, and no replay rebuilds them. Header admission, planned for 1.x, therefore promotes a view generation over a READY one only on proof that it covers or holds that history and cursor, and across a replaced canonical history only on a verified transfer ([Rebuild triggers and source evidence](storage-backend.md#rebuild-triggers-and-source-evidence)).

## Replay and coverage

Replay feeds retained chain events in order, hydrates the blocks each event names, and writes them through `MaterializedViewStore::write_chain_event_page`. Hydration reads the output each transparent and post-quantum input spends from the canonical store's [spent-output record](chain-ingestion.md#spent-output-recording), so it reads no other block. Replay and the transparent-address ranking build advance only through the heights ingest has recorded, and continue on a later pass once ingest records more. The transaction-component and conventional-fee backfills read no spent outputs, but they start only after replay reaches the canonical tip, so a record that lags the tip delays them too. The `commitment_root_search` index reads each block’s final note-commitment roots from its stored tree-state checkpoint. For heights without a checkpoint, replay derives the roots from the preceding checkpoint and the intervening blocks’ commitments. Other views do not use roots, so hydration skips this work for the transaction-component and conventional-fee views, in both their historical backfill and their startup tail seed, and for the transparent-address ranking build described below.

If replay cannot read canonical history or rebuild commitment state, it logs the failure and retries on its next pass; ingest's tree-state verification runs on its own schedule and reports damage when it confirms it. A well-formed stored root that disagrees with its frontier can enter the search index before background verification detects the mismatch. If you replace a damaged canonical store, rebuild the views from the replacement on a fresh view-store path. [Tree-state verification](chain-ingestion.md#tree-state-verification) and [the Explorer rebuild procedure](../runbooks/deploying-on-a-vm.md#add-the-explorer) describe detection and recovery.

A transition wider than one replay batch writes whole heights in several batches. The first batch commits the whole revert together with the first rows it applies. Every batch but the last also writes a transition record of the state after that batch: the fence the transition publishes (its tip, settled tip, and event cursor), its phase, the last block applied, the next height, the dirty height (a conservative lower watermark that never rises while the record exists, even if rows return to earlier values), and whether any batch removed rows. A record whose next height is not one above its last applied block, or that breaks another height invariant, does not decode. Only the last batch advances the consumer cursors and clears the record.

A replay-stop marker ends each pass before replay reads the record. Otherwise each pass resolves the record before it chooses any block work. Replay continues at the recorded next height without reverting again: toward the recorded target when that transition is next and canonical, or toward a new synthetic target at its admitted fence when the transition's event has expired (only without a revert and starting exactly at the recorded next height). Replay stops, and writes nothing more, when:

- the surviving block, or the recorded target when that transition is next, is no longer canonical (`InterruptedTransitionReplaced`);
- the record is in the rollback phase, which replay never writes (`InterruptedRollbackUnsupported`), or cannot be decoded;
- the record does not match the transition replay reaches next (`TransitionRecordMismatch`); or
- a view refuses a write in a way no retry can heal, such as a revert whose undo entry is missing or a row it cannot decode (`ViewWriteRefused`). A failure that `RocksDB` or the canonical secondary raised is not a refusal: replay retries it each pass, as it retries a block it cannot read.

A stopped replay writes a replay-stop marker into the view store and sets `zinder_materialized_view_replay_stopped`. The marker is terminal: no later write clears it, and every later pass stops on it, even when the stopped branch becomes canonical again, until an operator rebuilds the views ([Recover views stopped on a transition](../runbooks/deploying-on-a-vm.md#recover-views-stopped-on-a-transition)). Header admission, planned for 1.x, never promotes a staged view generation whose marker is present, or whose marker it cannot read; it replaces a stopped stage with a fresh one ([Rebuild triggers and source evidence](storage-backend.md#rebuild-triggers-and-source-evidence)). Replay also stops at the first transition it cannot finish in a pass and starts no later one until that one completes.

Readers see each view as its last batch left it. During a multi-batch transition a view trails the canonical tip on the target branch, and it never holds rows of both branches above their common ancestor. Because its rows lead its event cursor until the last batch, and one synthetic transition can span several events, header admission, planned for 1.x, never orders two view generations by their cursors alone: beside a level or lower active cursor it needs a comparison of the positions their rows publish, or no transition record in the active generation, and it promotes a stage only when it read no transition record in the stage itself ([Rebuild triggers and source evidence](storage-backend.md#rebuild-triggers-and-source-evidence)). While the replay-stop marker is present or cannot be read, or the latest secondary catch-up failed, the Explorer serves no view as current: view-backed methods fail with `UNAVAILABLE`, optional view-backed fields are left empty and named unavailable, and view capabilities are unadvertised. A response that reads views from one snapshot checks the marker in that snapshot. Every other view-backed response records the views' state generation when it starts and is refused with `UNAVAILABLE` if a catch-up during the request brought in a replay write, a marker, or a catch-up failure, so its rows and freshness come from one view state.

The reader guarantee does not depend on the marker. Every commit to the view store except the once-a-second status refresh stamps a new view-data revision in the same batch, so a response whose reads span any view write (a backfill page included) or view-store attachment is refused; marker observation and the data revision are checked separately. A method whose payload is canonical drops its optional view-derived parts instead of failing. Heights alone cannot tell a lagging view from a displaced one, so every method that serves view rows as data of the chain it reports admits the views against that chain, as `ChainIndex` answers for the reported epoch: they must end on it, or hold its block at the height the method reads through, and the method serves nothing above that height. A method that cannot fence its reads at a height refuses views ahead of the reported tip. [Explorer plane](explorer-plane.md#epoch-pins) lists the methods it covers and the ones exempt because they join on canonical identity or mark displaced rows. The materializer reports its views `LIVE` only while their newest block is the canonical tip by height and hash and replay is not stopped; `ServerInfo` checks view admission within a 2-second discovery budget and reports views `LIVE` only for admitted views ending at the reported tip with a status younger than 30 seconds. A secondary catch-up barrier exceeding 100 ms marks views stalled/withdrawn and degraded until it returns, and shutdown waits at most 1 second for it.

When the shared cursor has expired, the consumers disagree about it, or the next retained event's target is no longer canonical, retained events cannot show whether a reorg replaced rows the views hold. Replay then rebuilds from canonical heights instead, with or without a transition record, toward a target at its admitted fence. It first reverts the reorg window below the newest materialized height, unless the last checkpointed block is still canonical. A recovery that spans several passes continues its record even while the displaced event is still retained, and every recovery completes at its fence, in a metadata-only write when the views already hold every canonical height.

The transparent-address ranking cannot join partway through history, because its totals are cumulative. On a store with no materialized heights, the materializer activates an empty ranking at genesis and it replays with the other views. On a store whose views were built without it, the materializer builds the ranking from genesis beside replay and activates it once it reaches the other views' height. Settled heights only enter the build, so a reorg cannot leave the inactive build on a replaced branch.

A cursor position is progress, not proof of completeness. Views that make completeness claims persist a `MaterializedViewState` beside their rows: the canonical epoch, the view tip, a revision, and an optional contiguous `MaterializedViewCoverage`. The Explorer reports that coverage, and advertises some capabilities only once it exists. `MaterializedViewStore::read_snapshot` binds the state and the rows to one store sequence, so a multi-read response cannot mix data from before and after a catch-up. Consumer readers accept any `MaterializedViewRead`, either the live store or one snapshot, so the materializer and the Explorer share one read path.

## Schema versions

The schema in the store's [header file](storage-backend.md#rocksdb-header-file) versions the shared container: manifest layout, cursor encoding, the transition record, the replay-stop marker, and metadata families. The header also names the network. Each consumer versions its own rows. A store whose header does not admit the binary and network, or that has no header, is refused unchanged and must be rebuilt on a fresh path. The transition record also carries its own version, and replay stops on a record version it does not implement.

A primary creates the store only at an empty location. It holds an operating-system lock on the store directory while it records an unfinished header, creates the column families and the manifest, and then records the finished header. A second writer is refused meanwhile, and readers see no store yet. If creation is interrupted, the next writer clears the directory and starts over, because an unfinished store holds no view rows. A finished header says only that the store exists; each view records [its own coverage](#replay-and-coverage). A store whose column families cannot be listed fails to open; it is never treated as fresh.

A fresh store records its complete manifest at creation. Every later open, primary or secondary, requires the exact consumer names, versions, column families, and physical column-family set. Any difference fails without changing the store:

- A recorded consumer outside the bundled set fails with `ConsumerNotDeclared`.
- A store that records only part of the bundled set fails with `ExplorerViewManifestRequiresFreshStore`.
- A consumer version difference fails with `ConsumerSchemaMismatch`.

No service deletes or migrates a finished view store. After a release that adds, removes, or changes a view, rebuild the views on a fresh path; [Add the Explorer](../runbooks/deploying-on-a-vm.md#add-the-explorer) gives the procedure.

Any change to a consumer's keys or payloads, including an added field, raises that consumer's version, so the views rebuild on a fresh path and neither the materializer nor the Explorer reads rows it would misread. A change to shared metadata, the cursor encoding, or the transition record raises the container's schema.

## Adding a consumer

1. Name the complete canonical source the view rebuilds from, and its retention limit.
2. Choose a stable consumer name and the column families it owns.
3. Add any new key codec to `zinder-core::wire`.
4. Implement apply and revert in one atomic batch, with index payloads in a deterministic order.
5. Add one registry entry declaring the schema and dispatch.
6. Persist coverage if the public method makes a completeness claim.
7. Plan the fresh-store rebuild that the schema change requires.
8. Expose the query on `ExplorerQuery` under a new capability ([Capabilities](../reference/capabilities.md)).
9. Test replay, crash recovery, secondary catch-up, and refusal on incomplete coverage. Extend the reorg conformance fixture until the consumer writes comparable rows.
