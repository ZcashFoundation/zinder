# Lightwalletd compatibility

<!-- description: Check which lightwalletd methods Zinder serves and where responses differ from Go lightwalletd. -->

Zinder serves `CompactTxStreamer` to lightwalletd wallets. Check the [method table](#methods) for the calls your wallet uses and [which lookups depend on a node](#node-forwarded-reads). For post-quantum payments, [check the two server flags](post-quantum.md) before requesting data.

<a id="claim-boundary"></a>

## Check wallet compatibility

A wallet needs to complete a restore, find payments, and send a transaction on the intended network. A successful call to one method only tests that call.

<details>
<summary>What the compatibility labels mean</summary>

| Level | Evidence |
| --- | --- |
| `protocol-compatible` | The vendored protocol is pinned, the drift check passes, and generated-client integration tests pass. |
| `reference-parity-compatible` | The live parity suite matches the pinned reference lightwalletd for the claimed methods. |
| `client-compatible` | A named lightwalletd client completes bootstrap, restore, transparent discovery, shielded-note discovery, send, and pending-transaction observation. |
| `public-operator-compatible` | The deployed endpoint has TLS, access control, readiness, rate limits, and log redaction in place. Zinder never records a client address, and records request parameters only at `debug` ([Client addresses and request parameters](../architecture/service-operations.md#client-addresses-and-request-parameters)); the operator keeps its edge proxy logs to the same rule. |

A named wallet is supported once it passes end-to-end certification against a release on the claimed network, following [Certify a consumer](../runbooks/testing.md#certify-a-consumer). When describing compatibility, name the protocol, methods, and evidence level.

</details>

<a id="wallet-kits-that-cannot-follow-nu7"></a>

### If a wallet disconnects after a network upgrade

Check the wallet’s network and upgrade schedule. Some SDKs compare `consensusBranchId` from [`GetLightdInfo`](#getlightdinfo-and-getlatestblock) with the branch they expect at `blockHeight`. An older SDK may reject a healthy server because it doesn’t recognize the active branch.

If the wallet and server agree on the network, check that both support the active upgrade before changing servers. For example, an SDK that predates NU7 can reject a connection even when the server reports the correct height.

<a id="runtime-serving-selection"></a>

## Choose how to serve lightwalletd

On RocksDB, choose `wallet` or `light-wallet`. On PostgreSQL, [choose `light-wallet`](../runbooks/shared-index.md) to start the lightwalletd listener. For a standalone compatibility process, set `lightwalletd.serving`, `ZINDER_LIGHTWALLETD__SERVING`, or `--serving`. The default without a profile is `wallet`.

For which serving mode, history, and retention each named wallet needs, see [Which wallets an endpoint can serve](../runbooks/deploying.md#which-wallets-an-endpoint-can-serve).

- `wallet` serves every method in the table below. It reads the canonical store and the wallet store as one consistent pair. It requires retained full blocks (`storage.raw_blob_policy = "all"`) or a verified primary node byte source. Balance, UTXOs, and transparent history selection use the local wallet projection. In lean wallet mode, `GetTransaction` and the raw bodies in compatibility history responses use digest-verified mined bytes from the node or its in-memory cache. Mempool methods use ingest control.
- `light-wallet` serves the wallet methods from the canonical store, ingest control, and one configured node. The node handles transparent address reads, supplies omitted transaction bodies, accepts broadcasts, and provides the recommended fee. See [During a node outage](readiness.md#during-a-node-outage) for the behavior of the listener and its dependencies.

By default, `Ping` is refused with `FAILED_PRECONDITION`, as reference lightwalletd refuses it. Enable it only on a server under load test. Set `lightwalletd.ping_very_insecure = true` (`ZINDER_LIGHTWALLETD__PING_VERY_INSECURE`, or `--ping-very-insecure`). The response's `entry` and `exit` report the calls in flight, and the call sleeps `interval_us` microseconds, wrapping on overflow as Go's `time.Duration` does. If the sleep is still in progress when the [unary response budget](#rpc-wait-budgets) expires, the listener returns `UNAVAILABLE` with retry pushback. A call still sleeping at shutdown ends with `UNAVAILABLE`.

## Methods

Both `wallet` and `light-wallet` serving support every method in the table below, with node-backed reads in `light-wallet` mode as described above.

| Method | Status | Notes |
| --- | --- | --- |
| `GetLightdInfo` | Served | `taddrSupport` is `true`. See [Post-quantum addresses](#post-quantum-addresses) for `pqTransparentSupport`. |
| `GetLatestBlock` | Served | Hash in internal byte order |
| `GetBlock` | Served | Height 0 with an empty hash is `INVALID_ARGUMENT` |
| `GetBlockNullifiers` | Served | Shielded pools, nullifiers only |
| `GetBlockRange` | Served | Ascending or descending; see below |
| `GetBlockRangeNullifiers` | Served | Returns nullifiers for the requested shielded pools |
| `GetTransaction` | Served | Pending transactions at height 0 |
| `SendTransaction` | Served when `[node]` is set | |
| `GetTaddressTxids`, `GetTaddressTransactions` | Served | Same behavior for both |
| `GetTaddressBalance`, `GetTaddressBalanceStream` | Served | At most 256 distinct addresses. [Browser wallets](integration-surfaces.md#browser-wallets) use the unary `GetTaddressBalance`. |
| `GetMempoolTx` | Served | |
| `GetMempoolStream` | Served | |
| `GetTreeState` | Served | Retained heights at or after Sapling activation |
| `GetLatestTreeState` | Served | |
| `GetSubtreeRoots` | Served | `maxEntries = 0` streams every remaining root |
| `GetAddressUtxos`, `GetAddressUtxosStream` | Served | Height-complete pages and complete-set streaming from the wallet projection or forwarding node |
| `GetStandardFee` | Served when a configured node implements `getstandardfee` | See [`GetStandardFee`](#getstandardfee) |
| `Ping` | Refused unless enabled | See above |

Local wallet reads that span several lookups use the chain epoch captured by the handler. In wallet serving, the handler holds that epoch only while it needs it. Concurrent long-running requests can still occupy every serving generation and delay publication of a new tip. [Wallet data plane](../architecture/wallet-data-plane.md#how-long-an-epoch-stays-readable) gives the retention. Block-range streams follow the chain under the continuity rules below. Light-wallet's forwarded reads follow the method-specific checks below and the admission rules in [Node-forwarded reads](#node-forwarded-reads). A runtime that is not ready rejects new requests with `UNAVAILABLE` and `SERVICE_NOT_READY`, as [Readiness](readiness.md) describes.

## Node-forwarded reads

Some methods read data the store does not hold from the configured `[node]`. Which methods do this depends on the serving mode and on whether the store retains transaction bodies.

| Method | `wallet` with retained bodies | `wallet` without bodies | `light-wallet` without bodies |
| --- | --- | --- | --- |
| `GetLatestBlock`, `GetLightdInfo`, `GetBlock`, `GetBlockNullifiers`, `GetBlockRange`, `GetBlockRangeNullifiers`, `GetTreeState`, `GetLatestTreeState`, `GetSubtreeRoots` | Local | Local | Local |
| `GetMempoolTx`, `GetMempoolStream` | Ingest control | Ingest control | Ingest control |
| `GetTransaction` for a mined transaction | Local | Forwarded body | Forwarded body |
| `GetTaddressTxids`, `GetTaddressTransactions` | Local | Local rows, forwarded bodies | Forwarded IDs and bodies |
| `GetTaddressBalance`, `GetTaddressBalanceStream`, `GetAddressUtxos`, `GetAddressUtxosStream` | Local | Local | Forwarded |
| `SendTransaction` | Node | Node | Node |
| `GetStandardFee` | Published fee or node | Published fee or node | Published fee or node |

A `light-wallet` store that retains transaction bodies serves mined `GetTransaction` locally and forwards only the address methods.

Post-quantum addresses follow the same table on RocksDB: `wallet` answers them locally, and `light-wallet` forwards them while its node supports them. PostgreSQL `light-wallet` serving forwards script addresses only. See [Post-quantum addresses](#post-quantum-addresses).

### Admission

Each process bounds its forwarded reads in two layers.

The first layer is a budget of node calls, `lightwalletd.forwarded_read_max_concurrent` (32 by default). A forwarded read holds a slot only while one node call runs, which includes reading its reply. It never holds a slot while a client reads its response. Each kind of read has a reserved floor and a cap, and the remaining slots are shared:

| Kind | Reserved at 32 slots | Cap at 32 slots |
| --- | --- | --- |
| Transaction bodies, for `GetTransaction` | 12 | 24 |
| Address UTXO and balance lookups | 4 | 8 |
| Address history pages and history row bodies | 4 | 16 |

Twelve slots are shared at the default. Other budgets scale the same proportions, and every kind keeps at least one reserved slot from three slots up. Address history therefore cannot take the slots that transaction lookups reserve.

The second layer bounds what a forwarded response holds while the client reads it. A request takes its response slot before any node-call slot and keeps it until its last row is sent. See [Response pools](#response-pools).

A request that finds its kind's slots taken waits in arrival order for up to `lightwalletd.forwarded_read_wait_ms` (8,000 ms by default). Each kind has `lightwalletd.forwarded_read_waiters_per_slot` waiting places per slot of its cap (64 by default). When the wait ends, or when every waiting place is taken, the request fails with `UNAVAILABLE`. Whether a wallet retries it depends on the wallet. [Stale tip](#stale-tip) lists each named wallet's handling of tip-call failures, and the block-range notes below list its retry paths. No named wallet's handling of a forwarded-read `UNAVAILABLE` has been verified. This is the same code a full block-range or tree-state rebuild limit returns. `RESOURCE_EXHAUSTED` stays reserved for size and row limits that a retry cannot pass. The [unary response budget](#rpc-wait-budgets) can end a unary wait sooner. A request whose client leaves gives up its place at once. Native `ChainIndex` and `WalletIndex` refuse the same reads with `RESOURCE_EXHAUSTED` and `FORWARDED_READ_LIMIT_REACHED`.

The admission metrics are listed in [Metrics](metrics.md#forwarded-reads).

### Response pools

Light-wallet serving has two response pools, sized separately from the node-call budget:

| Pool | Methods | Held at once | Waiting places |
| --- | --- | --- | --- |
| Unspent-output responses | `GetAddressUtxos`, `GetAddressUtxosStream` | `lightwalletd.forwarded_utxo_response_max_concurrent`: 48 by default, 1 to 2,048 | `lightwalletd.forwarded_utxo_response_max_waiters`: 1,024 by default, 0 to 2,048 |
| Address-history streams | `GetTaddressTxids`, `GetTaddressTransactions` | `lightwalletd.forwarded_history_stream_max_concurrent`: 32 by default, 1 to 1,024 | `lightwalletd.forwarded_history_stream_max_waiters`: 1,024 by default, 0 to 2,048 |

A request waits for a response slot in arrival order for up to `lightwalletd.forwarded_read_wait_ms`. With 0 waiting places, a request that finds every slot taken fails at once with `UNAVAILABLE`.

Both pools default to 1,024 waiting places. When 512 wallets start together and each open two requests of a kind against an idle pool, every request finds a waiting place instead of being refused at once with `waiters_full`. Wallets open address history this way at startup. A waiting request can still fail with `UNAVAILABLE` (`wait_timeout`) when the open requests hold their slots past `lightwalletd.forwarded_read_wait_ms`. How fast such a burst drains depends on the node and the node-call budget. Address history keeps 32 streams open at once by default, because its node calls bind first: history pages run at most 16 node calls at the default budget, so more open streams only move the queue from the stream pool to the node-call budget.

The unspent-output pool bounds memory in three parts:

- **Decoded bodies.** One decoded body keeps at most 52 MiB. Post-quantum outputs with small values make the largest one, about 50 MB at its peak with allocator rounding: 33.4 MB of replies with the 16.8 MB encoded message, whose 16 MiB limit ends the reply just short of the 100,000-row cap. A response at that cap of mainnet P2PKH outputs peaks at about 39 MB. A wallet with a few outputs keeps about a kilobyte. Held bodies therefore keep at most `forwarded_utxo_response_max_concurrent` times 52 MiB, which is 2.44 GiB at the default of 48.
- **Waiting requests.** A waiting request keeps no body, but it keeps its parsed request of up to 10,000 addresses: at most 2.25 MiB with post-quantum addresses. The default 1,024 waiting places therefore keep at most 2.25 GiB, and 2,048 places 4.5 GiB.
- **Node replies being decoded.** Until its rows are decoded, a request holds the node's JSON reply, up to `node.max_response_bytes` (64 MiB by default), together with the rows parsed from it. The parse can use more heap than the reply's wire size, and this phase has no measured byte bound. The reply is parsed and its rows decoded on a blocking thread, so a large reply does not delay other calls. The UTXO node-call slot covers the phase until it ends, even when the client cancels the request meanwhile, so at most the kind's node-call cap of replies decode at once: 8 at the default budget. Lower `node.max_response_bytes` to shrink this phase. A request cancelled while its work still waits for a blocking thread returns its slots at once.

A `GetAddressUtxos` or `GetAddressUtxosStream` request decodes its addresses before it waits for a response slot. A list of more than 256 addresses decodes in several turns so that other calls can run in between, and each such list holds one of 64 list slots while it decodes. In light-wallet serving, a request that [waits for the served tip](#waiting-for-a-height-just-past-the-tip) after its node answered ahead of it gives its response slot back, so a list of more than 256 addresses holds a list slot again during that wait. A request that finds no list slot free fails at once with `UNAVAILABLE`. A list keeps at most 5 MiB while it decodes and 2.25 MiB while it waits for the tip, so these lists add at most 320 MiB. A shorter list waiting for the tip keeps at most 64 KiB, or 16 MiB at the default `lightwalletd.tip_wait_max_waiters` of 256. `wallet` serving has the same 64 slots for decoding.

A response slot is held through the request's node calls too, so in a burst every request past the pool's size waits for a slot. A burst of 512 wallets that each open two `GetAddressUtxosStream` calls sends 1,024 requests at once. Against a node that has not answered yet, 976 of them find no free slot at the default 48, and none at 1,024.

At 1,024 slots, the wait moves to the node-call budget, whose waiting places must hold the burst too. At the default budget of 32, UTXO lookups run 8 node calls with 512 waiting places, so the rest of a 1,024-request burst would fail with `UNAVAILABLE`. To serve such a burst without waiting at the response pool, set `forwarded_utxo_response_max_concurrent` to the peak number of concurrent UTXO requests and raise `forwarded_read_waiters_per_slot` (or `forwarded_read_max_concurrent`) until the UTXO cap times its waiting places covers the burst: 128 waiters per slot covers 1,024. Size memory for the bound above at the new value. A server that cannot cover it should keep a smaller pool, and its queueing is the intended memory bound. `zinder_forwarded_read_queued{kind="utxo_response"}` and `zinder_forwarded_read_wait_duration_seconds{kind="utxo_response"}` show when the pool binds.

### Verified transaction bytes

Mined transaction bodies read from the node pass two checks. The node must report the transaction in the block the local `transaction_location` record names. The bytes must match the digest in that record. Verified bodies go into a cache of `lightwalletd.forwarded_transaction_cache_bytes` (64 MiB by default, 0 disables it), shared by `GetTransaction` and address history rows. A cached body is served without a node call or a slot. Concurrent lookups of the same transaction and admission kind share one node call, and a waiting lookup takes verified bytes another kind caches while it waits. A lookup that leaves does not cancel the call for the others. Failed lookups are never cached.

### Served-tip checks

Every forwarded read first confirms that the node's network-upgrade schedule matches the served one through the served tip. `SendTransaction` and a live `GetStandardFee` concern the next block, so they need the schedules to match one block higher. The node's schedule is read once for concurrent requests and kept for at most a minute, and each request compares it through its own height. A background check reads it again after 30 seconds, and requests keep using the kept schedule while that check runs. Requests that wait on a schedule read the node could not answer fail with the node's own error.

`SendTransaction` checks the node against the chain view served when the call arrives. When Zinder serves a new block or replaces its tip during that check, the call checks the node again against the new view, up to three checks in all. The transaction is sent at most once, and only after a check whose view held still. A call whose view changed during all three checks fails without sending the transaction, so the wallet can resend it after the 250 ms retry delay.

While ingest holds below an upgrade that only the node's schedule names, that upgrade sits one block above the served tip. Mined `GetTransaction` reads and address history therefore keep their node. `SendTransaction` and a live `GetStandardFee` fail with `UNAVAILABLE` and `NODE_UNAVAILABLE` until Zinder decodes the upgrade.

Whether a read also checks the served tip with `getblockhash` depends on whether the node's reply proves which chain it came from:

| Method | Separate tip check |
| --- | --- |
| `GetTransaction` for a mined transaction | None. The reply names the mining block, and the bytes match the recorded digest. |
| `GetTransaction` for a transaction the served chain does not hold | None. The node is not called; the canonical view and the live mempool answer. |
| `GetAddressUtxos`, `GetAddressUtxosStream`, `GetTaddressBalance`, `GetTaddressBalanceStream` | None. Each `getaddressutxos` page reports the tip it answered at, and it must be the served tip. If the node answers ahead of the served tip, the listener releases any response slot and [waits briefly](#waiting-for-a-height-just-past-the-tip) before retrying once; if it still mismatches or pages disagree, it refuses with `UNAVAILABLE`, `SERVED_TIP_MISMATCH`, and `grpc-retry-pushback-ms: 1000`. |
| `GetTaddressTxids`, `GetTaddressTransactions` | Before and after each page of IDs, and once at the end of the stream |
| `SendTransaction`, live `GetStandardFee` | Before the call |

Concurrent checks of the same tip share one `getblockhash` call, and its answer is not reused after it returns. A failed tip check fails only the requests that waited on it. [ADR-0003](../adrs/0003-epoch-bound-reads-and-storage-roles.md) Decision 7 records why these checks keep forwarded answers inside the served chain view.

### Retaining transaction bodies locally

`GetTransaction` and address history rows are the forwarded reads with the highest volume, because wallets fetch every transaction they find while scanning. A public deployment with many concurrent wallets, or a node that is remote, pruning, or shared with other workloads, can serve them locally instead. Pass `--full-blocks` (`storage.full_blocks = true`, setting `storage.raw_blob_policy = "all"`) alongside any preset (`light-wallet`, `wallet`, or `explorer`) or manual storage configuration so ingest retains single-copy full consensus blocks and per-transaction slice tables in `ZSBLKB01` / `live_tail_raw_block`. `storage.raw_blob_policy` accepts only `none` or `all`. The policy is fixed when the store is built, so an existing store must be rebuilt to change retention. See [Configuration](configuration.md#deployment-profiles).

## Method behavior

### `GetLightdInfo` and `GetLatestBlock`

Both methods describe the serving process and its current tip. Whole messages reflect build metadata and tip timing, so comparing them, or their digests, across servers is not parity evidence. Compare only the comparable fields, at one agreed tip.

| `GetLightdInfo` fields | Rule |
| --- | --- |
| `chainName`, `saplingActivationHeight`, `consensusBranchId`, `upgradeName`, `upgradeHeight` | Comparable with lightwalletd at the same `blockHeight`. `chainName` is `main` or `test`; Regtest reports `test`, where lightwalletd v0.7.0 reports `regtest` in `chainName` and `TreeState.network`. `consensusBranchId` is the lowercase hex branch active at the tip. `upgradeName` and `upgradeHeight` name the next pending upgrade and are empty and 0 when none is pending. See the [wallet handshake gate at NU7](../runbooks/testing.md#wallet-handshake-gate-at-nu7). |
| `lightwalletProtocolVersion` | The vendored `lightwallet-protocol` release tag, `v0.7.0`. Wallets parse it as a version; zingolib (`846ae80`) refuses to sync below 0.5.0. The pinned lightwalletd v0.7.0 reference reports the same tag. |
| `blockHeight` | The served visible tip. Compare with a tolerance of one block. |
| `vendor`, `version`, `gitCommit` | `Zinder`, the crate version, and the build commit. Never compare. |
| `zcashdBuild`, `zcashdSubversion` | The build and user agent from the selected node's latest background `getinfo` read. A missing field or one over 256 bytes is empty. Both are empty when there is no verified node or its metadata is unavailable. |
| `donationAddress` | The operator's Zcash Unified Address from `lightwalletd.donation_address`. Empty by default. The address must match the configured network and fit within 255 characters. |
| `branch`, `buildDate`, `buildUser` | Always empty. Never compare. |
| `estimatedHeight` | The network height estimated from the served tip, as [Stale tip](#stale-tip) describes. Never below `blockHeight`, and at most a few blocks above it while the tip advances. Never compare. |
| `taddrSupport` | `true` in wallet and light-wallet serving. Fixed when the process starts. |
| `pqTransparentSupport` | Follows the backend, as [Post-quantum addresses](#post-quantum-addresses) describes. It can change while the process runs. A schedule can list NU8 before its activation height, so `true` does not mean the tip has reached NU8. |

Wallet serving uses the first verified node in broadcast preference order. Light-wallet serving uses its verified forwarding node. A wallet request reads the cached identity without calling the node.

Wallets that check a donation address against `chainName` may ignore a Regtest address because the Go-compatible chain name for Regtest is `test`.

The upgrade fields come from the network-upgrade schedule that ingest admitted, never from a node. A newly admitted upgrade shows as pending until the tip reaches it. A store without an admitted schedule is not served. With PostgreSQL, lightwalletd reports syncing while an initialized store is building and waits for it to become ready. Startup fails with the relation name if the configured schema has no `store_metadata` table.

`GetLatestBlock` returns the visible tip height and its hash in internal byte order, the reverse of the hex Zebra's JSON-RPC prints. Compare hashes across servers only at equal heights.

#### Stale tip

`estimatedHeight` is the height Zebra would report as `estimatedheight` for the served tip: the tip, plus the blocks the target spacing would have produced since the tip's block time. Each era uses the spacing of its network upgrade in the admitted schedule: 150 seconds before Blossom, 75 seconds from Blossom, and 25 seconds from NU7. Go lightwalletd forwards Zebra's value, which Zebra computes the same way from its own tip. During a node outage the served tip stands still and `estimatedHeight` keeps rising.

During an upgrade hold, the reader refuses
[tip-dependent calls](readiness.md#upgrade-not-decodable) immediately,
regardless of the served tip's age.

`GetLightdInfo` keeps answering and skips the stale-tip check that follows: `blockHeight` is the held tip, and `estimatedHeight` is the estimate above or the undecodable block's height, whichever is higher, so a wallet that compares the two sees the server behind the chain.

An old tip is not always a stale one: the network may simply not have produced a block. So `GetLatestBlock` and `GetLightdInfo` fail with `UNAVAILABLE` only when both hold:

- The served tip is older than `lightwalletd.stale_tip_limit_ms` (`ZINDER_LIGHTWALLETD__STALE_TIP_LIMIT_MS`). Its age counts from its block time, or from when this process first served it since it started if that is earlier, so a block time ahead of the local clock, which consensus accepts, delays a refusal only until the first tip call after the tip changes or the process restarts. The age is taken after any read of the tip's header the call makes, so it is the age the tip has when the call answers.
- The writer cannot vouch that the served tip is the network's tip: its node is unreachable, the node reports that its peers show it behind the network, the node has a block above the served tip because the writer is behind it (catching up or restored from an old snapshot), the writer is starting or parked, or ingest control does not answer.

While the writer's node is reachable, reports itself in sync, and has no block above the served tip, the tip calls answer however old that tip is, and `estimatedHeight` tells wallets the chain is quiet. Go lightwalletd fails these calls only while its node is down, and keeps answering while its node is reachable but behind the network.

A node counts as behind the network when Zebra's `/ready` reports `syncing`, `insufficient peers`, or `no tip`, which come from its peers and its syncer. Zebra's other not-ready reports, `tip_age=…` and `lag=…`, and both reports of the JSON-RPC health fallback are computed from how old the node's tip is. A quiet chain raises them too, so they do not stop the node vouching, and a node that has stalled but keeps one peer, which reports only `tip_age=…`, looks the same as a quiet chain. On Testnet and Regtest, Zebra's `/ready` reports ready unless `enforce_on_test_networks` is set. Without a node health probe, only the node's reachability and its tip count.

With RocksDB, the process reads the writer's status from ingest control every `storage.secondary_catchup_interval_ms`, 1 second by default. A writer that reaches its node reports the node's committed tip there and reports none while the node is unreachable.

With PostgreSQL, the light-wallet reader probes its own node every `node.health.poll_interval_ms`. The same probe reads the node's committed tip and checks its health through `/ready` or the JSON-RPC fallback. A tip RPC alone cannot renew the reading while the node reports that it is behind its peers.

A reading vouches for 30 seconds or three reading intervals, whichever is longer. If readings fail, report no tip, or show the node behind its peers, the previous reading stops vouching after 5 seconds or two reading intervals, whichever is longer, up to one minute. A node that has never supplied an eligible reading cannot vouch during this delay.

Once the node reports a block above a tip, that tip keeps vouching for 10 seconds or three reading intervals, whichever is longer, while the reader catches up, and further blocks in that time do not shorten it. The tip calls answer again as soon as the node reports the served tip or a newer tip is served. A stale-tip refusal can occur while `/readyz` returns 200. `zinder_lightwalletd_stale_tip_refusals_total{method}` counts the refusals.

- The limit defaults to 25 minutes on every network. On a quiet Regtest chain, which mines on demand, the reachable node vouches for the tip.
- 0 turns the limit off, for a private deployment that wants its wallets to keep syncing through a long outage. Its wallets then build transactions that expire on arrival once the tip is about 50 minutes old. Any other value must be at least 5 minutes.
- Every wallet engine below except Zkool expires a transaction 40 blocks after the tip it was told, plus one, and 120 blocks from NU7: 50 minutes of target time either way. The default limit is half that window, so a wallet stops on the stale tip well before a transaction built on it would expire. Zkool sets the expiry from the tip it reads when it plans the transaction, so a lagging tip shortens the time the transaction stays valid. The Zkool row gives its exact rule. A Zkool FROST group account uses a fixed window instead, so the stale-tip limit does not bound its expiry the same way.

How each engine uses the tip calls:

| Engine | Reads `estimatedHeight` | When `GetLatestBlock` or `GetLightdInfo` fails | Transaction expiry |
| --- | --- | --- | --- |
| Slipstream, in the ZODL Android and iOS apps (`zodl-inc/slipstream` `245a2d2`, version 0.7.0) | Never. Slipstream has no production `GetLightdInfo` caller. | The follow loop probes the tip with `GetLatestBlock` after each mempool-stream close. It sleeps a jittered 10 to 30 seconds after a mempool-session error, and polls at that interval while mempool monitoring is off. Transport failures count toward the endpoint-unreachable state: after 5 combined probe and catch-up failures it reports the endpoint unreachable while it keeps polling. Whether a stale-tip `UNAVAILABLE` counts as a transport failure is unverified until a darkside run classifies it. When the host gives Slipstream alternate endpoints, it ranks them by tip, accepting any within 10 blocks of the highest, and then by sampled throughput. | Wallet tip plus 1 plus 40 blocks, or 120 from NU7. |
| ZODL Android and iOS wallet SDKs (`zodl-android-wallet-sdk` `ea01b96`, `zodl-swift-wallet-sdk` `0571cb4`) | Server ranking only. The Android SDK leaves out a server whose tip is 6 hours of target time or more behind its `estimatedHeight`. The Swift SDK leaves out one that is more than 6 hours behind. | Ranking leaves out a server whose tip calls fail. | Wallet tip plus 1 plus 40 blocks, or 120 from NU7. |
| Zcash Android SDK (`zcash/zcash-android-wallet-sdk` `a95780a`) | Server ranking only: a server whose `estimatedHeight` is 288 or more blocks above `blockHeight` is left out. | After 3 attempts the synchronizer reports `DISCONNECTED` and reconnects to the same server about every 5 seconds, without giving up. A failing `GetLightdInfo` at sync setup ends in a `ClassCastException` in `CompactBlockProcessor.verifySetup`, as it does against lightwalletd with its node down. | Rust backend default: tip plus 1 plus 40 blocks. |
| Vizor (`chainapsis/vizor-wallet` `daf75cbf`) | Never. | Retries after 2, 4, and 8 seconds, then shows "Network connection lost. We'll keep trying automatically." In Automatic mode it sets the server aside for a minute and switches; a custom endpoint retries every 10 seconds. A send fails while the tip call fails. Failing over for a stalled tip depends on the endpoint: an explicit preset is replaced when its tip gains fewer than 2 blocks in 5 minutes and a fallback is at least 2 blocks ahead, and Automatic mode makes the same check and reselects a server at least 2 blocks ahead. A custom endpoint never fails over. | Server tip plus 1 plus 40 blocks, or 120 from NU7. |
| Zingo (`zingolabs/zingolib` `846ae80`, pepper-sync) | Never. | Within a pass, it retries an error that arrives while it reads an open stream only when the error is `DEADLINE_EXCEEDED` or `Unexpected EOF decoding stream.`, as the block-range notes describe. A refusal with `UNAVAILABLE` is not retried there. It ends the sync pass with an error that zingolib classes as recoverable, as it does for `DEADLINE_EXCEEDED`, `CANCELLED`, `RESOURCE_EXHAUSTED`, and `ABORTED`, and the caller decides whether to start another pass. A failing `GetLightdInfo` stops a sync before it starts, because the protocol version gate reads it. | Wallet tip plus 1 plus 40 blocks, or 120 from NU7. |
| Zkool (`hhanh00/zkool2` `4ec0b5c`) | Never. The tip comes from `GetLatestBlock`. | The app polls the tip every 10 seconds on a fresh connection while a component listens, and passes an error to its listeners. | Planning tip plus 40 blocks before NU7, or 120 from NU7. A FROST group account instead uses a fixed 3,456-block window from the planning tip. |

### Waiting for a height just past the tip

Readers behind one hostname publish each block at slightly different times. Wallet traffic reaches readers by connection, but a client that opens a new connection, or a gateway that picks a reader for each call, can still send consecutive requests to different readers. A wallet can learn tip H+1 from one reader, or a forwarded node can advance to H+1, while a reader is still at H. Instead of failing at once, Zinder waits briefly for the height to arrive. For how this fits a multi-reader deployment, see [More than one reader on a host](../architecture/service-operations.md#more-than-one-reader-on-a-host).

These methods wait when they select a height:

- `GetBlock` and `GetBlockNullifiers`, by height or by height and hash.
- `GetBlockRange` and `GetBlockRangeNullifiers`, whether they stream stored frames or reconstructed blocks. A range waits on its higher end, whichever end the request names first.
- `GetTreeState` by height, in the serving modes that answer it: wallet and light-wallet serving.

In light-wallet serving, forwarded `GetAddressUtxos`, `GetAddressUtxosStream`, `GetTaddressBalance`, and `GetTaddressBalanceStream` calls also wait when the node answers at a tip height above the served tip. A waiting call drops any held forwarded-read permits first, waits up to the shorter of `lightwalletd.tip_wait_ms` and the request's remaining forwarded-read wait budget, then recaptures the served view and retries the node lookup at most once. Multi-page UTXO disagreement at the same tip and non-advancing forks fail at once without waiting.

A hash-only selector never waits and keeps its immediate `NOT_FOUND`. `GetLatestBlock`, `GetLightdInfo`, `GetLatestTreeState`, `SendTransaction`, the mempool methods, `GetTaddressTxids`, `GetTaddressTransactions`, wallet-serving transparent-address reads, `GetSubtreeRoots`, and native `ChainIndex` and `WalletIndex` reads never wait.

A request waits only when its height is above the visible tip by at most `lightwalletd.tip_wait_max_blocks` blocks (default 2). It waits up to `lightwalletd.tip_wait_ms` milliseconds (default 3000, and 0 turns the wait off). At most `lightwalletd.tip_wait_max_waiters` requests (default 256) wait at once, and a request that finds them all taken immediately returns `UNAVAILABLE` with [retry pushback](error-vocabulary.md#retry-pushback). [Configuration](configuration.md) lists the settings and their limits. Operators can raise the wait.

A waiting request wakes each time the reader publishes a new tip and checks the fresh tip, with no polling:

- When the height arrives, the method runs as if it had been there from the start.
- When the wait expires, block and tree-state methods answer with their usual status against the fresh tip: `OUT_OF_RANGE` with `block N is newer than latest block M` for block reads, and `INVALID_ARGUMENT` for `GetTreeState`. There is no new status or error reason for those methods. Forwarded UTXO and balance reads refuse with `UNAVAILABLE`, `SERVED_TIP_MISMATCH`, and `grpc-retry-pushback-ms: 1000` without calling the node again (and refuse the same way if the single retry still mismatches).
- When a publication moves the tip down so that the height is outside the window, the wait ends at once.
- When the reader adopts a different block at the awaited height, a request by height alone serves the local block. A request by height and hash gets the usual `NOT_FOUND` with `requested block hash does not match indexed block`.
- When shutdown begins, every wait ends at once.
- For a unary call with a shorter `grpc-timeout`, the [unary response budget](#rpc-wait-budgets) ends the wait early with `UNAVAILABLE` and retry pushback. A streaming request whose `grpc-timeout` expires before the response starts ends with `DEADLINE_EXCEEDED`.

A waiting request holds no reader generation, serving pair, forwarded-read slot, or block-range stream slot, so waiting requests never use the stream or forwarded-read slots below. [Metrics](metrics.md#zinder-lightwalletd) lists `zinder_lightwalletd_tip_wait_total`, `zinder_lightwalletd_tip_wait_duration_seconds`, and `zinder_lightwalletd_tip_waiters`.

### `GetBlock` and `GetBlockNullifiers`

A `BlockID` with a height reads that height. Zinder also accepts a 32-byte hash in internal byte order for these two methods. Height 0 with a hash selects the block by hash. Height 0 with an empty hash is an unspecified identifier and returns `INVALID_ARGUMENT`. A height above the visible tip returns `OUT_OF_RANGE` once the [tip wait](#waiting-for-a-height-just-past-the-tip) ends. A hash that is not in the best chain, or a hash that does not match the block at the given height, returns `NOT_FOUND`. A best-chain block whose compact block the store does not hold also returns `NOT_FOUND`, but with the [reason](error-vocabulary.md) `ARTIFACT_UNAVAILABLE`, where a hash that is not in the best chain carries `BLOCK_NOT_IN_BEST_CHAIN`.

`GetBlock` and `GetBlockNullifiers` support these lookups in both wallet and light-wallet serving.

Like Go lightwalletd v0.6.3, `GetBlockNullifiers` retains every stored transaction after clearing non-nullifier payloads. Transparent-only transactions, including a transparent-only coinbase, retain just `index`, `txid`, and `fee`. `GetBlockRangeNullifiers` selects transactions by shielded pool before clearing non-nullifier payloads. Both methods send a present `chainMetadata` submessage with all three commitment-tree sizes set to zero. Do not feed their output to a note scanner, which needs the real tree sizes from `GetBlock` or `GetBlockRange`. The nullifier methods serve spend detection only.

### `CompactTx.fee`

`CompactTx.fee` carries the [paid fee](../architecture/explorer-plane.md#fees)
in zatoshis when the fee is known during indexing and fits in a `uint32`.
Indexing uses only the transaction's own facts, so a version 7 transaction
uses its stated fee and earlier transactions that require previous output
values omit it. The fee follows the transaction in live and settled compact
blocks, including when pool filtering removes its transparent outputs.

Both an omitted fee and an exact zero fee decode as zero. In
`GetMempoolTx`, only version 7 transactions can carry a fee, from their
stated value.

Go lightwalletd v0.6.3 leaves `CompactTx.fee` unset for every transaction. A client that reads the field from it always sees zero, so a nonzero fee from Zinder is extra information, not a conflict.

`CompactTx.vout` lists only a transaction's script outputs, and `CompactTx.vin` only its script inputs. Version 7 post-quantum inputs and outputs appear in `CompactTx.pqVin` and `CompactTx.pqVout`, with `CompactPqTxOut.index` continuing at `n + j` after the transaction's `n` script outputs even when `vout` is filtered out.

### `CompactTx` field 10

`lightwallet-protocol` `v0.7.0` assigns `CompactTx` field 10 to `pqVin`. Zkool's ZSA build already uses field 10 for [`issuances`](https://github.com/hhanh00/zkool2/blob/4ec0b5cb35ec60aac3c96550c79d9e2f01c4b55a/protos/compact_formats.proto#L48). It decodes each post-quantum input as an issuance with an empty issuer key, and its scanner then [stops with an invalid issuer key error](https://github.com/hhanh00/zkool2/blob/4ec0b5cb35ec60aac3c96550c79d9e2f01c4b55a/rust/src/warp/sync/shielded.rs#L336-L337), so that build cannot sync past a block whose compact data includes `pqVin`. Zinder writes field 10 only for version 7 transactions with post-quantum inputs, so the conflict arises from NU8 activation, at block 3,685,000 on Mainnet and 4,726,000 on Testnet. Zkool `v6.40.0` (`9f1a93b52d`, [`protos/compact_formats.proto#L49-L52`](https://github.com/hhanh00/zkool2/blob/9f1a93b52d8f70695072739031fbd28ae9f0ec44/protos/compact_formats.proto#L49-L52)) resolved the conflict by keeping field 10 as undecoded `bytes` and skipping it on non-ZSA chains, so the sync failure affects only older ZSA builds such as `4ec0b5c`.

### `GetBlockRange` and `GetBlockRangeNullifiers`

`GetBlockRange` applies the requested `poolTypes` to every transaction and omits any transaction left with no spends, outputs, actions, script inputs/outputs, or post-quantum inputs/outputs, as `lightwallet-protocol` v0.7.0 specifies. With no `poolTypes`, it returns the shielded pools, so a transparent-only or post-quantum-only transaction is absent unless the request names the matching transparent pool. Each remaining transaction keeps its block position in `CompactTx.index`, so a gap marks an omitted transaction. A range with start above end is sent in descending order.

`GetBlockRangeNullifiers` returns nullifiers for the shielded pools listed in `poolTypes`. It removes `TRANSPARENT` and `PQ_TRANSPARENT` first. If the list is then empty, it selects all shielded pools.

Both serving modes answer every non-transparent `GetBlockRange` pool selection and every `GetBlockRangeNullifiers` pool selection directly from `zinder-store`'s canonical `ZSHRNG01` settled segments and `live_tail_block` (`ZSLVTL01`) column family via `encoded_compact_block_range_up_to`. Default shielded and nullifier selections, and `SAPLING`-and-`ORCHARD` selections whose highest requested height is proven below Ironwood activation on the admitted schedule, serve the stored frames directly without protobuf decoding or re-encoding; all other non-transparent pool subsets project protobuf wire fields from the authenticated stored frame (`Slab 1` for Sapling-omitting nullifier subsets, `Slab 0` otherwise) while sharing the same 16-read encoded-range concurrency limit, chunk sizing, 512 KiB slab allocation cap, and uncompressed 8 KiB / 32 KiB gRPC batching. `GetBlockRange` requests that include `TRANSPARENT` or `PQ_TRANSPARENT` splice Tag-1 supplements from `ZSTSUP01` or `ZSLVTL01` onto the shielded wire frames under the same chunk budget, emitting only the selected transparent fields (omitting script bytes when only `PQ_TRANSPARENT` is requested) while preserving shared `n + j` outpoint indices.

For both range methods, repeated pool values select a pool once. As `lightwallet-protocol` v0.7.0 specifies and lightwalletd v0.7.0 does, every entry in `poolTypes` is validated first and any value outside `{1, 2, 3, 4, 5}` (including `POOL_TYPE_INVALID` (0) and unrecognized numeric values) fails with `INVALID_ARGUMENT`. With `PoolType::PQ_TRANSPARENT` (5), `GetBlockRange` serves `pqVin`, `pqVout`, and post-quantum-only transactions, while `GetBlockRangeNullifiers` ignores the value. `GetBlock` always includes `pqVin` and `pqVout`. These fields are empty on a chain without NU8.

A Sapling-only request includes transactions with Sapling outputs even when they have no Sapling spends. For those transactions, the response contains only the transaction’s position in the block, its ID, and its fee.

Vizor requests only Ironwood nullifiers when it scans for Gift Card spends. Its ordinary wallet sync uses `GetBlockRange`, as does Slipstream in the ZODL 8.1.0 wallet SDKs. [Vizor Gift Card request](https://github.com/chainapsis/vizor-wallet/blob/daf75cbf22dfb27ef82336309eee3000b0692f37/rust/src/wallet/sync_engine/lwd.rs#L1813-L1837) · [Vizor sync request](https://github.com/chainapsis/vizor-wallet/blob/daf75cbf22dfb27ef82336309eee3000b0692f37/rust/src/wallet/sync_engine/lwd.rs#L1052-L1068) · [Slipstream sync request](https://github.com/zodl-inc/slipstream/blob/245a2d2aa1f2bcd5d932d992eff759ad8efaf248/core/src/fetch.rs#L1125-L1145)

These outcomes fail the call before any block is sent:

| Condition | Status |
| --- | --- |
| Missing bound or height above `uint32` | `INVALID_ARGUMENT` |
| No block-range stream slot returned within 10 seconds, or the queue for one is full | `UNAVAILABLE` |
| An admitted request includes `POOL_TYPE_INVALID` (0) or an unrecognized numeric value outside `{1, 2, 3, 4, 5}` | `INVALID_ARGUMENT` |
| Higher bound above the visible tip, once the [tip wait](#waiting-for-a-height-just-past-the-tip) ends | `OUT_OF_RANGE` |
| One of the first 1,000 heights the stream would send is outside retained history, including height 0 | `NOT_FOUND` |
| A block missing inside retained history, where the read of the first chunk reaches it | `UNAVAILABLE` |
| A stored block of the first chunk that is corrupt or fails wire integrity checks | `DATA_LOSS` |

The tip wait happens before the first header is sent and before the request takes a stream slot, so a stream never sends a prefix and then waits. The longest delay before a range response's headers is the tip wait plus the 10-second slot wait below.

Once a stream has started, a client can rely on the following:

1. **Order and coverage.** Blocks arrive at consecutive heights in the requested direction. A stream that ends `OK` sent every requested height exactly once.
2. **Every link holds.** Ascending, each block's `prevHash` equals the hash of the block sent before it. Descending, each block's hash equals the `prevHash` of the block sent before it.
3. **One chain as read.** An ascending stream that crosses a reorg above its last sent block continues on the new branch. A descending stream continues on the chain it started on. An `OK` stream does not promise its blocks are still the best chain on arrival.
4. **Reorg ending.** A stream ends with `ABORTED` when a reorg replaces a block it already linked to (ascending) or the next height it must send (descending), as lightwalletd v0.5.5 and later do. It ends with `OUT_OF_RANGE` when a reorg leaves the tip below a height it still must send. To recover, request again from the height the wallet needs.
5. **Settlement.** History at or below the settled tip is final for this server. With the default window, clients can receive replacement blocks from reorgs of 101 through 1,000 blocks above that boundary.
6. **Other mid-stream endings.** A storage failure, including a block missing inside retained history that only a later read reaches, ends the stream with `UNAVAILABLE`. A chunk with a stored block that a lightwalletd message cannot carry ends it with `DATA_LOSS`, before any block of that chunk is sent. A descending range that runs below retained history ends it with `NOT_FOUND`. In wallet serving, a reorg that lowers the tip during a chunk read ends the pre-encoded range path with `OUT_OF_RANGE`; the non-encoded fallback path can still end it with `NOT_FOUND`.
7. **No time limit.** Elapsed time and new blocks never end a stream. Shutdown and unanswered keepalive pings do, and so does the send-stall deadline. The deadline falls once one piece of the stream has waited 60 seconds to go out: for the wallet's window to cover everything queued ahead of it plus one byte, which in the worst case takes a whole piece, 64 KiB, of new window, or for the server to write out the data ahead of it on a slow connection or one shared with other busy streams. Slow reading ends a stream only this way. The deadline also applies to a finished stream whose last blocks still wait to go out. At that deadline the stream's work stops, its range-stream slot returns once a read already in flight finishes, and the server resets its HTTP/2 stream. The server discards the data it holds for the stream the next time it writes to the connection. A wallet that reads again receives the blocks that reached it, then the reset: clients built on grpc-go, grpc-java, and tonic with its `server` feature report `CANCELLED`, and gRPC Swift on SwiftNIO reports `UNAVAILABLE`. Other clients, or a proxy in front of Zinder, may report it differently. To recover, request again from the height the wallet needs ([Public gRPC listeners](configuration.md#public-grpc-listeners)).

A proxy that terminates HTTP/2 answers client keepalive pings itself, so its ping policy decides whether a long stream survives. See [Allow client pings through the proxy](../runbooks/exposing-over-tls.md#allow-client-pings-through-the-proxy).

Wallets using librustzcash can stall when a reorg goes deeper than their 100-block checkpoint window. A supported reorg can also remove a mature transparent coinbase output from UTXO and balance answers because coinbase maturity is 100 blocks. [librustzcash #3035](https://github.com/zcash/librustzcash/issues/3035) · [ZIP 218](https://zips.z.cash/zip-0218#block-count-based-constants)

Ingest parks when a reorg exceeds its configured window. Operators see the readiness cause `reorg_window_exceeded` and the native stream reason `REORG_WINDOW_EXCEEDED`. [Readiness](readiness.md) · [Error vocabulary](error-vocabulary.md#reasons)

A chunk holds at most 1,000 blocks and at most 2 MiB of stored compact blocks, counted before pool filtering; a single larger block forms its own chunk. The first chunk holds at most 256 KiB, so the stream opens after a small read. A thousand blocks of up to 262 stored bytes each fit in it, so a request for such small blocks is read in one chunk, and a denser range opens after its first few blocks.

The read of the first chunk checks all of the first 1,000 heights against retained history. It reaches the blocks of the first chunk and, unless that chunk holds all of those heights or at least 256 KiB, the block after it, which the read looks at to learn that it does not fit. A first chunk holds that much when its blocks fill exactly 256 KiB or when it holds a single larger block. It converts only the blocks of the first chunk. That is why the table above covers retained history for the first 1,000 heights, a missing block only where the first read reaches it, and an unconvertible block only in the first chunk. Past them, these end the stream as item 6 describes.

Each later read is offered up to 1,000 heights from the next height to send, so every chunk can fill its 2 MiB. A read checks every height it is offered against retained history before it keeps any. When a read finds a height outside retained history while heights an earlier read checked are unsent, the server reads those heights alone, so the stream sends every height a read has checked before it ends with `NOT_FOUND`.

The adapter holds at most two chunks of a stream: the one it is handing to the gRPC server and the next, which it reads meanwhile. It reads a third only once the gRPC server has taken every block of the first. The gRPC server takes blocks while the connection can send them, so encoded blocks the wallet has not received can also wait in the server's send buffers and the connection's HTTP/2 flow-control window. A waiting stream holds no chain epoch, so a slow client never delays new blocks. When the client goes away, the server finishes the read in flight and starts no other.

`lightwalletd.max_concurrent_block_range_streams` (`ZINDER_LIGHTWALLETD__MAX_CONCURRENT_BLOCK_RANGE_STREAMS`) limits how many `GetBlockRange` and `GetBlockRangeNullifiers` streams the process serves at once. It defaults to 100 and accepts 1 to 65,536.

- A stream holds its slot from validation until it ends (after yielding its last message or a terminal error and finishing any chunk read in flight), fails, or is cancelled. In each case the slot returns before the transport drops the response body.
- A valid request past the limit waits for a slot, first come first served, for up to 10 seconds, and reads nothing while it waits. If no slot returns in time, it fails with `UNAVAILABLE`. lightwalletd waits and fails the same way.
- At most three times as many requests wait as the limit has slots, 300 by default (holding no chunk buffers while queued). A request that finds the queue full fails with `UNAVAILABLE` at once. A client that cancels, disconnects, or reaches its deadline while it waits gives up its place.
- Retry depends on the client. The Zcash Android SDK (`zcash/zcash-android-wallet-sdk` `a95780a`) retries a failed block-range request after a short backoff. Slipstream (`zodl-inc/slipstream` `245a2d2`) retries transient and endpoint-unreachable failures and returns other errors at once. Vizor (`chainapsis/vizor-wallet` `daf75cbf`) retries a quickly failing queued batch after 1 and 4 seconds, and separately retries a failed sync pass after 2, 4, and 8 seconds. Which path an admission `UNAVAILABLE` takes in each client is unverified. Repeated refusals can still end a sync attempt.
- zingolib (`zingolabs/zingolib` `846ae80`, pepper-sync) resumes a stream after an error that arrives while it reads an open stream, 3 seconds later, only when the error is `DEADLINE_EXCEEDED` or the message `Unexpected EOF decoding stream.`. `GetSubtreeRoots` and `GetTaddressTxids` allow 3 such retries. A block-range or nullifier-range scan resumes from the next unfetched height with no retry counter, but fails if the reopened stream's first message errors. An error that opens a stream returns at once. A refusal with `UNAVAILABLE`, such as an admission refusal, is not resumed on any of these paths. It ends the sync pass with the error classes the [Stale tip](#stale-tip) table describes.
- `zinder_lightwalletd_block_range_streams_open` reports open streams, `zinder_lightwalletd_block_range_slot_wait_duration_seconds` how long requests waited, and `zinder_lightwalletd_block_range_stream_refusals_total` the refusals, as [Metrics](metrics.md#zinder-lightwalletd) lists.
- The public listener applies [per-client block-range admission](configuration.md#wallet-block-range-admission) before a call can enter this queue. It counts both range methods against the same quota.

Budget about four to six streams per restoring Slipstream wallet. The default 100 active slots fit about 25 concurrent restores at four streams each, or 16 at six each. For Zkool, budget up to 16 active streams per restoring wallet and allow at least 16 calls per client when the proxy supplies a bare IP or you use the `subnet` key. Those keys can also group multiple wallets into one quota. See [Wallet block-range admission](configuration.md#wallet-block-range-admission).

With the default of 100 active slots and 300 queued waiters, a listener admits up to 400 concurrent block-range calls (100 active plus 300 queued) without immediate `waiters_full` refusals while limiting chunk production to 100 active streams. That 400-call figure is admission capacity rather than a throughput guarantee: queued requests still fail with `UNAVAILABLE` (`wait_timeout`) if they wait longer than the 10-second admission timeout while the 100 active slots stay occupied. For public endpoints with sustained higher concurrency or rising `zinder_lightwalletd_block_range_slot_wait_duration_seconds` or `zinder_lightwalletd_block_range_stream_refusals_total`, raise `lightwalletd.max_concurrent_block_range_streams` (for example to 200) within available container memory, or scale out horizontally behind a load balancer. For a public Mainnet endpoint, size the container memory limit for concurrent settled-segment scans. See [Size your host](../runbooks/deploying.md#step-3-size-your-host).

A stalled stream keeps its range-stream slot until the server ends it at the send-stall deadline, unless its server side has already finished. Data the server still holds for finished streams counts against the per-connection bound in [Public gRPC listeners](configuration.md#public-grpc-listeners), not this limit, so this limit does not bound that data across the process. Other memory a stream uses beyond its stored bytes has no enforced maximum and has not been measured. Size the limit to the memory left after the block caches in [Storage backend](../architecture/storage-backend.md), and watch container memory while `zinder_lightwalletd_block_range_streams_open` is near it. lightwalletd v0.6.3 limits block-range requests with `--max-concurrent-blockrange`, 200 by default.

#### Canonical settled segments and live-tail wire streaming

[Message compression](integration-surfaces.md#what-every-client-must-handle) is optional. Range responses use the direct path described below unless the operator enables [response compression](configuration.md#response-compression) and the client accepts an enabled encoding. A client that merely advertises `gzip` keeps the direct path on a default listener. A full block-range admission queue or an expired admission wait returns `UNAVAILABLE` with [retry pushback](error-vocabulary.md#retry-pushback).

Both serving modes answer every non-transparent `GetBlockRange` pool selection and every `GetBlockRangeNullifiers` pool selection directly from `zinder-store`'s canonical `ZSHRNG01` settled segments and `live_tail_block` (`ZSLVTL01`) column family via `encoded_compact_block_range_up_to`.

`CompactTxStreamer` returns exactly the first 52 bytes of each compact Sapling, Orchard, and Ironwood `ciphertext`. Each `nf`, `cmu`, `nullifier`, `cmx`, and `ephemeralKey` is exactly 32 bytes when present. These widths apply across NU6.3 and NU7 and are independent of the stored artifact schema ([ADR-0014, decision 8](../adrs/0014-consumer-neutral-wallet-data-plane.md#decision)). Nullifier-only requests omit ciphertexts, commitments, and ephemeral keys.

Canonical `ZSHRNG01` settled segments store immutable pre-encoded `DEFAULT_RANGE` lightwalletd `CompactBlock` frames in a single payload section (`Slab 0`). Each segment records its artifact schema version and an 80-byte per-block row index with a `PoolPresenceMask` that distinguishes Sapling spends from Sapling outputs. `live_tail_block` (`ZSLVTL01`) likewise stores each unsettled block's pre-encoded `DEFAULT_RANGE` shielded `CompactBlock` wire frame, `PoolPresenceMask`, and optional supplement/facts sections. Uncompressed `DEFAULT_RANGE` requests, and `SAPLING`-plus-`ORCHARD` selections whose highest requested height sits below Ironwood activation, stream the stored wire frames directly without protobuf decoding; `GetBlockRangeNullifiers` skips `Slab 0` completely on unmatched/empty blocks using `PoolPresenceMask` (synthesizing empty nullifier frames) and projects nullifiers on the fly for active blocks, while narrowed non-transparent pool subsets project protobuf wire fields over the authenticated slab or live-tail frame. `GetBlockRange` requests that include `TRANSPARENT` or `PQ_TRANSPARENT` splice `ZSTSUP01` supplements or `ZSLVTL01` live-tail supplements onto projected wire frames under the normal chunk byte budget.

Each chunk is read at the current canonical view and joins contiguous chunks by `(height, block_hash, previous_block_hash)` linkage (`ABORTED` on reorg discontinuity, `OUT_OF_RANGE` if the tip falls below remaining heights). Up to 16 direct encoded-range chunk reads can run at once in each compatibility process; the `reader_wait` stage of [`zinder_lightwalletd_block_range_stage_duration_seconds`](metrics.md#zinder-lightwalletd) shows how long chunks queue for one of them. As active streams increase, the per-chunk native-byte target falls from 2 MiB toward 512 KiB, using `(16 * 2 MiB) / active streams` between those limits. The caller's offered budget can be smaller. The 512 KiB floor exceeds the 32 MiB scaling target above 64 active streams. At 100 active streams the new chunks target 50 MiB in total, and at 200 they target 100 MiB.

Each stream can hold two chunks, one being sent and one being read or queued. After a read permit returns, the stream can still retain its chunk. At a steady 100 active streams, two chunks per stream can account for 100 MiB of native-byte targets. For changing demand, allow for two 2 MiB chunk targets per active slot because existing chunks keep their original budgets. Budget separately for the single-oversized-block exception, decoding and framing allocations, and HTTP/2 buffers. On uncompressed streams, `EncodedBlockBatcher` coalesces short messages (`< 32 KiB`) into an `8 KiB` opening wire batch and `32 KiB` subsequent batches within a `512 KiB` slab allocation cap, while larger frames pass through directly without copying into tonic's encode buffer.

Gzip and zstd range responses skip `EncodedBlockBatcher` and send tonic's
encoder chunks. The encoder flushes what it holds each time the producer
pauses, so compressed DATA frame sizes depend on producer timing and on the
compressed message sizes, and have no batch floor. h2 0.4.16 through 0.4.18
default to a 25,600-byte budget for small DATA frames whatever the window
size, so clients on those versions should request identity encoding for long
ranges.

When a range's producer pauses, the listener sends the last byte of a held
batch over 4 KiB as a DATA frame of its own, so that it can wait for HTTP/2 to
encode the data ahead of that byte (see
[Public gRPC listeners](configuration.md#public-grpc-listeners)).
Every h2 release with the small-frame guard credits the larger frame before
that byte against the budget, so on a connection carrying one range, these
1-byte frames cannot accumulate however long the client leaves them unread.
The budget covers the whole connection, so concurrent streams can each have
one byte charged at the same time.

The [slow-reader tests](../runbooks/testing.md#check-slow-lightwalletd-range-readers)
stream 10,000 sparse blocks to a client that lets h2 buffer the range before
it reads each block. Every 100th block carries one small transaction, and the
rest are empty. Every case must end
with `OK`, deliver every block in order, and leave the connection open for
another call. On identity responses, a case also fails if more than 100 DATA
frames are under 256 bytes.

| h2 client | Identity | Gzip | Zstd | Evidence status |
|---|---|---|---|---|
| 0.4.15, 0.4.16, 0.4.18, and 0.4.20 | Completes | Completes | Not tested | Historical certification across earlier `h2` small-frame-guard releases |
| 0.4.21, with the default budget and a 25,600-byte budget | Completes | Completes | Completes | Continuous workspace regression (`sparse_range_completes_for_slow_h2_clients`) |

`PublicGrpcServer` sets a `1 MiB` HTTP/2 send buffer per stream and sends pieces of at most `64 KiB` under the send-stall deadline. Dropping the call or response stream sets the cancellation flag shared with the active encoded read. Blocking segment and live-tail reads check that flag at cooperative cancellation points. The reader permit stays occupied until the read finishes.

Every `ZSHRNG01` segment read validates frame lengths and authenticates each payload. It checks the payload's SHA-256 digest, or, when kernel `fs-verity` protects a file whose payloads an admission already checked, relies on the kernel's verification of every page it reads. [Storage backend](../architecture/storage-backend.md#external-settled-segments-and-cache) lists the checks for each case. A corrupt frame, a digest mismatch, or a page the kernel refuses ends the affected stream with `DATA_LOSS`.

### `GetTreeState` and `GetLatestTreeState`

`GetTreeState` answers retained heights at or after Sapling activation from Zinder's store. For a retained block before activation, it returns `INVALID_ARGUMENT` with `GetTreeState: z_gettreestate did not return treestate` for either selector. The parity suite compares Zinder with the pinned Go lightwalletd for both selectors at Sapling activation minus one on the same Zebra Regtest chain. [Reference handler](https://github.com/zcash/lightwalletd/blob/v0.6.3/frontend/service.go#L486-L489)

Native `ChainIndex` tree-state reads return pre-activation states with inactive pools absent.

The lightwalletd API does not include a history proof. Enabling
`storage.light_client_proofs` leaves `CompactBlock.header` empty and preserves
the compatibility response. To check a frontier against an independently
trusted block, use the [native tree-state verification API](../architecture/wallet-data-plane.md#verify-a-historical-tree-state).

A positive `height` takes precedence and ignores `hash`, as in Go lightwalletd. A request with both fields therefore returns the tree state at that height on the current chain, even when `hash` names a block that a reorg displaced. An empty hash at height zero is an unspecified selector and returns `INVALID_ARGUMENT`. The genesis hash returns the pre-Sapling error even when retained history starts at a later checkpoint. With `height = 0`, send the 32 bytes obtained by hex-decoding `TreeState.hash` in RPC byte order. A wallet starting from `CompactBlock.prevHash` reverses those bytes once to request the predecessor’s tree state. A hash outside the best chain and a height above the visible tip, once the [tip wait](#waiting-for-a-height-just-past-the-tip) ends, both return `INVALID_ARGUMENT`, matching lightwalletd's status for a failed `z_gettreestate` lookup. A refused rebuild returns `UNAVAILABLE`. Other height lookup statuses follow [Wallet data plane](../architecture/wallet-data-plane.md#tree-states-and-subtree-roots).

A tree-state read whose pinned epoch becomes unavailable returns `UNAVAILABLE` with `SERVED_TIP_MISMATCH`. Retry on the same server after the [retry pushback](error-vocabulary.md#retry-pushback) delay.

The lightwalletd protocol has no epoch to pin, so each call answers from the chain current when it runs. To bind a tree state to a block you already hold, request it by hash alone, with `height = 0`. A hash that a reorg displaced then fails instead of returning another block's tree state. Otherwise, check that the returned `TreeState.hash` and `TreeState.height` match that block. Link consecutive compact blocks through `hash` and `prevHash` to detect a reorg between calls. Native clients can pin all of these reads to one epoch, as [Wallet data plane](../architecture/wallet-data-plane.md#reads-at-one-height-during-a-reorg) describes.

Zinder bounds concurrent tree-state rebuilds, where lightwalletd has no rebuild limit. A rebuild that cannot get a slot within the [RPC wait budgets](#rpc-wait-budgets) fails with `UNAVAILABLE`. It fails at once when every waiting place is taken. `lightwalletd.tree_state_replay_waiters_per_slot` (`ZINDER_LIGHTWALLETD__TREE_STATE_REPLAY_WAITERS_PER_SLOT`, 1 to 256, 64 by default) sets the waiting places per slot. Native `TreeStateAtHeight` refuses the same rebuild with `RESOURCE_EXHAUSTED` and `TREE_STATE_REPLAY_LIMIT_REACHED`. `GetLatestTreeState` returns the newest stored checkpoint at or below the visible tip. On RocksDB storage, a reader generation reads that checkpoint once and reuses the answer until a new reader replaces it. On PostgreSQL storage, every call reads the checkpoint and checks the pinned tip. The method returns `INVALID_ARGUMENT` when the checkpoint precedes Sapling activation.

### `GetSubtreeRoots`

With `maxEntries = 0`, Zinder streams every root from `startIndex` to the last completed subtree, as lightwalletd does. A positive `maxEntries` streams that many roots, or fewer when the store holds fewer. Zinder honors the full `uint32` range of `maxEntries`, where lightwalletd with Zebra rejects a value above 65,535 with `INVALID_ARGUMENT`, and native `SubtreeRoots` has its own cap. Zinder reads the roots in pages of at most 1,000.

Both serving modes can continue from a newer view after an append or epoch retirement. Before reading from a newer view, Zinder verifies that the opening tip's height and hash still identify a block in that view's best chain. The stream stays bounded by the opening tip's completed subtree count. A replacement that removes the opening tip ends the stream with `UNAVAILABLE`. Once the stream has sent its last requested root, it ends with `OK` without another read.

To retry after `UNAVAILABLE`, restart from the original `startIndex`, or resume after a root whose `completingBlockHash` the wallet has verified on the new chain. A reorg that replaced the last delivered root's completing block also replaces the root. Resuming at the next index without checking the completing block can skip that replacement and combine roots from two forks.

Light-wallet serving requires every completed root from index zero in each pool at admission. Every deployment preset also requires block history from height 1, as [ADR-0014](../adrs/0014-consumer-neutral-wallet-data-plane.md) decision 3 requires of wallet serving. Only wallet serving configured without a preset can open a checkpointed pair with retained-range coverage, and such a deployment is not wallet-facing ([history requirements](../runbooks/deploying.md#history-from-block-1)). A request for a root completed before the retained block history returns `NOT_FOUND` with `ARTIFACT_UNAVAILABLE` if the store lacks that root. A complete-prefix build also serves those earlier roots. See [Schema admission](../architecture/storage-backend.md#schema-admission). `completingBlockHash` is in RPC byte order.

### `GetTransaction`

The request must carry a transaction id; an empty hash is `INVALID_ARGUMENT`. Zinder reads the canonical chain first. On a miss, it asks the writer's live mempool, for up to 8 seconds within the [unary response budget](#rpc-wait-budgets), and never calls the node. On the `rocksdb` topology the mempool answers through ingest control; on the `postgres` topology the reader reads it from PostgreSQL.

- A pending transaction is returned at height 0, the protocol's "in the mempool" marker, as lightwalletd returns it from Zebra.
- A transaction in neither place is `NOT_FOUND` only when the writer answered at the same chain epoch as the canonical read.
- On a store whose history starts at a checkpoint, a mempool miss is `FAILED_PRECONDITION` with `CANONICAL_HISTORY_UNAVAILABLE`, because the transaction may be mined below the checkpoint.
- A failed mempool read is `UNAVAILABLE` because the transaction may be pending. A timeout also carries retry pushback.

After a search of complete canonical history misses, a mempool miss at a newer writer epoch makes the reader wait for a publication at or beyond that epoch. The reader then re-reads its canonical view once. If it finds the transaction, the reply carries the exact mined height. If it searches the writer's exact epoch and still misses, it returns `NOT_FOUND` from the two matching results. The wait and re-read share a budget of up to `lightwalletd.tip_wait_ms` (default 3,000 ms), capped at 3 seconds. It uses the time left in the same [unary response budget](#rpc-wait-budgets) after the initial reads, with up to 50 ms reserved for the handler to return the retry status before the listener's cutoff. A client `grpc-timeout` can shorten the budget. Setting `lightwalletd.tip_wait_ms` to 0 disables this recovery. Transaction lookups share the `lightwalletd.tip_wait_max_waiters` capacity.

If the epoch mismatch remains unresolved, the reader returns `UNAVAILABLE` with [retry pushback](error-vocabulary.md#retry-pushback) in `grpc-retry-pushback-ms` and the message text `retry with a fresh snapshot`. This includes an expired wait, a full waiter pool, and a miss from an older writer epoch. [Metrics](metrics.md#zinder-lightwalletd) lists the refusal counter.

Wallet SDKs treat height 0 as pending and `NOT_FOUND` as an unknown id, so a just-broadcast transaction reads as pending.

Light-wallet serving uses the admitted store's persisted retention. A missing body in a store that retains transaction bodies returns `NOT_FOUND` with `ARTIFACT_UNAVAILABLE`. If the store omits transaction bodies, Zinder looks up the transaction's canonical location and reads the body as [Verified transaction bytes](#verified-transaction-bytes) describes. A digest mismatch returns `DATA_LOSS`. A transaction absent from the captured canonical view goes through the same mempool lookup with no node call, whatever the store retains, so a pending transaction or an absence still answers while the node is down. A recovery read reports absence from the fresh canonical view without calling the node.

In wallet and light-wallet serving, an initial lookup or recovery read that finds the canonical location and then runs out of time reading the forwarded body returns `TRANSACTION_BODY_UNAVAILABLE` with retry pushback.

Forwarded lookups wait for a slot as [Admission](#admission) describes. Reads of retained transaction bodies use the local path.

When the PostgreSQL writer publishes a new tip, it wakes an idle JSON-RPC mempool poll to refresh the snapshot. The lookup can still wait for hydration and certification to finish. Mempool lookups can wait for certification for five seconds after the latest of writer acquisition, certification withdrawal, or visible tip publication. PostgreSQL records these times when it updates the store. Replica replay delay counts toward the window. Further withdrawals while the snapshot is uncertified leave the timestamp in place. The reader shares certification polls across concurrent requests and checks again at the end of the window. If the writer is still uncertified, the lookup returns `UNAVAILABLE`. The wait counts toward the unary deadline.

### `SendTransaction`

Wallet serving uses the native `BroadcastTransaction` path, including endpoint verification on first contact, failover across `[node_fallbacks.N]`, and the 16 MiB in-flight byte budget. A wallet listener without `[node]` returns `FAILED_PRECONDITION` with `ENDPOINT_CAPABILITY_UNAVAILABLE`. See [Wallet data plane](../architecture/wallet-data-plane.md).

Light-wallet serving uses the same byte budget and sends through its one configured node after verification against the current reader. If the served chain view keeps changing during verification, the send fails before Zinder sends anything, with `UNAVAILABLE`, reason `SERVED_VIEW_CHANGED`, and `grpc-retry-pushback-ms: 250`. Resending after that delay is safe. When a node outage or timeout prevents a reply, `SendTransaction` returns `UNAVAILABLE` with `NODE_UNAVAILABLE` and [retry pushback](error-vocabulary.md#retry-pushback). A timeout can follow a send that reached the node, so the node may already hold the transaction. Zinder has no queue for later submission.

The transaction bytes in `RawTransaction.data` go to the node unchanged. Zinder ignores `RawTransaction.height`, including when a wallet sets it to an expiry height above the tip. The node validates the expiry encoded in the transaction bytes.

Zinder maps the typed outcome to `SendResponse` as shown below. For invalid encoding, rejected, and unknown outcomes, the node's code takes precedence over the default in the table.

| Outcome | `errorCode` | `errorMessage` |
| --- | --- | --- |
| Accepted | 0 | Display-order transaction id hex |
| Invalid encoding | -22 | Node message |
| Rejected | -26 | Node message |
| Duplicate | -27 | Node message |
| Queued | -25 | Node message |
| Unknown | -1 | Node message |

When an earlier endpoint was unreachable, a later duplicate or queued answer returns `errorCode` 0 with the transaction id, because the unreachable endpoint may have accepted the transaction.

Code -27 covers both a duplicate already in the mempool and one already mined, so only `errorMessage` tells them apart. When no node answers, the call fails with `UNAVAILABLE` and returns no `SendResponse`, so a client reads the gRPC status and not `errorCode`. The ZODL OHTTP gateway (`zodl-ohttp` `ecf9134`, `gateway/src/send_outcome.rs:17-40,108-171`) classifies a `SendResponse` from its code and message text, and counts a re-broadcast of a mined or mempool transaction as benign.

The [NU7 broadcast burst](../runbooks/testing.md#nu7-broadcast-burst) test sends 12 first transactions to each serving mode on Regtest, then replays them from up to 128 concurrent clients. It runs on the production gRPC listener with its default receive limits, under which a `SendTransaction` request of 16 KiB or less takes no receive slot while the slot-free budget covers it. It requires no byte-budget refusals, and it resends any request the listener refuses for lack of a receive slot after the advertised pushback. Its transactions are small transparent v6 spends over loopback, so the result describes that workload and not Orchard-to-Ironwood migration traffic.

### `GetStandardFee`

`GetStandardFee` returns the ZIP 317 marginal fee per logical action and the estimator version, both as the node's `getstandardfee` RPC reports them. An omitted estimator version is `0`. Zinder does not compute a fee itself, and it does not pass on a zero fee, which a node that follows ZIP 317 never reports.

A PostgreSQL reader can return the writer-published fee for its served tip under [ADR-0004](../adrs/0004-storage-and-deployment-topologies.md#decision). When the publication is unavailable, the reader uses the live node path. For a live fee read, wallet serving uses the same verified endpoints and failover order as `SendTransaction`. It moves to the next endpoint when one is unreachable or lacks the RPC, without changing the preferred broadcast endpoint. Light-wallet serving verifies its single node against the captured canonical view and asks that node for the fee.

| Situation | Status |
| --- | --- |
| A verified node answers with a fee | The fee and estimator version |
| A verified node answers with a zero fee, or with a reply that is not a JSON object with a fee and estimator version, such as an array of the two numbers | `INTERNAL` |
| No endpoint is verified yet, an endpoint is still awaiting verification and none answered, or every verified endpoint is unreachable or answers with an error other than method-not-found | `UNAVAILABLE` |
| Every endpoint that can still be admitted is verified and lacks `getstandardfee`, or `[node]` is not set | `UNIMPLEMENTED` |

An unreachable endpoint, or one still awaiting verification, takes precedence over one that lacks the method, so an outage is not reported as a permanent absence. A zero fee or a reply of another shape is a node bug, not an outage, so it ends the call with `INTERNAL` without asking the next endpoint, as Go lightwalletd answers it.

A node prices the next block under [ZIP 2009](https://zips.z.cash/zip-2009).
[Explorer fees](../architecture/explorer-plane.md#fees) lists the Mainnet
and Testnet reduction heights. ZIP 2009 leaves Regtest unspecified, and
wallets such as zingolib use the lower fee from NU7 there. Zinder
forwards the node's value, so the estimate is as current as the node.

| Certified runtime | Reported fee, with estimator version 0 |
| --- | --- |
| Zebra 8.0.1 | Mainnet: 5,000 before block 3,590,000 and 1,000 from it. Testnet and Regtest: 1,000 at every height. |
| Zakura 1.10.2 | 1,000 at every height on every network. |

Both runtimes report Revision 2 on a Regtest chain below NU7, where zingolib's Regtest schedule gives 5,000. The live NU7 test records that as a known divergence, requires 1,000 with estimator version 0 from NU7 on both runtimes, and rejects any other fee below NU7. A node that still reports 5,000 after `FEE_REDUCTION_HEIGHT` makes wallets overpay by a factor of five, because they price at the reported fee, but it does not make them fail.

### `GetTaddressTxids` and `GetTaddressTransactions`

Both methods require `range` and `range.start` (`INVALID_ARGUMENT` if missing). Heights are inclusive. An absent `range.end`, or an end height of 0, selects the visible tip once when the request opens.

For **script addresses**, both bounds are clamped to the visible tip, as on Zebra. A start of 0 reads from genesis. An end below the start after clamping is `INVALID_ARGUMENT`. lightwalletd rejects a span wider than 10,000,000 blocks. Zinder clamps the end to the tip and serves it, so a request with `end = u64::MAX` succeeds.

For **[post-quantum addresses](#post-quantum-addresses)**, use heights only. A hash in either bound or a start above an explicit nonzero end is `INVALID_ARGUMENT`. Neither bound is clamped. A nonzero end above the opening tip is `OUT_OF_RANGE`, even if the start is also above the tip or the address has no matches. A start above a defaulted end yields an empty stream.

Each matching transaction appears once, including spends of outputs created before the start. The READY wallet index must cover the pinned canonical epoch, including every block since NU8. A lagging index cannot form a serving pair. When connected to the canonical writer, wallet serving selects default ends from the writer's live tip and fails closed if the wallet index lags or cannot be verified against it. Before returning `OK`, even with no matches, Zinder checks that the selected end block is still on the current best chain. A replacement at or below that height, or an unavailable verification, fails the stream. An extension or reorg strictly above it does not change the answer when the current chain still attests the selected end block.

For discovery, request an explicit end, wait for final `OK`, and check the block hash at that height against the intended chain before recording coverage. Balances and UTXOs describe live mined state; a later spend can change either without changing that hash.

Wallet serving uses the local lock-hash index for script and [post-quantum](#post-quantum-addresses) addresses. It includes funding and spending transactions even when the spend has no output to that address. Both methods return full mined transaction bytes and heights. Wallet serving pins the history to one epoch. It reads 1,000 entries at a time and streams transactions in canonical order, overlapping up to 8 transaction reads ahead of the client (capped at the `history` forwarded-read allowance when bodies are fetched from the node). A stream still reading one minute after a new block replaces its epoch ends with `CHAIN_EPOCH_PIN_UNAVAILABLE`. On a checkpointed store whose history starts above genesis, a range whose start precedes the first retained height fails before streaming with `FAILED_PRECONDITION` and `CANONICAL_HISTORY_UNAVAILABLE`.

Light-wallet serving forwards script history and, when its node probe admits post-quantum lookups, [post-quantum history](#post-quantum-addresses). It bounds script ranges to the captured tip and applies the non-clamping bounds above to post-quantum ranges, then releases the reader before the node calls. It checks the node's hash at that tip's height before and after each ID lookup. For each returned transaction, it reads the indexed `transaction_location` record first. The location must fall inside the page's height range and follow the previous row in canonical order. The body then comes from the verified cache or the node, checked against the record's block and digest. Rows need no tip check of their own, because each one is bound to the served view through its local record. Before ending, script streams check the captured tip once more, and post-quantum streams verify the selected end block against the current canonical reader and node even for empty results. These checks validate returned rows. Completeness still depends on the node's address index, and a fork the node leaves and returns to between the two hash checks can go undetected.

Forwarded history waits for a stream slot and then for node-call slots as [Admission](#admission) describes. Each admitted request has 60 seconds from its arrival, including time spent waiting for a slot or for the client to read. At that deadline the stream ends with `DEADLINE_EXCEEDED` after any rows it has already sent. Treat those rows as an incomplete result and request the range again. When a stream is dropped while it prepares a row, the stream slot stays taken until that row's work ends. A stream dropped while it waits for the client frees its slot at once.

`GetTaddressTxids` and `GetTaddressTransactions` do not return mempool transactions. A caller that needs pending transactions, or a status filter that includes them, reads them from the mempool methods instead. `GetMempoolTx` discovers pending transactions by their shielded outputs/spends, script inputs (`vin`) and outputs (`vout`, aligned with [lightwalletd#646](https://github.com/zcash/lightwalletd/pull/646) so transparent-input-only transactions are retained when `TRANSPARENT` is requested), and (when `PQ_TRANSPARENT` is requested) post-quantum inputs (`pqVin`) and outputs (`pqVout`, including post-quantum-input-only transactions). `GetMempoolStream` returns the full `RawTransaction` bytes that the history methods return, and a caller can also fetch the full transaction by ID after discovery. The protocol states the exclusion for `GetTaddressTransactions`. librustzcash (`84ce70bd`, `zcash_client_backend/src/data_api.rs:1375-1394`) names `GetTaddressTxids` as a way to answer its address-transaction requests, so a caller that does so discovers mined transactions only.

A failure can end either kind of stream after it has delivered rows. For forwarded history, a lost tip or unreachable node can return `UNAVAILABLE`, and a digest mismatch returns `DATA_LOSS`. Treat any stream that ends with an error as incomplete and request the range again.

### `GetTaddressBalance` and `GetTaddressBalanceStream`

Both methods return the confirmed balance, the sum of unspent outputs, of up to 256 distinct addresses. Wallet serving reads at one chain epoch. Light-wallet serving sums the outputs reported by its node at the captured canonical tip. A repeated address counts once. Mempool state is excluded. When light-wallet serving observes a node tip different from the captured served tip, it performs any configured [tip wait](#waiting-for-a-height-just-past-the-tip) and single retry and otherwise refuses with `UNAVAILABLE`, reason `SERVED_TIP_MISMATCH`, and `grpc-retry-pushback-ms: 1000` instead of `NODE_UNAVAILABLE`.

- An empty list is `INVALID_ARGUMENT`.
- The 257th distinct address is `INVALID_ARGUMENT` with `TRANSPARENT_BALANCE_ADDRESS_COUNT_EXCEEDED`. The streaming method refuses as soon as that address arrives, without waiting for the client to finish. lightwalletd bounds the streaming method at 10,000 addresses.
- An invalid address, an address for another network, a script address longer than 64 bytes, or a post-quantum address longer than 256 bytes is `INVALID_ARGUMENT`.
- Wallet serving sums confirmed coins for both script and [post-quantum addresses](#post-quantum-addresses), and counts a repeated lock once.
- A total above the protocol's `int64` field is `OUT_OF_RANGE`.

### `GetAddressUtxos` and `GetAddressUtxosStream`

The indexed methods look up script and [post-quantum addresses](#post-quantum-addresses) at one epoch. A post-quantum reply contains `pq` with the format, scheme, and commitment, an empty `script`, and the canonical single-receiver lookup string in `address`. The output index uses the shared transparent outpoint space, where a transaction’s post-quantum outputs follow its script outputs.

Both methods return confirmed unspent outputs mined at or above
`startHeight`, ordered by block height, transaction position within the block,
and output index. A repeated address counts once. Mempool state is excluded.
In wallet serving, a request reads the first output of up to 16 of its
addresses at once before it sends a row, so it waits for about one storage
read per 16 addresses it lists rather than one per address.

Height-complete paging and its `FAILED_PRECONDITION` error are provisional.
They follow the open
[lightwallet-protocol PR #36](https://github.com/zcash/lightwallet-protocol/pull/36),
which no `lightwallet-protocol` release includes yet. The reported
`lightwalletProtocolVersion` (`v0.7.0`) does not signal this behavior, so a
client cannot detect it from `GetLightdInfo`. When PR #36 is released, Zinder
moves its vendored schema, reported version, status code, and `ErrorInfo`
metadata to the released text together.

A positive `maxEntries` caps the output count. If the next height would exceed
the limit, the page ends before that height. An exact fit includes the whole
height. A page can contain fewer outputs than requested while more remain.

If the first matching height alone exceeds `maxEntries` and fits the hard
response limits, both methods fail with `FAILED_PRECONDITION` before sending
any rows. The message gives the height and count. The `google.rpc.ErrorInfo`
detail has reason `MAX_ENTRIES_EXCEEDED_AT_HEIGHT`, domain
`cash.z.wallet.sdk.rpc`, and decimal `height` and `count` metadata. Retry
with `maxEntries` at least as large as `count`.

With a positive `maxEntries`, pass the last returned height plus one as
`startHeight` for the next page. Stop on an empty successful reply. Each
request sees the chain available when it starts. A reorg or a newly mined
spend can change the set between pages.

The 16 MiB limit counts 16,777,216 bytes of encoded protobuf reply-list data,
including per-output field framing. It applies in the cases below.

- **Wallet-serving streams with `maxEntries = 0`** send every matching
  output. The total result has no row or byte cap.
- **Unary `GetAddressUtxos` replies** are capped at 100,000 outputs and 16 MiB.
  With `maxEntries = 0`, exceeding either cap fails with `RESOURCE_EXHAUSTED`.
  Unary gRPC clients may need to raise their receive limit.
- **Pages with positive `maxEntries`**, unary or streaming, also observe the
  100,000-output and 16 MiB caps. A page ends before a subsequent height that
  would exceed either cap. If the first matching height alone exceeds either
  cap, the request fails with `RESOURCE_EXHAUSTED` before sending rows.
- **Complete forwarded lookups with `maxEntries = 0`**, unary or streaming,
  enforce the same preflight reply caps. Zinder's source decoder refuses more
  than 100,000 matching rows even if the node supplies them. The lookup also
  observes the node's row limit and `node.max_response_bytes` (64 MiB by
  default). The stream opens only after Zinder validates and converts the
  complete reply.

In wallet serving, both methods merge on-demand reads for distinct addresses at
one chain epoch. For a zero-limit stream, every storage page uses the address's
share of an 8,192-row budget. Divide the budget by the number of distinct
addresses at stream open, round down, and clamp the result to 1 through 1,024
rows. The share stays fixed as addresses finish. All retained storage pages
hold at most 8,192 rows, or one row per address for requests with more than
8,192 distinct addresses.

For capped replies, each address starts with an even share of 8,192 outputs,
capped at 1,024 and at a positive `maxEntries`, with a minimum of 16. Subsequent
storage pages double up to 1,024 outputs as the merge consumes them.

The merge stages one block's matching outputs for transaction ordering and
keeps one lookahead row per address in addition to the storage pages. For a
zero-limit stream it enforces a staging bound
of 222,222 rows, from the 2,000,000-byte block limit and the nine-byte minimum
serialized size of a transparent output. A projection that exceeds this bound
ends the stream with `DATA_LOSS`. The response channel holds up to 64 additional
replies. New blocks do not change the set of outputs in a stream already
reading at its captured epoch. Treat any stream
that ends with an error as incomplete, including one that has already sent
earlier heights.

In light-wallet serving, both methods read a bounded node prefix for a
positive `maxEntries`, clamped to 100,000, and verify the completeness of
its final height. The call fails with `RESOURCE_EXHAUSTED` if the node's row
or byte limits preclude verifying a page's final height. For example, the first matching
height may hold 100,000 outputs with another matching height after it. The
node RPC has no upper-height bound. Its response cap prevents Zinder from
proving that the 100,000th output completes the first height. Each node page
must name the captured canonical tip. If the reported tip still differs after
the configured [tip wait](#waiting-for-a-height-just-past-the-tip) and retry,
or if the pages disagree at that tip, the call fails with `UNAVAILABLE`, reason
`SERVED_TIP_MISMATCH`, and `grpc-retry-pushback-ms: 1000`.

Both forwarded methods hold an unspent-output response slot from before the
first node call until the response finishes or is dropped. An empty reply
releases its slot before the stream opens. Node-call slots are shared with
the balance methods and are held only while reading each page. The response
slot covers the listener's buffered reply until the send-stall layer hands it
to the transport. See
[Admission](#admission) for these limits.

How often forwarded UTXO reads refuse with `SERVED_TIP_MISMATCH` depends on the block interval and on reader publication lag. Use wallet serving for public Slipstream endpoints so each follow pass can refresh UTXOs at the locally indexed epoch.

### Invalid transparent addresses

The six transparent address methods validate every address in a request before they read its transactions or coins. An invalid address anywhere in the list is `INVALID_ARGUMENT`, even next to a valid address this server cannot serve.

- A script address must be a P2PKH or P2SH address with a valid checksum for the served network. A TEX address is refused.
- A post-quantum address may have at most 256 characters, which is checked before it is decoded. It must use the served network's prefix and hold exactly one post-quantum receiver.
- An Address Expiry item in a post-quantum address is checked for its length and otherwise ignored, so an expired address is still served. Any other metadata item a reader must understand is refused.

A valid post-quantum address that this server does not support is `UNIMPLEMENTED`. The UTXO methods return that status before they check `startHeight`.

lightwalletd v0.7.0 applies the same rules to post-quantum addresses. It checks only the shape of a script address and forwards it to the node, so its answers for two invalid script addresses differ:

| Script address | Zinder | lightwalletd v0.7.0 |
| --- | --- | --- |
| Bad checksum, balance and UTXO methods | `INVALID_ARGUMENT` | `UNKNOWN` |
| Another network's address | `INVALID_ARGUMENT` | A successful reply with no transactions, coins, or balance |

### Post-quantum addresses

To scan without sharing an address, see [Post-quantum payments](post-quantum.md).

Before sending a post-quantum address, check `GetLightdInfo.pqTransparentSupport`.
When it is true, the server answers that address through
`GetTaddressTransactions`, `GetTaddressTxids`, `GetTaddressBalance`,
`GetTaddressBalanceStream`, `GetAddressUtxos`, and `GetAddressUtxosStream`.
The same decision sets the flag and admits each lookup:

| Serving | `pqTransparentSupport` is true when |
| --- | --- |
| RocksDB `wallet` and `explorer` | The admitted schedule includes NU8, the wallet projection is READY at the served tip, and history starts at or below the NU8 activation height. The index then covers every post-quantum coin. |
| RocksDB `light-wallet` | The admitted schedule includes NU8 and the node answered the last support probe with a balance. Zinder forwards the lookups to that node. |
| PostgreSQL | Never. Zinder does not forward these lookups from a PostgreSQL deployment, whatever its node supports. |

One `GetLightdInfo` reply takes the schedule and the wallet index behind
`pqTransparentSupport` from the same served state, so a change during the call
cannot give a reply that mixes the two.

The support probe sends the node a `getaddressbalance` for a post-quantum
address no wallet holds, when the server starts and then every 60 seconds.
Support starts false, and only a balance turns it on. Any JSON-RPC error, or a
result that is not a balance, turns it off. A probe the node does not answer,
such as one that times out or is refused with HTTP 429, keeps the last value.

A refused probe counts as `status="ok"` in `zinder_node_request_total`, so a node
without post-quantum support does not fire `ZinderNodeRpcErrors`. To see why
support is off, read `zinder_lightwalletd_post_quantum_support_probes_total` and the
`post_quantum_support_answer_changed` log event. Zinder logs it for the first
answer and whenever the outcome or error code changes, with the node's JSON-RPC
`code` and `reason`. See [Metrics](metrics.md#zinder-lightwalletd).

The probe sends the request lightwalletd v0.7.0 sends, at the same interval, and
differs in two ways. lightwalletd turns support off only for the JSON-RPC codes
`-5` and `-32601` and keeps its last answer for every other error. It also
advertises whatever the node answers, without regard to the NU8 schedule.
[lightwalletd probe](https://github.com/zcash/lightwalletd/blob/b29ac5601d822012cbabff05ad0bb7e337187a6d/common/pqsupport.go).

The address must be a valid ZIP 316 Revision 2 string (`tu1`, `tutest1`, or
`turegtest1` for the served network) holding a single post-quantum receiver
(typecode `0x04`, a scheme byte, and a 32-byte commitment) and optional valid
metadata, in all-lowercase or all-uppercase Bech32m. UTXO replies return
the canonical lowercase lookup string in `GetAddressUtxosReply.address`, and
UTXO merges deduplicate addresses by lock hash.

Every server validates all requested addresses first. It rejects multi-receiver
unified addresses, companion Orchard or unrecognized data receivers,
wrong-network addresses, and malformed encodings with `INVALID_ARGUMENT`.

While `pqTransparentSupport` is false, a lookup naming a valid post-quantum
address returns `UNIMPLEMENTED`, whatever other addresses it names. While it is
true, light-wallet serving forwards the lookup, and the node can still refuse an
address it cannot read. The node does not say which address it refused, so the
status depends on what the lookup names:

- Only post-quantum addresses: `UNIMPLEMENTED`.
- Script and post-quantum addresses: `FAILED_PRECONDITION` with
  [`NODE_CAPABILITY_MISSING`](error-vocabulary.md#failed_precondition).

The vendored `v0.7.0` schema (`refs/tags/v0.7.0`) incorporates `LightdInfo.pqTransparentSupport` (tag 19), `PqOutputData`, and `GetAddressUtxosReply.pq` (tag 7), as well as compact post-quantum fields (`CompactTx.pqVin` tag 10, `CompactTx.pqVout` tag 11, `CompactPqTxOut`, `PoolType.PQ_TRANSPARENT = 5`, and `LightdInfo.pqCompactSupport` tag 20). `LightdInfo.pqCompactSupport` is always true, as in lightwalletd v0.7.0, in every preset and on both storage engines, independently of `pqTransparentSupport`. Every store this release opens holds the post-quantum compact data of each block it serves. A chain without NU8 has no post-quantum data, so a `PQ_TRANSPARENT` selection succeeds there with empty post-quantum fields. [Schema provenance](../../crates/zinder-proto/proto/compat/lightwalletd/UPSTREAM.md).

The output fields follow the ztreamer and wallet-libraries schemas.
[ztreamer output contract](https://github.com/zcashlabs/ztreamer/blob/f15229d509e9a436b6502b8dc4e0f748c1c53924/crates/protocol/proto/lightwalletd/service.proto#L234-L258)
· [wallet-libraries output contract](https://github.com/zakura-core/wallet-libraries/blob/e2c304b41257a7b01c84ec1d4ee73d2fe9dd0c63/librustzcash/zcash_client_backend/lightwallet-protocol/walletrpc/service.proto#L221-L245).

Bonsai checks `pqTransparentSupport` before revealing a receiver, reads full mined history
with explicit start and end heights and empty `poolTypes`, and rechecks the
tip hash. Its transaction decoder and the server must support the same
NU8 wire format. [Bonsai history client](https://github.com/zakura-core/wallet-libraries/blob/e2c304b41257a7b01c84ec1d4ee73d2fe9dd0c63/librustzcash/zcash_client_backend/src/pq_transparent/history.rs#L141-L248).

Post-quantum inputs and outputs remain absent from `CompactTx.vin` and `CompactTx.vout` and appear only in `CompactTx.pqVin` and `CompactTx.pqVout` when selected (`PoolType.PQ_TRANSPARENT` in `GetBlockRange`/`GetMempoolTx`, and always in `GetBlock`). `GetBlockRange` omits a transaction with nothing else left after the requested `poolTypes` apply, so a transaction that only moves post-quantum coins is absent from a `[TRANSPARENT]` or empty-`poolTypes` selection. Zinder never synthesizes a script for a post-quantum coin.

### Wallet mempool timing

Set [`node.indexer_grpc_addr`](configuration.md#environment-variables) on ingest for deployments that support zingolib-based clients, including Zingo and Edge. Set the corresponding address on any failover node used for those deployments. Indexer gRPC pushes mempool changes. At a stable tip the five-second JSON-RPC polling interval can exceed the clients' 750 ms settle window and 1.5-second drain ceiling. A PostgreSQL canonical tip publication wakes the poll for the new tip.

The [Regtest probe](../runbooks/testing.md#mempool-send-to-visibility-measurement) measures from a successful `SendTransaction` reply to matching pending bytes on an already-open `GetMempoolStream` and to the first successful `GetTransaction` reply. The client probes `GetTransaction` every 10 ms. The table shows the order of magnitude to expect in light-wallet mode on loopback with Zebra 7.1.0, from 100 sends per mempool source.

| Mempool source | `GetMempoolStream` p50 | `GetMempoolStream` p99 | `GetTransaction` p50 | `GetTransaction` p99 |
| --- | ---: | ---: | ---: | ---: |
| Indexer gRPC | 2.9 ms | 120.5 ms | 4.9 ms | 120.0 ms |
| JSON-RPC polling | 2,470.8 ms | 4,763.0 ms | 2,471.0 ms | 4,763.1 ms |

The compatibility integration test holds a quiet stream open for 40 seconds. It then introduces two blocks 25 seconds apart and checks that each stream stays open while the writer is gated and closes cleanly within two seconds of the commit. It uses the public gRPC listener and ingest's committed event feed while the reader stays on its starting view.

With PostgreSQL, opening a snapshot for `GetMempoolTx` or `GetMempoolStream` can
wait for an active writer to certify the visible tip within the
[certification window](#gettransaction). If the window expires before
certification, the reader returns `UNAVAILABLE`. After a reorg, the reader
requires certification at the replacement tip before serving its mempool.
The reader also refuses reads with an expired writer lease or an expired
snapshot continuation.

### `GetMempoolTx`

`GetMempoolTx` returns the compact form of every current mempool transaction, filtered by `poolTypes` as `GetBlockRange` filters blocks. Zinder and Go lightwalletd v0.6.3 accept up to 20,000 entries in `exclude_txid_suffixes`, each up to 32 bytes long. A suffix excludes a transaction only if it matches exactly one ID in the entire snapshot, including transactions outside the requested pools. Send suffixes in internal byte order.

When suffixes overlap, the shortest matching suffix takes precedence, as in Go lightwalletd v0.6.3. A list containing an empty suffix therefore excludes the only transaction in a singleton snapshot. An empty list excludes nothing. [Go mempool filter](https://github.com/zcash/lightwalletd/blob/v0.6.3/frontend/service.go#L1037-L1077)

Zinder omits an [opaque mempool entry](../architecture/wallet-data-plane.md#opaque-mempool-entries) because it carries no compact form. Its suffix still counts toward exclusion matching. `GetMempoolStream` and `GetTransaction` still return its raw bytes.

As `lightwallet-protocol` v0.7.0 specifies and lightwalletd v0.7.0 does, a request containing `POOL_TYPE_INVALID` (0) or any unrecognized numeric value outside `{1, 2, 3, 4, 5}` anywhere in `poolTypes` fails with `INVALID_ARGUMENT` before sending any transaction; otherwise `PoolType` 5 emits `pqVin` and `pqVout` for pending post-quantum entries. See [native mempool paging](../architecture/wallet-data-plane.md#mempool) for the snapshot limits.

### `GetMempoolStream`

`GetMempoolStream` sends every current mempool transaction, then each new one, at height 0, and each transaction id at most once per stream, as lightwalletd does.

- The stream ends with `OK` when ingest publishes the committed tip change, including a change already observed while the stream was starting. The stream does not wait for the reader to publish the new tip; the same notification starts the reader's catch-up. Clients reconnect, as with lightwalletd.
- If the tip-change signal itself closes, for example during shutdown, the stream ends with `UNAVAILABLE`, so a client does not mistake it for a new block.
- One stream sends at most 100,000 distinct transactions between tip changes. The next new one ends it with `UNAVAILABLE`.
- If ingest parks on a reorg deeper than its window, the stream ends with `FAILED_PRECONDITION` and `REORG_WINDOW_EXCEEDED`, as new calls fail. See [Readiness](readiness.md#wallet-serving-readers).

## RPC wait budgets

The public compatibility listener gives each unary method up to 9 seconds to start its response, including request decoding, storage reads, admission, and upstream calls. With a valid `grpc-timeout`, the listener uses the earlier of that limit and the client deadline minus a reserve. The reserve is a quarter of the remaining client time, up to 250 ms. A call that runs out of server time returns `UNAVAILABLE` with [retry pushback](error-vocabulary.md#retry-pushback). The reserve leaves time to send that response. The time a client or its proxy spends transmitting a request or response also counts against its own deadline.

A timed-out `SendTransaction` may already have reached the node. Check transaction status before submitting again. Server-streaming methods and the client-streaming balance method keep their existing deadlines. Their client `grpc-timeout` bounds response start when present.

| Method | Server-side wait with default configuration | Client budget |
| --- | --- | --- |
| `GetLatestBlock`, `GetLightdInfo`, `GetLatestTreeState` | 9 s unary limit for local reads | 10 s unary in Zingo, Edge, legacy ZODL Android, and the OHTTP gateway. 30 s in Slipstream |
| `GetBlock`, `GetBlockNullifiers` | Up to 3 s for tip catch-up within the 9 s unary limit | Same unary budgets |
| `GetTreeState` | Up to 3 s for tip catch-up. RocksDB allows up to 2 s for replay admission by default. PostgreSQL allows up to 2 s for preparation admission, then reads storage and allows a fresh 2 s for hashing admission. `lightwalletd.tree_state_replay_wait_ms` controls each admission wait. All stages share the 9 s unary limit or the earlier deadline derived from `grpc-timeout`. If that deadline expires first, the listener returns `UNAVAILABLE` with `lightwalletd unary response budget expired` | Same unary budgets |
| `GetTransaction` | Up to 8 s for forwarded-read admission of a mined body the store omits, up to 8 s for the mempool lookup (including up to 5 s for PostgreSQL tip certification), and up to 3 s for epoch recovery, all within one 9 s unary limit | Same unary budgets |
| `GetTaddressBalance`, `GetAddressUtxos` | Up to 8 s to wait for forwarded-read slots, with tip catch-up sharing that wait budget, within the 9 s unary limit | The OHTTP gateway allows 80 s total. Other clients use their usual unary budgets. |
| `SendTransaction`, `GetStandardFee` | 9 s unary limit across endpoint verification and node calls | The OHTTP gateway allows 80 s for `SendTransaction` and 10 s for `GetStandardFee`. Other clients use their usual unary budgets. |
| `Ping` | Requested sleep within the 9 s unary limit, when enabled | Same unary budgets |
| `GetBlockRange`, `GetBlockRangeNullifiers` | Up to 3 s for tip catch-up plus 10 s for range admission before headers. No fixed server message-gap or total limit | 15 s Zingo message gap, 20 s gateway idle, 30 s Slipstream idle, 90 s legacy ZODL Android and 120 s Zingo finite stream deadlines |
| `GetTaddressTxids`, `GetTaddressTransactions` | Forwarded history has a 60 s total deadline including slot waits. Wallet serving reads local history with no fixed total limit | The gateway allows 80 s total and applies its 20 s idle limit after the first complete message. |
| `GetAddressUtxosStream` | Up to 8 s to wait for forwarded-read slots, shared with tip catch-up. No fixed server total limit | The gateway allows 80 s total and applies its 20 s idle limit after the first complete message. |
| `GetTaddressBalanceStream` | 20 s to receive each request message. After upload, up to 8 s for forwarded-read admission, shared with tip catch-up. No fixed server total limit | Client-streaming deadline when supplied. The gateway allows 80 s total. |
| `GetMempoolTx` | Up to 15 s per ingest-control snapshot page. No fixed server total limit | Same streaming budgets as `GetBlockRange` |
| `GetMempoolStream` | Up to 15 s per ingest-control snapshot page or to establish the event subscription. The stream can then stay open until a tip change | The gateway can end a poll after 25 s without a first message or 3 s of silence after data. |
| `GetSubtreeRoots` | Local paged reads with no fixed server message-gap or total limit | Same streaming budgets as `GetBlockRange` |

The streaming limits in the table bound specific waits. Whether a response meets a client idle or total deadline also depends on storage, upstream latency, and flow control.

## Behind an Oblivious HTTP gateway

Zinder serves the gateway’s lightwalletd requests. [The relay and gateway run separately](wallet-privacy.md#sync-with-ohttp). **No public route is qualified.** Tests with a relay simulator covered Regtest, a frozen Mainnet snapshot, and a live Testnet payment on Zinder v0.40.1. Some dense Mainnet ranges exceeded the client limit. [ADR-0025](../adrs/0025-oblivious-http-gateway-boundary.md) defines the backend profile for the third-party gateway that ZODL wallets use by default. The [operator runbook](../runbooks/oblivious-http-gateway.md#qualify-a-route) describes how to qualify a deployment.

| Profile requirement | Current behavior |
| --- | --- |
| Cleartext HTTP/2 (h2c) from the gateway over a private network | Served on a private bind |
| `identity` responses, `grpc-status` in trailers, `grpc-timeout` honored | Met. Responses are compressed only when `lightwalletd.response_compression` enables an encoding that the request lists, and the gateway lists only `identity` |
| Ordinary unary calls answered or refused retryably within 10 seconds | The listener starts a response within its [9-second unary budget](#rpc-wait-budgets) or returns `UNAVAILABLE` with retry pushback. The gateway applies [longer deadlines to some methods](../runbooks/oblivious-http-gateway.md#stay-inside-the-gateways-deadlines) |
| Ordinary streams below 20 seconds idle, 80 seconds total, and 256 MiB sealed | [Mainnet range results](#mainnet-range-results) depend on the block contents. The client library accepts up to 269,484,032 sealed bytes, including framing |
| The gateway admitted as one aggregator peer | Met when `lightwalletd.range_admission.trusted_aggregator_cidrs` names the gateway. Its block ranges then count only against process-wide limits ([Wallet block-range admission](configuration.md#wallet-block-range-admission)) |
| Every reader the gateway reaches gives the same answer at the same tip | The two readers agreed in the checks below. Each gateway process serves `GetLatestBlock` from its chain follower while the tip is fresh. Without a fresh tip, it asks a reader and can expose differences between readers' tips. [Several readers behind the gateway](../architecture/service-operations.md#several-readers-behind-the-zodl-ohttp-gateway) lists the settings |

The gateway caches blocks at least 100 deep as final. Zinder can replace blocks within its [1,000-block reorg window](#getblockrange-and-getblockrangenullifiers). The checks started with empty gateway caches and exclude warm-cache reorgs and cache reuse across backends.

### Simulated route checks

Deployed OHTTP clients support Mainnet and Testnet only. A test client exercised Regtest and a frozen Mainnet snapshot at height 3,593,347. Each network ran on one host with Zebra 7.3.0, one writer, two stateless `light-wallet` readers, and shared filesystem segments. PostgreSQL 18.7 ran without TLS or a standby. A separate Mainnet control used one RocksDB reader.

The client used `zodl-ohttp-client` 2.6.0 with the 2.0.0 relay simulator and gateway. It fetched unsigned key configurations on an isolated network. The gateway hedged reads after 150 ms, allowed 128 upstream calls including 32 heavy calls, and waited up to two seconds for a permit. Writes required one Redis replica to acknowledge the replay digest within 100 ms.

The readers used the [gateway profile](../../deploy/profiles/ohttp-gateway.env). Only the gateway received the range quota exception. The tests disabled stale-tip rejection on both isolated networks and enabled delayed `Ping` calls on Regtest only.

- **Regtest** passed a 1,152-block range across Ironwood activation. The latest hash matched the compact block and Zebra. Each reader received the hedged `GetTreeState` once. The winning response matched both direct reads byte for byte. A delayed `Ping` completed in 8.01 seconds. Longer calls returned `UNAVAILABLE` with pushback after 9.01 seconds, or 1.76 seconds with a two-second client timeout.
- **Broadcasts** stopped before reaching a reader when the replay replica went offline. After recovery, the same transaction arrived once. Successive mempool streams delivered distinct transactions and closed on mining. The gateway preserved Zebra's fresh (`-25`) and cached (`-1`) duplicate-nullifier codes and message bytes.
- **Ironwood subtree roots** were empty as expected on the short Regtest chain. On Mainnet the first root, its completing height of 3,451,206, and the block hash matched Zebra and both readers.

### Mainnet range results

The PostgreSQL runs used connection pooling and a fresh gateway cache per trial. Client idle time is the longest wait from dispatch to the first message, between messages, or from the last message to authenticated completion. The table shows maxima rounded up to 0.01 ms. When the client stopped at its byte limit, timing covered only the partial stream and there was no final status.

| Inclusive heights | Calls | Sealed bytes read per call | Longest idle | Time to end or failure | Result |
| --- | ---: | ---: | ---: | ---: | --- |
| 1,719,000 to 1,728,999 | 3 | 262,332,781 | 21.42 ms | 544.67 ms | 10,000 blocks, OK |
| 1,720,000 to 1,729,999 | 1 | 269,484,928 | 23.00 ms | 968.60 ms | Byte limit after 9,408 messages |
| 1,730,000 to 1,739,999 | 3 | 269,484,928 | 39.52 ms | 1,008.67 ms | Byte limit after 2,898 messages |
| Same heights in five separate 2,000-block calls | 5 | 190,040,353 to 240,597,481 | 12.46 ms | 450.90 ms | All five OK |

The first range met all three targets. Its longest gap between messages was 12.13 ms. A separate comparison matched every message in order against both readers.

The byte count includes the read that crossed the limit. Message counts show what the client decoded before that read. The RocksDB control starting at 1,730,000 also stopped at 2,898 messages. The five shorter calls reproduced both readers' 1,083,157,403 gRPC bytes in order. The single 10,000-block request still failed.

The SDK used by ZODL Android 3.22.0 also stopped at 2,898 blocks when it requested heights 1,730,000 to 1,739,999 in one call. A driver requested the same heights in 102 calls using the Android processor's batch boundaries. In a separate run, the native Slipstream 0.7.0 fetcher split the range into five 2,000-block calls. Both clients used a private test certificate and returned all 10,000 blocks in order, matching both readers byte for byte. These checks cover block downloads only.

### Refusals under concurrency

Each client made one call. Mainnet ranges started at height 1,730,000. Starting heights advanced by 400 for disjoint 400-block ranges and by one for overlapping 1,000-block ranges. Medians include inner gRPC refusals. Each pair of columns shows results with gateway connection pooling off and on.

| Workload | Clients | Refused, off | Refused, on | Median, off | Median, on |
| --- | ---: | --- | --- | ---: | ---: |
| Disjoint ranges | 32 | 0 | 0 | 641 ms | 722 ms |
| Disjoint ranges, five trials | 128 | 3, 0, 0, 0, 0 | 73, 18, 18, 20, 22 | 1.42 to 1.53 s | 1.69 to 2.07 s |
| Overlapping ranges | 32 | 0 | 0 | 1.32 s | 1.82 s |
| Overlapping ranges | 128 | 0 | 0 | 3.65 s | 3.92 s |
| Regtest duplicate sends | 32 | 0 | 0 | 32 ms | 30 ms |
| Regtest duplicate sends | 128 | 0 | 0 | 87 ms | 79 ms |

All five pairs reached 128 simultaneous calls. Each burst of 128 successful disjoint ranges transferred about 4.54 GB sealed. In each burst the `UNAVAILABLE` count matched the increase in the gateway's heavy-call refusal counter. Reader refusal counts stayed at zero. With an 8-second permit wait for diagnosis, all eight 128-call bursts passed. The gateway could combine overlapping reads. Host load and database cache state limit comparisons between modes.

Every 208-byte Regtest send returned the expected duplicate code `-27`. The table shows a run that reached both concurrency targets. Three earlier bursts of 128 sends peaked at 121 to 123 calls. These results establish no public capacity figure.

A second development deployment used two PostgreSQL readers at the same frozen Mainnet tip. Six bursts of 128 disjoint 400-block ranges ran for each combination of limits and connection pooling. Each burst started with an empty gateway cache and kept the two-second permit wait. With the default limits, the gateway refused 103 of 768 pooled calls and no unpooled calls. With [160 total slots and 128 heavy slots](../runbooks/oblivious-http-gateway.md#tune-gateway-admission-for-dense-ranges), all 1,536 calls completed. Reader refusals stayed at zero.

The highest per-burst 99th percentile, including refusals, rose from 2.55 to 3.37 seconds with pooling and from 2.36 to 2.49 seconds without it. Separate bursts at the higher limits completed all 512 ranges. All 21 `GetBlock` and `GetTreeState` calls issued while ranges were open matched both readers in less than 375 ms each.

### Live Testnet payment with the Vizor wallet engine

After NU8 activation, a restored wallet running the prerelease [Vizor v0.0.68-bonsai.8](https://github.com/chainapsis/vizor-wallet/tree/d69f98cba57ffd21dd1f0df6527bdf35c3270cb9) engine sent 0.1 TAZ through Zinder v0.40.1 on Testnet. The gateway forwarded the payment once. The recipient saw it pending before it was mined in block 4,743,729. Restoring both wallets from seed into fresh databases reproduced their addresses, balances, and transaction histories.

A local driver called the engine's wallet and mempool APIs. A loopback gRPC adapter sealed each request with the ZODL 2.6.0 client. The same operator ran the relay simulator and gateway 2.0.0 on one development host with Zebra 8.0.0-rc.1 and two Zinder readers on PostgreSQL. The gateway started with fresh keys and empty stores.

Stopping the relay made the wallet's tip lookup fail while it fetched the key configuration. The gateway received no request during the outage, and the lookup succeeded after the relay restarted. Network isolation blocked every direct connection, so the run leaves a released app's fallback behavior unverified.

### Privacy and qualification limits

In one Regtest run, all 38 posts came from the simulator. The gateway received no forwarded address header. All six observed backend connections came from the gateway and used h2c. No forwarded client address reached a reader.

In a separate [Regtest privacy check](../../scripts/wallet-clients/ohttp/README.md#check-hedging-deadlines-and-reader-privacy), each reader served all five success and refusal cases. The scans before and after the probes found none of the tested addresses, request parameters, or per-call identifiers in either reader's default `info` logs or metric labels. The scans covered transaction IDs in hex and Rust debug byte arrays in both byte orders.

On the frozen Mainnet deployment, both ingress proxies disabled access logs and limited local logs to one 1 MB file each. The readers saw only the gateway on the sampled h2c connections. None of the tested addresses or heights appeared in the inspected logs or metric labels. Repeating a rejected range produced a gateway request ID that appeared in no other component's logs.

Two locally signed builds from the ZODL Android 3.22.0 release tag exercised Private mode. Local listeners counted direct connection attempts and closed them before any traffic could reach public servers.

- On Testnet, the wallet tried both unavailable relays and displayed **Wallet Disconnected**. It made no direct connection attempt, including after a restart.
- On the frozen Mainnet snapshot, a fresh empty wallet used temporary endpoints, a test configuration signer, and a private certificate issuer. Stopping the relay displayed **Private connection unavailable**. The wallet made no direct connection attempt during 72 seconds of observation. After the user chose **Keep waiting**, requests resumed through the gateway when the relay restarted.

Explicitly selecting public servers triggered the listeners in both cases. One operator controlled the route. These checks leave the store-distributed app, independent relay operation, and reuse of an existing direct connection unverified.

Any public deployment still needs its own range timings and ingress log checks, including access and retention. On Testnet a released wallet must restore, sync, send, and observe the mempool with private mode required. When its independent relay is unavailable, the wallet must report failure without retrying directly.

## Request limits

Limits shared by every public Zinder gRPC listener are listed in [Configuration](configuration.md#listener-and-request-limits). These are the compatibility runtime's list-field bounds, which follow the counting and refusal rules in [Request list bounds](configuration.md#request-list-bounds):

| Method | Field | Limit | Handler cap |
| --- | --- | --- | --- |
| `GetTaddressBalance` | `addresses` | 512 | 256 distinct addresses |
| `GetAddressUtxos`, `GetAddressUtxosStream` | `addresses` | 10,000 | none |
| `GetMempoolTx` | `exclude_txid_suffixes` | 40,000 | 20,000 |
| `GetMempoolTx` | `poolTypes` | 1,000 | none |
| `GetBlockRange`, `GetBlockRangeNullifiers` | `poolTypes` | 1,000 | none |
| `GetTaddressTxids`, `GetTaddressTransactions` | `range.poolTypes` | 1,000 | none |

For `GetMempoolTx`, both servers return `INVALID_ARGUMENT` for 20,001 through 40,000 suffixes. Above the predecode limit, Zinder returns `INVALID_ARGUMENT` and Go lightwalletd v0.6.3 returns `INTERNAL`. [Go handler](https://github.com/zcash/lightwalletd/blob/v0.6.3/frontend/service.go#L828-L852) and [Go predecode limit](https://github.com/zcash/lightwalletd/blob/v0.6.3/frontend/codec.go#L17-L50).

## Reference inputs

The vendored protocol and the images the parity suite runs are:

- `lightwallet-protocol` `v0.7.0` (`release/v0.7.0`, `f32801f231d57228546f4b237b5fdb10cbb7854b`);
- `lightwalletd` `v0.7.0` (`b29ac5601d822012cbabff05ad0bb7e337187a6d`), which serves `lightwallet-protocol` `v0.7.0` and parses the version-6 and version-7 transactions of NU6.3 and NU8;
- `electriccoinco/lightwalletd:v0.7.0@sha256:7b85f1503cccbe3f20715f13252b540fe7e411f359c590f84ee93e7047edbbfe`;
- `docker.io/zfnd/zebra:8.0.1@sha256:1b8419d93d1457eb21696d58d615ac1113ecab26c10208ce1768530408b609ad`, started on Regtest with `deploy/zebra/regtest.toml`, which activates every upgrade through NU7 and leaves NU8 pending (see [Regtest through NU7](../runbooks/testing.md#regtest-through-nu7));
- `docker.io/zakuracore/zakura:1.10.2@sha256:e5e128082b2eaadd486fdd76651e3ed18f2b4cafa9a4a5efa7c938eab698215f`, started on Regtest with `deploy/zakura/regtest.toml`, which uses the same schedule.

A release needs the parity suite to pass with both node images. The [differential parity suite](../runbooks/testing.md#differential-parity-suite) also runs on the NU8 chain fixture. Its `KNOWN_DIVERGENCES` list holds only deliberate differences, each stated in a section of this page: the Regtest `chainName`, `GetBlock` by hash, [invalid script addresses](#invalid-transparent-addresses), and refusing a range above the tip before sending any block. The test setup is in [Testing](../runbooks/testing.md).

### Consumer protocol pins

The following revisions identify the schemas consumers use. They do not establish wallet certification.

| Consumer | Protocol source |
| --- | --- |
| [Slipstream `245a2d2`](https://github.com/zodl-inc/slipstream/blob/245a2d2aa1f2bcd5d932d992eff759ad8efaf248/Cargo.lock#L7903-L7905) | `zcash_client_backend` from librustzcash `9a3ffd33`, which vendors `lightwallet-protocol` `v0.5.0` |
| [ZODL OHTTP gateway `ecf9134`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/proto/lightwalletd/README.md#L1-L12) | lightwalletd `v0.6.1` (`0bf0a408`). The gateway tests its hand-written decoders against these files. |
| [ZODL iOS SDK `0571cb4e4`](https://github.com/zodl-inc/zodl-swift-wallet-sdk/blob/0571cb4e435fcb107541a59f71688268134e8a75/lightwallet-protocol/CHANGELOG.md#L8-L25) | `lightwallet-protocol` `v0.5.0` |
| [librustzcash `8e77ea9f`](https://github.com/zcash/librustzcash/blob/8e77ea9fa6d2f0fb2342287427d8d638eecc5f19/zcash_client_backend/lightwallet-protocol/CHANGELOG.md#L8-L25) | `lightwallet-protocol` `v0.7.0` (shipped in `zcash_client_backend 0.26.0`; earlier `84ce70bd` pinned `v0.5.0`) |
| Zkool `4ec0b5c` | ZSA schema with [`CompactTx` field 10](#compacttx-field-10), resolved in [Zkool `v6.40.0` (`9f1a93b52d`)](https://github.com/hhanh00/zkool2/blob/9f1a93b52d8f70695072739031fbd28ae9f0ec44/protos/compact_formats.proto#L49-L52) |

The `v0.5.0` schema checked in `librustzcash@9a3ffd33` lacks `StandardFee` and `GetStandardFee`. Both byte-compared cuts (`librustzcash@9a3ffd33` and `zodl-ohttp@ecf9134`) lack the `v0.7.0` [post-quantum](#post-quantum-addresses) additions: `CompactTx.pqVin`, `CompactTx.pqVout`, `CompactPqTxOut`, `PoolType.PQ_TRANSPARENT`, `LightdInfo.pqTransparentSupport`, `LightdInfo.pqCompactSupport`, `PqOutputData`, and `GetAddressUtxosReply.pq`. See the full byte comparison in [`UPSTREAM.md`](../../crates/zinder-proto/proto/compat/lightwalletd/UPSTREAM.md#consumer-schema-differences).
