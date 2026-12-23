# Chain events

Use chain events to keep a wallet or payment service in sync. Each event identifies the blocks that changed. If a fork replaces blocks, it also tells you what to undo. Save the cursor with your changes so you can resume after a disconnect.

Use `ChainIndex.ChainEvents` for the whole chain or `WalletIndex.TransparentAddressChainEvents` to follow specific transparent addresses.

Ingest records each event in the same atomic write as the blocks. Fetch the [block data](wallet-data-plane.md) separately.

## Event contents

Each message on the stream is a `ChainEventEnvelope`:

| Field | Meaning |
| --- | --- |
| `cursor` | Opaque bytes. Send them back to resume strictly after this event. |
| `event_sequence` | Position of the event in the stream. It increases with every event; a filtered stream skips numbers. |
| `chain_view` | The chain state after the event. `chain_view.chain_epoch` holds the visible tip, the settled tip, and the note commitment tree sizes. |
| `chain_committed`, `chain_reorged`, or `cursor_advanced` | The event itself. |

The three event types:

- **`ChainCommitted`** reports the block range that joined the selected
  family. On the Visible stream, the first publication covers every stored
  block. Each subsequent append reports the new block.
- **`ChainReorged`** carries a `reverted` range and a `committed` range that
  start at the same height. The blocks in `reverted` are no longer on the
  chain. The blocks in `committed` replace them and may extend past them.
- **`CursorAdvanced`** carries no range. A Settled stream sends it when it
  read transitions that left the settled tip in place and had nothing else to
  deliver. Save its cursor. You have no blocks to apply. A Visible stream
  never sends it.

Every range is inclusive and non-empty. There is no rollback event without a
replacement range.

A client can discard any undo state it holds for blocks at or below
`chain_view.chain_epoch.settled_tip.height`, because a reorg never replaces
them; see
[Chain ingestion](chain-ingestion.md#reorgs-and-the-reorg-window).

Zinder provides the visible tip, the settled tip at the reorg-window depth,
and a `ChainReorged` event whenever blocks above the settled tip are replaced.
How many confirmations a payment needs before your application acts on it is
your application's policy, at any depth between those two tips.

## Start a stream

`ChainEventsRequest.start` is required. A request without it fails with
`INVALID_ARGUMENT`. It takes one of three positions:

| Start | Delivers |
| --- | --- |
| `after_cursor` | Changes since the saved position. Use it to resume. |
| `earliest_retained` | Every event still retained, from the oldest. Use it only if [those events cover the state you need](#retention). |
| `live_tail` | Only events committed after the subscription opens. |

`ChainEventsRequest.family` selects which events the stream carries:

- `CHAIN_EVENT_STREAM_FAMILY_VISIBLE`, the default, carries every commit and
  every reorg. A client on this family must handle reorgs.
- `CHAIN_EVENT_STREAM_FAMILY_SETTLED` delivers one `ChainCommitted` whenever
  the settled tip advances. Its range starts one block above the previous
  settled tip and ends at the new settled tip, inclusive. The first
  publication starts at the first stored block. For example, if the settled
  tip moves from 40 to 42 while the visible tip reaches 45, the event covers
  blocks 41 and 42. Its cursor points to block 42. Transitions that leave the
  settled tip in place produce no `ChainCommitted`. A read that finds only
  such transitions ends with one `CursorAdvanced` at the last of them. This
  family never delivers a reorg.

A cursor records its family. With `after_cursor`, the cursor's family applies.
The request's `family` must be left at its default or match the cursor, or the
request fails with `INVALID_ARGUMENT`.

For a Settled stream, check for `zinder-chain-event-family: settled` in the initial gRPC metadata, including when you resume. The Rust client also checks the [supported contract revision](#resume-with-a-cursor) before subscribing.

### Start from a snapshot

A payment service can miss a deposit if it finishes a scan and then subscribes to new events. A block might arrive between those two steps. Use `ChainIndex.ChainEventsResumePoint` to get the snapshot and the cursor together.

A cursor works only with the store that issued it. If a load balancer sends you to servers with separate stores, keep the import, the subscription, and reconnects on one of them.

1. Choose the [event family](#start-a-stream) you will follow. Look for `chain.events.resume_point_v1` in the server’s capabilities. In Rust, call `RemoteChainIndex::chain_events_resume_point`.
2. Import through `through_block`, the visible or settled tip for that family. Pin the reads that accept a pin to `chain_view.chain_epoch`. For transparent addresses, [set these bounds](#read-addresses-at-a-resume-point). Save the result, `store_lineage_id`, and `resume_cursor` together.
3. Subscribe to `ChainEvents` with `start.after_cursor` set to `resume_cursor`. If you imported through block 12 and block 13 arrived during the import, the stream includes block 13.

<details>
<summary>Try it on public Testnet with grpcurl and jq</summary>

Use the [native Testnet server](../reference/public-endpoints.md#check-the-native-api) to get a snapshot and cursor for the visible chain. Keep both commands in the same shell.

```bash
server=testnet.wallet.zfnd.org:443
api=zinder.v1.chain.ChainIndex
position=$(grpcurl -d '{}' "$server" "$api/ChainEventsResumePoint")
printf '%s\n' "$position" | jq '.throughBlock.height'
```

Read the height, then start the stream. Any blocks that arrived in the meantime appear after that position. If the chain has not changed, the command waits for a new event. Press Ctrl+C to stop.

```bash
printf '%s\n' "$position" | jq '{start:{afterCursor:.resumeCursor}}' |
  grpcurl -d @ "$server" "$api/ChainEvents"
```

</details>

### Read addresses at a resume point

On a Visible stream, you can start from history, balances, or unspent outputs.
On a Settled stream, use only history.

| To read | Set | On a Settled stream |
| --- | --- | --- |
| History: `TransparentAddressTxIdsInRange` | `end_height` to `through_block.height` | Stops at the settled tip |
| Balances and unspent outputs: `TransparentAddressBalances`, `TransparentAddressUnspentOutputs`, and `TransparentAddressesUnspentOutputs` | `at_visible_tip` to `chain_view.chain_epoch.visible_tip` | Includes blocks that have not settled |

**On a Settled stream, a balance or unspent output list from the server can give
you the wrong amount.** Suppose the settled tip is block 42 and the visible tip
is block 45. A payment received in block 44 is already in the balance. An
output spent in block 44 is already missing from both answers, and filtering by
height can't bring it back. If a fork replaces block 44, a Settled stream won't
tell you.

If a pinned read fails with `CHAIN_EPOCH_PIN_UNAVAILABLE`, get a new resume point
and read every address again. A newer tip alone won't match your cursor.

History requests don't accept a pin, so a server on another fork could answer.
[Read every page](wallet-data-plane.md#transaction-history) and check its header:

- If the visible tip is below `through_block`, read again from the first page. If
  it stays below, get a new resume point and start again.
- Otherwise, call `BlockIdBySelector` at the height of `through_block`, with
  `at_visible_tip` set to that visible tip. If the hash differs from
  `through_block`, get a new resume point and start again.

## Resume with a cursor

Store a cursor only after your application has durably applied its event.
Then a crash replays the event instead of skipping it. Resume by sending the
stored bytes unchanged in `after_cursor`.

A stream never ends on its own. When the server shuts down, it ends open
streams with `UNAVAILABLE` and `SERVICE_NOT_READY`, and you reconnect with the
last cursor you stored.

The server resumes as follows:

- When the next unseen event is retained, the stream replays from that
  sequence in the cursor's family. Visible streams include retained reorgs.
- When events are missing and a visible cursor's block has been replaced,
  the server can send one synthesized `ChainReorged`. Its `reverted` range
  starts just above a verified common block and ends at the cursor's tip.
  Its `committed` range runs from the same height to the current visible tip.
  The replacement can have settled in the meantime, so
  `committed.chain_epoch.settled_tip` can advance past the common block.
  Apply the replacement before discarding undo state through the new settled tip.
- When events are missing and the cursor still points to the canonical chain,
  or the server cannot establish a common block and a valid replacement range,
  the request fails with `CHAIN_EVENT_CURSOR_EXPIRED`.

A cursor carries up to 32 recorded blocks, most recent first and spaced further
apart going back. If the matching block is below the cursor epoch's settled
tip, the server verifies the settled block against the current chain and starts
the replacement above it. Each delivered epoch advances, and settlement never
moves backward or changes hash at the same height.

The synthesized event carries the current event sequence and a cursor anchored
at the current visible tip. It covers the retained changes through that tip.
The stream continues only with later events. If you disconnect before applying
the replacement, reconnect with your saved cursor and the server computes
recovery against the tip it then serves.

Synthesized-reorg recovery is durable across pruning. The `zinder-client`
Rust SDK requires `contract_revision` 1 or later
(`MIN_SUPPORTED_CONTRACT_REVISION = 1`). Before opening a chain event stream,
`zinder-client` validates `ServerInfo` on the serving channel and rejects a
server below that revision with `FailedPrecondition` before subscribing. If the revision lookup times out
or `ServerInfo` is unavailable, the SDK returns `ServiceUnavailable`.
Reconnect with your last saved cursor.

A `SETTLED` cursor whose block is no longer on the chain is always expired,
because a settled stream never carries a reorg.

An in-place schema upgrade preserves the store’s identity, so you can resume
with a saved cursor while the event is still available. The server checks
both the identity in the cursor and the block its event committed. A rebuilt store, a private backup
restore, or one bootstrapped from a snapshot has a new lineage. On a raw copy
that bypassed restore, the cursor's event names a different block once the copy
re-ingests past the cursor on another branch. The server refuses a cursor that
fails either check with `STORE_REPLACED`, when the stream opens or as a
later item, and never resumes it from the earliest retained event. Discard
the state built from the stream and start again from a new resume point.

## Filter by transparent address

`WalletIndex.TransparentAddressChainEvents` takes the same start position and
family as `ChainEvents`, plus between 1 and 256 transparent-address
selectors for the request's network, each a lock hash or address text as in
the other `WalletIndex` methods. It reads the wallet projection's address index, so only deployments
that serve `WalletIndex` offer it, and they advertise
`wallet.events.transparent_address_chain_v1`. The filter is a hint to skip
quiet blocks, not a per-address feed:

- The stream delivers a `ChainCommitted` only when at least one address has a
  transaction in the committed range.
- A `ChainReorged` always passes, because a client must invalidate cached data
  after any reorg.
- A `CursorAdvanced` always passes. The filtered stream does not add its own
  for the commits it skips. If your addresses stay quiet,
  [renew your saved cursor](#keep-a-cursor-inside-retention) before it expires.

While your subscription is open, the server scans past every examined event,
including a full page of quiet blocks. Delivered events keep their original
cursors, so you can reconnect with a different filter, or resume the same
position on unfiltered `ChainEvents`.

After a hint, refresh the address through the transparent address methods. On a
Settled stream, [use only history](#read-addresses-at-a-resume-point).
If you also scan for post-quantum coins, leave the pool filter empty on
[native compact ranges](wallet-data-plane.md#compact-blocks). Over lightwalletd,
[request `PQ_TRANSPARENT` explicitly](../reference/post-quantum.md#scan-without-sending-an-address).

## Retention

Ingest keeps chain events for `retention.chain_event_retention_hours`, 168
hours (seven days) by default, and prunes older ones without renumbering the
rest. `0` disables pruning. Events that a running projector build has leased
are kept. See [Configuration](../reference/configuration.md).

If the server cannot recover a cursor after pruning, the client gets
`CHAIN_EVENT_CURSOR_EXPIRED`. It must rebuild its state from a new
[resume point](#start-from-a-snapshot). On `ChainEvents`, it can replay from
`earliest_retained` only if the retained events cover all the state it needs.

A slow client never delays a commit. The stream reads retained history, so a
slow client only falls behind, and its cursor can expire.

If you keep up on `ChainEvents` and save every cursor, including those from
`CursorAdvanced`, yours won't expire.

<a id="keep-a-cursor-inside-retention"></a>

### Renew the cursor on a filtered stream

If you follow specific addresses, reconnecting can fail after seven quiet days.
`TransparentAddressChainEvents` sends nothing for a commit that touches none of
your addresses, so your saved cursor can expire. The open stream keeps working,
and you get `CHAIN_EVENT_CURSOR_EXPIRED` only when you reconnect.

Renew the cursor if you haven't saved a new one for half the retention period,
three and a half days by default. Do the same if a reconnect fails with that
error.

1. Call `ChainIndex.ChainEventsResumePoint` with the same family.
2. [Read your addresses again](#read-addresses-at-a-resume-point) at that
   resume point.
3. Save the result, `store_lineage_id`, and `resume_cursor` together.
4. Open a new filtered stream with `start.after_cursor` set to `resume_cursor`.
   Then close the old stream.

**Don't restart a filtered stream from `earliest_retained`.** You can miss
payments from before the oldest retained event. `zinder-client` reports
`RestartFromEarliestRetained` for this error on every chain-event stream. Ignore
that policy on a filtered stream.

## Errors

| Status and reason | Cause | What the client does |
| --- | --- | --- |
| `INVALID_ARGUMENT`, `CHAIN_EVENT_CURSOR_INVALID` | The cursor fails authentication, belongs to another network or family, names a sequence outside the event history, or has an unsupported cursor schema version | Do not retry with this cursor. Restart from a known position. |
| `FAILED_PRECONDITION`, `CHAIN_EVENT_CURSOR_EXPIRED` | The cursor is older than retention, or its chain cannot be matched to the current chain | Rebuild state from a new resume point. On `ChainEvents`, you can replay from `earliest_retained` instead if the retained events cover the state you need. The error detail names the oldest retained sequence. |
| `FAILED_PRECONDITION`, `STORE_REPLACED` | Another store issued the cursor, or the event it names committed a different block in this store's history | Discard the state built from the stream, take a new resume point, and follow from its cursor. `zinder-client` reports `IndexerError::StoreReplaced` with policy `Resnapshot`. |
| `FAILED_PRECONDITION`, `REORG_WINDOW_EXCEEDED` | Ingest found a reorg deeper than its window and stopped following | The server ends every open stream with this status. Reconnect after an operator resolves it. |
| `INVALID_ARGUMENT`, `INVALID_ADDRESS` | A `TransparentAddressChainEvents` address is invalid, or the request has no addresses or more than 256 | Fix the request. |

The full list of reasons and retry rules is in
[Error vocabulary](../reference/error-vocabulary.md). The cursor format is
described in [ADR-0002](../adrs/0002-serialization-and-byte-order.md), and the
design of the stream in [ADR-0013](../adrs/0013-chain-event-streams.md).
Mempool changes have their own stream, `ChainIndex.MempoolEvents`, with the
same start positions. See
[ADR-0012](../adrs/0012-mempool-topology-and-retention.md).
