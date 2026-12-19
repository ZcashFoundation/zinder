# Error vocabulary

This page lists every reason a Zinder gRPC error can carry, the status code it
comes with, and whether a client should retry. It is for client developers who
map Zinder errors to retries, alerts, and operator actions.

## How an error appears on the wire

Start with the gRPC status. For a native API error, look for a
`google.rpc.ErrorInfo` detail with `domain = "zinder.dev"`. Its `reason`
identifies the failure, for example `CHAIN_EPOCH_PIN_UNAVAILABLE`.
Only use the reason when the domain matches. Some errors include more
context in `ErrorInfo.metadata`, `BadRequest.field_violations`,
`PreconditionFailure.violations`, or `ResourceInfo`.

[Listener limits](configuration.md#public-grpc-listeners) can reject a call
before it reaches a handler. These failures have no `ErrorInfo`.

### When a stream stops early

If the response ends partway through a message, tonic reports `INTERNAL`
without `ErrorInfo`, even if the trailers carry a different status.
The Rust SDK treats this as a service interruption. Check
[`retry_policy()`](#retry-dispositions) on the returned error. For example,
an interrupted compact block range can require a [fresh snapshot](../architecture/wallet-data-plane.md#resume-a-range-on-one-branch).

If the client stops reading, Zinder resets the HTTP/2 stream at the send-stall
deadline (`RST_STREAM` with `CANCEL`). Clients built on grpc-go, grpc-java,
and tonic with its `server` feature report `CANCELLED` without `ErrorInfo`.
gRPC Swift on SwiftNIO reports `UNAVAILABLE`. A proxy can change the status
a client sees. `zinder-client` classifies the reset as `RetryPolicy::RetryWithBackoff`.

### When a transaction submission fails

If the reply is incomplete, [check the transaction’s status](../architecture/wallet-data-plane.md#broadcast)
before deciding whether to send it again.

When the node rejects the transaction, the reply carries a
`BroadcastRejectionReason` verdict, as
[ADR-0018](../adrs/0018-transaction-facts-status-and-broadcast.md) describes.

## Retry pushback

Zinder sends `grpc-retry-pushback-ms` as trailing metadata, including on trailers-only responses, when it refuses a call for admission, overload, readiness, or a lost tree-state pin. Wallet listener range admission and `SERVED_VIEW_CHANGED` use a fixed delay of 250 milliseconds, and forwarded transparent UTXO and balance reads use 1,000 milliseconds for `SERVED_TIP_MISMATCH`. Other retryable refusals with pushback use a delay selected from 500 to 1,500 milliseconds. A value of `-1` stops automatic retries on the current call. Examples include a schema mismatch, a [projector parked at its wallet transition limit](readiness.md#projector), and a [writer held at a network upgrade](readiness.md#upgrade-not-decodable). `zinder-client` reports a refusal with `-1` as `RetryPolicy::OperatorActionRequired` and does not retry it.

Apply the delay to calls that your retry policy permits you to retry. A pushback delay alone does not make transaction submission safe to retry. See the [gRPC retry specification](https://github.com/grpc/proposal/blob/master/A6-client-retries.md).

## Retry dispositions

Each reason has one retry disposition:

| Disposition | Meaning |
| --- | --- |
| `RetryAfterBackoff` | A dependency is temporarily unavailable, or the resource may appear after a later commit. Retry with exponential backoff. |
| `NonRetryable` | The same request fails until the request or the deployment changes. |
| `Retryable` | Safe to retry without backoff. |

The Rust client maps each error to a `RetryPolicy`, which is more specific
than the wire disposition:

| `RetryPolicy` | What to do |
| --- | --- |
| `RetryWithBackoff` | Retry with exponential backoff. |
| `RefreshChainEpoch` | Read the current epoch again and restart the whole epoch-bound operation. Retrying the same pinned request fails again, or, while the server still retains that epoch, can serve a branch a reorg replaced. |
| `RestartFromEarliestRetained` | Resubscribe to chain events from the earliest retained event and rebuild derived state from there. |
| `RefreshMempoolSnapshot` | Discard the expired cursor and any partial snapshot. Start a new mempool snapshot and subscribe from its events resume cursor. |
| `OperatorActionRequired` | Alert an operator. Do not retry until the deployment changes. |
| `ClientError` | Fix the request. |
| `Resnapshot` | Discard the state built from the stream, rebuild it from a fresh snapshot, and follow again from the snapshot's position. `IndexerError::ResnapshotRequired` reports it for `FollowBlocks`, and `IndexerError::StoreReplaced` for chain events. |

A `FollowBlocks` stream resolves forks on the server, so a reorg arrives as a `Rewind` step rather than an error. A stream that drops or fails with `RetryWithBackoff` resumes from the last checkpoint the caller saved. `RESNAPSHOT_REQUIRED` is the one error that discards followed state.

`IndexerError::IncompatibleServer` has no wire reason. A handle from `RemoteChainIndex::connect_and_preflight` raises it when the server, or a replacement channel's server, lacks a required capability or speaks a contract revision older than the client supports. It lists every shortfall at once, and its policy is `OperatorActionRequired`.

```rust
use zinder_client::{IndexerError, RetryPolicy};

match error.retry_policy() {
    RetryPolicy::RetryWithBackoff => retry_with_backoff(),
    RetryPolicy::RefreshChainEpoch => {
        if let IndexerError::CompactRangeInterrupted { cause, .. } = &error
            && cause.retry_policy() == RetryPolicy::RetryWithBackoff
        {
            back_off();
        }
        // A raw compact range keeps its sent blocks at or below
        // `error.compact_range_settled_tip()` and reads the rest, or
        // discards them all when it returns `None`.
        restart_at_current_epoch();
    }
    RetryPolicy::RestartFromEarliestRetained => resubscribe_from_earliest(),
    RetryPolicy::RefreshMempoolSnapshot => restart_mempool_snapshot(),
    RetryPolicy::ClientError => fix_request(),
    RetryPolicy::Resnapshot => rebuild_from_snapshot(),
    _ => alert_operator(),
}
```

`IndexerError::CompactRangeInterrupted` reports `RefreshChainEpoch` when its cause can be retried, even when the cause alone would report `RetryWithBackoff`: a range that sent blocks above its settled tip cannot safely retry the same pinned request, because that epoch can still serve a branch a reorg replaced while it is retained. Back off first when the cause asks for it. A terminal cause keeps its policy, such as `ClientError` for a broken stream contract; handle that nested contract error exactly as a bare `MalformedResponse` and keep none of the range's blocks, which is why `compact_range_settled_tip()` returns `None` for it. [Resume a range on one branch](../architecture/wallet-data-plane.md#resume-a-range-on-one-branch) gives the resume rule.

The client converts known reason strings to `ErrorReason` variants and keeps
unknown ones as `ErrorReason::Unknown(String)`. For an unknown reason, it
derives the policy from the status code.

## Reasons

Each section below covers one status code. Its first line gives the wire
disposition and the Rust client's policy.

### `INVALID_ARGUMENT`

`NonRetryable`. Client policy: `ClientError`. When one field is at fault, a
`BadRequest.field_violations` entry names it.

| Reason | Meaning |
| --- | --- |
| `INVALID_BLOCK_RANGE` | `start_height` is above `end_height`. |
| `INVALID_HISTORY_PROOF_REQUEST` | Supply an anchor height and hash, and distinct leaf heights from Heartwood through the anchor's parent. For compact witnesses, supply a visible-tip pin and 1 to 128 consecutive heights from Heartwood. |
| `HISTORY_PROOF_TOO_LARGE` | The history proof exceeds eight heights or the node, header, or byte budget. Request fewer heights. A single witness over the byte limit cannot be served. |
| `BLOCK_RANGE_TOO_LARGE` | A `CompactNullifiersInRange` or `FullBlocksInRange` range asks for more than 1,000 blocks, or a `CompactBlocksInRange` range does on a server that does not advertise `chain.read.wide_compact_block_range_v1`. |
| `SUBTREE_ROOT_RANGE_TOO_LARGE` | `max_entries` is above 1,024. |
| `TRANSPARENT_OUTPOINT_COUNT_OUT_OF_RANGE` | A `TransparentOutpointSpendStatus` request has no outpoints or more than 1,024. |
| `TRANSPARENT_BALANCE_ADDRESS_COUNT_EXCEEDED` | A lightwalletd transparent balance request has no addresses or more than 256. |
| `CHAIN_EVENT_CURSOR_INVALID` | The cursor does not parse, belongs to another network or stream family, disagrees with the requested family, or has an unsupported cursor schema version. |
| `ADDRESS_OUTPUT_CURSOR_INVALID` | The same, for address-output streams. |
| `TRANSPARENT_HISTORY_CURSOR_INVALID` | The same, for transparent-history streams. |
| `SNAPSHOT_PAGE_CURSOR_INVALID` | The same, for `MempoolSnapshot` page cursors. |
| `FOLLOW_CHECKPOINT_INVALID` | A `FollowBlocks` checkpoint does not parse, has an unsupported version, was issued by another store or for another network, or names the other stream family. Nothing was applied. Start from a height or a checkpoint this store issued. `BadRequest` field: `checkpoint`. |
| `INVALID_ADDRESS` | The address is empty, malformed, or for another network, or a `TransparentAddressChainEvents` request has no addresses or more than 256. |
| `UNSUPPORTED_SHIELDED_PROTOCOL` | The wallet protocol does not support the requested shielded protocol. |
| `BROADCAST_TRANSACTION_TOO_LARGE` | The raw transaction is larger than 2,000,000 bytes. |
| `INVALID_CHAIN_STORE_OPTIONS` | `[storage]` is misconfigured. |
| `ARTIFACT_PAYLOAD_TOO_LARGE` | A stored artifact exceeds a size limit. |
| `INVALID_CHAIN_EPOCH_ARTIFACTS` | A commit batch failed structural validation. |

### `FAILED_PRECONDITION`

`NonRetryable`. Client policy: `OperatorActionRequired`, except where the
table says otherwise. Some reasons carry a `PreconditionFailure` violation
with a `type` and `subject`.

| Reason | Meaning |
| --- | --- |
| `CHAIN_EVENT_CURSOR_EXPIRED` | The cursor is older than retained chain events. A consumer that cannot replay the retained window rebuilds from a new `ChainEventsResumePoint` instead. Client policy: `RestartFromEarliestRetained`. |
| `STORE_REPLACED` | A chain-event cursor was issued by another store, such as one the operator rebuilt, restored from a private backup, or bootstrapped from a snapshot, or the event it names committed a different block in this store's history. The server refuses it when the stream opens or as a later item, and never resumes it from the earliest retained event. Discard the state built from the stream, rebuild it from a new `ChainEventsResumePoint`, and follow from its cursor. Violation type `STORE_REPLACED`, subject `cursor`. Client policy: `Resnapshot`. |
| `RESNAPSHOT_REQUIRED` | A `FollowBlocks` stream has no trusted point that reaches the caller's last block, for example after a reorg deeper than the displaced-block archive, or a settled block that left the chain. The stream fails with it at open or sends it as its last item, and no step was applied for it. Discard the followed state, rebuild it from a fresh snapshot, and follow again from the snapshot's height. Violation type `RESNAPSHOT_REQUIRED`, subject `checkpoint`. Client policy: `Resnapshot`. |
| `MEMPOOL_EVENT_CURSOR_EXPIRED` | The event cursor is older than retained mempool events. The client reports `RefreshMempoolSnapshot`. |
| `SNAPSHOT_PAGE_CURSOR_EXPIRED` | The snapshot page cursor is ahead of the writer’s applied events, or its pinned multi-page snapshot is no longer retained after the writer’s applied events moved on. Over PostgreSQL storage, it also means an entry was removed or replaced, or the writer started a new view, during the walk. The client reports `RefreshMempoolSnapshot`. |
| `CHAIN_EPOCH_PIN_UNAVAILABLE` | The pinned epoch is no longer retained, or, for an `at_visible_tip` pin, no current or retained epoch of this reader has that visible tip height and hash. `ExplorerQuery` methods whose pin the wallet reader resolves return it for the same pins. `BlockTransactions` and the block-production methods return `EXPLORER_PRECONDITION_UNSATISFIED` instead ([Explorer epoch pins](../architecture/explorer-plane.md#epoch-pins)). A `TransparentAddressUnspentOutputs` or `FullBlocksInRange` stream can also end with it after sending items, when its serving pair is released or replaced; discard the partial result and read again at a newer epoch. A `CompactNullifiersInRange` stream ends with it after sending items when its epoch leaves retention; it sent only blocks of its header epoch, so resume it from the header's settled tip. A `CompactBlocksInRange` stream ends with it after sending items only when blocks above its header's settled tip changed, and its metadata then repeats that settled tip as `settled_tip_height` and `settled_tip_hash`. For either range, the settled tip is a settlement cutoff, not the last block sent: keep the sent blocks at or below it, discard the sent blocks above it, and read every requested height you did not keep at a newer epoch, as [Resume a range on one branch](../architecture/wallet-data-plane.md#resume-a-range-on-one-branch) describes. `zinder-client` reports a range that ends this way as `IndexerError::CompactRangeEpochUnavailable`. `MempoolSnapshot` and a mempool `Transaction` lookup return it while the writer's mempool has not yet caught up with a new tip ([Mempool](../architecture/wallet-data-plane.md#mempool)). Client policy: `RefreshChainEpoch`. |
| `SCHEMA_MISMATCH` | The store's schema does not match the running binary. |
| `HISTORY_ANCHOR_UNAVAILABLE` | The anchor falls outside the selected view or its hash differs from the stored header. Check the trusted hash and whether the reader has caught up. The client treats this as `ClientError`. |
| `SCHEMA_TOO_NEW` | A newer Zinder wrote the store. Rolling back is unsafe. |
| `REORG_WINDOW_EXCEEDED` | Ingest stopped following a fork deeper than the reorg window. PostgreSQL readers refuse calls until a writer confirms the stored tip or commits a valid replacement and clears the halt. Native query ends open `ChainEvents`, `TransparentAddressChainEvents`, `FollowBlocks`, and `MempoolEvents` streams with this status. The lightwalletd adapter ends `GetMempoolStream` with it too. The response includes `readiness_cause`, `replacement_depth_blocks`, `reorg_window_blocks`, and `covered_depth_blocks` when known. |
| `CHAIN_EPOCH_CONFLICT` | The writer and a reader disagree about a chain epoch. |
| `CHAIN_EPOCH_NETWORK_MISMATCH` | The store belongs to a different network. |
| `MATERIALIZED_VIEW_UNAVAILABLE` | A required wallet projection or explorer view is not configured. Violation subject: the capability. |
| `ENDPOINT_CAPABILITY_UNAVAILABLE` | The endpoint lacks the required capability or cannot use it for the requested data. For example, an endpoint that advertises compact block witnesses can still encounter an [unsupported transaction version](../architecture/wallet-data-plane.md#compact-witness-encoding). The violation subject names the capability. |
| `DEPENDENCY_NOT_CONFIGURED` | An explorer request needs a dependency that is not configured: the canonical store, a materialized view, or a wallet query endpoint. Waiting never clears it. |
| `NODE_CAPABILITY_MISSING` | The node lacks a capability the request needs: broadcast, or a read forwarded to a node that cannot answer it, such as an address lookup on a node without transparent address indexes. Retrying the same node never clears it. A forwarded lightwalletd lookup naming a script address, alone or with post-quantum addresses, also returns this reason when the node cannot read an address. Two [post-quantum lookups](lightwalletd-compatibility.md#post-quantum-addresses) return `UNIMPLEMENTED` instead: any lookup naming a valid post-quantum address while `pqTransparentSupport` is false, whatever else it names, and a forwarded lookup naming only post-quantum addresses when the node cannot read one. |
| `EXPLORER_PRECONDITION_UNSATISFIED` | An explorer read cannot serve the requested transaction or block state. It includes an epoch pin that `BlockTransactions` or a block-production method cannot serve, and a `BlockDetail` hash whose block the views have replaced or not yet applied at the epoch the read resolved ([Explorer epoch pins](../architecture/explorer-plane.md#epoch-pins)). |
| `CANONICAL_HISTORY_UNAVAILABLE` | The store's history starts at a checkpoint, so a transaction lookup, `TransparentOutpointSpendStatus` miss, or transparent address history range reaching below the checkpoint cannot prove an absence or complete history. An unpinned transaction lookup checks the live mempool first. Metadata: `first_available_height`. Client policy: `OperatorActionRequired`. A store with complete history answers with a proven absence instead. |

### `NOT_FOUND`

`RetryAfterBackoff`, because the resource may appear after a later commit.
Client policy: `RetryWithBackoff`. Some reasons carry `ResourceInfo`, whose
`resource_type` is an artifact family label such as `compact_block` or
`chain_epoch`.

| Reason | Meaning |
| --- | --- |
| `ARTIFACT_UNAVAILABLE` | An artifact is missing at the visible epoch. A block-range read names the first height above the visible tip or below the retained floor. A subtree-root read names the first completed root below the store's subtree-root coverage. Explorer reads return it for a view row not yet materialized. `ResourceInfo`: family and key. |
| `CHAIN_EPOCH_MISSING` | The epoch is not retained, or, for an unpinned `Transaction` miss, the writer's mempool answered at a different epoch than this reader. Over PostgreSQL storage, any mempool read also returns it when the writer's mempool tables answer at an epoch this reader does not retain. `ResourceInfo`: `chain_epoch`. |
| `BLOCK_NOT_IN_BEST_CHAIN` | No visible best-chain block matches the selector. Unknown and reorged-out selectors look the same. |
| `TRANSACTION_NOT_FOUND` | A proven absence from `ChainIndex.Transaction`. The transaction is in neither the answering epoch's chain nor, for an unpinned lookup, the writer's mempool at that epoch, and the store has complete history. It is an answer, not a failure. Metadata: `chain_epoch_id`, `first_covered_height` (always `1`), `visible_tip_height`, `visible_tip_hash` (RPC byte order), and `covers_mempool`. `zinder-client` checks the visible tip against the request's pin. |

On `ChainIndex.Transaction`, only `TRANSACTION_NOT_FOUND` reports an
absence. Any other `NOT_FOUND` reason on that method is a failure and says
nothing about whether the transaction exists.

### `DATA_LOSS`

`NonRetryable`. Client policy: `OperatorActionRequired`. Page on-call: stored
data may be corrupt.

| Reason | Meaning |
| --- | --- |
| `COMPACT_BLOCK_PAYLOAD_MALFORMED` | A stored compact block failed to decode. |
| `ARTIFACT_CORRUPT` | A stored artifact has an invalid checksum or shape, a PostgreSQL compact block range reached a gap in the settled segment catalog, or a federated response carried an unusable value, such as a missing outpoint or an out-of-range amount. A consensus header or history proof read also returns this reason when a header is missing at a retained height. Report the missing header to the operator. |

### `RESOURCE_EXHAUSTED`

`RetryAfterBackoff`. Client policy: `RetryWithBackoff`.

| Reason | Meaning |
| --- | --- |
| `HISTORY_PROOF_LIMIT_REACHED` | The shared proof, compact witness, and consensus header queue is full or the 150 ms admission deadline expired while waiting for a slot or the next permitted start. Retry with backoff. |
| `TREE_STATE_REPLAY_LIMIT_REACHED` | `TreeStateAtHeight` named a height without a stored checkpoint while the server was already rebuilding one tree state per CPU, and either no rebuild slot freed within the wait (2 seconds by default) or every waiting place was already taken (64 per slot by default), in which case the request is refused at once. A height with a stored checkpoint is never refused this way. |
| `COMPACT_BLOCK_STREAM_LIMIT_REACHED` | Native `CompactBlocksInRange`, `CompactNullifiersInRange`, or `FollowBlocks` was refused because the server already serves its limit of open compact-block streams (100 by default). A slot frees when an open stream ends or the client drops it and its outstanding read finishes, or when a `FollowBlocks` stream has caught up and its client has read every queued step. The lightwalletd `GetBlockRange` has its own limit and does not carry this reason. |
| `FORWARDED_READ_LIMIT_REACHED` | A wallet read the server forwards to its node, such as a mined transaction body the store omits, found every slot of its kind taken, and either no slot freed within `query.forwarded_read_wait_ms` (10 seconds by default) or every waiting place was already taken (64 per slot by default), in which case the request is refused at once. The lightwalletd surface refuses the same reads with `UNAVAILABLE` and no reason. The server logs a [`forwarded_read_refused`](metrics.md#forwarded-reads) warning naming the setting that bounds each kind and reason refused. |

Lightwalletd `GetTreeState` reports replay admission refusals as `UNAVAILABLE`
without an error reason. See [RPC wait budgets](lightwalletd-compatibility.md#rpc-wait-budgets)
for PostgreSQL admission and the unary deadline.

### `UNAVAILABLE`

`RetryAfterBackoff`, except `SERVED_VIEW_CHANGED`, which is `Retryable`.
Client policy: `RetryWithBackoff`, except a refusal with
`grpc-retry-pushback-ms: -1` or the `upgrade_not_decodable` readiness cause,
which is `OperatorActionRequired`.

| Reason | Meaning |
| --- | --- |
| `BLOCK_RANGE_ADMISSION_REFUSED` | The public wallet listener refused a native `CompactBlocksInRange`, `CompactNullifiersInRange`, `FullBlocksInRange`, or `FollowBlocks` call because its client quota or tracking table was full, or the listener was shedding new ranges. The response attaches `grpc-retry-pushback-ms: 250`. Back off and retry on the existing connection. Lightwalletd range refusals carry the same code and pushback without `zinder.dev` ErrorInfo. |
| `NODE_UNAVAILABLE` | The node is unreachable or failing. A broadcast also returns it, without sending, until one configured endpoint passes first-contact verification and whenever every verified endpoint is unreachable. The writer's mempool returns it while it hydrates from the node, and the writer returns it when its node fails a value-pool read. Query forwards both. Over PostgreSQL storage, query returns it for mempool calls while the writer's mempool heartbeat has expired. |
| `NODE_RATE_LIMITED` | The node refused a forwarded call with HTTP 429 because it already holds its JSON-RPC connection limit, 100 by default on Zebra. The node is up. The response carries [retry pushback](#retry-pushback). A broadcast tries the next verified endpoint first and returns this reason only when no endpoint accepted the transaction. |
| `TRANSACTION_BODY_UNAVAILABLE` | The store locates a mined transaction it keeps no body for, and the node that supplies omitted bodies did not return it: a pruned node no longer stores it, or the node has not reached or no longer holds the block. `ChainIndex.Transaction` and lightwalletd `GetTransaction` both return it; a `ChainIndex.Transaction` request that sets `status_only` never does, and answers with the mined location instead. Lightwalletd `GetTransaction` also returns it with retry pushback when the body read exceeds its deadline after resolving the canonical location. On a store that only pruned nodes back, a pruned body stays unavailable until ingest and the reader use an archive node. |
| `SERVED_TIP_MISMATCH` | A forwarded transparent UTXO or balance lookup in light-wallet serving answered at a different tip than the reader's served tip, or consecutive UTXO pages disagreed at that tip. Lightwalletd tree-state reads also return this reason when the pinned epoch becomes unavailable. Retry after the delay in [retry pushback](#retry-pushback). |
| `SERVED_VIEW_CHANGED` | A light-wallet broadcast was refused before Zinder sent it, because the served chain view kept changing while Zinder verified its node. Resending is safe because this call made no submission. The response carries `grpc-retry-pushback-ms: 250`. Lightwalletd `SendTransaction` returns the same reason. A failure after Zinder sent the transaction keeps its node reason, such as `NODE_UNAVAILABLE`, because the node may hold the transaction. |
| `STORAGE_UNAVAILABLE` | Local storage cannot serve the request. Tree-state replay returns this reason when a required checkpoint or retained header is missing, block linkage fails, or the commitments do not reach the recorded tree sizes. Both engines return this reason when a completed subtree root is missing within the store's coverage. PostgreSQL also returns it when the completing block's header is missing. A compact block range returns it when a live block inside retained history is missing. Native query forwards this reason for mempool reads, value-pool reads, and stream establishment when the writer’s store owner stalls or stops. The writer reserves up to one second of the caller’s deadline to return the refusal. Reads without a deadline and owner writes retain the 60-second bound. |
| `UPSTREAM_UNREACHABLE` | A configured federated endpoint, such as the explorer's wallet query endpoint or native query's ingest control, is temporarily unreachable. |
| `SERVICE_NOT_READY` | The process is alive but not ready. Metadata: `readiness_cause`, a label from [Readiness](readiness.md#readiness-causes). With `canonical_store_damaged`, retrying does not succeed until an operator rebuilds the canonical store. With `upgrade_not_decodable`, only the [requests whose answer depends on the chain tip](readiness.md#upgrade-not-decodable) fail. Their metadata adds `undecodable_height`, the first block ingest cannot decode, `consensus_branch_id`, the branch the node activates there as 8 lowercase hex digits, and, when ingest refused a transaction format or bundle rather than the branch, `transaction_version`, the refused transaction's version in decimal. The response carries `grpc-retry-pushback-ms: -1`, because retrying does not succeed until an operator upgrades Zinder or the node stops serving that block. |
| `NO_VISIBLE_CHAIN_EPOCH` | No chain epoch has been committed yet. |
| `BROADCAST_BUDGET_EXHAUSTED` | The process is already broadcasting its 16 MiB budget of transaction bytes. Covers lightwalletd `SendTransaction` too. The broadcast never reached a node. |
| `BLOCKING_TASK_FAILED` | An internal background task failed. |
| `UNSUPPORTED_CHAIN_EVENT` | This binary cannot represent the requested event variant. |
| `UNSUPPORTED_BLOCK_SELECTOR` | This binary cannot represent the requested selector. |
| `UNSUPPORTED_TRANSACTION_STATUS` | A transaction status cannot be encoded on the wire. |
| `UNSUPPORTED_WALLET_ENCODING` | A value has no representation in the wallet protocol, or a single mempool entry exceeds the `MempoolSnapshot` response budget. |

On PostgreSQL light-wallet serving, [`GetTransaction`](lightwalletd-compatibility.md#gettransaction)
returns `UNAVAILABLE` with [retry pushback](#retry-pushback) when the mempool
heartbeat is unavailable or the certification wait expires. These refusals
carry a status message. Retry with backoff.

### `UNIMPLEMENTED`

`NonRetryable`. Client policy: `OperatorActionRequired`.

| Reason | Meaning |
| --- | --- |
| `EXPLORER_METHOD_DISABLED` | The configured explorer views omit the view this method needs. |

### `INTERNAL`

For the reasons below, the server reports `NonRetryable` and the Rust client
returns `OperatorActionRequired`.
For an `INTERNAL` status without a Zinder reason, check for an
[interrupted response](#when-a-stream-stops-early).

| Reason | Meaning |
| --- | --- |
| `ENTROPY_UNAVAILABLE` | The process cannot read operating-system entropy. |
| `EXPLORER_INTERNAL` | An explorer read hit an unexpected condition, such as a stored view record that fails to decode or a wallet response missing a required field. |
| `ERROR_REASON_UNSPECIFIED` | The default value, never sent on purpose. Report it as a Zinder bug. |

The Rust client keeps an explicitly received `ERROR_REASON_UNSPECIFIED` in
`IndexerError::RemoteFailure`. Do not read `IndexerError::reason() == None` as
a missing wire reason: coarser variants such as `IndexerError::NotFound` do
not keep their original reason.

## Stability

A new reason gets a new scalar value. Renaming, removing, or changing the
meaning of a reason is a breaking change: it increments `contract_revision`
and reserves the removed name and value.
