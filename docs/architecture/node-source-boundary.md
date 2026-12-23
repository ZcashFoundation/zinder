# Node source boundary

This page explains how Zinder talks to a Zcash node: what it needs from the
node, how it authenticates, how it learns what the node supports, and how it
reports node failures. It is for operators choosing and configuring a node and
for contributors changing the `zinder-source` crate.

`zinder-source` is the only code that talks to a node. It owns the transport,
authentication, node response types, capability discovery, and the decoding of
block and transaction bytes. It returns Zinder types and typed `SourceError`
values. The caller decides whether to retry, switch nodes, or exit. Storage
code reads local stores. Light-wallet
handlers use `zinder-source` for the node-backed methods described in
[Lightwalletd compatibility](../reference/lightwalletd-compatibility.md#runtime-serving-selection). See
[ADR-0006](../adrs/0006-node-source-boundary.md).

## Node adapters

Zinder certifies Zebra and Zakura. Zakura speaks Zebra's JSON-RPC and indexer
gRPC protocols, so one set of adapters serves both, and recognizes each node's
own refusal messages.

| Type | Role | Selected when |
| --- | --- | --- |
| `ZebraJsonRpcSource` | Blocks, block batches, tip, tree states, subtree roots, value pools, health, broadcast, transparent-address lookups | Default (`ingest.source = "zebra-json-rpc"`); always provides the control plane |
| `ZebraIndexerBlockSource` | Binary unary `GetBlock` raw-block reads paired with the JSON-RPC control plane | `ingest.source = "zebra-indexer-grpc"` with `node.indexer_grpc_addr` set |
| `ZebraIndexerMempoolSource` | Streaming mempool events | `node.indexer_grpc_addr` is set |
| `JsonRpcMempoolSource` | Polling mempool | No indexer endpoint is set |
| `ZebraIndexerChainTipSource` | Tip notifications over indexer gRPC | Enabled on RocksDB when `node.indexer_grpc_addr` is set (PostgreSQL and unconfigured endpoints fall back to polling) |

JSON-RPC is always required. Setting `node.indexer_grpc_addr` switches mempool
updates to streaming and allows `ingest.source = "zebra-indexer-grpc"` to fetch
raw blocks as binary protobuf payloads instead of JSON-RPC hex strings.
Point the indexer and JSON-RPC endpoints at the same node. Only after snapshot
certification does the streaming source retry a missing transaction announced
by `ADDED`, until a later change supersedes it or the [retry budget](../reference/metrics.md) runs out.

The JSON-RPC library exposes no connection-pool limit, so every concurrent call
can open another HTTP connection. `ZebraJsonRpcSource` therefore admits its
calls through `node.max_concurrent_requests` slots, shared by every clone of
the source. A call waits for a slot for at most its own timeout. A
`sendrawtransaction` call counts that wait against its timeout,
`node.broadcast_timeout_secs` or else `node.request_timeout_secs`, so a queued
broadcast never runs longer than one timeout. Readiness probes use one slot of
their own: the tip and `getblockchaininfo` reads, and in lightwalletd serving
the node verification the probe runs first. Every node verification a reader
shares with its readiness probe also uses that slot: the light-wallet schedule
check and each broadcast endpoint's verification, whether a request or the
probe starts it. Calls that hold every shared slot therefore never delay a
readiness probe. The post-quantum support probe of light-wallet serving has a
slot of its own too. It can run for a whole request timeout, so in the shared
budget it could hold up a wallet's call, and in the readiness slot it could
hold up readiness.
[Configuration](../reference/configuration.md#the-node-sections) gives the
default and the sizing rule.

## The `NodeSource` contract

`NodeSource` is the trait ingest reads the chain through. It provides:

- bounded batches of connected blocks for construction;
- one block by height, for following and reorg walks;
- the tip as height and hash from one observation (`tip_id`);
- tree states and shielded subtree roots;
- chain-wide and per-block value-pool balances;
- the node's readiness, capabilities, activation table, and storage mode.

A height alone never identifies a block across a reorg, so callers pair it with
the hash. `fetch_chain_checkpoint_for_block` asks for a block's tree state by
that block's hash. A node that no longer has the block on its best chain
refuses, and the source reports `BlockUnavailable` instead of a tree state for
another block. Subtree roots have no hash-keyed request, so ingest stores roots
it derives itself and uses the node's only as a cross-check.

`TransactionBroadcaster` is a separate trait, because broadcasting is a
command, not an observation. A runtime built without one returns
`TransactionBroadcastDisabled`.

`ZebraJsonRpcSource` fetches blocks for construction as one JSON-RPC batch.
Zakura refuses more than 1,000 entries per batch, so ingest rejects
`ingest.construction.source_segment_max_blocks` above 1,000. When a batch
response exceeds `node.max_response_bytes`, or the node answers the batch with
a single error, the source splits the height range in half and retries each
half. It logs `source_chain_segment_split`.

## Decoding blocks and transactions

`zinder_source::decode` is the indexer’s decoder of record for consensus bytes.
Ingest construction, following, and reorg replacement, the mempool, snapshot
attestation, broadcast transaction ID recovery, Darkside fixtures, and the
Cipherscan coinbase reader all decode through it.

- `decode_block` returns a `DecodedBlock` only after the block's transaction
  IDs hash to its header Merkle root with no ID repeated.
- `decode_block_header` reads only the header, for a caller that needs a
  block's identity.
- `decode_transaction` refuses bytes after the transaction.
  `decode_transaction_prefix` reads the transaction at the start of a longer
  buffer, as a node's raw-transaction parser does.

The decoded handles answer with `zinder-core` values, such as transaction IDs,
block hashes, headers, compact transaction data, and public transaction facts.
No decoding-library type appears in their signatures. A failure is a
`DecodeError` that names one of these:

- malformed bytes
- an unsupported transaction format
- an unknown consensus branch
- a version 7 bundle type or bundle variant this build does not decode
- a version 7 post-quantum output format and scheme pair this build does not
  define
- trailing bytes
- a missing coinbase
- a Merkle root mismatch
- a repeated transaction ID

Every transaction decodes through `zebra-chain` (`20.0.0`), whose transaction
wraps the `zcash_primitives` (`0.32.1`) transaction
([ADR-0006](../adrs/0006-node-source-boundary.md) decision 4). For version 7,
Zinder reads the ZIP 248 format with group ID `0x8787A320`, post-quantum
transparent input and output lists, and ZIP 233 NSM value pool deltas (bundle
type 6). The older `0xFFFFFFF7` placeholder triggers an upgrade hold.

When `zebra-chain` refuses a version 7 transaction, the decoder rereads the
bytes with the ZIP 248 byte layer to name the rule they break. A transaction
that decodes never takes that path.

`DecodeError::newer_protocol` identifies these refusals.

- A version 5 or later transaction names a consensus branch the pinned library does not know.
- An Overwintered transaction uses a version above 7.
- A version 7 transaction uses a different version group ID.
- A version 7 transaction uses an unregistered or reserved bundle type, or a bundle variant other than 0.
- A version 7 post-quantum output uses a format and scheme pair other than format 0, scheme 1 (Bonsai). The decoder identifies the pair only when replacing it with a defined pair lets the transaction decode. A transaction whose bytes still fail to decode is malformed.

The decoder steps over an unregistered bundle's payloads by their declared
lengths only to name its type. It does not return the rest of the transaction,
because ZIP 248 leaves a bundle's effects digest to the ZIP that registers the
bundle. Without that digest the transaction has no computable ID, so the
block's Merkle root cannot be checked.

The decoder applies the pinned library's version 7 transaction rules, which
its parser leaves to the caller, and refuses a transaction that is not a
coinbase but spends the null outpoint. Each
transparent input list holds at most 65,536 inputs. Previous outputs must be
unique across both lists, and the combined transparent output value must fit
within `MAX_MONEY`. See [upgrade holds](chain-ingestion.md#blocks-this-release-cannot-decode)
for how ingest handles a refusal in a block.

The decoder reads no byte past `MAX_BLOCK_BYTES` (2,000,000), the most a
block holds, and classifies a refusal from the bytes before it. A block or
transaction longer than that is malformed, even when its first bytes name a
newer protocol.

A version 7 transaction adds facts that earlier versions lack:

- Post-quantum transparent outputs follow the script outputs in one output
  index space. With `n` script outputs, the `j`-th post-quantum output has
  index `n + j`. Its lock carries a format, a scheme, and a 32-byte
  commitment instead of a script.
- Post-quantum inputs spend outpoints. The decoder lists them apart from
  script inputs.
- The transparent bundle encodes a lock time only when the transaction has a
  script or post-quantum transparent input. A non-final sequence number on
  either kind of input enables it.
- The fee is explicit: the negated value of the fee bundle.
- Any ZIP 233 NSM removal (bundle type 6) is explicit: the negated value of
  its value pool delta, carried separately from the paid fee.
- A coinbase states its height and its lockbox deposits in its coinbase
  bundle.

The `decoder_containment` integration test in `zinder-source` ensures production code outside `zinder_source::decode` (and `scan/legacy.rs` for portable version-4 scan verification) does not call parsing-library decoders or depend on `zinder-testkit`/`zinder-bench`; see `crates/zinder-source/tests/integration/decoder_containment.rs` for the allowlist.

### Compact scan transaction bytes

The indexer derives `compact_transaction_openings` from blocks that already
passed admission. Zebra reads the header and transaction count. The pinned
librustzcash byte reader supplies the transaction fields for hashing without
a second pass over curve points. This projection cannot admit a block or
change the transaction IDs stored by ingest.

On the wallet side, a version 4 transaction ID covers its serialized bytes.
The [scan verifier](wallet-data-plane.md#authenticate-a-shielded-scan) checks
the header and Merkle root before reading those bytes. The containment test
permits only `zcash_primitives::transaction::bytes::TransactionBytes::read`
and its type in the portable verifier's `scan/legacy.rs`. It rejects the
same call elsewhere and rejects other decode entry points in that file.

## Transparent address lookups

The source exposes the transparent address methods below. Light-wallet
serving queries the index for transaction IDs and unspent outputs. It
calculates confirmed balances from the verified outputs.

| Method | Node RPC | Returns |
| --- | --- | --- |
| `fetch_transparent_address_balance` | `getaddressbalance` | Unspent balance and total received |
| `fetch_transparent_address_transaction_ids` | `getaddresstxids` | Transaction ids in a height range, in chain order |
| `fetch_transparent_address_utxos` | `getaddressutxos` | Every unspent output at or above a height, in chain order, and the tip the node answered at |
| `fetch_transparent_address_utxo_prefix` | `getaddressutxos` | The first `max_rows` unspent outputs at or above a height, in chain order |
| `fetch_transparent_address_utxo_page` | `getaddressutxos` | A chain-ordered prefix, including extra rows the node supplied, whether it covers every match, and the tip the node answered at |

Every method takes a `TransparentAddressLookup`: 1 to 10,000 distinct
receivers of the source's network. A receiver is a P2PKH or P2SH address, or
a post-quantum key named by its [lookup string](wallet-data-plane.md#transparent-address-data).
The source sends each receiver's canonical text: the `Base58Check` address,
or the lowercase lookup string that holds the post-quantum receiver alone.
TEX addresses are refused, because the index holds the P2PKH address a TEX
address encodes; Zebra refuses one and Zakura matches nothing for it. Zebra
8.0.1 and Zakura 1.10.2 answer differently, and the source gives both the
same result:

- **Row limit.** One answer holds at most 100,000 rows. Zebra refuses a
  larger `getaddresstxids` answer, and a larger `getaddressutxos` answer when
  `maxEntries` is zero. Zakura has no limit, so the source counts the rows
  that match and refuses more than 100,000. Both are reported as
  `TransparentAddressRowLimitExceeded`, and the caller narrows the lookup: a
  shorter height range for transaction ids, or fewer addresses for unspent
  outputs.
- **Height range.** Both nodes clamp `getaddresstxids` heights to the tip they
  see when they answer, and read an end height of zero as the tip. The source
  reads the tip first, returns nothing for a range above it, and sends no
  request for a range that ends at genesis, which neither node indexes. It
  reads the tip again after the request and keeps the answer only when both
  reads name the same block, because a tip that fell below the range in
  between makes the node answer with its new tip's transactions. It treats a
  refusal of the answer's size the same way, because that refusal may be for
  the new tip's range. After three attempts whose tip changed, it reports
  `ChainTipChangedDuringFetch`, classed `upstream_view_changed`.
- **Answer chain.** Neither node reports the chain a `getaddresstxids` answer
  describes. The caller names a block the answer's chain must hold, and the
  source reads the node's hash at that block's height immediately before and
  after each request. A hash read that names another block, or a tip read
  below that block's height, reports `ChainTipChangedDuringFetch`, so a
  rollback the node recovers from is never answered as an empty range.
- **Complete unspent outputs.** `fetch_transparent_address_utxos` sends
  `maxEntries` zero, the only value for which Zebra refuses a lookup over the
  row limit. With a positive `maxEntries`, Zebra returns that many outputs and
  does not say whether more match.
- **Prefix of unspent outputs.** `fetch_transparent_address_utxo_prefix`
  sends `startHeight` and `maxEntries`, which Zebra applies to its index scan.
  Zakura ignores both and returns every unspent output, so the source drops
  the rows below the start height and truncates the rest. A full prefix may
  have more outputs after it, and no later lookup resumes losslessly: the node
  pages only by height, and one block can hold more matching outputs than one
  prefix. The page method retains extra matching rows up to the same
  100,000-row cap, so callers can use rows Zakura has already sent. A page
  that reaches the local cap with more matching rows is incomplete.
- **Answer tip.** Every `getaddressutxos` request sets `chainInfo`, and both
  nodes then return the hash and height of the tip the outputs describe. The
  source returns that tip with the outputs, so a caller can bind the answer
  to a chain view. `getaddressbalance` has no such field on either node.
- **Response size.** An answer above `node.max_response_bytes` is reported as
  `SourceResponseTooLarge`. Zakura's unspent-output answer counts in full,
  even for a prefix or a high start height. Either node answers JSON-RPC error
  -32008 instead of an answer above its own `rpc.max_response_body_size`. The
  source reports that refusal as `NodeResponseTooLarge`, classed
  `configuration`, because the same request to the same node fails the same
  way.

The source checks every unspent-output row the node returns, including the
rows it drops below the start height or past a prefix. A row must name a
receiver of the lookup. A row for an address must carry a P2PKH or P2SH
script that pays that address, the address both nodes' indexes derive from
the script. A row for a post-quantum key names its lookup string and carries
an empty script, because a post-quantum coin has no script. Each
`SourceTransparentUnspentOutput` returns its receiver, and `lock()` gives the
address's script or the post-quantum lock. Rows must
be in chain order: by height, with each transaction's outputs together and
in increasing index order, so no outpoint repeats. Any other row is reported
as `SourceProtocolMismatch`, as is an answer of another shape, such as a
balance without `received`. That class is `protocol_mismatch`, not
`node_unreachable`, so such an answer does not count toward the client
rebuild described under [Authentication](#authentication).

Both nodes refuse an address lookup with code -1 and a message containing
`state was committing a block` when they commit a block while reading their
index. The source reports that refusal as `BlockCommittedDuringRead`,
classed `upstream_view_changed`, and the caller retries the same node.

A Zakura node in pruned storage mode with checkpoint sync stops maintaining its
transparent indexes and refuses `getaddressbalance`, `getaddresstxids`, and
`getaddressutxos`. The source reports that refusal, and a node without the
methods, as `TransparentAddressIndexesUnavailable`.

Both nodes answer an address they cannot parse with code -5. The source
validates every address before it forwards a lookup, so this refusal means the
node does not support that kind of address, such as a post-quantum lookup
string sent to Zebra 7.1.0. The source reports it as
`TransparentAddressUnreadableByNode`. Like `TransparentAddressIndexesUnavailable`,
it is classed `capability_missing`, because retrying the same node cannot
succeed.

For address history and cold mined-transaction reads,
`fetch_mined_transaction_bytes` reads the serialized bytes and mined block from
one verbose `getrawtransaction` reply. It checks the returned transaction ID
against the request. A missing, mempool, or side-chain transaction has no
best-chain location. `fetch_mined_transaction_bytes_batch` sends up to 32
transactions per JSON-RPC array batch using `Box<RawValue>` with 64 KiB
decoded-size blocking offload, splits oversized batch replies recursively down
to singletons, falls back to sequential calls on non-array replies, and reports
each entry independently (including singleton errors). When eight or more
distinct cold misses share a block, `ForwardedReadLimit` calls
`fetch_block_transactions` to coalesce them into one verified `getblock` read
and falls back to batched `getrawtransaction` on non-rate-limit failures or
missing entries.

## Capabilities

Ingest learns what a node supports from the methods it lists in `rpc.discover`,
not from its version. A node that does not answer `rpc.discover` fails the
check. The capabilities are `best_chain_blocks`,
`source_chain_segments`, `tip_id`, `tree_state`, `subtree_roots`,
`settled_tip_height`, `readiness_probe`, `transaction_broadcast`, `json_rpc`,
`openrpc_discovery`, `chain_value_pools`, `block_value_pool_balances`,
`historical_block_bodies`, and `standard_fee`. They are distinct from the client-facing strings in
[Capabilities](../reference/capabilities.md).

`historical_block_bodies` means the node keeps every block. The source grants
it only when `getblockchaininfo` reports `pruned: false`. A failed call or a
missing field withholds it. Zebra always reports `pruned: false`; Zakura
reports `pruned: true` in its pruned mode.

`NodeSource::fetch_storage_mode` reports the storage itself. A pruned node's
`pruneheight` becomes its earliest retained height: the inclusive start of
the contiguous block bodies it keeps through its tip. The horizon is
unverifiable when `pruneheight` is missing, null, not an unsigned 32-bit
integer, or above the `blocks` tip of the same response. An archive report
carries no horizon, so `pruned: false` beside a non-null `pruneheight`
contradicts itself and is classified as an unverifiable horizon, not as
archive storage.

Ingest requires `json_rpc`, `best_chain_blocks`, `tip_id`, `tree_state`,
`subtree_roots`, and `historical_block_bodies`. Without one, ingest does not
start, and readiness reports `node_capability_missing`. A node without
`historical_block_bodies` can still follow an existing READY store when its
earliest retained height reaches the store's recovery floor; see
[Chain ingestion](chain-ingestion.md#what-ingest-checks-before-it-writes).

A reader that broadcasts verifies each node on first contact instead:

- `rpc.discover` must list `sendrawtransaction`;
- the node's activation table must agree with the store's schedule through the
  height a new transaction targets, one above the store's tip;
- the node's best chain must hold the store's tip block.

A node that fails one of the first two checks is excluded and logs
`wallet_node_excluded`. It is verified again after 30 seconds, and each later
exclusion doubles the wait, up to 5 minutes. Any other failure is retried at
the next attempt. A broadcast goes only to a verified node. While none is verified, it fails with
`NodeUnavailable` and sends nothing, so a transaction never reaches a node on
another network or chain. See
[ADR-0015](../adrs/0015-wallet-runtime-composition.md).

## Errors

`SourceFailureClass` groups node errors for recovery and readiness:

| Class | Meaning |
| --- | --- |
| `node_unreachable` | The endpoint cannot be reached, refused the credentials, or is warming up |
| `node_rate_limited` | The node refused the call with HTTP 429 because it holds its connection limit |
| `upstream_view_changed` | The node's best chain changed during the operation |
| `stream_disconnected` | An indexer subscription disconnected |
| `capability_missing` | The node cannot provide a required operation |
| `protocol_mismatch` | A response violates the expected wire contract |
| `malformed` | Node bytes cannot be parsed |
| `configuration` | The adapter configuration or a request limit refused the operation |

Malformed replies and mismatched response IDs on ingest chain reads report
`protocol_mismatch`. These reads include `getbestblockheightandhash`, raw
block reads, hash-keyed `z_gettreestate` checkpoints, and
`z_getsubtreesbyindex` ranges. A non-JSON HTTP 200 response to one of these
reads, such as a proxy's HTML maintenance page, stops construction and does
not count toward a follower switch. The storage-mode read of
`getblockchaininfo` is not one of them: an unreadable reply, an HTML page or
an invalid `pruned` field included, reports `node_unreachable` and counts
toward a switch, while a readable reply with an unverifiable horizon or no
storage mode takes the retained-history hold. Mempool tip fences and readiness probes read the same
tip method and keep `node_unreachable` for unusable replies. Tip call
refusals such as Zebra's `No blocks in state` also report
`node_unreachable`. A batch refusal for response size splits the request. During construction and following, explicit
startup and initial-download refusals (codes `-28` and `-10`) on block
batches, hash-keyed tree checkpoints, and subtree root ranges report
`node_unreachable` and are eligible for bounded retries.

Zebra refuses a connection over its JSON-RPC connection limit with HTTP 429.
The source reports it as `NodeRateLimited`, classed `node_rate_limited`. The
node is up and the connection works, so the refusal never counts toward the
client rebuild described under [Authentication](#authentication): a fresh
client would open more connections to a node that refuses them for having too
many. Ingest retries the same node after the `node_unreachable` backoff and does
not switch endpoints. A reader's broadcast and fee read try the next verified
endpoint, and readers report the gRPC reason `NODE_RATE_LIMITED`.

Some refusals are permanent: a fast-synced Zakura node lacks old trees and
subtree roots, and Zebra refuses a damaged stored block. The source reports
them as `HistoricalTreeStateUnavailable`, `HistoricalSubtreeRootsUnavailable`,
and `HistoricalBlockBodyUnavailable`, classed `capability_missing`, as is
`TransparentAddressIndexesUnavailable`. It matches the node's error text. A reworded refusal of a read by height falls back to
`upstream_view_changed`. For a tree-state read by block hash, the source
reports an unrecognized refusal as `protocol_mismatch` and logs
`tree_state_block_hash_refused`.

`getstandardfee` reports a zero fee, or an answer of another shape, as
`SourceProtocolMismatch`, as the transparent-address lookups report an answer
of another shape. The answer must be a JSON object with a fee and an optional
estimator version, so an array of the two numbers is another shape. A node
without the method is `NodeCapabilityMissing` for `standard_fee`.

## Authentication

For [Zebra and Zinder in separate containers](../runbooks/deploying-single-volume.md#connect-to-zebra), use `basic` so each can restart independently. With a shared cookie file, Zinder can read a new cookie after a restart. An inline copy stays fixed until you replace it.

Set `node.auth.method` to match the node.

| Method | Fields |
| --- | --- |
| `none` (default) | None |
| `cookie` | `node.auth.path` (a cookie file) or `node.auth.cookie` (inline), not both |
| `basic` | `node.auth.username` and `node.auth.password` |

With `cookie` or `basic`, a field of the other method fails configuration.
With `none`, extra fields are ignored with a warning. Logs and `--print-config`
redact credentials, including those in node URLs.

A cookie file is read when a request needs it. Until the file holds
credentials, each request fails with `NodeUnavailable` without reaching the
node. Readers can therefore start before their node. Ingest with only `[node]`
exits instead, because its startup capability check fails. With fallbacks, an
endpoint without a readable cookie counts as unreachable, and ingest checks it
again while it runs.

Zebra refuses missing or stale credentials with HTTP 401, which the source
reports as `node_unreachable` with a reason that names HTTP 401. After three
consecutive failures of that class, the source rebuilds its client and rereads
the cookie file, so ingest recovers when a node restart rotates the cookie.
Basic credentials and an inline cookie do not change, so their refusal
continues until `node.auth` is fixed.

## Ordered node list

Every runtime that uses a node reads one ordered list, `[node]` followed by
`[node_fallbacks.N]`. [Configuration](../reference/configuration.md#the-node-sections)
lists which runtime uses which node section and the fallback format.

`NodeSet` holds the list and forwards each `NodeSource` call to the active
endpoint. When the active endpoint changes, it ends the open mempool stream, and
the consumer rebuilds its snapshot from the new endpoint.

- Ingest switches its chain reads between endpoints. See
  [Chain ingestion](chain-ingestion.md#node-endpoint-failover).
- `zinder-query` and wallet-mode compatibility use the list only to broadcast
  and, in compatibility, to read the recommended fee with `getstandardfee`.
  They try the active endpoint first and move to the next verified one. They
  read only the JSON-RPC and `[node.health]` fields.
- `zinder-explorer-query` validates the list but reads only `[node]`.

## Indexer gRPC and TLS

The scheme of `node.indexer_grpc_addr` selects the transport. `http://` opens
plaintext HTTP/2, which suits a loopback listener. `https://` negotiates TLS,
which a node needs when its indexer listens on a network address. Zakura
refuses a non-loopback indexer listener without mutual TLS.

`[node.indexer_tls]` configures an `https://` indexer:

```text
ZINDER_NODE__INDEXER_GRPC_ADDR=https://zakura.internal:8230
ZINDER_NODE__INDEXER_TLS__CA_CERT_PATH=/run/secrets/indexer-ca.pem
ZINDER_NODE__INDEXER_TLS__CLIENT_CERT_PATH=/run/secrets/indexer-client.pem
ZINDER_NODE__INDEXER_TLS__CLIENT_KEY_PATH=/run/secrets/indexer-client.key
```

Without `ca_cert_path`, the node's certificate is checked against the system
roots. The client certificate and key, which mutual TLS needs, must be set
together. `server_name` overrides the name checked against the certificate.
The section is rejected without an indexer URL or with an `http://` one.

The TLS client uses the `aws-lc-rs` provider and offers the hybrid
post-quantum group `X25519MLKEM768` first, then `X25519`, `secp256r1`, and
`secp384r1`, so a node that accepts only hybrid groups completes the
handshake and a node without post-quantum support negotiates `X25519`.

When using file paths, the transport rereads the PEM files whenever it opens a channel, so a stream picks up rotated files on its next reconnect. You can alternatively supply inline certificates and keys via `ZINDER_NODE__INDEXER_TLS__CA_CERT_PEM`, `CLIENT_CERT_PEM`, and `CLIENT_KEY_PEM` (mutually exclusive with each `*_PATH`). `zinder-ingest` validates the TLS inputs at startup and exits when a certificate or key is missing or invalid. See [Deploying on a VM](../runbooks/deploying-on-a-vm.md) for configuring `node.indexer_tls` in Docker Compose.

## Upstream health probe

When `[node.health].addr` is set, the source polls the node's readiness
endpoint on the configured cadence. Each probe waits at most two seconds, or the
cadence if shorter, and falls back to `getblockchaininfo` in the same poll when
it fails. A node that accepts connections but never answers therefore cannot
stall a caller. Without `[node.health].addr`, readiness comes from JSON-RPC
observations. Both JSON-RPC paths apply `verification_progress_floor` and
`estimated_gap_floor_blocks` from the active node's health settings.

Ingest starts its periodic readiness probe when the primary node has a health
address. Setting only the fallback floors changes how JSON-RPC observations
are classified. A reader with a configured node polls it on either path.

The node's readiness caps ingest's readiness. Readers use their node only to
broadcast and, in wallet-mode compatibility, to read the recommended fee, so
they report it as a degraded dependency and keep serving stored data. At
startup, a reader waits for its probe's first observation of the node before
it takes traffic, which opens the connection node-backed calls reuse. See
[Readiness](../reference/readiness.md) and
[ADR-0016](../adrs/0016-wallet-serving-readiness.md).
