# ADR-0018: Parse transactions once and type every lookup and broadcast outcome

Status: Accepted

## Context

Wallet status, Explorer detail, fees, and address activity all need the same
public facts about a transaction, such as version, expiry height, consensus
branch, and privacy shape. If each reader parsed raw bytes itself, the
readers would drift.

Wallets also make irreversible decisions from lookups. A wallet that reads
"not found" for a broadcast payment may release its idempotency key and pay
again. A storage fault, a store whose history starts after a checkpoint, a
replica behind its writer, or a mempool view at a different epoch all produce
a miss that is not an absence.

The node reports most mempool rejections under one JSON-RPC code, with
free-form text. A benign "already queued" state and hard rejections such as a
bad expiry height or a full mempool need different handling. Consumers that
matched substrings of node messages broke whenever the wording changed.

## Decision

1. **One parser output.** `zinder-source` turns transaction bytes into
   `TransactionPublicFacts`. Ingest commits those facts with each canonical
   block, and every reader uses them. Readers do not re-parse on the normal
   path. Adding a public fact is a storage schema and API change. Raw
   transaction bytes are stored only as the deployment's raw-blob retention
   allows. Canonical replay format 2 carries the facts that only version 7
   transactions have: an explicit fee, post-quantum outputs and inputs, and
   lockbox deposits. A post-quantum input or output counts as transparent in
   the transaction's component counts and privacy shape.
2. **Absence is explicit.** A read never fabricates zero for a missing fact
   and never calls the node to fill one. Read-time context such as
   confirmations, block time, and branch ID is computed from the same chain
   epoch as the response, so it cannot race the tip.
3. **"Not found" is a proof.** `WalletQuery.Transaction` answers `NOT_FOUND`
   with the reason `TRANSACTION_NOT_FOUND` only when all of these hold:
   - the canonical read at the answering epoch missed;
   - the store holds canonical history from height 1;
   - for a lookup without a pinned epoch, the writer's live mempool also
     missed at that same epoch.

   The error metadata states the epoch, the covered height range, and whether
   the mempool was searched. Every other miss gets its own reason, such as
   `CANONICAL_HISTORY_UNAVAILABLE` on a checkpoint-bootstrapped store. A pinned
   lookup never consults the mempool. The Rust client returns `NotFound` only
   for this signal and only after checking that it answers the request.
4. **Payment decisions use pinned lookups.** The canonical half of an absence
   is exact. The mempool half is best effort around reorgs and block
   boundaries, because the node's mempool changes and tip notifications are
   separate streams with no shared order.
5. **Broadcast outcomes are typed.** A broadcast returns accepted, duplicate,
   invalid encoding, rejected with a typed reason, unknown, or queued.
   Queued is its own outcome, not a rejection reason. A rejection is a
   successful response that carries a reason, not a gRPC error. Only
   `MEMPOOL_FULL` is retryable with the same bytes. A client that decodes an
   unknown or unspecified reason treats it as `UNKNOWN`.
6. **Only `zinder-source` reads node message text.** It maps Zebra and
   Zakura wording to the typed reasons in one place. Unmatched text becomes
   `UNKNOWN`, and the node message is still forwarded.
7. **Lightwalletd clients keep lightwalletd's shape.** The compatibility
   runtime forwards the node's error code and message for every rejection.
   It reports a duplicate as `-27` with the node's message and a queued
   outcome as `-25`. It uses lightwalletd's existing codes.

8. **Mined locations carry the byte commitment.** The canonical transaction
   index stores the SHA-256 commitment to the exact serialized transaction
   bytes alongside the block position (`transaction_location`, 72 bytes per
   entry). This lets a reader obtain the commitment in one index lookup under
   every raw-blob retention policy (`none` or `all`). Lean wallet serving uses
   this commitment to validate mined transaction bytes fetched from the
   primary node against the captured canonical epoch. The node verifies
   against the captured schedule and tip on a cache miss and must report the
   indexed block. The reader admits at most 32 concurrent fetches and caches
   up to 64 MiB of verified bytes by transaction ID and digest. Missing
   commitments and mismatched bytes fail with `DATA_LOSS`. A node outage can
   prevent a cold byte read while local address lookups and verified cache
   hits can continue.

   [Storage backend](../architecture/storage-backend.md#canonical-store)
   defines the 72-byte row value.

9. **Pruned history is a body availability failure.** A lean `READY`
   store that follows a pruned validator can locate a mined transaction
   after the validator prunes its body. A pruned validator answers
   `getrawtransaction` for that body with the same `-5` error as for an
   unknown transaction, so a forwarded body the validator does not return
   fails with `UNAVAILABLE` and the `TRANSACTION_BODY_UNAVAILABLE` reason,
   on `WalletQuery.Transaction` and on `CompactTxStreamer.GetTransaction`
   alike. The native lookup fails whole rather than answering a mined
   status without bytes, so no response shape changes; the alternative is
   tracked in [#810](https://github.com/ZcashFoundation/zinder/issues/810).
   Neither surface can produce `TRANSACTION_NOT_FOUND` for a located
   transaction. The indexed location and digest remain
   authoritative, and any bytes a validator supplies must still pass
   decision 8. Discovery follows
   [ADR-0015](0015-wallet-runtime-composition.md) decision 15.
   [#713](https://github.com/ZcashFoundation/zinder/issues/713).

10. **Broadcast and forwarded raw bytes stay validator-backed.** Transactions
    go to admitted validator endpoints, with the broadcast failover in
    [ADR-0015](0015-wallet-runtime-composition.md). A mined body also comes
    from an admitted validator when it is not retained locally, subject to
    the location and digest checks in decision 8. The validator-only
    boundary in [ADR-0006](0006-node-source-boundary.md) applies to both.

11. **A pending transaction without decoded facts is still pending.** A
    mempool transaction whose bytes use a newer protocol than this build
    decodes, or whose entry would not fit one snapshot page, is an opaque
    entry ([ADR-0012](0012-mempool-topology-and-retention.md) decision 8).
    `WalletQuery.Transaction` answers it as `in_mempool` with the
    node-reported ID, the raw bytes, and no `compact_transaction_data`, so the
    mempool half of decision 3 hits and the lookup never reads as
    `TRANSACTION_NOT_FOUND`. Under decision 2, readers that need public facts
    do not fill them: Explorer `TransactionDetail` fails with
    `FAILED_PRECONDITION` and `EXPLORER_PRECONDITION_UNSATISFIED` rather than
    answer a version, fee, or privacy shape it cannot parse.
12. **One rule for each fee.** `zinder_core::transaction_fee_zat` is the only
    derivation of the fee a transaction paid, and
    `zinder_core::zip317_conventional_fee_zat` is the only derivation of the
    ZIP 317 conventional fee. Every surface that reports a fee calls them:
    `CompactTx.fee`, Explorer detail, history, and mempool rows, block fee
    totals, and the fee views.
    - The paid fee is the transparent input values plus the shielded value
      balances minus the transparent output values, for every privacy shape.
      It is unknown for a coinbase, for a transaction with an unresolved
      transparent input, for a transaction whose version or sections Zinder
      does not model, and for facts that list a null previous output or
      disagree with their own input or output counts.
    - A fee is known, needs previous-output values, or is unknown. A fee
      without transparent inputs is known from the transaction alone, so a
      surface that resolves no previous output, such as `CompactTx.fee` and
      mempool rows, reports the fee exactly when it needs none.
    - Facts whose outputs exceed their inputs are not a fee. Every field and
      view reports them as unknown instead of failing the read, and the
      paid-fee distribution view counts the transaction as unavailable.
    - The conventional fee prices a mined transaction at its block height and
      a pending one at the next block height, with the marginal fee that
      [ZIP 2009](https://zips.z.cash/zip-2009) sets for that network and
      height.
    - The conventional fee counts transparent logical actions as ZIP 317
      does, from the serialized sizes of the transparent inputs and outputs:
      the larger of their totals divided by 150 and 34 bytes, each rounded
      up. Canonical facts record both sizes. A legacy input counts as a
      version 5 transaction encodes it. A post-quantum input also counts the
      2-byte `sighashInfo` of its authorizing data, so it takes 42 bytes plus
      its length-prefixed script, and a post-quantum output takes 42 bytes.
      Zakura's transaction builder counts the same sizes.
    - A version 7 transaction states its fee. The paid-fee derivation
      returns that stored fee without resolving transparent inputs, so its
      callers do not change.

    [Explorer plane](../architecture/explorer-plane.md#fees) describes both
    fees and the reduction heights.
13. **A coin is keyed by its lock, and a post-quantum coin never gets a
    script.** A post-quantum output has a lock commitment instead of a script,
    so no Base58 transparent address derives from it. Every transparent
    address index keys a coin by its `TransparentLockHash`, a hash of the
    lock under a tag for its kind
    ([Public interfaces](../architecture/public-interfaces.md#chain-state)
    defines it). The tag keeps the two preimage sets apart, so a script
    chosen to equal a post-quantum preimage, or a commitment equal to a
    script's untagged digest, never shares a key, a balance, or a history
    with the other kind. A post-quantum key is named by a lookup string, a
    unified address that holds its receiver.
    - The wallet projection, the native transparent address reads, and the
      Explorer address views track post-quantum coins like script coins
      ([ADR-0017](0017-transparent-wallet-queries.md) decision 3).
    - Explorer transaction detail, block transactions, coinbase summaries, and
      displaced-block archives list post-quantum inputs and outputs apart from
      the script ones, as the draft lightwalletd protocol's `pqVin` and
      `pqVout` do. Cipherscan adds them to its input and output arrays and
      totals.
    - Native mempool entries list a pending transaction's post-quantum
      outputs after its script outputs, each with its lock and lock hash, and
      its post-quantum spends after its script spends, so a client that
      watches a lookup string sees a pending receipt or spend.
    - Surfaces whose wire or record carries only a script leave post-quantum
      parts out instead of synthesizing a script: native and lightwalletd
      compact transactions, including a mempool entry's
      `compact_transaction_data`, and lightwalletd address methods, which
      refuse a lookup string with `UNIMPLEMENTED`.

    Component counts include post-quantum inputs and outputs, and value
    totals include post-quantum values, such as the block summary's coinbase
    reward and the mempool output totals. A script input that names a
    post-quantum coin, or a post-quantum input that names a script output,
    fails the materializer with `TransparentPrevoutUnresolved` and the wallet
    projection with a contract error. The canonical facts and their digest
    keep every post-quantum fact.

Method behavior is in
[Wallet data plane](../architecture/wallet-data-plane.md), and error reasons
with their retry rules are in
[Error vocabulary](../reference/error-vocabulary.md).

## Evidence

- Decision 9: Judgment. The store can prove a transaction is mined even when
  the source lacks its body, and the validator's answer cannot tell a pruned
  body from an unknown one, so the unavailability comes from the store's
  location, not the validator's reply. Reopen if a consumer cannot
  distinguish a pruned body from proven absence using the typed status.
- Decision 10: Judgment. Validator endpoints preserve the admitted authority
  for chain and broadcast decisions.
  [ADR-0006](0006-node-source-boundary.md#evidence) decision 10 gives the
  reopening condition.
- Decision 11: Judgment. The node accepted the transaction, so it is pending
  whether or not this build can decode it, and a wallet that read it as absent
  could pay twice. Reopen if a consumer needs decoded facts for a transaction
  format before Zinder adopts it.
- Decision 12: External constraint for the fee values. Consensus defines a
  transaction's fee as its value balance, which the canonical facts hold for
  every privacy shape. [ZIP 317](https://zips.z.cash/zip-0317) defines the
  conventional fee, and ZIP 2009 lowers its marginal fee from 5,000 to 1,000
  zatoshis at Mainnet height 3,590,000 and Testnet height 4,465,026. Two
  parts are judgment:
  - Regtest uses 1,000 from genesis. ZIP 2009 names no Regtest height, and
    Zebra 7.1.0 and Zakura 1.9 report 1,000 at every Regtest height, while
    zingolib applies it from NU7. Reopen if a certified runtime or a served
    wallet prices Regtest by NU7.
  - An impossible fee reads as unknown, so one bad transaction never fails a
    block, detail, or view read. The paid-fee distribution counts it as
    unavailable, so the gap stays visible in `unavailable_transaction_count`
    instead of skewing the distribution unseen. Reopen if a surface needs to
    tell an impossible fee from an unresolved one.
- Decision 13: External constraint for the lookup string and judgment for
  the key. librustzcash#3443 gives the post-quantum receiver typecode `0x04`
  and a 33-byte payload of format, scheme, and commitment, and Zakura 1.9
  indexes a post-quantum coin under that lookup string. The draft ZIP
  *Post-Quantum Transparent Protocol* (zcash/zips#1518) sets which receivers
  may sit beside it. Tagging the lock hash is judgment: a `scriptPubKey` is
  arbitrary bytes, so an untagged digest let a payer merge a post-quantum
  key with a chosen script. Serving a post-quantum coin under a synthesized
  script would invent an address no wallet can spend from. Reopen when a
  lightwalletd protocol release defines post-quantum compact parts, or when
  the post-quantum receiver encoding changes.

## Consequences

- A parser fix reaches every reader together.
- A fee rule change also reaches every surface together. A view that stores
  a fee raises its schema version, so the views rebuild on a fresh path.
- A fact that needs a new canonical replay format makes RocksDB canonical
  and wallet stores of an earlier format fail admission, so they rebuild.
  PostgreSQL decodes every replay format it has written.
- A checkpoint-bootstrapped store never answers a transaction absence.
  Wallet-serving deployments build complete history, so they are unaffected.
- A replica behind its writer answers an unpinned miss with
  `CHAIN_EPOCH_MISSING` until it catches up. Clients retry with backoff.
- A caller that must judge a transaction against a height takes a snapshot
  whose tip covers that height and looks the transaction up through it,
  because the client's `NotFound` carries no epoch.
- A new node rejection message either earns a classifier rule or falls
  through to `UNKNOWN`. Substring matching cannot separate two messages that
  share a keyword without a narrower rule.
- New rejection reasons are additive enum values. Clients that predate the
  unknown-to-`UNKNOWN` rule fail on new values, so the client ships before or
  with the server that adds one.

## Alternatives rejected

- **Parse raw bytes at read time.** Each reader would own its own parser and
  its own bugs.
- **Fill missing facts from the node at read time.** The answer would mix
  chain views and depend on node availability.
- **Map every miss to `NOT_FOUND`.** A storage fault or a lagging replica
  would read as proof of absence and could cause a double payment.
- **Report absence as a new arm of the location result.** An older client
  fails every miss with a decode error. A new reason on `NOT_FOUND` leaves an
  older client's behavior unchanged.
- **Treat queued as a rejection reason.** Every caller would have to inspect
  the reason to learn the transaction is still in flight.
- **Treat pruned history as absence or fetch it from P2P peers.** A missing
  body proves nothing about chain membership, and peer responses cannot
  replace admitted validator evidence. See
  [#709](https://github.com/ZcashFoundation/zinder/issues/709).
- **Derive the fee at each surface.** Separate formulas drift apart on
  details such as which privacy shapes carry a paid fee and how to treat
  impossible facts, so the same transaction shows different fees.
- **Report a paid fee only for transparent-only transactions.** The shielded
  value balances determine the fee of every other shape, so withholding it
  hides a known value.
- **Price every conventional fee at 5,000 zatoshis per logical action.** It
  overstates the fee five times over once ZIP 2009 applies.
- **Count each transparent input and output as one logical action.** It
  overstates the fee for 75 or more compressed-key P2PKH inputs and for many
  short outputs, and understates it for multisig inputs and long scripts.

## Revision history

- 2026-12-08. Decision 11 also covers a pending transaction whose entry would not fit one snapshot page. Decision 13 moves native mempool entries' transparent outputs and spends to the surfaces that serve post-quantum coins. Decision 12 counts transparent logical actions from serialized sizes, which canonical replay format 2 and facts digest version 2 record, so every logical-action count and conventional fee on the wire changes meaning in place for transactions whose transparent parts are not P2PKH-sized.

- 2026-12-07. Decision 1 stores the facts of version 7 transactions under canonical replay format 2, and the wire gains `TRANSACTION_VERSION_KIND_V7`. Decision 11 keeps a pending transaction whose bytes the build cannot decode visible as an opaque mempool entry, so `MempoolEntry.compact_transaction_data` becomes optional. Decision 12 routes every fee through one paid-fee and one conventional-fee derivation, prices the conventional fee by network and height, reports a paid fee for every privacy shape once its inputs resolve, and reads a version 7 transaction's stated fee. Paid-fee fields and `BlockSummary.fees_collected_zat` change meaning in place, `MempoolActivityEntry.zip317_conventional_fee_zat` becomes optional, and `TransactionDetailResponse` gains `zip317_conventional_fee_zat`. Decision 13 keys every transparent address index by a tagged `TransparentLockHash`, names a post-quantum key by its ZIP 316 Revision 2 lookup string under the draft ZIP's receiver rule, and lists the surfaces that serve post-quantum coins and those that leave them out. Wallet schema 5, UTXO commitment scheme 2, and new Explorer view schema versions mean existing wallet and view stores rebuild. Capabilities whose bytes changed meaning take new names, displaced-block archives keep post-quantum coinbase outputs, and native services advertise `contract_revision` 18.

- 2026-11-30. Decision 7 specifies `-27` for typed duplicate outcomes.

- 2026-11-29. Decision 9 names the `TRANSACTION_BODY_UNAVAILABLE` reason both surfaces return for a located body the validator does not return. `MinedTransaction.raw_transaction_bytes` changes meaning in place, since it can be present without the capability that describes it, so it shares `contract_revision` 17 with the other changes of this release window. `wallet.read.transaction_bytes_v2`, which a node-backed endpoint can withdraw, joins `wallet.read.transaction_bytes_v1`, which keeps its lifetime promise on stores that retain every body. Native `Transaction` keeps whole-lookup unavailability; a mined status without bytes is tracked in [#810](https://github.com/ZcashFoundation/zinder/issues/810).

- 2026-11-28. Decisions 9 and 10 define pruned-history errors and reaffirm validator authority for byte forwarding and broadcast.

- 2026-11-27. Updated decision 8 to reflect Canonical Schema v2 (`none` or `all` raw-blob retention on `transaction_location`).

- 2026-11-24. Mined byte reads can use the verified primary node and a bounded cache.

- 2026-11-24. Added the canonical transaction location byte commitment.
