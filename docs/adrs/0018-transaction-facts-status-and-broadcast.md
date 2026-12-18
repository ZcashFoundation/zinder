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
   alike. A native lookup that asks for the body fails whole rather than
   answering a mined status without bytes, because a client built against
   an older contract accepts an absent `raw_transaction_bytes` and would not
   fail closed. A caller that needs only the status sets `status_only` on
   `TransactionRequest`, behind `wallet.read.transaction_status_v1`: the
   server answers a located transaction with its mined location and chain
   context and no bytes, never reads the body, and never returns
   `TRANSACTION_BODY_UNAVAILABLE` for it. The selector is on the request,
   so a request without it is answered exactly as before. Neither surface
   can produce `TRANSACTION_NOT_FOUND` for a located transaction. The indexed location and digest remain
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

11. **A pending transaction without decoded facts is still pending.**
    `WalletQuery.Transaction` reports an [opaque entry](../architecture/wallet-data-plane.md#opaque-mempool-entries)
    as `in_mempool`, satisfying decision 3. Readers that need public facts
    apply decision 2. Explorer `TransactionDetail` reports
    `EXPLORER_PRECONDITION_UNSATISFIED` when the entry has no decoded facts.
12. **One rule for each fee.** Fee surfaces use the paid fee from
    `zinder_core::transaction_fee_zat` and the conventional fee from
    `zinder_core::zip317_conventional_fee_zat`. The shared derivations give
    views and request handlers the same fee from the same facts.
    `zip317_conventional_fee_zat` derives `logical_actions` from the
    writer-admitted `NetworkUpgradeActivations` and height under
    [ADR-0028](0028-zip317-revision-3-action-counting.md), while
    `zip317_marginal_fee_zat` keeps the `(Network, BlockHeight)` ZIP 2009
    schedule.
    [Explorer fees](../architecture/explorer-plane.md#fees) specifies when
    each fee is known and how transactions are priced.
13. **Every transparent address index keys a coin by its lock.**
    [`TransparentLockHash`](../architecture/public-interfaces.md#chain-state)
    tags the lock before hashing it. This keeps balances and history under
    separate keys even if a script matches the bytes of a post-quantum
    lock. A lookup string names a post-quantum receiver in a unified
    address. The [chain data catalog](../reference/chain-data-catalog.md#post-quantum-transparent-coins)
    lists which surfaces serve these coins. The lightwalletd adapter
    exposes the same index on RocksDB wallet serving for canonical
    single-receiver post-quantum addresses. It advertises support only when
    the admitted serving pair can answer history, balances, and unspent
    outputs, its schedule includes NU8, and its history starts at or below
    the NU8 activation height. The index then covers every block that can
    hold a post-quantum coin. RocksDB light-wallet serving forwards those
    addresses while its schedule includes NU8 and its node answers a support
    probe. The probe does not prove which blocks the node's own address
    index covers. PostgreSQL serving refuses them. A post-quantum UTXO carries its lock metadata in `pq`, with
    an empty script and the shared transparent outpoint index.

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
- Decision 12: Consensus defines the paid fee. ZIP 317 and ZIP 2009 define
  the conventional fee schedule. Zinder makes two choices within those rules.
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
  the key. librustzcash#3443 gives the post-quantum receiver typecode `0x04`,
  which implies output format 0. Its 33-byte payload contains one scheme byte
  followed by the 32-byte commitment. Zakura 1.9 indexes a post-quantum coin
  under that lookup string. The draft ZIP
  *Post-Quantum Transparent Protocol* (zcash/zips#1518) sets which receivers
  may sit beside it. Tagging the lock hash is judgment: a `scriptPubKey` is
  arbitrary bytes, so an untagged digest let a payer merge a post-quantum
  key with a chosen script. Serving a post-quantum coin under a synthesized
  script would invent an address no wallet can spend from. Reopen when a
  lightwalletd protocol release changes the receiver encoding, or when a
  consumer needs post-quantum compact parts. The lightwalletd fields match
  [upstream draft #39](https://github.com/zcash/lightwallet-protocol/pull/39)
  and the schema Bonsai reads. The pinned v0.6.0 schema plus the additive
  fields is checked by CI.

## Consequences

- A parser fix reaches every reader together.
- A fee rule change also reaches every surface together. A view that stores
  a fee raises its schema version, so the views rebuild on a fresh path.
- A fact that needs a new canonical replay format makes RocksDB canonical
  and wallet stores of an earlier format fail admission, so they rebuild.
  A build decodes only its own replay format.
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

- 2026-12-14. Decision 12 aligns conventional-fee action counting with
  [ADR-0028](0028-zip317-revision-3-action-counting.md), deriving
  `logical_actions` from `(NetworkUpgradeActivations, BlockHeight)` instead of
  persisting it in `CanonicalFeeFacts` while keeping the `(Network, BlockHeight)`
  marginal-fee schedule.

- 2026-12-11. Decision 9 adds the status-only selector on `WalletQuery.Transaction` ([#810](https://github.com/ZcashFoundation/zinder/issues/810)), advertised as `wallet.read.transaction_status_v1` at `contract_revision` 19. A status watcher on a store that follows a pruned node no longer retries `TRANSACTION_BODY_UNAVAILABLE` without end. Answering the existing request with the mined arm and no bytes was rejected, because clients at revision 18 accept that shape and would not fail closed. The full lookup keeps whole-lookup unavailability and its retry classification.

- 2026-12-18. Decision 13 lets RocksDB light-wallet serving forward
  post-quantum addresses to a node that supports them. It also requires
  wallet serving's history to reach back to NU8 before it advertises support.

- 2026-12-08. Decision 13 specifies indexed post-quantum lightwalletd
  address serving and the paired capability and UTXO fields.

- 2026-12-08. Decisions 1 and 11 through 13 define version 7 replay facts,
  opaque mempool entries, shared fee derivations, and tagged lock hashes.
  Paid-fee and logical-action fields, including
  `BlockSummary.fees_collected_zat`, change meaning in contract revision 18.
  Capabilities for changed address and transaction payloads have distinct
  names in the [capabilities reference](../reference/capabilities.md).

- 2026-11-30. Decision 7 specifies `-27` for typed duplicate outcomes.

- 2026-11-29. Decision 9 names the `TRANSACTION_BODY_UNAVAILABLE` reason both surfaces return for a located body the validator does not return. `MinedTransaction.raw_transaction_bytes` changes meaning in place, since it can be present without the capability that describes it, so it shares `contract_revision` 17 with the other changes of this release window. `wallet.read.transaction_bytes_v2`, which a node-backed endpoint can withdraw, joins `wallet.read.transaction_bytes_v1`, which keeps its lifetime promise on stores that retain every body. Native `Transaction` keeps whole-lookup unavailability; a mined status without bytes is tracked in [#810](https://github.com/ZcashFoundation/zinder/issues/810).

- 2026-11-28. Decisions 9 and 10 define pruned-history errors and reaffirm validator authority for byte forwarding and broadcast.

- 2026-11-27. Updated decision 8 to reflect Canonical Schema v2 (`none` or `all` raw-blob retention on `transaction_location`).

- 2026-11-24. Mined byte reads can use the verified primary node and a bounded cache.

- 2026-11-24. Added the canonical transaction location byte commitment.
