# ADR-0026: Serve single-server PIR from an external sidecar

Status: Accepted

## Context

Private information retrieval (PIR) lets a wallet query a prepared dataset
without revealing the requested record to the serving process. The choice
of scheme affects record packing, resource requirements, and the wallet
protocol. [#708](https://github.com/ZcashFoundation/zinder/issues/708).

## Decision

1. **Keep PIR outside Zinder runtimes.** A future standalone, read-only PIR
   service and exporter own shard generation and serving. The exporter is an
   external plugin ([ADR-0027](0027-plugin-architecture.md)). `bin/zinder`,
   `zinder-query`, `zinder-lightwalletd`, and `zinder-ingest` carry
   zero PIR serving state, lattice or RLWE cryptography, or GPU runtimes.
   The exporter stays outside `zinder-explorer-views`, whose closed
   registry contains Explorer views that the `explorer-materializer` role
   writes
   ([ADR-0020](0020-materialized-views.md)).
2. **Export Zinder facts through the settled tip.** The exporter reads block
   facts through `BlockFactsInRange` up to `settled_tip`. It publishes a
   dataset only after `confirm_current` confirms the dataset's tip
   ([ADR-0027](0027-plugin-architecture.md) decision 13). Dataset coverage
   excludes the unsettled live tail and the mempool. Published sealed
   segments from the pool in
   [ADR-0024](0024-verified-edge-snapshot-bootstrap.md) remain an optional
   bulk bootstrap source. Encrypted memo datasets require `full_blocks`,
   because compact blocks and block facts omit the full note ciphertext.
3. **Defer the in-repo exporter and discover it out of band.** A concrete
   open-source Zcash PIR scheme and a committed wallet consumer must
   agree on shard record formats before exporter implementation.
   The wallet chooses its PIR origin independently of its sync endpoint.
   When the client also needs IP unlinkability, route the private queries
   through a compatible transport such as Tor. The lightwalletd
   [OHTTP gateway](0025-oblivious-http-gateway-boundary.md) covers a
   separate connection. Position-keyed records, such as the note
   enhancement records below, stay in the sidecar's own datasets.
   [ADR-0014](0014-consumer-neutral-wallet-data-plane.md) decision 13 keeps
   them out of canonical storage and refuses a plaintext nullifier lookup on
   every Zinder surface. A private spend lookup distributes the whole
   nullifier set or uses a separately reviewed PIR protocol under this
   boundary.
4. **Compare independently published datasets on demand.** The operator
   supplies both endpoints to [`zinder pir check`](../runbooks/private-wallet-lookup.md).
   An external publisher can follow the live chain under its own reorg
   policy. The command compares each public coverage range and terminal
   hash with the selected sync service. This comparison does not register
   an origin, authorize a dataset, or affect listener readiness.

## Wallet operations

A wallet can pair Zinder compact sync with an independent PIR service today.
The [pairing check](../runbooks/private-wallet-lookup.md) in decision 4
compares public history and display maps. It cannot certify the returned
records or the wallet's behavior. Decisions 1 to 3 describe a possible
exporter. [ADR-0027](0027-plugin-architecture.md) specifies the plugin
reads in decision 2. Implementation is still pending in
[#1201](https://github.com/ZcashFoundation/zinder/issues/1201).

The [record specifications][spec] at revision `de86a1c5` (2026-12-04,
[MIT][spec-license]) cover the four record types below. The Mainnet
test target is [Vizor v0.0.67][wallet] (2026-12-02,
[Apache-2.0][wallet-license]) with the [0.0.1-rc7 client][client] and
[protocol][protocol] (MIT or Apache-2.0). The wallet selects one private
origin. Qualify recovery and display separately. Selecting that origin
does not establish that status or enhancement works in a given build.

| Operation | Wallet input and record | Coverage and failure |
| --- | --- | --- |
| [Transparent history][history] | A P2PKH or P2SH locking script. Confirmed receipts and spends use 4,096-byte rows in `transparent-shard-v12`. An event page holds up to 86 events. | Check the script and every required block through the wallet target. Scripts over 40 bytes and unsupported lock types are outside coverage. Missing pages or a short publication leave the balance pending. |
| [Transaction display][display] | Transaction ID and mined height. A 113-byte `transparent-txid-display-v2` summary gives the fee, counts, first recognizable input address, up to two outputs, and omission flags. An 8,192-byte row holds 72 entries. | Use `transparent-txid-display-shard-v3`. The height must select a covered shard. A recent bucket needs at least 10,000 entries or the published recent window, whichever is larger. Shielded-only transactions have no summary. A missing summary leaves confirmed history intact. |
| Exact transaction bytes by ID | Unsupported privately. No matching record or wallet contract was identified, with or without a known height. | A display lookup cannot discover the height. An ordinary `GetTransaction` discloses the ID. |
| [Status][status] | A transaction ID of any type. A 40-byte slot reports mempool, mined height, fork, or no observation. A 12,288-byte row holds 256 slots. | Coverage includes recent complete blocks, the mempool, and retained forks. The target is a source observation no more than 20 seconds old. An expired or uncovered lookup is inconclusive. |
| [Note enhancement][enhance] | An Ironwood commitment-tree position. A 653-byte schema 11 record supplies the remaining ciphertext and action metadata. A 21,549-byte row holds 33 actions. | The wallet checks the position, block anchor, and Ironwood tree size against its compact scan. The server stops admitting queries when its [five-second lease][authority] expires or is withdrawn. Sapling and Orchard memo recovery are outside this profile. |

A status miss means `NotFound` only if the response is fresh and valid
and the wallet can establish that the earliest possible inclusion height
falls within the published interval. The wallet keeps that bound local.
Import time, scan height, and transaction expiry alone cannot establish
it. If the bound is unknown or outside the interval, report
`CoverageIncomplete` and preserve confirmed state.

The rc7 client needs `status-pir-v3-native-two-mask-m29` for status and
`ironwood-enhance-pir-v9-native-two-mask-m29` for enhancement. The q48
profiles cannot serve this client. The [status specification][status]
marks the native profile experimental. Its cryptographic review and
independent test vectors remain open. For enhancement, refresh routes
before further work after HTTP 409 or 410 and at least every 30 seconds.

History pages and extra segments accommodate busy scripts and oversized
blocks. The display source limits each spent script to 2 MB and each
expanded transaction record to 64 MiB, with a 256 MiB per-block limit.
A transaction fits within the 2,000,000-byte block limit, but the
expanded record also includes earlier outputs. Exceeding a display
limit stops display ingest while history and filters can continue.
The fixed summary flags additional outputs, multiple input scripts, and
mixed funding. It cannot encode an arbitrary transaction in one row.

A wallet checks the chain anchor, coverage, and response before accepting
a negative result. A miss means no matching record in that scope. The
publisher is still trusted for completeness. After a reorganization,
the publisher replaces affected recent data and the wallet rewinds to a
common block. A private failure must never trigger an ordinary lookup.

Direct connections reveal the client's IP address, timing, and sizes at
each destination. Zinder sees compact block ranges. Ordinary lookups also
reveal the address or transaction ID. The PIR service sees the product
and request count. History reveals the shard, display also reveals the
bucket, and enhancement reveals the query domain. Status uses one domain
and hides the bucket. Encrypted selection hides the chosen row.

A shared operator can correlate both streams. Tor can hide the source IP
from the destination. For [OHTTP](0025-oblivious-http-gateway-boundary.md)
sync, the relay sees the client's IP address and the gateway sees the
inner request. Private queries need their own transport protection.

[spec]: https://github.com/valargroup/wallet-pir/tree/de86a1c50b9d9dce6f2283f82ab2a18252182ce2/docs
[spec-license]: https://github.com/valargroup/wallet-pir/blob/de86a1c50b9d9dce6f2283f82ab2a18252182ce2/LICENSE
[client]: https://crates.io/crates/zakura-pir-client/0.0.1-rc7
[protocol]: https://crates.io/crates/zakura-pir-protocol/0.0.1-rc7
[wallet]: https://github.com/chainapsis/vizor-wallet/releases/tag/release/v0.0.67
[wallet-license]: https://github.com/chainapsis/vizor-wallet/blob/09ae37ae906bdac3b43d113f7ed7cdfcc4d9fcff/LICENSE
[history]: https://github.com/valargroup/wallet-pir/blob/de86a1c50b9d9dce6f2283f82ab2a18252182ce2/docs/transparent/architecture.md
[display]: https://github.com/valargroup/wallet-pir/blob/de86a1c50b9d9dce6f2283f82ab2a18252182ce2/docs/txid/txid-display.md
[status]: https://github.com/valargroup/wallet-pir/blob/de86a1c50b9d9dce6f2283f82ab2a18252182ce2/docs/status/architecture_status.md
[enhance]: https://github.com/valargroup/wallet-pir/blob/de86a1c50b9d9dce6f2283f82ab2a18252182ce2/docs/enhance/protocol.md
[authority]: https://github.com/valargroup/wallet-pir/blob/de86a1c50b9d9dce6f2283f82ab2a18252182ce2/docs/enhance/architecture.md#publication-and-serving-authority

## Evidence

- **Decision 1.** Each product requires its own records, resources, and
  refresh policy. Keeping query evaluation external isolates ordinary
  wallet sync from a slow build or a withdrawn publication. Reopen
  placement if a qualified scheme cannot consume immutable exports
  within its serving budget.
- **Decision 2.** Settled data cannot be replaced within the supported
  reorg window. With the default window the settled tip can trail the
  visible tip by 1,000 blocks. Waiting for the next sealed segment would
  add up to 4,095 more. A restore through the visible tip therefore needs
  a publisher that follows the recent chain and can replace its own data.

  The [supplement](../architecture/storage-backend.md) (`ZSTSUP01`)
  supplies transaction IDs, outpoints, outputs, and shielded value balances.
  Its compact fee is optional. Version 7 records the stated fee separately.
  For an earlier transaction with transparent inputs, an exact fee needs
  the values of the outputs it spends. Resolve each spent output's script
  and value from its creating transaction, even before the exported range.
  The script determines which history receives the spend event.

  Retaining full blocks (`full_blocks`) preserves exact bytes and full note
  ciphertext in `ZSBLKB01` and the live tail. Otherwise a publisher needs
  another source for those bytes, such as a node with block history.
  Full blocks alone do not provide a private by-ID protocol.
- **Decision 3.** History, display, Status, and Ironwood enhancement have
  open record formats and a wallet client. No maintainer commitment to a
  Zinder export is recorded for any of them. History and
  display would still need recent coverage. Status also needs mempool and
  fork observations outside decision 2. Enhancement needs full ciphertext.
  Exact bytes lack both an agreed scheme and a committed consumer.

  Keep the exporter deferred. Reopen it when a wallet maintainer agrees to
  consume a named record version and can identify the missing input or
  measured benefit of a Zinder feed. A request for recent coverage must
  also define how clients handle replacement. Reopen discovery if a
  qualified pairing needs it inside the Zinder trust boundary.
- **Decision 4.** History and display have separate publication cycles. A
  reachable server can be behind for either operation. A block replacement
  can leave two tips at the same height with different hashes. Checking
  both independently lets an operator detect either condition without
  knowing a wallet's addresses.

## Consequences

- The PIR operator owns dataset builds, resource provisioning, and
  publication. The settled limit applies to a Zinder exporter. A wallet
  using another publisher checks its coverage against its own chain view.
- The diagnostic recognizes specific public map versions. It cannot
  establish record completeness or qualify a wallet's encrypted queries.
- [Released-wallet qualification](https://github.com/ZcashFoundation/zinder/issues/1190)
  still requires independent checks of funded recovery, display, and
  disclosure during failures. Status freshness, sustained capacity, and
  enhancement interoperability need their own evidence.

## Alternatives rejected

- **Embed PIR in a Zinder serving role.** It would make every deployment
  carry scheme-specific compute and serving state.
- **Add PIR shards as an Explorer materialized view.** This would couple
  sidecar datasets to the materializer's replay, recovery, and schema
  admission.
- **Export live-tail or mempool records.** Their changing membership would
  require a different freshness and replacement contract.
- **Limit coverage to `sealed_tip`.** It gives no stronger guarantee than
  the settled tip, and a dataset could trail the chain by a whole sealed
  segment.

## Revision history

- 2026-12-17. Decision 3 keeps position-keyed records in the sidecar and
  limits a private spend lookup to whole-set distribution or a separately
  reviewed PIR protocol
  ([ADR-0014](0014-consumer-neutral-wallet-data-plane.md) decision 13).
- 2026-12-14. Recorded the five wallet operations, their disclosure and
  coverage limits, and the evidence for keeping the exporter deferred
  ([#881](https://github.com/ZcashFoundation/zinder/issues/881)).
- 2026-12-13. Decision 4 separates checking a wallet-selected server from
  exporting Zinder data. Decisions 2 and 3 clarify coverage and discovery.
- 2026-12-13. Decision 2 extends dataset coverage from `sealed_tip` to
  `settled_tip`, read through `BlockFactsInRange` and published only after
  `confirm_current` ([ADR-0027](0027-plugin-architecture.md)). Sealed
  segments become an optional bulk bootstrap source. Decision 1 names the
  exporter an external plugin.
