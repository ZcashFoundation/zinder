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
2. **Export Zinder facts through the settled tip.** The exporter will read
   block facts up to `settled_tip` through `BlockFactsInRange`. That method is
   [planned](0027-plugin-architecture.md) (decision 9), and the native contract
   does not have it yet. The exporter publishes a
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

A wallet can pair Zinder compact sync with an independent PIR service today; the [pairing check](../runbooks/private-wallet-lookup.md) in Decision 4 compares public history and display maps without certifying returned records or wallet behavior. Decisions 1–3 describe a future exporter (pending [#1201](https://github.com/ZcashFoundation/zinder/issues/1201)) reading the plugin surface in [ADR-0027](0027-plugin-architecture.md).

The four external PIR record families (transparent history, transaction display, transaction status, and Ironwood note enhancement) stay outside Zinder's core schema and serving binaries: each has its own row sizing, shard/bucket metadata disclosure, and lease/freshness rules owned by the external `wallet-pir` specification (`de86a1c5`). A wallet must verify chain anchor, coverage, and freshness before accepting a negative result, and must never fall back to an ordinary revealing lookup on PIR failure. Direct connections reveal IP, timing, and sizes; Tor hides IP from the destination, and [OHTTP](0025-oblivious-http-gateway-boundary.md) separates client IP from inner sync requests (private queries require their own transport protection). See [What the server can see](../reference/wallet-privacy.md) and [Check a PIR service](../runbooks/private-wallet-lookup.md) for current behavior and qualification steps.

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
