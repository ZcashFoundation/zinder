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
   separate connection.
4. **Compare independently published datasets on demand.** The operator
   supplies both endpoints to [`zinder pir check`](../runbooks/private-wallet-lookup.md).
   An external publisher can follow the live chain under its own reorg
   policy. The command compares each public coverage range and terminal
   hash with the selected sync service. This comparison does not register
   an origin, authorize a dataset, or affect listener readiness.

## Evidence

- Decision 1: Judgment. PIR compute and serving state belong to the
  standalone service. Reopen placement if a qualified scheme cannot
  consume immutable exports within its serving budget.
- Decision 2: Judgment. Coverage must avoid reorg-driven shard
  replacement. Nothing at or below the settled tip can be replaced, so the
  settled tip gives the same guarantee as the sealed tip. The visible tip
  runs at most the reorg window, 1,000 blocks by default, above the
  settled tip, while a sealed segment spans up to 4,096 blocks, about 28
  hours at 25-second blocks. Compact blocks omit the full ciphertext needed for
  encrypted memos. Reopen coverage if a committed consumer demonstrates a
  requirement for private lookups above `settled_tip` and can safely
  handle shard replacement.
- Decision 3: Judgment. A concrete scheme and wallet integration can
  establish record sizes and encoding. A qualified pairing that needs
  discovery inside the Zinder trust boundary would reopen discovery.
- Decision 4: History and display have separate publication cycles. A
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

- 2026-12-13. Decision 4 separates checking a wallet-selected server from
  exporting Zinder data. Decisions 2 and 3 clarify coverage and discovery.
- 2026-12-13. Decision 2 extends dataset coverage from `sealed_tip` to
  `settled_tip`, read through `BlockFactsInRange` and published only after
  `confirm_current` ([ADR-0027](0027-plugin-architecture.md)). Sealed
  segments become an optional bulk bootstrap source. Decision 1 names the
  exporter an external plugin.
