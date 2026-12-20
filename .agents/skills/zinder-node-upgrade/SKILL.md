---
name: zinder-node-upgrade
description: >-
  Guides Zcash node, consensus crate cohort, and rust-rocksdb dependency
  upgrades in Zinder. Use when bumping zebra-chain, librustzcash crates,
  Zebra or Zakura container digests, or rust-rocksdb.
---

# Zinder Node, Consensus, and Storage Engine Upgrades

1. **Consensus crate cohort and historical vectors**: Before moving `zebra-chain`, the librustzcash cohort, or the Zakura crates, record known answers for historical v1 to v6 transactions and captured blocks, and require the bump to reproduce them. Keep tests that reject trailing and truncated bytes for every transaction version (#136). See [Consensus Dependency Pins](../../CLAUDE.md#consensus-dependency-pins) and `scripts/check-zcash-upstream-alignment.sh`.
2. **New node refusals**: When certifying a node release, find what it newly refuses and give each refusal a typed `SourceError` class instead of leaving it to retry. A node release that refuses incomplete block bodies would otherwise be retried every 250 ms as a changed view (#239). See `HistoricalBlockBodyUnavailable` in `crates/zinder-source/src/source_error.rs`.
3. **`rust-rocksdb` bumps**: On every `rust-rocksdb` bump, read the engine's release notes for changed defaults and pin any that change newly written bytes, including the `default` column family. The 0.54 bump moved the default compression to LZ4 and the statistics level recorded histograms Zinder does not export (#225, #405). See [Resource bounds](../../docs/architecture/storage-backend.md#resource-bounds).
