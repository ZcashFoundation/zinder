# lightwalletd Protocol Provenance

The vendored `compact_formats.proto` and `service.proto` files in this
directory are pinned to the upstream content below, with trailing whitespace
normalized for the repository hygiene gate:

- Repository: `https://github.com/zcash/lightwallet-protocol`
- Branch / Release: `release/v0.7.0` ([lightwallet-protocol#42](https://github.com/zcash/lightwallet-protocol/pull/42))
- Commit: `f32801f231d57228546f4b237b5fdb10cbb7854b` (tag `v0.7.0`)
- Source paths:
  - `walletrpc/compact_formats.proto`
  - `walletrpc/service.proto`
- Verified on: 2026-12-15

Use the adjacent `COMMIT` file as the machine-readable source of this pin when
deciding whether a future upstream protocol change is an intentional Zinder
compatibility update or unreviewed drift.

The adjacent `VERSION` file holds the release tag that `COMMIT` points to.
`GetLightdInfo.lightwalletProtocolVersion` reports it, so update both files
together. Wallets such as zingolib parse that field as `vMAJOR.MINOR.PATCH` and
refuse to sync below the protocol version they require.

Upstream `release/v0.7.0` absorbs Zinder's previous local
`post-quantum-addresses.patch` (`LightdInfo.pqTransparentSupport`,
`PqOutputData`, and `GetAddressUtxosReply.pq`) and adds compact post-quantum
transparent data (`CompactTx.pqVin`, `CompactTx.pqVout`, `CompactPqTxOut`,
`PoolType.PQ_TRANSPARENT`, and `LightdInfo.pqCompactSupport`). No local `.proto`
deviation patches remain.
