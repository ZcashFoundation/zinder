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

## Pin-bump checklist

1. Update `COMMIT` and `VERSION` together and record the verification date.
2. List new fields, their tags, and new RPCs. For each
   [consumer pin](../../../../../docs/reference/lightwalletd-compatibility.md#consumer-protocol-pins),
   identify which fields its decoder cannot read and which methods its client
   lacks. Check each new field number against consumer extensions, such as
   Zkool's use of
   [`CompactTx` field 10](../../../../../docs/reference/lightwalletd-compatibility.md#compacttx-field-10).
3. Check the gateway's hand-written field tables. Unknown top-level
   `BlockRange` fields bypass the cache in `gateway/src/block_cache.rs`.
   Check `completed_subtrees` in `gateway/src/prefetch.rs` for changes to
   the three shielded pools (Sapling, Orchard, and Ironwood).
4. Check new read RPCs against the gateway's `REPLAY_READ_ROUTES` list.
   The gateway treats unlisted lightwalletd routes as writes for replay checks.
