# lightwalletd Protocol Provenance

The vendored `compact_formats.proto` and `service.proto` files in this
directory are pinned to the upstream content below, with trailing whitespace
normalized for the repository hygiene gate and the declared deviation below:

- Repository: `https://github.com/zcash/lightwallet-protocol`
- Commit: `299805c19011a027d2c48c5e912dd05041f76156` (tag `v0.6.0`)
- Source paths:
  - `walletrpc/compact_formats.proto`
  - `walletrpc/service.proto`
- Verified on: 2026-11-19

Use the adjacent `COMMIT` file as the machine-readable source of this pin when
deciding whether a future upstream protocol change is an intentional Zinder
compatibility update or unreviewed drift.

The adjacent `VERSION` file holds the release tag that `COMMIT` points to.
`GetLightdInfo.lightwalletProtocolVersion` reports it, so update both files
together. Wallets such as zingolib parse that field as `vMAJOR.MINOR.PATCH` and
refuse to sync below the protocol version they require.

## Post-quantum address extension

`post-quantum-addresses.patch` adds `LightdInfo.pqTransparentSupport` at tag 19
and `GetAddressUtxosReply.pq` at tag 7 with its `PqOutputData` message. These
definitions follow the draft [lightwallet-protocol#39](https://github.com/zcash/lightwallet-protocol/pull/39)
and are wire-compatible with clients compiled from v0.6.0. The release tag
reported by `GetLightdInfo` stays tied to the pristine pin.

The [vendored-proto job](../../../../../.github/workflows/ci-pr.yml) resolves
`VERSION` to `COMMIT`, normalizes trailing whitespace, applies the patch to the
fetched sources, and diffs both schemas against that result. Update the patch
when changing the deviation or when a new upstream pin absorbs it.

## Consumer schema differences

The 2026-12-12 comparison uses the original consumer files and Zinder's
checked-in files, including comments, whitespace, and the post-quantum patch.
Each pair of byte counts gives the consumer size first and Zinder's second.

For both consumers, `compact_formats.proto` goes from 6,490 to 6,487 bytes.
Zinder removes one trailing space from each of lines 28 through 30. The
message definitions match.

The differences in `service.proto` depend on the consumer.

- [ZODL OHTTP gateway at `ecf9134`](https://github.com/zodl-inc/zodl-ohttp/tree/ecf9134b2db8178837fa82f246833d2191b82219/gateway/proto/lightwalletd)
  (lightwalletd `v0.6.1`, `0bf0a408`), 16,054 to 16,428 bytes.
  [The post-quantum patch](post-quantum-addresses.patch) accounts for all
  374 additional bytes.
- [Slipstream's librustzcash at `9a3ffd33`](https://github.com/zcash/librustzcash/tree/9a3ffd33a8cd05be03d3fddceeeb571cb3208b61/zcash_client_backend/lightwallet-protocol/walletrpc),
  15,232 to 16,428 bytes. In addition to the same patch, Zinder adds
  `GetStandardFee` and its `StandardFee` reply (`feeZat` at tag 1 and
  `estimatorVersion` at tag 2). The `GetSubtreeRoots` comment changes
  “shielded pool” to “shielded protocol”.

## Pin-bump checklist

1. Update `COMMIT` and `VERSION` together. Refresh the patch if needed.
   Repeat the byte comparison above and record the date.
2. List new fields, their tags, and new RPCs. For each
   [consumer pin](../../../../../docs/reference/lightwalletd-compatibility.md#consumer-protocol-pins),
   identify which fields its decoder cannot read and which methods its client
   lacks. Reject any change that would emit
   [`CompactTx` field 10](../../../../../docs/reference/lightwalletd-compatibility.md#compacttx-field-10).
3. Check the gateway's hand-written field tables. Unknown top-level
   `BlockRange` fields bypass the cache in `gateway/src/block_cache.rs`.
   Check `completed_subtrees` in `gateway/src/prefetch.rs` for changes to
   the three shielded pools (Sapling, Orchard, and Ironwood).
4. Check new read RPCs against the gateway's `REPLAY_READ_ROUTES` list.
   The gateway treats unlisted lightwalletd routes as writes for replay checks.
