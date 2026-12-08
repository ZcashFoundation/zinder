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
