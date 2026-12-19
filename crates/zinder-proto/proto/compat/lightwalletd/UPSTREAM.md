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

## Consumer schema differences

Compared on 2026-12-19 against Zinder's checked-in `lightwallet-protocol`
`v0.7.0` files (`compact_formats.proto` and `service.proto` in this directory).

| Consumer cut | File | Consumer bytes | Zinder bytes | Upstream source |
| --- | --- | ---: | ---: | --- |
| `zcash/librustzcash@9a3ffd33` (Slipstream `245a2d2`) | `compact_formats.proto` | 6,490 | 8,449 | [`compact_formats.proto`](https://github.com/zcash/librustzcash/blob/9a3ffd33a8cd05be03d3fddceeeb571cb3208b61/zcash_client_backend/lightwallet-protocol/walletrpc/compact_formats.proto) |
| `zcash/librustzcash@9a3ffd33` (Slipstream `245a2d2`) | `service.proto` | 15,232 | 19,343 | [`service.proto`](https://github.com/zcash/librustzcash/blob/9a3ffd33a8cd05be03d3fddceeeb571cb3208b61/zcash_client_backend/lightwallet-protocol/walletrpc/service.proto) |
| `zodl-inc/zodl-ohttp@ecf9134` | `compact_formats.proto` | 6,490 | 8,449 | [`compact_formats.proto`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/proto/lightwalletd/compact_formats.proto) |
| `zodl-inc/zodl-ohttp@ecf9134` | `service.proto` | 16,054 | 19,343 | [`service.proto`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/proto/lightwalletd/service.proto) |

`zodl-inc/zodl-ohttp@ecf9134b2db8178837fa82f246833d2191b82219` matches
`zcash/lightwalletd@0bf0a40854de6bd9a50400f94f0f94fbb53ac743` (`v0.6.1`)
byte-for-byte for both files (6,490 bytes and 16,054 bytes), across both
[`lightwallet-protocol/walletrpc/`](https://github.com/zcash/lightwalletd/tree/0bf0a40854de6bd9a50400f94f0f94fbb53ac743/lightwallet-protocol/walletrpc)
and [`walletrpc/`](https://github.com/zcash/lightwalletd/tree/0bf0a40854de6bd9a50400f94f0f94fbb53ac743/walletrpc).
The `compact_formats.proto` files in `librustzcash@9a3ffd33` and
`zodl-ohttp@ecf9134` are also byte-for-byte identical.

### `compact_formats.proto` (both cuts: 6,490 -> 8,449 bytes)

- Trailing whitespace removed on three comment lines in `CompactBlock`
  (lines 28 to 30, describing `header`).
- `CompactTx`:
  - Added doc comment line noting post-quantum (PQ) transparent inputs and
    outputs.
  - Revised `fee` (field 3) comment for v7 non-coinbase ZIP 248 fee bundle
    deltas (bundle type 5), zero for absent, coinbase, unreported, or
    overflowing fees, and earlier-version fee calculation.
  - Revised `vout` (field 8) comment to specify legacy outputs (`0` to `n - 1`)
    and point PQ outputs to `pqVout`.
  - Added `repeated CompactTxIn pqVin = 10;`. Upstream `lightwallet-protocol`
    `v0.7.0` assigned field 10 to `pqVin`, superseding the earlier pre-`v0.7.0`
    request to reserve field 10. See
    [`CompactTx` field 10](../../../../../docs/reference/lightwalletd-compatibility.md#compacttx-field-10)
    for the Zkool ZSA conflict and the `v6.40.0` fix.
  - Added `repeated CompactPqTxOut pqVout = 11;`.
- `CompactTxIn`:
  - Revised `prevoutIndex` (field 2) comment to cover `vout` indices for `vin`
    and `CompactPqTxOut.index` for `pqVin`.
- Added message `CompactPqTxOut` (v7 PQ transparent output, ZIP 273):
  - `uint64 value = 1;`
  - `uint32 format = 2;`
  - `uint32 scheme = 3;`
  - `bytes commitment = 4;`
  - `uint32 index = 5;` (shared outpoint index `n + j`).

### `service.proto` (both cuts)

Both `librustzcash@9a3ffd33` (15,232 -> 19,343 bytes) and `zodl-ohttp@ecf9134`
(16,054 -> 19,343 bytes) lack these additions and comment updates in Zinder's
`v0.7.0` file:

- `enum PoolType`: added `PQ_TRANSPARENT = 5;` with comments specifying that
  `GetBlockRange` and `GetMempoolTx` return `UNIMPLEMENTED` when
  `LightdInfo.pqCompactSupport` is false.
- `BlockRange`: revised comment requiring clients to verify server support
  before setting `poolTypes` and check `LightdInfo.pqCompactSupport` before
  naming `PQ_TRANSPARENT`.
- `LightdInfo`: added `bool pqTransparentSupport = 19;` and
  `bool pqCompactSupport = 20;`.
- `TransparentAddressBlockFilter`: revised `address` (field 1) comment for
  legacy t-address or PQ tu-address lookup rules.
- `Address` and `AddressList`: added doc comment defining PQ lookup addresses
  (ZIP 316 Revision 2 Unified Address with prefix `tu`, `tutest`, or
  `turegtest`, max 256 chars, single `0x04` receiver of 33 bytes, per draft
  light client PQ ZIP `zcash/zips#1530`, returning `UNIMPLEMENTED` when
  `pqTransparentSupport == false`) and revised inline comments on
  `Address.address` (field 1) and `AddressList.addresses` (field 1).
- Added message `PqOutputData` (metadata for a v7 PQ transparent output,
  ZIP 273):
  - `uint32 format = 1;`
  - `uint32 scheme = 2;`
  - `bytes commitment = 3;`
- `GetAddressUtxosArg`: revised `addresses` (field 1) comment for legacy
  t-addresses or PQ lookup addresses.
- `GetAddressUtxosReply`: revised comments on `address` (field 6), `index`
  (field 2, shared outpoint index `0..n-1` legacy and `n + j` PQ), and `script`
  (field 3, empty for PQ outputs); added `PqOutputData pq = 7;` with comment
  requiring clients to test message presence rather than `pq.format != 0`.
- `CompactTxStreamer` RPC comments:
  - `GetBlock`: notes `pqVin` and `pqVout` are included when
    `LightdInfo.pqCompactSupport` is true.
  - `GetBlockRangeNullifiers`: notes implementations ignore both
    `PoolType::TRANSPARENT` and `PoolType::PQ_TRANSPARENT`, even when
    `pqCompactSupport` is false.
  - `GetTaddressTxids` and `GetTaddressTransactions`: expanded comments for
    legacy t-address or PQ tu-address matching, spending and creating
    transactions in range, deduplication, and failing instead of returning
    partial history.
  - `GetTaddressBalance`: added comment for legacy transparent or PQ lookup
    addresses.
  - `GetAddressUtxos`: added comment for legacy transparent or PQ lookup
    addresses.

### `service.proto` (`librustzcash@9a3ffd33` only)

In addition to the differences above, `librustzcash@9a3ffd33` (15,232 bytes)
differs from both `zodl-ohttp@ecf9134` (16,054 bytes) and Zinder `v0.7.0`
(19,343 bytes) in three places:

- Missing message `StandardFee`:
  - `uint64 feeZat = 1;`
  - `uint32 estimatorVersion = 2;`
- Missing RPC `GetStandardFee(Empty) returns (StandardFee)` and its doc
  comment.
- `GetSubtreeRoots` doc comment says `shielded pool` instead of
  `shielded protocol`.

## Pin-bump checklist

1. Update `COMMIT` and `VERSION` together, record the verification date, and
   repeat the consumer byte comparison under
   [Consumer schema differences](#consumer-schema-differences) with its
   comparison date.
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
