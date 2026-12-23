# Verify a shielded scan

<!-- description: Check shielded payment and spend data against a block hash your wallet trusts independently. Learn what the proof covers and when to stop a scan. -->

A wallet restoring from a backup needs to find payments it hasn’t seen yet. If a server changed the encrypted data for one payment, the wallet could miss it even if the starting tree was correct. An **authenticated scan** checks the data the wallet uses to recognize payments and spends before it updates your balance.

## Where trust starts

Choose a later block whose height and hash you know independently, for example from your own validating node. This block is the **anchor**. If the server supplies both the data and the only copy of the anchor, the wallet has no independent check on the chain it received.

For example, with a trusted block at height 3,500,000, you can verify blocks 3,499,900 through 3,499,999. To include block 3,500,000 itself, you need a later anchor.

## Choose a check

Proofs are off by default. Call [`ChainIndex.ServerInfo`](public-endpoints.md#check-the-native-api) and look in `info.common.capabilities` for the proof data your wallet needs.

- **Check the starting point of a restore.** Look for `chain.read.history_proof_v1` to [verify the tree state](../architecture/wallet-data-plane.md#verify-a-historical-tree-state). Compare the tree sizes with your wallet checkpoint.
- **Check payments and spends in each block.** An authenticated scan also needs `chain.read.compact_block_witnesses_v1` to verify the shielded data the server returns.

If you run the server, [enable proofs before indexing from genesis](../runbooks/deploying.md#wallet-verification). To support authenticated scans, also retain full blocks with `--full-blocks`.

## Which blocks can you verify?

When a block has shielded activity, Zinder needs [proof data for every transaction](../architecture/wallet-data-plane.md#compact-witness-encoding) in that block. It can produce this data for transaction versions 4, 5, 6, and 7. Blocks without shielded activity need no transaction proofs.

Later upgrades can add new kinds of bundle to version 7. Zinder [stops indexing](readiness.md#upgrade-not-decodable) below the first block with a bundle it does not decode. Upgrade Zinder to scan past that block.

## Verify a range in Rust

Enable `history-proofs` on `zinder-client` in the [Rust quickstart](integration-surfaces.md#quickstart). The client checks the [required capabilities](capabilities.md#native-index-capabilities) before requesting proofs. If the server lacks a capability or a block can’t be verified, the call fails without returning a partial scan.

Request up to 1,000 consecutive blocks in ascending order. The block before the range must be at or after Heartwood.

For the Mainnet example above, supply the independently trusted hash of block 3,500,000.

```rust
use zinder_client::{
    AuthenticatedScan, BlockHash, BlockHeight, BlockHeightRange, BlockId,
    ChainIndex, HistoryAnchor, IndexerError, Network,
};

pub async fn verify_range(
    index: &dyn ChainIndex,
    trusted_hash: BlockHash,
) -> Result<AuthenticatedScan, IndexerError> {
    let checkpoint = BlockId::new(BlockHeight::new(3_500_000), trusted_hash);
    let anchor = HistoryAnchor::new(Network::ZcashMainnet, checkpoint)?;
    let range = BlockHeightRange::inclusive(
        BlockHeight::new(3_499_900),
        BlockHeight::new(3_499_999),
    );
    index.authenticated_scan(range, &anchor, None).await
}
```

On success, call `into_parts()` on the returned scan to get `(prior, blocks, end)`.

1. Compare `prior` with your wallet checkpoint, including the tree sizes.
2. Scan `blocks` locally. Compare the resulting roots and sizes with `end` before saving progress.

## If verification fails

Keep your last verified checkpoint and don’t use the data. The error tells you what to do next:

| `IndexerError` | What it means | What to do |
| --- | --- | --- |
| `UpgradeScheduleMismatch` | Your anchor follows a network upgrade that the client doesn’t have, or has at another height. The anchor’s own header proves this. | Update `zinder-client`. If it’s current, check your activation schedule and get the anchor from an up-to-date node. Changing servers doesn’t help. |
| `UnsupportedProofFormat` | The proof uses an encoding or transaction format this release can’t read. Any server can cause this, so don’t show it as an update prompt. | Check for a newer release, then try another server. |
| `RemoteFailure` with `HISTORY_ANCHOR_UNAVAILABLE`, or `NetworkMismatch` | The server doesn’t have your anchor, or it serves another network. | Check the anchor and network you configured, then check whether the server has reached that height. |
| `HistoryVerificationFailed` or `TreeStateVerificationFailed` | The data doesn’t match your anchor. The server may have sent invalid data, or your client may be too old or misconfigured in a way the proof can’t show. | Check your client version and configuration, then try another server. |

A mismatch is reported before the client downloads the blocks and tree states for the range. It covers only the upgrade active just below your anchor. Get the anchor from an independent source: if the server chose it, the server can cause this error.

If you get `IndexerError::AuthenticatedScanTooLarge`, [retry with fewer blocks](../architecture/wallet-data-plane.md#range-limits-and-recovery) from the same starting height. A shorter range can’t fix an unsupported transaction. Don’t skip the block or save unverified progress.

## What remains unchecked?

A valid proof ties the [shielded scan fields](../architecture/wallet-data-plane.md#authenticate-a-shielded-scan) to your anchor. You still need to decide whether that anchor belongs to the current chain. The proof excludes transparent data, memos, fees, and transaction authorization.
