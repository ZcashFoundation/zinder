# zinder-client

`zinder-client` is the remote-first typed Rust SDK for Zinder wallet-query
consumers. It keeps generated protobuf messages and transport status values
behind `ChainIndex`, `ChainSnapshot`, `ServerInfo`, and `IndexerError`.

The [quickstart](https://github.com/ZcashFoundation/zinder/blob/main/docs/reference/integration-surfaces.md#quickstart)
builds a complete program with this crate: the `Cargo.toml` dependencies, a
`main` function, the endpoint and network to pass, and the output to expect.
The SDK speaks Zinder's native `ChainIndex` and `WalletIndex` protocol, so it needs a
`zinder-query` endpoint, not a lightwalletd one.

Connect to a native query endpoint and pin related reads to one chain
epoch:

```no_run
use zinder_client::{
    ChainIndex, IndexerError, Network, RemoteChainIndex, RemoteOpenOptions,
};

async fn read_visible_tip(endpoint: String) -> Result<(), IndexerError> {
    let index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint,
        network: Network::ZcashMainnet,
    })?;
    let snapshot = index.snapshot().await?;
    let visible_tip = snapshot.visible_tip_block().await?;
    let _ = visible_tip;
    Ok(())
}
```

`snapshot()` calls `current_epoch()`, which sends a `VisibleTipBlock` RPC.
The example then reads the tip in the captured epoch.

For a server behind a private CA and a SOCKS5 proxy, supply the connection
settings when opening the client:

```no_run
use zinder_client::{
    ChainIndex, IndexerError, Network, RemoteChainIndex, RemoteClientOptions, RemoteOpenOptions,
};

async fn read_private_tip(ca_pem: Vec<u8>, spki_sha256: [u8; 32]) -> Result<(), IndexerError> {
    let index = RemoteChainIndex::connect_with_options(
        RemoteOpenOptions {
            endpoint: "https://wallet.internal:443".to_owned(),
            network: Network::ZcashTestnet,
        },
        RemoteClientOptions::default()
            .with_tls_ca_pem(ca_pem)
            .with_tls_spki_pin(spki_sha256)
            .with_socks5_proxy("socks5h://127.0.0.1:9050")
            .with_read_retries(),
    )?;
    let _ = index.visible_tip_block(None).await?;
    Ok(())
}
```

See the [remote client settings](https://github.com/ZcashFoundation/zinder/blob/main/docs/reference/integration-surfaces.md#remote-client-settings)
for trust, proxy, retry, and WebAssembly behavior.

Use [`RemoteChainIndex::follow_blocks`](https://docs.rs/zinder-client/latest/zinder_client/struct.RemoteChainIndex.html#method.follow_blocks)
to keep a wallet's or plugin's state in step with the chain. The server
resolves every fork, so a reorg arrives as a `FollowStep::Rewind` to the exact
common ancestor, followed by the new branch as `FollowStep::Apply` steps.
Apply each step and save its `FollowCheckpoint` in one transaction. The SDK
stores nothing for you.

```no_run
use tokio_stream::StreamExt as _;
use zinder_client::{
    BlockHeight, FollowCheckpoint, FollowFamily, FollowStart, FollowStep, IndexerError,
    RemoteChainIndex,
};

async fn follow(index: &RemoteChainIndex, saved: Option<Vec<u8>>) -> Result<(), IndexerError> {
    let start = match saved {
        Some(token) => FollowStart::Checkpoint(FollowCheckpoint::from_bytes(token)?),
        None => FollowStart::Height(BlockHeight::new(1)),
    };
    let mut steps = index.follow_blocks(start, FollowFamily::Visible).await?;
    while let Some(step) = steps.next().await {
        match step? {
            FollowStep::Apply { block, checkpoint } => {
                // In one transaction: apply `block` and save `checkpoint.as_bytes()`.
                let _ = (block, checkpoint);
            }
            FollowStep::Rewind { fork_point, checkpoint } => {
                // In one transaction: undo blocks above `fork_point.height`
                // and save `checkpoint.as_bytes()`.
                let _ = (fork_point, checkpoint);
            }
            FollowStep::Settle { settled_tip } => {
                // Blocks at or below `settled_tip` will never be rewound.
                let _ = settled_tip;
            }
            FollowStep::Idle { freshness } => {
                // `freshness.state` tells a quiet chain from a stalled index.
                let _ = freshness;
            }
            _ => {}
        }
    }
    Ok(())
}
```

The checkpoint is an opaque, versioned token of at most
`FollowCheckpoint::MAX_ENCODED_LEN` bytes, and only the store that issued it
accepts it. A checkpoint from another store, another network, or the other
family fails with the `FOLLOW_CHECKPOINT_INVALID` reason and changes nothing.

The stream ends after its first error. Follow the error's retry policy: for
`RetryPolicy::RetryWithBackoff`, open a new stream from the last saved
checkpoint. `IndexerError::ResnapshotRequired`, whose policy is
`RetryPolicy::Resnapshot`, means no trusted point reaches the saved state, as
after a reorg deeper than the server's displaced-block archive. Discard the
followed state and rebuild it from a fresh snapshot.

`FollowFamily::Settled` delivers only blocks below the server's settled
watermark and never rewinds.

A plugin can check every capability it needs when it connects.
`RemoteChainIndex::connect_and_preflight` fails with one
`IndexerError::IncompatibleServer` that lists each missing capability and an
unsupported contract revision, and checks each replacement channel the same
way. Before it publishes output built through a tip, the plugin calls
`confirm_current`. The tip is confirmed only while the server still serves it
and its writer recently confirmed that chain against its node:

```no_run
use zinder_client::{
    BlockId, Capability, IndexerError, RemoteChainIndex, RemoteOpenOptions, TipConfirmation,
};

async fn publish_through(options: RemoteOpenOptions, tip: BlockId) -> Result<(), IndexerError> {
    let index = RemoteChainIndex::connect_and_preflight(
        options,
        &[Capability::BlockIdBySelector, Capability::VisibleTipPin],
    )
    .await?;
    match index.confirm_current(tip).await? {
        TipConfirmation::Current(confirmation) => {
            // Publish before `confirmation.valid_until()`.
            let _ = confirmation;
        }
        TipConfirmation::Withheld(reason) => {
            // Keep the previous output. `reason` says why, such as a reorg
            // that displaced `tip` or a writer that lost its node.
            let _ = reason;
        }
    }
    Ok(())
}
```

Use `snapshot.compact_blocks_in_range(range)` when tree states or other reads
must share exactly one epoch with the blocks. To inspect the endpoint's per-call
limit, use `ServerInfo::compact_block_range_limit()`. The SDK also exports
`BOUNDED_RANGE_MAX_BLOCKS` for endpoints without wide compact-block ranges.

To select pools or scan from the tip downward, pass a `CompactRangeQuery` to
`scan_compact_blocks`. A start height above the end height scans in descending
order, and the stream follows that order. `scan_compact_nullifiers` takes the
same query and streams only the shielded nullifiers, for spend detection. It
rejects a query that selects the transparent pool.

```no_run
use tokio_stream::StreamExt as _;
use zinder_client::{BlockHeight, ChainIndex, CompactPool, CompactRangeQuery, IndexerError};

async fn scan_orchard_downward<T: ChainIndex>(index: &T) -> Result<(), IndexerError> {
    let snapshot = index.snapshot().await?;
    let mut query = CompactRangeQuery::new(BlockHeight::new(200), BlockHeight::new(101));
    query.pools = vec![CompactPool::Orchard];
    let mut blocks = snapshot.scan_compact_blocks(query).await?;
    while let Some(block) = blocks.next().await {
        let block = block?;
        let _ = block;
    }
    Ok(())
}
```

A descending or pool-filtered block scan needs a server that advertises
`chain.read.compact_block_range_v3`, and a nullifier scan needs
`chain.read.compact_nullifier_range_v1`. Without the capability, the remote
client fails the call with `IndexerError::FailedPrecondition` before it opens
the scan.

## Verify a tree state under a trusted block

Enable the `history-proofs` feature and use a native endpoint that advertises
`chain.read.history_proof_v1`, `chain.read.tree_state_at_height_v2`, and
`chain.read.visible_tip_pin_v1`. Obtain a later block's height and hash from an
independent source your wallet trusts. On Mainnet, the first provable block
is Heartwood at height 903,000. The header at 903,001 commits to that block.
To prove the state at 903,001 itself, use a later header.

```no_run
# #[cfg(feature = "history-proofs")]
# mod wallet {
use zinder_client::{
    BlockHeight, BlockId, ChainIndex, HistoryAnchor, IndexerError, Network, VerifiedTreeState,
};

async fn verified_state(
    index: &dyn ChainIndex,
    height: BlockHeight,
    trusted_block: BlockId,
) -> Result<VerifiedTreeState, IndexerError> {
    let anchor = HistoryAnchor::new(Network::ZcashMainnet, trusted_block)?;
    index.verified_tree_state_at(height, &anchor, None).await
}
# }
# fn main() {}
```

The SDK pins the proof and the tree state to one view. It checks the block
hash, height, time, and each active pool's root. Use `verified.state()` for
the tree state and `verified.block()` for the authenticated leaf. The anchor
determines which chain you trust. A valid proof cannot show that this chain
has the most work or that a compact block contains every wallet transaction.

Pass `Some(epoch.pin())` to stay in an existing sync attempt, or call
`snapshot.verified_tree_state_at(height, &anchor)` on its `ChainSnapshot`.
With `None`, the remote client can repeat both reads once if the view expires.
If a reorg displaced the anchor, check it with your trusted source before
retrying. The client never substitutes another anchor or an unchecked state.

An invalid request or unsupported local schedule fails before the remote
read. On `IndexerError::HistoryVerificationFailed` or
`IndexerError::TreeStateVerificationFailed`, discard the response and
check the endpoint and the wallet's trusted inputs.

To check the two boundaries of a scan, use
`index.verified_tree_states_at(&[prior, end], &anchor, None)`. It requests one
proof and checks both states in the same view. A failure at either height
rejects the batch. Results follow your input order. The same method on a
snapshot uses its captured pin.

Both `verified_tree_states_at` and `ChainSnapshot::verified_history` accept up
to `zinder_client::MAX_HISTORY_PROOF_LEAVES` distinct heights (eight). Use
`verified_history` when you need only the authenticated block identities,
times, and roots. To check a scan, compare both the roots and tree sizes
with the downloaded frontiers. ZIP 221 commits to the roots without
separately committing to the tree sizes.

For independent verification, `ChainSnapshot::history_proof` returns the
unverified evidence. Regtest wallets supply their own trusted upgrade
schedule with `HistoryAnchor::with_activations`.

## Authenticate a shielded scan

Use `authenticated_scan` to check the compact fields a wallet uses to find
notes and spends. Enable `history-proofs` and choose an endpoint advertising
`chain.read.compact_block_witnesses_v1`. The store must retain both full
blocks and history proofs.

```no_run
# #[cfg(feature = "history-proofs")]
# mod wallet {
use zinder_client::{
    AuthenticatedScan, BlockHeightRange, ChainIndex, HistoryAnchor, IndexerError,
};

async fn checked_range(
    index: &dyn ChainIndex,
    range: BlockHeightRange,
    anchor: &HistoryAnchor,
) -> Result<AuthenticatedScan, IndexerError> {
    index.authenticated_scan(range, anchor, None).await
}
# }
# fn main() {}
```

Supply an independently trusted anchor above the last requested block.
The range is ascending and inclusive. Its predecessor must be at or after
Heartwood. For a pinned scan, use `snapshot.authenticated_scan(range, anchor)`.
An expired pin discards the entire response. An unpinned call can start
over once under the same anchor.

Use `scan.into_parts()` to get the prior state, blocks, and expected end
state. Only scan after the call succeeds. The SDK checks the block identities,
transaction positions and IDs, commitments, nullifiers, ephemeral keys, and
ciphertext prefixes. It omits fees and transparent data. A wallet needs
trusted starting tree sizes and should compare its own final roots and
sizes before committing. The proof cannot establish the best chain.

Request at most `MAX_AUTHENTICATED_SCAN_BLOCKS` (1,000). On
`IndexerError::AuthenticatedScanTooLarge`, retry fewer blocks from the same
start. The SDK enforces separate 64 MiB limits on decoded transaction
fields and witness payloads. An unsupported transaction version, missing
capability, or verification failure stops the scan without an unchecked
fallback.

## Discover endpoint capabilities

`ChainIndex` carries both canonical and wallet-projection reads and the calls
that need a live endpoint collaborator: broadcast, chain events, live mempool
reads, the standard fee, and server metadata. With `RemoteChainIndex`, every
call goes to the endpoint.

`Capability` and `CapabilityDescriptor::supports` provide exact-match feature
discovery before optional operations are called. `ServerInfo` implements the
trait, so import `CapabilityDescriptor` to call `supports` on it:

```no_run
use zinder_client::{Capability, CapabilityDescriptor, ChainIndex, IndexerError, RemoteChainIndex};

async fn can_scan_descending(index: &RemoteChainIndex) -> Result<bool, IndexerError> {
    let server_info = index.server_info().await?;
    Ok(server_info.supports(Capability::CompactBlockScan))
}
```

Zinder keeps account state, trial decryption, keys, signing, proving, and
wallet recovery policy in the consumer. The SDK supplies chain artifacts,
epoch and reorg semantics, event cursors, transaction status, and broadcast.

See the repository's [server-side wallets](https://github.com/ZcashFoundation/zinder/blob/main/docs/reference/integration-surfaces.md#server-side-wallets)
for the full integration sequence and librustzcash ownership boundary.
