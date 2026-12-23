# zinder-client

Read Zcash chain and wallet data from a Zinder server with typed Rust values.
You need Rust 1.100 or later. The example below uses the public Testnet
server, so you don't need a node or an API key.

## Quickstart

Create a project, then add the client and an async runtime:

```bash
cargo new zinder-tip
cd zinder-tip
cargo add zinder-client
cargo add tokio --features macros,rt-multi-thread
```

Replace `src/main.rs` with this program:

```rust,no_run
use zinder_client::{ChainIndex, IndexerError, Network, RemoteChainIndex, RemoteOpenOptions};

#[tokio::main]
async fn main() -> Result<(), IndexerError> {
    let index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint: "https://testnet.wallet.zfnd.org".to_owned(),
        network: Network::ZcashTestnet,
    })?;

    let info = index.server_info().await?;
    println!("server version {}", info.service_version);

    // Every read through `snapshot` comes from the same view of the chain.
    let snapshot = index.snapshot().await?;
    let tip = snapshot.visible_tip_block().await?;
    println!("Testnet tip height {}", tip.height.value());
    Ok(())
}
```

Run it with `cargo run`. It prints the server version and the height of the
latest Testnet block.

For Mainnet, use `https://wallet.zfnd.org` with `Network::ZcashMainnet`. The
client needs a
[native API address](https://github.com/ZcashFoundation/zinder/blob/main/docs/reference/public-endpoints.md#native-hosts).
The lightwalletd address serves a different protocol.

To use your own server, set `endpoint` to its native API address and `network`
to the network it serves. On the Testnet Compose ports, the address is
`http://127.0.0.1:19102`. Use a client release that [matches the server](https://github.com/ZcashFoundation/zinder/blob/main/docs/reference/integration-surfaces.md#match-your-client-to-the-server).

## Connect through a private CA or proxy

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

## Follow blocks through reorgs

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

## Check compatibility and confirm a tip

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

## Scan compact blocks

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

A block scan needs a server that advertises
`chain.read.compact_block_range_v1`, and a nullifier scan needs
`chain.read.compact_nullifier_range_v1`. Without the capability, the remote
client fails the call with `IndexerError::FailedPrecondition` before it opens
the scan.

## Verify a tree state under a trusted block

Enable the `history-proofs` feature on `zinder-client`. Choose a native endpoint that advertises
`chain.read.history_proof_v1`, `chain.read.tree_state_at_height_v1`, and
`chain.read.visible_tip_pin_v1`. Obtain a later block's height and hash from an
independent trusted source (on Mainnet, the first provable block is Heartwood
at height 903,000, committed by header 903,001).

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

The SDK pins proof and state to one view, validates block identity, time, and
active pool roots, and never substitutes an unchecked state or alternate anchor.
Pass `Some(epoch.pin())` (or call `snapshot.verified_tree_state_at`) to stay in
one view; `verified_tree_states_at` and `ChainSnapshot::verified_history`
accept up to `MAX_HISTORY_PROOF_LEAVES` (8) distinct heights. For Regtest, use
`HistoryAnchor::with_activations`.

`IndexerError::UpgradeScheduleMismatch` means the trusted block follows a
network upgrade this client does not expect. Its policy is
`RetryPolicy::ClientActionRequired`: update the client. If it is already
current, check your activation schedule and the trusted block. See
[Verified scans](https://github.com/ZcashFoundation/zinder/blob/main/docs/reference/verified-scans.md)
for error handling and size-check rules.

## Authenticate a shielded scan

Enable the `history-proofs` feature on `zinder-client`. The native server needs
full blocks and history proofs to advertise `chain.read.compact_block_witnesses_v1`.
Choose an ascending range of up to 1,000 blocks (`MAX_AUTHENTICATED_SCAN_BLOCKS`)
after Heartwood. Both endpoints are inclusive. Supply a trusted anchor above
the last block in the range.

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

Use `scan.into_parts()` to inspect the verified prior state, compact blocks,
and expected end state before scanning. On `AuthenticatedScanTooLarge` (64 MiB
separate limits for decoded fields and witness payloads), retry a shorter range
from the same start. See
[Verified scans](https://github.com/ZcashFoundation/zinder/blob/main/docs/reference/verified-scans.md)
and [Wallet data plane](https://github.com/ZcashFoundation/zinder/blob/main/docs/architecture/wallet-data-plane.md#authenticate-a-shielded-scan)
for verification limits.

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
    Ok(server_info.supports(Capability::CompactBlockRange))
}
```

Zinder keeps account state, trial decryption, keys, signing, proving, and
wallet recovery policy in the consumer. The SDK supplies chain artifacts,
epoch and reorg semantics, event cursors, transaction status, and broadcast.

See the repository's [server-side wallets](https://github.com/ZcashFoundation/zinder/blob/main/docs/reference/integration-surfaces.md#server-side-wallets)
for the full integration sequence and librustzcash ownership boundary.
