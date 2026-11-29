# zinder-client

`zinder-client` is the remote-first typed Rust SDK for Zinder wallet-query
consumers. It keeps generated protobuf messages and transport status values
behind `ChainIndex`, `ChainSnapshot`, `EndpointBackedIndex`, `ServerInfo`, and
`IndexerError`.

The [quickstart](https://github.com/ZcashFoundation/zinder/blob/main/docs/reference/integration-surfaces.md#quickstart)
builds a complete program with this crate: the `Cargo.toml` dependencies, a
`main` function, the endpoint and network to pass, and the output to expect.
The SDK speaks Zinder's native `WalletQuery` protocol, so it needs a
`zinder-query` endpoint, not a lightwalletd one.

Connect to a native `WalletQuery` endpoint and pin related reads to one chain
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

Use `sync_compact_blocks` to download a wallet's compact-block range and
resume it after a disconnect. Save each checkpoint in the same transaction as
the wallet changes for its block. Pass `None` for a first sync and your last
saved checkpoint on resume. If the SDK requests a rewind, roll back blocks and
derived wallet state above the final block, and save the replacement checkpoint
in that same transaction before continuing.

```no_run
use tokio_stream::StreamExt as _;
use zinder_client::{
    BlockHeightRange, CompactBlockSyncCheckpoint, IndexerError, RemoteChainIndex, SyncedCompactBlock,
};

async fn sync_range<E: From<IndexerError>>(
    index: &RemoteChainIndex,
    mut range: BlockHeightRange,
    mut saved: Option<CompactBlockSyncCheckpoint>,
    mut apply_and_save: impl AsyncFnMut(SyncedCompactBlock) -> Result<(), E>,
    mut rewind_and_save: impl AsyncFnMut(CompactBlockSyncCheckpoint) -> Result<(), E>,
) -> Result<(), E> {
    'resume: loop {
        let mut blocks = index.sync_compact_blocks(range, saved);
        while let Some(block) = blocks.next().await {
            match block {
                Ok(block) => apply_and_save(block).await?,
                Err(IndexerError::CompactBlockSyncRewindRequired {
                    rewind_to: Some(final_block), ..
                }) => {
                    let checkpoint = CompactBlockSyncCheckpoint {
                        block: final_block,
                        settled_tip: final_block,
                    };
                    rewind_and_save(checkpoint).await?;
                    saved = Some(checkpoint);
                    if let Some(next_height) = final_block.height.next() {
                        range.start = range.start.min(next_height);
                    }
                    continue 'resume;
                }
                Err(error) => return Err(error.into()),
            }
        }
        return Ok(());
    }
}
```

If the epoch pin expires, the SDK refreshes it and continues from the next
unread height while the checkpoint is at or below the reported settlement
cutoff. If you applied blocks above a reported cutoff, rewind even when the
last applied block still exists on the new branch. On reconnect without a
cutoff report, the SDK verifies the saved block on the refreshed chain before
continuing. It also checks the saved settlement anchor if settlement moved
back, and checks any saved anchor it offers as a rewind point. A rewind error
without a rewind point means you need to rebuild from a trusted starting point.

The SDK verifies the checkpoint on each new sync, including after a completed
range. If the visible tip is below the requested target,
`CompactBlockSyncTargetNotVisible` reports the outstanding work and you can
resume later with your last saved checkpoint.

Use `snapshot.compact_blocks_in_range(range)` when tree states or other reads
must share exactly one epoch with the blocks. To inspect the endpoint's per-call
limit, use `ServerInfo::compact_block_range_limit()`. The SDK also exports
`BOUNDED_RANGE_MAX_BLOCKS` for endpoints without wide compact-block ranges.

Methods on `ChainIndex` are canonical or wallet-projection reads. Methods on
`EndpointBackedIndex`, including broadcast, chain events, live mempool reads,
and server metadata, require a reachable endpoint. `Capability` and
`ServerInfo::supports` provide exact-match feature discovery before optional
operations are called.

Zinder keeps account state, trial decryption, keys, signing, proving, and
wallet recovery policy in the consumer. The SDK supplies chain artifacts,
epoch and reorg semantics, event cursors, transaction status, and broadcast.

See the repository's [server-side wallets](https://github.com/ZcashFoundation/zinder/blob/main/docs/reference/integration-surfaces.md#server-side-wallets)
for the full integration sequence and librustzcash ownership boundary.
