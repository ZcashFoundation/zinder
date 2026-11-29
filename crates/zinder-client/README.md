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

Use [`RemoteChainIndex::sync_compact_blocks`](https://docs.rs/zinder-client/latest/zinder_client/struct.RemoteChainIndex.html#method.sync_compact_blocks)
to download a wallet's compact-block range. Pass your original range and the
checkpoint saved with the last applied block. Commit each new checkpoint and
its wallet changes in the same transaction. The method's example shows how to
apply a block, persist a rewind checkpoint, and resume with the same range.

The SDK refreshes expired pins and verifies the last applied block on the new
epoch. If the block was displaced, roll back to the checkpoint in
`CompactBlockSyncRewindRequired`. If the error carries no checkpoint, restore
the trusted state preceding your original range. The SDK can verify the
saved parent for a shallow rewind and otherwise uses an available saved
settlement anchor within the range.

For a retryable server or transport interruption after the header, the SDK
backs off when the cause calls for it and uses
`IndexerError::compact_range_settled_tip()` to recover the opening cutoff.
If that range delivered applied blocks above the cutoff, restore the rewind
checkpoint before resuming. A newer epoch may settle replacement blocks, so
its cutoff belongs to the new range. The SDK verifies the checkpoint against
a fresh pinned view before delivering more blocks. A disconnect before the
header carries no cutoff and yields no blocks. On a bare `MalformedResponse`
or `NetworkMismatch`, or on `CompactRangeInterrupted` with no cutoff from
`compact_range_settled_tip()`, discard the changes from that attempt and restore
its starting checkpoint. This applies even to blocks below the opening epoch's
settled tip.

A reader that has yet to reach your saved checkpoint or target returns
`CompactBlockSyncTargetNotVisible`. Resume later with your saved checkpoint.
If it cannot honor already applied settlement, it returns
`CompactBlockSyncBasisChanged`. Preserve your saved wallet state and use
a reader that honors that settlement.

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
