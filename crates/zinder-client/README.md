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
to download a wallet's compact-block range. Keep the original start height
and pass the checkpoint saved with the last applied block. Commit all checkpoint
fields and their wallet changes in one transaction. If applying changes and saving
the checkpoint happen separately, restore the durable checkpoint's wallet state
before resuming. A reorg can give a redelivered height a different hash.

The SDK refreshes expired pins and retryable interruptions. It verifies the last
applied hash against the new epoch before continuing. If the block was displaced,
roll back to the checkpoint in `CompactBlockSyncRewindRequired`. The SDK can
verify a saved parent, an applied settlement anchor, or the block immediately
before the range. If the error carries no checkpoint, establish a trusted
starting state before opening another range. The method's example rolls back
and retries a verified rewind once before surfacing a repeated error.

On `CompactBlockSyncRangeInvalid`, discard the offending call's changes and
restore the returned checkpoint. This applies even below settlement if the
call broke the stream contract. If there is no checkpoint, restore the state
from before the range. Surface the underlying cause and keep earlier completed
calls. When retryable interruptions exhaust the SDK's attempts, follow the error's
retry policy and resume from the saved checkpoint.

A reader can be behind the checkpoint, the target height, or the wallet's
recorded settlement. `CompactBlockSyncTargetNotVisible` and
`CompactBlockSyncSettlementPending` leave saved progress pending. Retry with
backoff. `CompactBlockSyncBasisChanged` means the applied settlement block
is missing from the reader's chain. Keep saved wallet state and surface the
error to the operator.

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
