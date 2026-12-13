# zinder-client

`zinder-client` is the remote-first typed Rust SDK for Zinder wallet-query
consumers. It keeps generated protobuf messages and transport status values
behind `ChainIndex`, `ChainSnapshot`, `ServerInfo`, and `IndexerError`.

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
to download a wallet's compact-block range. Each `SyncedCompactBlock` carries
the block to apply, the `CompactBlockSyncCheckpoint` to save with it, and the
opening chain epoch. Pass `None` as the checkpoint on the first call. On later
calls, keep the original start height and pass the checkpoint saved with the
last applied block. The SDK does not store checkpoints, so your wallet saves
them. The checkpoint is an opaque, versioned token of at most
`CompactBlockSyncCheckpoint::MAX_ENCODED_LEN` bytes: commit
`checkpoint.to_bytes()` and its wallet changes in one transaction, and restore
it with `CompactBlockSyncCheckpoint::from_bytes`. If applying changes and
saving the checkpoint happen separately, restore the durable checkpoint's
wallet state before resuming. A reorg can give a redelivered height a
different hash.

Discard checkpoints saved before the token format and restart from a trusted
wallet state. You can resume with the same token on another replica of the
same network. The checksum detects corruption but does not authenticate the
token. Restore tokens only from trusted storage.

`from_bytes` rejects a truncated or corrupt token and one with an unsupported
version, and the sync rejects a checkpoint from another network or range start
before it reads anything. Each is an `InvalidRequest` that changes nothing, so
keep the wallet state and restore a trusted token or starting state.

The SDK refreshes expired pins and retryable interruptions. It verifies the last
applied hash against the new epoch before continuing. If the block was displaced,
roll back to the checkpoint in `CompactBlockSyncRewindRequired`. The checkpoint
records up to 32 applied block hashes at exponentially spaced heights, so the
SDK rewinds to the highest recorded locator block still on the chain, even
after a restart, rather than to the settlement anchor. Without a surviving recorded
block, it verifies the applied settlement anchor or the block immediately
before the range. If the error carries no checkpoint, establish a trusted
starting state before opening another range. The method's example rolls back
and retries a verified rewind once before surfacing a repeated error.

The SDK also checks the last block of each call when the call ends, because no
later block of that call links to it. If that block is on another fork, even
below settlement, the stream ends with `CompactBlockSyncRewindRequired` for
that block. Its checkpoint keeps the call's earlier blocks that are still on
the chain. Poll the stream until it ends so the check runs.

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
`wallet.read.compact_block_range_v3`, and a nullifier scan needs
`wallet.read.compact_nullifier_range_v1`. Without the capability, the remote
client fails the call with `IndexerError::FailedPrecondition` before it opens
the scan.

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
