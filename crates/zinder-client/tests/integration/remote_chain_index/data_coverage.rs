//! Data coverage a wallet-serving query states, read through the remote
//! client.

use std::sync::Arc;

use zinder_client::{
    BlockHeight, BlockHeightRange, Capability, CapabilityDescriptor as _, ChainIndex as _,
    CoverageError, DataClass, HistoryRetention, IndexerError, Network, RemoteChainIndex,
    RemoteOpenOptions, RetryPolicy,
};
use zinder_proto::capabilities::{
    CHAIN_READ_COMPACT_BLOCK_AT_V2, CHAIN_READ_COMPACT_BLOCK_RANGE_V2,
    CHAIN_READ_COMPACT_BLOCK_RANGE_V3,
};
use zinder_query::{
    AdmittedIngestControl, NativeIndexGrpcAdapter, RocksDbCanonicalReader, RocksDbWalletReader,
    WalletEndpointMetadata, WalletServingPairSlot, WalletServingQuery, WalletServingReadPair,
};
use zinder_testkit::{
    ChainFixture, IngestControlFixture, WalletServingStoreFixture,
    sample_regtest_upgrade_activations,
};

use super::spawn_wallet_query;

const TIP: u32 = 2;

fn range(start: u32, end: u32) -> BlockHeightRange {
    BlockHeightRange::inclusive(BlockHeight::new(start), BlockHeight::new(end))
}

/// A remote index over a wallet-serving query of a [`TIP`]-block chain, and
/// the fixtures that must outlive it.
async fn remote_wallet_serving_index() -> eyre::Result<(
    RemoteChainIndex,
    WalletServingStoreFixture,
    IngestControlFixture,
)> {
    let chain_fixture = ChainFixture::new(Network::ZcashRegtest).extend_blocks(TIP);
    let mut store_fixture = WalletServingStoreFixture::from_chain(
        &chain_fixture,
        &sample_regtest_upgrade_activations(),
    )?;
    let (canonical_reader, wallet_reader) = store_fixture.take_readers()?;
    let serving_pair = Arc::new(WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical_reader)?),
        Arc::new(RocksDbWalletReader::new(wallet_reader)),
    )?);
    let ingest_control_fixture = IngestControlFixture::spawn(Network::ZcashRegtest).await?;
    let admitted_ingest_control = AdmittedIngestControl::connect(
        ingest_control_fixture.endpoint(),
        None,
        Network::ZcashRegtest,
    )
    .await?;
    let wallet_query = WalletServingQuery::from_admitted_native_serving_pair(
        WalletServingPairSlot::new(serving_pair),
        admitted_ingest_control,
    );
    let endpoint = spawn_wallet_query(NativeIndexGrpcAdapter::new(
        wallet_query,
        WalletEndpointMetadata::default(),
    ))
    .await?;
    let chain_index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint,
        network: Network::ZcashRegtest,
    })?;
    Ok((chain_index, store_fixture, ingest_control_fixture))
}

#[tokio::test]
async fn server_info_lists_the_classes_the_wallet_serving_query_serves() -> eyre::Result<()> {
    let (chain_index, _store_fixture, _ingest_control_fixture) =
        remote_wallet_serving_index().await?;

    let server_info = chain_index.server_info().await?;
    assert!(server_info.supports(Capability::DataCoverage));
    let policy = server_info
        .data_coverage
        .ok_or_else(|| eyre::eyre!("the server advertised no coverage policy"))?;
    assert_eq!(
        policy.served_classes,
        [
            DataClass::BlockHeaders,
            DataClass::CompactBlocks,
            DataClass::TreeStates,
            DataClass::TransparentAddressIndex,
        ]
    );
    assert_eq!(
        policy.history_retention,
        Some(HistoryRetention::FromGenesis)
    );
    let omissions: Vec<_> = policy
        .method_omissions
        .iter()
        .map(|omission| {
            (
                omission.capability.as_str(),
                omission.omitted_classes.as_slice(),
            )
        })
        .collect();
    assert_eq!(
        omissions,
        [
            (
                CHAIN_READ_COMPACT_BLOCK_AT_V2,
                [DataClass::PostQuantumData].as_slice()
            ),
            (
                CHAIN_READ_COMPACT_BLOCK_RANGE_V2,
                [DataClass::PostQuantumData].as_slice()
            ),
            (
                CHAIN_READ_COMPACT_BLOCK_RANGE_V3,
                [DataClass::PostQuantumData].as_slice()
            ),
        ]
    );

    Ok(())
}

#[tokio::test]
async fn a_snapshot_states_what_the_wallet_serving_query_covers() -> eyre::Result<()> {
    let (chain_index, _store_fixture, _ingest_control_fixture) =
        remote_wallet_serving_index().await?;

    let snapshot = chain_index.snapshot().await?;
    let coverage = snapshot.coverage();
    coverage.require(
        &[
            DataClass::BlockHeaders,
            DataClass::CompactBlocks,
            DataClass::TreeStates,
            DataClass::TransparentAddressIndex,
        ],
        range(1, TIP),
    )?;
    assert_eq!(coverage.sealed_tip(), Ok(None));
    let stated = coverage
        .chain_coverage()
        .ok_or_else(|| eyre::eyre!("the snapshot's coverage is unknown"))?;
    assert_eq!(stated.history_floor(), BlockHeight::new(1));
    assert_eq!(stated.visible_event_floor(), Some(1));
    assert_eq!(stated.settled_event_floor(), Some(1));

    let not_served = coverage.require(&[DataClass::FullBlocks], range(1, TIP));
    assert_eq!(
        not_served,
        Err(CoverageError::ClassNotServed {
            class: DataClass::FullBlocks
        })
    );
    let above_tip = coverage
        .require(&[DataClass::CompactBlocks], range(1, TIP + 1))
        .map_err(IndexerError::from);
    assert!(matches!(
        &above_tip,
        Err(error @ IndexerError::DataNotCovered { .. })
            if error.retry_policy() == RetryPolicy::RefreshChainEpoch
    ));
    Ok(())
}
