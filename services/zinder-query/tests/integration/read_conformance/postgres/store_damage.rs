//! Subtree-root reads from a damaged `PostgreSQL` store.
//!
//! A store with complete history covers every completed root. When a covered
//! root's row or its completing header is missing, the read fails as a
//! storage failure, unlike a root below retained history, which is an
//! unavailable artifact.

use std::num::NonZeroU32;

use eyre::eyre;
use tonic::Code;
use zinder_core::{ShieldedProtocol, SubtreeRootHash, SubtreeRootIndex, SubtreeRootRange};
use zinder_postgres::PostgresStoreError;
use zinder_proto::v1::{chain, ops::ErrorReason};
use zinder_query::{CanonicalReader, StorageReadError};
use zinder_store::CanonicalBuildSubtreeRoot;
use zinder_testkit::{CanonicalBaseline, sample_regtest_upgrade_activations};

use super::super::{ReaderHarness, canonical::chain_completing_subtrees};
use super::{PostgresReaderHarness, chain_index_mempool::MempoolEndpoint};

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_missing_retained_subtree_root_reads_as_damage() -> eyre::Result<()> {
    let activations = sample_regtest_upgrade_activations();
    let (chain, completing_height) = chain_completing_subtrees(&activations)?;
    let mut baseline = CanonicalBaseline::new(&chain);
    for protocol in [
        ShieldedProtocol::Sapling,
        ShieldedProtocol::Orchard,
        ShieldedProtocol::Ironwood,
    ] {
        baseline = baseline.with_subtree_root(CanonicalBuildSubtreeRoot {
            protocol,
            subtree_index: SubtreeRootIndex::new(0),
            root_hash: SubtreeRootHash::from_bytes([0x17; 32]),
            completing_block_height: completing_height,
        });
    }
    let mut harness = PostgresReaderHarness::publish(&baseline, &activations)?;
    assert_eq!(served(&mut harness, ShieldedProtocol::Sapling).await?, 1);

    let deleted = harness
        .execute("DELETE FROM {schema}.subtree_root WHERE protocol = 1 AND subtree_index = 0")?;
    assert_eq!(deleted, 1);
    assert_publication_refused(
        &mut harness,
        (ShieldedProtocol::Sapling, chain::ShieldedProtocol::Sapling),
    )
    .await?;
    assert_eq!(served(&mut harness, ShieldedProtocol::Orchard).await?, 1);

    // The tip is two blocks above, so the pinned snapshot stays valid.
    let deleted = harness.execute(&format!(
        "DELETE FROM {{schema}}.block_header WHERE height = {}",
        completing_height.value()
    ))?;
    assert_eq!(deleted, 1);
    assert_publication_refused(
        &mut harness,
        (ShieldedProtocol::Orchard, chain::ShieldedProtocol::Orchard),
    )
    .await?;
    Ok(())
}

/// Returns how many roots from index zero the reader serves for `protocol`.
async fn served(
    harness: &mut PostgresReaderHarness,
    protocol: ShieldedProtocol,
) -> eyre::Result<usize> {
    Ok(harness
        .canonical_reader()?
        .subtree_roots(first_root(protocol))
        .await?
        .len())
}

/// Requires the reader, and `ChainIndex.SubtreeRoots` over it, to refuse the
/// first root of `protocol` as a storage failure.
async fn assert_publication_refused(
    harness: &mut PostgresReaderHarness,
    (protocol, wire_protocol): (ShieldedProtocol, chain::ShieldedProtocol),
) -> eyre::Result<()> {
    match harness
        .canonical_reader()?
        .subtree_roots(first_root(protocol))
        .await
    {
        Err(StorageReadError::Unavailable { source })
            if matches!(
                source.downcast_ref::<PostgresStoreError>(),
                Some(PostgresStoreError::PublicationRefused { .. })
            ) => {}
        other => {
            return Err(eyre!(
                "a missing covered {protocol:?} root must refuse publication, got {other:?}"
            ));
        }
    }

    let mut endpoint = MempoolEndpoint::serve(harness).await?;
    let response = endpoint
        .clients
        .chain
        .subtree_roots(chain::SubtreeRootsRequest {
            shielded_protocol: wire_protocol as i32,
            start_index: 0,
            max_entries: 1,
            at_epoch_id: None,
            at_visible_tip: None,
        })
        .await;
    endpoint.shut_down().await?;
    let status = match response {
        Ok(response) => {
            return Err(eyre!(
                "a missing covered {protocol:?} root must fail, got {response:?}"
            ));
        }
        Err(status) => status,
    };
    assert_eq!(status.code(), Code::Unavailable, "{status:?}");
    super::chain_index_mempool::assert_reason(&status, ErrorReason::StorageUnavailable);
    Ok(())
}

fn first_root(protocol: ShieldedProtocol) -> SubtreeRootRange {
    SubtreeRootRange::new(protocol, SubtreeRootIndex::new(0), NonZeroU32::MIN)
}
