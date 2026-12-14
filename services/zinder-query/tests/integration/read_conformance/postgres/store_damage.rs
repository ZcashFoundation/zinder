//! A damaged `PostgreSQL` store reads as damage, not as history the store
//! never retained.

use std::num::NonZeroU32;

use eyre::{ensure, eyre};
use zinder_core::{ShieldedProtocol, SubtreeRootHash, SubtreeRootIndex, SubtreeRootRange};
use zinder_query::{CanonicalReader, StorageReadError};
use zinder_store::{ArtifactFamily, CanonicalBuildSubtreeRoot};
use zinder_testkit::{CanonicalBaseline, sample_regtest_upgrade_activations};

use super::super::{ReaderHarness, canonical::chain_completing_subtrees};
use super::PostgresReaderHarness;

/// A root the retained history completed must be stored, so its absence is
/// damage rather than the unavailability of a root below retained history.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_missing_retained_subtree_root_reads_as_damage() -> eyre::Result<()> {
    let activations = sample_regtest_upgrade_activations();
    let (chain, completing_height) = chain_completing_subtrees(&activations)?;
    let baseline = [
        ShieldedProtocol::Sapling,
        ShieldedProtocol::Orchard,
        ShieldedProtocol::Ironwood,
    ]
    .into_iter()
    .fold(CanonicalBaseline::new(&chain), |baseline, protocol| {
        baseline.with_subtree_root(CanonicalBuildSubtreeRoot {
            protocol,
            subtree_index: SubtreeRootIndex::new(0),
            root_hash: SubtreeRootHash::from_bytes([0x17; 32]),
            completing_block_height: completing_height,
        })
    });
    let mut harness = PostgresReaderHarness::publish(&baseline, &activations)?;
    let deleted = harness
        .execute("DELETE FROM {schema}.subtree_root WHERE protocol = 1 AND subtree_index = 0")?;
    ensure!(deleted == 1, "the store must hold the Sapling root");
    let reader = harness.canonical_reader()?;

    match reader
        .subtree_roots(SubtreeRootRange::new(
            ShieldedProtocol::Sapling,
            SubtreeRootIndex::new(0),
            NonZeroU32::MIN,
        ))
        .await
    {
        Err(StorageReadError::ArtifactCorrupt {
            family: ArtifactFamily::SubtreeRoot,
            ..
        }) => Ok(()),
        other => Err(eyre!(
            "a missing root within retained history must read as damage, got {other:?}"
        )),
    }
}
