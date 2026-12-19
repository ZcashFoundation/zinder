//! A one-block `PostgreSQL` canonical store for the Explorer runtime's tests.

use std::sync::Arc;

use zinder_canonical_facts::{
    CanonicalBlockFacts, CanonicalBlockFactsDigestVersion, CanonicalBlockReplayFormatVersion,
    SerializedBytesDigest, encode_canonical_block_replay,
};
use zinder_core::{
    BlockId, ChainTipMetadata, CommitmentTreeCheckpoint, CommitmentTreeFrontiers, CompactBlock,
    Network, UnixTimestampMillis,
};
use zinder_postgres::{
    PostgresCanonicalBuilder, PostgresCanonicalWriter, PostgresPoolConfig, PostgresWriterConfig,
};
use zinder_segment_store::SegmentBlobStore;
use zinder_store::{
    CanonicalBuildBlock, CanonicalReorgPolicy, CanonicalStoreBuildPlan, RawBlobRetention,
};
use zinder_testkit::{ChainFixture, sample_regtest_upgrade_activations};

/// Builds a store whose baseline is one Regtest block and returns its writer,
/// which still holds the lease, with the network and the baseline tip.
pub(super) async fn one_block_store(
    pool: PostgresPoolConfig,
    blobs: Arc<dyn SegmentBlobStore>,
) -> eyre::Result<(PostgresCanonicalWriter, Network, BlockId)> {
    let schedule = sample_regtest_upgrade_activations();
    let network = schedule.network();
    let chain = ChainFixture::new(network).extend_blocks(1);
    let block = chain
        .blocks()
        .first()
        .ok_or_else(|| eyre::eyre!("missing fixture block"))?;
    let tip = BlockId::new(block.height, block.hash);
    let mut header = block.block_header_artifact();
    header.parent_hash = network.genesis_hash();
    let facts = CanonicalBlockFacts {
        block_header: header,
        serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[]),
        transactions: Vec::new(),
    };
    let prepared = CanonicalBuildBlock {
        replay_envelope: encode_canonical_block_replay(
            &facts,
            CanonicalBlockReplayFormatVersion::CURRENT,
            CanonicalBlockFactsDigestVersion::CURRENT,
        )?,
        compact_block: CompactBlock::empty(
            tip,
            facts.block_header.parent_hash,
            block.block_time_seconds,
            block.compact_block_artifact().chain_metadata(),
        ),
        facts,
        tip_metadata: ChainTipMetadata::empty(),
        tree_state_checkpoint: Some(CommitmentTreeCheckpoint::new(
            tip,
            block.block_time_seconds,
            CommitmentTreeFrontiers::default(),
        )),
        transaction_blobs: Vec::new(),
        block_blob: None,
        proof_input: None,
    };
    let plan = CanonicalStoreBuildPlan::complete(
        &schedule,
        0,
        tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(1)?,
    )?;
    zinder_postgres::upgrade_canonical_schema(&pool, network).await?;
    let config = PostgresWriterConfig::new(pool, blobs, "writer");
    let mut builder = PostgresCanonicalBuilder::begin_construction(config, plan, [42; 32]).await?;
    builder.bulk_load_blocks(vec![prepared], Vec::new()).await?;
    let (writer, _) = builder
        .finish_baseline(tip, UnixTimestampMillis::new(1), &schedule)
        .await?;
    Ok((writer, network, tip))
}
