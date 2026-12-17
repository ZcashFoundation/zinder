//! Exact ZIP-317 conventional-fee frequencies by block time and UTC day.
//!
//! This materialized view intentionally does not contain paid fees. It prices
//! each non-coinbase transaction with
//! [`zip317_conventional_fee_zat`](zinder_core::zip317_conventional_fee_zat)
//! at the block height, counts a transaction that function cannot price as
//! unavailable, stores one contribution per block, and maintains exact UTC-day
//! aggregates.

use zinder_core::{BlockHeight, zip317_conventional_fee_zat};
use zinder_proto::capabilities::EXPLORER_CONVENTIONAL_FEE_DISTRIBUTION_V1;

use crate::consumer::coverage_codec::{
    CoverageFault, TailFlag, TimedBackfillCoverage, TimedCoverageSpec, TimedTailCoverage,
};
use crate::consumer::rollup_kit::{
    DayAggregation, FeeAggregateFault, FeeDistributionAggregate, RollupFault, UtcDayRollupEngine,
    UtcDayRollupSpec, utc_day_start,
};
use crate::consumer::{
    BlockCommitContext, BlockKeyedConsumer, MaterializedViewConsumerCtx,
    MaterializedViewConsumerError, MaterializedViewConsumerName, MaterializedViewConsumerSchema,
};
use crate::{MaterializedViewRead, MaterializedViewStore, MaterializedViewStoreError};

/// Per-block ZIP-317 conventional-fee contributions ordered by block time.
pub const CONVENTIONAL_FEE_DISTRIBUTION_COLUMN_FAMILY: &str = "conventional_fee_distribution";
/// Per-height contribution keys used for deterministic rewind.
pub const CONVENTIONAL_FEE_DISTRIBUTION_INDEX_COLUMN_FAMILY: &str =
    "conventional_fee_distribution_index";
/// One exact frequency aggregate per UTC day.
pub const CONVENTIONAL_FEE_DISTRIBUTION_DAY_COLUMN_FAMILY: &str =
    "conventional_fee_distribution_day";
/// Historical and seeded-live-tail coverage metadata.
pub const CONVENTIONAL_FEE_DISTRIBUTION_COVERAGE_COLUMN_FAMILY: &str =
    "conventional_fee_distribution_coverage";

/// Column families owned by this consumer.
pub const CONVENTIONAL_FEE_DISTRIBUTION_COLUMN_FAMILIES: &[&str] = &[
    CONVENTIONAL_FEE_DISTRIBUTION_COLUMN_FAMILY,
    CONVENTIONAL_FEE_DISTRIBUTION_INDEX_COLUMN_FAMILY,
    CONVENTIONAL_FEE_DISTRIBUTION_DAY_COLUMN_FAMILY,
    CONVENTIONAL_FEE_DISTRIBUTION_COVERAGE_COLUMN_FAMILY,
];

/// Stable consumer identity persisted in materialized-view metadata and cursor rows.
pub const CONVENTIONAL_FEE_DISTRIBUTION_CONSUMER_NAME: MaterializedViewConsumerName =
    MaterializedViewConsumerName::from_static("conventional_fee_distribution");

/// Consumer-local schema version 3: computes ZIP 317 Revision 3 from NU8 activation.
pub const CONVENTIONAL_FEE_DISTRIBUTION_SCHEMA: MaterializedViewConsumerSchema =
    MaterializedViewConsumerSchema::new(
        CONVENTIONAL_FEE_DISTRIBUTION_CONSUMER_NAME,
        3,
        CONVENTIONAL_FEE_DISTRIBUTION_COLUMN_FAMILIES,
    );

/// Capability advertised when this materialized view is ready.
pub const CONVENTIONAL_FEE_DISTRIBUTION_CAPABILITIES: &[&str] =
    &[EXPLORER_CONVENTIONAL_FEE_DISTRIBUTION_V1];

/// One exact ZIP-317 conventional-fee frequency.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConventionalFeeFrequency {
    /// ZIP-317 conventional fee in zatoshi, never a paid fee.
    pub zip317_conventional_fee_zat: u64,
    /// Number of transactions having this conventional fee.
    pub transaction_count: u64,
}

/// One UTC-day bucket, possibly clipped by a query boundary.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ConventionalFeeDistributionDay {
    /// UTC midnight as Unix seconds.
    pub day_start_unix_seconds: i64,
    /// Exact frequencies sorted by conventional fee ascending.
    pub frequencies: Vec<ConventionalFeeFrequency>,
    /// Non-coinbase transactions whose complete component shape is unavailable.
    pub unavailable_transaction_count: u64,
}

impl From<FeeDistributionAggregate> for ConventionalFeeDistributionDay {
    fn from(aggregate: FeeDistributionAggregate) -> Self {
        Self {
            day_start_unix_seconds: aggregate.day_start_unix_seconds,
            frequencies: aggregate
                .frequencies
                .into_iter()
                .map(
                    |(zip317_conventional_fee_zat, transaction_count)| ConventionalFeeFrequency {
                        zip317_conventional_fee_zat,
                        transaction_count,
                    },
                )
                .collect(),
            unavailable_transaction_count: aggregate.unavailable_transaction_count,
        }
    }
}

/// Exact UTC-day buckets for one half-open block-time range.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ConventionalFeeDistribution {
    /// Non-empty UTC-day buckets in ascending order.
    pub days: Vec<ConventionalFeeDistributionDay>,
}

/// Contiguous canonical history materialized by backfill and tailing.
pub type ConventionalFeeDistributionBackfillCoverage = TimedBackfillCoverage;

/// Durable live-tail interval established when ingest seeds this consumer.
pub type ConventionalFeeDistributionTailCoverage = TimedTailCoverage;

struct ConventionalFeeRollup;

impl UtcDayRollupSpec for ConventionalFeeRollup {
    type Day = FeeDistributionAggregate;
    type Encoded = Vec<u8>;
    type Error = ConventionalFeeDistributionConsumerError;

    const NAME: MaterializedViewConsumerName = CONVENTIONAL_FEE_DISTRIBUTION_CONSUMER_NAME;
    const CONTRIBUTION_CF: &'static str = CONVENTIONAL_FEE_DISTRIBUTION_COLUMN_FAMILY;
    const INDEX_CF: &'static str = CONVENTIONAL_FEE_DISTRIBUTION_INDEX_COLUMN_FAMILY;
    const DAY_CF: &'static str = CONVENTIONAL_FEE_DISTRIBUTION_DAY_COLUMN_FAMILY;
    const COVERAGE: TimedCoverageSpec = TimedCoverageSpec {
        coverage_cf: CONVENTIONAL_FEE_DISTRIBUTION_COVERAGE_COLUMN_FAMILY,
        backfill_key: b"canonical_backfill",
        tail_key: b"seeded_live_tail",
        tail_flag: TailFlag::AfterBoundary,
        store_error: coverage_store_error,
    };
    const BACKFILL_MAY_PREPEND: bool = false;
    const AGGREGATION: DayAggregation<Self::Day, Self::Error> = DayAggregation::Incremental {
        subtract: |aggregate, day| Ok(aggregate.checked_sub_assign(day)?),
    };

    fn contribution(block: &BlockCommitContext) -> Result<Self::Day, Self::Error> {
        contribution_for_block(block)
    }

    fn day_start(day: &Self::Day) -> i64 {
        day.day_start_unix_seconds
    }

    fn empty_day(day_start: i64) -> Self::Day {
        FeeDistributionAggregate::empty(day_start)
    }

    fn is_empty(day: &Self::Day) -> bool {
        day.is_empty()
    }

    fn add(aggregate: &mut Self::Day, day: &Self::Day) -> Result<(), Self::Error> {
        Ok(aggregate.checked_add_assign(day)?)
    }

    fn encode(day: &Self::Day) -> Result<Self::Encoded, Self::Error> {
        Ok(day.encode()?)
    }

    fn decode(payload: &[u8]) -> Result<Self::Day, Self::Error> {
        Ok(FeeDistributionAggregate::decode(payload)?)
    }
}

type Rollup = UtcDayRollupEngine<ConventionalFeeRollup>;

/// Materializes conventional-fee contributions and exact day frequencies.
#[derive(Default)]
pub struct ConventionalFeeDistributionConsumer {
    rollup: Rollup,
}

impl ConventionalFeeDistributionConsumer {
    /// Builds an empty consumer.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            rollup: Rollup::new(),
        }
    }

    /// Queries exact frequencies for the half-open block-time range `[start, end)`.
    pub fn distribution_in_time_range(
        store: &impl MaterializedViewRead,
        start_time_unix_seconds: i64,
        end_time_unix_seconds: i64,
    ) -> Result<ConventionalFeeDistribution, ConventionalFeeDistributionConsumerError> {
        let days =
            Rollup::days_in_time_range(store, start_time_unix_seconds, end_time_unix_seconds)?;
        Ok(ConventionalFeeDistribution {
            days: days
                .into_iter()
                .map(ConventionalFeeDistributionDay::from)
                .collect(),
        })
    }

    /// Reads contiguous historical coverage, if backfill has started.
    pub fn backfill_coverage(
        store: &impl MaterializedViewRead,
    ) -> Result<Option<ConventionalFeeDistributionBackfillCoverage>, MaterializedViewStoreError>
    {
        Rollup::backfill_coverage(store)
    }

    /// Reads the durable live-tail boundary and contiguous tail tip.
    pub fn tail_coverage(
        store: &impl MaterializedViewRead,
    ) -> Result<Option<ConventionalFeeDistributionTailCoverage>, MaterializedViewStoreError> {
        Rollup::tail_coverage(store)
    }

    /// Reads complete coverage, joining historical and live-tail intervals.
    pub fn coverage(
        store: &impl MaterializedViewRead,
    ) -> Result<Option<ConventionalFeeDistributionBackfillCoverage>, MaterializedViewStoreError>
    {
        Rollup::coverage(store)
    }

    /// Initializes the first height owned by a seeded live tail.
    pub fn initialize_tail_boundary(
        store: &MaterializedViewStore,
        boundary_height: BlockHeight,
    ) -> Result<(), ConventionalFeeDistributionConsumerError> {
        Rollup::initialize_tail_boundary(store, boundary_height)
    }

    /// Widens an existing startup tail to an earlier canonical boundary.
    pub fn widen_tail_boundary_for_startup(
        store: &MaterializedViewStore,
        boundary_height: BlockHeight,
    ) -> Result<bool, ConventionalFeeDistributionConsumerError> {
        Rollup::widen_tail_boundary_for_startup(store, boundary_height)
    }

    /// Atomically writes an ordered historical block batch and coverage.
    pub fn write_backfill_batch(
        &mut self,
        store: &MaterializedViewStore,
        blocks: &[BlockCommitContext],
        next_coverage: ConventionalFeeDistributionBackfillCoverage,
    ) -> Result<(), MaterializedViewConsumerError> {
        self.rollup
            .write_backfill_batch(store, blocks, next_coverage)
    }

    /// Atomically seeds canonical blocks at a newly joined live-tail boundary.
    pub fn write_tail_seed_batch(
        &mut self,
        store: &MaterializedViewStore,
        blocks: &[BlockCommitContext],
    ) -> Result<(), MaterializedViewConsumerError> {
        self.rollup.write_tail_seed_batch(store, blocks)
    }
}

impl BlockKeyedConsumer for ConventionalFeeDistributionConsumer {
    fn name(&self) -> MaterializedViewConsumerName {
        CONVENTIONAL_FEE_DISTRIBUTION_CONSUMER_NAME
    }

    fn begin_batch(
        &mut self,
        _ctx: &mut MaterializedViewConsumerCtx<'_>,
    ) -> Result<(), MaterializedViewConsumerError> {
        self.rollup.begin_batch();
        Ok(())
    }

    fn apply_block(
        &mut self,
        block: &BlockCommitContext,
        ctx: &mut MaterializedViewConsumerCtx<'_>,
    ) -> Result<(), MaterializedViewConsumerError> {
        Ok(self.rollup.apply_block(block, ctx)?)
    }

    fn revert_block(
        &mut self,
        height: BlockHeight,
        ctx: &mut MaterializedViewConsumerCtx<'_>,
    ) -> Result<(), MaterializedViewConsumerError> {
        Ok(self.rollup.revert_block(height, ctx)?)
    }

    fn finish_batch(
        &mut self,
        ctx: &mut MaterializedViewConsumerCtx<'_>,
    ) -> Result<(), MaterializedViewConsumerError> {
        Ok(self.rollup.finish_batch(ctx)?)
    }
}

fn contribution_for_block(
    block: &BlockCommitContext,
) -> Result<FeeDistributionAggregate, ConventionalFeeDistributionConsumerError> {
    let mut contribution =
        FeeDistributionAggregate::empty(utc_day_start(block.block_time_unix_seconds));
    for transaction in &block.transactions {
        let facts = &transaction.public_facts;
        if facts.is_coinbase {
            continue;
        }
        match zip317_conventional_fee_zat(facts, &block.activations, block.height) {
            Some(fee_zat) => contribution.record_fee(fee_zat)?,
            None => contribution.record_unavailable()?,
        }
    }
    Ok(contribution)
}

fn coverage_store_error(fault: CoverageFault) -> MaterializedViewStoreError {
    MaterializedViewStoreError::ConsumerPayloadDecode {
        name: CONVENTIONAL_FEE_DISTRIBUTION_COVERAGE_COLUMN_FAMILY,
        reason: ConventionalFeeDistributionConsumerError::from(fault).to_string(),
    }
}

impl From<CoverageFault> for ConventionalFeeDistributionConsumerError {
    fn from(fault: CoverageFault) -> Self {
        match fault {
            CoverageFault::MalformedBackfill { .. } | CoverageFault::InvertedBackfill { .. } => {
                Self::MalformedCoverage
            }
            CoverageFault::MalformedTail { .. } | CoverageFault::InvertedTail { .. } => {
                Self::MalformedTailCoverage
            }
            CoverageFault::TailBoundaryConflict { boundary_height } => {
                Self::TailBoundaryConflict { boundary_height }
            }
            CoverageFault::EmptyBatch => Self::EmptyBackfill,
            CoverageFault::Discontinuous => Self::CoverageDiscontinuous,
        }
    }
}

impl From<FeeAggregateFault> for ConventionalFeeDistributionConsumerError {
    fn from(fault: FeeAggregateFault) -> Self {
        match fault {
            FeeAggregateFault::CounterOverflow => Self::CounterOverflow,
            FeeAggregateFault::CounterUnderflow => Self::CounterUnderflow,
            FeeAggregateFault::DayMismatch { expected, actual } => {
                Self::DayMismatch { expected, actual }
            }
            FeeAggregateFault::InvalidFrequencies => Self::InvalidFrequencies,
            FeeAggregateFault::TooManyFrequencies => Self::TooManyFrequencies,
            FeeAggregateFault::MalformedValue { bytes } => {
                Self::MalformedDistributionValue { bytes }
            }
        }
    }
}

impl From<RollupFault> for ConventionalFeeDistributionConsumerError {
    fn from(fault: RollupFault) -> Self {
        match fault {
            RollupFault::InvalidTimeRange { start, end } => Self::InvalidTimeRange { start, end },
            RollupFault::TimeOverflow => Self::TimeOverflow,
            RollupFault::MalformedContributionKey => Self::MalformedContributionKey,
            RollupFault::MalformedTimeKey => Self::MalformedTimeKey,
            RollupFault::MalformedHeightIndex { height, bytes } => {
                Self::MalformedHeightIndex { height, bytes }
            }
            RollupFault::ContributionDayMismatch {
                block_time,
                day_start,
            } => Self::ContributionDayMismatch {
                block_time,
                day_start,
            },
            RollupFault::IndexHeightMismatch {
                requested_height,
                indexed_height,
            } => Self::IndexHeightMismatch {
                requested_height,
                indexed_height,
            },
            RollupFault::MissingIndexedContribution { height } => {
                Self::MissingIndexedContribution { height }
            }
            RollupFault::IncompleteHeightState { height } => Self::IncompleteHeightState { height },
            RollupFault::ConflictingHeight { height } => Self::ConflictingHeight { height },
            RollupFault::DuplicateBatchHeight { height } => Self::DuplicateBatchHeight { height },
            RollupFault::StoredDayMismatch { expected, actual } => {
                Self::DayMismatch { expected, actual }
            }
            RollupFault::ConflictingDay { day_start } => Self::DayMismatch {
                expected: day_start,
                actual: day_start,
            },
        }
    }
}

/// Failures surfaced by conventional-fee materialization and reads.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ConventionalFeeDistributionConsumerError {
    /// A query did not specify a non-empty half-open range.
    #[error("conventional-fee time range must be non-empty: [{start}, {end})")]
    InvalidTimeRange {
        /// Inclusive range start.
        start: i64,
        /// Exclusive range end.
        end: i64,
    },
    /// UTC-day or endpoint arithmetic overflowed.
    #[error("conventional-fee time arithmetic overflowed")]
    TimeOverflow,
    /// A frequency counter overflowed.
    #[error("conventional-fee counter overflowed u64")]
    CounterOverflow,
    /// A subtraction was not represented by the stored aggregate.
    #[error("conventional-fee counter underflowed")]
    CounterUnderflow,
    /// Two values claim different UTC days.
    #[error("conventional-fee day mismatch: expected {expected}, got {actual}")]
    DayMismatch {
        /// Expected UTC-day start.
        expected: i64,
        /// Encoded UTC-day start.
        actual: i64,
    },
    /// Frequency entries were not non-zero and strictly ascending.
    #[error("conventional-fee frequencies are not canonical")]
    InvalidFrequencies,
    /// A frequency vector cannot be represented by the codec.
    #[error("conventional-fee frequency count exceeds u32")]
    TooManyFrequencies,
    /// A contribution key had the wrong shape.
    #[error("conventional-fee contribution key is malformed")]
    MalformedContributionKey,
    /// A signed-time key had the wrong shape.
    #[error("conventional-fee time key is malformed")]
    MalformedTimeKey,
    /// A contribution or day aggregate had an invalid encoding.
    #[error("conventional-fee distribution value is malformed ({bytes} bytes)")]
    MalformedDistributionValue {
        /// Stored payload length.
        bytes: usize,
    },
    /// Historical coverage had an invalid encoding.
    #[error("conventional-fee coverage value is malformed")]
    MalformedCoverage,
    /// Seeded live-tail coverage had an invalid encoding.
    #[error("conventional-fee tail coverage value is malformed")]
    MalformedTailCoverage,
    /// A per-height index did not encode one contribution key.
    #[error("conventional-fee height index for {height} has invalid length {bytes}")]
    MalformedHeightIndex {
        /// Indexed height.
        height: u32,
        /// Stored payload length.
        bytes: usize,
    },
    /// A contribution key and payload claim different UTC days.
    #[error("conventional-fee contribution at {block_time} claims UTC day {day_start}")]
    ContributionDayMismatch {
        /// Block time encoded by the contribution key.
        block_time: i64,
        /// UTC day encoded by the contribution payload.
        day_start: i64,
    },
    /// A contribution key and canonical block hash disagree.
    #[error("conventional-fee contribution hash does not match its key")]
    ContributionHashMismatch,
    /// A height index pointed to another height.
    #[error(
        "conventional-fee height index requested {requested_height} but stores {indexed_height}"
    )]
    IndexHeightMismatch {
        /// Requested rewind height.
        requested_height: u32,
        /// Height encoded in the contribution key.
        indexed_height: u32,
    },
    /// A height index pointed to an absent contribution.
    #[error("conventional-fee index at height {height} has no contribution")]
    MissingIndexedContribution {
        /// Indexed height.
        height: u32,
    },
    /// Only one of a height index and contribution existed.
    #[error("conventional-fee state at height {height} is incomplete")]
    IncompleteHeightState {
        /// Incomplete height.
        height: u32,
    },
    /// Existing canonical state conflicts with the applied block.
    #[error("conventional-fee state at height {height} conflicts with the applied block")]
    ConflictingHeight {
        /// Conflicting height.
        height: u32,
    },
    /// One batch attempted to handle a height twice.
    #[error("conventional-fee batch contains height {height} more than once")]
    DuplicateBatchHeight {
        /// Repeated height.
        height: u32,
    },
    /// Backfill or tail coverage is not contiguous.
    #[error("conventional-fee coverage is discontinuous")]
    CoverageDiscontinuous,
    /// A backfill or seed batch was empty.
    #[error("conventional-fee backfill batch is empty")]
    EmptyBackfill,
    /// A seeded tail was initialized with a conflicting boundary.
    #[error("conventional-fee tail boundary conflicts at height {boundary_height}")]
    TailBoundaryConflict {
        /// Requested boundary height.
        boundary_height: u32,
    },
    /// Materialized-view store access failed.
    #[error(transparent)]
    Store(#[from] MaterializedViewStoreError),
}

#[cfg(test)]
mod tests {
    use std::error::Error;
    use zinder_core::Network;

    use rust_rocksdb::WriteBatch;
    use tempfile::tempdir;
    use zinder_core::{
        BlockHash, LockTime, TransactionComponentCounts, TransactionFactsArtifact, TransactionId,
        TransactionLocation, TransactionPublicFacts, TransactionVersion, UnsupportedSection,
        classify_privacy_shape,
    };
    use zinder_store::RocksDbResourceBudget;

    use super::*;
    use crate::MaterializedViewStoreOptions;
    use crate::consumer::rollup_kit::SECONDS_PER_DAY;
    use crate::consumer::{BlockCommitInput, TransparentSpendFacts};

    type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

    fn block_hash(seed: u8) -> BlockHash {
        BlockHash::from_bytes([seed; 32])
    }

    fn transaction(
        height: BlockHeight,
        hash: BlockHash,
        index: u32,
        counts: TransactionComponentCounts,
        unsupported_sections: Vec<UnsupportedSection>,
    ) -> TransactionFactsArtifact {
        let mut transaction_id_bytes = [0_u8; 32];
        transaction_id_bytes[..4].copy_from_slice(&height.value().to_be_bytes());
        transaction_id_bytes[4..8].copy_from_slice(&index.to_be_bytes());
        let transaction_id = TransactionId::from_bytes(transaction_id_bytes);
        TransactionFactsArtifact::new(
            TransactionLocation::new(transaction_id, height, hash, index),
            TransactionPublicFacts {
                transaction_id,
                auth_digest: None,
                wtxid: None,
                version: TransactionVersion::V5,
                consensus_branch_id: None,
                lock_time: LockTime::Unlocked,
                expiry_height: None,
                size_bytes: 0,
                counts,
                privacy_shape: classify_privacy_shape(counts, false, TransactionVersion::V5),
                is_coinbase: false,
                orchard_value_balance_zat: None,
                orchard_anchor: None,
                ironwood_value_balance_zat: None,
                unsupported_sections,
                explicit_fee_zat: None,
                zip233_amount_zat: None,
            },
        )
    }

    /// Builds a Mainnet block below the fee reduction height, where ZIP 317
    /// charges 5,000 zatoshis per logical action.
    fn block(
        height: u32,
        hash_seed: u8,
        block_time_unix_seconds: i64,
        transactions: &[(TransactionComponentCounts, Vec<UnsupportedSection>)],
    ) -> BlockCommitContext {
        let height = BlockHeight::new(height);
        let hash = block_hash(hash_seed);
        BlockCommitContext::new(
            BlockCommitInput {
                network: zinder_core::Network::ZcashMainnet,
                activations: std::sync::Arc::new(zinder_core::NetworkUpgradeActivations::empty(
                    zinder_core::Network::ZcashMainnet,
                )),
                height,
                block_hash: hash,
                previous_block_hash: block_hash(hash_seed.wrapping_sub(1)),
                block_time_unix_seconds,
                block_size_bytes: 0,
                transactions: transactions
                    .iter()
                    .cloned()
                    .enumerate()
                    .map(|(index, (counts, unsupported_sections))| {
                        transaction(
                            height,
                            hash,
                            u32::try_from(index).unwrap_or(u32::MAX),
                            counts,
                            unsupported_sections,
                        )
                    })
                    .collect(),
                final_note_commitment_roots: None,
            },
            TransparentSpendFacts::Offline,
        )
    }

    fn open_store() -> TestResult<(tempfile::TempDir, MaterializedViewStore)> {
        let tempdir = tempdir()?;
        let store = MaterializedViewStore::open(
            tempdir.path(),
            MaterializedViewStoreOptions {
                network: Network::ZcashRegtest,
                consumers: &[CONVENTIONAL_FEE_DISTRIBUTION_SCHEMA],
                rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
                sync_writes: false,
                reorg_policy: None,
            },
        )?;
        Ok((tempdir, store))
    }

    fn write_blocks(
        store: &MaterializedViewStore,
        consumer: &mut ConventionalFeeDistributionConsumer,
        blocks: &[BlockCommitContext],
    ) -> TestResult {
        let mut batch = WriteBatch::default();
        let mut ctx = MaterializedViewConsumerCtx {
            store,
            batch: &mut batch,
        };
        consumer.begin_batch(&mut ctx)?;
        for block in blocks {
            consumer.apply_block(block, &mut ctx)?;
        }
        consumer.finish_batch(&mut ctx)?;
        store.write_batch(&batch)?;
        Ok(())
    }

    fn revert_blocks(
        store: &MaterializedViewStore,
        consumer: &mut ConventionalFeeDistributionConsumer,
        heights: &[BlockHeight],
    ) -> TestResult {
        let mut batch = WriteBatch::default();
        let mut ctx = MaterializedViewConsumerCtx {
            store,
            batch: &mut batch,
        };
        consumer.begin_batch(&mut ctx)?;
        for height in heights {
            consumer.revert_block(*height, &mut ctx)?;
        }
        consumer.finish_batch(&mut ctx)?;
        store.write_batch(&batch)?;
        Ok(())
    }

    fn replace_block(
        store: &MaterializedViewStore,
        consumer: &mut ConventionalFeeDistributionConsumer,
        height: BlockHeight,
        replacement: &BlockCommitContext,
    ) -> TestResult {
        let mut batch = WriteBatch::default();
        let mut ctx = MaterializedViewConsumerCtx {
            store,
            batch: &mut batch,
        };
        consumer.begin_batch(&mut ctx)?;
        consumer.revert_block(height, &mut ctx)?;
        consumer.apply_block(replacement, &mut ctx)?;
        consumer.finish_batch(&mut ctx)?;
        store.write_batch(&batch)?;
        Ok(())
    }

    #[test]
    fn clipped_query_is_half_open_and_tracks_unavailable_transactions() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let mut consumer = ConventionalFeeDistributionConsumer::new();
        let ten_thousand = TransactionComponentCounts::EMPTY;
        let twenty_thousand = TransactionComponentCounts {
            orchard_action_count: 4,
            ..TransactionComponentCounts::EMPTY
        };
        write_blocks(
            &store,
            &mut consumer,
            &[
                block(100, 1, 10, &[(ten_thousand, Vec::new())]),
                block(
                    101,
                    2,
                    20,
                    &[
                        (twenty_thousand, Vec::new()),
                        (
                            ten_thousand,
                            vec![UnsupportedSection::FutureShieldedProtocol],
                        ),
                    ],
                ),
                block(102, 3, SECONDS_PER_DAY, &[(ten_thousand, Vec::new())]),
            ],
        )?;

        let distribution = ConventionalFeeDistributionConsumer::distribution_in_time_range(
            &store,
            11,
            SECONDS_PER_DAY,
        )?;
        assert_eq!(distribution.days.len(), 1);
        assert_eq!(
            distribution.days[0],
            ConventionalFeeDistributionDay {
                day_start_unix_seconds: 0,
                frequencies: vec![ConventionalFeeFrequency {
                    zip317_conventional_fee_zat: 20_000,
                    transaction_count: 1,
                }],
                unavailable_transaction_count: 1,
            }
        );
        Ok(())
    }

    #[test]
    fn revert_subtracts_only_the_reverted_block_frequency() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let mut consumer = ConventionalFeeDistributionConsumer::new();
        let ten_thousand = TransactionComponentCounts::EMPTY;
        let twenty_five_thousand = TransactionComponentCounts {
            orchard_action_count: 5,
            ..TransactionComponentCounts::EMPTY
        };
        write_blocks(
            &store,
            &mut consumer,
            &[
                block(100, 1, 10, &[(ten_thousand, Vec::new())]),
                block(101, 2, 20, &[(twenty_five_thousand, Vec::new())]),
            ],
        )?;
        revert_blocks(&store, &mut consumer, &[BlockHeight::new(100)])?;

        let distribution = ConventionalFeeDistributionConsumer::distribution_in_time_range(
            &store,
            0,
            SECONDS_PER_DAY,
        )?;
        assert_eq!(distribution.days.len(), 1);
        assert_eq!(
            distribution.days[0].frequencies,
            vec![ConventionalFeeFrequency {
                zip317_conventional_fee_zat: 25_000,
                transaction_count: 1,
            }]
        );
        Ok(())
    }

    #[test]
    fn reorg_replacement_moves_frequency_between_days_atomically() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let mut consumer = ConventionalFeeDistributionConsumer::new();
        let ten_thousand = TransactionComponentCounts::EMPTY;
        let thirty_thousand = TransactionComponentCounts {
            orchard_action_count: 6,
            ..TransactionComponentCounts::EMPTY
        };
        write_blocks(
            &store,
            &mut consumer,
            &[block(100, 1, 10, &[(ten_thousand, Vec::new())])],
        )?;
        let replacement = block(
            100,
            2,
            SECONDS_PER_DAY + 10,
            &[(thirty_thousand, Vec::new())],
        );
        replace_block(&store, &mut consumer, BlockHeight::new(100), &replacement)?;

        let distribution = ConventionalFeeDistributionConsumer::distribution_in_time_range(
            &store,
            0,
            2 * SECONDS_PER_DAY,
        )?;
        assert_eq!(
            distribution.days,
            vec![ConventionalFeeDistributionDay {
                day_start_unix_seconds: SECONDS_PER_DAY,
                frequencies: vec![ConventionalFeeFrequency {
                    zip317_conventional_fee_zat: 30_000,
                    transaction_count: 1,
                }],
                unavailable_transaction_count: 0,
            }]
        );
        Ok(())
    }

    #[test]
    fn fresh_replay_self_initializes_the_tail_and_backs_coverage() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let mut consumer = ConventionalFeeDistributionConsumer::new();
        assert!(ConventionalFeeDistributionConsumer::tail_coverage(&store)?.is_none());
        assert!(ConventionalFeeDistributionConsumer::coverage(&store)?.is_none());

        let counts = TransactionComponentCounts::EMPTY;
        write_blocks(
            &store,
            &mut consumer,
            &[
                block(1, 1, 1_700_000_000, &[(counts, Vec::new())]),
                block(2, 2, 1_700_000_600, &[(counts, Vec::new())]),
            ],
        )?;
        let tail = ConventionalFeeDistributionConsumer::tail_coverage(&store)?
            .ok_or("replay must self-initialize the live tail")?;
        assert_eq!(tail.boundary_height, BlockHeight::new(1));
        assert_eq!(tail.complete_through_height, Some(BlockHeight::new(2)));
        assert!(ConventionalFeeDistributionConsumer::backfill_coverage(&store)?.is_none());

        let coverage = ConventionalFeeDistributionConsumer::coverage(&store)?
            .ok_or("coverage must fall back to the live tail")?;
        assert_eq!(coverage.complete_from_height, BlockHeight::new(1));
        assert_eq!(coverage.complete_through_height, BlockHeight::new(2));
        assert_eq!(coverage.complete_from_time_unix_seconds, 1_700_000_000);
        assert_eq!(coverage.complete_through_time_unix_seconds, 1_700_000_600);
        Ok(())
    }
}
