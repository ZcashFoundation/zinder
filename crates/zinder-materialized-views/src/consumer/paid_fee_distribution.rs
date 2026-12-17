//! Exact positive miner-collected fee frequencies by block time and UTC day.
//!
//! This materialized view combines canonical transparent values with signed
//! transaction-intrinsic shielded value balances. A transaction whose exact
//! fee is unknown, from a missing input or from facts that give an impossible
//! fee, counts as unavailable; conventional fees are never substituted.

use std::collections::HashMap;

use zinder_core::{
    BlockHash, BlockHeight, TransactionFactsArtifact, TransactionId,
    TransactionIntrinsicValueBalances, TransparentOutPoint, TransparentSpendFact,
    transaction_fee_zat,
};
use zinder_proto::capabilities::EXPLORER_PAID_FEE_DISTRIBUTION_V1;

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

/// Per-block miner-collected fee contributions ordered by block time.
pub const PAID_FEE_DISTRIBUTION_COLUMN_FAMILY: &str = "paid_fee_distribution";
/// Per-height contribution keys used for deterministic rewind.
pub const PAID_FEE_DISTRIBUTION_INDEX_COLUMN_FAMILY: &str = "paid_fee_distribution_index";
/// One exact frequency aggregate per UTC day.
pub const PAID_FEE_DISTRIBUTION_DAY_COLUMN_FAMILY: &str = "paid_fee_distribution_day";
/// Historical and seeded-live-tail coverage metadata.
pub const PAID_FEE_DISTRIBUTION_COVERAGE_COLUMN_FAMILY: &str = "paid_fee_distribution_coverage";

/// Column families owned by this consumer.
pub const PAID_FEE_DISTRIBUTION_COLUMN_FAMILIES: &[&str] = &[
    PAID_FEE_DISTRIBUTION_COLUMN_FAMILY,
    PAID_FEE_DISTRIBUTION_INDEX_COLUMN_FAMILY,
    PAID_FEE_DISTRIBUTION_DAY_COLUMN_FAMILY,
    PAID_FEE_DISTRIBUTION_COVERAGE_COLUMN_FAMILY,
];

/// Stable consumer identity persisted in materialized-view metadata and cursor rows.
pub const PAID_FEE_DISTRIBUTION_CONSUMER_NAME: MaterializedViewConsumerName =
    MaterializedViewConsumerName::from_static("paid_fee_distribution");

/// On-disk schema declaration for the paid-fee distribution consumer.
pub const PAID_FEE_DISTRIBUTION_SCHEMA: MaterializedViewConsumerSchema =
    MaterializedViewConsumerSchema::new(
        PAID_FEE_DISTRIBUTION_CONSUMER_NAME,
        2,
        PAID_FEE_DISTRIBUTION_COLUMN_FAMILIES,
    );

/// Capability advertised when this materialized view is ready.
pub const PAID_FEE_DISTRIBUTION_CAPABILITIES: &[&str] = &[EXPLORER_PAID_FEE_DISTRIBUTION_V1];

/// One exact positive miner-collected fee frequency.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PaidFeeFrequency {
    /// Exact paid fee in zatoshi.
    pub paid_fee_zat: u64,
    /// Number of transactions having this paid fee.
    pub transaction_count: u64,
}

/// One UTC-day bucket, possibly clipped by a query boundary.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PaidFeeDistributionDay {
    /// UTC midnight as Unix seconds.
    pub day_start_unix_seconds: i64,
    /// Exact frequencies sorted by paid fee ascending.
    pub frequencies: Vec<PaidFeeFrequency>,
    /// Non-coinbase transactions missing a transparent prevout or intrinsic artifact.
    pub unavailable_transaction_count: u64,
}

impl From<FeeDistributionAggregate> for PaidFeeDistributionDay {
    fn from(aggregate: FeeDistributionAggregate) -> Self {
        Self {
            day_start_unix_seconds: aggregate.day_start_unix_seconds,
            frequencies: aggregate
                .frequencies
                .into_iter()
                .map(|(paid_fee_zat, transaction_count)| PaidFeeFrequency {
                    paid_fee_zat,
                    transaction_count,
                })
                .collect(),
            unavailable_transaction_count: aggregate.unavailable_transaction_count,
        }
    }
}

/// Exact UTC-day buckets for one half-open block-time range.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PaidFeeDistribution {
    /// Non-empty UTC-day buckets in ascending order.
    pub days: Vec<PaidFeeDistributionDay>,
}

/// Exact paid-fee facts for one canonical block contribution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PaidFeeBlockTotal {
    /// Sum of all paid fees, absent if any non-coinbase fee is unknown.
    pub paid_fee_zat: Option<u64>,
    /// Non-coinbase transactions whose exact fee is unknown.
    pub unavailable_transaction_count: u64,
}

/// Contiguous canonical history materialized by backfill and tailing.
pub type PaidFeeDistributionBackfillCoverage = TimedBackfillCoverage;

/// Durable live-tail interval established when ingest seeds this consumer.
pub type PaidFeeDistributionTailCoverage = TimedTailCoverage;

struct PaidFeeRollup;

impl UtcDayRollupSpec for PaidFeeRollup {
    type Day = FeeDistributionAggregate;
    type Encoded = Vec<u8>;
    type Error = PaidFeeDistributionConsumerError;

    const NAME: MaterializedViewConsumerName = PAID_FEE_DISTRIBUTION_CONSUMER_NAME;
    const CONTRIBUTION_CF: &'static str = PAID_FEE_DISTRIBUTION_COLUMN_FAMILY;
    const INDEX_CF: &'static str = PAID_FEE_DISTRIBUTION_INDEX_COLUMN_FAMILY;
    const DAY_CF: &'static str = PAID_FEE_DISTRIBUTION_DAY_COLUMN_FAMILY;
    const COVERAGE: TimedCoverageSpec = TimedCoverageSpec {
        coverage_cf: PAID_FEE_DISTRIBUTION_COVERAGE_COLUMN_FAMILY,
        backfill_key: b"canonical_backfill",
        tail_key: b"seeded_live_tail",
        tail_flag: TailFlag::AfterBoundary,
        store_error: coverage_store_error,
    };
    const BACKFILL_MAY_PREPEND: bool = true;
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

type Rollup = UtcDayRollupEngine<PaidFeeRollup>;

/// Materializes paid-fee contributions and exact day frequencies.
#[derive(Default)]
pub struct PaidFeeDistributionConsumer {
    rollup: Rollup,
}

impl PaidFeeDistributionConsumer {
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
    ) -> Result<PaidFeeDistribution, PaidFeeDistributionConsumerError> {
        let days =
            Rollup::days_in_time_range(store, start_time_unix_seconds, end_time_unix_seconds)?;
        Ok(PaidFeeDistribution {
            days: days.into_iter().map(PaidFeeDistributionDay::from).collect(),
        })
    }

    /// Reads one exact block contribution.
    pub fn block_total(
        store: &impl MaterializedViewRead,
        block_time_unix_seconds: i64,
        block_height: BlockHeight,
        block_hash: BlockHash,
    ) -> Result<Option<PaidFeeBlockTotal>, PaidFeeDistributionConsumerError> {
        let Some(contribution) =
            Rollup::block_contribution(store, block_time_unix_seconds, block_height, block_hash)?
        else {
            return Ok(None);
        };
        Ok(Some(PaidFeeBlockTotal {
            paid_fee_zat: (contribution.unavailable_transaction_count == 0)
                .then(|| contribution.total_fee_zat())
                .transpose()?,
            unavailable_transaction_count: contribution.unavailable_transaction_count,
        }))
    }

    /// Reads contiguous historical coverage, if backfill has started.
    pub fn backfill_coverage(
        store: &impl MaterializedViewRead,
    ) -> Result<Option<PaidFeeDistributionBackfillCoverage>, MaterializedViewStoreError> {
        Rollup::backfill_coverage(store)
    }

    /// Reads the durable live-tail boundary and contiguous tail tip.
    pub fn tail_coverage(
        store: &impl MaterializedViewRead,
    ) -> Result<Option<PaidFeeDistributionTailCoverage>, MaterializedViewStoreError> {
        Rollup::tail_coverage(store)
    }

    /// Reads complete coverage, joining historical and live-tail intervals.
    pub fn coverage(
        store: &impl MaterializedViewRead,
    ) -> Result<Option<PaidFeeDistributionBackfillCoverage>, MaterializedViewStoreError> {
        Rollup::coverage(store)
    }

    /// Initializes the first height owned by a seeded live tail.
    pub fn initialize_tail_boundary(
        store: &MaterializedViewStore,
        boundary_height: BlockHeight,
    ) -> Result<(), PaidFeeDistributionConsumerError> {
        Rollup::initialize_tail_boundary(store, boundary_height)
    }

    /// Widens an existing startup tail to an earlier canonical boundary.
    pub fn widen_tail_boundary_for_startup(
        store: &MaterializedViewStore,
        boundary_height: BlockHeight,
    ) -> Result<bool, PaidFeeDistributionConsumerError> {
        Rollup::widen_tail_boundary_for_startup(store, boundary_height)
    }

    /// Atomically writes an ordered historical block batch and coverage.
    pub fn write_backfill_batch(
        &mut self,
        store: &MaterializedViewStore,
        blocks: &[BlockCommitContext],
        next_coverage: PaidFeeDistributionBackfillCoverage,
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

impl BlockKeyedConsumer for PaidFeeDistributionConsumer {
    fn name(&self) -> MaterializedViewConsumerName {
        PAID_FEE_DISTRIBUTION_CONSUMER_NAME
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
) -> Result<FeeDistributionAggregate, PaidFeeDistributionConsumerError> {
    let transparent_spends = block.transparent_spends();
    let intrinsic_value_balances = block.transaction_intrinsic_value_balances();
    let mut contribution =
        FeeDistributionAggregate::empty(utc_day_start(block.block_time_unix_seconds));
    for transaction in &block.transactions {
        if transaction.public_facts.is_coinbase {
            continue;
        }
        match exact_paid_fee(
            transaction,
            transparent_spends.as_deref(),
            intrinsic_value_balances.as_deref(),
        ) {
            Some(0) => {}
            Some(fee) => contribution.record_fee(fee)?,
            None => contribution.record_unavailable()?,
        }
    }
    Ok(contribution)
}

/// Returns the transaction's exact fee, or `None` when it is unknown.
///
/// Facts that give an impossible fee read as unknown, as they do on every
/// per-transaction surface, so one transaction never stops the shared
/// materializer batch.
fn exact_paid_fee(
    transaction: &TransactionFactsArtifact,
    transparent_spends: Option<&HashMap<TransparentOutPoint, TransparentSpendFact>>,
    intrinsic_value_balances: Option<&HashMap<TransactionId, TransactionIntrinsicValueBalances>>,
) -> Option<u64> {
    let transaction_id = transaction.location.transaction_id;
    transaction_fee_zat(
        &transaction.public_facts,
        intrinsic_value_balances.and_then(|balances| balances.get(&transaction_id).copied()),
        transaction
            .transparent_inputs
            .iter()
            .chain(&transaction.post_quantum_inputs)
            .map(|input| {
                (
                    input.spent_outpoint,
                    transparent_spends
                        .and_then(|spends| spends.get(&input.spent_outpoint))
                        .map(|spend| spend.spent_value_zat),
                )
            }),
        transaction
            .transparent_outputs
            .iter()
            .map(|output| output.value_zat),
    )
    .ok()
    .flatten()
}

fn coverage_store_error(fault: CoverageFault) -> MaterializedViewStoreError {
    MaterializedViewStoreError::ConsumerPayloadDecode {
        name: PAID_FEE_DISTRIBUTION_COVERAGE_COLUMN_FAMILY,
        reason: PaidFeeDistributionConsumerError::from(fault).to_string(),
    }
}

impl From<CoverageFault> for PaidFeeDistributionConsumerError {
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

impl From<FeeAggregateFault> for PaidFeeDistributionConsumerError {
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

impl From<RollupFault> for PaidFeeDistributionConsumerError {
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

/// Failures surfaced by paid-fee materialization and reads.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PaidFeeDistributionConsumerError {
    /// A query did not specify a non-empty half-open range.
    #[error("paid-fee time range must be non-empty: [{start}, {end})")]
    InvalidTimeRange {
        /// Inclusive range start.
        start: i64,
        /// Exclusive range end.
        end: i64,
    },
    /// UTC-day or endpoint arithmetic overflowed.
    #[error("paid-fee time arithmetic overflowed")]
    TimeOverflow,
    /// A frequency counter overflowed.
    #[error("paid-fee counter overflowed u64")]
    CounterOverflow,
    /// A subtraction was not represented by the stored aggregate.
    #[error("paid-fee counter underflowed")]
    CounterUnderflow,
    /// Two values claim different UTC days.
    #[error("paid-fee day mismatch: expected {expected}, got {actual}")]
    DayMismatch {
        /// Expected UTC-day start.
        expected: i64,
        /// Encoded UTC-day start.
        actual: i64,
    },
    /// Frequency entries were not non-zero and strictly ascending.
    #[error("paid-fee frequencies are not canonical")]
    InvalidFrequencies,
    /// A frequency vector cannot be represented by the codec.
    #[error("paid-fee frequency count exceeds u32")]
    TooManyFrequencies,
    /// A contribution key had the wrong shape.
    #[error("paid-fee contribution key is malformed")]
    MalformedContributionKey,
    /// A signed-time key had the wrong shape.
    #[error("paid-fee time key is malformed")]
    MalformedTimeKey,
    /// A contribution or day aggregate had an invalid encoding.
    #[error("paid-fee distribution value is malformed ({bytes} bytes)")]
    MalformedDistributionValue {
        /// Stored payload length.
        bytes: usize,
    },
    /// Historical coverage had an invalid encoding.
    #[error("paid-fee coverage value is malformed")]
    MalformedCoverage,
    /// Seeded live-tail coverage had an invalid encoding.
    #[error("paid-fee tail coverage value is malformed")]
    MalformedTailCoverage,
    /// A per-height index did not encode one contribution key.
    #[error("paid-fee height index for {height} has invalid length {bytes}")]
    MalformedHeightIndex {
        /// Indexed height.
        height: u32,
        /// Stored payload length.
        bytes: usize,
    },
    /// A contribution key and payload claim different UTC days.
    #[error("paid-fee contribution at {block_time} claims UTC day {day_start}")]
    ContributionDayMismatch {
        /// Block time encoded by the contribution key.
        block_time: i64,
        /// UTC day encoded by the contribution payload.
        day_start: i64,
    },
    /// A contribution key and canonical block hash disagree.
    #[error("paid-fee contribution hash does not match its key")]
    ContributionHashMismatch,
    /// A height index pointed to another height.
    #[error("paid-fee height index requested {requested_height} but stores {indexed_height}")]
    IndexHeightMismatch {
        /// Requested rewind height.
        requested_height: u32,
        /// Height encoded in the contribution key.
        indexed_height: u32,
    },
    /// A height index pointed to an absent contribution.
    #[error("paid-fee index at height {height} has no contribution")]
    MissingIndexedContribution {
        /// Indexed height.
        height: u32,
    },
    /// Only one of a height index and contribution existed.
    #[error("paid-fee state at height {height} is incomplete")]
    IncompleteHeightState {
        /// Incomplete height.
        height: u32,
    },
    /// Existing canonical state conflicts with the applied block.
    #[error("paid-fee state at height {height} conflicts with the applied block")]
    ConflictingHeight {
        /// Conflicting height.
        height: u32,
    },
    /// One batch attempted to handle a height twice.
    #[error("paid-fee batch contains height {height} more than once")]
    DuplicateBatchHeight {
        /// Repeated height.
        height: u32,
    },
    /// Backfill or tail coverage is not contiguous.
    #[error("paid-fee coverage is discontinuous")]
    CoverageDiscontinuous,
    /// A backfill or seed batch was empty.
    #[error("paid-fee backfill batch is empty")]
    EmptyBackfill,
    /// A seeded tail was initialized with a conflicting boundary.
    #[error("paid-fee tail boundary conflicts at height {boundary_height}")]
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
    use std::{
        collections::{BTreeMap, HashMap},
        error::Error,
        sync::Arc,
    };
    use zinder_core::Network;

    use rust_rocksdb::WriteBatch;
    use tempfile::tempdir;
    use zinder_core::{
        LockTime, PrivacyShape, TransactionComponentCounts, TransactionFactsArtifact,
        TransactionId, TransactionIntrinsicValueBalances, TransactionLocation,
        TransactionPublicFacts, TransactionVersion, TransparentInputFact, TransparentLockHash,
        TransparentOutPoint, TransparentOutputFact, TransparentSpendFact,
    };
    use zinder_store::RocksDbResourceBudget;

    use super::*;
    use crate::MaterializedViewStoreOptions;
    use crate::consumer::rollup_kit::SECONDS_PER_DAY;
    use crate::consumer::{
        BlockCommitInput, TransactionIntrinsicValueBalanceFacts, TransparentSpendFacts,
    };

    type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

    fn block_hash(seed: u8) -> BlockHash {
        BlockHash::from_bytes([seed; 32])
    }

    fn transaction(height: BlockHeight, hash: BlockHash, index: u32) -> TransactionFactsArtifact {
        let mut transaction_id_bytes = [0_u8; 32];
        transaction_id_bytes[..4].copy_from_slice(&height.value().to_be_bytes());
        transaction_id_bytes[4..8].copy_from_slice(&index.to_be_bytes());
        let transaction_id = TransactionId::from_bytes(transaction_id_bytes);
        let counts = TransactionComponentCounts::EMPTY;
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
                privacy_shape: PrivacyShape::ShieldedOnly,
                is_coinbase: false,
                orchard_value_balance_zat: None,
                orchard_anchor: None,
                ironwood_value_balance_zat: None,
                unsupported_sections: Vec::new(),
                explicit_fee_zat: None,
                zip233_amount_zat: None,
            },
        )
    }

    fn block(
        height: u32,
        hash_seed: u8,
        block_time_unix_seconds: i64,
        paid_fees_zat: &[Option<u64>],
    ) -> BlockCommitContext {
        let height = BlockHeight::new(height);
        let hash = block_hash(hash_seed);
        let transactions: Vec<_> = paid_fees_zat
            .iter()
            .enumerate()
            .map(|(index, _)| transaction(height, hash, u32::try_from(index).unwrap_or(u32::MAX)))
            .collect();
        let intrinsic_value_balances = transactions
            .iter()
            .zip(paid_fees_zat)
            .filter_map(|(transaction, paid_fee_zat)| {
                paid_fee_zat.map(|paid_fee_zat| {
                    (
                        transaction.location.transaction_id,
                        TransactionIntrinsicValueBalances::new(
                            i64::try_from(paid_fee_zat).unwrap_or(i64::MAX),
                            0,
                            0,
                            0,
                        ),
                    )
                })
            })
            .collect();
        BlockCommitContext::new(
            BlockCommitInput {
                network: zinder_core::Network::ZcashRegtest,
                activations: std::sync::Arc::new(zinder_core::NetworkUpgradeActivations::empty(
                    zinder_core::Network::ZcashRegtest,
                )),
                height,
                block_hash: hash,
                previous_block_hash: block_hash(hash_seed.wrapping_sub(1)),
                block_time_unix_seconds,
                block_size_bytes: 0,
                transactions,
                final_note_commitment_roots: None,
            },
            TransparentSpendFacts::Offline,
        )
        .with_transaction_intrinsic_value_balances(
            TransactionIntrinsicValueBalanceFacts::from_map(Arc::new(intrinsic_value_balances)),
        )
    }

    fn transparent_transaction(
        transparent_input_value_zat: u64,
        transparent_output_value_zat: u64,
    ) -> (
        TransactionFactsArtifact,
        HashMap<TransparentOutPoint, TransparentSpendFact>,
    ) {
        let height = BlockHeight::new(100);
        let canonical_block_hash = block_hash(7);
        let transaction_id = TransactionId::from_bytes([8; 32]);
        let spent_outpoint = TransparentOutPoint::new(TransactionId::from_bytes([9; 32]), 0);
        let counts = TransactionComponentCounts {
            transparent_input_count: 1,
            transparent_output_count: 1,
            ..TransactionComponentCounts::EMPTY
        };
        let transaction = TransactionFactsArtifact::new(
            TransactionLocation::new(transaction_id, height, canonical_block_hash, 1),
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
                privacy_shape: PrivacyShape::TransparentOnly,
                is_coinbase: false,
                orchard_value_balance_zat: None,
                orchard_anchor: None,
                ironwood_value_balance_zat: None,
                unsupported_sections: Vec::new(),
                explicit_fee_zat: None,
                zip233_amount_zat: None,
            },
        )
        .with_transparent_facts(
            vec![TransparentInputFact::new(0, spent_outpoint)],
            vec![TransparentOutputFact::script(
                0,
                transparent_output_value_zat,
                b"script".to_vec(),
            )],
        );
        let transparent_spends = HashMap::from([(
            spent_outpoint,
            TransparentSpendFact::new(
                spent_outpoint,
                0,
                transaction_id,
                1,
                height,
                canonical_block_hash,
                transparent_input_value_zat,
                TransparentLockHash::from_bytes([11; 32]),
                BlockHeight::new(50),
                block_hash(6),
            ),
        )]);
        (transaction, transparent_spends)
    }

    fn open_store() -> TestResult<(tempfile::TempDir, MaterializedViewStore)> {
        let tempdir = tempdir()?;
        let store = MaterializedViewStore::open(
            tempdir.path(),
            MaterializedViewStoreOptions {
                network: Network::ZcashRegtest,
                consumers: &[PAID_FEE_DISTRIBUTION_SCHEMA],
                rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
                sync_writes: false,
                reorg_policy: None,
            },
        )?;
        Ok((tempdir, store))
    }

    fn write_blocks(
        store: &MaterializedViewStore,
        consumer: &mut PaidFeeDistributionConsumer,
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
        consumer: &mut PaidFeeDistributionConsumer,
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
        consumer: &mut PaidFeeDistributionConsumer,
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
    fn exact_fee_combines_transparent_and_all_intrinsic_balances() {
        let (transaction, transparent_spends) = transparent_transaction(50_000, 40_000);
        let intrinsic_value_balances = HashMap::from([(
            transaction.location.transaction_id,
            TransactionIntrinsicValueBalances::new(5_000, -2_000, 30_000, -3_000),
        )]);

        assert_eq!(
            exact_paid_fee(
                &transaction,
                Some(&transparent_spends),
                Some(&intrinsic_value_balances),
            ),
            Some(40_000)
        );
    }

    #[test]
    fn missing_prevout_or_intrinsic_for_transparent_only_is_unavailable() {
        let (transaction, _transparent_spends) = transparent_transaction(50_000, 40_000);
        assert_eq!(
            transaction.public_facts.privacy_shape,
            PrivacyShape::TransparentOnly
        );
        let intrinsic_value_balances = HashMap::from([(
            transaction.location.transaction_id,
            TransactionIntrinsicValueBalances::default(),
        )]);

        assert_eq!(
            exact_paid_fee(&transaction, None, Some(&intrinsic_value_balances)),
            None
        );
        assert_eq!(exact_paid_fee(&transaction, None, None), None);
    }

    #[test]
    fn proven_zero_fee_is_excluded_without_becoming_unavailable() -> TestResult {
        let contribution = contribution_for_block(&block(100, 1, 10, &[Some(0)]))?;

        assert_eq!(contribution.frequencies, BTreeMap::new());
        assert_eq!(contribution.unavailable_transaction_count, 0);
        Ok(())
    }

    #[test]
    fn missing_intrinsic_for_transparent_only_increments_unavailable_count() -> TestResult {
        let (transaction, transparent_spends) = transparent_transaction(50_000, 40_000);
        let block = BlockCommitContext::new(
            BlockCommitInput {
                network: zinder_core::Network::ZcashRegtest,
                activations: std::sync::Arc::new(zinder_core::NetworkUpgradeActivations::empty(
                    zinder_core::Network::ZcashRegtest,
                )),
                height: BlockHeight::new(100),
                block_hash: block_hash(7),
                previous_block_hash: block_hash(6),
                block_time_unix_seconds: 10,
                block_size_bytes: 0,
                transactions: vec![transaction],
                final_note_commitment_roots: None,
            },
            TransparentSpendFacts::from_map(Arc::new(transparent_spends)),
        )
        .with_transaction_intrinsic_value_balances(
            TransactionIntrinsicValueBalanceFacts::from_map(Arc::new(HashMap::new())),
        );

        let contribution = contribution_for_block(&block)?;
        assert_eq!(contribution.frequencies, BTreeMap::new());
        assert_eq!(contribution.unavailable_transaction_count, 1);
        Ok(())
    }

    #[test]
    fn impossible_fee_counts_as_unavailable() -> TestResult {
        let (transaction, transparent_spends) = transparent_transaction(10_000, 40_000);
        let intrinsic_value_balances = HashMap::from([(
            transaction.location.transaction_id,
            TransactionIntrinsicValueBalances::default(),
        )]);
        let block = BlockCommitContext::new(
            BlockCommitInput {
                network: zinder_core::Network::ZcashRegtest,
                activations: std::sync::Arc::new(zinder_core::NetworkUpgradeActivations::empty(
                    zinder_core::Network::ZcashRegtest,
                )),
                height: BlockHeight::new(100),
                block_hash: block_hash(7),
                previous_block_hash: block_hash(6),
                block_time_unix_seconds: 10,
                block_size_bytes: 0,
                transactions: vec![transaction],
                final_note_commitment_roots: None,
            },
            TransparentSpendFacts::from_map(Arc::new(transparent_spends)),
        )
        .with_transaction_intrinsic_value_balances(
            TransactionIntrinsicValueBalanceFacts::from_map(Arc::new(intrinsic_value_balances)),
        );

        let contribution = contribution_for_block(&block)?;
        assert_eq!(contribution.frequencies, BTreeMap::new());
        assert_eq!(contribution.unavailable_transaction_count, 1);
        Ok(())
    }

    #[test]
    fn contribution_excludes_coinbase_transactions() -> TestResult {
        let mut coinbase = transaction(BlockHeight::new(100), block_hash(1), 0);
        coinbase.public_facts.is_coinbase = true;
        let block = BlockCommitContext::new(
            BlockCommitInput {
                network: zinder_core::Network::ZcashRegtest,
                activations: std::sync::Arc::new(zinder_core::NetworkUpgradeActivations::empty(
                    zinder_core::Network::ZcashRegtest,
                )),
                height: BlockHeight::new(100),
                block_hash: block_hash(1),
                previous_block_hash: block_hash(0),
                block_time_unix_seconds: 10,
                block_size_bytes: 0,
                transactions: vec![coinbase],
                final_note_commitment_roots: None,
            },
            TransparentSpendFacts::Offline,
        );

        let contribution = contribution_for_block(&block)?;
        assert_eq!(contribution.frequencies, BTreeMap::new());
        assert_eq!(contribution.unavailable_transaction_count, 0);
        Ok(())
    }

    #[test]
    fn clipped_query_is_half_open_and_tracks_unavailable_transactions() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let mut consumer = PaidFeeDistributionConsumer::new();
        write_blocks(
            &store,
            &mut consumer,
            &[
                block(100, 1, 10, &[Some(10_000)]),
                block(101, 2, 20, &[Some(20_000), None]),
                block(102, 3, SECONDS_PER_DAY, &[Some(10_000)]),
            ],
        )?;

        assert_eq!(
            PaidFeeDistributionConsumer::block_total(
                &store,
                20,
                BlockHeight::new(101),
                block_hash(2)
            )?,
            Some(PaidFeeBlockTotal {
                paid_fee_zat: None,
                unavailable_transaction_count: 1,
            })
        );
        let distribution =
            PaidFeeDistributionConsumer::distribution_in_time_range(&store, 11, SECONDS_PER_DAY)?;
        assert_eq!(distribution.days.len(), 1);
        assert_eq!(
            distribution.days[0],
            PaidFeeDistributionDay {
                day_start_unix_seconds: 0,
                frequencies: vec![PaidFeeFrequency {
                    paid_fee_zat: 20_000,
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
        let mut consumer = PaidFeeDistributionConsumer::new();
        write_blocks(
            &store,
            &mut consumer,
            &[
                block(100, 1, 10, &[Some(10_000)]),
                block(101, 2, 20, &[Some(25_000)]),
            ],
        )?;
        revert_blocks(&store, &mut consumer, &[BlockHeight::new(100)])?;

        let distribution =
            PaidFeeDistributionConsumer::distribution_in_time_range(&store, 0, SECONDS_PER_DAY)?;
        assert_eq!(distribution.days.len(), 1);
        assert_eq!(
            distribution.days[0].frequencies,
            vec![PaidFeeFrequency {
                paid_fee_zat: 25_000,
                transaction_count: 1,
            }]
        );
        Ok(())
    }

    #[test]
    fn fresh_replay_self_initializes_and_advances_the_live_tail() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let mut consumer = PaidFeeDistributionConsumer::new();
        assert!(PaidFeeDistributionConsumer::tail_coverage(&store)?.is_none());

        write_blocks(&store, &mut consumer, &[block(100, 1, 10, &[Some(10_000)])])?;
        let seeded = PaidFeeDistributionConsumer::tail_coverage(&store)?
            .ok_or("replay must self-initialize the live tail")?;
        assert_eq!(seeded.boundary_height, BlockHeight::new(100));
        assert_eq!(seeded.complete_through_height, Some(BlockHeight::new(100)));

        write_blocks(&store, &mut consumer, &[block(101, 2, 20, &[Some(20_000)])])?;
        let advanced = PaidFeeDistributionConsumer::tail_coverage(&store)?
            .ok_or("the live tail must persist across replay batches")?;
        assert_eq!(advanced.boundary_height, BlockHeight::new(100));
        assert_eq!(
            advanced.complete_through_height,
            Some(BlockHeight::new(101))
        );
        Ok(())
    }

    #[test]
    fn coverage_falls_back_to_the_live_tail_without_backfill() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let mut consumer = PaidFeeDistributionConsumer::new();
        assert!(PaidFeeDistributionConsumer::coverage(&store)?.is_none());

        write_blocks(
            &store,
            &mut consumer,
            &[
                block(1, 1, 1_700_000_000, &[Some(10_000)]),
                block(2, 2, 1_700_000_600, &[Some(20_000)]),
            ],
        )?;
        assert!(PaidFeeDistributionConsumer::backfill_coverage(&store)?.is_none());

        let coverage = PaidFeeDistributionConsumer::coverage(&store)?
            .ok_or("coverage must fall back to the live tail")?;
        assert_eq!(coverage.complete_from_height, BlockHeight::new(1));
        assert_eq!(coverage.complete_through_height, BlockHeight::new(2));
        assert_eq!(coverage.complete_from_time_unix_seconds, 1_700_000_000);
        assert_eq!(coverage.complete_through_time_unix_seconds, 1_700_000_600);
        Ok(())
    }

    #[test]
    fn snapshot_range_read_keeps_one_distribution_sequence() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let mut consumer = PaidFeeDistributionConsumer::new();
        write_blocks(&store, &mut consumer, &[block(100, 1, 10, &[Some(10_000)])])?;
        let snapshot = store.read_snapshot();

        let replacement = block(100, 2, 20, &[Some(30_000)]);
        replace_block(&store, &mut consumer, BlockHeight::new(100), &replacement)?;

        let captured =
            PaidFeeDistributionConsumer::distribution_in_time_range(&snapshot, 0, SECONDS_PER_DAY)?;
        let captured_block = PaidFeeDistributionConsumer::block_total(
            &snapshot,
            10,
            BlockHeight::new(100),
            block_hash(1),
        )?;
        drop(snapshot);
        let current =
            PaidFeeDistributionConsumer::distribution_in_time_range(&store, 0, SECONDS_PER_DAY)?;
        assert_eq!(captured.days[0].frequencies[0].paid_fee_zat, 10_000);
        assert_eq!(
            captured_block,
            Some(PaidFeeBlockTotal {
                paid_fee_zat: Some(10_000),
                unavailable_transaction_count: 0,
            })
        );
        assert_eq!(current.days[0].frequencies[0].paid_fee_zat, 30_000);
        Ok(())
    }

    #[test]
    fn reorg_replacement_moves_frequency_between_days_atomically() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let mut consumer = PaidFeeDistributionConsumer::new();
        write_blocks(&store, &mut consumer, &[block(100, 1, 10, &[Some(10_000)])])?;
        let replacement = block(100, 2, SECONDS_PER_DAY + 10, &[Some(30_000)]);
        replace_block(&store, &mut consumer, BlockHeight::new(100), &replacement)?;

        let distribution = PaidFeeDistributionConsumer::distribution_in_time_range(
            &store,
            0,
            2 * SECONDS_PER_DAY,
        )?;
        assert_eq!(
            distribution.days,
            vec![PaidFeeDistributionDay {
                day_start_unix_seconds: SECONDS_PER_DAY,
                frequencies: vec![PaidFeeFrequency {
                    paid_fee_zat: 30_000,
                    transaction_count: 1,
                }],
                unavailable_transaction_count: 0,
            }]
        );
        Ok(())
    }
}
