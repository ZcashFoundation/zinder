//! Canonical transaction-component totals by block time and UTC day.
//!
//! The materialized view keeps one fixed-width contribution per block, a height
//! index for deterministic rewind, one aggregate per UTC day, and a separate
//! contiguous historical-coverage row. Time-range reads use day aggregates
//! only for whole UTC days and scan block contributions for clipped boundary
//! days, preserving exact half-open block-time semantics.

use zinder_core::{BlockHeight, TransactionFactsArtifact};

use crate::consumer::coverage_codec::{
    CoverageFault, TailFlag, TimedBackfillCoverage, TimedCoverageSpec, TimedTailCoverage,
};
use crate::consumer::rollup_kit::{
    DayAggregation, RollupFault, UtcDayRollupEngine, UtcDayRollupSpec, utc_day_start,
};
use crate::consumer::{
    BlockCommitContext, BlockKeyedConsumer, MaterializedViewConsumerCtx,
    MaterializedViewConsumerError, MaterializedViewConsumerName, MaterializedViewConsumerSchema,
};
use crate::{MaterializedViewRead, MaterializedViewStore, MaterializedViewStoreError};

/// Per-block contributions ordered by signed block time, then height.
pub const TRANSACTION_COMPONENT_SUMMARY_COLUMN_FAMILY: &str = "transaction_component_summary";
/// Per-height contribution keys used for deterministic rewind.
pub const TRANSACTION_COMPONENT_SUMMARY_INDEX_COLUMN_FAMILY: &str =
    "transaction_component_summary_index";
/// One aggregate row per UTC day.
pub const TRANSACTION_COMPONENT_SUMMARY_DAY_COLUMN_FAMILY: &str =
    "transaction_component_summary_day";
/// Contiguous historical materialization coverage.
pub const TRANSACTION_COMPONENT_SUMMARY_COVERAGE_COLUMN_FAMILY: &str =
    "transaction_component_summary_coverage";

/// Column families owned by the transaction-component summary consumer.
pub const TRANSACTION_COMPONENT_SUMMARY_COLUMN_FAMILIES: &[&str] = &[
    TRANSACTION_COMPONENT_SUMMARY_COLUMN_FAMILY,
    TRANSACTION_COMPONENT_SUMMARY_INDEX_COLUMN_FAMILY,
    TRANSACTION_COMPONENT_SUMMARY_DAY_COLUMN_FAMILY,
    TRANSACTION_COMPONENT_SUMMARY_COVERAGE_COLUMN_FAMILY,
];

/// Stable consumer identity persisted in materialized-view metadata and cursor rows.
pub const TRANSACTION_COMPONENT_SUMMARY_CONSUMER_NAME: MaterializedViewConsumerName =
    MaterializedViewConsumerName::from_static("transaction_component_summary");

/// Version 2 appends transaction predicate totals to the fixed-width rows.
///
/// Version-1 rows are not readable as version 2, so this change requires a
/// fresh materialized-view store rebuilt from a certified recovery source.
pub const TRANSACTION_COMPONENT_SUMMARY_SCHEMA: MaterializedViewConsumerSchema =
    MaterializedViewConsumerSchema::new(
        TRANSACTION_COMPONENT_SUMMARY_CONSUMER_NAME,
        2,
        TRANSACTION_COMPONENT_SUMMARY_COLUMN_FAMILIES,
    );

const TIME_KEY_LEN: usize = 8;
const TOTAL_FIELD_COUNT: usize = 23;
const TOTALS_LEN: usize = TOTAL_FIELD_COUNT * size_of::<u64>();
const EXTREMA_LEN: usize = 1 + 2 * size_of::<i64>();
const SUMMARY_VALUE_LEN: usize = TIME_KEY_LEN + TOTALS_LEN + EXTREMA_LEN;

/// Additive transaction-component totals independent of any product wire.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct TransactionComponentTotals {
    /// Canonical transactions.
    pub transaction_count: u64,
    /// Transparent inputs.
    pub transparent_input_count: u64,
    /// Transparent outputs.
    pub transparent_output_count: u64,
    /// Sapling spends.
    pub sapling_spend_count: u64,
    /// Sapling outputs.
    pub sapling_output_count: u64,
    /// Orchard actions.
    pub orchard_action_count: u64,
    /// Ironwood actions.
    pub ironwood_action_count: u64,
    /// Sprout `JoinSplit` descriptions.
    pub sprout_joinsplit_count: u64,
    /// Transactions with any Sapling component.
    pub sapling_transaction_count: u64,
    /// Transactions with any Orchard component.
    pub orchard_transaction_count: u64,
    /// Transactions with any Ironwood component.
    pub ironwood_transaction_count: u64,
    /// Transactions with any Sprout component.
    pub sprout_transaction_count: u64,
    /// Transactions with a Sapling or Orchard component.
    pub sapling_or_orchard_transaction_count: u64,
    /// Transactions with Sapling but no Orchard component.
    pub sapling_without_orchard_transaction_count: u64,
    /// Transactions with Orchard but no Sapling component.
    pub orchard_without_sapling_transaction_count: u64,
    /// Transactions with both Sapling and Orchard components.
    pub sapling_and_orchard_transaction_count: u64,
    /// Transactions with Sapling-or-Orchard inputs and outputs and no transparent
    /// inputs or outputs.
    pub sapling_or_orchard_fully_shielded_transaction_count: u64,
    /// Transactions, including coinbase, with any Sapling, Orchard, or
    /// Ironwood component. Sprout-only transactions do not count.
    pub sapling_orchard_or_ironwood_transaction_count: u64,
    /// Non-coinbase transactions without Sapling, Orchard, or Ironwood
    /// components. Sprout-only transactions count.
    pub non_coinbase_without_sapling_orchard_or_ironwood_transaction_count: u64,
    /// Non-coinbase transactions with a Sapling, Orchard, or Ironwood
    /// component and at least one transparent input and output.
    pub non_coinbase_sapling_orchard_or_ironwood_with_transparent_inputs_and_outputs_transaction_count:
        u64,
    /// Non-coinbase transactions with a Sapling, Orchard, or Ironwood
    /// component and no transparent inputs or outputs.
    pub non_coinbase_sapling_orchard_or_ironwood_without_transparent_inputs_or_outputs_transaction_count:
        u64,
    /// Coinbase transactions, independent of their component counts.
    pub coinbase_transaction_count: u64,
    /// Transactions excluded from every predicate counter because the parsed
    /// public facts retain unsupported sections.
    pub transaction_predicate_unavailable_count: u64,
}

impl TransactionComponentTotals {
    fn checked_add(self, other: Self) -> Option<Self> {
        Some(Self {
            transaction_count: self
                .transaction_count
                .checked_add(other.transaction_count)?,
            transparent_input_count: self
                .transparent_input_count
                .checked_add(other.transparent_input_count)?,
            transparent_output_count: self
                .transparent_output_count
                .checked_add(other.transparent_output_count)?,
            sapling_spend_count: self
                .sapling_spend_count
                .checked_add(other.sapling_spend_count)?,
            sapling_output_count: self
                .sapling_output_count
                .checked_add(other.sapling_output_count)?,
            orchard_action_count: self
                .orchard_action_count
                .checked_add(other.orchard_action_count)?,
            ironwood_action_count: self
                .ironwood_action_count
                .checked_add(other.ironwood_action_count)?,
            sprout_joinsplit_count: self
                .sprout_joinsplit_count
                .checked_add(other.sprout_joinsplit_count)?,
            sapling_transaction_count: self
                .sapling_transaction_count
                .checked_add(other.sapling_transaction_count)?,
            orchard_transaction_count: self
                .orchard_transaction_count
                .checked_add(other.orchard_transaction_count)?,
            ironwood_transaction_count: self
                .ironwood_transaction_count
                .checked_add(other.ironwood_transaction_count)?,
            sprout_transaction_count: self
                .sprout_transaction_count
                .checked_add(other.sprout_transaction_count)?,
            sapling_or_orchard_transaction_count: self
                .sapling_or_orchard_transaction_count
                .checked_add(other.sapling_or_orchard_transaction_count)?,
            sapling_without_orchard_transaction_count: self
                .sapling_without_orchard_transaction_count
                .checked_add(other.sapling_without_orchard_transaction_count)?,
            orchard_without_sapling_transaction_count: self
                .orchard_without_sapling_transaction_count
                .checked_add(other.orchard_without_sapling_transaction_count)?,
            sapling_and_orchard_transaction_count: self
                .sapling_and_orchard_transaction_count
                .checked_add(other.sapling_and_orchard_transaction_count)?,
            sapling_or_orchard_fully_shielded_transaction_count: self
                .sapling_or_orchard_fully_shielded_transaction_count
                .checked_add(
                other.sapling_or_orchard_fully_shielded_transaction_count,
            )?,
            sapling_orchard_or_ironwood_transaction_count: self
                .sapling_orchard_or_ironwood_transaction_count
                .checked_add(other.sapling_orchard_or_ironwood_transaction_count)?,
            non_coinbase_without_sapling_orchard_or_ironwood_transaction_count: self
                .non_coinbase_without_sapling_orchard_or_ironwood_transaction_count
                .checked_add(other.non_coinbase_without_sapling_orchard_or_ironwood_transaction_count)?,
            non_coinbase_sapling_orchard_or_ironwood_with_transparent_inputs_and_outputs_transaction_count: self
                .non_coinbase_sapling_orchard_or_ironwood_with_transparent_inputs_and_outputs_transaction_count
                .checked_add(
                    other.non_coinbase_sapling_orchard_or_ironwood_with_transparent_inputs_and_outputs_transaction_count,
                )?,
            non_coinbase_sapling_orchard_or_ironwood_without_transparent_inputs_or_outputs_transaction_count: self
                .non_coinbase_sapling_orchard_or_ironwood_without_transparent_inputs_or_outputs_transaction_count
                .checked_add(
                    other.non_coinbase_sapling_orchard_or_ironwood_without_transparent_inputs_or_outputs_transaction_count,
                )?,
            coinbase_transaction_count: self
                .coinbase_transaction_count
                .checked_add(other.coinbase_transaction_count)?,
            transaction_predicate_unavailable_count: self
                .transaction_predicate_unavailable_count
                .checked_add(other.transaction_predicate_unavailable_count)?,
        })
    }

    fn fields(self) -> [u64; TOTAL_FIELD_COUNT] {
        [
            self.transaction_count,
            self.transparent_input_count,
            self.transparent_output_count,
            self.sapling_spend_count,
            self.sapling_output_count,
            self.orchard_action_count,
            self.ironwood_action_count,
            self.sprout_joinsplit_count,
            self.sapling_transaction_count,
            self.orchard_transaction_count,
            self.ironwood_transaction_count,
            self.sprout_transaction_count,
            self.sapling_or_orchard_transaction_count,
            self.sapling_without_orchard_transaction_count,
            self.orchard_without_sapling_transaction_count,
            self.sapling_and_orchard_transaction_count,
            self.sapling_or_orchard_fully_shielded_transaction_count,
            self.sapling_orchard_or_ironwood_transaction_count,
            self.non_coinbase_without_sapling_orchard_or_ironwood_transaction_count,
            self.non_coinbase_sapling_orchard_or_ironwood_with_transparent_inputs_and_outputs_transaction_count,
            self.non_coinbase_sapling_orchard_or_ironwood_without_transparent_inputs_or_outputs_transaction_count,
            self.coinbase_transaction_count,
            self.transaction_predicate_unavailable_count,
        ]
    }

    fn from_fields(fields: [u64; TOTAL_FIELD_COUNT]) -> Self {
        Self {
            transaction_count: fields[0],
            transparent_input_count: fields[1],
            transparent_output_count: fields[2],
            sapling_spend_count: fields[3],
            sapling_output_count: fields[4],
            orchard_action_count: fields[5],
            ironwood_action_count: fields[6],
            sprout_joinsplit_count: fields[7],
            sapling_transaction_count: fields[8],
            orchard_transaction_count: fields[9],
            ironwood_transaction_count: fields[10],
            sprout_transaction_count: fields[11],
            sapling_or_orchard_transaction_count: fields[12],
            sapling_without_orchard_transaction_count: fields[13],
            orchard_without_sapling_transaction_count: fields[14],
            sapling_and_orchard_transaction_count: fields[15],
            sapling_or_orchard_fully_shielded_transaction_count: fields[16],
            sapling_orchard_or_ironwood_transaction_count: fields[17],
            non_coinbase_without_sapling_orchard_or_ironwood_transaction_count: fields[18],
            non_coinbase_sapling_orchard_or_ironwood_with_transparent_inputs_and_outputs_transaction_count: fields[19],
            non_coinbase_sapling_orchard_or_ironwood_without_transparent_inputs_or_outputs_transaction_count: fields[20],
            coinbase_transaction_count: fields[21],
            transaction_predicate_unavailable_count: fields[22],
        }
    }
}

/// One UTC-day result bucket, possibly clipped by the requested time range.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct TransactionComponentDay {
    /// UTC midnight as Unix seconds.
    pub day_start_unix_seconds: i64,
    /// Additive totals inside this bucket.
    pub totals: TransactionComponentTotals,
    /// Earliest block time carrying a Sapling-or-Orchard transaction.
    pub first_sapling_or_orchard_transaction_time_unix_seconds: Option<i64>,
    /// Latest block time carrying a Sapling-or-Orchard transaction.
    pub last_sapling_or_orchard_transaction_time_unix_seconds: Option<i64>,
}

impl TransactionComponentDay {
    fn empty(day_start_unix_seconds: i64) -> Self {
        Self {
            day_start_unix_seconds,
            ..Self::default()
        }
    }

    fn checked_add(self, other: Self) -> Option<Self> {
        if self.day_start_unix_seconds != other.day_start_unix_seconds {
            return None;
        }
        Some(Self {
            day_start_unix_seconds: self.day_start_unix_seconds,
            totals: self.totals.checked_add(other.totals)?,
            first_sapling_or_orchard_transaction_time_unix_seconds: min_optional(
                self.first_sapling_or_orchard_transaction_time_unix_seconds,
                other.first_sapling_or_orchard_transaction_time_unix_seconds,
            ),
            last_sapling_or_orchard_transaction_time_unix_seconds: max_optional(
                self.last_sapling_or_orchard_transaction_time_unix_seconds,
                other.last_sapling_or_orchard_transaction_time_unix_seconds,
            ),
        })
    }
}

/// Exact aggregate and UTC-day buckets for one half-open block-time range.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TransactionComponentSummary {
    /// Additive totals across all returned buckets.
    pub totals: TransactionComponentTotals,
    /// Non-empty UTC-day buckets in ascending order.
    pub days: Vec<TransactionComponentDay>,
}

/// Contiguous canonical history materialized by backfill and subsequent tailing.
pub type TransactionComponentBackfillCoverage = TimedBackfillCoverage;

/// Durable live-tail interval established when ingest seeds the consumer cursor.
pub type TransactionComponentTailCoverage = TimedTailCoverage;

struct TransactionComponentRollup;

impl UtcDayRollupSpec for TransactionComponentRollup {
    type Day = TransactionComponentDay;
    type Encoded = [u8; SUMMARY_VALUE_LEN];
    type Error = TransactionComponentSummaryConsumerError;

    const NAME: MaterializedViewConsumerName = TRANSACTION_COMPONENT_SUMMARY_CONSUMER_NAME;
    const CONTRIBUTION_CF: &'static str = TRANSACTION_COMPONENT_SUMMARY_COLUMN_FAMILY;
    const INDEX_CF: &'static str = TRANSACTION_COMPONENT_SUMMARY_INDEX_COLUMN_FAMILY;
    const DAY_CF: &'static str = TRANSACTION_COMPONENT_SUMMARY_DAY_COLUMN_FAMILY;
    const COVERAGE: TimedCoverageSpec = TimedCoverageSpec {
        coverage_cf: TRANSACTION_COMPONENT_SUMMARY_COVERAGE_COLUMN_FAMILY,
        backfill_key: b"canonical_backfill",
        tail_key: b"seeded_live_tail",
        tail_flag: TailFlag::AfterBoundary,
        store_error: coverage_store_error,
    };
    const BACKFILL_MAY_PREPEND: bool = false;
    // Sapling-or-Orchard time extrema cannot be subtracted, so every touched
    // day is rebuilt from its contributions.
    const AGGREGATION: DayAggregation<Self::Day, Self::Error> = DayAggregation::Recompute;

    fn contribution(block: &BlockCommitContext) -> Result<Self::Day, Self::Error> {
        contribution_for_block(block)
    }

    fn day_start(day: &Self::Day) -> i64 {
        day.day_start_unix_seconds
    }

    fn empty_day(day_start: i64) -> Self::Day {
        TransactionComponentDay::empty(day_start)
    }

    fn is_empty(day: &Self::Day) -> bool {
        day.totals.transaction_count == 0
    }

    fn add(aggregate: &mut Self::Day, day: &Self::Day) -> Result<(), Self::Error> {
        *aggregate = aggregate
            .checked_add(*day)
            .ok_or(TransactionComponentSummaryConsumerError::CounterOverflow)?;
        Ok(())
    }

    fn encode(day: &Self::Day) -> Result<Self::Encoded, Self::Error> {
        Ok(encode_summary_value(*day))
    }

    fn decode(payload: &[u8]) -> Result<Self::Day, Self::Error> {
        decode_summary_value(payload)
    }
}

type Rollup = UtcDayRollupEngine<TransactionComponentRollup>;

/// Materializes transaction component contributions and UTC-day aggregates.
#[derive(Default)]
pub struct TransactionComponentSummaryConsumer {
    rollup: Rollup,
}

impl TransactionComponentSummaryConsumer {
    /// Builds an empty consumer with no pending batch state.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            rollup: Rollup::new(),
        }
    }

    /// Queries exact `[start, end)` block-time totals and ascending UTC days.
    ///
    /// Whole UTC days read their aggregate row. A clipped first or last day is
    /// rebuilt from per-block contributions so blocks exactly at `end` are
    /// excluded.
    pub fn summary_in_time_range(
        store: &impl MaterializedViewRead,
        start_time_unix_seconds: i64,
        end_time_unix_seconds: i64,
    ) -> Result<TransactionComponentSummary, TransactionComponentSummaryConsumerError> {
        let days =
            Rollup::days_in_time_range(store, start_time_unix_seconds, end_time_unix_seconds)?;
        let mut totals = TransactionComponentTotals::default();
        for day in &days {
            totals = totals
                .checked_add(day.totals)
                .ok_or(TransactionComponentSummaryConsumerError::CounterOverflow)?;
        }
        Ok(TransactionComponentSummary { totals, days })
    }

    /// Reads contiguous historical coverage, when a backfill has started.
    pub fn backfill_coverage(
        store: &impl MaterializedViewRead,
    ) -> Result<Option<TransactionComponentBackfillCoverage>, MaterializedViewStoreError> {
        Rollup::backfill_coverage(store)
    }

    /// Reads the durable seeded live-tail boundary and contiguous tail tip.
    pub fn tail_coverage(
        store: &impl MaterializedViewRead,
    ) -> Result<Option<TransactionComponentTailCoverage>, MaterializedViewStoreError> {
        Rollup::tail_coverage(store)
    }

    /// Initializes the first height owned by a seeded live tail.
    ///
    /// The call is idempotent for the same boundary and rejects a conflicting
    /// boundary. Normal apply/revert batches durably maintain the tail's
    /// contiguous `complete_through` endpoint.
    pub fn initialize_tail_boundary(
        store: &MaterializedViewStore,
        boundary_height: BlockHeight,
    ) -> Result<(), TransactionComponentSummaryConsumerError> {
        Rollup::initialize_tail_boundary(store, boundary_height)
    }

    /// Widens an existing startup tail to an earlier canonical boundary.
    ///
    /// Contribution rows are preserved, while the contiguous-tail marker is
    /// reset so startup seeding can revalidate every height from the widened
    /// boundary. Calls with the same or a later boundary are no-ops. Ingest
    /// must call this before its chain-event tailer starts.
    pub fn widen_tail_boundary_for_startup(
        store: &MaterializedViewStore,
        boundary_height: BlockHeight,
    ) -> Result<bool, TransactionComponentSummaryConsumerError> {
        Rollup::widen_tail_boundary_for_startup(store, boundary_height)
    }

    /// Reads contiguous complete coverage after joining backfill to live tail.
    ///
    /// Until historical coverage reaches the height immediately before the
    /// seeded tail boundary, this returns the historical range alone. Once the
    /// ranges touch or overlap, `complete_through` advances to the live-tail
    /// endpoint.
    pub fn coverage(
        store: &impl MaterializedViewRead,
    ) -> Result<Option<TransactionComponentBackfillCoverage>, MaterializedViewStoreError> {
        Rollup::coverage(store)
    }

    /// Atomically writes an ordered historical block batch and coverage.
    ///
    /// The chain-event cursor is intentionally untouched. Repeating an
    /// identical batch is idempotent; conflicting rows fail closed.
    pub fn write_backfill_batch(
        &mut self,
        store: &MaterializedViewStore,
        blocks: &[BlockCommitContext],
        next_coverage: TransactionComponentBackfillCoverage,
    ) -> Result<(), MaterializedViewConsumerError> {
        self.rollup
            .write_backfill_batch(store, blocks, next_coverage)
    }

    /// Atomically seeds canonical blocks already visible at a newly joined
    /// live-tail boundary without advancing the chain-event cursor.
    ///
    /// Startup uses this for the unsettled range that predates the cursor a
    /// newly added consumer inherits from existing materialized-view consumers. Reorg
    /// events subsequently own these rows exactly like ordinary tail writes.
    pub fn write_tail_seed_batch(
        &mut self,
        store: &MaterializedViewStore,
        blocks: &[BlockCommitContext],
    ) -> Result<(), MaterializedViewConsumerError> {
        self.rollup.write_tail_seed_batch(store, blocks)
    }
}

impl BlockKeyedConsumer for TransactionComponentSummaryConsumer {
    fn name(&self) -> MaterializedViewConsumerName {
        TRANSACTION_COMPONENT_SUMMARY_CONSUMER_NAME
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
) -> Result<TransactionComponentDay, TransactionComponentSummaryConsumerError> {
    let day_start = utc_day_start(block.block_time_unix_seconds);
    let mut contribution = TransactionComponentDay::empty(day_start);
    for transaction in &block.transactions {
        let transaction_totals = totals_for_transaction(transaction);
        contribution.totals = contribution
            .totals
            .checked_add(transaction_totals)
            .ok_or(TransactionComponentSummaryConsumerError::CounterOverflow)?;
        if transaction_totals.sapling_or_orchard_transaction_count > 0 {
            contribution.first_sapling_or_orchard_transaction_time_unix_seconds = Some(
                contribution
                    .first_sapling_or_orchard_transaction_time_unix_seconds
                    .map_or(block.block_time_unix_seconds, |existing| {
                        existing.min(block.block_time_unix_seconds)
                    }),
            );
            contribution.last_sapling_or_orchard_transaction_time_unix_seconds = Some(
                contribution
                    .last_sapling_or_orchard_transaction_time_unix_seconds
                    .map_or(block.block_time_unix_seconds, |existing| {
                        existing.max(block.block_time_unix_seconds)
                    }),
            );
        }
    }
    Ok(contribution)
}

fn totals_for_transaction(transaction: &TransactionFactsArtifact) -> TransactionComponentTotals {
    let counts = transaction.public_facts.counts;
    let has_sapling = counts.sapling_spend_count > 0 || counts.sapling_output_count > 0;
    let has_orchard = counts.orchard_action_count > 0;
    let has_ironwood = counts.ironwood_action_count > 0;
    let has_sprout = counts.sprout_joinsplit_count > 0;
    let has_shielded_protocol = has_sapling || has_orchard || has_ironwood;
    let predicates_are_unavailable = !transaction.public_facts.unsupported_sections.is_empty();
    let is_sapling_or_orchard = has_sapling || has_orchard;
    let has_sapling_or_orchard_input = counts.sapling_spend_count > 0 || has_orchard;
    let has_sapling_or_orchard_output = counts.sapling_output_count > 0 || has_orchard;
    let is_sapling_or_orchard_fully_shielded = has_sapling_or_orchard_input
        && has_sapling_or_orchard_output
        && counts.transparent_input_count == 0
        && counts.transparent_output_count == 0;
    let is_transparent = !predicates_are_unavailable
        && !transaction.public_facts.is_coinbase
        && !has_shielded_protocol;
    let is_mixed_transparent_shielded = !predicates_are_unavailable
        && !transaction.public_facts.is_coinbase
        && has_shielded_protocol
        && counts.transparent_input_count > 0
        && counts.transparent_output_count > 0;
    let is_fully_shielded = !predicates_are_unavailable
        && !transaction.public_facts.is_coinbase
        && has_shielded_protocol
        && counts.transparent_input_count == 0
        && counts.transparent_output_count == 0;
    TransactionComponentTotals {
        transaction_count: 1,
        transparent_input_count: u64::from(counts.transparent_input_count),
        transparent_output_count: u64::from(counts.transparent_output_count),
        sapling_spend_count: u64::from(counts.sapling_spend_count),
        sapling_output_count: u64::from(counts.sapling_output_count),
        orchard_action_count: u64::from(counts.orchard_action_count),
        ironwood_action_count: u64::from(counts.ironwood_action_count),
        sprout_joinsplit_count: u64::from(counts.sprout_joinsplit_count),
        sapling_transaction_count: u64::from(has_sapling),
        orchard_transaction_count: u64::from(has_orchard),
        ironwood_transaction_count: u64::from(has_ironwood),
        sprout_transaction_count: u64::from(has_sprout),
        sapling_or_orchard_transaction_count: u64::from(is_sapling_or_orchard),
        sapling_without_orchard_transaction_count: u64::from(has_sapling && !has_orchard),
        orchard_without_sapling_transaction_count: u64::from(has_orchard && !has_sapling),
        sapling_and_orchard_transaction_count: u64::from(has_sapling && has_orchard),
        sapling_or_orchard_fully_shielded_transaction_count: u64::from(is_sapling_or_orchard_fully_shielded),
        sapling_orchard_or_ironwood_transaction_count:
            u64::from(!predicates_are_unavailable && has_shielded_protocol),
        non_coinbase_without_sapling_orchard_or_ironwood_transaction_count:
            u64::from(is_transparent),
        non_coinbase_sapling_orchard_or_ironwood_with_transparent_inputs_and_outputs_transaction_count:
            u64::from(is_mixed_transparent_shielded),
        non_coinbase_sapling_orchard_or_ironwood_without_transparent_inputs_or_outputs_transaction_count:
            u64::from(is_fully_shielded),
        coinbase_transaction_count:
            u64::from(!predicates_are_unavailable && transaction.public_facts.is_coinbase),
        transaction_predicate_unavailable_count: u64::from(predicates_are_unavailable),
    }
}

fn min_optional(left: Option<i64>, right: Option<i64>) -> Option<i64> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left.min(right)),
        (Some(timestamp), None) | (None, Some(timestamp)) => Some(timestamp),
        (None, None) => None,
    }
}

fn max_optional(left: Option<i64>, right: Option<i64>) -> Option<i64> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left.max(right)),
        (Some(timestamp), None) | (None, Some(timestamp)) => Some(timestamp),
        (None, None) => None,
    }
}

fn encode_summary_value(summary: TransactionComponentDay) -> [u8; SUMMARY_VALUE_LEN] {
    let mut payload = [0_u8; SUMMARY_VALUE_LEN];
    payload[..TIME_KEY_LEN].copy_from_slice(&summary.day_start_unix_seconds.to_be_bytes());
    for (index, field) in summary.totals.fields().into_iter().enumerate() {
        let offset = TIME_KEY_LEN + index * size_of::<u64>();
        payload[offset..offset + size_of::<u64>()].copy_from_slice(&field.to_be_bytes());
    }
    let extrema_offset = TIME_KEY_LEN + TOTALS_LEN;
    if let (Some(first), Some(last)) = (
        summary.first_sapling_or_orchard_transaction_time_unix_seconds,
        summary.last_sapling_or_orchard_transaction_time_unix_seconds,
    ) {
        payload[extrema_offset] = 1;
        payload[extrema_offset + 1..extrema_offset + 1 + TIME_KEY_LEN]
            .copy_from_slice(&first.to_be_bytes());
        payload[extrema_offset + 1 + TIME_KEY_LEN..].copy_from_slice(&last.to_be_bytes());
    }
    payload
}

fn decode_summary_value(
    payload: &[u8],
) -> Result<TransactionComponentDay, TransactionComponentSummaryConsumerError> {
    if payload.len() != SUMMARY_VALUE_LEN {
        return Err(
            TransactionComponentSummaryConsumerError::MalformedSummaryValue {
                bytes: payload.len(),
            },
        );
    }
    let day_start_unix_seconds =
        i64::from_be_bytes(payload[..TIME_KEY_LEN].try_into().map_err(|_| {
            TransactionComponentSummaryConsumerError::MalformedSummaryValue {
                bytes: payload.len(),
            }
        })?);
    let mut fields = [0_u64; TOTAL_FIELD_COUNT];
    for (index, field) in fields.iter_mut().enumerate() {
        let offset = TIME_KEY_LEN + index * size_of::<u64>();
        let bytes: [u8; size_of::<u64>()] = payload[offset..offset + size_of::<u64>()]
            .try_into()
            .map_err(|_| {
            TransactionComponentSummaryConsumerError::MalformedSummaryValue {
                bytes: payload.len(),
            }
        })?;
        *field = u64::from_be_bytes(bytes);
    }
    let totals = TransactionComponentTotals::from_fields(fields);
    let (first, last) = decode_summary_extrema(payload)?;
    if (totals.sapling_or_orchard_transaction_count == 0) != first.is_none()
        || first.zip(last).is_some_and(|(first, last)| first > last)
    {
        return Err(
            TransactionComponentSummaryConsumerError::MalformedSummaryValue {
                bytes: payload.len(),
            },
        );
    }
    if first.is_some_and(|first| utc_day_start(first) != day_start_unix_seconds)
        || last.is_some_and(|last| utc_day_start(last) != day_start_unix_seconds)
    {
        return Err(
            TransactionComponentSummaryConsumerError::MalformedSummaryValue {
                bytes: payload.len(),
            },
        );
    }
    Ok(TransactionComponentDay {
        day_start_unix_seconds,
        totals,
        first_sapling_or_orchard_transaction_time_unix_seconds: first,
        last_sapling_or_orchard_transaction_time_unix_seconds: last,
    })
}

fn decode_summary_extrema(
    payload: &[u8],
) -> Result<(Option<i64>, Option<i64>), TransactionComponentSummaryConsumerError> {
    let extrema_offset = TIME_KEY_LEN + TOTALS_LEN;
    match payload[extrema_offset] {
        0 => Ok((None, None)),
        1 => {
            let first = i64::from_be_bytes(
                payload[extrema_offset + 1..extrema_offset + 1 + TIME_KEY_LEN]
                    .try_into()
                    .map_err(|_| malformed_summary_value(payload))?,
            );
            let last = i64::from_be_bytes(
                payload[extrema_offset + 1 + TIME_KEY_LEN..]
                    .try_into()
                    .map_err(|_| malformed_summary_value(payload))?,
            );
            Ok((Some(first), Some(last)))
        }
        _ => Err(malformed_summary_value(payload)),
    }
}

fn malformed_summary_value(payload: &[u8]) -> TransactionComponentSummaryConsumerError {
    TransactionComponentSummaryConsumerError::MalformedSummaryValue {
        bytes: payload.len(),
    }
}

fn coverage_store_error(fault: CoverageFault) -> MaterializedViewStoreError {
    MaterializedViewStoreError::ConsumerPayloadDecode {
        name: TRANSACTION_COMPONENT_SUMMARY_COVERAGE_COLUMN_FAMILY,
        reason: TransactionComponentSummaryConsumerError::from(fault).to_string(),
    }
}

impl From<CoverageFault> for TransactionComponentSummaryConsumerError {
    fn from(fault: CoverageFault) -> Self {
        match fault {
            CoverageFault::MalformedBackfill { bytes }
            | CoverageFault::InvertedBackfill { bytes } => Self::MalformedCoverage { bytes },
            CoverageFault::MalformedTail { bytes } | CoverageFault::InvertedTail { bytes } => {
                Self::MalformedTailCoverage { bytes }
            }
            CoverageFault::TailBoundaryConflict { boundary_height } => {
                Self::TailBoundaryConflict { boundary_height }
            }
            CoverageFault::EmptyBatch => Self::EmptyBackfill,
            CoverageFault::Discontinuous => Self::CoverageDiscontinuous,
        }
    }
}

impl From<RollupFault> for TransactionComponentSummaryConsumerError {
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
            RollupFault::StoredDayMismatch {
                expected: day_start,
                ..
            }
            | RollupFault::ConflictingDay { day_start } => Self::ConflictingDay { day_start },
        }
    }
}

/// Failures surfaced by transaction-component materialization and reads.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum TransactionComponentSummaryConsumerError {
    /// A query did not specify a non-empty half-open range.
    #[error("transaction-component time range must be non-empty: [{start}, {end})")]
    InvalidTimeRange {
        /// Inclusive range start.
        start: i64,
        /// Exclusive range end.
        end: i64,
    },
    /// UTC-day or half-open endpoint arithmetic overflowed.
    #[error("transaction-component time arithmetic overflowed")]
    TimeOverflow,
    /// Adding stored counters would exceed `u64`.
    #[error("transaction-component counter overflowed u64")]
    CounterOverflow,
    /// A per-block contribution key had the wrong shape.
    #[error("transaction-component contribution key is malformed")]
    MalformedContributionKey,
    /// A signed-time key had the wrong shape.
    #[error("transaction-component time key is malformed")]
    MalformedTimeKey,
    /// A contribution or day aggregate had an invalid encoding.
    #[error("transaction-component summary value has invalid length or extrema ({bytes} bytes)")]
    MalformedSummaryValue {
        /// Stored payload length.
        bytes: usize,
    },
    /// The historical coverage row had an invalid encoding.
    #[error("transaction-component coverage value is malformed ({bytes} bytes)")]
    MalformedCoverage {
        /// Stored payload length.
        bytes: usize,
    },
    /// The seeded live-tail row had an invalid encoding.
    #[error("transaction-component tail coverage value is malformed ({bytes} bytes)")]
    MalformedTailCoverage {
        /// Stored payload length.
        bytes: usize,
    },
    /// A per-height index did not encode exactly one contribution key.
    #[error("transaction-component height index for {height} has invalid length {bytes}")]
    MalformedHeightIndex {
        /// Indexed height.
        height: u32,
        /// Stored payload length.
        bytes: usize,
    },
    /// A contribution's persisted UTC day disagreed with its key time.
    #[error("transaction-component contribution at time {block_time} claims UTC day {day_start}")]
    ContributionDayMismatch {
        /// Block time encoded in the key.
        block_time: i64,
        /// UTC day encoded in the payload.
        day_start: i64,
    },
    /// A height index pointed to a contribution for another height.
    #[error(
        "transaction-component height index requested {requested_height} but stores {indexed_height}"
    )]
    IndexHeightMismatch {
        /// Height being reverted.
        requested_height: u32,
        /// Height encoded in the contribution key.
        indexed_height: u32,
    },
    /// A height index pointed to an absent contribution.
    #[error("transaction-component index at height {height} has no contribution")]
    MissingIndexedContribution {
        /// Indexed height.
        height: u32,
    },
    /// Only one of a height index and its expected contribution existed.
    #[error("transaction-component state at height {height} is incomplete")]
    IncompleteHeightState {
        /// Conflicting height.
        height: u32,
    },
    /// Existing rows disagree with the canonical block being applied.
    #[error("transaction-component state at height {height} conflicts with the canonical block")]
    ConflictingHeight {
        /// Conflicting height.
        height: u32,
    },
    /// A UTC-day aggregate disagreed with its persisted contributions.
    #[error("transaction-component UTC-day aggregate at {day_start} conflicts with contributions")]
    ConflictingDay {
        /// UTC midnight identifying the aggregate.
        day_start: i64,
    },
    /// One atomic batch attempted to mutate a height more than once.
    #[error("transaction-component batch repeats height {height}")]
    DuplicateBatchHeight {
        /// Repeated height.
        height: u32,
    },
    /// Historical writes require at least one block.
    #[error("transaction-component backfill batch cannot be empty")]
    EmptyBackfill,
    /// Historical blocks or requested coverage did not extend contiguously.
    #[error("transaction-component backfill coverage must advance contiguously")]
    CoverageDiscontinuous,
    /// Tail seeding attempted to replace an existing boundary.
    #[error("transaction-component tail boundary conflicts at height {boundary_height}")]
    TailBoundaryConflict {
        /// Requested replacement boundary.
        boundary_height: u32,
    },
    /// Contribution hash and key hash disagree.
    #[error("transaction-component contribution block hash disagrees with its key")]
    ContributionHashMismatch,
    /// Materialized-view store read or write failure.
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
        BlockHash, BlockHeight, LockTime, TransactionComponentCounts, TransactionFactsArtifact,
        TransactionId, TransactionLocation, TransactionPublicFacts, TransactionVersion,
        UnsupportedSection, classify_privacy_shape,
    };
    use zinder_store::RocksDbResourceBudget;

    use super::{
        TRANSACTION_COMPONENT_SUMMARY_CONSUMER_NAME,
        TRANSACTION_COMPONENT_SUMMARY_DAY_COLUMN_FAMILY, TRANSACTION_COMPONENT_SUMMARY_SCHEMA,
        TransactionComponentBackfillCoverage, TransactionComponentSummaryConsumer,
        TransactionComponentSummaryConsumerError, TransactionComponentTailCoverage,
        totals_for_transaction,
    };
    use crate::consumer::rollup_kit::{SECONDS_PER_DAY, encode_time_key};
    use crate::consumer::{
        BlockCommitContext, BlockCommitInput, BlockKeyedConsumer, MaterializedViewConsumerCtx,
        TransparentSpendFacts,
    };
    use crate::{MaterializedViewRead, MaterializedViewStore, MaterializedViewStoreOptions};

    type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

    fn block_hash(seed: u8) -> BlockHash {
        BlockHash::from_bytes([seed; 32])
    }

    fn transaction(
        height: BlockHeight,
        hash: BlockHash,
        index: u32,
        counts: TransactionComponentCounts,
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
        counts: &[TransactionComponentCounts],
    ) -> BlockCommitContext {
        let height = BlockHeight::new(height);
        let hash = block_hash(hash_seed);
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
                transactions: counts
                    .iter()
                    .copied()
                    .enumerate()
                    .map(|(index, counts)| {
                        transaction(
                            height,
                            hash,
                            u32::try_from(index).unwrap_or(u32::MAX),
                            counts,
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
                consumers: &[TRANSACTION_COMPONENT_SUMMARY_SCHEMA],
                rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
                sync_writes: false,
                reorg_policy: None,
            },
        )?;
        Ok((tempdir, store))
    }

    fn write_blocks(
        store: &MaterializedViewStore,
        consumer: &mut TransactionComponentSummaryConsumer,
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

    fn replace_blocks(
        store: &MaterializedViewStore,
        consumer: &mut TransactionComponentSummaryConsumer,
        reverted: &[BlockHeight],
        replacements: &[BlockCommitContext],
    ) -> TestResult {
        let mut batch = WriteBatch::default();
        let mut ctx = MaterializedViewConsumerCtx {
            store,
            batch: &mut batch,
        };
        consumer.begin_batch(&mut ctx)?;
        for height in reverted {
            consumer.revert_block(*height, &mut ctx)?;
        }
        for block in replacements {
            consumer.apply_block(block, &mut ctx)?;
        }
        consumer.finish_batch(&mut ctx)?;
        store.write_batch(&batch)?;
        Ok(())
    }

    #[test]
    fn sapling_or_orchard_predicates_exclude_ironwood_and_sprout() {
        let sapling = TransactionComponentCounts {
            sapling_spend_count: 1,
            sapling_output_count: 2,
            ..TransactionComponentCounts::EMPTY
        };
        let orchard_with_transparent = TransactionComponentCounts {
            transparent_output_count: 1,
            orchard_action_count: 3,
            ..TransactionComponentCounts::EMPTY
        };
        let both = TransactionComponentCounts {
            sapling_output_count: 1,
            orchard_action_count: 1,
            ..TransactionComponentCounts::EMPTY
        };
        let native_only = TransactionComponentCounts {
            ironwood_action_count: 4,
            sprout_joinsplit_count: 2,
            ..TransactionComponentCounts::EMPTY
        };
        let height = BlockHeight::new(1);
        let hash = block_hash(1);

        let sapling = totals_for_transaction(&transaction(height, hash, 0, sapling));
        assert_eq!(sapling.sapling_without_orchard_transaction_count, 1);
        assert_eq!(
            sapling.sapling_or_orchard_fully_shielded_transaction_count,
            1
        );

        let orchard =
            totals_for_transaction(&transaction(height, hash, 1, orchard_with_transparent));
        assert_eq!(orchard.orchard_without_sapling_transaction_count, 1);
        assert_eq!(
            orchard.sapling_or_orchard_fully_shielded_transaction_count,
            0
        );

        let both = totals_for_transaction(&transaction(height, hash, 2, both));
        assert_eq!(both.sapling_and_orchard_transaction_count, 1);
        assert_eq!(both.sapling_or_orchard_fully_shielded_transaction_count, 1);

        let native = totals_for_transaction(&transaction(height, hash, 3, native_only));
        assert_eq!(native.ironwood_action_count, 4);
        assert_eq!(native.sprout_joinsplit_count, 2);
        assert_eq!(native.ironwood_transaction_count, 1);
        assert_eq!(native.sprout_transaction_count, 1);
        assert_eq!(native.sapling_or_orchard_transaction_count, 0);
    }

    #[test]
    #[allow(
        clippy::too_many_lines,
        reason = "The predicate truth table keeps every protocol, coinbase, and unsupported case visible in one test."
    )]
    fn native_predicates_preserve_their_exact_protocol_and_coinbase_scope() {
        let height = BlockHeight::new(1);
        let hash = block_hash(1);
        let sprout_only = TransactionComponentCounts {
            sprout_joinsplit_count: 1,
            ..TransactionComponentCounts::EMPTY
        };
        let mixed = TransactionComponentCounts {
            transparent_input_count: 1,
            transparent_output_count: 1,
            sapling_spend_count: 1,
            ..TransactionComponentCounts::EMPTY
        };
        let fully_shielded = TransactionComponentCounts {
            ironwood_action_count: 1,
            ..TransactionComponentCounts::EMPTY
        };
        let transparent = TransactionComponentCounts::EMPTY;
        let overlapping_protocols = TransactionComponentCounts {
            transparent_input_count: 1,
            sapling_output_count: 1,
            orchard_action_count: 1,
            ironwood_action_count: 1,
            ..TransactionComponentCounts::EMPTY
        };
        let mut shielded_coinbase = transaction(
            height,
            hash,
            3,
            TransactionComponentCounts {
                orchard_action_count: 1,
                ..TransactionComponentCounts::EMPTY
            },
        );
        shielded_coinbase.public_facts.is_coinbase = true;
        let mut transparent_coinbase =
            transaction(height, hash, 4, TransactionComponentCounts::EMPTY);
        transparent_coinbase.public_facts.is_coinbase = true;
        let mut unsupported = transaction(
            height,
            hash,
            5,
            TransactionComponentCounts {
                orchard_action_count: 1,
                ..TransactionComponentCounts::EMPTY
            },
        );
        unsupported.public_facts.is_coinbase = true;
        unsupported
            .public_facts
            .unsupported_sections
            .push(UnsupportedSection::FutureShieldedProtocol);

        let sprout_only = totals_for_transaction(&transaction(height, hash, 0, sprout_only));
        assert_eq!(
            sprout_only.non_coinbase_without_sapling_orchard_or_ironwood_transaction_count,
            1
        );
        assert_eq!(sprout_only.sapling_orchard_or_ironwood_transaction_count, 0);

        let mixed = totals_for_transaction(&transaction(height, hash, 1, mixed));
        assert_eq!(mixed.sapling_orchard_or_ironwood_transaction_count, 1);
        assert_eq!(
            mixed
                .non_coinbase_sapling_orchard_or_ironwood_with_transparent_inputs_and_outputs_transaction_count,
            1
        );
        assert_eq!(
            mixed
                .non_coinbase_sapling_orchard_or_ironwood_without_transparent_inputs_or_outputs_transaction_count,
            0
        );

        let fully_shielded = totals_for_transaction(&transaction(height, hash, 2, fully_shielded));
        assert_eq!(
            fully_shielded.sapling_orchard_or_ironwood_transaction_count,
            1
        );
        assert_eq!(
            fully_shielded
                .non_coinbase_sapling_orchard_or_ironwood_without_transparent_inputs_or_outputs_transaction_count,
            1
        );
        assert_eq!(
            fully_shielded.non_coinbase_without_sapling_orchard_or_ironwood_transaction_count,
            0
        );

        let shielded_coinbase = totals_for_transaction(&shielded_coinbase);
        assert_eq!(
            shielded_coinbase.sapling_orchard_or_ironwood_transaction_count,
            1
        );
        assert_eq!(shielded_coinbase.coinbase_transaction_count, 1);
        assert_eq!(
            shielded_coinbase
                .non_coinbase_sapling_orchard_or_ironwood_with_transparent_inputs_and_outputs_transaction_count,
            0
        );
        assert_eq!(
            shielded_coinbase
                .non_coinbase_sapling_orchard_or_ironwood_without_transparent_inputs_or_outputs_transaction_count,
            0
        );

        let transparent = totals_for_transaction(&transaction(height, hash, 6, transparent));
        assert_eq!(transparent.sapling_orchard_or_ironwood_transaction_count, 0);
        assert_eq!(
            transparent.non_coinbase_without_sapling_orchard_or_ironwood_transaction_count,
            1
        );
        assert_eq!(transparent.coinbase_transaction_count, 0);

        let transparent_coinbase = totals_for_transaction(&transparent_coinbase);
        assert_eq!(
            transparent_coinbase.non_coinbase_without_sapling_orchard_or_ironwood_transaction_count,
            0
        );
        assert_eq!(transparent_coinbase.coinbase_transaction_count, 1);

        let overlapping_protocols =
            totals_for_transaction(&transaction(height, hash, 7, overlapping_protocols));
        assert_eq!(overlapping_protocols.sapling_transaction_count, 1);
        assert_eq!(overlapping_protocols.orchard_transaction_count, 1);
        assert_eq!(overlapping_protocols.ironwood_transaction_count, 1);
        assert_eq!(
            overlapping_protocols.sapling_orchard_or_ironwood_transaction_count,
            1
        );
        assert_eq!(
            overlapping_protocols
                .non_coinbase_sapling_orchard_or_ironwood_with_transparent_inputs_and_outputs_transaction_count,
            0
        );
        assert_eq!(
            overlapping_protocols
                .non_coinbase_sapling_orchard_or_ironwood_without_transparent_inputs_or_outputs_transaction_count,
            0
        );

        let unsupported = totals_for_transaction(&unsupported);
        assert_eq!(unsupported.sapling_orchard_or_ironwood_transaction_count, 0);
        assert_eq!(
            unsupported.non_coinbase_without_sapling_orchard_or_ironwood_transaction_count,
            0
        );
        assert_eq!(
            unsupported
                .non_coinbase_sapling_orchard_or_ironwood_with_transparent_inputs_and_outputs_transaction_count,
            0
        );
        assert_eq!(
            unsupported
                .non_coinbase_sapling_orchard_or_ironwood_without_transparent_inputs_or_outputs_transaction_count,
            0
        );
        assert_eq!(unsupported.coinbase_transaction_count, 0);
        assert_eq!(unsupported.transaction_predicate_unavailable_count, 1);
    }

    #[test]
    fn exact_half_open_query_uses_same_day_batch_and_clipped_boundaries() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let mut consumer = TransactionComponentSummaryConsumer::new();
        let sapling = TransactionComponentCounts {
            sapling_spend_count: 1,
            sapling_output_count: 1,
            ..TransactionComponentCounts::EMPTY
        };
        let orchard = TransactionComponentCounts {
            orchard_action_count: 1,
            ..TransactionComponentCounts::EMPTY
        };
        let ironwood = TransactionComponentCounts {
            ironwood_action_count: 1,
            ..TransactionComponentCounts::EMPTY
        };
        let blocks = [
            block(100, 1, 10, &[sapling]),
            block(101, 2, 20, &[orchard]),
            block(102, 3, SECONDS_PER_DAY + 10, &[ironwood]),
        ];
        write_blocks(&store, &mut consumer, &blocks)?;

        let clipped = TransactionComponentSummaryConsumer::summary_in_time_range(
            &store,
            15,
            SECONDS_PER_DAY + 10,
        )?;
        assert_eq!(clipped.totals.transaction_count, 1);
        assert_eq!(clipped.totals.orchard_action_count, 1);
        assert_eq!(clipped.totals.ironwood_action_count, 0);
        assert_eq!(clipped.days.len(), 1);
        assert_eq!(
            clipped.days[0].first_sapling_or_orchard_transaction_time_unix_seconds,
            Some(20)
        );

        let whole_days = TransactionComponentSummaryConsumer::summary_in_time_range(
            &store,
            0,
            2 * SECONDS_PER_DAY,
        )?;
        assert_eq!(whole_days.totals.transaction_count, 3);
        assert_eq!(whole_days.days.len(), 2);
        Ok(())
    }

    #[test]
    fn revert_recomputes_first_and_last_sapling_or_orchard_times() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let mut consumer = TransactionComponentSummaryConsumer::new();
        let sapling = TransactionComponentCounts {
            sapling_spend_count: 1,
            sapling_output_count: 1,
            ..TransactionComponentCounts::EMPTY
        };
        write_blocks(
            &store,
            &mut consumer,
            &[
                block(100, 1, 10, &[sapling]),
                block(101, 2, 20, &[sapling]),
                block(102, 3, 30, &[sapling]),
            ],
        )?;

        replace_blocks(&store, &mut consumer, &[BlockHeight::new(100)], &[])?;
        let summary =
            TransactionComponentSummaryConsumer::summary_in_time_range(&store, 0, SECONDS_PER_DAY)?;
        assert_eq!(
            summary.days[0].first_sapling_or_orchard_transaction_time_unix_seconds,
            Some(20)
        );
        assert_eq!(
            summary.days[0].last_sapling_or_orchard_transaction_time_unix_seconds,
            Some(30)
        );
        assert_eq!(
            summary.totals.sapling_orchard_or_ironwood_transaction_count,
            2
        );
        assert_eq!(
            summary
                .totals
                .non_coinbase_sapling_orchard_or_ironwood_without_transparent_inputs_or_outputs_transaction_count,
            2
        );

        replace_blocks(&store, &mut consumer, &[BlockHeight::new(102)], &[])?;
        let summary =
            TransactionComponentSummaryConsumer::summary_in_time_range(&store, 0, SECONDS_PER_DAY)?;
        assert_eq!(
            summary.days[0].last_sapling_or_orchard_transaction_time_unix_seconds,
            Some(20)
        );
        assert_eq!(
            summary.totals.sapling_orchard_or_ironwood_transaction_count,
            1
        );
        assert_eq!(
            summary
                .totals
                .non_coinbase_sapling_orchard_or_ironwood_without_transparent_inputs_or_outputs_transaction_count,
            1
        );
        Ok(())
    }

    #[test]
    fn block_hash_conflict_requires_revert_before_replacement() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let mut consumer = TransactionComponentSummaryConsumer::new();
        let counts = TransactionComponentCounts {
            orchard_action_count: 1,
            ..TransactionComponentCounts::EMPTY
        };
        write_blocks(&store, &mut consumer, &[block(100, 1, 10, &[counts])])?;

        let conflict = write_blocks(&store, &mut consumer, &[block(100, 2, 10, &[counts])]);
        assert!(matches!(
            conflict,
            Err(error) if error.downcast_ref::<TransactionComponentSummaryConsumerError>()
                .is_some_and(|error| matches!(error,
                    TransactionComponentSummaryConsumerError::IncompleteHeightState { .. }
                    | TransactionComponentSummaryConsumerError::ConflictingHeight { .. }))
        ));

        replace_blocks(
            &store,
            &mut consumer,
            &[BlockHeight::new(100)],
            &[block(100, 2, 10, &[counts])],
        )?;
        let summary = TransactionComponentSummaryConsumer::summary_in_time_range(&store, 0, 11)?;
        assert_eq!(summary.totals.transaction_count, 1);
        Ok(())
    }

    #[test]
    fn backfill_joins_seeded_tail_without_advancing_cursor() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let mut consumer = TransactionComponentSummaryConsumer::new();
        let counts = TransactionComponentCounts {
            ironwood_action_count: 1,
            ..TransactionComponentCounts::EMPTY
        };
        TransactionComponentSummaryConsumer::initialize_tail_boundary(
            &store,
            BlockHeight::new(102),
        )?;
        store.put_chain_event_cursor(TRANSACTION_COMPONENT_SUMMARY_CONSUMER_NAME, b"seeded")?;
        write_blocks(
            &store,
            &mut consumer,
            &[block(102, 3, 30, &[counts]), block(103, 4, 40, &[counts])],
        )?;
        assert_eq!(
            TransactionComponentSummaryConsumer::tail_coverage(&store)?,
            Some(TransactionComponentTailCoverage {
                boundary_height: BlockHeight::new(102),
                complete_through_height: Some(BlockHeight::new(103)),
                complete_through_time_unix_seconds: Some(40),
            })
        );

        consumer.write_backfill_batch(
            &store,
            &[block(100, 1, 10, &[counts]), block(101, 2, 20, &[counts])],
            TransactionComponentBackfillCoverage::new(
                BlockHeight::new(100),
                BlockHeight::new(101),
                10,
                20,
            ),
        )?;

        assert_eq!(
            TransactionComponentSummaryConsumer::coverage(&store)?,
            Some(TransactionComponentBackfillCoverage::new(
                BlockHeight::new(100),
                BlockHeight::new(103),
                10,
                40,
            ))
        );
        assert_eq!(
            store.get_chain_event_cursor(TRANSACTION_COMPONENT_SUMMARY_CONSUMER_NAME)?,
            Some(b"seeded".to_vec())
        );
        let summary =
            TransactionComponentSummaryConsumer::summary_in_time_range(&store, 0, SECONDS_PER_DAY)?;
        assert_eq!(
            summary.totals.sapling_orchard_or_ironwood_transaction_count,
            4
        );
        assert_eq!(
            summary
                .totals
                .non_coinbase_sapling_orchard_or_ironwood_without_transparent_inputs_or_outputs_transaction_count,
            4
        );
        Ok(())
    }

    #[test]
    fn startup_tail_seed_is_contiguous_reorg_aware_and_cursor_neutral() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let mut consumer = TransactionComponentSummaryConsumer::new();
        let counts = TransactionComponentCounts {
            sapling_output_count: 1,
            ..TransactionComponentCounts::EMPTY
        };
        TransactionComponentSummaryConsumer::initialize_tail_boundary(
            &store,
            BlockHeight::new(101),
        )?;
        store.put_chain_event_cursor(TRANSACTION_COMPONENT_SUMMARY_CONSUMER_NAME, b"existing")?;

        consumer.write_tail_seed_batch(
            &store,
            &[block(101, 2, 20, &[counts]), block(102, 3, 30, &[counts])],
        )?;
        assert_eq!(
            TransactionComponentSummaryConsumer::tail_coverage(&store)?,
            Some(TransactionComponentTailCoverage {
                boundary_height: BlockHeight::new(101),
                complete_through_height: Some(BlockHeight::new(102)),
                complete_through_time_unix_seconds: Some(30),
            })
        );
        assert_eq!(
            store.get_chain_event_cursor(TRANSACTION_COMPONENT_SUMMARY_CONSUMER_NAME)?,
            Some(b"existing".to_vec())
        );

        replace_blocks(
            &store,
            &mut consumer,
            &[BlockHeight::new(102)],
            &[block(102, 4, 31, &[counts])],
        )?;
        let summary = TransactionComponentSummaryConsumer::summary_in_time_range(&store, 0, 40)?;
        assert_eq!(summary.totals.transaction_count, 2);
        assert_eq!(
            TransactionComponentSummaryConsumer::tail_coverage(&store)?
                .and_then(|coverage| coverage.complete_through_height),
            Some(BlockHeight::new(102))
        );
        Ok(())
    }

    #[test]
    fn startup_tail_seed_rejects_a_gap() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let mut consumer = TransactionComponentSummaryConsumer::new();
        TransactionComponentSummaryConsumer::initialize_tail_boundary(
            &store,
            BlockHeight::new(101),
        )?;

        let result = consumer.write_tail_seed_batch(&store, &[block(102, 3, 30, &[])]);
        assert!(matches!(
            result,
            Err(error) if error.downcast_ref::<TransactionComponentSummaryConsumerError>()
                .is_some_and(|error| matches!(
                    error,
                    TransactionComponentSummaryConsumerError::CoverageDiscontinuous
                ))
        ));
        Ok(())
    }

    #[test]
    fn startup_can_widen_and_revalidate_an_existing_tail() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let mut consumer = TransactionComponentSummaryConsumer::new();
        let counts = TransactionComponentCounts {
            orchard_action_count: 1,
            ..TransactionComponentCounts::EMPTY
        };
        TransactionComponentSummaryConsumer::initialize_tail_boundary(
            &store,
            BlockHeight::new(102),
        )?;
        consumer.write_tail_seed_batch(
            &store,
            &[block(102, 3, 30, &[counts]), block(103, 4, 40, &[counts])],
        )?;

        assert!(
            TransactionComponentSummaryConsumer::widen_tail_boundary_for_startup(
                &store,
                BlockHeight::new(101),
            )?
        );
        assert_eq!(
            TransactionComponentSummaryConsumer::tail_coverage(&store)?,
            Some(TransactionComponentTailCoverage::from_boundary(
                BlockHeight::new(101)
            ))
        );

        consumer.write_tail_seed_batch(
            &store,
            &[
                block(101, 2, 20, &[counts]),
                block(102, 3, 30, &[counts]),
                block(103, 4, 40, &[counts]),
            ],
        )?;
        assert_eq!(
            TransactionComponentSummaryConsumer::tail_coverage(&store)?
                .and_then(|coverage| coverage.complete_through_height),
            Some(BlockHeight::new(103))
        );
        let summary = TransactionComponentSummaryConsumer::summary_in_time_range(&store, 0, 50)?;
        assert_eq!(summary.totals.transaction_count, 3);
        Ok(())
    }

    #[test]
    fn malformed_day_aggregate_is_rejected_before_update() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let mut consumer = TransactionComponentSummaryConsumer::new();
        let counts = TransactionComponentCounts {
            sapling_output_count: 1,
            ..TransactionComponentCounts::EMPTY
        };
        write_blocks(&store, &mut consumer, &[block(100, 1, 10, &[counts])])?;
        store.put_consumer(
            TRANSACTION_COMPONENT_SUMMARY_DAY_COLUMN_FAMILY,
            &encode_time_key(0),
            b"malformed",
        )?;

        let outcome = write_blocks(&store, &mut consumer, &[block(101, 2, 20, &[counts])]);
        assert!(outcome.is_err());
        Ok(())
    }

    #[test]
    fn fresh_replay_self_initializes_the_tail_and_backs_coverage() -> TestResult {
        let (_tempdir, store) = open_store()?;
        let mut consumer = TransactionComponentSummaryConsumer::new();
        assert!(TransactionComponentSummaryConsumer::tail_coverage(&store)?.is_none());
        assert!(TransactionComponentSummaryConsumer::coverage(&store)?.is_none());

        let counts = TransactionComponentCounts {
            sapling_output_count: 1,
            ..TransactionComponentCounts::EMPTY
        };
        write_blocks(
            &store,
            &mut consumer,
            &[
                block(1, 1, 1_700_000_000, &[counts]),
                block(2, 2, 1_700_000_600, &[counts]),
            ],
        )?;
        let tail = TransactionComponentSummaryConsumer::tail_coverage(&store)?
            .ok_or("replay must self-initialize the live tail")?;
        assert_eq!(tail.boundary_height, BlockHeight::new(1));
        assert_eq!(tail.complete_through_height, Some(BlockHeight::new(2)));
        assert!(TransactionComponentSummaryConsumer::backfill_coverage(&store)?.is_none());

        let coverage = TransactionComponentSummaryConsumer::coverage(&store)?
            .ok_or("coverage must fall back to the live tail")?;
        assert_eq!(coverage.complete_from_height, BlockHeight::new(1));
        assert_eq!(coverage.complete_through_height, BlockHeight::new(2));
        assert_eq!(coverage.complete_from_time_unix_seconds, 1_700_000_000);
        assert_eq!(coverage.complete_through_time_unix_seconds, 1_700_000_600);
        Ok(())
    }
}
