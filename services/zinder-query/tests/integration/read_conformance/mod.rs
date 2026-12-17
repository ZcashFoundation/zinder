//! Conformance suite for the engine-neutral serving readers.
//!
//! The cases fix how every [`CanonicalReader`] and [`WalletProjectionReader`]
//! answers, so each storage engine behind them serves the same wallet
//! responses. They are written only against those interfaces and against a
//! [`ReaderHarness`], which builds the stored chain a case describes and
//! opens readers at its current fence. A storage engine runs the suite by
//! implementing the harness and registering the shared canonical, chain
//! event, coverage, and `ChainIndex` cases at once with
//! [`shared_reader_conformance`]. Only the wallet cases, registered with
//! [`wallet_reader_conformance`], need a wallet reader. An engine that
//! implements the follow and spent-output harnesses also registers
//! [`follow_blocks_conformance`] and [`spent_output_conformance`], and one
//! whose cursors carry a store lineage registers
//! [`store_lineage_conformance`]. The `ChainIndex` cases serve the engine's
//! canonical reader over gRPC, as a deployment without a wallet projection
//! does, and the `FollowBlocks` cases also need the engine's path to the
//! writer's freshness attestation.
//!
//! `scripts/check-read-conformance-selection.py` requires every engine to
//! register the same shared cases and each CI job to select its engine's
//! cases.
//!
//! Chains come from the testkit's [`ChainFixture`] and [`CanonicalBaseline`],
//! which describe blocks, transactions, and transparent outputs without
//! naming an engine.
//!
//! The suite runs against the `RocksDB` readers and, for the canonical, chain
//! event, and `ChainIndex` cases, against a reader that keeps its chain in
//! memory and builds every value from that description, which shows a second
//! engine can implement the canonical interface. Those cases and the
//! spent-output cases also run against the `PostgreSQL` reader when a test
//! database is configured.

use zinder_core::{BlockHeight, BlockId, NetworkUpgradeActivations};
use zinder_query::{CanonicalReader, WalletProjectionReader};
use zinder_testkit::{CanonicalBaseline, ChainFixture};

pub(crate) mod canonical;
pub(crate) mod chain_events;
pub(crate) mod chain_index;
pub(crate) mod coverage;
pub(crate) mod follow_blocks;
mod in_memory;
mod postgres;
mod rocksdb;
pub(crate) mod spent_outputs;
pub(crate) mod stateless_serving;
pub(crate) mod wallet;

/// Stores chains for one storage engine and opens canonical readers over
/// them.
///
/// The harness plays the canonical writer: it publishes a baseline, then
/// appends and replaces blocks. Each reader it opens holds the fence that was
/// current when it opened while the harness appends. Once a reorg replaces
/// blocks of that fence, the reader answers as [`Self::REPLACED_FENCE`]
/// declares.
pub(crate) trait ReaderHarness: Sized {
    /// Canonical reader of this engine.
    type Canonical: CanonicalReader;

    /// How a reader this harness opened answers after a reorg replaces blocks
    /// of its fence.
    const REPLACED_FENCE: ReplacedFence;

    /// Publishes `baseline` as the first canonical fence, with
    /// `activations` as the writer-admitted network-upgrade schedule.
    fn publish(
        baseline: &CanonicalBaseline<'_>,
        activations: &NetworkUpgradeActivations,
    ) -> eyre::Result<Self>;

    /// Appends the block of `chain` above the visible tip and publishes `settled_tip`.
    fn append_live_block(&mut self, chain: &ChainFixture, settled_tip: BlockId)
    -> eyre::Result<()>;

    /// Replaces the canonical blocks from `first_replaced_height` with the
    /// blocks of `replacement_chain` from that height through its tip.
    fn replace_live_blocks(
        &mut self,
        replacement_chain: &ChainFixture,
        first_replaced_height: BlockHeight,
    ) -> eyre::Result<()>;

    /// Drops retained chain events below `oldest_retained_sequence`.
    fn prune_chain_events_before(&mut self, oldest_retained_sequence: u64) -> eyre::Result<()>;

    /// Opens a canonical reader at the current fence.
    fn canonical_reader(&mut self) -> eyre::Result<Self::Canonical>;
}

/// A [`ReaderHarness`] whose writer admits a revised network-upgrade
/// schedule, as a writer restart against an upgraded node does.
pub(crate) trait ScheduleRevisionHarness: ReaderHarness {
    /// Admits `activations` as the store's network-upgrade schedule. Readers
    /// opened afterwards serve it, and later commits carry it.
    fn admit_upgrade_schedule(
        &mut self,
        activations: &NetworkUpgradeActivations,
    ) -> eyre::Result<()>;
}

/// Instantiates the cases that need a schedule revision as tests against
/// `$harness`, each ignored with `$reason` when given.
macro_rules! schedule_revision_conformance {
    ($(#[ignore = $reason:literal])? $harness:ty) => {
        $crate::integration::read_conformance::conformance_cases!(
            $(#[ignore = $reason])?
            $harness,
            chain_index,
            the_upgrade_schedule_is_served_with_the_epoch_that_admitted_it,
        );
        $crate::integration::read_conformance::conformance_cases!(
            $(#[ignore = $reason])?
            $harness,
            follow_blocks,
            a_same_tip_schedule_revision_is_attested_only_with_its_table,
        );
    };
}

/// How a canonical reader answers after a reorg replaces blocks of the fence
/// it opened at.
///
/// Each engine keeps one of these outcomes for every read, so a case can
/// require it exactly rather than accept either.
pub(crate) enum ReplacedFence {
    /// The reader keeps answering from the chain it opened on, so a request
    /// pinned to its epoch is answered from the displaced chain.
    Kept,
    /// The reader keeps only the best chain, so every read fails with
    /// [`StorageReadError::ReaderInvalidated`] and a request pinned to its
    /// epoch fails with `CHAIN_EPOCH_PIN_UNAVAILABLE`.
    ///
    /// On PostgreSQL, settlement advancing past the pinned tip ends the
    /// reader the same way even when no reorg replaced it.
    ///
    /// [`StorageReadError::ReaderInvalidated`]: zinder_query::StorageReadError::ReaderInvalidated
    Invalidated,
}

/// A [`ReaderHarness`] that also projects the wallet store.
pub(crate) trait WalletReaderHarness: ReaderHarness {
    /// Wallet projection reader of this engine.
    type Wallet: WalletProjectionReader;

    /// How a wallet reader this harness opened answers after a reorg replaces
    /// blocks of its source fence.
    const WALLET_REPLACED_FENCE: ReplacedFence;

    /// Projects the wallet store at the current fence and opens a wallet
    /// reader over it.
    fn wallet_reader(&mut self) -> eyre::Result<Self::Wallet>;
}

/// Instantiates every canonical conformance case as a test against
/// `$harness`, each ignored with `$reason` when given.
macro_rules! canonical_reader_conformance {
    ($(#[ignore = $reason:literal])? $harness:ty) => {
        $crate::integration::read_conformance::conformance_cases!(
            $(#[ignore = $reason])?
            $harness,
            canonical,
            admitted_identity_matches_the_published_fence,
            single_block_reads_answer_retained_heights_and_absence,
            compact_block_ranges_answer_their_ends,
            byte_bounded_ranges_keep_whole_blocks_from_the_first_end,
            block_blob_reads_follow_raw_blob_retention,
            mined_transactions_are_found_or_proven_absent,
            a_checkpointed_store_cannot_prove_an_absence,
            tree_states_are_stored_or_replayed,
            a_replay_reads_its_own_seed_not_one_built_outside_it,
            subtree_roots_answer_the_completed_range,
            a_subtree_root_below_retained_history_is_unavailable,
            chain_epoch_lookups_stop_at_the_reader_fence,
            a_reorg_keeps_displaced_epochs_and_hides_later_ones,
            a_reader_keeps_its_fence_while_the_writer_appends,
            a_reorg_replaces_blocks_only_for_readers_opened_after_it,
        );
    };
}

/// Instantiates every visible and settled chain event case as a test against
/// `$harness`, each ignored with `$reason` when given.
macro_rules! chain_event_conformance {
    ($(#[ignore = $reason:literal])? $harness:ty) => {
        $crate::integration::read_conformance::conformance_cases!(
            $(#[ignore = $reason])?
            $harness,
            canonical,
            chain_event_pages_are_bounded_and_resume_after_their_cursor,
            chain_event_starts_resolve_to_a_resume_position,
            the_settled_stream_commits_each_newly_settled_range,
            a_settled_cursor_resumes_with_the_default_family,
            pruned_and_malformed_chain_event_cursors_are_refused,
            a_reorg_is_served_as_a_visible_chain_event,
        );
        $crate::integration::read_conformance::conformance_cases!(
            $(#[ignore = $reason])?
            $harness,
            chain_events,
            the_settled_stream_begins_with_the_settled_baseline_prefix,
            a_stationary_settled_tip_adds_no_settled_event,
            settlement_advancing_over_a_reorg_commits_the_replacement_blocks,
            pruning_keeps_settled_ranges_and_expires_older_cursors,
            chain_event_cursors_resume_on_a_second_reader,
            a_resume_across_a_prune_expires_or_delivers_contiguous_events,
            a_resume_point_delivers_each_later_change_exactly_once,
        );
    };
}

/// Instantiates the cases that need two stores of one engine, each with its
/// own lineage, as tests against `$harness`, each ignored with `$reason`
/// when given.
macro_rules! store_lineage_conformance {
    ($(#[ignore = $reason:literal])? $harness:ty) => {
        $crate::integration::read_conformance::conformance_cases!(
            $(#[ignore = $reason])?
            $harness,
            chain_events,
            a_cursor_from_a_replaced_store_is_refused,
        );
        $crate::integration::read_conformance::conformance_cases!(
            $(#[ignore = $reason])?
            $harness,
            chain_index,
            a_replaced_store_cursor_is_refused_as_store_replaced,
        );
    };
}

/// Instantiates the coverage cases every engine answers alike as tests
/// against `$harness`, each ignored with `$reason` when given.
macro_rules! coverage_conformance {
    ($(#[ignore = $reason:literal])? $harness:ty) => {
        $crate::integration::read_conformance::conformance_cases!(
            $(#[ignore = $reason])?
            $harness,
            coverage,
            the_sealed_tip_is_a_settled_block_at_or_below_the_height,
            the_event_floor_is_the_one_admitted_with_the_reader,
        );
    };
}

/// Instantiates the sealed-segment coverage case as a test against
/// `$harness`, an engine that seals settled segments, ignored with
/// `$reason` when given.
macro_rules! sealed_segment_conformance {
    ($(#[ignore = $reason:literal])? $harness:ty) => {
        $crate::integration::read_conformance::conformance_cases!(
            $(#[ignore = $reason])?
            $harness,
            coverage,
            a_full_settled_segment_seals_its_last_block,
        );
    };
}

/// Instantiates every spent-output case as a test against `$harness`, each
/// ignored with `$reason` when given.
macro_rules! spent_output_conformance {
    ($(#[ignore = $reason:literal])? $harness:ty) => {
        $crate::integration::read_conformance::conformance_cases!(
            $(#[ignore = $reason])?
            $harness,
            spent_outputs,
            recorded_spent_outputs_read_values_and_scripts_within_a_budget,
        );
    };
}

/// Instantiates every `ChainIndex` case as a test against `$harness`, each
/// ignored with `$reason` when given.
macro_rules! chain_index_conformance {
    ($(#[ignore = $reason:literal])? $harness:ty) => {
        $crate::integration::read_conformance::conformance_cases!(
            $(#[ignore = $reason])?
            $harness,
            chain_index,
            server_info_reports_the_served_reorg_window,
            a_canonical_only_listener_advertises_no_wallet_or_mempool_reads,
            chain_index_reads_answer_from_the_served_fence,
            chain_events_stream_the_reader_history,
            chain_events_resume_point_answers_from_the_served_fence,
            a_pin_on_a_replaced_epoch_answers_from_its_chain_or_is_refused,
            a_cached_tree_state_at_a_replaced_pin_answers_as_a_block_read,
            an_unpinned_cached_unsettled_tree_state_follows_a_reorg,
            an_empty_subtree_root_read_at_a_replaced_pin_answers_as_a_block_read,
            every_stored_chain_read_answers_from_the_served_chain,
            every_chain_index_answer_states_its_coverage,
            subtree_roots_answer_the_completed_range_over_grpc,
        );
    };
}

/// Instantiates every `FollowBlocks` case as a test against `$harness`,
/// each ignored with `$reason` when given.
macro_rules! follow_blocks_conformance {
    ($(#[ignore = $reason:literal])? $harness:ty) => {
        $crate::integration::read_conformance::conformance_cases!(
            $(#[ignore = $reason])?
            $harness,
            follow_blocks,
            a_one_block_reorg_rewinds_to_its_parent,
            a_two_block_reorg_rewinds_to_the_common_ancestor,
            a_fifty_block_reorg_rewinds_to_the_common_ancestor,
            an_equal_height_fork_rewinds_to_the_common_ancestor,
            a_shorter_winning_branch_rewinds_to_the_common_ancestor,
            a_restart_from_a_saved_checkpoint_rewinds_to_the_common_ancestor,
            a_reorg_below_the_first_height_resumes_the_winning_branch_there,
            the_settled_family_applies_only_settled_blocks,
            a_height_start_settles_only_blocks_it_applied,
            a_quiet_stream_reports_the_writer_attestation_until_it_expires,
            a_checkpoint_another_store_issued_is_refused,
        );
    };
}

/// Registers the cases every engine runs, each ignored with `$reason` when given.
macro_rules! shared_reader_conformance {
    ($(#[ignore = $reason:literal])? $harness:ident) => {
        mod canonical_cases {
            $crate::integration::read_conformance::canonical_reader_conformance!(
                $(#[ignore = $reason])?
                super::$harness
            );
        }

        mod chain_event_cases {
            $crate::integration::read_conformance::chain_event_conformance!(
                $(#[ignore = $reason])?
                super::$harness
            );
        }

        mod coverage_cases {
            $crate::integration::read_conformance::coverage_conformance!(
                $(#[ignore = $reason])?
                super::$harness
            );
        }

        mod chain_index_cases {
            $crate::integration::read_conformance::chain_index_conformance!(
                $(#[ignore = $reason])?
                super::$harness
            );
        }
    };
}

/// Instantiates every wallet conformance case as a test against
/// `$harness`, each ignored with `$reason` when given.
macro_rules! wallet_reader_conformance {
    ($(#[ignore = $reason:literal])? $harness:ty) => {
        $crate::integration::read_conformance::conformance_cases!(
            $(#[ignore = $reason])?
            $harness,
            wallet,
            wallet_source_matches_the_canonical_fence,
            unspent_output_pages_are_bounded_and_resume,
            unspent_output_pages_start_at_their_height,
            transaction_history_pages_stay_in_their_range,
            address_balances_sum_and_count_an_absent_address_as_zero,
            outpoint_spend_statuses_follow_the_request_order,
            a_wallet_reader_keeps_its_source_while_the_projection_advances,
            a_reorg_reverts_a_spend_only_for_readers_opened_after_it,
        );
    };
}

/// Declares one test per case of `$suite`, each calling the case with
/// `$harness` and ignored with `$reason` when given.
macro_rules! conformance_cases {
    (#[ignore = $reason:literal] $harness:ty, $suite:ident, $($case:ident),+ $(,)?) => {
        $(
            #[tokio::test(flavor = "multi_thread")]
            #[ignore = $reason]
            async fn $case() -> eyre::Result<()> {
                $crate::integration::read_conformance::$suite::$case::<$harness>().await
            }
        )+
    };
    ($harness:ty, $suite:ident, $($case:ident),+ $(,)?) => {
        $(
            #[tokio::test(flavor = "multi_thread")]
            async fn $case() -> eyre::Result<()> {
                $crate::integration::read_conformance::$suite::$case::<$harness>().await
            }
        )+
    };
}

/// Instantiates every stateless multi-instance reader conformance case as a test
/// against `$harness`.
macro_rules! stateless_serving_conformance {
    ($harness:ty) => {
        $crate::integration::read_conformance::conformance_cases!(
            $harness,
            stateless_serving,
            cross_instance_transparent_history_and_chain_event_cursors_continue_across_readers,
            cross_instance_mempool_snapshot_and_events_continue_with_shared_cursor_key,
            append_and_max_depth_reorg_invalidate_pinned_walks_without_mixing_forks,
            stale_writer_heartbeat_fails_mempool_immediately_then_closes_gate_with_service_not_ready,
        );
    };
}

pub(crate) use {
    canonical_reader_conformance, chain_event_conformance, chain_index_conformance,
    conformance_cases, coverage_conformance, follow_blocks_conformance,
    schedule_revision_conformance, sealed_segment_conformance, shared_reader_conformance,
    spent_output_conformance, stateless_serving_conformance, store_lineage_conformance,
    wallet_reader_conformance,
};
