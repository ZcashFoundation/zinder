//! Engine-independent wallet transition planning, rollback, undo retention,
//! and settlement fold.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    num::NonZeroU64,
};

use thiserror::Error;
use zinder_canonical_facts::{
    CanonicalBlockFacts, CanonicalBlockFactsDigest, CanonicalBlockFactsDigestVersion,
    CanonicalBlockFactsSequenceDigest, CanonicalBlockFactsSequenceDigestBuilder,
    CanonicalBlockFactsSequenceLengthOverflow, CanonicalTransactionFacts,
    ValidatedCanonicalBlockReplay,
};
use zinder_core::{
    BlockHash, BlockHeight, BlockHeightRange, BlockId, Network, TransparentInputFact,
    TransparentInputKind, TransparentLockHash, TransparentOutPoint,
    wire::encode_internal_transaction_id,
};

use crate::{
    StoredWalletSpentOutput, StoredWalletUnspentOutput, WALLET_STORE_CONTROL_KEY,
    WalletAddressBalance, WalletAddressTransaction, WalletAddressTransactionKey,
    WalletAddressUnspentOutputKey, WalletBlockHash, WalletOutpointKey, WalletPlannedRows,
    WalletProjectionBuildState, WalletProjectionContractError, WalletProjectionDigestBuilder,
    WalletProjectionFamilyRowCounts, WalletProjectionReadyEvidence, WalletProjectionRowFamily,
    WalletProjectionSourcePosition, WalletReorgUndo, WalletStoreControlRecord,
    WalletStoredTransactionPosition, WalletTransitionBatch, WalletTransitionPublication,
    WalletTransitionRead, WalletTransitionStore, WalletUtxoSetSummary,
    transition::accounting::{
        ADDRESS_TRANSACTION_KEY_BYTES, BLOCK_HEIGHT_KEY_BYTES, DISPLACED_OUTPUT_PREFIX_BYTES,
        ESTIMATED_INSPECTED_UNDO_PREFETCH_BYTES, ESTIMATED_LOADED_UNDO_PREFETCH_BYTES,
        INITIAL_UNDO_PREFETCH_WINDOW, MAX_UNDO_PREFETCH_WINDOW, OUTPOINT_KEY_BYTES,
        REORG_UNDO_FIXED_VALUE_BYTES, UNDO_PREFETCH_BUDGET_DIVISOR, WalletDurableReadMemo,
        WalletTransitionByteAccounting, checked_transition_bytes, logical_entry_bytes,
        validate_transition_logical_byte_limit,
    },
};

mod replay_window;

/// Failure while planning or applying a wallet projection transition across a
/// [`WalletTransitionRead`] or [`WalletTransitionStore`] seam.
#[derive(Debug, Error)]
pub enum WalletTransitionError<E> {
    /// Durable wallet bytes or canonical transaction facts violated the
    /// projection contract.
    #[error(transparent)]
    Contract(#[from] WalletProjectionContractError),
    /// A transition budget exceeded the hard maximum safe in-process plan size.
    #[error(
        "wallet projection transition logical-byte limit {requested_bytes} exceeds the maximum {maximum_bytes}"
    )]
    InvalidLogicalByteLimit {
        /// Caller-requested logical-byte ceiling.
        requested_bytes: u64,
        /// Hard implementation maximum.
        maximum_bytes: u64,
    },
    /// A planned transition would exceed its logical-byte ceiling, leaving the
    /// store unchanged.
    #[error(
        "wallet projection transition requires at least {required_bytes} accounted logical bytes, limit is {limit_bytes}; the wallet is unchanged"
    )]
    LogicalByteLimitExceeded {
        /// Caller-supplied hard ceiling.
        limit_bytes: u64,
        /// Lower bound on the ceiling the complete transition needs.
        required_bytes: u64,
    },
    /// Checked logical-byte accounting exceeded the `u64` domain.
    #[error("wallet projection transition logical-byte accounting exceeds u64::MAX")]
    LogicalByteAccountingOverflow,
    /// Retained `reorg_undo` state would exceed its explicit accounted-memory
    /// limit.
    #[error(
        "wallet reorg undo requires at least {required_bytes} accounted bytes, limit is {limit_bytes}"
    )]
    AccountedReorgUndoMemoryLimit {
        /// Caller-supplied hard limit.
        limit_bytes: u64,
        /// Minimum accounted bytes needed by the refused operation.
        required_bytes: u64,
    },
    /// The current wallet undo suffix cannot safely represent a valid canonical
    /// rewind.
    #[error(
        "wallet projection rebuild is required before following this canonical transition: {reason}"
    )]
    RebuildRequired {
        /// Stable rebuild trigger suitable for operator and projector policy.
        reason: &'static str,
    },
    /// A canonical range, replay record, or durable wallet row was inconsistent.
    #[error("wallet projection transition was rejected: {reason}")]
    Rejected {
        /// Stable rejection reason.
        reason: &'static str,
    },
    /// The wallet primary's monotonic transition generation is exhausted.
    #[error("wallet projection transition generation exceeds u64::MAX")]
    TransitionGenerationOverflow,
    /// The underlying storage adapter failed.
    #[error("wallet projection store failed: {0}")]
    Store(#[source] E),
}

impl<E> From<CanonicalBlockFactsSequenceLengthOverflow> for WalletTransitionError<E> {
    fn from(err: CanonicalBlockFactsSequenceLengthOverflow) -> Self {
        Self::Contract(WalletProjectionContractError::from(err))
    }
}

/// How a planned transition establishes that its undo suffix is publishable.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WalletUndoSuffixCheck {
    /// Reads and fully decodes every retained `reorg_undo` row.
    Full,
    /// Checks only newly pruned `reorg_undo` rows and the successor binding the
    /// new settled tip, relying on an earlier full check of the retained suffix.
    Incremental,
}

/// Accounted logical-byte and retained-undo limits for one planned transition.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WalletTransitionPlanLimits {
    /// Hard ceiling on accounted logical bytes held by the plan and its batch.
    pub max_logical_bytes: NonZeroU64,
    /// Optional hard ceiling on total retained `reorg_undo` logical bytes.
    pub max_undo_bytes: Option<u64>,
    /// Whether the planner caches durable point reads in unused budget room.
    pub remember_durable_reads: bool,
}

impl WalletTransitionPlanLimits {
    /// Creates default limits with `max_logical_bytes`, no separate undo byte
    /// limit, and durable-read memoization enabled.
    #[must_use]
    pub const fn new(max_logical_bytes: NonZeroU64) -> Self {
        Self {
            max_logical_bytes,
            max_undo_bytes: None,
            remember_durable_reads: true,
        }
    }

    /// Enforces a hard limit on total retained `reorg_undo` logical bytes.
    #[must_use]
    pub const fn with_max_undo_bytes(mut self, max_undo_bytes: u64) -> Self {
        self.max_undo_bytes = Some(max_undo_bytes);
        self
    }

    /// Enables or disables bounded durable-read memoization.
    #[must_use]
    pub const fn with_durable_read_memo(mut self, remember_durable_reads: bool) -> Self {
        self.remember_durable_reads = remember_durable_reads;
        self
    }
}

/// Planned row mutations, updated READY evidence, and accounting produced by
/// [`WalletTransitionPlanner`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlannedWalletTransition {
    encoded_rows: WalletPlannedRows,
    /// Updated READY evidence computed for the planned tip and settled boundary.
    pub ready_evidence: WalletProjectionReadyEvidence,
    /// Logical byte accounting held by the planned rows.
    pub logical_bytes: WalletTransitionByteAccounting,
    /// Peak retained `reorg_undo` logical bytes reached before settled pruning.
    pub peak_undo_bytes: u64,
    /// Number of durable point reads issued through [`WalletTransitionRead`].
    pub durable_point_reads: u64,
    /// Number of `reorg_undo` decodes served directly from the planner overlay.
    pub overlay_undo_decodes: u64,
    /// Number of `reorg_undo` decodes served from durable encoded reads.
    pub durable_undo_decodes: u64,
}

impl PlannedWalletTransition {
    /// Returns the coalesced encoded row mutations in canonical `(family, key)`
    /// order.
    #[must_use]
    pub const fn encoded_rows(&self) -> &WalletPlannedRows {
        &self.encoded_rows
    }

    /// Consumes this plan into its coalesced encoded rows and logical-byte
    /// accounting.
    #[must_use]
    pub fn into_encoded_rows(self) -> (WalletPlannedRows, WalletTransitionByteAccounting) {
        (self.encoded_rows, self.logical_bytes)
    }

    /// Decodes the coalesced row mutations into a domain-typed
    /// [`WalletTransitionPublication`] paired with `control` and its
    /// compare-and-swap predecessor generation.
    pub fn to_publication(
        &self,
        expected_previous_writer_generation: u64,
        control: WalletStoreControlRecord,
    ) -> Result<WalletTransitionPublication, WalletProjectionContractError> {
        Ok(WalletTransitionPublication {
            expected_previous_writer_generation,
            rows: WalletTransitionBatch::from_encoded_rows(&self.encoded_rows)?,
            control,
        })
    }
}

/// Inputs for planning and committing one canonical transition through
/// [`WalletTransitionStore`].
#[derive(Debug)]
pub struct WalletTransitionRequest<I> {
    /// Optional contiguous tip suffix rolled back before replaying
    /// `replay_range`.
    pub rollback_range: Option<BlockHeightRange>,
    /// Canonical block height range replayed on top of the post-rollback tip.
    pub replay_range: BlockHeightRange,
    /// Authenticated canonical block replay records covering `replay_range`.
    pub replay_rows: I,
    /// Expected visible tip after `replay_range` completes.
    pub expected_tip: BlockId,
    /// Expected ordered canonical-facts digest after `replay_range` completes.
    pub expected_sequence_digest: CanonicalBlockFactsSequenceDigest,
    /// Canonical settled boundary paired with `expected_tip`.
    pub resulting_settled_tip: BlockId,
    /// Resulting authenticated source position committed in the READY control
    /// record.
    pub resulting_source_position: WalletProjectionSourcePosition,
    /// Whether retained `reorg_undo` rows must be checked in full or
    /// incrementally.
    pub undo_suffix_check: WalletUndoSuffixCheck,
    /// Accounted logical-byte and retained-undo limits for the transition.
    pub limits: WalletTransitionPlanLimits,
}

/// Plans one canonical transition against `store` without committing it.
///
/// Validates `resulting_settled_tip`, rolls back `request.rollback_range` when
/// present, applies `request.replay_rows` across `request.replay_range`,
/// verifies `request.expected_tip` and `request.expected_sequence_digest`,
/// advances the settled boundary, verifies the retained `reorg_undo` suffix,
/// and finishes the plan.
pub fn plan_wallet_transition<S, I>(
    store: &S,
    control: &WalletStoreControlRecord,
    base: &WalletProjectionReadyEvidence,
    request: WalletTransitionRequest<I>,
) -> Result<PlannedWalletTransition, WalletTransitionError<S::Error>>
where
    S: WalletTransitionRead,
    I: IntoIterator<Item = Result<ValidatedCanonicalBlockReplay, S::Error>>,
{
    validate_resulting_settled_tip(
        base.settled_tip,
        request.resulting_settled_tip,
        request.expected_tip,
    )?;

    let mut planner =
        WalletTransitionPlanner::from_ready_evidence(store, control, base, request.limits)?;
    if let Some(rollback_range) = request.rollback_range {
        planner.rollback_range(rollback_range)?;
    }
    planner.apply_replay_range(request.replay_range, request.replay_rows)?;
    if planner.current_tip() != request.expected_tip {
        return Err(WalletTransitionError::Rejected {
            reason: "applied replay tip differs from the resulting canonical fence",
        });
    }
    if planner.source_sequence_digest() != request.expected_sequence_digest {
        return Err(WalletTransitionError::Rejected {
            reason: "applied replay digest differs from the resulting canonical fence",
        });
    }
    planner.advance_settled_tip(request.resulting_settled_tip)?;
    planner.require_publishable_undo_suffix(request.undo_suffix_check)?;
    planner.finish(request.resulting_source_position)
}

/// Plans one canonical transition against `store` and commits the resulting
/// [`WalletTransitionPublication`] atomically.
pub fn apply_wallet_transition<S, I>(
    store: &mut S,
    request: WalletTransitionRequest<I>,
) -> Result<PlannedWalletTransition, WalletTransitionError<S::Error>>
where
    S: WalletTransitionStore,
    I: IntoIterator<Item = Result<ValidatedCanonicalBlockReplay, S::Error>>,
{
    let control = store.read_control().map_err(WalletTransitionError::Store)?;
    let WalletProjectionBuildState::Ready(base) = &control.build_state else {
        return Err(WalletTransitionError::Rejected {
            reason: "wallet transition requires an admitted READY control",
        });
    };
    let mut transition = plan_wallet_transition(store, &control, base, request)?;
    let writer_generation = control
        .writer_generation
        .checked_add(1)
        .ok_or(WalletTransitionError::TransitionGenerationOverflow)?;
    let next_control = WalletStoreControlRecord {
        network: control.network,
        supported_reorg_depth: control.supported_reorg_depth,
        writer_generation,
        build_state: WalletProjectionBuildState::Ready(transition.ready_evidence.clone()),
    };
    let encoded_control = next_control.encode()?;
    transition
        .logical_bytes
        .reserve_control(WALLET_STORE_CONTROL_KEY, &encoded_control)?;
    let publication = transition.to_publication(control.writer_generation, next_control)?;
    store
        .apply_transition_batch(publication)
        .map_err(WalletTransitionError::Store)?;
    Ok(transition)
}

/// Validates that `resulting_settled_tip` advances monotonically from
/// `previous_settled_tip` and stays at or below `resulting_visible_tip`.
pub fn validate_resulting_settled_tip<E>(
    previous_settled_tip: BlockId,
    resulting_settled_tip: BlockId,
    resulting_visible_tip: BlockId,
) -> Result<(), WalletTransitionError<E>> {
    if resulting_settled_tip.height < previous_settled_tip.height
        || resulting_settled_tip.height > resulting_visible_tip.height
        || (resulting_settled_tip.height == previous_settled_tip.height
            && resulting_settled_tip.hash != previous_settled_tip.hash)
        || (resulting_settled_tip.height == resulting_visible_tip.height
            && resulting_settled_tip.hash != resulting_visible_tip.hash)
    {
        return Err(WalletTransitionError::Rejected {
            reason: "resulting canonical settled tip is not a monotonic ancestor of the resulting visible tip",
        });
    }
    Ok(())
}

/// Extends `source_sequence_digest_before` by one block's
/// `CanonicalBlockFactsDigest`.
pub fn extend_source_sequence_digest<E>(
    source_sequence_digest_before: CanonicalBlockFactsSequenceDigest,
    replay_digest: CanonicalBlockFactsDigest,
) -> Result<CanonicalBlockFactsSequenceDigest, WalletTransitionError<E>> {
    let expected_source_count = source_sequence_digest_before
        .block_count()
        .checked_add(1)
        .ok_or(CanonicalBlockFactsSequenceLengthOverflow)?;
    let mut source_builder =
        CanonicalBlockFactsSequenceDigestBuilder::resume_from_prefix(source_sequence_digest_before);
    source_builder.try_append(replay_digest)?;
    let source_sequence_digest_after = source_builder.finish();
    if source_sequence_digest_after.block_count() != expected_source_count {
        return Err(WalletTransitionError::Rejected {
            reason: "bounded canonical replay does not advance the source digest by one block",
        });
    }
    Ok(source_sequence_digest_after)
}

/// Yields each input of `transaction` that spends a coin, script inputs first,
/// skipping coinbase inputs.
///
/// Returns an error if an input's `input_index` disagrees with its position
/// among the inputs of its kind.
pub fn spending_inputs(
    transaction: &CanonicalTransactionFacts,
) -> impl Iterator<
    Item = Result<(TransparentInputKind, &TransparentInputFact), WalletProjectionContractError>,
> {
    [
        (
            TransparentInputKind::Script,
            &transaction.transparent_inputs,
        ),
        (
            TransparentInputKind::PostQuantum,
            &transaction.post_quantum_inputs,
        ),
    ]
    .into_iter()
    .flat_map(|(input_kind, inputs)| {
        inputs
            .iter()
            .enumerate()
            .map(move |(position, input)| (input_kind, position, input))
    })
    .filter_map(|(input_kind, position, input)| {
        let Ok(expected_input_index) = u32::try_from(position) else {
            return Some(Err(WalletProjectionContractError::FactIndexOverflow));
        };
        if input.input_index != expected_input_index {
            return Some(Err(WalletProjectionContractError::FactIndexMismatch));
        }
        (input_kind != TransparentInputKind::Script || !input.spent_outpoint.is_coinbase_sentinel())
            .then_some(Ok((input_kind, input)))
    })
}

/// Engine-independent incremental planner over the seven wallet projection row
/// families, reorg-undo lifecycle, settlement pruning, and `LtHash16`
/// accumulator.
pub struct WalletTransitionPlanner<'store, S> {
    store: &'store S,
    overlay: WalletPlannedRows,
    durable_reads: WalletDurableReadMemo,
    remember_durable_reads: bool,
    durable_point_reads: u64,
    overlay_undo_decodes: u64,
    durable_undo_decodes: u64,
    logical_bytes: WalletTransitionByteAccounting,
    max_undo_bytes: Option<u64>,
    current_undo_bytes: u64,
    peak_undo_bytes: u64,
    accumulator: WalletProjectionDigestBuilder,
    accumulator_row_counts: WalletProjectionFamilyRowCounts,
    hash_scratch: Vec<u8>,
    initial_balances: BTreeMap<[u8; 32], u64>,
    utxo_summary: WalletUtxoSetSummary,
    current_tip: BlockId,
    settled_tip: BlockId,
    source_sequence_digest: CanonicalBlockFactsSequenceDigest,
    supported_reorg_depth: u32,
    network: Network,
}

type PrefetchedUndoMap = BTreeMap<BlockHeight, Option<LoadedUndoRow>>;

impl<'store, S: WalletTransitionRead> WalletTransitionPlanner<'store, S> {
    /// Starts planning a transition from `control` and its READY `base`
    /// evidence.
    pub fn from_ready_evidence(
        store: &'store S,
        control: &WalletStoreControlRecord,
        base: &WalletProjectionReadyEvidence,
        limits: WalletTransitionPlanLimits,
    ) -> Result<Self, WalletTransitionError<S::Error>> {
        let max_logical_bytes = validate_transition_logical_byte_limit(limits.max_logical_bytes)?;
        let (current_undo_bytes, peak_undo_bytes) = if let Some(limit_bytes) = limits.max_undo_bytes
        {
            let initial_undo_bytes = if base.row_counts.reorg_undo_count > 0 {
                store
                    .reorg_undo_logical_bytes()
                    .map_err(WalletTransitionError::Store)?
            } else {
                0
            };
            if initial_undo_bytes > limit_bytes {
                return Err(WalletTransitionError::AccountedReorgUndoMemoryLimit {
                    limit_bytes,
                    required_bytes: initial_undo_bytes,
                });
            }
            (initial_undo_bytes, initial_undo_bytes)
        } else {
            (0, 0)
        };
        Ok(Self {
            store,
            overlay: BTreeMap::new(),
            durable_reads: WalletDurableReadMemo::default(),
            remember_durable_reads: limits.remember_durable_reads,
            durable_point_reads: 0,
            overlay_undo_decodes: 0,
            durable_undo_decodes: 0,
            logical_bytes: WalletTransitionByteAccounting::new(max_logical_bytes),
            max_undo_bytes: limits.max_undo_bytes,
            current_undo_bytes,
            peak_undo_bytes,
            accumulator: WalletProjectionDigestBuilder::from_parts(
                base.projection_accumulator.clone(),
                base.row_counts,
            ),
            accumulator_row_counts: base.row_counts,
            hash_scratch: Vec::new(),
            initial_balances: BTreeMap::new(),
            utxo_summary: base.utxo_summary.clone(),
            current_tip: base.source_position.tip,
            settled_tip: base.settled_tip,
            source_sequence_digest: base.source_sequence_digest,
            supported_reorg_depth: control.supported_reorg_depth,
            network: control.network,
        })
    }

    /// Starts planning a transition from an admitted READY `control` record.
    pub fn from_control(
        store: &'store S,
        control: &WalletStoreControlRecord,
        limits: WalletTransitionPlanLimits,
    ) -> Result<Self, WalletTransitionError<S::Error>> {
        let WalletProjectionBuildState::Ready(base) = &control.build_state else {
            return Err(WalletTransitionError::Rejected {
                reason: "wallet transition requires an admitted READY control",
            });
        };
        Self::from_ready_evidence(store, control, base, limits)
    }

    /// Returns the planner's current visible tip.
    #[must_use]
    pub const fn current_tip(&self) -> BlockId {
        self.current_tip
    }

    /// Returns the planner's current settled tip.
    #[must_use]
    pub const fn settled_tip(&self) -> BlockId {
        self.settled_tip
    }

    /// Returns the planner's current ordered canonical-facts sequence digest.
    #[must_use]
    pub const fn source_sequence_digest(&self) -> CanonicalBlockFactsSequenceDigest {
        self.source_sequence_digest
    }

    /// Returns the configured maximum supported reorg depth.
    #[must_use]
    pub const fn supported_reorg_depth(&self) -> u32 {
        self.supported_reorg_depth
    }

    /// Returns the network being projected.
    #[must_use]
    pub const fn network(&self) -> Network {
        self.network
    }

    /// Rolls back the contiguous suffix `reverted` through its retained
    /// `reorg_undo` rows.
    pub fn rollback_range(
        &mut self,
        reverted: BlockHeightRange,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        let mut heights = Vec::new();
        let mut h = reverted.end.value();
        loop {
            let block_height = BlockHeight::new(h);
            heights.push(block_height);
            if h == reverted.start.value() {
                break;
            }
            h = h.checked_sub(1).ok_or(WalletTransitionError::Rejected {
                reason: "wallet reorg range underflows while walking undo rows",
            })?;
        }
        let mut prefetched = self.prefetch_undo_rows_if_multi(&heights)?;
        for block_height in heights {
            let loaded = match prefetched
                .as_mut()
                .and_then(|rows| rows.remove(&block_height))
            {
                Some(row) => row,
                None => self.load_undo(block_height)?,
            };
            let (undo, encoded) = loaded.ok_or(WalletTransitionError::RebuildRequired {
                reason: "durable undo suffix cannot roll back the requested canonical range",
            })?;
            if undo.block != self.current_tip
                || undo.source_sequence_digest_after != self.source_sequence_digest
            {
                return Err(WalletTransitionError::Rejected {
                    reason: "durable wallet undo does not match the current source fence",
                });
            }
            self.rollback_undo(&undo, &encoded)?;
            let parent_height =
                block_height
                    .value()
                    .checked_sub(1)
                    .ok_or(WalletTransitionError::Rejected {
                        reason: "wallet undo attempts to roll back below height zero",
                    })?;
            self.current_tip = BlockId::new(BlockHeight::new(parent_height), undo.parent_hash);
            self.source_sequence_digest = undo.source_sequence_digest_before;
        }
        Ok(())
    }

    /// Applies an ordered range of authenticated canonical block replays on top
    /// of [`Self::current_tip`].
    pub fn apply_replay_range<I>(
        &mut self,
        range: BlockHeightRange,
        replay_rows: I,
    ) -> Result<(), WalletTransitionError<S::Error>>
    where
        I: IntoIterator<Item = Result<ValidatedCanonicalBlockReplay, S::Error>>,
    {
        if range.start > range.end && range.end.next() != Some(range.start) {
            return Err(WalletTransitionError::Rejected {
                reason: "canonical event range is neither inclusive nor anchored empty",
            });
        }
        let mut expected_heights = range.into_iter();
        let mut replay_rows = replay_rows.into_iter().peekable();
        let mut window = VecDeque::new();
        loop {
            if window.is_empty() {
                self.fill_replay_window(&mut replay_rows, &mut window)?;
            }
            let Some(replay_entry) = window.pop_front() else {
                break;
            };
            let replay = replay_entry.map_err(WalletTransitionError::Store)?;
            let expected_height =
                expected_heights
                    .next()
                    .ok_or(WalletTransitionError::Rejected {
                        reason: "bounded canonical replay contains more rows than its event range",
                    })?;
            if replay.facts().block_header.height != expected_height {
                return Err(WalletTransitionError::Rejected {
                    reason: "bounded canonical replay height differs from its event range",
                });
            }
            self.apply_replay(&replay)?;
        }
        if expected_heights.next().is_some() {
            return Err(WalletTransitionError::Rejected {
                reason: "bounded canonical replay ends before its event range",
            });
        }
        Ok(())
    }

    /// Applies one authenticated canonical block replay on top of
    /// [`Self::current_tip`].
    pub fn apply_replay(
        &mut self,
        replay: &ValidatedCanonicalBlockReplay,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        if replay.reference_digest()
            != replay
                .facts()
                .digest(CanonicalBlockFactsDigestVersion::CURRENT)
        {
            return Err(WalletTransitionError::Rejected {
                reason: "bounded canonical replay does not satisfy the admitted facts contract",
            });
        }
        let facts = replay.facts();
        let block = BlockId::new(facts.block_header.height, facts.block_header.block_hash);
        let expected_height =
            self.current_tip
                .height
                .next()
                .ok_or(WalletTransitionError::Rejected {
                    reason: "wallet tip cannot be extended beyond the height domain",
                })?;
        if block.height != expected_height
            || facts.block_header.parent_hash != self.current_tip.hash
        {
            return Err(WalletTransitionError::Rejected {
                reason: "bounded canonical replay is detached from the wallet tip",
            });
        }
        let source_sequence_digest_before = self.source_sequence_digest;
        let source_sequence_digest_after = extend_source_sequence_digest(
            source_sequence_digest_before,
            replay.reference_digest(),
        )?;
        self.apply_block_rows(
            facts,
            block,
            source_sequence_digest_before,
            source_sequence_digest_after,
        )?;
        self.current_tip = block;
        self.source_sequence_digest = source_sequence_digest_after;
        Ok(())
    }

    /// Advances the planner's settled tip to `resulting_settled_tip` and prunes
    /// all `reorg_undo` rows at or below it after checking their digest chain.
    pub fn advance_settled_tip(
        &mut self,
        resulting_settled_tip: BlockId,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        if resulting_settled_tip == self.settled_tip {
            return Ok(());
        }
        if resulting_settled_tip.height <= self.settled_tip.height
            || resulting_settled_tip.height > self.current_tip.height
        {
            return Err(WalletTransitionError::Rejected {
                reason: "planned canonical settled tip is not a forward wallet undo floor",
            });
        }

        let pruned_digest_after = self.pruned_floor_successor_digest(resulting_settled_tip)?;
        self.prune_settled_undo_rows(resulting_settled_tip, pruned_digest_after)?;
        self.settled_tip = resulting_settled_tip;
        Ok(())
    }

    /// Validates that the planned `reorg_undo` suffix covers exactly
    /// `(settled_tip + 1)..=current_tip`, stays within
    /// [`Self::supported_reorg_depth`], and (when `check` is
    /// [`WalletUndoSuffixCheck::Full`]) forms an unbroken digest chain.
    pub fn require_publishable_undo_suffix(
        &mut self,
        check: WalletUndoSuffixCheck,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        let undo_count = self.accumulator_row_counts.reorg_undo_count;
        let expected_count = u64::from(self.current_tip.height.value())
            .checked_sub(u64::from(self.settled_tip.height.value()))
            .ok_or(WalletTransitionError::Rejected {
                reason: "wallet settled tip lies beyond the planned source tip",
            })?;
        if expected_count > u64::from(self.supported_reorg_depth) {
            return Err(WalletTransitionError::RebuildRequired {
                reason: "canonical unsettled suffix exceeds the wallet's configured undo capacity",
            });
        }
        if undo_count != expected_count {
            return Err(WalletTransitionError::Rejected {
                reason: "planned wallet undo rows do not exactly cover the canonical unsettled suffix",
            });
        }
        if expected_count == 0 || check == WalletUndoSuffixCheck::Incremental {
            return Ok(());
        }
        self.verify_full_undo_suffix_chain(expected_count)
    }

    /// Flushes net address-balance accumulator deltas and finishes the
    /// planned transition with READY evidence for `source_position`.
    pub fn finish(
        mut self,
        source_position: WalletProjectionSourcePosition,
    ) -> Result<PlannedWalletTransition, WalletTransitionError<S::Error>> {
        self.flush_balance_accumulator()?;
        let (projection_accumulator, projection_digest) =
            self.accumulator.finish_with_accumulator();
        Ok(PlannedWalletTransition {
            encoded_rows: self.overlay,
            ready_evidence: WalletProjectionReadyEvidence {
                source_position,
                source_sequence_digest: self.source_sequence_digest,
                settled_tip: self.settled_tip,
                projection_digest,
                projection_accumulator,
                row_counts: self.accumulator_row_counts,
                utxo_summary: self.utxo_summary,
            },
            logical_bytes: self.logical_bytes,
            peak_undo_bytes: self.peak_undo_bytes,
            durable_point_reads: self.durable_point_reads,
            overlay_undo_decodes: self.overlay_undo_decodes,
            durable_undo_decodes: self.durable_undo_decodes,
        })
    }

    const fn ensure_undo_budget(
        &self,
        total_undo_bytes: u64,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        if let Some(limit_bytes) = self.max_undo_bytes
            && total_undo_bytes > limit_bytes
        {
            return Err(WalletTransitionError::AccountedReorgUndoMemoryLimit {
                limit_bytes,
                required_bytes: total_undo_bytes,
            });
        }
        Ok(())
    }

    fn stage_undo_bytes(
        &mut self,
        block_undo_bytes: &mut u64,
        overlay_delta_bytes: u64,
        undo_entry_delta_bytes: u64,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        let next_block_undo_bytes =
            checked_transition_bytes(*block_undo_bytes, undo_entry_delta_bytes)?;
        let next_total_undo_bytes =
            checked_transition_bytes(self.current_undo_bytes, next_block_undo_bytes)?;
        self.ensure_undo_budget(next_total_undo_bytes)?;
        self.logical_bytes
            .reserve_staged_undo(overlay_delta_bytes)?;
        self.durable_reads
            .trim_to_available(self.logical_bytes.unused_bytes());
        *block_undo_bytes = next_block_undo_bytes;
        self.peak_undo_bytes = self.peak_undo_bytes.max(next_total_undo_bytes);
        Ok(())
    }

    fn begin_block_undo_staging(
        &mut self,
        block_height: BlockHeight,
        block_undo_bytes: &mut u64,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        let height_key = block_height.value().to_be_bytes();
        let overlay_header_bytes = if self
            .overlay
            .contains_key(&(WalletProjectionRowFamily::ReorgUndo, height_key.to_vec()))
        {
            REORG_UNDO_FIXED_VALUE_BYTES
        } else {
            checked_transition_bytes(BLOCK_HEIGHT_KEY_BYTES, REORG_UNDO_FIXED_VALUE_BYTES)?
        };
        let undo_header_bytes =
            checked_transition_bytes(BLOCK_HEIGHT_KEY_BYTES, REORG_UNDO_FIXED_VALUE_BYTES)?;
        self.stage_undo_bytes(block_undo_bytes, overlay_header_bytes, undo_header_bytes)
    }

    fn decrement_undo_bytes(
        &mut self,
        removed_bytes: u64,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        if self.max_undo_bytes.is_some() {
            self.current_undo_bytes = self
                .current_undo_bytes
                .checked_sub(removed_bytes)
                .ok_or(WalletTransitionError::LogicalByteAccountingOverflow)?;
        } else {
            self.current_undo_bytes = self.current_undo_bytes.saturating_sub(removed_bytes);
        }
        Ok(())
    }

    fn remove_undo_row(
        &mut self,
        key: &[u8],
        encoded: &[u8],
    ) -> Result<(), WalletTransitionError<S::Error>> {
        let removed_bytes = logical_entry_bytes(key, Some(encoded))?;
        self.remove_row_after_value_observed(WalletProjectionRowFamily::ReorgUndo, key, encoded)?;
        self.decrement_undo_bytes(removed_bytes)
    }

    fn apply_block_rows(
        &mut self,
        facts: &CanonicalBlockFacts,
        block: BlockId,
        source_sequence_digest_before: CanonicalBlockFactsSequenceDigest,
        source_sequence_digest_after: CanonicalBlockFactsSequenceDigest,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        let block_hash_row = WalletBlockHash::new(block);
        let block_hash_key = block_hash_row.encode_key();
        self.insert_row(
            WalletProjectionRowFamily::BlockHashByHeight,
            &block_hash_key,
            block_hash_row.encode_value().to_vec(),
        )?;

        let retains_undo = block.height > self.settled_tip.height;
        let mut staged_block_undo_bytes = 0_u64;
        if retains_undo {
            self.begin_block_undo_staging(block.height, &mut staged_block_undo_bytes)?;
        }
        self.prefetch_block_reads(facts, block)?;

        let mut block_undo = BlockUndoAccumulator {
            retains_undo,
            staged_block_undo_bytes,
            created_outpoints: Vec::new(),
            created_outpoint_keys: BTreeSet::new(),
            displaced_outputs: Vec::new(),
            address_transaction_keys: Vec::new(),
        };
        for (transaction_index, transaction) in facts.transactions.iter().enumerate() {
            let tx_index_in_block = u32::try_from(transaction_index)
                .map_err(|_| WalletProjectionContractError::FactIndexOverflow)?;
            self.apply_block_transaction(block, tx_index_in_block, transaction, &mut block_undo)?;
        }

        block_undo.created_outpoints.sort_unstable();
        block_undo
            .displaced_outputs
            .sort_unstable_by_key(|output| WalletOutpointKey::new(output.outpoint));
        block_undo.address_transaction_keys.sort_unstable();
        let undo = WalletReorgUndo {
            block,
            parent_hash: facts.block_header.parent_hash,
            source_sequence_digest_before,
            source_sequence_digest_after,
            created_outpoints: block_undo.created_outpoints,
            displaced_outputs: block_undo.displaced_outputs,
            address_transaction_keys: block_undo.address_transaction_keys,
        };
        self.retain_undo(&undo)
    }

    fn apply_block_transaction(
        &mut self,
        block: BlockId,
        tx_index_in_block: u32,
        transaction: &CanonicalTransactionFacts,
        block_undo: &mut BlockUndoAccumulator,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        let transaction_id = transaction.public_facts.transaction_id;
        let transaction_position =
            WalletStoredTransactionPosition::new(transaction_id, tx_index_in_block, block.height);
        let mut touched_addresses = BTreeSet::new();

        self.apply_transaction_spends(
            transaction,
            transaction_position,
            &mut touched_addresses,
            block_undo,
        )?;
        self.apply_transaction_outputs(
            transaction,
            transaction_position,
            &mut touched_addresses,
            block_undo,
        )?;
        self.apply_transaction_touched_addresses(
            block.hash,
            transaction_position,
            touched_addresses,
            block_undo,
        )
    }

    fn apply_transaction_spends(
        &mut self,
        transaction: &CanonicalTransactionFacts,
        transaction_position: WalletStoredTransactionPosition,
        touched_addresses: &mut BTreeSet<[u8; 32]>,
        block_undo: &mut BlockUndoAccumulator,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        for spending in spending_inputs(transaction) {
            let (input_kind, input) = spending?;
            let key = WalletOutpointKey::new(input.spent_outpoint);
            let (output, encoded) = match self.read_unspent(key)? {
                Some(output) => output,
                None if self.read_spent(key)?.is_some() => {
                    return Err(WalletProjectionContractError::DuplicateSpend.into());
                }
                None => {
                    return Err(WalletProjectionContractError::MissingTransparentPredecessor.into());
                }
            };
            output.check_spending_input_kind(input_kind)?;
            let lock_hash = output.lock_hash();
            let encoded_output_len = self.remove_unspent(&output, lock_hash, &encoded)?;
            touched_addresses.insert(lock_hash.as_bytes());
            self.insert_spent(
                key,
                StoredWalletSpentOutput::new(transaction_position, input_kind, input.input_index),
            )?;
            if block_undo.retains_undo && !block_undo.created_outpoint_keys.contains(&key) {
                let displaced_entry_bytes = DISPLACED_OUTPUT_PREFIX_BYTES
                    .checked_add(
                        u64::try_from(encoded_output_len)
                            .map_err(|_| WalletTransitionError::LogicalByteAccountingOverflow)?,
                    )
                    .ok_or(WalletTransitionError::LogicalByteAccountingOverflow)?;
                self.stage_undo_bytes(
                    &mut block_undo.staged_block_undo_bytes,
                    displaced_entry_bytes,
                    displaced_entry_bytes,
                )?;
                block_undo.displaced_outputs.push(output);
            }
        }
        Ok(())
    }

    fn apply_transaction_outputs(
        &mut self,
        transaction: &CanonicalTransactionFacts,
        transaction_position: WalletStoredTransactionPosition,
        touched_addresses: &mut BTreeSet<[u8; 32]>,
        block_undo: &mut BlockUndoAccumulator,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        let transaction_id = transaction.public_facts.transaction_id;
        for (output_position, output) in transaction.transparent_outputs.iter().enumerate() {
            let expected_output_index = u32::try_from(output_position)
                .map_err(|_| WalletProjectionContractError::FactIndexOverflow)?;
            if output.output_index != expected_output_index {
                return Err(WalletProjectionContractError::FactIndexMismatch.into());
            }
            let outpoint = TransparentOutPoint::new(transaction_id, output.output_index);
            let key = WalletOutpointKey::new(outpoint);
            let unspent = StoredWalletUnspentOutput::new(
                outpoint,
                output.lock.clone(),
                output.value_zat,
                transaction_position,
            )?;
            let lock_hash = unspent.lock_hash();
            self.insert_unspent(&unspent, lock_hash)?;
            touched_addresses.insert(lock_hash.as_bytes());
            if block_undo.retains_undo {
                self.stage_undo_bytes(
                    &mut block_undo.staged_block_undo_bytes,
                    OUTPOINT_KEY_BYTES,
                    OUTPOINT_KEY_BYTES,
                )?;
                block_undo.created_outpoints.push(key);
                block_undo.created_outpoint_keys.insert(key);
            }
        }
        Ok(())
    }

    fn apply_transaction_touched_addresses(
        &mut self,
        block_hash: BlockHash,
        transaction_position: WalletStoredTransactionPosition,
        touched_addresses: BTreeSet<[u8; 32]>,
        block_undo: &mut BlockUndoAccumulator,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        for address_bytes in touched_addresses {
            let address = TransparentLockHash::from_bytes(address_bytes);
            let key = WalletAddressTransactionKey::new(
                address,
                transaction_position.block_height,
                transaction_position.tx_index_in_block,
            );
            self.insert_address_transaction(WalletAddressTransaction::new(
                key,
                transaction_position.transaction_id,
                block_hash,
            ))?;
            if block_undo.retains_undo {
                self.stage_undo_bytes(
                    &mut block_undo.staged_block_undo_bytes,
                    ADDRESS_TRANSACTION_KEY_BYTES,
                    ADDRESS_TRANSACTION_KEY_BYTES,
                )?;
                block_undo.address_transaction_keys.push(key);
            }
        }
        Ok(())
    }

    fn retain_undo(
        &mut self,
        undo: &WalletReorgUndo,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        if undo.block.height <= self.settled_tip.height {
            return Ok(());
        }
        let key = undo.encode_key();
        let encoded = undo.encode_value()?;
        let entry_bytes = logical_entry_bytes(&key, Some(&encoded))?;
        let next_undo_bytes = checked_transition_bytes(self.current_undo_bytes, entry_bytes)?;
        self.ensure_undo_budget(next_undo_bytes)?;
        self.logical_bytes.clear_staged_undo();
        self.insert_row(WalletProjectionRowFamily::ReorgUndo, &key, encoded)?;
        self.current_undo_bytes = next_undo_bytes;
        self.peak_undo_bytes = self.peak_undo_bytes.max(next_undo_bytes);
        Ok(())
    }

    fn pruned_floor_successor_digest(
        &mut self,
        resulting_settled_tip: BlockId,
    ) -> Result<CanonicalBlockFactsSequenceDigest, WalletTransitionError<S::Error>> {
        if resulting_settled_tip == self.current_tip {
            return Ok(self.source_sequence_digest);
        }
        let successor_height = resulting_settled_tip.height.next().ok_or(
            WalletTransitionError::Rejected {
                reason: "canonical settled tip cannot have a successor beyond the height domain",
            },
        )?;
        let successor = self.inspect_undo(successor_height)?.ok_or(
            WalletTransitionError::RebuildRequired {
                reason: "durable undo suffix cannot authenticate the advanced canonical settled tip",
            },
        )?;
        if successor.block.height != successor_height
            || successor.parent_hash != resulting_settled_tip.hash
        {
            return Err(WalletTransitionError::Rejected {
                reason: "canonical settled tip does not match the retained successor undo record",
            });
        }
        Ok(successor.source_sequence_digest_before)
    }

    fn prune_settled_undo_rows(
        &mut self,
        resulting_settled_tip: BlockId,
        pruned_digest_after: CanonicalBlockFactsSequenceDigest,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        let mut heights = Vec::new();
        let mut height = self
            .settled_tip
            .height
            .next()
            .ok_or(WalletTransitionError::Rejected {
                reason: "wallet undo floor cannot advance beyond the height domain",
            })?;
        loop {
            heights.push(height);
            if height == resulting_settled_tip.height {
                break;
            }
            height = height.next().ok_or(WalletTransitionError::Rejected {
                reason: "wallet undo floor overflows while pruning settled rows",
            })?;
        }
        let mut prefetched = self.prefetch_undo_rows_if_multi(&heights)?;
        let mut previous_digest_after = None;
        for block_height in heights {
            let loaded = match prefetched
                .as_mut()
                .and_then(|rows| rows.remove(&block_height))
            {
                Some(row) => row,
                None => self.load_undo(block_height)?,
            };
            let (undo, encoded) = loaded.ok_or(WalletTransitionError::RebuildRequired {
                reason: "durable undo suffix cannot prune the advanced canonical settled range",
            })?;
            if undo.block.height != block_height {
                return Err(WalletTransitionError::Rejected {
                    reason: "durable wallet undo floor has a height/key mismatch",
                });
            }
            let is_last_pruned = block_height == resulting_settled_tip.height;
            if previous_digest_after
                .is_some_and(|digest| digest != undo.source_sequence_digest_before)
                || (is_last_pruned && undo.source_sequence_digest_after != pruned_digest_after)
            {
                return Err(WalletTransitionError::Rejected {
                    reason: "durable wallet undo suffix has disconnected source digests",
                });
            }
            previous_digest_after = Some(undo.source_sequence_digest_after);
            self.remove_undo_row(&block_height.value().to_be_bytes(), &encoded)?;
        }
        Ok(())
    }

    fn verify_full_undo_suffix_chain(
        &mut self,
        expected_count: u64,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        let first_height =
            self.settled_tip
                .height
                .next()
                .ok_or(WalletTransitionError::Rejected {
                    reason: "wallet undo suffix starts beyond the height domain",
                })?;
        let mut lookahead = BTreeMap::new();
        let mut next_prefetch_offset = 0_u64;
        let mut max_row_bytes = ESTIMATED_INSPECTED_UNDO_PREFETCH_BYTES;
        let mut block_height = first_height;
        let mut previous_digest_after = None;
        for offset in 0..expected_count {
            if offset >= next_prefetch_offset {
                let remaining = expected_count - offset;
                let window_span = self.prefetch_undo_inspect_window(
                    block_height,
                    remaining,
                    &mut max_row_bytes,
                    &mut lookahead,
                )?;
                next_prefetch_offset = offset.saturating_add(window_span.max(1));
            }
            let maybe_undo = match lookahead.remove(&block_height) {
                Some(row) => row,
                None => self.inspect_undo(block_height)?,
            };
            let Some(undo) = maybe_undo else {
                return Err(WalletTransitionError::Rejected {
                    reason: "planned wallet undo suffix has a missing durable record",
                });
            };
            if undo.block.height != block_height {
                return Err(WalletTransitionError::Rejected {
                    reason: "durable wallet undo suffix has a height/key mismatch",
                });
            }
            if previous_digest_after
                .is_some_and(|digest| digest != undo.source_sequence_digest_before)
            {
                return Err(WalletTransitionError::Rejected {
                    reason: "durable wallet undo suffix has disconnected source digests",
                });
            }
            previous_digest_after = Some(undo.source_sequence_digest_after);
            let is_last = offset + 1 == expected_count;
            if is_last
                && (undo.block != self.current_tip
                    || undo.source_sequence_digest_after != self.source_sequence_digest)
            {
                return Err(WalletTransitionError::Rejected {
                    reason: "durable wallet tip undo does not match the planned source fence",
                });
            }
            if !is_last {
                block_height = block_height.next().ok_or(WalletTransitionError::Rejected {
                    reason: "wallet undo suffix height overflows while checking publication",
                })?;
            }
        }
        Ok(())
    }

    fn rollback_undo(
        &mut self,
        undo: &WalletReorgUndo,
        encoded_undo: &[u8],
    ) -> Result<(), WalletTransitionError<S::Error>> {
        self.prefetch_rollback_undo_reads(undo)?;
        for key in &undo.address_transaction_keys {
            self.remove_address_transaction(*key, undo.block)?;
        }
        for key in &undo.created_outpoints {
            self.remove_created_outpoint(*key, undo.block)?;
        }
        for output in &undo.displaced_outputs {
            let spent = self.remove_spent(WalletOutpointKey::new(output.outpoint))?;
            if spent.spent_at.block_height != undo.block.height {
                return Err(WalletTransitionError::Rejected {
                    reason: "wallet undo restores a spend from a different block",
                });
            }
            self.insert_unspent(output, output.lock_hash())?;
        }
        self.remove_block_hash(undo.block)?;
        self.remove_undo_row(&undo.encode_key(), encoded_undo)
    }

    fn remove_block_hash(&mut self, block: BlockId) -> Result<(), WalletTransitionError<S::Error>> {
        let key = block.height.value().to_be_bytes();
        let encoded = self
            .read_encoded(WalletProjectionRowFamily::BlockHashByHeight, &key)?
            .ok_or(WalletTransitionError::Rejected {
                reason: "wallet undo block hash is absent from durable rows",
            })?;
        let decoded = WalletBlockHash::decode(&key, &encoded)?;
        if decoded.block != block {
            return Err(WalletTransitionError::Rejected {
                reason: "wallet undo block hash disagrees with durable block hash row",
            });
        }
        self.remove_row_after_value_observed(
            WalletProjectionRowFamily::BlockHashByHeight,
            &key,
            &encoded,
        )
    }

    fn remove_created_outpoint(
        &mut self,
        key: WalletOutpointKey,
        block: BlockId,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        let unspent = self.read_unspent(key)?;
        let spent = self.read_spent(key)?;
        match (unspent, spent) {
            (Some((output, encoded)), None) if output.created_at.block_height == block.height => {
                self.remove_unspent(&output, output.lock_hash(), &encoded)
                    .map(|_| ())
            }
            (None, Some(output)) if output.spent_at.block_height == block.height => {
                self.remove_spent(key).map(|_| ())
            }
            (Some(_), Some(_)) => Err(WalletTransitionError::Rejected {
                reason: "wallet undo finds one created outpoint in both output families",
            }),
            (Some(_), None) | (None, Some(_)) => Err(WalletTransitionError::Rejected {
                reason: "wallet undo created outpoint does not belong to its block",
            }),
            (None, None) => Err(WalletTransitionError::Rejected {
                reason: "wallet undo created outpoint is absent from durable rows",
            }),
        }
    }

    fn read_unspent(&mut self, key: WalletOutpointKey) -> UnspentRead<S::Error> {
        self.read_encoded(
            WalletProjectionRowFamily::TransparentUnspentOutput,
            key.as_bytes(),
        )?
        .map(|encoded| {
            let output = StoredWalletUnspentOutput::decode_value(key, &encoded)?;
            if output.encode_value()? != encoded {
                return Err(WalletTransitionError::Rejected {
                    reason: "wallet unspent output bytes are not its canonical encoding",
                });
            }
            Ok((output, encoded))
        })
        .transpose()
    }

    fn read_spent(
        &mut self,
        key: WalletOutpointKey,
    ) -> Result<Option<StoredWalletSpentOutput>, WalletTransitionError<S::Error>> {
        self.read_encoded(
            WalletProjectionRowFamily::TransparentSpentOutput,
            key.as_bytes(),
        )?
        .map(|encoded| StoredWalletSpentOutput::decode_value(&encoded).map_err(Into::into))
        .transpose()
    }

    fn insert_unspent(
        &mut self,
        output: &StoredWalletUnspentOutput,
        lock_hash: TransparentLockHash,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        let key = WalletOutpointKey::new(output.outpoint);
        if self.read_unspent(key)?.is_some() || self.read_spent(key)?.is_some() {
            return Err(WalletProjectionContractError::DuplicateOutput.into());
        }
        self.validate_add_unspent(output, lock_hash)?;
        let encoded = output.encode_value()?;
        self.insert_row_after_absence_observed(
            WalletProjectionRowFamily::TransparentUnspentOutput,
            key.as_bytes(),
            encoded,
        )?;
        let address_key = WalletAddressUnspentOutputKey::from_parts(
            lock_hash,
            output.created_at.block_height,
            output.outpoint,
        );
        self.insert_row(
            WalletProjectionRowFamily::TransparentUnspentOutputByAddress,
            address_key.as_bytes(),
            Vec::new(),
        )?;
        self.add_balance(lock_hash, output.value_zat)?;
        self.commit_add_unspent(output);
        Ok(())
    }

    fn remove_unspent(
        &mut self,
        output: &StoredWalletUnspentOutput,
        lock_hash: TransparentLockHash,
        observed: &[u8],
    ) -> Result<usize, WalletTransitionError<S::Error>> {
        let key = WalletOutpointKey::new(output.outpoint);
        let encoded_len = observed.len();
        let address_key = WalletAddressUnspentOutputKey::from_parts(
            lock_hash,
            output.created_at.block_height,
            output.outpoint,
        );
        let address_index = self
            .read_encoded(
                WalletProjectionRowFamily::TransparentUnspentOutputByAddress,
                address_key.as_bytes(),
            )?
            .ok_or(WalletTransitionError::Rejected {
                reason: "wallet unspent output has no address index row",
            })?;
        if !address_index.is_empty() {
            return Err(WalletTransitionError::Rejected {
                reason: "wallet address index row must have an empty value",
            });
        }
        self.validate_remove_unspent(output, lock_hash)?;
        self.remove_row_after_value_observed(
            WalletProjectionRowFamily::TransparentUnspentOutput,
            key.as_bytes(),
            observed,
        )?;
        self.remove_row_after_value_observed(
            WalletProjectionRowFamily::TransparentUnspentOutputByAddress,
            address_key.as_bytes(),
            &address_index,
        )?;
        self.subtract_balance(lock_hash, output.value_zat)?;
        self.commit_remove_unspent(output);
        Ok(encoded_len)
    }

    fn insert_spent(
        &mut self,
        key: WalletOutpointKey,
        spent: StoredWalletSpentOutput,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        if self.read_spent(key)?.is_some() {
            return Err(WalletProjectionContractError::DuplicateSpend.into());
        }
        let encoded = spent.encode_value();
        self.insert_row_after_absence_observed(
            WalletProjectionRowFamily::TransparentSpentOutput,
            key.as_bytes(),
            encoded,
        )
    }

    fn remove_spent(
        &mut self,
        key: WalletOutpointKey,
    ) -> Result<StoredWalletSpentOutput, WalletTransitionError<S::Error>> {
        let encoded = self
            .read_encoded(
                WalletProjectionRowFamily::TransparentSpentOutput,
                key.as_bytes(),
            )?
            .ok_or(WalletTransitionError::Rejected {
                reason: "wallet spent output is absent while reversing a reorg",
            })?;
        let spent = StoredWalletSpentOutput::decode_value(&encoded)?;
        self.remove_row_after_value_observed(
            WalletProjectionRowFamily::TransparentSpentOutput,
            key.as_bytes(),
            &encoded,
        )?;
        Ok(spent)
    }

    fn insert_address_transaction(
        &mut self,
        transaction: WalletAddressTransaction,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        let encoded = transaction.encode_value();
        let tx_key = transaction.key;
        self.insert_row(
            WalletProjectionRowFamily::TransparentAddressTransaction,
            tx_key.as_bytes(),
            encoded.to_vec(),
        )
    }

    fn remove_address_transaction(
        &mut self,
        key: WalletAddressTransactionKey,
        block: BlockId,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        let encoded = self
            .read_encoded(
                WalletProjectionRowFamily::TransparentAddressTransaction,
                key.as_bytes(),
            )?
            .ok_or(WalletTransitionError::Rejected {
                reason: "wallet undo address transaction is absent",
            })?;
        WalletAddressTransaction::decode_stored_value(key, &encoded)?;
        if key.block_height() != block.height {
            return Err(WalletTransitionError::Rejected {
                reason: "wallet undo address transaction belongs to a different block",
            });
        }
        self.remove_row_after_value_observed(
            WalletProjectionRowFamily::TransparentAddressTransaction,
            key.as_bytes(),
            &encoded,
        )
    }

    /// Reads one retained undo row with the bytes a plan needs to remove it.
    fn load_undo(
        &mut self,
        height: BlockHeight,
    ) -> Result<Option<LoadedUndoRow>, WalletTransitionError<S::Error>> {
        let key = height.value().to_be_bytes();
        let overlay_key = (WalletProjectionRowFamily::ReorgUndo, key.to_vec());
        if let Some(planned) = self.overlay.get(&overlay_key) {
            return planned
                .as_deref()
                .map(|encoded| {
                    self.overlay_undo_decodes = self.overlay_undo_decodes.saturating_add(1);
                    let undo = WalletReorgUndo::decode(&key, encoded)?;
                    Ok((undo, encoded.to_vec()))
                })
                .transpose();
        }
        self.durable_point_reads = self.durable_point_reads.saturating_add(1);
        self.store
            .read_encoded(WalletProjectionRowFamily::ReorgUndo, &key)?
            .map(|encoded| {
                self.durable_undo_decodes = self.durable_undo_decodes.saturating_add(1);
                let undo = WalletReorgUndo::decode(&key, &encoded)?;
                Ok((undo, encoded))
            })
            .transpose()
    }

    /// Decodes one retained undo row in place, from the plan's overlay or a
    /// pinned durable value, for a plan that keeps the row.
    fn inspect_undo(
        &mut self,
        height: BlockHeight,
    ) -> Result<Option<WalletReorgUndo>, WalletTransitionError<S::Error>> {
        let key = height.value().to_be_bytes();
        if let Some(planned) = self
            .overlay
            .get(&(WalletProjectionRowFamily::ReorgUndo, key.to_vec()))
        {
            return planned
                .as_deref()
                .map(|encoded| {
                    self.overlay_undo_decodes = self.overlay_undo_decodes.saturating_add(1);
                    WalletReorgUndo::decode(&key, encoded).map_err(Into::into)
                })
                .transpose();
        }
        self.durable_point_reads = self.durable_point_reads.saturating_add(1);
        self.store
            .inspect_reorg_undo(height)
            .map_err(WalletTransitionError::Store)
    }

    fn validate_add_unspent(
        &mut self,
        output: &StoredWalletUnspentOutput,
        lock_hash: TransparentLockHash,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        self.utxo_summary
            .utxo_count
            .checked_add(1)
            .ok_or(WalletProjectionContractError::UtxoCountOverflow)?;
        self.utxo_summary
            .total_value_zat
            .checked_add(output.value_zat)
            .ok_or(WalletProjectionContractError::UtxoValueOverflow)?;
        if output.value_zat > 0 {
            self.current_balance(lock_hash)?
                .checked_add(output.value_zat)
                .ok_or(WalletProjectionContractError::AddressBalanceOverflow)?;
        }
        Ok(())
    }

    fn validate_remove_unspent(
        &mut self,
        output: &StoredWalletUnspentOutput,
        lock_hash: TransparentLockHash,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        self.utxo_summary
            .utxo_count
            .checked_sub(1)
            .ok_or(WalletProjectionContractError::UtxoCountUnderflow)?;
        self.utxo_summary
            .total_value_zat
            .checked_sub(output.value_zat)
            .ok_or(WalletProjectionContractError::UtxoValueUnderflow)?;
        if output.value_zat > 0 {
            self.current_balance(lock_hash)?
                .checked_sub(output.value_zat)
                .ok_or(WalletProjectionContractError::AddressBalanceUnderflow)?;
        }
        Ok(())
    }

    fn commit_add_unspent(&mut self, output: &StoredWalletUnspentOutput) {
        self.utxo_summary.utxo_count += 1;
        self.utxo_summary.total_value_zat += output.value_zat;
        self.utxo_summary.commitment.insert_into(
            &output.commitment_element(self.network),
            &mut self.hash_scratch,
        );
    }

    fn commit_remove_unspent(&mut self, output: &StoredWalletUnspentOutput) {
        self.utxo_summary.utxo_count -= 1;
        self.utxo_summary.total_value_zat -= output.value_zat;
        self.utxo_summary.commitment.subtract_into(
            &output.commitment_element(self.network),
            &mut self.hash_scratch,
        );
    }

    fn add_balance(
        &mut self,
        address: TransparentLockHash,
        value_zat: u64,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        if value_zat == 0 {
            return Ok(());
        }
        let current = self.current_balance(address)?;
        let next = current
            .checked_add(value_zat)
            .ok_or(WalletProjectionContractError::AddressBalanceOverflow)?;
        self.replace_balance(address, current, next)
    }

    fn subtract_balance(
        &mut self,
        address: TransparentLockHash,
        value_zat: u64,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        if value_zat == 0 {
            return Ok(());
        }
        let current = self.current_balance(address)?;
        let next = current
            .checked_sub(value_zat)
            .ok_or(WalletProjectionContractError::AddressBalanceUnderflow)?;
        self.replace_balance(address, current, next)
    }

    fn current_balance(
        &mut self,
        address: TransparentLockHash,
    ) -> Result<u64, WalletTransitionError<S::Error>> {
        let key = address.as_bytes();
        let Some(encoded) = self.read_balance_bytes(&key)? else {
            return Ok(0);
        };
        let balance = WalletAddressBalance::decode(&key, &encoded)?;
        if balance.lock_hash != address || balance.balance_zat == 0 {
            return Err(WalletTransitionError::Rejected {
                reason: "wallet address balance row is malformed or non-canonical",
            });
        }
        Ok(balance.balance_zat)
    }

    fn replace_balance(
        &mut self,
        address: TransparentLockHash,
        current: u64,
        next: u64,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        let key = address.as_bytes();
        if current > 0 {
            let previous = WalletAddressBalance {
                lock_hash: address,
                balance_zat: current,
            };
            let observed =
                self.read_balance_bytes(&key)?
                    .ok_or(WalletTransitionError::Rejected {
                        reason: "wallet transition attempts to remove an absent logical row",
                    })?;
            if observed != previous.encode_value() {
                return Err(WalletTransitionError::Rejected {
                    reason: "wallet transition logical row differs from its expected durable bytes",
                });
            }
        } else if self.read_balance_bytes(&key)?.is_some() {
            return Err(WalletTransitionError::Rejected {
                reason: "wallet transition attempts to overwrite an existing logical row",
            });
        }
        self.initial_balances.entry(key).or_insert(current);
        if next > 0 {
            let replacement = WalletAddressBalance {
                lock_hash: address,
                balance_zat: next,
            };
            self.put_raw(
                WalletProjectionRowFamily::TransparentAddressBalance,
                &key,
                replacement.encode_value().to_vec(),
            )?;
        } else if current > 0 {
            self.delete_raw(WalletProjectionRowFamily::TransparentAddressBalance, &key)?;
        }
        Ok(())
    }

    fn read_balance_bytes(
        &mut self,
        key: &[u8; 32],
    ) -> Result<Option<Vec<u8>>, WalletTransitionError<S::Error>> {
        self.read_encoded(WalletProjectionRowFamily::TransparentAddressBalance, key)
    }

    fn flush_balance_accumulator(&mut self) -> Result<(), WalletTransitionError<S::Error>> {
        let initial_balances = std::mem::take(&mut self.initial_balances);
        for (key, initial) in initial_balances {
            let address = TransparentLockHash::from_bytes(key);
            let overlay_entry = self
                .overlay
                .get(&(
                    WalletProjectionRowFamily::TransparentAddressBalance,
                    key.to_vec(),
                ))
                .ok_or(WalletTransitionError::Rejected {
                    reason: "planned wallet balance change missing from transition overlay",
                })?;
            let final_balance = match overlay_entry.as_deref() {
                Some(encoded) => WalletAddressBalance::decode(&key, encoded)?.balance_zat,
                None => 0,
            };
            if initial == final_balance {
                continue;
            }
            if initial > 0 {
                let previous = WalletAddressBalance {
                    lock_hash: address,
                    balance_zat: initial,
                };
                self.accumulator.remove_row_into(
                    WalletProjectionRowFamily::TransparentAddressBalance,
                    &key,
                    &previous.encode_value(),
                    &mut self.hash_scratch,
                )?;
            }
            if final_balance > 0 {
                let replacement = WalletAddressBalance {
                    lock_hash: address,
                    balance_zat: final_balance,
                };
                self.accumulator.append_row_into(
                    WalletProjectionRowFamily::TransparentAddressBalance,
                    &key,
                    &replacement.encode_value(),
                    &mut self.hash_scratch,
                )?;
            }
        }
        self.accumulator_row_counts = self.accumulator.row_counts();
        Ok(())
    }

    fn insert_row(
        &mut self,
        family: WalletProjectionRowFamily,
        key: &[u8],
        encoded_bytes: Vec<u8>,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        if self.read_encoded(family, key)?.is_some() {
            return Err(WalletTransitionError::Rejected {
                reason: "wallet transition attempts to overwrite an existing logical row",
            });
        }
        self.insert_row_after_absence_observed(family, key, encoded_bytes)
    }

    fn insert_row_after_absence_observed(
        &mut self,
        family: WalletProjectionRowFamily,
        key: &[u8],
        encoded_bytes: Vec<u8>,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        self.accumulator
            .append_row_into(family, key, &encoded_bytes, &mut self.hash_scratch)?;
        self.accumulator_row_counts = self.accumulator.row_counts();
        self.put_raw(family, key, encoded_bytes)
    }

    fn remove_row_after_value_observed(
        &mut self,
        family: WalletProjectionRowFamily,
        key: &[u8],
        observed_bytes: &[u8],
    ) -> Result<(), WalletTransitionError<S::Error>> {
        self.accumulator
            .remove_row_into(family, key, observed_bytes, &mut self.hash_scratch)?;
        self.accumulator_row_counts = self.accumulator.row_counts();
        self.delete_raw(family, key)
    }

    fn read_encoded(
        &mut self,
        family: WalletProjectionRowFamily,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, WalletTransitionError<S::Error>> {
        let overlay_key = (family, key.to_vec());
        if let Some(overlay_entry) = self.overlay.get(&overlay_key) {
            return Ok(overlay_entry.clone());
        }
        if let Some(observed) = self.durable_reads.get(&overlay_key) {
            return Ok(observed.clone());
        }
        self.durable_point_reads = self.durable_point_reads.saturating_add(1);
        let encoded = self.store.read_encoded(family, key)?;
        // The plan writes or deletes every undo row it reads, so remembering one
        // would only copy it.
        if family != WalletProjectionRowFamily::ReorgUndo {
            let memo_room = if self.remember_durable_reads {
                self.logical_bytes.unused_bytes()
            } else {
                0
            };
            self.durable_reads
                .remember(overlay_key, encoded.as_deref(), memo_room)?;
        }
        Ok(encoded)
    }

    fn put_raw(
        &mut self,
        family: WalletProjectionRowFamily,
        key: &[u8],
        encoded_bytes: Vec<u8>,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        let overlay_key = (family, key.to_vec());
        self.logical_bytes
            .reserve_put(key, &encoded_bytes, self.overlay.get(&overlay_key))?;
        self.durable_reads
            .release_for_write(&overlay_key, self.logical_bytes.unused_bytes())?;
        self.overlay.insert(overlay_key, Some(encoded_bytes));
        Ok(())
    }

    fn delete_raw(
        &mut self,
        family: WalletProjectionRowFamily,
        key: &[u8],
    ) -> Result<(), WalletTransitionError<S::Error>> {
        let overlay_key = (family, key.to_vec());
        self.logical_bytes
            .reserve_delete(key, self.overlay.get(&overlay_key))?;
        self.durable_reads
            .release_for_write(&overlay_key, self.logical_bytes.unused_bytes())?;
        self.overlay.insert(overlay_key, None);
        Ok(())
    }

    fn has_cached_row(&self, family: WalletProjectionRowFamily, key: &[u8]) -> bool {
        let overlay_key = (family, key.to_vec());
        self.overlay.contains_key(&overlay_key) || self.durable_reads.get(&overlay_key).is_some()
    }

    fn cached_row_state(
        &self,
        family: WalletProjectionRowFamily,
        key: &[u8],
    ) -> CachedRowState<'_> {
        let overlay_key = (family, key.to_vec());
        if let Some(overlay_entry) = self.overlay.get(&overlay_key) {
            return overlay_entry
                .as_deref()
                .map_or(CachedRowState::Absent, CachedRowState::Present);
        }
        match self.durable_reads.get(&overlay_key) {
            Some(Some(bytes)) => CachedRowState::Present(bytes),
            Some(None) => CachedRowState::Absent,
            None => CachedRowState::Uncached,
        }
    }

    fn remember_prefetched_row(
        &mut self,
        family: WalletProjectionRowFamily,
        key: Vec<u8>,
        encoded: Option<&[u8]>,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        let memo_room = if self.remember_durable_reads {
            self.logical_bytes.unused_bytes()
        } else {
            0
        };
        self.durable_reads
            .remember((family, key), encoded, memo_room)
    }

    fn count_batched_point_reads(&mut self, count: usize) {
        let count_u64 = u64::try_from(count).unwrap_or(u64::MAX);
        self.durable_point_reads = self.durable_point_reads.saturating_add(count_u64);
    }

    fn prefetch_block_reads(
        &mut self,
        facts: &CanonicalBlockFacts,
        block: BlockId,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        if !self.remember_durable_reads || !self.store.prefers_batched_reads() {
            return Ok(());
        }
        let (spent_set, created_set) = collect_block_outpoints(facts);
        self.prefetch_block_outpoints(&spent_set, &created_set)?;
        self.prefetch_block_address_rows(facts, block)
    }

    fn prefetch_block_outpoints(
        &mut self,
        spent_set: &BTreeSet<WalletOutpointKey>,
        created_set: &BTreeSet<WalletOutpointKey>,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        let mut unspent_keys = Vec::new();
        let mut seen_unspent = BTreeSet::new();
        for &key in spent_set.iter().chain(created_set.iter()) {
            if seen_unspent.insert(key)
                && !self.has_cached_row(
                    WalletProjectionRowFamily::TransparentUnspentOutput,
                    key.as_bytes(),
                )
            {
                unspent_keys.push(key);
            }
        }
        self.prefetch_unspent_outputs(&unspent_keys)?;

        let mut spent_keys = Vec::new();
        let mut seen_spent = BTreeSet::new();
        for &key in spent_set {
            if seen_spent.insert(key)
                && !self.has_cached_row(
                    WalletProjectionRowFamily::TransparentSpentOutput,
                    key.as_bytes(),
                )
            {
                spent_keys.push(key);
            }
        }
        for &key in created_set {
            if !seen_spent.contains(&key)
                && matches!(
                    self.cached_row_state(
                        WalletProjectionRowFamily::TransparentUnspentOutput,
                        key.as_bytes(),
                    ),
                    CachedRowState::Uncached | CachedRowState::Absent
                )
                && !self.has_cached_row(
                    WalletProjectionRowFamily::TransparentSpentOutput,
                    key.as_bytes(),
                )
            {
                seen_spent.insert(key);
                spent_keys.push(key);
            }
        }
        self.prefetch_spent_outputs(&spent_keys)
    }

    fn prefetch_block_address_rows(
        &mut self,
        facts: &CanonicalBlockFacts,
        block: BlockId,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        let mut keys = AddressPrefetchKeys::default();
        self.collect_block_address_keys(facts, block.height, &mut BTreeMap::new(), &mut keys);
        self.prefetch_collected_address_sets(
            keys.unspent_by_address,
            keys.balance_addresses,
            keys.address_transactions,
        )
    }

    /// Adds the address-family keys that applying `facts` at `height` reads.
    ///
    /// `created_earlier` holds the outputs created by blocks applied before
    /// `facts` in the same prefetch, and gains this block's outputs.
    fn collect_block_address_keys(
        &self,
        facts: &CanonicalBlockFacts,
        height: BlockHeight,
        created_earlier: &mut BTreeMap<WalletOutpointKey, (TransparentLockHash, u64)>,
        keys: &mut AddressPrefetchKeys,
    ) {
        let AddressPrefetchKeys {
            unspent_by_address: addr_unspent_keys,
            balance_addresses,
            address_transactions: addr_tx_keys,
        } = keys;
        let created_in_block = created_earlier;

        for (tx_idx, transaction) in facts.transactions.iter().enumerate() {
            let Ok(tx_index_in_block) = u32::try_from(tx_idx) else {
                break;
            };
            let mut tx_touched = BTreeSet::new();
            for spending in spending_inputs(transaction) {
                let Ok((_, input)) = spending else {
                    continue;
                };
                let key = WalletOutpointKey::new(input.spent_outpoint);
                if let Some(&(lock_hash, value_zat)) = created_in_block.get(&key) {
                    tx_touched.insert(lock_hash);
                    if value_zat > 0 {
                        balance_addresses.insert(lock_hash);
                    }
                } else if let CachedRowState::Present(encoded) = self.cached_row_state(
                    WalletProjectionRowFamily::TransparentUnspentOutput,
                    key.as_bytes(),
                ) && let Ok(output) =
                    StoredWalletUnspentOutput::decode_value(key, encoded)
                {
                    let lock_hash = output.lock_hash();
                    addr_unspent_keys.insert(WalletAddressUnspentOutputKey::from_parts(
                        lock_hash,
                        output.created_at.block_height,
                        output.outpoint,
                    ));
                    if output.value_zat > 0 {
                        balance_addresses.insert(lock_hash);
                    }
                    tx_touched.insert(lock_hash);
                }
            }
            let txid = transaction.public_facts.transaction_id;
            for output in &transaction.transparent_outputs {
                let outpoint = TransparentOutPoint::new(txid, output.output_index);
                let key = WalletOutpointKey::new(outpoint);
                let lock_hash = output.lock.lock_hash();
                created_in_block.insert(key, (lock_hash, output.value_zat));
                addr_unspent_keys.insert(WalletAddressUnspentOutputKey::from_parts(
                    lock_hash, height, outpoint,
                ));
                if output.value_zat > 0 {
                    balance_addresses.insert(lock_hash);
                }
                tx_touched.insert(lock_hash);
            }
            for lock_hash in tx_touched {
                addr_tx_keys.insert(WalletAddressTransactionKey::new(
                    lock_hash,
                    height,
                    tx_index_in_block,
                ));
            }
        }
    }

    fn prefetch_collected_address_sets(
        &mut self,
        addr_unspent_keys: BTreeSet<WalletAddressUnspentOutputKey>,
        balance_addresses: BTreeSet<TransparentLockHash>,
        addr_tx_keys: BTreeSet<WalletAddressTransactionKey>,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        let addr_unspent: Vec<_> = addr_unspent_keys
            .into_iter()
            .filter(|key| {
                !self.has_cached_row(
                    WalletProjectionRowFamily::TransparentUnspentOutputByAddress,
                    key.as_bytes(),
                )
            })
            .collect();
        self.prefetch_unspent_outputs_by_address(&addr_unspent)?;

        let balances: Vec<_> = balance_addresses
            .into_iter()
            .filter(|addr| {
                !self.has_cached_row(
                    WalletProjectionRowFamily::TransparentAddressBalance,
                    &addr.as_bytes(),
                )
            })
            .collect();
        self.prefetch_address_balances(&balances)?;

        let addr_txs: Vec<_> = addr_tx_keys
            .into_iter()
            .filter(|key| {
                !self.has_cached_row(
                    WalletProjectionRowFamily::TransparentAddressTransaction,
                    key.as_bytes(),
                )
            })
            .collect();
        self.prefetch_address_transactions(&addr_txs)
    }

    fn prefetch_rollback_undo_reads(
        &mut self,
        undo: &WalletReorgUndo,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        if !self.remember_durable_reads || !self.store.prefers_batched_reads() {
            return Ok(());
        }
        let estimated_bytes = u64::try_from(
            undo.address_transaction_keys
                .len()
                .saturating_mul(80)
                .saturating_add(undo.created_outpoints.len().saturating_mul(240))
                .saturating_add(undo.displaced_outputs.len().saturating_mul(240)),
        )
        .unwrap_or(u64::MAX);
        if self.logical_bytes.unused_bytes() / 2 < estimated_bytes {
            return Ok(());
        }
        let addr_txs: Vec<_> = undo
            .address_transaction_keys
            .iter()
            .copied()
            .filter(|key| {
                !self.has_cached_row(
                    WalletProjectionRowFamily::TransparentAddressTransaction,
                    key.as_bytes(),
                )
            })
            .collect();
        self.prefetch_address_transactions(&addr_txs)?;

        let mut outpoints = BTreeSet::new();
        for &key in &undo.created_outpoints {
            outpoints.insert(key);
        }
        for output in &undo.displaced_outputs {
            outpoints.insert(WalletOutpointKey::new(output.outpoint));
        }
        let unspent_keys: Vec<_> = outpoints
            .iter()
            .copied()
            .filter(|key| {
                !self.has_cached_row(
                    WalletProjectionRowFamily::TransparentUnspentOutput,
                    key.as_bytes(),
                )
            })
            .collect();
        self.prefetch_unspent_outputs(&unspent_keys)?;
        let spent_keys: Vec<_> = outpoints
            .iter()
            .copied()
            .filter(|key| {
                !self.has_cached_row(
                    WalletProjectionRowFamily::TransparentSpentOutput,
                    key.as_bytes(),
                )
            })
            .collect();
        self.prefetch_spent_outputs(&spent_keys)?;

        self.prefetch_rollback_address_sets(undo)
    }

    fn prefetch_rollback_address_sets(
        &mut self,
        undo: &WalletReorgUndo,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        let mut addr_unspent_keys = BTreeSet::new();
        let mut balance_addresses = BTreeSet::new();
        for &key in &undo.created_outpoints {
            if let CachedRowState::Present(encoded) = self.cached_row_state(
                WalletProjectionRowFamily::TransparentUnspentOutput,
                key.as_bytes(),
            ) && let Ok(output) = StoredWalletUnspentOutput::decode_value(key, encoded)
            {
                let lock_hash = output.lock_hash();
                addr_unspent_keys.insert(WalletAddressUnspentOutputKey::from_parts(
                    lock_hash,
                    output.created_at.block_height,
                    output.outpoint,
                ));
                if output.value_zat > 0 {
                    balance_addresses.insert(lock_hash);
                }
            }
        }
        for output in &undo.displaced_outputs {
            if output.value_zat > 0 {
                balance_addresses.insert(output.lock_hash());
            }
        }
        self.prefetch_collected_address_sets(addr_unspent_keys, balance_addresses, BTreeSet::new())
    }

    fn prefetch_unspent_outputs(
        &mut self,
        keys: &[WalletOutpointKey],
    ) -> Result<(), WalletTransitionError<S::Error>> {
        if keys.is_empty() {
            return Ok(());
        }
        let fetched = self
            .store
            .read_unspent_outputs(keys)
            .map_err(WalletTransitionError::Store)?;
        if fetched.len() != keys.len() {
            return Err(WalletTransitionError::Rejected {
                reason: "wallet store returned mismatched unspent output batch length",
            });
        }
        self.count_batched_point_reads(keys.len());
        for (key, maybe_output) in keys.iter().zip(fetched) {
            let encoded = maybe_output
                .as_ref()
                .map(StoredWalletUnspentOutput::encode_value)
                .transpose()?;
            self.remember_prefetched_row(
                WalletProjectionRowFamily::TransparentUnspentOutput,
                key.as_bytes().to_vec(),
                encoded.as_deref(),
            )?;
        }
        Ok(())
    }

    fn prefetch_spent_outputs(
        &mut self,
        keys: &[WalletOutpointKey],
    ) -> Result<(), WalletTransitionError<S::Error>> {
        if keys.is_empty() {
            return Ok(());
        }
        let fetched = self
            .store
            .read_spent_outputs(keys)
            .map_err(WalletTransitionError::Store)?;
        if fetched.len() != keys.len() {
            return Err(WalletTransitionError::Rejected {
                reason: "wallet store returned mismatched spent output batch length",
            });
        }
        self.count_batched_point_reads(keys.len());
        for (key, maybe_spent) in keys.iter().zip(fetched) {
            let encoded = maybe_spent.map(|spent| spent.encode_value());
            self.remember_prefetched_row(
                WalletProjectionRowFamily::TransparentSpentOutput,
                key.as_bytes().to_vec(),
                encoded.as_deref(),
            )?;
        }
        Ok(())
    }

    fn prefetch_unspent_outputs_by_address(
        &mut self,
        keys: &[WalletAddressUnspentOutputKey],
    ) -> Result<(), WalletTransitionError<S::Error>> {
        if keys.is_empty() {
            return Ok(());
        }
        let fetched = self
            .store
            .read_unspent_outputs_by_address(keys)
            .map_err(WalletTransitionError::Store)?;
        if fetched.len() != keys.len() {
            return Err(WalletTransitionError::Rejected {
                reason: "wallet store returned mismatched address index batch length",
            });
        }
        self.count_batched_point_reads(keys.len());
        for (key, present) in keys.iter().zip(fetched) {
            self.remember_prefetched_row(
                WalletProjectionRowFamily::TransparentUnspentOutputByAddress,
                key.as_bytes().to_vec(),
                present.then_some(&[][..]),
            )?;
        }
        Ok(())
    }

    fn prefetch_address_balances(
        &mut self,
        addresses: &[TransparentLockHash],
    ) -> Result<(), WalletTransitionError<S::Error>> {
        if addresses.is_empty() {
            return Ok(());
        }
        let fetched = self
            .store
            .read_address_balances(addresses)
            .map_err(WalletTransitionError::Store)?;
        if fetched.len() != addresses.len() {
            return Err(WalletTransitionError::Rejected {
                reason: "wallet store returned mismatched address balance batch length",
            });
        }
        self.count_batched_point_reads(addresses.len());
        for (address, maybe_bal) in addresses.iter().zip(fetched) {
            let encoded = maybe_bal.map(WalletAddressBalance::encode_value);
            self.remember_prefetched_row(
                WalletProjectionRowFamily::TransparentAddressBalance,
                address.as_bytes().to_vec(),
                encoded.as_ref().map(<[u8; 8]>::as_slice),
            )?;
        }
        Ok(())
    }

    fn prefetch_address_transactions(
        &mut self,
        keys: &[WalletAddressTransactionKey],
    ) -> Result<(), WalletTransitionError<S::Error>> {
        if keys.is_empty() {
            return Ok(());
        }
        let fetched = self
            .store
            .read_address_transactions(keys)
            .map_err(WalletTransitionError::Store)?;
        if fetched.len() != keys.len() {
            return Err(WalletTransitionError::Rejected {
                reason: "wallet store returned mismatched address transaction batch length",
            });
        }
        self.count_batched_point_reads(keys.len());
        for (key, maybe_txid) in keys.iter().zip(fetched) {
            let encoded = maybe_txid.map(encode_internal_transaction_id);
            self.remember_prefetched_row(
                WalletProjectionRowFamily::TransparentAddressTransaction,
                key.as_bytes().to_vec(),
                encoded.as_ref().map(<[u8; 32]>::as_slice),
            )?;
        }
        Ok(())
    }

    fn undo_prefetch_budget(&self, estimated_row_bytes: u64) -> Option<(u64, usize)> {
        if !self.store.prefers_batched_reads() {
            return None;
        }
        let budget = self.logical_bytes.unused_bytes() / UNDO_PREFETCH_BUDGET_DIVISOR;
        let max_rows = adaptive_undo_window_fit(budget, estimated_row_bytes);
        (max_rows > 1).then_some((budget, max_rows))
    }

    fn prefetch_undo_rows_if_multi(
        &mut self,
        heights: &[BlockHeight],
    ) -> Result<Option<PrefetchedUndoMap>, WalletTransitionError<S::Error>> {
        let Some((prefetch_budget, _)) =
            self.undo_prefetch_budget(ESTIMATED_LOADED_UNDO_PREFETCH_BYTES)
        else {
            return Ok(None);
        };
        let missing: Vec<BlockHeight> = heights
            .iter()
            .copied()
            .filter(|height| {
                let key = height.value().to_be_bytes();
                !self
                    .overlay
                    .contains_key(&(WalletProjectionRowFamily::ReorgUndo, key.to_vec()))
            })
            .collect();
        if missing.len() <= 1 {
            return Ok(None);
        }

        let mut out = BTreeMap::new();
        let mut max_row_bytes = ESTIMATED_LOADED_UNDO_PREFETCH_BYTES;
        let mut retained_bytes = 0_u64;
        let mut cursor = 0_usize;
        let mut window_cap = INITIAL_UNDO_PREFETCH_WINDOW;

        while cursor < missing.len() {
            let remaining_missing = missing.len() - cursor;
            let remaining_budget = prefetch_budget.saturating_sub(retained_bytes);
            let budget_fit = adaptive_undo_window_fit(remaining_budget, max_row_bytes);
            if budget_fit == 0
                || (retained_bytes > 0 && (budget_fit <= 1 || remaining_missing <= 1))
            {
                break;
            }
            let batch_len = remaining_missing.min(window_cap).min(budget_fit);
            let batch = &missing[cursor..cursor + batch_len];
            let fetched = self
                .store
                .read_reorg_undos(batch)
                .map_err(WalletTransitionError::Store)?;
            if fetched.len() != batch.len() {
                return Err(WalletTransitionError::Rejected {
                    reason: "wallet store returned mismatched reorg undo batch length",
                });
            }
            self.count_batched_point_reads(batch.len());
            for (&height, maybe_undo) in batch.iter().zip(fetched) {
                match maybe_undo {
                    Some(undo) => {
                        let encoded = undo.encode_value()?;
                        let row_bytes = estimated_loaded_undo_bytes(&undo, &encoded);
                        max_row_bytes = max_row_bytes.max(row_bytes);
                        retained_bytes = retained_bytes.saturating_add(row_bytes);
                        self.durable_undo_decodes = self.durable_undo_decodes.saturating_add(1);
                        out.insert(height, Some((undo, encoded)));
                    }
                    None => {
                        out.insert(height, None);
                    }
                }
            }
            cursor += batch_len;
            if retained_bytes >= prefetch_budget {
                break;
            }
            window_cap = next_adaptive_undo_window(window_cap);
        }
        Ok(Some(out))
    }

    fn collect_unbuffered_undo_heights(
        &self,
        start: Option<BlockHeight>,
        max_span: u64,
        max_batch_len: usize,
    ) -> (Vec<BlockHeight>, u64, Option<BlockHeight>) {
        let mut batch_heights = Vec::new();
        let mut covered = 0_u64;
        let mut cursor = start;
        while covered < max_span && batch_heights.len() < max_batch_len {
            let Some(height) = cursor else {
                break;
            };
            covered = covered.saturating_add(1);
            let key = height.value().to_be_bytes();
            if !self
                .overlay
                .contains_key(&(WalletProjectionRowFamily::ReorgUndo, key.to_vec()))
            {
                batch_heights.push(height);
            }
            cursor = height.next();
        }
        (batch_heights, covered, cursor)
    }

    fn prefetch_undo_inspect_window(
        &mut self,
        start_height: BlockHeight,
        remaining: u64,
        max_row_bytes: &mut u64,
        lookahead: &mut BTreeMap<BlockHeight, Option<WalletReorgUndo>>,
    ) -> Result<u64, WalletTransitionError<S::Error>> {
        let Some((prefetch_budget, _)) = self.undo_prefetch_budget(*max_row_bytes) else {
            return Ok(remaining);
        };
        if remaining <= 1 {
            return Ok(remaining);
        }

        let mut retained_bytes = 0_u64;
        let mut covered = 0_u64;
        let mut cursor = Some(start_height);
        let mut window_cap = INITIAL_UNDO_PREFETCH_WINDOW;

        while covered < remaining {
            let remaining_budget = prefetch_budget.saturating_sub(retained_bytes);
            let budget_fit = adaptive_undo_window_fit(remaining_budget, *max_row_bytes);
            if budget_fit == 0 || (retained_bytes > 0 && budget_fit <= 1) {
                break;
            }
            let target_batch = window_cap.min(budget_fit);
            let (batch_heights, batch_covered, next_cursor) =
                self.collect_unbuffered_undo_heights(cursor, remaining - covered, target_batch);
            if batch_heights.is_empty() {
                covered = covered.saturating_add(batch_covered);
                break;
            }
            if batch_heights.len() == 1 {
                if retained_bytes == 0 {
                    return Ok(covered.saturating_add(batch_covered).max(1));
                }
                break;
            }
            let fetched = self
                .store
                .inspect_reorg_undos(&batch_heights)
                .map_err(WalletTransitionError::Store)?;
            if fetched.len() != batch_heights.len() {
                return Err(WalletTransitionError::Rejected {
                    reason: "wallet store returned mismatched inspect undo batch length",
                });
            }
            self.count_batched_point_reads(batch_heights.len());
            for (height, maybe_undo) in batch_heights.into_iter().zip(fetched) {
                match maybe_undo {
                    Some(undo) => {
                        let row_bytes = estimated_inspected_undo_bytes(&undo);
                        *max_row_bytes = (*max_row_bytes).max(row_bytes);
                        retained_bytes = retained_bytes.saturating_add(row_bytes);
                        lookahead.insert(height, Some(undo));
                    }
                    None => {
                        lookahead.insert(height, None);
                    }
                }
            }
            covered = covered.saturating_add(batch_covered);
            cursor = next_cursor;
            if retained_bytes >= prefetch_budget {
                break;
            }
            window_cap = next_adaptive_undo_window(window_cap);
        }
        Ok(covered.max(1))
    }
}

fn adaptive_undo_window_fit(remaining_budget: u64, row_bytes: u64) -> usize {
    let divisor = row_bytes.max(1);
    usize::try_from(remaining_budget / divisor).unwrap_or(usize::MAX)
}

fn next_adaptive_undo_window(current_cap: usize) -> usize {
    current_cap.saturating_mul(2).min(MAX_UNDO_PREFETCH_WINDOW)
}

fn estimated_inspected_undo_bytes(undo: &WalletReorgUndo) -> u64 {
    let struct_bytes = u64::try_from(size_of::<WalletReorgUndo>()).unwrap_or(u64::MAX);
    let created_bytes = u64::try_from(undo.created_outpoints.len())
        .unwrap_or(u64::MAX)
        .saturating_mul(OUTPOINT_KEY_BYTES);
    let displaced_item_fixed =
        u64::try_from(size_of::<StoredWalletUnspentOutput>()).unwrap_or(u64::MAX);
    let displaced_bytes = undo.displaced_outputs.iter().fold(0_u64, |acc, output| {
        let script_bytes =
            u64::try_from(output.lock.script_pub_key().map_or(0, <[u8]>::len)).unwrap_or(u64::MAX);
        acc.saturating_add(displaced_item_fixed)
            .saturating_add(script_bytes)
    });
    let addr_tx_bytes = u64::try_from(undo.address_transaction_keys.len())
        .unwrap_or(u64::MAX)
        .saturating_mul(ADDRESS_TRANSACTION_KEY_BYTES);
    struct_bytes
        .saturating_add(created_bytes)
        .saturating_add(displaced_bytes)
        .saturating_add(addr_tx_bytes)
}

fn estimated_loaded_undo_bytes(undo: &WalletReorgUndo, encoded: &[u8]) -> u64 {
    let encoded_bytes = u64::try_from(encoded.len()).unwrap_or(u64::MAX);
    estimated_inspected_undo_bytes(undo)
        .saturating_add(BLOCK_HEIGHT_KEY_BYTES)
        .saturating_add(encoded_bytes)
}

fn collect_block_outpoints(
    facts: &CanonicalBlockFacts,
) -> (BTreeSet<WalletOutpointKey>, BTreeSet<WalletOutpointKey>) {
    let mut spent_set = BTreeSet::new();
    let mut created_set = BTreeSet::new();
    for transaction in &facts.transactions {
        for (_, input) in spending_inputs(transaction).flatten() {
            spent_set.insert(WalletOutpointKey::new(input.spent_outpoint));
        }
        let txid = transaction.public_facts.transaction_id;
        for output in &transaction.transparent_outputs {
            created_set.insert(WalletOutpointKey::new(TransparentOutPoint::new(
                txid,
                output.output_index,
            )));
        }
    }
    (spent_set, created_set)
}

/// Address-family keys that one prefetch reads in a batch per family.
#[derive(Default)]
struct AddressPrefetchKeys {
    unspent_by_address: BTreeSet<WalletAddressUnspentOutputKey>,
    balance_addresses: BTreeSet<TransparentLockHash>,
    address_transactions: BTreeSet<WalletAddressTransactionKey>,
}

enum CachedRowState<'a> {
    Uncached,
    Absent,
    Present(&'a [u8]),
}

type LoadedUndoRow = (WalletReorgUndo, Vec<u8>);

/// One stored unspent output with the exact bytes it was decoded from.
type ObservedUnspentOutput = (StoredWalletUnspentOutput, Vec<u8>);

/// Outcome of reading an unspent output while keeping its stored bytes.
type UnspentRead<E> = Result<Option<ObservedUnspentOutput>, WalletTransitionError<E>>;

struct BlockUndoAccumulator {
    retains_undo: bool,
    staged_block_undo_bytes: u64,
    created_outpoints: Vec<WalletOutpointKey>,
    created_outpoint_keys: BTreeSet<WalletOutpointKey>,
    displaced_outputs: Vec<StoredWalletUnspentOutput>,
    address_transaction_keys: Vec<WalletAddressTransactionKey>,
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use super::*;

    struct DummyRead {
        control: WalletStoreControlRecord,
    }

    impl WalletTransitionRead for DummyRead {
        type Error = Infallible;

        fn read_unspent_output(
            &self,
            _key: WalletOutpointKey,
        ) -> Result<Option<StoredWalletUnspentOutput>, Self::Error> {
            Ok(None)
        }

        fn read_unspent_output_by_address(
            &self,
            _key: WalletAddressUnspentOutputKey,
        ) -> Result<bool, Self::Error> {
            Ok(false)
        }

        fn read_spent_output(
            &self,
            _key: WalletOutpointKey,
        ) -> Result<Option<StoredWalletSpentOutput>, Self::Error> {
            Ok(None)
        }

        fn read_address_transaction(
            &self,
            _key: WalletAddressTransactionKey,
        ) -> Result<Option<zinder_core::TransactionId>, Self::Error> {
            Ok(None)
        }

        fn read_address_balance(
            &self,
            _address: TransparentLockHash,
        ) -> Result<Option<WalletAddressBalance>, Self::Error> {
            Ok(None)
        }

        fn read_reorg_undo(
            &self,
            _height: BlockHeight,
        ) -> Result<Option<WalletReorgUndo>, Self::Error> {
            Ok(None)
        }

        fn reorg_undo_logical_bytes(&self) -> Result<u64, Self::Error> {
            Ok(0)
        }

        fn read_block_hash(
            &self,
            _height: BlockHeight,
        ) -> Result<Option<WalletBlockHash>, Self::Error> {
            Ok(None)
        }

        fn read_control(&self) -> Result<WalletStoreControlRecord, Self::Error> {
            Ok(self.control.clone())
        }
    }

    fn sample_ready_control(
        tip: BlockId,
    ) -> Result<
        (WalletStoreControlRecord, WalletProjectionReadyEvidence),
        WalletProjectionContractError,
    > {
        let mut digest_builder = WalletProjectionDigestBuilder::new();
        let row = WalletBlockHash::new(tip);
        digest_builder.append_row(
            WalletProjectionRowFamily::BlockHashByHeight,
            &row.encode_key(),
            &row.encode_value(),
        )?;
        let row_counts = digest_builder.row_counts();
        let (projection_accumulator, projection_digest) = digest_builder.finish_with_accumulator();
        let ready = WalletProjectionReadyEvidence {
            source_position: WalletProjectionSourcePosition::new(
                zinder_core::ChainEpochId::new(1),
                tip,
                1,
            ),
            source_sequence_digest:
                CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                    zinder_canonical_facts::CanonicalBlockFactsSequenceDigestVersion::CURRENT,
                    1,
                    [2; 32],
                ),
            settled_tip: tip,
            projection_digest,
            projection_accumulator,
            row_counts,
            utxo_summary: WalletUtxoSetSummary {
                utxo_count: 0,
                total_value_zat: 0,
                commitment: crate::TransparentUtxoSetCommitment::empty(),
            },
        };
        let control = WalletStoreControlRecord {
            network: Network::ZcashRegtest,
            supported_reorg_depth: 2,
            writer_generation: 1,
            build_state: WalletProjectionBuildState::Ready(ready.clone()),
        };
        Ok((control, ready))
    }

    #[test]
    fn planner_coalesces_repeated_puts_and_deletes() -> Result<(), Box<dyn std::error::Error>> {
        let tip = BlockId::new(BlockHeight::new(100), BlockHash::from_bytes([0xa0; 32]));
        let (control, ready) = sample_ready_control(tip)?;
        let store = DummyRead {
            control: control.clone(),
        };
        let limits =
            WalletTransitionPlanLimits::new(NonZeroU64::new(1024 * 1024).ok_or("nonzero limit")?);
        let mut plan_builder =
            WalletTransitionPlanner::from_ready_evidence(&store, &control, &ready, limits)?;

        let key_a = b"row_a";
        plan_builder.put_raw(
            WalletProjectionRowFamily::BlockHashByHeight,
            key_a,
            vec![1, 2],
        )?;
        plan_builder.put_raw(
            WalletProjectionRowFamily::BlockHashByHeight,
            key_a,
            vec![1, 2, 3, 4],
        )?;
        plan_builder.delete_raw(WalletProjectionRowFamily::BlockHashByHeight, b"row_b")?;
        plan_builder.put_raw(
            WalletProjectionRowFamily::BlockHashByHeight,
            b"row_b",
            vec![9],
        )?;
        plan_builder.put_raw(
            WalletProjectionRowFamily::BlockHashByHeight,
            b"row_c",
            vec![7, 8],
        )?;
        plan_builder.delete_raw(WalletProjectionRowFamily::BlockHashByHeight, b"row_c")?;

        let planned = plan_builder.finish(ready.source_position)?;
        let rows = planned.encoded_rows();
        assert_eq!(rows.len(), 3);
        assert_eq!(
            rows.get(&(WalletProjectionRowFamily::BlockHashByHeight, key_a.to_vec())),
            Some(&Some(vec![1, 2, 3, 4]))
        );
        assert_eq!(
            rows.get(&(
                WalletProjectionRowFamily::BlockHashByHeight,
                b"row_b".to_vec()
            )),
            Some(&Some(vec![9]))
        );
        assert_eq!(
            rows.get(&(
                WalletProjectionRowFamily::BlockHashByHeight,
                b"row_c".to_vec()
            )),
            Some(&None)
        );
        let expected_bytes = logical_entry_bytes::<Infallible>(key_a, Some(&[1, 2, 3, 4]))?
            + logical_entry_bytes::<Infallible>(b"row_b", Some(&[9]))?
            + logical_entry_bytes::<Infallible>(b"row_c", None)?;
        assert_eq!(
            planned.logical_bytes.accounted_bytes(),
            expected_bytes.saturating_mul(2)
        );
        Ok(())
    }

    struct UndoBudgetMockStore {
        control: WalletStoreControlRecord,
        undos: BTreeMap<BlockHeight, WalletReorgUndo>,
        block_hashes: BTreeMap<BlockHeight, WalletBlockHash>,
        prefers_batched: bool,
        batch_read_heights: std::cell::RefCell<Vec<Vec<BlockHeight>>>,
        batch_inspect_heights: std::cell::RefCell<Vec<Vec<BlockHeight>>>,
        single_inspect_heights: std::cell::RefCell<Vec<BlockHeight>>,
        single_encoded_undo_heights: std::cell::RefCell<Vec<BlockHeight>>,
    }

    impl UndoBudgetMockStore {
        fn new(
            control: WalletStoreControlRecord,
            undos: BTreeMap<BlockHeight, WalletReorgUndo>,
            block_hashes: BTreeMap<BlockHeight, WalletBlockHash>,
            prefers_batched: bool,
        ) -> Self {
            Self {
                control,
                undos,
                block_hashes,
                prefers_batched,
                batch_read_heights: std::cell::RefCell::new(Vec::new()),
                batch_inspect_heights: std::cell::RefCell::new(Vec::new()),
                single_inspect_heights: std::cell::RefCell::new(Vec::new()),
                single_encoded_undo_heights: std::cell::RefCell::new(Vec::new()),
            }
        }

        fn batch_read_lens(&self) -> Vec<usize> {
            self.batch_read_heights
                .borrow()
                .iter()
                .map(Vec::len)
                .collect()
        }

        fn batch_inspect_lens(&self) -> Vec<usize> {
            self.batch_inspect_heights
                .borrow()
                .iter()
                .map(Vec::len)
                .collect()
        }
    }

    impl WalletTransitionRead for UndoBudgetMockStore {
        type Error = Infallible;

        fn prefers_batched_reads(&self) -> bool {
            self.prefers_batched
        }

        fn read_unspent_output(
            &self,
            _key: WalletOutpointKey,
        ) -> Result<Option<StoredWalletUnspentOutput>, Self::Error> {
            Ok(None)
        }

        fn read_unspent_output_by_address(
            &self,
            _key: WalletAddressUnspentOutputKey,
        ) -> Result<bool, Self::Error> {
            Ok(false)
        }

        fn read_spent_output(
            &self,
            _key: WalletOutpointKey,
        ) -> Result<Option<StoredWalletSpentOutput>, Self::Error> {
            Ok(None)
        }

        fn read_address_transaction(
            &self,
            _key: WalletAddressTransactionKey,
        ) -> Result<Option<zinder_core::TransactionId>, Self::Error> {
            Ok(None)
        }

        fn read_address_balance(
            &self,
            _address: TransparentLockHash,
        ) -> Result<Option<WalletAddressBalance>, Self::Error> {
            Ok(None)
        }

        fn read_reorg_undo(
            &self,
            height: BlockHeight,
        ) -> Result<Option<WalletReorgUndo>, Self::Error> {
            Ok(self.undos.get(&height).cloned())
        }

        fn read_reorg_undos(
            &self,
            heights: &[BlockHeight],
        ) -> Result<Vec<Option<WalletReorgUndo>>, Self::Error> {
            self.batch_read_heights.borrow_mut().push(heights.to_vec());
            Ok(heights
                .iter()
                .map(|height| self.undos.get(height).cloned())
                .collect())
        }

        fn inspect_reorg_undo(
            &self,
            height: BlockHeight,
        ) -> Result<Option<WalletReorgUndo>, Self::Error> {
            self.single_inspect_heights.borrow_mut().push(height);
            Ok(self.undos.get(&height).cloned())
        }

        fn inspect_reorg_undos(
            &self,
            heights: &[BlockHeight],
        ) -> Result<Vec<Option<WalletReorgUndo>>, Self::Error> {
            self.batch_inspect_heights
                .borrow_mut()
                .push(heights.to_vec());
            Ok(heights
                .iter()
                .map(|height| self.undos.get(height).cloned())
                .collect())
        }

        fn read_encoded(
            &self,
            family: WalletProjectionRowFamily,
            key: &[u8],
        ) -> Result<Option<Vec<u8>>, WalletTransitionError<Self::Error>> {
            if family == WalletProjectionRowFamily::ReorgUndo
                && let Ok(bytes) = <[u8; 4]>::try_from(key)
            {
                self.single_encoded_undo_heights
                    .borrow_mut()
                    .push(BlockHeight::new(u32::from_be_bytes(bytes)));
            }
            crate::transition::store::read_encoded_via_typed_reads(self, family, key)
        }

        fn reorg_undo_logical_bytes(&self) -> Result<u64, Self::Error> {
            Ok(0)
        }

        fn read_block_hash(
            &self,
            height: BlockHeight,
        ) -> Result<Option<WalletBlockHash>, Self::Error> {
            Ok(self.block_hashes.get(&height).copied())
        }

        fn read_control(&self) -> Result<WalletStoreControlRecord, Self::Error> {
            Ok(self.control.clone())
        }
    }

    fn synth_block_hash(height: u32, tag: u8) -> BlockHash {
        let mut bytes = [tag; 32];
        bytes[..4].copy_from_slice(&height.to_le_bytes());
        BlockHash::from_bytes(bytes)
    }

    fn synth_seq_digest(
        prefix: CanonicalBlockFactsSequenceDigest,
        height: u32,
        tag: u8,
    ) -> Result<CanonicalBlockFactsSequenceDigest, Box<dyn std::error::Error>> {
        let mut digest_bytes = [tag; 32];
        digest_bytes[..4].copy_from_slice(&height.to_le_bytes());
        let block_digest = CanonicalBlockFactsDigest::from_reference_encoding(
            CanonicalBlockFactsDigestVersion::CURRENT,
            &digest_bytes,
        );
        Ok(extend_source_sequence_digest::<Infallible>(
            prefix,
            block_digest,
        )?)
    }

    type UndoSuffixFixture = (
        WalletStoreControlRecord,
        WalletProjectionReadyEvidence,
        BTreeMap<BlockHeight, WalletReorgUndo>,
        BTreeMap<BlockHeight, WalletBlockHash>,
    );

    fn synthetic_displaced_output(
        height: u32,
        settled_height: u32,
        script_len: usize,
    ) -> Result<StoredWalletUnspentOutput, Box<dyn std::error::Error>> {
        let mut tx_bytes = [0x33; 32];
        tx_bytes[..4].copy_from_slice(&height.to_le_bytes());
        let txid = zinder_core::TransactionId::from_bytes(tx_bytes);
        let outpoint = TransparentOutPoint::new(txid, 0);
        let lock = zinder_core::TransparentLock::script(vec![0x6a; script_len]);
        let position = WalletStoredTransactionPosition::new(
            txid,
            0,
            BlockHeight::new(settled_height.saturating_sub(1).max(1)),
        );
        Ok(StoredWalletUnspentOutput::new(
            outpoint, lock, 1_000, position,
        )?)
    }

    fn build_undo_suffix_fixture_with_script_len(
        settled_height: u32,
        tip_height: u32,
        script_len: usize,
    ) -> Result<UndoSuffixFixture, Box<dyn std::error::Error>> {
        let settled_tip = BlockId::new(
            BlockHeight::new(settled_height),
            synth_block_hash(settled_height, 0x10),
        );
        let mut acc = WalletProjectionDigestBuilder::new();
        let mut block_hashes = BTreeMap::new();
        let mut undos = BTreeMap::new();
        let mut seq = CanonicalBlockFactsSequenceDigestBuilder::new(
            zinder_canonical_facts::CanonicalBlockFactsSequenceDigestVersion::CURRENT,
        )
        .finish();
        seq = synth_seq_digest(seq, settled_height, 0x10)?;

        let settled_bh = WalletBlockHash::new(settled_tip);
        block_hashes.insert(settled_tip.height, settled_bh);
        acc.append_row(
            WalletProjectionRowFamily::BlockHashByHeight,
            &settled_bh.encode_key(),
            &settled_bh.encode_value(),
        )?;

        let mut prev_hash = settled_tip.hash;
        for h in (settled_height + 1)..=tip_height {
            let block = BlockId::new(BlockHeight::new(h), synth_block_hash(h, 0x10));
            let next_seq = synth_seq_digest(seq, h, 0x10)?;
            let bh = WalletBlockHash::new(block);
            acc.append_row(
                WalletProjectionRowFamily::BlockHashByHeight,
                &bh.encode_key(),
                &bh.encode_value(),
            )?;
            block_hashes.insert(block.height, bh);
            let undo = WalletReorgUndo {
                block,
                parent_hash: prev_hash,
                source_sequence_digest_before: seq,
                source_sequence_digest_after: next_seq,
                created_outpoints: Vec::new(),
                displaced_outputs: if script_len > 0 {
                    vec![synthetic_displaced_output(h, settled_height, script_len)?]
                } else {
                    Vec::new()
                },
                address_transaction_keys: Vec::new(),
            };
            acc.append_row(
                WalletProjectionRowFamily::ReorgUndo,
                &undo.encode_key(),
                &undo.encode_value()?,
            )?;
            undos.insert(block.height, undo);
            prev_hash = block.hash;
            seq = next_seq;
        }
        let tip = BlockId::new(
            BlockHeight::new(tip_height),
            synth_block_hash(tip_height, 0x10),
        );
        let (control, ready) = finish_undo_suffix_control(acc, settled_tip, tip, seq);
        Ok((control, ready, undos, block_hashes))
    }

    fn finish_undo_suffix_control(
        acc: WalletProjectionDigestBuilder,
        settled_tip: BlockId,
        tip: BlockId,
        seq: CanonicalBlockFactsSequenceDigest,
    ) -> (WalletStoreControlRecord, WalletProjectionReadyEvidence) {
        let row_counts = acc.row_counts();
        let (projection_accumulator, projection_digest) = acc.finish_with_accumulator();
        let ready = WalletProjectionReadyEvidence {
            source_position: WalletProjectionSourcePosition::new(
                zinder_core::ChainEpochId::new(1),
                tip,
                1,
            ),
            source_sequence_digest: seq,
            settled_tip,
            projection_digest,
            projection_accumulator,
            row_counts,
            utxo_summary: WalletUtxoSetSummary {
                utxo_count: 0,
                total_value_zat: 0,
                commitment: crate::TransparentUtxoSetCommitment::empty(),
            },
        };
        let control = WalletStoreControlRecord {
            network: Network::ZcashRegtest,
            supported_reorg_depth: tip
                .height
                .value()
                .saturating_sub(settled_tip.height.value())
                + 10,
            writer_generation: 1,
            build_state: WalletProjectionBuildState::Ready(ready.clone()),
        };
        (control, ready)
    }

    fn build_undo_suffix_fixture(
        settled_height: u32,
        tip_height: u32,
    ) -> Result<UndoSuffixFixture, Box<dyn std::error::Error>> {
        build_undo_suffix_fixture_with_script_len(settled_height, tip_height, 0)
    }

    fn assert_no_double_undo_reads(
        batches: &[Vec<BlockHeight>],
        singles: &[BlockHeight],
        expected_count: usize,
    ) {
        let mut seen = BTreeSet::new();
        let mut total = 0_usize;
        for batch in batches {
            for &height in batch {
                assert!(
                    seen.insert(height),
                    "double read of height {}",
                    height.value()
                );
                total = total.saturating_add(1);
            }
        }
        for &height in singles {
            assert!(
                seen.insert(height),
                "double read of height {}",
                height.value()
            );
            total = total.saturating_add(1);
        }
        assert_eq!(total, expected_count);
    }

    fn assert_plans_equivalent(left: &PlannedWalletTransition, right: &PlannedWalletTransition) {
        assert_eq!(left.encoded_rows, right.encoded_rows);
        assert_eq!(left.ready_evidence, right.ready_evidence);
        assert_eq!(
            left.logical_bytes.accounted_bytes(),
            right.logical_bytes.accounted_bytes()
        );
        assert_eq!(left.peak_undo_bytes, right.peak_undo_bytes);
        assert_eq!(left.overlay_undo_decodes, right.overlay_undo_decodes);
        assert_eq!(left.durable_undo_decodes, right.durable_undo_decodes);
    }

    #[test]
    fn undo_suffix_check_full_bounds_prefetch_and_preserves_results()
    -> Result<(), Box<dyn std::error::Error>> {
        let (control, ready, undos, block_hashes) = build_undo_suffix_fixture(100, 140)?;
        let run_with = |limit_bytes: u64, prefers_batched: bool, drop_height: Option<u32>| {
            let mut pruned_undos = undos.clone();
            if let Some(h) = drop_height {
                pruned_undos.remove(&BlockHeight::new(h));
            }
            let store = UndoBudgetMockStore::new(
                control.clone(),
                pruned_undos,
                block_hashes.clone(),
                prefers_batched,
            );
            let limits = WalletTransitionPlanLimits::new(
                NonZeroU64::new(limit_bytes).ok_or("nonzero limit")?,
            );
            let mut planner =
                WalletTransitionPlanner::from_ready_evidence(&store, &control, &ready, limits)?;
            let outcome = planner.require_publishable_undo_suffix(WalletUndoSuffixCheck::Full);
            let plan = outcome.map(|()| planner.finish(ready.source_position));
            Ok::<_, Box<dyn std::error::Error>>((
                plan,
                store.batch_inspect_lens(),
                store.single_inspect_heights.borrow().len(),
            ))
        };

        let (unbounded_res, unbounded_batches, _) = run_with(16 * 1024 * 1024, true, None)?;
        let unbounded_plan = unbounded_res??;
        assert_eq!(unbounded_batches, vec![4, 8, 16, 12]);

        // Small budget: 4096 / 4 = 1024 prefetch budget -> max 2 inspected rows per window.
        let (small_res, small_batches, small_singles) = run_with(4096, true, None)?;
        let small_plan = small_res??;
        assert_plans_equivalent(&small_plan, &unbounded_plan);
        assert!(small_batches.iter().all(|&len| len <= 2));
        assert!(small_batches.len() > 1);
        assert_eq!(small_singles, 0);

        // Tiny budget: 2048 / 4 = 512 prefetch budget -> max_rows = 1 -> single-row fallback only.
        let (tiny_res, tiny_batches, tiny_singles) = run_with(2048, true, None)?;
        let tiny_plan = tiny_res??;
        assert_plans_equivalent(&tiny_plan, &unbounded_plan);
        assert_eq!(tiny_batches, [] as [usize; 0]);
        assert_eq!(tiny_singles, 40);

        // RocksDB path (`prefers_batched_reads() == false`) never calls inspect_reorg_undos.
        let (rocks_res, rocks_batches, rocks_singles) = run_with(16 * 1024 * 1024, false, None)?;
        assert_plans_equivalent(&rocks_res??, &unbounded_plan);
        assert_eq!(rocks_batches, [] as [usize; 0]);
        assert_eq!(rocks_singles, 40);

        // Missing durable undo row fails identically regardless of budget.
        for budget in [16 * 1024 * 1024, 4096, 2048] {
            let (missing_res, _, _) = run_with(budget, true, Some(125))?;
            assert!(matches!(
                missing_res,
                Err(WalletTransitionError::Rejected {
                    reason: "planned wallet undo suffix has a missing durable record",
                })
            ));
        }
        Ok(())
    }

    #[test]
    fn prune_settled_small_budget_falls_back_without_false_rebuild_required()
    -> Result<(), Box<dyn std::error::Error>> {
        let (control, ready, undos, block_hashes) = build_undo_suffix_fixture(100, 120)?;
        let run_prune = |limit_bytes: u64, prefers_batched: bool, drop_height: Option<u32>| {
            let mut pruned_undos = undos.clone();
            if let Some(h) = drop_height {
                pruned_undos.remove(&BlockHeight::new(h));
            }
            let store = UndoBudgetMockStore::new(
                control.clone(),
                pruned_undos,
                block_hashes.clone(),
                prefers_batched,
            );
            let limits = WalletTransitionPlanLimits::new(
                NonZeroU64::new(limit_bytes).ok_or("nonzero limit")?,
            );
            let mut planner =
                WalletTransitionPlanner::from_ready_evidence(&store, &control, &ready, limits)?;
            let new_settled = BlockId::new(BlockHeight::new(115), synth_block_hash(115, 0x10));
            let res = planner
                .advance_settled_tip(new_settled)
                .map(|()| planner.finish(ready.source_position));
            Ok::<_, Box<dyn std::error::Error>>((
                res,
                store.batch_read_lens(),
                store.single_encoded_undo_heights.borrow().len(),
            ))
        };

        let (unbounded_res, unbounded_batches, unbounded_singles) =
            run_prune(16 * 1024 * 1024, true, None)?;
        let unbounded_plan = unbounded_res??;
        assert_eq!(unbounded_batches, vec![4, 8, 3]);
        assert_eq!(unbounded_singles, 0);

        // 4800 bytes limit -> after ~15*8 bytes overlay, unused ~4680 -> /4 = 1170 -> max_rows = 2.
        let (small_res, small_batches, small_singles) = run_prune(4800, true, None)?;
        let small_plan = small_res??;
        assert_plans_equivalent(&small_plan, &unbounded_plan);
        assert_eq!(small_batches, vec![2]);
        assert_eq!(small_singles, 13);

        // RocksDB path never calls read_reorg_undos.
        let (rocks_res, rocks_batches, rocks_singles) = run_prune(16 * 1024 * 1024, false, None)?;
        assert_plans_equivalent(&rocks_res??, &unbounded_plan);
        assert_eq!(rocks_batches, [] as [usize; 0]);
        assert_eq!(rocks_singles, 15);

        // Missing row past the prefetched prefix still yields RebuildRequired.
        let (missing_res, _, _) = run_prune(4800, true, Some(110))?;
        assert!(matches!(
            missing_res,
            Err(WalletTransitionError::RebuildRequired { .. })
        ));
        Ok(())
    }

    #[test]
    fn rollback_range_small_budget_falls_back_without_false_rebuild_required()
    -> Result<(), Box<dyn std::error::Error>> {
        let (control, ready, undos, block_hashes) = build_undo_suffix_fixture(100, 120)?;
        let run_rollback = |limit_bytes: u64, prefers_batched: bool, drop_height: Option<u32>| {
            let mut pruned_undos = undos.clone();
            if let Some(h) = drop_height {
                pruned_undos.remove(&BlockHeight::new(h));
            }
            let store = UndoBudgetMockStore::new(
                control.clone(),
                pruned_undos,
                block_hashes.clone(),
                prefers_batched,
            );
            let limits = WalletTransitionPlanLimits::new(
                NonZeroU64::new(limit_bytes).ok_or("nonzero limit")?,
            );
            let mut planner =
                WalletTransitionPlanner::from_ready_evidence(&store, &control, &ready, limits)?;
            let res = planner
                .rollback_range(BlockHeightRange::inclusive(
                    BlockHeight::new(111),
                    BlockHeight::new(120),
                ))
                .map(|()| planner.finish(ready.source_position));
            Ok::<_, Box<dyn std::error::Error>>((
                res,
                store.batch_read_lens(),
                store.single_encoded_undo_heights.borrow().len(),
            ))
        };
        let (rb_unbounded, rb_unbounded_batches, _) = run_rollback(16 * 1024 * 1024, true, None)?;
        let unbounded_plan = rb_unbounded??;
        let (rb_small, rb_small_batches, rb_small_singles) = run_rollback(4800, true, None)?;
        let (rb_rocks, rb_rocks_batches, rb_rocks_singles) =
            run_rollback(16 * 1024 * 1024, false, None)?;
        assert_plans_equivalent(&rb_small??, &unbounded_plan);
        assert_plans_equivalent(&rb_rocks??, &unbounded_plan);
        assert_eq!(rb_unbounded_batches, vec![4, 6]);
        assert_eq!(rb_small_batches, vec![2]);
        assert_eq!(rb_small_singles, 8);
        assert_eq!(rb_rocks_batches, [] as [usize; 0]);
        assert_eq!(rb_rocks_singles, 10);

        let (missing_res, _, _) = run_rollback(4800, true, Some(112))?;
        assert!(matches!(
            missing_res,
            Err(WalletTransitionError::RebuildRequired { .. })
        ));
        Ok(())
    }

    #[test]
    fn large_undo_rows_adapt_inspect_windows_without_double_reads()
    -> Result<(), Box<dyn std::error::Error>> {
        let script_len = 3_072;
        let (control, ready, undos, block_hashes) =
            build_undo_suffix_fixture_with_script_len(100, 116, script_len)?;
        let sample_undo = undos
            .get(&BlockHeight::new(101))
            .ok_or("sample undo row should exist")?;
        let inspected_row_bytes = estimated_inspected_undo_bytes(sample_undo);
        assert!(inspected_row_bytes > u64::try_from(script_len)?);
        assert!(inspected_row_bytes > ESTIMATED_INSPECTED_UNDO_PREFETCH_BYTES * 8);

        // Budget = 8192 (< 4 rows = ~13 KB). Window 1 loads 4 rows (one window),
        // learns the real script-aware row size, and shrinks subsequent windows to 2 rows.
        let inspect_limit = 32 * 1024;
        let inspect_budget = inspect_limit / UNDO_PREFETCH_BUDGET_DIVISOR;
        let store = UndoBudgetMockStore::new(control.clone(), undos.clone(), block_hashes, true);
        let limits =
            WalletTransitionPlanLimits::new(NonZeroU64::new(inspect_limit).ok_or("nonzero limit")?);
        let mut planner =
            WalletTransitionPlanner::from_ready_evidence(&store, &control, &ready, limits)?;
        planner.require_publishable_undo_suffix(WalletUndoSuffixCheck::Full)?;
        let _plan = planner.finish(ready.source_position)?;
        let inspect_batches = store.batch_inspect_heights.borrow().clone();
        let inspect_singles = store.single_inspect_heights.borrow().clone();
        assert_no_double_undo_reads(&inspect_batches, &inspect_singles, 16);
        let inspect_lens = store.batch_inspect_lens();
        assert_eq!(
            inspect_lens.first().copied(),
            Some(INITIAL_UNDO_PREFETCH_WINDOW)
        );
        assert!(inspect_lens.iter().skip(1).all(|&len| len <= 2));
        let max_window_bytes = inspect_batches
            .iter()
            .map(|batch| {
                batch
                    .iter()
                    .filter_map(|h| undos.get(h))
                    .map(estimated_inspected_undo_bytes)
                    .sum::<u64>()
            })
            .max()
            .unwrap_or(0);
        assert!(
            max_window_bytes
                <= inspect_budget + (INITIAL_UNDO_PREFETCH_WINDOW as u64) * inspected_row_bytes
        );
        Ok(())
    }

    #[test]
    fn large_undo_rows_adapt_loaded_windows_without_double_reads()
    -> Result<(), Box<dyn std::error::Error>> {
        let script_len = 3_072;
        let (control, ready, undos, block_hashes) =
            build_undo_suffix_fixture_with_script_len(100, 116, script_len)?;
        let sample_undo = undos
            .get(&BlockHeight::new(101))
            .ok_or("sample undo row should exist")?;
        let sample_encoded = sample_undo.encode_value()?;
        let loaded_row_bytes = estimated_loaded_undo_bytes(sample_undo, &sample_encoded);
        assert!(loaded_row_bytes > ESTIMATED_LOADED_UNDO_PREFETCH_BYTES * 10);

        // Budget ~ 40 KB. Window 1 fetches 4 rows, learns ~6.6 KB/row, Window 2 fetches 2 rows,
        // stops once the budget is reached without discarding, and falls back to single-row loads.
        let prune_limit = 160 * 1024;
        let store = UndoBudgetMockStore::new(control.clone(), undos.clone(), block_hashes, true);
        let limits =
            WalletTransitionPlanLimits::new(NonZeroU64::new(prune_limit).ok_or("nonzero limit")?);
        let mut planner =
            WalletTransitionPlanner::from_ready_evidence(&store, &control, &ready, limits)?;
        let prune_budget = planner.logical_bytes.unused_bytes() / UNDO_PREFETCH_BUDGET_DIVISOR;
        let new_settled = BlockId::new(BlockHeight::new(114), synth_block_hash(114, 0x10));
        planner.advance_settled_tip(new_settled)?;
        let _plan = planner.finish(ready.source_position)?;
        let prune_batches = store.batch_read_heights.borrow().clone();
        let prune_singles = store.single_encoded_undo_heights.borrow().clone();
        assert_no_double_undo_reads(&prune_batches, &prune_singles, 14);
        assert_eq!(store.batch_read_lens(), vec![4, 2]);
        assert_eq!(prune_singles.len(), 8);
        let total_retained_loaded_bytes: u64 = prune_batches
            .iter()
            .flatten()
            .filter_map(|h| {
                let undo = undos.get(h)?;
                let encoded = undo.encode_value().ok()?;
                Some(estimated_loaded_undo_bytes(undo, &encoded))
            })
            .sum();
        assert!(
            total_retained_loaded_bytes
                <= prune_budget + (INITIAL_UNDO_PREFETCH_WINDOW as u64) * loaded_row_bytes
        );
        Ok(())
    }
}
