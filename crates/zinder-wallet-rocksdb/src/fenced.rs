//! FENCED wallet stores: complete through one authenticated settled prefix.

use std::{
    fs,
    num::{NonZeroU32, NonZeroU64},
    path::{Path, PathBuf},
};

use zinder_core::{BlockHeight, BlockHeightRange, Network};
use zinder_store::{
    BoundedRocksDbOpen, CanonicalReplaySliceSource, MAX_CANONICAL_INCREMENTAL_REPLAY_BLOCKS,
    RocksDbOpenRole, RocksDbResourceBudget, open_bounded_rocksdb,
};
use zinder_wallet_projection::{
    WalletCanonicalSourceIdentity, WalletProjectionBuildState, WalletProjectionFencedEvidence,
    WalletProjectionReadyEvidence, WalletSettledFence, WalletStoreControlRecord,
};

use crate::{
    RocksDbWalletError, RocksDbWalletStore, WalletProjectionReplaySource,
    WalletReadyHandoffAuthority,
    build::{
        authenticated_settled_checkpoint, canonical_source_identity, settled_fence_from_checkpoint,
        validate_wallet_settled_fence,
    },
    ready_handoff::{READY_HANDOFF_RETENTION_MARGIN, WalletRetentionRenewal},
    store::{
        BlockHashChunkCache, decode_only_control, require_exact_column_families,
        validate_resource_budget, wallet_column_family_descriptors,
    },
    transition::{
        PreparedFencedPublication, plan_projection_advance, prepare_control_only,
        prepare_projection_advance, validate_transition_logical_byte_limit,
    },
};

/// One wallet primary whose rows project a settled canonical prefix.
///
/// The rows cover every retained block through [`Self::fence`], and that fence
/// lies at or below a canonical settled tip, so no reorg can change them. The
/// store does not cover the canonical tip: READY, following, and query opens
/// refuse it with [`RocksDbWalletError::StoreFenced`], and this handle exposes
/// no query methods.
pub struct RocksDbWalletFencedStore {
    bounded_open: BoundedRocksDbOpen,
    store_path: PathBuf,
    control: WalletStoreControlRecord,
    evidence: WalletProjectionFencedEvidence,
    /// Set when a publication's outcome is unknown, so this handle may lag disk.
    stale: bool,
}

impl RocksDbWalletFencedStore {
    pub(crate) const fn from_published(
        bounded_open: BoundedRocksDbOpen,
        store_path: PathBuf,
        control: WalletStoreControlRecord,
        evidence: WalletProjectionFencedEvidence,
    ) -> Self {
        Self {
            bounded_open,
            store_path,
            control,
            evidence,
            stale: false,
        }
    }

    /// Opens a FENCED store and verifies its recorded fence against `canonical_store`.
    ///
    /// The canonical store must still attest the exact block and sequence
    /// digest the wallet recorded at its fence height, derived from its
    /// persisted settled checkpoints. A canonical tip that advanced since the
    /// wallet was built passes. A rebuilt or replaced canonical history fails
    /// with [`RocksDbWalletError::SettledFenceMismatch`], and a view that has
    /// not settled through the fence fails with
    /// [`RocksDbWalletError::SettledFenceNotYetSettled`]; both leave the
    /// wallet unchanged. A BUILDING store fails with
    /// [`RocksDbWalletError::StoreNotReady`].
    ///
    /// The check reads only `canonical_store`. When that is a pinned
    /// secondary, it attests the fence against the pinned view, not against
    /// the current canonical writer. [`Self::advance_to_ready`] proves
    /// current-writer admission through its [`WalletReadyHandoffAuthority`]
    /// before it publishes READY.
    pub fn open<Source>(
        path: impl AsRef<Path>,
        expected_network: Network,
        resource_budget: RocksDbResourceBudget,
        canonical_store: &Source,
    ) -> Result<Self, RocksDbWalletError>
    where
        Source: WalletProjectionReplaySource + ?Sized,
    {
        validate_resource_budget(resource_budget)?;
        let path = path.as_ref();
        let store_path =
            fs::canonicalize(path).map_err(|source| RocksDbWalletError::PathUnavailable {
                path: path.to_path_buf(),
                source,
            })?;
        require_exact_column_families(&store_path)?;
        let bounded_open = open_bounded_rocksdb(
            RocksDbOpenRole::ExistingPrimary { path: &store_path },
            resource_budget,
            wallet_column_family_descriptors,
        )
        .map_err(|source| RocksDbWalletError::rocksdb("fenced open", source))?;
        let control = decode_only_control(&bounded_open)?;
        if control.network != expected_network {
            return Err(RocksDbWalletError::NetworkMismatch {
                expected: expected_network,
                observed: control.network,
            });
        }
        if matches!(control.build_state, WalletProjectionBuildState::Ready(_)) {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "wallet store is READY, not FENCED; open it for following",
            });
        }
        let WalletProjectionBuildState::Fenced(evidence) = &control.build_state else {
            return Err(RocksDbWalletError::StoreNotReady { path: store_path });
        };
        let evidence = evidence.clone();
        validate_wallet_settled_fence(canonical_store, control.network, evidence.fence)?;
        Ok(Self {
            bounded_open,
            store_path,
            control,
            evidence,
            stale: false,
        })
    }

    /// Returns the settled canonical prefix the rows project.
    #[must_use]
    pub const fn fence(&self) -> WalletSettledFence {
        self.evidence.fence
    }

    /// Returns the persisted FENCED evidence.
    #[must_use]
    pub const fn fenced_evidence(&self) -> &WalletProjectionFencedEvidence {
        &self.evidence
    }

    /// Returns the store's immutable network.
    #[must_use]
    pub const fn network(&self) -> Network {
        self.control.network
    }

    /// Returns the reorg depth the store retains undo for once it becomes READY.
    #[must_use]
    pub const fn supported_reorg_depth(&self) -> u32 {
        self.control.supported_reorg_depth
    }

    /// Returns the canonical path of the store.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.store_path
    }
}

/// Bounds for advancing a FENCED store.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WalletFenceAdvanceOptions {
    /// Logical bytes one atomic transition may hold, under the same rule as
    /// following transitions. At most
    /// [`crate::MAX_WALLET_PROJECTION_TRANSITION_LOGICAL_BYTES`].
    pub max_transition_logical_bytes: NonZeroU64,
    /// Most blocks one atomic transition applies. At most 4,096.
    pub max_transition_blocks: NonZeroU32,
}

impl WalletFenceAdvanceOptions {
    /// Logical-byte limit for a transition that writes only the control record.
    const DEFAULT_TRANSITION_LOGICAL_BYTES: NonZeroU64 =
        match NonZeroU64::new(crate::MAX_WALLET_PROJECTION_TRANSITION_LOGICAL_BYTES) {
            Some(bytes) => bytes,
            None => NonZeroU64::MIN,
        };

    /// Applies up to 4,096 blocks per atomic transition within `max_transition_logical_bytes`.
    #[must_use]
    pub const fn new(max_transition_logical_bytes: NonZeroU64) -> Self {
        Self {
            max_transition_logical_bytes,
            max_transition_blocks: match NonZeroU32::new(MAX_CANONICAL_INCREMENTAL_REPLAY_BLOCKS) {
                Some(blocks) => blocks,
                None => NonZeroU32::MIN,
            },
        }
    }
}

impl RocksDbWalletFencedStore {
    /// Advances the store to the settled fence at `target_height`.
    ///
    /// Each step applies at most [`WalletFenceAdvanceOptions::max_transition_blocks`]
    /// blocks in one atomic write that also records the fence it reaches, so
    /// a crash leaves the store FENCED at the last completed step. A step
    /// that would exceed the logical-byte limit is retried with half as many
    /// blocks. Returns the fence the store reached, which is `target_height`
    /// unless it already lay below the current fence.
    pub fn advance_to_settled_fence<Source>(
        &mut self,
        canonical_store: &Source,
        target_height: BlockHeight,
        options: WalletFenceAdvanceOptions,
    ) -> Result<WalletSettledFence, RocksDbWalletError>
    where
        Source: WalletProjectionReplaySource + ?Sized,
    {
        self.require_current()?;
        while self.fence().through().height < target_height {
            self.advance_settled_step(canonical_store, target_height, options)?;
        }
        Ok(self.fence())
    }

    /// Applies one atomic transition toward the settled fence at `target_height`.
    ///
    /// `target_height` must be at or below the canonical settled tip; a target
    /// above it fails with [`RocksDbWalletError::AdvanceTargetNotSettled`]
    /// before any step is written. The canonical store must still attest the
    /// current fence, and it must attest the fence the step reaches before
    /// the step is written. Returns the fence the store reached. A target at
    /// or below the current fence leaves the store unchanged.
    pub fn advance_settled_step<Source>(
        &mut self,
        canonical_store: &Source,
        target_height: BlockHeight,
        options: WalletFenceAdvanceOptions,
    ) -> Result<WalletSettledFence, RocksDbWalletError>
    where
        Source: WalletProjectionReplaySource + ?Sized,
    {
        self.require_current()?;
        let current = self.fence();
        if target_height <= current.through().height {
            return Ok(current);
        }
        let canonical_settled_height = canonical_store
            .wallet_projection_ready_evidence()
            .sequence_checkpoint
            .through()
            .height;
        if target_height > canonical_settled_height {
            return Err(RocksDbWalletError::AdvanceTargetNotSettled {
                target_height: target_height.value(),
                canonical_settled_height: canonical_settled_height.value(),
            });
        }
        authenticated_settled_checkpoint(canonical_store, self.control.network, current)?;
        let mut step_blocks = target_height
            .value()
            .saturating_sub(current.through().height.value())
            .min(max_transition_blocks(options));
        loop {
            match self.try_settled_step(canonical_store, step_blocks, options) {
                Err(RocksDbWalletError::TransitionLogicalByteLimit { .. }) if step_blocks > 1 => {
                    step_blocks /= 2;
                }
                outcome => return outcome,
            }
        }
    }

    fn try_settled_step<Source>(
        &mut self,
        canonical_store: &Source,
        step_blocks: u32,
        options: WalletFenceAdvanceOptions,
    ) -> Result<WalletSettledFence, RocksDbWalletError>
    where
        Source: WalletProjectionReplaySource + ?Sized,
    {
        let current = self.fence().through();
        let first =
            current
                .height
                .next()
                .ok_or(RocksDbWalletError::ProjectionTransitionRejected {
                    reason: "wallet fence cannot advance beyond the height domain",
                })?;
        let end = BlockHeight::new(current.height.value().saturating_add(step_blocks));
        let checkpoint = canonical_store
            .wallet_projection_settled_prefix(end)
            .map_err(|source| RocksDbWalletError::CanonicalReplay { source })?;
        let range = BlockHeightRange::inclusive(first, end);
        let planned = plan_projection_advance(
            (&self.bounded_open, &self.control),
            &self.evidence,
            options.max_transition_logical_bytes,
            (
                range,
                canonical_slice(canonical_store)?
                    .scan_slice(range)
                    .map_err(|source| RocksDbWalletError::CanonicalReplay { source })?,
            ),
            checkpoint.through(),
        )?;
        if planned.tip != checkpoint.through()
            || planned.source_sequence_digest != checkpoint.sequence_digest()
        {
            return Err(RocksDbWalletError::CanonicalSourceFenceMismatch {
                reason: "advanced wallet prefix differs from the authenticated settled fence",
            });
        }
        let evidence = WalletProjectionFencedEvidence {
            fence: settled_fence_from_checkpoint(checkpoint),
            projection_digest: planned.projection_digest,
            projection_accumulator: planned.projection_accumulator.clone(),
            row_counts: planned.row_counts,
            utxo_summary: planned.utxo_summary.clone(),
        };
        let next_control =
            self.next_control(WalletProjectionBuildState::Fenced(evidence.clone()))?;
        let published =
            prepare_projection_advance(&self.bounded_open, &self.control, planned, &next_control)
                .and_then(PreparedFencedPublication::write);
        self.mark_stale_on_unconfirmed(published)?;
        self.control = next_control;
        self.evidence = evidence;
        Ok(self.fence())
    }

    /// Advances through the canonical store's READY fence and publishes READY.
    ///
    /// The rows come from `canonical_store`, which may be a secondary pinned
    /// at an older fence; the published READY evidence names that view's
    /// epoch, tip, event, and sequence digest. `authority` speaks for the
    /// current canonical writer, and the handoff runs in this order:
    ///
    /// 1. The writer reports its effective reorg window. The READY write
    ///    records the deeper of that window and the store's depth as the
    ///    wallet's undo depth, so the next append after READY fits the undo
    ///    suffix. Nothing records the new depth before the READY write.
    /// 2. The writer retains the view's event before any step is written.
    /// 3. The store advances to the view's settled tip in settled steps, and
    ///    the retention is renewed after each one.
    /// 4. The final transition for the unsettled blocks through the view's
    ///    visible tip is planned and assembled, and the control record is
    ///    read. Then the writer must admit the view's event and retain it for
    ///    at least [`crate::READY_HANDOFF_RETENTION_MARGIN`] past the
    ///    lease-clock reading taken after its renewal returns, and the
    ///    synchronous READY write follows.
    /// 5. After the write, the retention is renewed once more. The renewal
    ///    must succeed and its lease-clock reading, taken after it returns,
    ///    must precede the expiry that admission returned, which proves the
    ///    writer retained the event across the write.
    ///
    /// The call ends in one of four outcomes:
    ///
    /// - **READY.** The returned store follows canonical events from the
    ///   view's event, whose retention `authority` still holds.
    /// - **Refused before the READY write.** Any error other than the two
    ///   below. The store is FENCED at the last completed step with the undo
    ///   depth it had before the call, and a retry starts from that fence.
    /// - [`RocksDbWalletError::PublicationUnconfirmed`]. A write or its
    ///   readback failed, so the store may hold the new state. Reopen it and
    ///   inspect its control record before retrying.
    /// - [`RocksDbWalletError::ReadyHandoffRetentionLapsed`]. The store is
    ///   READY on disk, but retention across the write is not proven.
    ///   Following resumes from the event while the writer still retains it;
    ///   otherwise the projector stops with `WalletRebuildRequired`, and the
    ///   operator rebuilds the wallet. A process paused between admission and
    ///   the write for longer than the retention margin ends here, because no
    ///   clock check can detect the pause before the write.
    ///
    /// Both limits in `options` bind every transition, including the final
    /// one and a READY publication that writes only the control record; an
    /// invalid limit is refused before any write. A canonical unsettled
    /// suffix longer than [`WalletFenceAdvanceOptions::max_transition_blocks`]
    /// fails with [`RocksDbWalletError::ReadyHandoffExceedsTransitionBlocks`],
    /// and one deeper than the undo depth the READY write would record fails
    /// with [`RocksDbWalletError::ReadyHandoffExceedsUndoDepth`], both before
    /// any step is written.
    pub fn advance_to_ready<Source, Authority>(
        mut self,
        canonical_store: &Source,
        options: WalletFenceAdvanceOptions,
        authority: &mut Authority,
    ) -> Result<RocksDbWalletStore, RocksDbWalletError>
    where
        Source: WalletProjectionReplaySource + ?Sized,
        Authority: WalletReadyHandoffAuthority + ?Sized,
    {
        self.require_current()?;
        validate_transition_logical_byte_limit(options.max_transition_logical_bytes)?;
        let canonical_ready = canonical_store.wallet_projection_ready_evidence();
        let source = canonical_source_identity(&canonical_ready);
        let settled_tip = source.settled_tip();
        let unsettled_blocks = source
            .source_position()
            .tip
            .height
            .value()
            .saturating_sub(settled_tip.height.value());
        if unsettled_blocks > max_transition_blocks(options) {
            return Err(RocksDbWalletError::ReadyHandoffExceedsTransitionBlocks {
                unsettled_blocks,
                max_transition_blocks: max_transition_blocks(options),
            });
        }
        let ready_depth = authority
            .reorg_window_blocks()?
            .max(self.control.supported_reorg_depth);
        if unsettled_blocks > ready_depth {
            return Err(RocksDbWalletError::ReadyHandoffExceedsUndoDepth {
                unsettled_blocks,
                supported_reorg_depth: ready_depth,
            });
        }
        let network = self.control.network;
        authority.retain_event(network, source)?;
        while self.fence().through().height < settled_tip.height {
            self.advance_settled_step(canonical_store, settled_tip.height, options)?;
            authority.renew_retention()?;
        }
        authenticated_settled_checkpoint(canonical_store, network, self.fence())?;
        if self.fence().through() != settled_tip {
            return Err(RocksDbWalletError::CanonicalSourceFenceMismatch {
                reason: "wallet fence differs from the canonical settled tip",
            });
        }
        let (ready_evidence, admitted) =
            self.publish_ready(canonical_store, (source, ready_depth), options, authority)?;
        confirm_retention_across_write(authority, admitted)?;
        let block_hash_cache = BlockHashChunkCache::for_bounded_open(&self.bounded_open);
        Ok(RocksDbWalletStore {
            bounded_open: self.bounded_open,
            control: self.control,
            ready_evidence,
            block_hash_cache,
            verified_undo_suffix_generation: None,
            last_transition_footprint: None,
        })
    }

    /// Writes READY evidence for `source`, with undo depth `ready_depth`, on
    /// top of a store fenced at its settled tip.
    ///
    /// Returns the evidence and the renewal that admitted the write.
    fn publish_ready<Source, Authority>(
        &mut self,
        canonical_store: &Source,
        (source, ready_depth): (WalletCanonicalSourceIdentity, u32),
        options: WalletFenceAdvanceOptions,
        authority: &mut Authority,
    ) -> Result<(WalletProjectionReadyEvidence, WalletRetentionRenewal), RocksDbWalletError>
    where
        Source: WalletProjectionReplaySource + ?Sized,
        Authority: WalletReadyHandoffAuthority + ?Sized,
    {
        let network = self.control.network;
        let settled_tip = source.settled_tip();
        let visible_tip = source.source_position().tip;
        let Some(first_unsettled) = settled_tip
            .height
            .next()
            .filter(|height| *height <= visible_tip.height)
        else {
            return self.publish_ready_without_rows((source, ready_depth), options, authority);
        };
        let range = BlockHeightRange::inclusive(first_unsettled, visible_tip.height);
        // The final transition plans its undo rows against the READY depth.
        let ready_control = WalletStoreControlRecord {
            supported_reorg_depth: ready_depth,
            ..self.control.clone()
        };
        let planned = plan_projection_advance(
            (&self.bounded_open, &ready_control),
            &self.evidence,
            options.max_transition_logical_bytes,
            (
                range,
                canonical_slice(canonical_store)?
                    .scan_slice(range)
                    .map_err(|source| RocksDbWalletError::CanonicalReplay { source })?,
            ),
            settled_tip,
        )?;
        if planned.tip != visible_tip
            || planned.source_sequence_digest != source.source_sequence_digest()
        {
            return Err(RocksDbWalletError::CanonicalSourceFenceMismatch {
                reason: "advanced wallet replay differs from the canonical READY fence",
            });
        }
        let ready_evidence = WalletProjectionReadyEvidence {
            source_position: source.source_position(),
            source_sequence_digest: planned.source_sequence_digest,
            settled_tip: planned.settled_tip,
            projection_digest: planned.projection_digest,
            projection_accumulator: planned.projection_accumulator.clone(),
            row_counts: planned.row_counts,
            utxo_summary: planned.utxo_summary.clone(),
        };
        let next_control = WalletStoreControlRecord {
            supported_reorg_depth: ready_depth,
            ..self.next_control(WalletProjectionBuildState::Ready(ready_evidence.clone()))?
        };
        let admitted = admit_and_write(
            prepare_projection_advance(&self.bounded_open, &self.control, planned, &next_control)?,
            authority,
            network,
            source,
        );
        let admitted = self.mark_stale_on_unconfirmed(admitted)?;
        self.control = next_control;
        Ok((ready_evidence, admitted))
    }

    /// Writes READY evidence for a source whose visible tip is its settled
    /// tip, which replaces only the control record.
    fn publish_ready_without_rows<Authority>(
        &mut self,
        (source, ready_depth): (WalletCanonicalSourceIdentity, u32),
        options: WalletFenceAdvanceOptions,
        authority: &mut Authority,
    ) -> Result<(WalletProjectionReadyEvidence, WalletRetentionRenewal), RocksDbWalletError>
    where
        Authority: WalletReadyHandoffAuthority + ?Sized,
    {
        let settled_tip = source.settled_tip();
        if self.evidence.fence.sequence_digest() != source.source_sequence_digest()
            || source.source_position().tip != settled_tip
        {
            return Err(RocksDbWalletError::CanonicalSourceFenceMismatch {
                reason: "wallet fence differs from the canonical READY fence",
            });
        }
        let ready_evidence = WalletProjectionReadyEvidence {
            source_position: source.source_position(),
            source_sequence_digest: source.source_sequence_digest(),
            settled_tip,
            projection_digest: self.evidence.projection_digest,
            projection_accumulator: self.evidence.projection_accumulator.clone(),
            row_counts: self.evidence.row_counts,
            utxo_summary: self.evidence.utxo_summary.clone(),
        };
        let next_control = WalletStoreControlRecord {
            supported_reorg_depth: ready_depth,
            ..self.next_control(WalletProjectionBuildState::Ready(ready_evidence.clone()))?
        };
        let admitted = admit_and_write(
            prepare_control_only(
                &self.bounded_open,
                &self.control,
                &next_control,
                options.max_transition_logical_bytes,
            )?,
            authority,
            self.control.network,
            source,
        );
        let admitted = self.mark_stale_on_unconfirmed(admitted)?;
        self.control = next_control;
        Ok((ready_evidence, admitted))
    }

    /// Raises the undo depth the store retains once it becomes READY.
    ///
    /// A FENCED store holds no undo rows, so it can adopt any deeper canonical
    /// reorg window. Lowering the depth is refused, as for a READY store.
    pub fn raise_supported_reorg_depth(
        &mut self,
        supported_reorg_depth: u32,
    ) -> Result<(), RocksDbWalletError> {
        self.require_current()?;
        if supported_reorg_depth == self.control.supported_reorg_depth {
            return Ok(());
        }
        if supported_reorg_depth < self.control.supported_reorg_depth {
            return Err(RocksDbWalletError::ProjectionTransitionRejected {
                reason: "a fenced wallet's undo depth cannot be lowered",
            });
        }
        let next_control = WalletStoreControlRecord {
            supported_reorg_depth,
            ..self.next_control(self.control.build_state.clone())?
        };
        let published = prepare_control_only(
            &self.bounded_open,
            &self.control,
            &next_control,
            WalletFenceAdvanceOptions::DEFAULT_TRANSITION_LOGICAL_BYTES,
        )
        .and_then(PreparedFencedPublication::write);
        self.mark_stale_on_unconfirmed(published)?;
        self.control = next_control;
        Ok(())
    }

    /// Refuses further use of a handle whose last publication was unconfirmed.
    const fn require_current(&self) -> Result<(), RocksDbWalletError> {
        if self.stale {
            return Err(RocksDbWalletError::FencedHandleStale);
        }
        Ok(())
    }

    /// Marks the handle stale when a publication's outcome is unknown.
    fn mark_stale_on_unconfirmed<Published>(
        &mut self,
        published: Result<Published, RocksDbWalletError>,
    ) -> Result<Published, RocksDbWalletError> {
        if matches!(
            published,
            Err(RocksDbWalletError::PublicationUnconfirmed { .. })
        ) {
            self.stale = true;
        }
        published
    }

    fn next_control(
        &self,
        build_state: WalletProjectionBuildState,
    ) -> Result<WalletStoreControlRecord, RocksDbWalletError> {
        Ok(WalletStoreControlRecord {
            network: self.control.network,
            supported_reorg_depth: self.control.supported_reorg_depth,
            writer_generation: self
                .control
                .writer_generation
                .checked_add(1)
                .ok_or(RocksDbWalletError::ProjectionTransitionGenerationOverflow)?,
            build_lease: None,
            build_state,
        })
    }
}

/// Runs final admission and, once it passes, the prepared READY write.
///
/// Only the margin comparison separates the writer's renewal from the
/// synchronous write, because preparation already did every fallible or slow
/// step.
fn admit_and_write<Authority>(
    prepared: PreparedFencedPublication<'_>,
    authority: &mut Authority,
    network: Network,
    source: WalletCanonicalSourceIdentity,
) -> Result<WalletRetentionRenewal, RocksDbWalletError>
where
    Authority: WalletReadyHandoffAuthority + ?Sized,
{
    let admitted = authority.admit_ready(network, source)?;
    let margin = u64::try_from(READY_HANDOFF_RETENTION_MARGIN.as_millis()).unwrap_or(u64::MAX);
    if admitted
        .retained_until
        .value()
        .saturating_sub(admitted.renewed_at.value())
        < margin
    {
        return Err(RocksDbWalletError::ReadyHandoffNotAdmitted {
            reason: "the current writer retains the handoff's event for less than the READY retention margin",
        });
    }
    prepared.write()?;
    Ok(admitted)
}

/// Proves that the writer retained the handoff's event across the READY write.
///
/// A renewal of the same lease generation fails once the lease has expired
/// or been reclaimed, and a renewal read at or after the admitted expiry
/// leaves a moment when the lease was not live, so either failure means the
/// writer could have pruned the event.
fn confirm_retention_across_write<Authority>(
    authority: &mut Authority,
    admitted: WalletRetentionRenewal,
) -> Result<(), RocksDbWalletError>
where
    Authority: WalletReadyHandoffAuthority + ?Sized,
{
    let renewed = authority.renew_retention().map_err(|source| {
        RocksDbWalletError::ReadyHandoffRetentionLapsed {
            reason: "the writer could not renew the event's retention after the write",
            source: Some(Box::new(source)),
        }
    })?;
    if renewed.renewed_at >= admitted.retained_until {
        return Err(RocksDbWalletError::ReadyHandoffRetentionLapsed {
            reason: "the writer's lease clock reached the admitted retention expiry before the write was confirmed",
            source: None,
        });
    }
    Ok(())
}

/// Most blocks one transition applies under `options`, capped at the
/// canonical incremental replay limit.
fn max_transition_blocks(options: WalletFenceAdvanceOptions) -> u32 {
    options
        .max_transition_blocks
        .get()
        .min(MAX_CANONICAL_INCREMENTAL_REPLAY_BLOCKS)
}

fn canonical_slice<Source>(
    canonical_store: &Source,
) -> Result<CanonicalReplaySliceSource<'_>, RocksDbWalletError>
where
    Source: WalletProjectionReplaySource + ?Sized,
{
    canonical_store.wallet_projection_slice_source().ok_or(
        RocksDbWalletError::CanonicalSourceFenceMismatch {
            reason: "fenced advances require a sliceable canonical replay source",
        },
    )
}

#[cfg(test)]
mod tests;
