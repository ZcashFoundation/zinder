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
    store::{
        BlockHashChunkCache, decode_only_control, require_exact_column_families,
        validate_resource_budget, wallet_column_family_descriptors,
    },
    transition::{
        plan_projection_advance, publish_control_only, publish_projection_advance,
        validate_transition_logical_byte_limit,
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
            publish_projection_advance(&self.bounded_open, &self.control, planned, &next_control);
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
    /// 1. The store adopts the writer's effective reorg window as its undo
    ///    depth when that window is deeper, so the next append after READY
    ///    fits the undo suffix.
    /// 2. The writer retains the view's event before any step is written.
    /// 3. The store advances to the view's settled tip in settled steps, and
    ///    the retention is renewed after each one.
    /// 4. One final transition is planned for the unsettled blocks through
    ///    the view's visible tip with their undo rows. Immediately before its
    ///    write, the writer must still admit the view's event.
    ///
    /// After the READY write the retention is renewed once more, which proves
    /// the writer kept the event across the write. If that renewal fails, the
    /// store is already READY and the call fails with
    /// [`RocksDbWalletError::ReadyHandoffRetentionLapsed`].
    ///
    /// The returned store is READY and follows canonical events from that
    /// event, whose retention `authority` still holds. Any other refusal
    /// leaves the store FENCED at the last completed step.
    ///
    /// Both limits in `options` bind every transition, including the final
    /// one, the undo-depth change, and a READY publication that writes only
    /// the control record; an invalid limit is refused before any write. A
    /// canonical unsettled suffix longer than
    /// [`WalletFenceAdvanceOptions::max_transition_blocks`] fails with
    /// [`RocksDbWalletError::ReadyHandoffExceedsTransitionBlocks`] before any
    /// step is written. A publication whose outcome is unknown fails with
    /// [`RocksDbWalletError::PublicationUnconfirmed`]: the store may already
    /// be READY, so reopen it and inspect its state before retrying.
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
        let writer_window = authority.reorg_window_blocks()?;
        if writer_window > self.control.supported_reorg_depth {
            self.raise_depth_within(writer_window, options.max_transition_logical_bytes)?;
        }
        if unsettled_blocks > self.control.supported_reorg_depth {
            return Err(RocksDbWalletError::ReadyHandoffExceedsUndoDepth {
                unsettled_blocks,
                supported_reorg_depth: self.control.supported_reorg_depth,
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
        let ready_evidence = self.publish_ready(canonical_store, source, options, authority)?;
        // A renewal of the same lease generation fails once the lease has
        // expired or been reclaimed, so success proves the writer retained
        // the event across the READY write.
        authority.renew_retention().map_err(|source| {
            RocksDbWalletError::ReadyHandoffRetentionLapsed {
                source: Box::new(source),
            }
        })?;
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

    /// Writes READY evidence for `source` on top of a store fenced at its settled tip.
    fn publish_ready<Source, Authority>(
        &mut self,
        canonical_store: &Source,
        source: WalletCanonicalSourceIdentity,
        options: WalletFenceAdvanceOptions,
        authority: &mut Authority,
    ) -> Result<WalletProjectionReadyEvidence, RocksDbWalletError>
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
            if self.evidence.fence.sequence_digest() != source.source_sequence_digest()
                || visible_tip != settled_tip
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
            let next_control =
                self.next_control(WalletProjectionBuildState::Ready(ready_evidence.clone()))?;
            authority.admit_ready(network, source)?;
            let published = publish_control_only(
                &self.bounded_open,
                &self.control,
                &next_control,
                options.max_transition_logical_bytes,
            );
            self.mark_stale_on_unconfirmed(published)?;
            self.control = next_control;
            return Ok(ready_evidence);
        };
        let range = BlockHeightRange::inclusive(first_unsettled, visible_tip.height);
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
        let next_control =
            self.next_control(WalletProjectionBuildState::Ready(ready_evidence.clone()))?;
        authority.admit_ready(network, source)?;
        let published =
            publish_projection_advance(&self.bounded_open, &self.control, planned, &next_control);
        self.mark_stale_on_unconfirmed(published)?;
        self.control = next_control;
        Ok(ready_evidence)
    }

    /// Raises the undo depth the store retains once it becomes READY.
    ///
    /// A FENCED store holds no undo rows, so it can adopt any deeper canonical
    /// reorg window. Lowering the depth is refused, as for a READY store.
    pub fn raise_supported_reorg_depth(
        &mut self,
        supported_reorg_depth: u32,
    ) -> Result<(), RocksDbWalletError> {
        self.raise_depth_within(
            supported_reorg_depth,
            WalletFenceAdvanceOptions::DEFAULT_TRANSITION_LOGICAL_BYTES,
        )
    }

    /// Raises the undo depth with its control publication held to `max_logical_bytes`.
    fn raise_depth_within(
        &mut self,
        supported_reorg_depth: u32,
        max_logical_bytes: NonZeroU64,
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
        let published = publish_control_only(
            &self.bounded_open,
            &self.control,
            &next_control,
            max_logical_bytes,
        );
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
    fn mark_stale_on_unconfirmed(
        &mut self,
        published: Result<(), RocksDbWalletError>,
    ) -> Result<(), RocksDbWalletError> {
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
