//! Source-observed construction families and fixed-tip authentication.

use std::{future::Future, time::Instant};

use zinder_core::{BlockId, CommitmentTreeCheckpoint, SubtreeRootRange};
use zinder_source::{NodeSource, SourceError};
use zinder_store::CanonicalBuildSubtreeRoot;

use super::{
    CanonicalBlockLoadOutcome, CanonicalConstructionConfig, CanonicalConstructionError,
    CanonicalSourceLoadOutcome, first_differing_subtree_root, record_construction_phase,
    validate_network_upgrade_activations,
};
use crate::{
    NodeFailover,
    chain_ingest::{IngestRetryState, SourceRetryFailure, retry_source_request},
    node_failover::is_transport_failure,
    subtree_verification::SubtreeVerificationObservation,
};

/// Authenticates the final fixed tip and loads the subtree roots derived from
/// the loaded blocks once the node reports the same roots.
pub async fn load_fresh_canonical_source_families<Source: NodeSource>(
    block_outcome: CanonicalBlockLoadOutcome,
    source: &Source,
    config: &CanonicalConstructionConfig,
) -> Result<CanonicalSourceLoadOutcome, CanonicalConstructionError> {
    load_source_families(block_outcome, source, config, None).await
}

pub(super) async fn load_source_families<Source: NodeSource>(
    block_outcome: CanonicalBlockLoadOutcome,
    source: &Source,
    config: &CanonicalConstructionConfig,
    failover: Option<&NodeFailover>,
) -> Result<CanonicalSourceLoadOutcome, CanonicalConstructionError> {
    let started_at = Instant::now();
    let CanonicalBlockLoadOutcome {
        mut builder,
        evidence: block_evidence,
        derived_subtree_roots,
    } = block_outcome;
    validate_network_upgrade_activations(
        builder.build_plan(),
        &config.network_upgrade_activations,
    )?;
    let required_ranges = builder.required_subtree_root_ranges()?;
    verify_subtree_roots_with_confirm(
        source,
        config,
        failover,
        (
            builder.build_plan().build_tip(),
            &required_ranges,
            &derived_subtree_roots,
        ),
        |checkpoint| {
            builder
                .confirm_source_tip_checkpoint(checkpoint)
                .map_err(CanonicalConstructionError::from)
        },
    )
    .await?;
    let subtree_root_evidence = builder.load_subtree_roots(derived_subtree_roots)?;
    builder.record_resource_gauges();
    record_construction_phase("source_families", started_at);
    Ok(CanonicalSourceLoadOutcome {
        builder,
        block_evidence,
        subtree_root_evidence,
    })
}

pub(crate) async fn verify_subtree_roots_against_source<Source: NodeSource>(
    source: &Source,
    config: &CanonicalConstructionConfig,
    failover: Option<&NodeFailover>,
    (fixed_tip, required_ranges, derived_subtree_roots): (
        BlockId,
        &[SubtreeRootRange],
        &[CanonicalBuildSubtreeRoot],
    ),
) -> Result<CommitmentTreeCheckpoint, CanonicalConstructionError> {
    let mut observed_checkpoint = None;
    verify_subtree_roots_with_confirm(
        source,
        config,
        failover,
        (fixed_tip, required_ranges, derived_subtree_roots),
        |checkpoint| {
            observed_checkpoint = Some(checkpoint.clone());
            Ok(())
        },
    )
    .await?;
    observed_checkpoint.ok_or(CanonicalConstructionError::Store(
        zinder_store::CanonicalStoreError::CanonicalBlocksNotLoaded,
    ))
}

async fn verify_subtree_roots_with_confirm<Source: NodeSource>(
    source: &Source,
    config: &CanonicalConstructionConfig,
    failover: Option<&NodeFailover>,
    (fixed_tip, required_ranges, derived_subtree_roots): (
        BlockId,
        &[SubtreeRootRange],
        &[CanonicalBuildSubtreeRoot],
    ),
    mut confirm_checkpoint: impl FnMut(
        &CommitmentTreeCheckpoint,
    ) -> Result<(), CanonicalConstructionError>,
) -> Result<(), CanonicalConstructionError> {
    let mut observation =
        SubtreeVerificationObservation::new(required_ranges.iter().map(|range| range.protocol));
    let reads = SourceFamilyReads {
        source,
        config,
        ranges: required_ranges,
    };
    let (source_subtree_roots, checkpoint) = reads.read_with_failover(fixed_tip, failover).await?;
    confirm_checkpoint(&checkpoint)?;
    if first_differing_subtree_root(derived_subtree_roots, &source_subtree_roots).is_some() {
        observation.begin_recheck();
        // A reorg between the first reads can explain a provisional mismatch.
        // Authenticate the second observation against the fixed tip as well.
        let (roots, checkpoint) = reads.read_with_failover(fixed_tip, failover).await?;
        confirm_checkpoint(&checkpoint)?;
        if let Some(differing_root) = first_differing_subtree_root(derived_subtree_roots, &roots) {
            observation.mismatch();
            return Err(CanonicalConstructionError::SourceSubtreeRootMismatch {
                protocol: differing_root.protocol,
                subtree_index: differing_root.subtree_index,
            });
        }
        observation.recheck_match();
    } else {
        observation.first_match();
    }
    drop(observation);
    Ok(())
}

struct SourceFamilyReads<'a, Source> {
    source: &'a Source,
    config: &'a CanonicalConstructionConfig,
    ranges: &'a [SubtreeRootRange],
}

impl<Source: NodeSource> SourceFamilyReads<'_, Source> {
    async fn read_with_failover(
        &self,
        fixed_tip: BlockId,
        failover: Option<&NodeFailover>,
    ) -> Result<
        (Vec<CanonicalBuildSubtreeRoot>, CommitmentTreeCheckpoint),
        CanonicalConstructionError,
    > {
        let mut failed_positions = Vec::new();
        loop {
            match self.read_fixed_tip(fixed_tip).await {
                Ok(evidence) => return Ok(evidence),
                Err(failure) => {
                    if let (Some(failover), Some(class)) = (failover, failure.exhausted_class)
                        && is_transport_failure(class)
                        && failover
                            .switch_during_construction(
                                fixed_tip,
                                &self.config.network_upgrade_activations,
                                class,
                                &mut failed_positions,
                            )
                            .await
                            .is_some()
                    {
                        continue;
                    }
                    return Err(CanonicalConstructionError::Source {
                        source: failure.error,
                    });
                }
            }
        }
    }

    async fn read_fixed_tip(
        &self,
        fixed_tip: BlockId,
    ) -> Result<(Vec<CanonicalBuildSubtreeRoot>, CommitmentTreeCheckpoint), SourceRetryFailure>
    {
        let roots = self.subtree_roots().await?;
        // The subtree-root reads name no block. Check the exact tip on the
        // same endpoint after reading roots, and repeat both reads on failover.
        let checkpoint = self
            .read("fetch fixed-tip checkpoint", || {
                self.source.fetch_chain_checkpoint_for_block(
                    fixed_tip,
                    &self.config.network_upgrade_activations,
                )
            })
            .await?;
        Ok((roots, checkpoint))
    }

    async fn subtree_roots(&self) -> Result<Vec<CanonicalBuildSubtreeRoot>, SourceRetryFailure> {
        let mut subtree_roots = Vec::new();
        for range in self.ranges {
            let source_roots = self
                .read("fetch exact subtree-root range", || {
                    self.source.fetch_subtree_root_range(*range)
                })
                .await?;
            subtree_roots.extend(source_roots.subtree_roots.into_iter().map(|root| {
                CanonicalBuildSubtreeRoot {
                    protocol: source_roots.protocol,
                    subtree_index: root.subtree_index,
                    root_hash: root.root_hash,
                    completing_block_height: root.completing_block_height,
                }
            }));
        }
        Ok(subtree_roots)
    }

    async fn read<Response, Request>(
        &self,
        operation: &'static str,
        mut request: impl FnMut() -> Request,
    ) -> Result<Response, SourceRetryFailure>
    where
        Request: Future<Output = Result<Response, SourceError>>,
    {
        let timeout = self.config.request_timeout;
        retry_source_request(
            operation,
            operation.to_owned(),
            timeout,
            &mut IngestRetryState::default(),
            || {
                let request = request();
                async move {
                    tokio::time::timeout(timeout, request).await.map_err(|_| {
                        SourceError::NodeUnavailable {
                            reason: format!("{operation} exceeded timeout {timeout:?}"),
                        }
                    })?
                }
            },
        )
        .await
    }
}
