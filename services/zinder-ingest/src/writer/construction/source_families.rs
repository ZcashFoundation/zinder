//! Source-observed construction families and fixed-tip authentication.

use std::{future::Future, time::Instant};

use zinder_core::{BlockId, CommitmentTreeCheckpoint, SubtreeRootRange};
use zinder_source::{NodeSource, SourceError, SourceFailureClass};
use zinder_store::CanonicalBuildSubtreeRoot;

use super::{
    CanonicalBlockLoadOutcome, CanonicalConstructionConfig, CanonicalConstructionError,
    CanonicalSourceLoadOutcome, first_differing_subtree_root, record_construction_phase,
    validate_network_upgrade_activations,
};
use crate::{
    NodeFailover,
    chain_ingest::{IngestError, IngestRetryState, retry_source_request},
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
    let mut observation =
        SubtreeVerificationObservation::new(required_ranges.iter().map(|range| range.protocol));
    let reads = SourceFamilyReads {
        source,
        config,
        ranges: &required_ranges,
    };
    let (source_subtree_roots, checkpoint) = reads
        .read_with_failover(builder.build_plan().build_tip(), failover)
        .await?;
    builder.confirm_source_tip_checkpoint(&checkpoint)?;
    if first_differing_subtree_root(&derived_subtree_roots, &source_subtree_roots).is_some() {
        observation.begin_recheck();
        // A node that switched away and back between the two reads answered
        // the first one for another chain, so ask that same node once more.
        let roots = reads
            .subtree_roots(false)
            .await
            .map_err(|failure| failure.error)?;
        if let Some(differing_root) = first_differing_subtree_root(&derived_subtree_roots, &roots) {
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
    let subtree_root_evidence = builder.load_subtree_roots(derived_subtree_roots)?;
    builder.record_resource_gauges();
    record_construction_phase("source_families", started_at);
    Ok(CanonicalSourceLoadOutcome {
        builder,
        block_evidence,
        subtree_root_evidence,
    })
}

struct SourceFamilyReads<'a, Source> {
    source: &'a Source,
    config: &'a CanonicalConstructionConfig,
    ranges: &'a [SubtreeRootRange],
}

struct SourceFamilyReadFailure {
    error: CanonicalConstructionError,
    exhausted_class: Option<SourceFailureClass>,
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
            match self.read_fixed_tip(fixed_tip, failover.is_some()).await {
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
                    {
                        continue;
                    }
                    return Err(failure.error);
                }
            }
        }
    }

    async fn read_fixed_tip(
        &self,
        fixed_tip: BlockId,
        retry: bool,
    ) -> Result<(Vec<CanonicalBuildSubtreeRoot>, CommitmentTreeCheckpoint), SourceFamilyReadFailure>
    {
        let roots = self.subtree_roots(retry).await?;
        // The subtree-root reads name no block. Check the exact tip on the
        // same endpoint after reading roots, and repeat both reads on failover.
        let checkpoint = self
            .read("fetch fixed-tip checkpoint", retry, || {
                self.source.fetch_chain_checkpoint_for_block(
                    fixed_tip,
                    &self.config.network_upgrade_activations,
                )
            })
            .await?;
        Ok((roots, checkpoint))
    }

    async fn subtree_roots(
        &self,
        retry: bool,
    ) -> Result<Vec<CanonicalBuildSubtreeRoot>, SourceFamilyReadFailure> {
        let mut subtree_roots = Vec::new();
        for range in self.ranges {
            let source_roots = self
                .read("fetch exact subtree-root range", retry, || {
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
        retry: bool,
        mut request: impl FnMut() -> Request,
    ) -> Result<Response, SourceFamilyReadFailure>
    where
        Request: Future<Output = Result<Response, SourceError>>,
    {
        let timeout = self.config.request_timeout;
        if retry {
            return retry_source_request(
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
            .map_err(|failure| SourceFamilyReadFailure {
                error: CanonicalConstructionError::Source {
                    source: failure.error,
                },
                exhausted_class: failure.exhausted_class,
            });
        }
        match tokio::time::timeout(timeout, request()).await {
            Ok(Ok(response)) => Ok(response),
            Ok(Err(source)) => Err(SourceFamilyReadFailure {
                error: CanonicalConstructionError::Source {
                    source: IngestError::from(source),
                },
                exhausted_class: None,
            }),
            Err(_) => Err(SourceFamilyReadFailure {
                error: CanonicalConstructionError::SourceRequestTimedOut { operation, timeout },
                exhausted_class: None,
            }),
        }
    }
}
