//! The publication check for a candidate tip.

use std::{cmp::Ordering, time::Instant};

use zinder_core::{
    BlockHeight, BlockId, BlockSelector, ChainEpoch, ChainFreshness,
    DEFAULT_CHAIN_FRESHNESS_MAX_AGE, VisibleTipPin,
};
use zinder_proto::{v1::chain, wire::decode_chain_freshness, wire::visible_tip_pin_message};

use super::{
    RemoteChainIndex, block_id_from_message, block_selector_to_message,
    chain_epoch_from_chain_view_with_network, chain_epoch_from_chain_view_with_pin,
    ensure_block_id_matches_selector_and_visible_tip,
};
use crate::{Capability, CurrentTip, IndexerError, TipConfirmation, WithholdReason};

const REQUIRED: &[Capability] = &[Capability::BlockIdBySelector, Capability::VisibleTipPin];

/// The block a server serves at one height, with the epoch it read and the
/// writer attestation its chain view carried.
struct ServedBlock {
    chain_epoch: ChainEpoch,
    freshness: ChainFreshness,
    block: BlockId,
    /// When the read was sent. The server measured the attestation's age
    /// later, so a deadline counted from here never outlasts it.
    sent_at: Instant,
}

/// What a read pinned to the first read's epoch shows about the block the
/// writer confirmed.
enum PinnedConfirmation {
    /// The epoch holds the confirmed block.
    Holds,
    /// The epoch does not hold the confirmed block, or the server no longer
    /// serves the epoch.
    Lacks,
    /// The writer's latest attestation, which the pinned reply carried, no
    /// longer vouches for the confirmed block.
    Withheld(WithholdReason),
}

impl RemoteChainIndex {
    /// Checks that `candidate_tip` is still on the chain this server serves,
    /// and that its writer recently confirmed that chain against its node,
    /// before a plugin publishes output derived through it.
    ///
    /// It returns [`TipConfirmation::Current`] when both hold. The
    /// confirmation lasts until the writer's attestation is 20 seconds old,
    /// the age at which a server stops vouching for it. Publish before
    /// [`CurrentTip::valid_until`], or ask again. Otherwise it returns
    /// [`TipConfirmation::Withheld`] with the reason: a reorg the writer
    /// confirmed displaced the candidate, the server has not reached it, the
    /// writer is stale, or the writer has not yet confirmed the chain this
    /// server serves through it.
    ///
    /// The endpoint must advertise `chain.read.block_id_by_selector_v1` and
    /// `chain.read.visible_tip_pin_v1`. A server that relays no writer
    /// attestation withholds every candidate as
    /// [`WithholdReason::StaleWriter`]. An error means the check could not
    /// run, never that the candidate was withheld.
    pub async fn confirm_current(
        &self,
        candidate_tip: BlockId,
    ) -> Result<TipConfirmation, IndexerError> {
        let served = match self.served_block_at(candidate_tip.height, None).await {
            Ok(served) => served,
            Err(IndexerError::NotFound { resource }) => {
                if let Some(reason) = self.withhold_unserved(candidate_tip).await? {
                    return Ok(TipConfirmation::Withheld(reason));
                }
                // The server reached the candidate's height between the two
                // reads, so read the block once more.
                match self.served_block_at(candidate_tip.height, None).await {
                    Ok(served) => served,
                    Err(IndexerError::NotFound { .. }) => {
                        return Err(IndexerError::NotFound { resource });
                    }
                    Err(error) => return Err(error),
                }
            }
            Err(error) => return Err(error),
        };
        self.confirm_served(candidate_tip, served).await
    }

    /// Why a candidate the server served no block for is withheld, or `None`
    /// when the server's visible tip has since reached its height.
    async fn withhold_unserved(
        &self,
        candidate_tip: BlockId,
    ) -> Result<Option<WithholdReason>, IndexerError> {
        let sent_at = Instant::now();
        let chain_view = self.visible_tip_chain_view().await?;
        let freshness = chain_view_freshness(chain_view.as_ref())?;
        let chain_epoch = chain_epoch_from_chain_view_with_network(self.network, chain_view)?;
        if candidate_tip.height <= chain_epoch.visible_tip_height {
            return Ok(None);
        }
        // A reader behind a stale writer has nothing to catch up to, so the
        // writer, not the reader's lag, withholds the candidate.
        if attestation_deadline(freshness, sent_at).is_none() {
            return Ok(Some(WithholdReason::StaleWriter { freshness }));
        }
        // The writer already confirmed another block at the candidate's
        // height, so catching up would only show the replacement. A block it
        // confirmed at any other height says nothing about this one without
        // a served block at the candidate's height to compare.
        if let Some(replacement) = freshness.confirmed_block.filter(|confirmed| {
            confirmed.height == candidate_tip.height && *confirmed != candidate_tip
        }) {
            return Ok(Some(WithholdReason::Displaced { replacement }));
        }
        Ok(Some(WithholdReason::AboveServedTip {
            served_tip: BlockId::new(chain_epoch.visible_tip_height, chain_epoch.visible_tip_hash),
        }))
    }

    async fn confirm_served(
        &self,
        candidate_tip: BlockId,
        served: ServedBlock,
    ) -> Result<TipConfirmation, IndexerError> {
        let withheld = |reason| Ok(TipConfirmation::Withheld(reason));
        let freshness = served.freshness;
        let (Some(confirmed), Some(valid_until)) = (
            freshness.confirmed_block,
            attestation_deadline(freshness, served.sent_at),
        ) else {
            return withheld(WithholdReason::StaleWriter { freshness });
        };
        // A replica can lag its writer, so the served block at the
        // candidate's height counts only once the writer confirmed it.
        let confirms_served = match confirmed.height.cmp(&candidate_tip.height) {
            Ordering::Less => false,
            Ordering::Equal if confirmed != candidate_tip => {
                return withheld(WithholdReason::Displaced {
                    replacement: confirmed,
                });
            }
            Ordering::Equal => confirmed == served.block,
            Ordering::Greater => {
                // A server that never answers cannot hold the check past the
                // attestation.
                let Ok(pinned) = tokio::time::timeout_at(
                    valid_until.into(),
                    self.confirmed_on_epoch(confirmed, served.chain_epoch),
                )
                .await
                else {
                    return withheld(WithholdReason::StaleWriter { freshness });
                };
                match pinned? {
                    PinnedConfirmation::Holds => true,
                    PinnedConfirmation::Lacks => false,
                    PinnedConfirmation::Withheld(reason) => return withheld(reason),
                }
            }
        };
        // The attestation can expire while the check runs.
        if Instant::now() >= valid_until {
            return withheld(WithholdReason::StaleWriter { freshness });
        }
        if !confirms_served {
            return withheld(WithholdReason::Unconfirmed { confirmed });
        }
        if served.block != candidate_tip {
            return withheld(WithholdReason::Displaced {
                replacement: served.block,
            });
        }
        Ok(TipConfirmation::Current(CurrentTip::new(
            candidate_tip,
            freshness,
            valid_until,
        )))
    }

    /// Whether the chain of `chain_epoch` holds `block`, which shows that a
    /// lower block on that chain is an ancestor of it.
    async fn confirmed_on_epoch(
        &self,
        block: BlockId,
        chain_epoch: ChainEpoch,
    ) -> Result<PinnedConfirmation, IndexerError> {
        let holds = |holds| {
            Ok(if holds {
                PinnedConfirmation::Holds
            } else {
                PinnedConfirmation::Lacks
            })
        };
        match block.height.cmp(&chain_epoch.visible_tip_height) {
            Ordering::Greater => return holds(false),
            Ordering::Equal => return holds(block.hash == chain_epoch.visible_tip_hash),
            Ordering::Less => {}
        }
        let served = match self
            .served_block_at(block.height, Some(chain_epoch.pin()))
            .await
        {
            Ok(served) => served,
            // The server dropped the epoch since the first read, or the
            // handle moved to an endpoint without it; the next check reads
            // a newer one.
            Err(IndexerError::ChainEpochPinUnavailable) => return holds(false),
            Err(error) => return Err(error),
        };
        // The reply carries the writer's attestation as of this read, which
        // supersedes the one the check started from.
        let latest = served.freshness;
        if attestation_deadline(latest, served.sent_at).is_none() {
            return Ok(PinnedConfirmation::Withheld(WithholdReason::StaleWriter {
                freshness: latest,
            }));
        }
        if let Some(moved) = latest
            .confirmed_block
            .filter(|confirmed| *confirmed != block)
        {
            return Ok(PinnedConfirmation::Withheld(WithholdReason::Unconfirmed {
                confirmed: moved,
            }));
        }
        holds(served.block == block)
    }

    async fn served_block_at(
        &self,
        height: BlockHeight,
        at_epoch: Option<VisibleTipPin>,
    ) -> Result<ServedBlock, IndexerError> {
        let selector = BlockSelector::Height(height);
        let admitted = self.require_capabilities_channel(REQUIRED).await?;
        let sent_at = Instant::now();
        let (_slot, response) = self
            .read_rpc_on_admitted(
                &admitted,
                REQUIRED,
                chain::BlockSelectorRequest {
                    include_consensus_header: false,
                    selector: Some(block_selector_to_message(selector)?),
                    at_epoch_id: None,
                    at_visible_tip: at_epoch.map(visible_tip_pin_message),
                },
                async |mut client, request| client.chain.block_id_by_selector(request).await,
            )
            .await
            .map_err(|failure| self.map_slot_rpc_failure(failure))?;
        let response = response.into_inner();
        let freshness = chain_view_freshness(response.chain_view.as_ref())?;
        let chain_epoch =
            chain_epoch_from_chain_view_with_pin(self.network, at_epoch, response.chain_view)?;
        let block = block_id_from_message(response.block_id)?;
        ensure_block_id_matches_selector_and_visible_tip(
            "block_id",
            selector,
            block,
            BlockId::new(chain_epoch.visible_tip_height, chain_epoch.visible_tip_hash),
        )?;
        Ok(ServedBlock {
            chain_epoch,
            freshness,
            block,
            sent_at,
        })
    }
}

/// When `freshness` stops vouching for the chain, counted from when the read
/// that carried it was sent.
///
/// `None` means it vouches for nothing now: it confirms no block, or it
/// reached the age at which a server stops vouching for it.
fn attestation_deadline(freshness: ChainFreshness, sent_at: Instant) -> Option<Instant> {
    let age = freshness.confirmed_block.and(freshness.age)?;
    let remaining = DEFAULT_CHAIN_FRESHNESS_MAX_AGE
        .checked_sub(age)
        .filter(|remaining| !remaining.is_zero())?;
    let deadline = sent_at + remaining;
    (Instant::now() < deadline).then_some(deadline)
}

/// The writer attestation a chain view carries. A server that predates
/// freshness sends none, which attests nothing.
pub(super) fn chain_view_freshness(
    chain_view: Option<&chain::ChainView>,
) -> Result<ChainFreshness, IndexerError> {
    chain_view.and_then(|view| view.freshness.as_ref()).map_or(
        Ok(ChainFreshness::unknown()),
        |message| {
            decode_chain_freshness(message)
                .map_err(|error| IndexerError::malformed("chain_view.freshness", error.to_string()))
        },
    )
}
