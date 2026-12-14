//! The publication check for a candidate tip.

use std::{cmp::Ordering, time::Instant};

use zinder_core::{
    BlockHeight, BlockId, BlockSelector, ChainEpoch, ChainEpochPin, ChainFreshness,
    DEFAULT_CHAIN_FRESHNESS_MAX_AGE,
};
use zinder_proto::{v1::chain, wire::chain_epoch_pin_message, wire::decode_chain_freshness};

use super::{
    RemoteChainIndex, block_id_from_message, block_selector_to_message,
    chain_epoch_from_chain_view_with_pin, ensure_block_id_matches_selector_and_visible_tip,
};
use crate::{
    Capability, ChainIndex as _, CurrentTip, IndexerError, TipConfirmation, WithholdReason,
};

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
                let chain_epoch = self.current_epoch().await?;
                let served_tip =
                    BlockId::new(chain_epoch.visible_tip_height, chain_epoch.visible_tip_hash);
                if candidate_tip.height > served_tip.height {
                    return Ok(TipConfirmation::Withheld(WithholdReason::AboveServedTip {
                        served_tip,
                    }));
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

    async fn confirm_served(
        &self,
        candidate_tip: BlockId,
        served: ServedBlock,
    ) -> Result<TipConfirmation, IndexerError> {
        let withheld = |reason| Ok(TipConfirmation::Withheld(reason));
        let freshness = served.freshness;
        let (Some(confirmed), Some(age)) = (freshness.confirmed_block, freshness.age) else {
            return withheld(WithholdReason::StaleWriter { freshness });
        };
        let Some(remaining) = DEFAULT_CHAIN_FRESHNESS_MAX_AGE
            .checked_sub(age)
            .filter(|remaining| !remaining.is_zero())
        else {
            return withheld(WithholdReason::StaleWriter { freshness });
        };
        let valid_until = served.sent_at + remaining;
        if Instant::now() >= valid_until {
            return withheld(WithholdReason::StaleWriter { freshness });
        }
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
                let Ok(serves) = tokio::time::timeout_at(
                    valid_until.into(),
                    self.serves_on_epoch(confirmed, served.chain_epoch),
                )
                .await
                else {
                    return withheld(WithholdReason::StaleWriter { freshness });
                };
                serves?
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
    async fn serves_on_epoch(
        &self,
        block: BlockId,
        chain_epoch: ChainEpoch,
    ) -> Result<bool, IndexerError> {
        match block.height.cmp(&chain_epoch.visible_tip_height) {
            Ordering::Greater => return Ok(false),
            Ordering::Equal => return Ok(block.hash == chain_epoch.visible_tip_hash),
            Ordering::Less => {}
        }
        match self
            .served_block_at(block.height, Some(chain_epoch.pin()))
            .await
        {
            Ok(served) => Ok(served.block == block),
            // The server dropped the epoch since the first read, or the
            // handle moved to an endpoint without it; the next check reads
            // a newer one.
            Err(IndexerError::ChainEpochPinUnavailable) => Ok(false),
            Err(error) => Err(error),
        }
    }

    async fn served_block_at(
        &self,
        height: BlockHeight,
        at_epoch: Option<ChainEpochPin>,
    ) -> Result<ServedBlock, IndexerError> {
        let selector = BlockSelector::Height(height);
        let admitted = self.require_capabilities_channel(REQUIRED).await?;
        let sent_at = Instant::now();
        let (_slot, response) = self
            .read_rpc_on_admitted(
                &admitted,
                REQUIRED,
                chain::BlockSelectorRequest {
                    selector: Some(block_selector_to_message(selector)?),
                    at_epoch_id: None,
                    at_visible_tip: at_epoch.map(chain_epoch_pin_message),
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

/// The writer attestation a chain view carries. A server that predates
/// freshness sends none, which attests nothing.
fn chain_view_freshness(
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
