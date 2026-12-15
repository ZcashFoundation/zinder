//! Projection of complementary transaction digests from one canonical view.

use std::{collections::VecDeque, sync::Arc};

use zinder_core::{
    BlockHeight, BlockHeightRange, MAX_RAW_TRANSACTION_BYTES,
    history::{CompactBlockWitness, CompactScanPlan, HistoryEpoch, HistoryError},
};
use zinder_proto::{
    MAX_COMPACT_WITNESS_PAGE_BYTES, capabilities::CHAIN_READ_COMPACT_BLOCK_WITNESSES_V1,
};
use zinder_store::ArtifactFamily;

use crate::{QueryError, WalletServingReadPair, history_reads::OpeningCache};

const OPENING_CACHE_BYTES: usize = 16 * 1024 * 1024;
const RAW_BATCH_BLOCKS: usize = 8;
const RAW_PAGE_BYTES: usize = 32 * 1024 * 1024;

pub(super) fn validate(
    pair: &WalletServingReadPair,
    range: BlockHeightRange,
) -> Result<(), QueryError> {
    if !zinder_proto::valid_compact_witness_range(range)
        || HistoryEpoch::at(pair.network_upgrade_activations(), range.start)
            .map_err(proof_error)?
            .is_none()
    {
        return Err(QueryError::InvalidHistoryProofRequest);
    }
    Ok(())
}

pub(super) async fn page(
    pair: Arc<WalletServingReadPair>,
    range: BlockHeightRange,
    cache: OpeningCache,
) -> Result<Vec<CompactBlockWitness>, QueryError> {
    let leaves = pair
        .canonical()
        .history_leaves(range)
        .await
        .map_err(QueryError::canonical_read)?
        .ok_or_else(missing)?;
    if leaves.len() != range.into_iter().count() {
        return Err(missing());
    }
    let mut plans = range
        .into_iter()
        .zip(leaves)
        .map(|(height, leaf)| {
            CompactScanPlan::from_leaf(pair.network_upgrade_activations(), height, &leaf)
                .map_err(proof_error)
        })
        .collect::<Result<VecDeque<_>, _>>()?;
    let mut page = Page::default();
    while let Some(plan) = plans.front() {
        let hit = plan
            .needs_block()
            .then(|| cache.lock().get(plan.block_id()))
            .flatten();
        if !plan.needs_block() || hit.is_some() {
            let openings = hit.as_deref().unwrap_or_default().to_vec();
            if !page.push(take(&mut plans)?.witness(openings).map_err(proof_error)?) {
                break;
            }
            continue;
        }
        // Never fetch a batch that could cross the page's raw byte budget.
        let remaining = (RAW_PAGE_BYTES - page.raw_bytes) / MAX_RAW_TRANSACTION_BYTES;
        if remaining == 0 {
            break;
        }
        let count = {
            let cached = cache.lock();
            1 + plans
                .iter()
                .take(remaining.min(RAW_BATCH_BLOCKS))
                .skip(1)
                .take_while(|plan| plan.needs_block() && !cached.contains(plan.block_id()))
                .count()
        };
        let start = plan.block_id().height.value();
        let end = start + u32::try_from(count - 1).map_err(|_| missing())?;
        let blocks = pair
            .canonical()
            .block_blobs_in_range(BlockHeightRange::inclusive(
                BlockHeight::new(start),
                BlockHeight::new(end),
            ))
            .await
            .map_err(QueryError::canonical_read)?;
        if blocks.len() != count {
            return Err(missing());
        }
        for block in blocks {
            let raw = block.ok_or_else(missing)?.raw_block_bytes;
            page.raw_bytes += raw.len();
            let openings =
                zinder_source::decode::compact_transaction_openings(&raw).map_err(proof_error)?;
            let plan = take(&mut plans)?;
            let id = plan.block_id();
            let witness = plan.witness(openings).map_err(proof_error)?;
            let opening = Arc::from(witness.transactions.as_slice());
            cache.lock().insert(id, opening, OPENING_CACHE_BYTES);
            if !page.push(witness) {
                return page.finish();
            }
        }
    }
    page.finish()
}

#[derive(Default)]
struct Page {
    blocks: Vec<CompactBlockWitness>,
    raw_bytes: usize,
    encoded_bound: usize,
}

impl Page {
    fn push(&mut self, witness: CompactBlockWitness) -> bool {
        // Reserve 32 bytes per height for protobuf tags, lengths and scalars
        // and 16 KiB for the chain view. The adapter checks the exact length.
        self.encoded_bound += 32 + witness.transactions.len() + witness.final_roots.len();
        if self.encoded_bound > MAX_COMPACT_WITNESS_PAGE_BYTES - 16 * 1024 {
            return false;
        }
        self.blocks.push(witness);
        true
    }

    fn finish(self) -> Result<Vec<CompactBlockWitness>, QueryError> {
        if self.blocks.is_empty() {
            return Err(QueryError::HistoryProofTooLarge);
        }
        Ok(self.blocks)
    }
}

fn take(plans: &mut VecDeque<CompactScanPlan>) -> Result<CompactScanPlan, QueryError> {
    plans.pop_front().ok_or_else(missing)
}

fn missing() -> QueryError {
    QueryError::ArtifactCorrupt {
        family: ArtifactFamily::BlockBlob,
        reason: "incomplete canonical block or history range".to_owned(),
    }
}

fn proof_error(error: HistoryError) -> QueryError {
    if error == HistoryError::TooLarge {
        QueryError::HistoryProofTooLarge
    } else if error == HistoryError::UnsupportedUpgrade {
        QueryError::EndpointCapabilityUnavailable {
            capability: CHAIN_READ_COMPACT_BLOCK_WITNESSES_V1,
        }
    } else {
        QueryError::ArtifactCorrupt {
            family: ArtifactFamily::BlockBlob,
            reason: error.to_string(),
        }
    }
}
