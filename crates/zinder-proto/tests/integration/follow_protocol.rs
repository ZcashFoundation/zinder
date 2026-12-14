//! Generated-message round trips for `FollowBlocks` and writer-attested
//! chain freshness.

use eyre::eyre;
use prost::Message;
use zinder_proto::v1::{
    chain::{self, follow_blocks_request::Start, follow_blocks_step::Step},
    ingest,
};

fn round_trip<M: Message + Default>(message: &M) -> eyre::Result<M> {
    Ok(M::decode(message.encode_to_vec().as_slice())?)
}

fn block_id(height: u32) -> chain::BlockId {
    chain::BlockId {
        height,
        block_hash: format!("{height:02x}").repeat(32),
    }
}

fn current_freshness() -> chain::ChainFreshness {
    chain::ChainFreshness {
        state: chain::ChainFreshnessState::Current.into(),
        observed_at_unix_millis: Some(1_774_670_400_123),
        age_millis: Some(250),
        confirmed_block: Some(block_id(42)),
        upstream_tip: Some(chain::UpstreamTip {
            committed_height: Some(42),
            estimated_height: Some(43),
        }),
    }
}

#[test]
fn follow_requests_round_trip_both_starts_and_families() -> eyre::Result<()> {
    for (start, family) in [
        (Start::FromHeight(7), chain::ChainEventStreamFamily::Visible),
        (
            Start::Checkpoint(vec![1, 2, 3]),
            chain::ChainEventStreamFamily::Settled,
        ),
    ] {
        let request = chain::FollowBlocksRequest {
            start: Some(start.clone()),
            family: family.into(),
        };
        let decoded = round_trip(&request)?;
        assert_eq!(decoded.start, Some(start));
        assert_eq!(decoded.family(), family);
    }
    let unset = round_trip(&chain::FollowBlocksRequest::default())?;
    assert_eq!(unset.start, None);
    assert_eq!(
        unset.family(),
        chain::ChainEventStreamFamily::Visible,
        "an unset family follows the visible chain"
    );
    Ok(())
}

#[test]
fn every_follow_step_round_trips() -> eyre::Result<()> {
    let steps = [
        Step::Apply(chain::FollowBlocksApply {
            block: Some(chain::CompactBlock {
                height: 42,
                block_hash: "2a".repeat(32),
                previous_block_hash: "29".repeat(32),
                ..chain::CompactBlock::default()
            }),
            checkpoint: vec![0xa1; 75],
        }),
        Step::Rewind(chain::FollowBlocksRewind {
            fork_point: Some(block_id(40)),
            checkpoint: vec![0xb2; 75],
        }),
        Step::Settle(chain::FollowBlocksSettle {
            settled_tip: Some(block_id(30)),
        }),
        Step::Idle(chain::FollowBlocksIdle {
            freshness: Some(current_freshness()),
        }),
    ];
    for step in steps {
        let message = chain::FollowBlocksStep {
            step: Some(step.clone()),
        };
        assert_eq!(round_trip(&message)?.step, Some(step));
    }
    Ok(())
}

#[test]
fn freshness_round_trips_on_chain_views_and_writer_status() -> eyre::Result<()> {
    let chain_view = chain::ChainView {
        freshness: Some(current_freshness()),
        ..chain::ChainView::default()
    };
    assert_eq!(
        round_trip(&chain_view)?.freshness,
        Some(current_freshness())
    );
    let writer_status = ingest::WriterStatusResponse {
        freshness: Some(current_freshness()),
        ..ingest::WriterStatusResponse::default()
    };
    let decoded = round_trip(&writer_status)?
        .freshness
        .ok_or_else(|| eyre!("WriterStatus lost its freshness"))?;
    assert_eq!(decoded.state(), chain::ChainFreshnessState::Current);
    assert_eq!(decoded, current_freshness());
    Ok(())
}
