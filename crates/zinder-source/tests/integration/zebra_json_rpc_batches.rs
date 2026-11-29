#![allow(
    missing_docs,
    reason = "Integration test names describe the behavior under test."
)]

//! Wire-level tests of the batched `getblock` path behind
//! `ZebraJsonRpcSource::fetch_chain_segment`.
//!
//! Every block is a copy of the regtest block-1 fixture whose previous-hash
//! header field is patched to link it to its parent. The header parser does
//! not verify Equihash, so the patched blocks parse as a parent-linked chain.

use std::{
    collections::HashMap,
    num::{NonZeroU32, NonZeroU64},
    sync::Arc,
    time::Duration,
};

use eyre::eyre;
use serde_json::{Value, json};
use zinder_core::{BlockHash, BlockHeight, BlockId, Network};
use zinder_source::{
    NodeAuth, NodeSource, SourceChainCursor, SourceChainSegment, SourceChainSegmentLimits,
    SourceChainUpdate, SourceError, SourceKnownTip, ZebraJsonRpcSource, ZebraJsonRpcSourceOptions,
    block_header_from_raw_block_bytes,
};
use zinder_testkit::{BatchResponseShape, JsonRpcTestServer, RpcReply, method};

const PREVIOUS_BLOCK_HASH_BYTES: std::ops::Range<usize> = 4..36;
const UNRELATED_PARENT_HASH: [u8; 32] = [0xab; 32];
/// Zebra's refusal of a known block whose stored transactions are incomplete.
const INCOMPLETE_STORED_BLOCK_REFUSAL: &str =
    "block body unavailable at height Height(3): stored transactions are incomplete";

#[derive(Clone)]
struct ChainBlock {
    id: BlockId,
    parent_hash: BlockHash,
    raw_block_hex: String,
}

fn fixture_raw_block_bytes() -> eyre::Result<Vec<u8>> {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../services/zinder-ingest/tests/fixtures/z3-regtest-block-1.json"
    ))?;
    let raw_block_hex = fixture
        .get("raw_block_hex")
        .and_then(Value::as_str)
        .ok_or_else(|| eyre!("fixture field raw_block_hex must be a string"))?;
    Ok(hex::decode(raw_block_hex)?)
}

fn chain_block(
    fixture_bytes: &[u8],
    height: u32,
    parent_hash: Option<BlockHash>,
) -> eyre::Result<ChainBlock> {
    let mut raw_block_bytes = fixture_bytes.to_vec();
    if let Some(parent_hash) = parent_hash {
        raw_block_bytes
            .get_mut(PREVIOUS_BLOCK_HASH_BYTES)
            .ok_or_else(|| eyre!("fixture block is shorter than a block header"))?
            .copy_from_slice(&parent_hash.as_bytes());
    }
    let header = block_header_from_raw_block_bytes(BlockHeight::new(height), &raw_block_bytes)?;
    Ok(ChainBlock {
        id: header.block_id,
        parent_hash: header.previous_block_hash,
        raw_block_hex: hex::encode(raw_block_bytes),
    })
}

/// Builds parent-linked blocks for heights `1..=tip_height`.
fn linked_chain(tip_height: u32) -> eyre::Result<Vec<ChainBlock>> {
    let fixture_bytes = fixture_raw_block_bytes()?;
    let mut blocks: Vec<ChainBlock> = Vec::new();
    for height in 1..=tip_height {
        let parent_hash = blocks.last().map(|parent| parent.id.hash);
        blocks.push(chain_block(&fixture_bytes, height, parent_hash)?);
    }
    Ok(blocks)
}

fn block_at(blocks: &[ChainBlock], height: u32) -> eyre::Result<&ChainBlock> {
    blocks
        .iter()
        .find(|block| block.id.height.value() == height)
        .ok_or_else(|| eyre!("synthetic chain has no block at height {height}"))
}

fn tip_of(blocks: &[ChainBlock]) -> eyre::Result<BlockId> {
    blocks
        .last()
        .map(|block| block.id)
        .ok_or_else(|| eyre!("synthetic chain is empty"))
}

fn tip_stub(tip_id: BlockId) -> zinder_testkit::JsonRpcStub {
    method("getbestblockheightandhash").reply_with(move |_params| {
        RpcReply::result(json!({
            "height": tip_id.height.value(),
            "hash": tip_id.hash.as_bytes(),
        }))
    })
}

/// Answers `getblock ["<height>", 0]` from `blocks`, or with `refusals` for
/// the heights it names.
fn getblock_stub(
    blocks: &[ChainBlock],
    refusals: HashMap<u32, &'static str>,
) -> zinder_testkit::JsonRpcStub {
    let raw_blocks: Arc<HashMap<u32, String>> = Arc::new(
        blocks
            .iter()
            .map(|block| (block.id.height.value(), block.raw_block_hex.clone()))
            .collect(),
    );
    method("getblock").reply_with(move |params| {
        let Some(height) = params
            .get(0)
            .and_then(Value::as_str)
            .and_then(|height| height.parse::<u32>().ok())
        else {
            return RpcReply::error("getblock params must start with a height string");
        };
        if let Some(refusal) = refusals.get(&height) {
            return RpcReply::error(*refusal);
        }
        raw_blocks.get(&height).map_or_else(
            || RpcReply::error("block height not in best chain"),
            |raw_block_hex| RpcReply::result(json!(raw_block_hex)),
        )
    })
}

fn chain_server(blocks: &[ChainBlock]) -> eyre::Result<JsonRpcTestServer> {
    JsonRpcTestServer::start([
        tip_stub(tip_of(blocks)?),
        getblock_stub(blocks, HashMap::new()),
    ])
}

fn source_with_response_limit(
    server: &JsonRpcTestServer,
    max_response_bytes: u64,
) -> eyre::Result<ZebraJsonRpcSource> {
    let max_response_bytes = NonZeroU64::new(max_response_bytes)
        .ok_or_else(|| eyre!("max_response_bytes must be non-zero"))?;
    Ok(ZebraJsonRpcSource::with_options(
        Network::ZcashRegtest,
        server.url(),
        NodeAuth::None,
        ZebraJsonRpcSourceOptions {
            request_timeout: Duration::from_secs(5),
            max_response_bytes,
            broadcast_timeout: None,
            ..ZebraJsonRpcSourceOptions::default()
        },
    )?)
}

fn regtest_source(server: &JsonRpcTestServer) -> eyre::Result<ZebraJsonRpcSource> {
    Ok(ZebraJsonRpcSource::new(
        Network::ZcashRegtest,
        server.url(),
        NodeAuth::None,
        Duration::from_secs(5),
    )?)
}

fn segment_limits(
    cursor: SourceChainCursor,
    max_connected_blocks: u32,
) -> eyre::Result<SourceChainSegmentLimits> {
    let max_connected_blocks = NonZeroU32::new(max_connected_blocks)
        .ok_or_else(|| eyre!("max_connected_blocks must be non-zero"))?;
    Ok(SourceChainSegmentLimits::new(
        cursor,
        max_connected_blocks,
        u64::MAX,
        u64::MAX,
    ))
}

async fn fetch_from_first_block(
    source: &ZebraJsonRpcSource,
    max_connected_blocks: u32,
) -> eyre::Result<Result<SourceChainSegment, SourceError>> {
    let limits = segment_limits(
        SourceChainCursor::before_first_block(),
        max_connected_blocks,
    )?;
    Ok(source.fetch_chain_segment(limits).await)
}

fn connected_block_ids(segment: &SourceChainSegment) -> eyre::Result<Vec<BlockId>> {
    segment
        .updates()
        .iter()
        .map(|update| match update {
            SourceChainUpdate::ConnectedBlock { block, .. } => {
                Ok(BlockId::new(block.height, block.hash))
            }
            SourceChainUpdate::RevertedBlock { .. } | SourceChainUpdate::SettledTip { .. } => {
                Err(eyre!("expected only connected blocks, got {update:?}"))
            }
        })
        .collect()
}

fn chain_ids(blocks: &[ChainBlock]) -> Vec<BlockId> {
    blocks.iter().map(|block| block.id).collect()
}

#[tokio::test]
async fn fetch_chain_segment_sends_one_getblock_batch_per_segment() -> eyre::Result<()> {
    let blocks = linked_chain(4)?;
    let server = chain_server(&blocks)?;
    let source = regtest_source(&server)?;

    let segment = fetch_from_first_block(&source, 4).await??;

    assert_eq!(connected_block_ids(&segment)?, chain_ids(&blocks));
    for (block, update) in blocks.iter().zip(segment.updates()) {
        let SourceChainUpdate::ConnectedBlock { block: fetched, .. } = update else {
            return Err(eyre!("expected a connected block, got {update:?}"));
        };
        assert_eq!(fetched.parent_hash, block.parent_hash);
        assert_eq!(hex::encode(&fetched.raw_block_bytes), block.raw_block_hex);
    }
    assert_eq!(server.batch_sizes(), vec![4]);
    let getblock_params: Vec<Value> = server
        .requests_for("getblock")?
        .into_iter()
        .map(|request| request.params)
        .collect();
    assert_eq!(
        getblock_params,
        vec![
            json!(["1", 0]),
            json!(["2", 0]),
            json!(["3", 0]),
            json!(["4", 0]),
        ]
    );
    assert_eq!(segment.stats().connected_blocks(), 4);
    assert_eq!(segment.stats().split_count(), 0);
    Ok(())
}

#[tokio::test]
async fn fetch_chain_segment_bounds_the_batch_by_max_connected_blocks() -> eyre::Result<()> {
    let blocks = linked_chain(5)?;
    let server = chain_server(&blocks)?;
    let source = regtest_source(&server)?;

    let segment = fetch_from_first_block(&source, 3).await??;

    assert_eq!(connected_block_ids(&segment)?, chain_ids(&blocks[..3]));
    assert_eq!(server.batch_sizes(), vec![3]);
    Ok(())
}

#[tokio::test]
async fn fetch_chain_segment_accepts_out_of_order_batch_responses() -> eyre::Result<()> {
    let blocks = linked_chain(4)?;
    let server = chain_server(&blocks)?;
    server.shape_batch_responses(|_batch_size| vec![BatchResponseShape::Reverse]);
    let source = regtest_source(&server)?;

    let segment = fetch_from_first_block(&source, 4).await??;

    assert_eq!(connected_block_ids(&segment)?, chain_ids(&blocks));
    assert_eq!(server.batch_sizes(), vec![4]);
    Ok(())
}

#[tokio::test]
async fn fetch_chain_segment_maps_a_batch_member_refusal_to_its_height() -> eyre::Result<()> {
    let blocks = linked_chain(4)?;
    let refused_height = BlockHeight::new(3);

    for (refusal, expects_unreadable_body) in [
        ("block height not in best chain", false),
        (INCOMPLETE_STORED_BLOCK_REFUSAL, true),
    ] {
        let server = JsonRpcTestServer::start([
            tip_stub(tip_of(&blocks)?),
            getblock_stub(&blocks, HashMap::from([(refused_height.value(), refusal)])),
        ])?;
        let source = regtest_source(&server)?;

        let outcome = fetch_from_first_block(&source, 4).await?;

        match outcome {
            Err(SourceError::BlockUnavailable { height, reason }) if !expects_unreadable_body => {
                assert_eq!(height, refused_height);
                assert_eq!(reason, format!("getblock: {refusal}"));
            }
            Err(SourceError::HistoricalBlockBodyUnavailable { height, reason })
                if expects_unreadable_body =>
            {
                assert_eq!(height, refused_height);
                assert_eq!(reason, format!("getblock: {refusal}"));
            }
            other => return Err(eyre!("refusal {refusal:?} mapped to {other:?}")),
        }
        assert_eq!(server.batch_sizes(), vec![4]);
    }
    Ok(())
}

#[tokio::test]
async fn fetch_chain_segment_splits_a_batch_the_node_answers_with_one_error_object()
-> eyre::Result<()> {
    let blocks = linked_chain(4)?;
    let server = chain_server(&blocks)?;
    server.shape_batch_responses(|batch_size| {
        if batch_size > 2 {
            vec![BatchResponseShape::single_error_object(
                -32603,
                "response is too large",
            )]
        } else {
            Vec::new()
        }
    });
    let source = regtest_source(&server)?;

    let segment = fetch_from_first_block(&source, 4).await??;

    assert_eq!(connected_block_ids(&segment)?, chain_ids(&blocks));
    assert_eq!(server.batch_sizes(), vec![4, 2, 2]);
    assert_eq!(segment.stats().split_count(), 1);
    Ok(())
}

#[tokio::test]
async fn fetch_chain_segment_splits_a_batch_above_max_response_bytes() -> eyre::Result<()> {
    let blocks = linked_chain(4)?;
    let raw_block_hex_len = u64::try_from(block_at(&blocks, 1)?.raw_block_hex.len())?;
    let server = chain_server(&blocks)?;
    // Two blocks plus JSON-RPC framing fit; four do not.
    let source = source_with_response_limit(&server, raw_block_hex_len * 3)?;

    let segment = fetch_from_first_block(&source, 4).await??;

    assert_eq!(connected_block_ids(&segment)?, chain_ids(&blocks));
    assert_eq!(server.batch_sizes(), vec![4, 2, 2]);
    assert_eq!(segment.stats().split_count(), 1);
    assert_eq!(
        segment.stats().response_payload_bytes(),
        raw_block_hex_len * 4
    );
    Ok(())
}

#[tokio::test]
async fn fetch_chain_segment_rejects_a_single_block_above_max_response_bytes() -> eyre::Result<()> {
    let blocks = linked_chain(2)?;
    let server = chain_server(&blocks)?;
    let max_response_bytes = 1_000;
    let source = source_with_response_limit(&server, max_response_bytes)?;

    let outcome = fetch_from_first_block(&source, 2).await?;

    assert!(
        matches!(
            outcome,
            Err(SourceError::SourceResponseTooLarge {
                operation: "batch_getblock",
                max_response_bytes: limit,
            }) if limit == max_response_bytes
        ),
        "unexpected outcome: {outcome:?}"
    );
    assert_eq!(server.batch_sizes(), vec![2, 1]);
    Ok(())
}

#[tokio::test]
async fn fetch_chain_segment_reverts_the_cursor_block_when_the_first_parent_differs()
-> eyre::Result<()> {
    let blocks = linked_chain(3)?;
    let server = chain_server(&blocks)?;
    let source = regtest_source(&server)?;
    let stale_cursor_block = BlockId::new(
        BlockHeight::new(1),
        BlockHash::from_bytes(UNRELATED_PARENT_HASH),
    );

    let segment = source
        .fetch_chain_segment(segment_limits(
            SourceChainCursor::at_block(stale_cursor_block),
            4,
        )?)
        .await?;

    assert_eq!(
        segment.updates(),
        [SourceChainUpdate::reverted_block(stale_cursor_block)]
    );
    assert_eq!(server.batch_sizes(), vec![2]);
    assert_eq!(
        server
            .requests_for("getblock")?
            .into_iter()
            .map(|request| request.params)
            .collect::<Vec<_>>(),
        vec![json!(["2", 0]), json!(["3", 0])]
    );
    Ok(())
}

#[tokio::test]
async fn fetch_chain_segment_connects_blocks_after_a_matching_cursor_block() -> eyre::Result<()> {
    let blocks = linked_chain(3)?;
    let server = chain_server(&blocks)?;
    let source = regtest_source(&server)?;

    let segment = source
        .fetch_chain_segment(segment_limits(
            SourceChainCursor::at_block(block_at(&blocks, 1)?.id),
            4,
        )?)
        .await?;

    assert_eq!(connected_block_ids(&segment)?, chain_ids(&blocks[1..]));
    assert_eq!(server.batch_sizes(), vec![2]);
    Ok(())
}

#[tokio::test]
async fn fetch_chain_segment_rejects_batch_members_that_are_not_parent_linked() -> eyre::Result<()>
{
    let mut blocks = linked_chain(4)?;
    let fixture_bytes = fixture_raw_block_bytes()?;
    let unlinked = chain_block(
        &fixture_bytes,
        3,
        Some(BlockHash::from_bytes(UNRELATED_PARENT_HASH)),
    )?;
    if let Some(slot) = blocks.get_mut(2) {
        *slot = unlinked;
    }
    let server = chain_server(&blocks)?;
    let source = regtest_source(&server)?;

    let outcome = fetch_from_first_block(&source, 4).await?;

    assert!(
        matches!(
            outcome,
            Err(SourceError::BlockReorgDuringFetch { height, .. }) if height == BlockHeight::new(3)
        ),
        "unexpected outcome: {outcome:?}"
    );
    Ok(())
}

#[tokio::test]
async fn broken_links_between_successful_batch_members_take_precedence_over_warmup()
-> eyre::Result<()> {
    let raw_block_hex = hex::encode(fixture_raw_block_bytes()?);
    let tip = tip_of(&linked_chain(3)?)?;
    for (warmup_height, warmup_code, mismatched_height) in
        [("1", -28, Some(3)), ("2", -28, None), ("3", -10, Some(2))]
    {
        let block_hex = raw_block_hex.clone();
        let server = JsonRpcTestServer::start([
            tip_stub(tip),
            method("getblock").reply_with(move |params| {
                if params[0] == warmup_height {
                    RpcReply::error_with_code(warmup_code, "node not ready")
                } else {
                    RpcReply::result(json!(block_hex))
                }
            }),
        ])?;
        let source = regtest_source(&server)?;
        let outcome = fetch_from_first_block(&source, 3).await?;
        match mismatched_height {
            Some(expected) => assert!(
                matches!(&outcome, Err(SourceError::BlockReorgDuringFetch { height, .. })
                    if *height == BlockHeight::new(expected)),
                "{outcome:?}",
            ),
            None => assert!(matches!(outcome, Err(SourceError::NodeUnavailable { .. }))),
        }
        assert_eq!(server.batch_sizes(), [3]);
    }
    Ok(())
}

#[tokio::test]
async fn fetch_chain_segment_rejects_batch_responses_with_unknown_ids() -> eyre::Result<()> {
    let blocks = linked_chain(4)?;
    let server = chain_server(&blocks)?;
    server.shape_batch_responses(|_batch_size| vec![BatchResponseShape::ShiftIds(1_000)]);
    let source = regtest_source(&server)?;

    let outcome = fetch_from_first_block(&source, 4).await?;

    assert!(
        matches!(
            &outcome,
            Err(SourceError::SourceProtocolMismatch {
                reason: "invalid JSON-RPC response or request ID",
            })
        ),
        "unexpected outcome: {outcome:?}"
    );
    Ok(())
}

#[tokio::test]
async fn fetch_chain_segment_rejects_a_batch_response_with_fewer_entries() -> eyre::Result<()> {
    let blocks = linked_chain(4)?;
    for shapes in [
        vec![BatchResponseShape::DropLast],
        vec![BatchResponseShape::Reverse, BatchResponseShape::DropLast],
    ] {
        let server = chain_server(&blocks)?;
        server.shape_batch_responses(move |_batch_size| shapes.clone());
        let source = regtest_source(&server)?;

        let outcome = fetch_from_first_block(&source, 4).await?;

        assert!(
            matches!(
                outcome,
                Err(SourceError::SourceProtocolMismatch {
                    reason: "batched block response contained fewer entries than requested",
                })
            ),
            "unexpected outcome: {outcome:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn fetch_chain_segment_rejects_a_batch_response_with_an_extra_duplicate_id()
-> eyre::Result<()> {
    let blocks = linked_chain(4)?;
    let server = chain_server(&blocks)?;
    server.shape_batch_responses(|_batch_size| vec![BatchResponseShape::DuplicateFirst]);
    let source = regtest_source(&server)?;

    let outcome = fetch_from_first_block(&source, 4).await?;

    assert!(
        matches!(
            outcome,
            Err(SourceError::SourceProtocolMismatch {
                reason: "batched block response contained more entries than requested",
            })
        ),
        "unexpected outcome: {outcome:?}"
    );
    Ok(())
}

#[tokio::test]
async fn fetch_chain_segment_rejects_a_duplicate_replacing_a_missing_id() -> eyre::Result<()> {
    let blocks = linked_chain(4)?;
    for refusals in [HashMap::new(), HashMap::from([(1, "height out of range")])] {
        let server = JsonRpcTestServer::start([
            tip_stub(tip_of(&blocks)?),
            getblock_stub(&blocks, refusals),
        ])?;
        server.shape_batch_responses(|_batch_size| {
            vec![
                BatchResponseShape::DropLast,
                BatchResponseShape::DuplicateFirst,
            ]
        });
        let source = regtest_source(&server)?;

        let outcome = fetch_from_first_block(&source, 4).await?;

        assert!(
            matches!(
                outcome,
                Err(SourceError::SourceProtocolMismatch {
                    reason: "batched getblock response repeated a request id",
                })
            ),
            "unexpected outcome: {outcome:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn fetch_chain_segment_preserves_a_node_error_with_an_empty_message() -> eyre::Result<()> {
    let blocks = linked_chain(4)?;
    let server = JsonRpcTestServer::start([
        tip_stub(tip_of(&blocks)?),
        method("getblock").reply(RpcReply::error_with_code(0, "")),
        getblock_stub(&blocks, HashMap::new()),
    ])?;
    let source = regtest_source(&server)?;

    let outcome = fetch_from_first_block(&source, 4).await?;

    assert!(
        matches!(
            &outcome,
            Err(SourceError::BlockUnavailable { height, reason })
                if *height == BlockHeight::new(1) && reason == "getblock: "
        ),
        "unexpected outcome: {outcome:?}"
    );
    Ok(())
}

#[tokio::test]
async fn fetch_chain_segment_maps_a_closed_batch_connection_to_node_unavailable() -> eyre::Result<()>
{
    let blocks = linked_chain(2)?;
    let server = JsonRpcTestServer::start([
        tip_stub(tip_of(&blocks)?),
        method("getblock").reply(RpcReply::close()),
        getblock_stub(&blocks, HashMap::new()),
    ])?;
    let source = regtest_source(&server)?;

    let outcome = fetch_from_first_block(&source, 2).await?;

    assert!(
        matches!(outcome, Err(SourceError::NodeUnavailable { .. })),
        "unexpected outcome: {outcome:?}"
    );
    assert_eq!(server.batch_sizes(), vec![2]);
    assert_eq!(server.requests_for("getblock")?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn fetch_chain_segment_maps_an_http_429_batch_refusal_to_node_rate_limited()
-> eyre::Result<()> {
    let blocks = linked_chain(2)?;
    let server = JsonRpcTestServer::start([
        tip_stub(tip_of(&blocks)?),
        method("getblock").reply(RpcReply::rate_limited()),
    ])?;
    let source = regtest_source(&server)?;

    let outcome = fetch_from_first_block(&source, 2).await?;

    assert!(
        matches!(
            outcome,
            Err(SourceError::NodeRateLimited {
                operation: "batch_getblock"
            })
        ),
        "unexpected outcome: {outcome:?}"
    );
    Ok(())
}

#[tokio::test]
async fn fetch_chain_segment_maps_a_batch_slower_than_the_request_timeout_to_node_unavailable()
-> eyre::Result<()> {
    let blocks = linked_chain(2)?;
    let raw_block_hex = block_at(&blocks, 1)?.raw_block_hex.clone();
    let server = JsonRpcTestServer::start([
        tip_stub(tip_of(&blocks)?),
        method("getblock").reply(RpcReply::delayed(
            Duration::from_secs(2),
            RpcReply::result(json!(raw_block_hex)),
        )),
    ])?;
    let source = ZebraJsonRpcSource::new(
        Network::ZcashRegtest,
        server.url(),
        NodeAuth::None,
        Duration::from_millis(200),
    )?;

    let outcome = fetch_from_first_block(&source, 1).await?;

    assert!(
        matches!(
            &outcome,
            Err(SourceError::NodeUnavailable { reason }) if reason == "Request timeout"
        ),
        "unexpected outcome: {outcome:?}"
    );
    Ok(())
}

#[tokio::test]
async fn fetch_chain_segment_skips_tip_polls_strictly_below_known_settled_window()
-> eyre::Result<()> {
    let blocks = linked_chain(10)?;
    let tip = tip_of(&blocks)?;
    let server = chain_server(&blocks)?;
    let source = regtest_source(&server)?;
    let known_tip = SourceKnownTip::new(tip.height, 4);

    let first_settled = source
        .fetch_chain_segment(
            segment_limits(SourceChainCursor::before_first_block(), 2)?.with_known_tip(known_tip),
        )
        .await?;
    let second_settled = source
        .fetch_chain_segment(
            segment_limits(SourceChainCursor::at_block(block_at(&blocks, 2)?.id), 3)?
                .with_known_tip(known_tip),
        )
        .await?;
    assert_eq!(server.requests_for("getbestblockheightandhash")?.len(), 0);
    assert_eq!(
        connected_block_ids(&first_settled)?,
        vec![block_at(&blocks, 1)?.id, block_at(&blocks, 2)?.id]
    );
    assert_eq!(
        connected_block_ids(&second_settled)?,
        vec![
            block_at(&blocks, 3)?.id,
            block_at(&blocks, 4)?.id,
            block_at(&blocks, 5)?.id,
        ]
    );

    // Crossing into `tip_height - reorg_window` (height 6) must still poll `tip_id`.
    let crossing_boundary = source
        .fetch_chain_segment(
            segment_limits(SourceChainCursor::at_block(block_at(&blocks, 5)?.id), 2)?
                .with_known_tip(known_tip),
        )
        .await?;
    assert_eq!(server.requests_for("getbestblockheightandhash")?.len(), 1);
    assert_eq!(
        connected_block_ids(&crossing_boundary)?,
        vec![block_at(&blocks, 6)?.id, block_at(&blocks, 7)?.id]
    );

    // Short chains (tip <= reorg_window) must never skip `tip_id`.
    let short_chain_tip = SourceKnownTip::new(tip.height, 10);
    let _ = source
        .fetch_chain_segment(
            segment_limits(SourceChainCursor::before_first_block(), 2)?
                .with_known_tip(short_chain_tip),
        )
        .await?;
    assert_eq!(server.requests_for("getbestblockheightandhash")?.len(), 2);
    Ok(())
}

#[tokio::test]
async fn fetch_chain_segment_observes_tip_and_reverts_on_settled_parent_mismatch()
-> eyre::Result<()> {
    let fixture_bytes = fixture_raw_block_bytes()?;
    let block_1 = chain_block(&fixture_bytes, 1, None)?;
    let block_2 = chain_block(
        &fixture_bytes,
        2,
        Some(BlockHash::from_bytes(UNRELATED_PARENT_HASH)),
    )?;
    let mut blocks = vec![block_1.clone(), block_2];
    for height in 3..=10 {
        let parent = blocks
            .last()
            .ok_or_else(|| eyre!("chain should stay non-empty"))?
            .id
            .hash;
        blocks.push(chain_block(&fixture_bytes, height, Some(parent))?);
    }
    let server = chain_server(&blocks)?;
    let source = regtest_source(&server)?;
    let known_tip = SourceKnownTip::new(BlockHeight::new(10), 4);

    let segment = source
        .fetch_chain_segment(
            segment_limits(SourceChainCursor::at_block(block_1.id), 2)?.with_known_tip(known_tip),
        )
        .await?;
    assert_eq!(server.requests_for("getbestblockheightandhash")?.len(), 1);
    assert_eq!(
        segment.updates(),
        &[SourceChainUpdate::reverted_block(block_1.id)]
    );
    Ok(())
}

#[tokio::test]
async fn settled_segment_preserves_chain_mismatch_when_tip_refresh_fails() -> eyre::Result<()> {
    let fixture_bytes = fixture_raw_block_bytes()?;
    let block_1 = chain_block(&fixture_bytes, 1, None)?;
    let block_2 = chain_block(
        &fixture_bytes,
        2,
        Some(BlockHash::from_bytes(UNRELATED_PARENT_HASH)),
    )?;
    let block_3 = chain_block(&fixture_bytes, 3, Some(block_1.id.hash))?;
    let known_tip = SourceKnownTip::new(BlockHeight::new(10), 4);
    for (cursor, limit) in [
        (SourceChainCursor::at_block(block_1.id), 1),
        (SourceChainCursor::before_height(block_2.id.height), 2),
    ] {
        let server = JsonRpcTestServer::start([
            method("getbestblockheightandhash").reply(RpcReply::http_status(503)),
            getblock_stub(&[block_2.clone(), block_3.clone()], HashMap::new()),
        ])?;
        let source = regtest_source(&server)?;
        let outcome = source
            .fetch_chain_segment(segment_limits(cursor, limit)?.with_known_tip(known_tip))
            .await;
        if limit == 1 {
            assert_eq!(
                outcome?.updates(),
                &[SourceChainUpdate::reverted_block(block_1.id)]
            );
        } else {
            assert!(
                matches!(
                    &outcome,
                    Err(SourceError::BlockReorgDuringFetch { height, .. }) if *height == block_3.id.height
                ),
                "{outcome:?}"
            );
        }
        let request_methods: Vec<_> = server
            .requests()?
            .into_iter()
            .map(|request| request.method)
            .collect();
        let mut expected_methods = vec!["getblock"; usize::try_from(limit)?];
        expected_methods.push("getbestblockheightandhash");
        assert_eq!(request_methods, expected_methods);
    }
    Ok(())
}

#[tokio::test]
async fn fetch_chain_segment_falls_back_to_tip_when_settled_assumption_is_stale() -> eyre::Result<()>
{
    let blocks = linked_chain(3)?;
    let server = chain_server(&blocks)?;
    let source = regtest_source(&server)?;
    let stale_known_tip = SourceKnownTip::new(BlockHeight::new(10), 4);

    let segment = source
        .fetch_chain_segment(
            segment_limits(SourceChainCursor::at_block(block_at(&blocks, 1)?.id), 4)?
                .with_known_tip(stale_known_tip),
        )
        .await?;
    assert_eq!(server.requests_for("getbestblockheightandhash")?.len(), 1);
    assert_eq!(
        connected_block_ids(&segment)?,
        vec![block_at(&blocks, 2)?.id, block_at(&blocks, 3)?.id]
    );
    Ok(())
}

#[tokio::test]
async fn fetch_chain_segment_streaming_visitor_preserves_non_string_and_error_mapping()
-> eyre::Result<()> {
    let blocks = linked_chain(2)?;
    let tip = tip_of(&blocks)?;
    let non_string_server = JsonRpcTestServer::start([
        tip_stub(tip),
        method("getblock").reply(RpcReply::result(json!({ "unexpected": true }))),
    ])?;
    let non_string_source = regtest_source(&non_string_server)?;
    let non_string_outcome = fetch_from_first_block(&non_string_source, 2).await?;
    assert!(
        matches!(
            non_string_outcome,
            Err(SourceError::SourceProtocolMismatch {
                reason: "batched getblock response is not a hex string"
            })
        ),
        "unexpected non-string outcome: {non_string_outcome:?}"
    );

    let invalid_hex_server = JsonRpcTestServer::start([
        tip_stub(tip),
        method("getblock").reply(RpcReply::result(json!("0x0011"))),
    ])?;
    let invalid_hex_source = regtest_source(&invalid_hex_server)?;
    let invalid_hex_outcome = fetch_from_first_block(&invalid_hex_source, 1).await?;
    assert!(
        matches!(
            invalid_hex_outcome,
            Err(SourceError::InvalidRawBlockHex {
                source: hex::FromHexError::InvalidHexCharacter { c: 'x', index: 1 }
            })
        ),
        "unexpected invalid hex outcome: {invalid_hex_outcome:?}"
    );
    Ok(())
}
