#![allow(
    missing_docs,
    reason = "Integration test names describe the behavior under test."
)]

use std::{collections::HashSet, num::NonZeroU64, time::Duration};

use eyre::eyre;
use futures_util::StreamExt as _;
use incrementalmerkletree::{
    Position,
    frontier::{CommitmentTree, Frontier},
};
use orchard::tree::MerkleHashOrchard;
use sapling::Node as SaplingNode;
use serde_json::{Value, json};
use zcash_primitives::merkle_tree::write_commitment_tree;
use zinder_core::{
    BlockHash, BlockHeight, BlockId, BroadcastAccepted, ConsensusBranchId, Network,
    NetworkUpgradeActivation, NetworkUpgradeActivations, RawTransactionBytes, ShieldedProtocol,
    SubtreeRootIndex, SubtreeRootRange, TransactionBroadcastOutcome, TransactionId,
};
use zinder_source::{
    CookieSource, JsonRpcMempoolSource, MempoolSource, NodeAuth, NodeCapability, NodeHealthConfig,
    NodeSource, NodeStorageMode, SourceError, SourceFailureClass, TransactionBroadcaster,
    UPSTREAM_HEALTH_REASON_ESTIMATED_GAP_ABOVE_FLOOR,
    UPSTREAM_HEALTH_REASON_VERIFICATION_PROGRESS_BELOW_FLOOR,
    UPSTREAM_HEALTH_SOURCE_VERIFICATION_PROGRESS_FALLBACK, ZebraJsonRpcSource,
    decode_rpc_block_hash,
};
use zinder_testkit::{JsonRpcTestServer, LogCapture, RpcReply, method};

fn regtest_source(server: &JsonRpcTestServer) -> Result<ZebraJsonRpcSource, SourceError> {
    ZebraJsonRpcSource::new(
        Network::ZcashRegtest,
        server.url(),
        NodeAuth::None,
        Duration::from_secs(5),
    )
}

fn testnet_source(server: &JsonRpcTestServer) -> Result<ZebraJsonRpcSource, SourceError> {
    ZebraJsonRpcSource::new(
        Network::ZcashTestnet,
        server.url(),
        NodeAuth::None,
        Duration::from_secs(5),
    )
}

#[tokio::test]
async fn mined_transaction_bytes_require_a_matching_id_and_best_chain_location() -> eyre::Result<()>
{
    let id = TransactionId::from_bytes([0x12; 32]);
    let txid = zinder_core::wire::encode_rpc_transaction_id_hex(id);
    let hash = "ab".repeat(32);
    let good = json!({"txid": txid, "height": 5, "blockhash": hash, "hex": "0102"});
    let replies = [
        RpcReply::result(good.clone()),
        RpcReply::result(json!({"txid": txid,"hex":"0102"})),
        RpcReply::result(json!({"txid": txid,"height":-1,"blockhash":hash,"hex":"0102"})),
        RpcReply::error_with_code(-5, "transaction not found"),
    ];
    let malformed = [
        ("txid", json!("ab".repeat(32))),
        ("height", json!(u64::from(u32::MAX) + 1)),
        ("blockhash", Value::Null),
        ("hex", json!("zz")),
        ("hex", json!("")),
    ];
    let server = JsonRpcTestServer::start(
        replies
            .into_iter()
            .chain(malformed.map(|(key, field)| {
                let mut reply = good.clone();
                reply[key] = field;
                RpcReply::result(reply)
            }))
            .map(|reply| method("getrawtransaction").reply(reply)),
    )?;
    let source = regtest_source(&server)?;
    assert_eq!(
        source.fetch_mined_transaction_bytes(id).await?,
        Some((
            BlockId::new(BlockHeight::new(5), decode_rpc_block_hash(&hash)?),
            vec![1, 2]
        ))
    );
    for _ in 0..3 {
        assert!(source.fetch_mined_transaction_bytes(id).await?.is_none());
    }
    for _ in 0..5 {
        assert!(matches!(
            source.fetch_mined_transaction_bytes(id).await,
            Err(SourceError::SourceProtocolMismatch { .. }
                | SourceError::InvalidRawTransactionHex { .. })
        ));
    }
    let calls = server.requests_for("getrawtransaction")?;
    assert_eq!(calls.len(), 9);
    assert!(calls.iter().all(|call| call.params == json!([txid, 1])));
    Ok(())
}

#[tokio::test]
async fn fetch_block_at_uses_expected_json_rpc_methods_and_basic_auth() -> eyre::Result<()> {
    // `fetch_block_at` keys the required RPCs on the requested height
    // directly; no separate `getblockhash` or redundant `getblockheader`
    // round trip. Pin the method set and parameter shape since operators
    // read both through tracing.
    let fixture = fixture_block()?;
    let server = JsonRpcTestServer::start([
        method("getblock").reply(RpcReply::result(json!(fixture["raw_block_hex"])))
    ])?;
    let source = ZebraJsonRpcSource::new(
        Network::ZcashRegtest,
        server.url(),
        NodeAuth::basic("zebra", "zebra"),
        Duration::from_secs(5),
    )?;

    let source_block = source.fetch_block_at(BlockHeight::new(1)).await?;
    let requests = server.requests()?;

    assert_eq!(source_block.height, BlockHeight::new(1));
    assert_eq!(
        source_block.hash,
        decode_rpc_block_hash(string_field(&fixture, "hash")?)?
    );
    let methods_called: HashSet<String> = requests.iter().map(|r| r.method.clone()).collect();
    let expected: HashSet<String> = std::iter::once("getblock").map(str::to_owned).collect();
    assert_eq!(
        methods_called, expected,
        "the block-fetch RPC keys on the height directly; tree state is fetched through its own checkpoint path",
    );
    assert!(
        server.requests_for("getblockhash")?.is_empty(),
        "`getblockhash` must not be called by the fetch path",
    );
    assert!(
        server.requests_for("getblockheader")?.is_empty(),
        "`getblockheader` must not be called by the fetch path",
    );
    assert_eq!(server.requests_for("getblock")?[0].params, json!(["1", 0]),);
    assert!(
        server.requests_for("z_gettreestate")?.is_empty(),
        "`z_gettreestate` must not be called by the raw block fetch path",
    );
    assert!(
        requests
            .iter()
            .all(|request| { request.authorization.as_deref() == Some("Basic emVicmE6emVicmE=") })
    );

    Ok(())
}

#[tokio::test]
async fn json_rpc_error_maps_to_block_unavailable_with_view_changed_class() -> eyre::Result<()> {
    // Zebra's "height out of range" surfaces when the upstream's best
    // chain shifted between the parallel calls. The error rides on any
    // height-keyed block-fetch call. The adapter classifies it as
    // UpstreamViewChanged so the loop treats it as a recoverable signal
    // instead of a fatal exit.
    let server = JsonRpcTestServer::start([
        method("getblock").reply(RpcReply::error("height out of range"))
    ])?;
    let source = regtest_source(&server)?;

    let error = match source.fetch_block_at(BlockHeight::new(1)).await {
        Ok(source_block) => {
            return Err(eyre!("expected fetch error, got {source_block:?}"));
        }
        Err(error) => error,
    };

    assert!(matches!(
        error,
        SourceError::BlockUnavailable { height, .. } if height == BlockHeight::new(1)
    ));
    assert_eq!(
        error.upstream_classification(),
        zinder_source::SourceFailureClass::UpstreamViewChanged,
    );

    Ok(())
}

#[tokio::test]
async fn json_rpc_warming_up_error_keeps_block_unavailable_classification() -> eyre::Result<()> {
    // Warming-up on the block payload path classifies as UpstreamViewChanged
    // so the loop recovers.
    let server = JsonRpcTestServer::start([
        method("getblock").reply(RpcReply::error_with_code(-28, "node warming up"))
    ])?;
    let source = regtest_source(&server)?;

    let error = match source.fetch_block_at(BlockHeight::new(1)).await {
        Ok(source_block) => {
            return Err(eyre!("expected fetch error, got {source_block:?}"));
        }
        Err(error) => error,
    };

    assert!(matches!(
        error,
        SourceError::BlockUnavailable { height, .. } if height == BlockHeight::new(1)
    ));
    assert_eq!(
        error.upstream_classification(),
        zinder_source::SourceFailureClass::UpstreamViewChanged,
    );

    Ok(())
}

#[tokio::test]
async fn missing_json_rpc_result_maps_to_protocol_mismatch() -> eyre::Result<()> {
    let server = JsonRpcTestServer::start([method("getblock").reply(RpcReply::empty())])?;
    let source = regtest_source(&server)?;

    let error = match source.fetch_block_at(BlockHeight::new(1)).await {
        Ok(source_block) => {
            return Err(eyre!("expected fetch error, got {source_block:?}"));
        }
        Err(error) => error,
    };

    assert!(matches!(error, SourceError::SourceProtocolMismatch { .. }));

    Ok(())
}

#[tokio::test]
async fn malformed_tip_is_a_protocol_mismatch_for_chain_reads_only() -> eyre::Result<()> {
    for unreadable_envelope in [false, true] {
        let server = JsonRpcTestServer::start([method("getbestblockheightandhash").reply_with(
            move |_| {
                if unreadable_envelope {
                    RpcReply::RawBody("<html>Maintenance</html>".to_owned())
                } else {
                    RpcReply::result(json!({ "height": "ten" }))
                }
            },
        )])?;
        let source = regtest_source(&server)?;
        assert!(matches!(
            source.tip_id().await,
            Err(SourceError::SourceProtocolMismatch { .. })
        ));
        assert!(matches!(
            source.probe_tip_id().await,
            Err(SourceError::NodeUnavailable { .. })
        ));

        let mut events = JsonRpcMempoolSource::new(source).events().await?;
        let event = tokio::time::timeout(Duration::from_secs(5), events.next()).await?;
        assert!(matches!(
            event,
            Some(Err(SourceError::NodeUnavailable { .. }))
        ));
    }
    Ok(())
}

#[tokio::test]
async fn json_rpc_response_size_limit_is_configurable() -> eyre::Result<()> {
    let server = JsonRpcTestServer::start([method("getbestblockheightandhash").reply(
        RpcReply::result(json!({
            "height": 1,
            "hash": vec![0_u8; 32],
        })),
    )])?;
    let source = ZebraJsonRpcSource::with_options(
        Network::ZcashRegtest,
        server.url(),
        NodeAuth::None,
        zinder_source::ZebraJsonRpcSourceOptions {
            request_timeout: Duration::from_secs(5),
            max_response_bytes: NonZeroU64::MIN,
            broadcast_timeout: None,
            ..zinder_source::ZebraJsonRpcSourceOptions::default()
        },
    )?;

    let error = match source.tip_id().await {
        Ok(tip_id) => {
            return Err(eyre!("expected response limit error, got {tip_id:?}"));
        }
        Err(error) => error,
    };

    assert!(matches!(
        error,
        SourceError::SourceResponseTooLarge {
            operation: "getbestblockheightandhash",
            max_response_bytes: 1,
        }
    ));
    assert_eq!(
        error.upstream_classification(),
        zinder_source::SourceFailureClass::Configuration,
    );

    Ok(())
}

#[tokio::test]
async fn http_503_marks_node_unavailable_retryable() -> eyre::Result<()> {
    let server = JsonRpcTestServer::start([
        method("getbestblockheightandhash").reply(RpcReply::http_status(503))
    ])?;
    let source = regtest_source(&server)?;

    let error = match source.tip_id().await {
        Ok(tip_id) => {
            return Err(eyre!("expected HTTP status error, got {tip_id:?}"));
        }
        Err(error) => error,
    };

    assert!(matches!(error, SourceError::NodeUnavailable { .. }));
    assert_eq!(
        error.upstream_classification(),
        zinder_source::SourceFailureClass::NodeUnreachable,
    );

    Ok(())
}

#[tokio::test]
async fn http_401_credential_refusal_marks_node_unavailable() -> eyre::Result<()> {
    // Zebra 7.1.0 and later answer missing or stale cookie credentials with
    // HTTP 401 and a JSON-RPC error body. Every call keeps the transport class,
    // including a block read whose JSON-RPC errors map to a changed view.
    let server = JsonRpcTestServer::start([
        method("getbestblockheightandhash").reply(RpcReply::unauthenticated()),
        method("getblock").reply(RpcReply::unauthenticated()),
    ])?;
    let source = regtest_source(&server)?;

    let tip_error = match source.tip_id().await {
        Ok(tip_id) => return Err(eyre!("expected credential refusal, got {tip_id:?}")),
        Err(error) => error,
    };
    let block_error = match source.fetch_block_at(BlockHeight::new(1)).await {
        Ok(source_block) => {
            return Err(eyre!("expected credential refusal, got {source_block:?}"));
        }
        Err(error) => error,
    };

    for error in [tip_error, block_error] {
        assert!(
            matches!(&error, SourceError::NodeUnavailable { reason } if reason.contains("HTTP 401")),
            "credential refusal must name HTTP 401, got {error:?}"
        );
        assert_eq!(
            error.upstream_classification(),
            zinder_source::SourceFailureClass::NodeUnreachable,
        );
    }

    Ok(())
}

#[tokio::test]
async fn cookie_refusal_reconnects_with_the_rotated_cookie() -> eyre::Result<()> {
    // Zebra writes a new cookie when it restarts and then refuses the old one
    // with HTTP 401. Consecutive refusals rebuild the client, which must read
    // the cookie file again instead of replaying the startup credentials.
    const ATTEMPTS: usize = 40;
    const STARTUP_AUTHORIZATION: &str = "Basic X19jb29raWVfXzpiZWZvcmUtcmVzdGFydA==";
    const ROTATED_AUTHORIZATION: &str = "Basic X19jb29raWVfXzphZnRlci1yZXN0YXJ0";

    let server = JsonRpcTestServer::start(
        (0..ATTEMPTS)
            .map(|_| method("getbestblockheightandhash").reply(RpcReply::unauthenticated())),
    )?;
    let cookie_dir = tempfile::tempdir()?;
    let cookie_path = cookie_dir.path().join(".cookie");
    std::fs::write(&cookie_path, "__cookie__:before-restart")?;
    let source = ZebraJsonRpcSource::new(
        Network::ZcashRegtest,
        server.url(),
        NodeAuth::Cookie(CookieSource::File(cookie_path.clone())),
        Duration::from_secs(5),
    )?;

    if let Ok(tip_id) = source.tip_id().await {
        return Err(eyre!("expected credential refusal, got {tip_id:?}"));
    }
    std::fs::write(&cookie_path, "__cookie__:after-restart")?;

    let mut sent_rotated_cookie = false;
    for _ in 1..ATTEMPTS {
        match source.tip_id().await {
            Ok(tip_id) => return Err(eyre!("expected credential refusal, got {tip_id:?}")),
            Err(error) => assert!(matches!(error, SourceError::NodeUnavailable { .. })),
        }
        let latest_authorization = server
            .requests()?
            .last()
            .and_then(|request| request.authorization.clone());
        if latest_authorization.as_deref() == Some(ROTATED_AUTHORIZATION) {
            sent_rotated_cookie = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    assert!(
        sent_rotated_cookie,
        "repeated HTTP 401 refusals must rebuild the client with the rotated cookie"
    );
    let requests = server.requests()?;
    assert!(
        requests
            .iter()
            .take(3)
            .all(|request| request.authorization.as_deref() == Some(STARTUP_AUTHORIZATION)),
        "the client keeps its credentials until consecutive refusals rebuild it"
    );

    Ok(())
}

/// A source built before its node wrote the cookie file waits for the file.
///
/// Construction succeeds, each request fails without reaching the node until
/// the file holds credentials, and the next request then carries them.
#[tokio::test]
async fn cookie_file_written_after_construction_is_read_on_the_next_request() -> eyre::Result<()> {
    const AUTHORIZATION: &str = "Basic X19jb29raWVfXzphZnRlci1zdGFydA==";

    let server = JsonRpcTestServer::start([
        method("getblockchaininfo").reply(RpcReply::result(json!({ "upgrades": {} })))
    ])?;
    let cookie_dir = tempfile::tempdir()?;
    let cookie_path = cookie_dir.path().join(".cookie");
    let source = ZebraJsonRpcSource::new(
        Network::ZcashRegtest,
        server.url(),
        NodeAuth::cookie_file(&cookie_path),
        Duration::from_secs(5),
    )?;

    let missing = source.fetch_network_upgrade_activations().await.err();
    std::fs::write(&cookie_path, "\n")?;
    let empty = source.fetch_network_upgrade_activations().await.err();
    assert!(
        server.requests()?.is_empty(),
        "no request reaches the node before its cookie file holds credentials"
    );
    std::fs::write(&cookie_path, "__cookie__:after-start")?;
    source.fetch_network_upgrade_activations().await?;

    for (error, reason) in [
        (missing, "cookie source could not be read"),
        (empty, "cookie credentials are empty"),
    ] {
        assert!(
            matches!(&error, Some(SourceError::NodeUnavailable { reason: actual }) if actual.contains(reason)),
            "expected a node-unavailable cookie failure naming {reason:?}, got {error:?}"
        );
    }
    let requests = server.requests()?;
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].authorization.as_deref(), Some(AUTHORIZATION));
    Ok(())
}

/// Inline cookie credentials come from configuration, so empty ones still
/// fail construction instead of being awaited like a cookie file.
#[test]
fn empty_inline_cookie_fails_construction() {
    let outcome = ZebraJsonRpcSource::new(
        Network::ZcashRegtest,
        "http://127.0.0.1:1",
        NodeAuth::cookie_inline(String::new()),
        Duration::from_secs(5),
    );

    assert!(matches!(outcome, Err(SourceError::NodeUnavailable { .. })));
}

#[tokio::test]
async fn json_rpc_warming_up_error_marks_tip_node_unreachable() -> eyre::Result<()> {
    let server = JsonRpcTestServer::start([method("getbestblockheightandhash")
        .reply(RpcReply::error_with_code(-28, "node warming up"))])?;
    let source = regtest_source(&server)?;

    let error = match source.tip_id().await {
        Ok(tip_id) => {
            return Err(eyre!("expected tip error, got {tip_id:?}"));
        }
        Err(error) => error,
    };

    assert!(matches!(error, SourceError::NodeUnavailable { .. }));
    assert_eq!(
        error.upstream_classification(),
        zinder_source::SourceFailureClass::NodeUnreachable,
    );

    Ok(())
}

#[tokio::test]
async fn tip_id_uses_atomic_height_and_hash_observation() -> eyre::Result<()> {
    let fixture = fixture_block()?;
    let expected_hash = decode_rpc_block_hash(string_field(&fixture, "hash")?)?;
    let server = JsonRpcTestServer::start([method("getbestblockheightandhash").reply(
        RpcReply::result(json!({
            "height": fixture["height"],
            "hash": expected_hash.as_bytes(),
        })),
    )])?;
    let source = regtest_source(&server)?;

    let tip_id = source.tip_id().await?;

    assert_eq!(tip_id.height, BlockHeight::new(1));
    assert_eq!(tip_id.hash, expected_hash);
    let requests = server.requests()?;
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "getbestblockheightandhash");
    assert_eq!(
        server.requests_for("getbestblockheightandhash")?[0].params,
        Value::Null
    );

    Ok(())
}

#[tokio::test]
async fn bad_raw_block_hex_maps_to_invalid_raw_block_hex() -> eyre::Result<()> {
    let server =
        JsonRpcTestServer::start([method("getblock").reply(RpcReply::result(json!("not-hex")))])?;
    let source = regtest_source(&server)?;

    let error = match source.fetch_block_at(BlockHeight::new(1)).await {
        Ok(source_block) => {
            return Err(eyre!("expected fetch error, got {source_block:?}"));
        }
        Err(error) => error,
    };

    assert!(matches!(error, SourceError::InvalidRawBlockHex { .. }));

    Ok(())
}

#[tokio::test]
async fn non_hex_checkpoint_final_root_has_typed_source_error() -> eyre::Result<()> {
    let (_, final_state) = one_leaf_sapling_frontier_rpc_parts()?;
    let result = fetch_checkpoint_response(
        checkpoint_response(Some("not-hex"), Some(&final_state)),
        &checkpoint_activations(1, 200)?,
    )
    .await?;

    assert!(matches!(
        result,
        Err(SourceError::InvalidFinalNoteCommitmentRootHex {
            protocol: ShieldedProtocol::Sapling,
            ..
        })
    ));

    Ok(())
}

#[tokio::test]
async fn wrong_length_checkpoint_final_root_has_typed_source_error() -> eyre::Result<()> {
    let (_, final_state) = one_leaf_sapling_frontier_rpc_parts()?;
    let result = fetch_checkpoint_response(
        checkpoint_response(Some("abcd"), Some(&final_state)),
        &checkpoint_activations(1, 200)?,
    )
    .await?;

    assert!(matches!(
        result,
        Err(SourceError::InvalidFinalNoteCommitmentRootLength {
            protocol: ShieldedProtocol::Sapling,
            byte_count: 2,
        })
    ));

    Ok(())
}

#[tokio::test]
async fn zebra_json_rpc_advertises_transaction_broadcast() -> eyre::Result<()> {
    let source = ZebraJsonRpcSource::new(
        Network::ZcashRegtest,
        "http://127.0.0.1:18232",
        NodeAuth::None,
        Duration::from_secs(5),
    )?;

    assert!(
        source
            .capabilities()
            .supports(NodeCapability::TransactionBroadcast)
    );

    Ok(())
}

#[tokio::test]
async fn zebra_json_rpc_advertises_subtree_roots() -> eyre::Result<()> {
    let source = ZebraJsonRpcSource::new(
        Network::ZcashRegtest,
        "http://127.0.0.1:18232",
        NodeAuth::None,
        Duration::from_secs(5),
    )?;

    assert!(source.capabilities().supports(NodeCapability::SubtreeRoots));

    Ok(())
}

#[tokio::test]
async fn fetch_subtree_roots_uses_expected_json_rpc_request() -> eyre::Result<()> {
    let server = JsonRpcTestServer::start([method("z_getsubtreesbyindex").reply(
        RpcReply::result(json!({
            "pool": "sapling",
            "start_index": 4,
            "subtrees": [
                {
                    "root": "1111111111111111111111111111111111111111111111111111111111111111",
                    "end_height": 558_822
                },
                {
                    "root": "2222222222222222222222222222222222222222222222222222222222222222",
                    "end_height": 670_209
                }
            ]
        })),
    )])?;
    let source = ZebraJsonRpcSource::new(
        Network::ZcashRegtest,
        server.url(),
        NodeAuth::basic("zebra", "zebra"),
        Duration::from_secs(5),
    )?;

    let subtree_roots = source
        .fetch_subtree_roots(
            ShieldedProtocol::Sapling,
            SubtreeRootIndex::new(4),
            std::num::NonZeroU32::new(2).ok_or_else(|| eyre!("invalid max entries"))?,
        )
        .await?;
    let requests = server.requests_for("z_getsubtreesbyindex")?;

    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].params, json!(["sapling", 4, 2]));
    assert_eq!(
        requests[0].authorization.as_deref(),
        Some("Basic emVicmE6emVicmE=")
    );
    assert_eq!(subtree_roots.protocol, ShieldedProtocol::Sapling);
    assert_eq!(subtree_roots.start_index, SubtreeRootIndex::new(4));
    assert_eq!(subtree_roots.subtree_roots.len(), 2);
    assert_eq!(
        subtree_roots.subtree_roots[0].subtree_index,
        SubtreeRootIndex::new(4)
    );
    assert_eq!(
        subtree_roots.subtree_roots[0].root_hash.as_bytes(),
        [0x11; 32]
    );
    assert_eq!(
        subtree_roots.subtree_roots[0].completing_block_height,
        BlockHeight::new(558_822)
    );
    assert_eq!(
        subtree_roots.subtree_roots[1].subtree_index,
        SubtreeRootIndex::new(5)
    );
    assert_eq!(
        subtree_roots.subtree_roots[1].root_hash.as_bytes(),
        [0x22; 32]
    );
    assert_eq!(
        subtree_roots.subtree_roots[1].completing_block_height,
        BlockHeight::new(670_209)
    );

    Ok(())
}

#[tokio::test]
async fn fetch_subtree_root_range_requires_every_requested_root() -> eyre::Result<()> {
    let server = JsonRpcTestServer::start([method("z_getsubtreesbyindex").reply(
        RpcReply::result(json!({
            "pool": "orchard",
            "start_index": 9,
            "subtrees": [
                {
                    "root": "3333333333333333333333333333333333333333333333333333333333333333",
                    "end_height": 1_687_104
                },
                {
                    "root": "4444444444444444444444444444444444444444444444444444444444444444",
                    "end_height": 1_689_227
                }
            ]
        })),
    )])?;
    let source = regtest_source(&server)?;
    let requested_range = SubtreeRootRange::new(
        ShieldedProtocol::Orchard,
        SubtreeRootIndex::new(9),
        std::num::NonZeroU32::new(2).ok_or_else(|| eyre!("invalid root count"))?,
    );

    let subtree_roots = source.fetch_subtree_root_range(requested_range).await?;
    let requests = server.requests_for("z_getsubtreesbyindex")?;

    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].params, json!(["orchard", 9, 2]));
    assert_eq!(subtree_roots.protocol, ShieldedProtocol::Orchard);
    assert_eq!(subtree_roots.start_index, SubtreeRootIndex::new(9));
    assert_eq!(subtree_roots.subtree_roots.len(), 2);

    Ok(())
}

#[tokio::test]
async fn fetch_subtree_root_range_rejects_incomplete_response() -> eyre::Result<()> {
    let server = JsonRpcTestServer::start([method("z_getsubtreesbyindex").reply(
        RpcReply::result(json!({
            "pool": "sapling",
            "start_index": 4,
            "subtrees": [{
                "root": "1111111111111111111111111111111111111111111111111111111111111111",
                "end_height": 558_822
            }]
        })),
    )])?;
    let source = regtest_source(&server)?;
    let requested_range = SubtreeRootRange::new(
        ShieldedProtocol::Sapling,
        SubtreeRootIndex::new(4),
        std::num::NonZeroU32::new(2).ok_or_else(|| eyre!("invalid root count"))?,
    );

    let outcome = source.fetch_subtree_root_range(requested_range).await;

    assert!(matches!(
        outcome,
        Err(SourceError::SubtreeRootsUnavailable {
            protocol: ShieldedProtocol::Sapling,
            start_index,
            ..
        }) if start_index == SubtreeRootIndex::new(4)
    ));
    assert_eq!(server.requests_for("z_getsubtreesbyindex")?.len(), 1);

    Ok(())
}

#[tokio::test]
async fn fetch_subtree_roots_rejects_response_above_requested_bound() -> eyre::Result<()> {
    let server = JsonRpcTestServer::start([method("z_getsubtreesbyindex").reply(
        RpcReply::result(json!({
            "pool": "sapling",
            "start_index": 0,
            "subtrees": [
                {
                    "root": "1111111111111111111111111111111111111111111111111111111111111111",
                    "end_height": 558_822
                },
                {
                    "root": "2222222222222222222222222222222222222222222222222222222222222222",
                    "end_height": 670_209
                }
            ]
        })),
    )])?;
    let source = regtest_source(&server)?;

    let outcome = source
        .fetch_subtree_roots(
            ShieldedProtocol::Sapling,
            SubtreeRootIndex::new(0),
            std::num::NonZeroU32::new(1).ok_or_else(|| eyre!("invalid max entries"))?,
        )
        .await;

    assert!(matches!(
        outcome,
        Err(SourceError::SourceProtocolMismatch { .. })
    ));

    Ok(())
}

#[tokio::test]
async fn fetch_subtree_roots_rejects_descending_completion_heights() -> eyre::Result<()> {
    let server = JsonRpcTestServer::start([method("z_getsubtreesbyindex").reply(
        RpcReply::result(json!({
            "pool": "sapling",
            "start_index": 0,
            "subtrees": [
                {
                    "root": "1111111111111111111111111111111111111111111111111111111111111111",
                    "end_height": 670_209
                },
                {
                    "root": "2222222222222222222222222222222222222222222222222222222222222222",
                    "end_height": 558_822
                }
            ]
        })),
    )])?;
    let source = regtest_source(&server)?;

    let outcome = source
        .fetch_subtree_roots(
            ShieldedProtocol::Sapling,
            SubtreeRootIndex::new(0),
            std::num::NonZeroU32::new(2).ok_or_else(|| eyre!("invalid max entries"))?,
        )
        .await;

    assert!(matches!(
        outcome,
        Err(SourceError::SourceProtocolMismatch { .. })
    ));

    Ok(())
}

#[tokio::test]
async fn json_rpc_warming_up_error_marks_subtree_source_unreachable() -> eyre::Result<()> {
    let server = JsonRpcTestServer::start([
        method("z_getsubtreesbyindex").reply(RpcReply::error_with_code(-28, "node warming up"))
    ])?;
    let source = regtest_source(&server)?;

    let error = match source
        .fetch_subtree_roots(
            ShieldedProtocol::Sapling,
            SubtreeRootIndex::new(0),
            std::num::NonZeroU32::new(1).ok_or_else(|| eyre!("invalid max entries"))?,
        )
        .await
    {
        Ok(subtree_roots) => {
            return Err(eyre!("expected subtree roots error, got {subtree_roots:?}"));
        }
        Err(error) => error,
    };

    assert!(matches!(error, SourceError::NodeUnavailable { .. }));
    assert_eq!(
        error.upstream_classification(),
        zinder_source::SourceFailureClass::NodeUnreachable,
    );

    Ok(())
}

#[tokio::test]
async fn broadcast_transaction_maps_success_to_transaction_id() -> eyre::Result<()> {
    let display_transaction_id = "1111111111111111111111111111111111111111111111111111111111111111";
    let server = JsonRpcTestServer::start([
        method("sendrawtransaction").reply(RpcReply::result(json!(display_transaction_id)))
    ])?;
    let source = ZebraJsonRpcSource::new(
        Network::ZcashRegtest,
        server.url(),
        NodeAuth::basic("zebra", "zebra"),
        Duration::from_secs(5),
    )?;

    let broadcast_outcome = source
        .broadcast_transaction(RawTransactionBytes::new([0x00, 0x01, 0x02]))
        .await?;
    let requests = server.requests_for("sendrawtransaction")?;

    assert_eq!(
        broadcast_outcome,
        TransactionBroadcastOutcome::Accepted(BroadcastAccepted {
            transaction_id: TransactionId::from_bytes([0x11; 32]),
        })
    );
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].params, json!(["000102"]));
    assert_eq!(
        requests[0].authorization.as_deref(),
        Some("Basic emVicmE6emVicmE=")
    );

    Ok(())
}

#[tokio::test]
async fn broadcast_transaction_classifies_invalid_encoding() -> eyre::Result<()> {
    let server = JsonRpcTestServer::start([
        method("sendrawtransaction").reply(RpcReply::error_with_code(-22, "TX decode failed"))
    ])?;
    let source = regtest_source(&server)?;

    let broadcast_outcome = source
        .broadcast_transaction(RawTransactionBytes::new([0x00]))
        .await?;

    assert!(matches!(
        broadcast_outcome,
        TransactionBroadcastOutcome::InvalidEncoding(invalid_encoding)
            if invalid_encoding.error_code == Some(-22)
                && invalid_encoding.message == "TX decode failed"
    ));

    Ok(())
}

#[tokio::test]
async fn broadcast_transaction_classifies_duplicate() -> eyre::Result<()> {
    let server =
        JsonRpcTestServer::start([
            method("sendrawtransaction").reply(RpcReply::error_with_code(
                -27,
                "transaction already in mempool",
            )),
        ])?;
    let source = regtest_source(&server)?;

    let broadcast_outcome = source
        .broadcast_transaction(RawTransactionBytes::new([0x01]))
        .await?;

    assert!(matches!(
        broadcast_outcome,
        TransactionBroadcastOutcome::Duplicate(duplicate)
            if duplicate.error_code == Some(-27)
                && duplicate.message == "transaction already in mempool"
    ));

    Ok(())
}

#[tokio::test]
async fn broadcast_transaction_classifies_mempool_duplicate_message() -> eyre::Result<()> {
    let server =
        JsonRpcTestServer::start([
            method("sendrawtransaction").reply(RpcReply::error_with_code(
                -1,
                "transaction already exists in mempool",
            )),
        ])?;
    let source = regtest_source(&server)?;

    let broadcast_outcome = source
        .broadcast_transaction(RawTransactionBytes::new([0x01]))
        .await?;

    assert!(matches!(
        broadcast_outcome,
        TransactionBroadcastOutcome::Duplicate(duplicate)
            if duplicate.error_code == Some(-1)
                && duplicate.message == "transaction already exists in mempool"
    ));

    Ok(())
}

#[tokio::test]
async fn broadcast_transaction_classifies_state_duplicate_message() -> eyre::Result<()> {
    for (code, message) in [
        (
            -25,
            "failed to validate tx: WtxId(\"private\"), error: transaction is already in state",
        ),
        (
            -1,
            "any transaction with the same effects will be rejected from the mempool until a chain reset: transaction was committed to the best chain",
        ),
    ] {
        let server = JsonRpcTestServer::start([
            method("sendrawtransaction").reply(RpcReply::error_with_code(code, message))
        ])?;
        let outcome = regtest_source(&server)?
            .broadcast_transaction(RawTransactionBytes::new([0x01]))
            .await?;
        assert!(matches!(
            outcome,
            TransactionBroadcastOutcome::Duplicate(duplicate)
                if duplicate.error_code == Some(code) && duplicate.message == message
        ));
    }
    Ok(())
}

#[tokio::test]
async fn broadcast_transaction_does_not_classify_unknown_as_duplicate() -> eyre::Result<()> {
    let server = JsonRpcTestServer::start([method("sendrawtransaction")
        .reply(RpcReply::error_with_code(-8, "transaction unknown to node"))])?;
    let source = regtest_source(&server)?;

    let broadcast_outcome = source
        .broadcast_transaction(RawTransactionBytes::new([0x01]))
        .await?;

    assert!(matches!(
        broadcast_outcome,
        TransactionBroadcastOutcome::Rejected(rejected)
            if rejected.error_code == Some(-8)
                && rejected.message == "transaction unknown to node"
    ));

    Ok(())
}

#[tokio::test]
async fn broadcast_transaction_without_error_code_returns_unknown() -> eyre::Result<()> {
    let server = JsonRpcTestServer::start([method("sendrawtransaction").reply(
        RpcReply::error_without_code("duplicate field contains a hex branch id already checked"),
    )])?;
    let source = regtest_source(&server)?;

    let broadcast_outcome = source
        .broadcast_transaction(RawTransactionBytes::new([0x01]))
        .await?;

    // jsonrpsee's ErrorObject requires a code; an error without one comes
    // through as a rejected/unclassified result via the broadcast classifier.
    assert!(matches!(
        broadcast_outcome,
        TransactionBroadcastOutcome::Rejected(_) | TransactionBroadcastOutcome::Unknown(_),
    ));

    Ok(())
}

#[tokio::test]
async fn build_identity_preserves_each_reported_getinfo_field() -> eyre::Result<()> {
    use zinder_source::BroadcastNodeProbe as _;

    let longest = "b".repeat(256);
    for (reply, build, subversion) in [
        (
            json!({"build": "v1.2+abcd", "subversion": "/Node:1.2/", "version": 42}),
            "v1.2+abcd",
            "/Node:1.2/",
        ),
        (json!({"subversion": "/Other:2/"}), "", "/Other:2/"),
        (json!({"build": "2.0", "subversion": null}), "2.0", ""),
        (
            json!({"build": longest, "subversion": "é".repeat(129)}),
            longest.as_str(),
            "",
        ),
        (
            json!({"build": "b".repeat(257), "subversion": "/Node:1/"}),
            "",
            "/Node:1/",
        ),
        (json!({}), "", ""),
    ] {
        let server = JsonRpcTestServer::start([method("getinfo").reply(RpcReply::result(reply))])?;
        let identity = regtest_source(&server)?.fetch_build_identity().await?;
        assert_eq!(identity.build, build);
        assert_eq!(identity.subversion, subversion);
        let requests = server.requests_for("getinfo")?;
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].params, Value::Null);
    }
    Ok(())
}

#[tokio::test]
async fn build_identity_requires_named_string_fields() -> eyre::Result<()> {
    use zinder_source::BroadcastNodeProbe as _;

    for reply in [json!(["v1", "/Unnamed:1/"]), json!({"subversion": 42})] {
        let server = JsonRpcTestServer::start([method("getinfo").reply(RpcReply::result(reply))])?;
        assert!(matches!(
            regtest_source(&server)?.fetch_build_identity().await,
            Err(SourceError::SourceProtocolMismatch { .. })
        ));
    }
    Ok(())
}

#[tokio::test]
async fn standard_fee_returns_both_reported_fields() -> eyre::Result<()> {
    let server = JsonRpcTestServer::start([method("getstandardfee").reply(RpcReply::result(
        json!({"standard_fee": 7_000, "version": 3}),
    ))])?;
    let source = regtest_source(&server)?;

    let fee = source.standard_fee().await?;
    let requests = server.requests_for("getstandardfee")?;

    assert_eq!(fee.fee_zat(), 7_000);
    assert_eq!(fee.estimator_version(), 3);
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].params, Value::Null);
    Ok(())
}

#[tokio::test]
async fn standard_fee_reports_a_missing_method_as_a_missing_capability() -> eyre::Result<()> {
    let server = JsonRpcTestServer::start([])?;
    let source = regtest_source(&server)?;

    let error = source
        .standard_fee()
        .await
        .err()
        .ok_or_else(|| eyre!("a node without getstandardfee answered"))?;

    assert!(matches!(
        error,
        SourceError::NodeCapabilityMissing {
            capability: NodeCapability::StandardFee
        }
    ));
    assert_eq!(
        error.upstream_classification(),
        SourceFailureClass::CapabilityMissing
    );
    Ok(())
}

#[tokio::test]
async fn standard_fee_reports_another_node_error_as_unavailable() -> eyre::Result<()> {
    let server = JsonRpcTestServer::start([
        method("getstandardfee").reply(RpcReply::error_with_code(-28, "node is warming up"))
    ])?;
    let source = regtest_source(&server)?;

    let error = source
        .standard_fee()
        .await
        .err()
        .ok_or_else(|| eyre!("a warming node answered with a fee"))?;

    assert!(matches!(error, SourceError::NodeUnavailable { .. }));
    Ok(())
}

/// A node that follows ZIP 317 never reports a zero fee, so a zero fee is
/// not passed on to a wallet.
#[tokio::test]
async fn standard_fee_refuses_a_zero_fee() -> eyre::Result<()> {
    let server =
        JsonRpcTestServer::start([method("getstandardfee")
            .reply(RpcReply::result(json!({"standard_fee": 0, "version": 0})))])?;
    let source = regtest_source(&server)?;

    let error = source
        .standard_fee()
        .await
        .err()
        .ok_or_else(|| eyre!("a zero fee was accepted"))?;

    assert!(
        matches!(error, SourceError::SourceProtocolMismatch { .. }),
        "unexpected error: {error:?}"
    );
    Ok(())
}

/// A reply that does not decode as a fee and estimator version is a protocol
/// mismatch, not an unreachable node.
#[tokio::test]
async fn standard_fee_reports_a_reply_of_another_shape_as_a_protocol_mismatch() -> eyre::Result<()>
{
    for (case, reply) in [
        ("string instead of a fee object", json!("not json")),
        ("null", Value::Null),
        ("array of the fee and version", json!([7_000, 3])),
        (
            "fee as a string",
            json!({"standard_fee": "1000", "version": 0}),
        ),
        (
            "fractional fee",
            json!({"standard_fee": 1000.5, "version": 0}),
        ),
    ] {
        let server =
            JsonRpcTestServer::start([method("getstandardfee").reply(RpcReply::result(reply))])?;
        let source = regtest_source(&server)?;

        let error = source
            .standard_fee()
            .await
            .err()
            .ok_or_else(|| eyre!("{case}: a malformed reply was accepted"))?;

        assert!(
            matches!(error, SourceError::SourceProtocolMismatch { .. }),
            "{case}: unexpected error: {error:?}"
        );
        assert_eq!(
            error.upstream_classification(),
            SourceFailureClass::ProtocolMismatch,
            "{case}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn standard_fee_defaults_an_omitted_version_to_zero() -> eyre::Result<()> {
    let server = JsonRpcTestServer::start([
        method("getstandardfee").reply(RpcReply::result(json!({"standard_fee": 5_000})))
    ])?;
    let source = regtest_source(&server)?;

    let fee = source.standard_fee().await?;

    assert_eq!(fee.fee_zat(), 5_000);
    assert_eq!(fee.estimator_version(), 0);
    Ok(())
}

#[tokio::test]
async fn probe_capabilities_parses_openrpc_method_list() -> eyre::Result<()> {
    let server =
        JsonRpcTestServer::start([method("rpc.discover").reply(RpcReply::result(json!({
            "openrpc": "1.3.2",
            "info": {"title": "Zebra", "version": "8.0.0"},
            "methods": [
                {"name": "getblock"},
                {"name": "getbestblockheightandhash"},
                {"name": "z_gettreestate"},
                {"name": "z_getsubtreesbyindex"},
                {"name": "sendrawtransaction"},
                {"name": "getblockchaininfo"},
                {"name": "getstandardfee"},
                {"name": "rpc.discover"},
                {"name": "ping"},
            ],
        })))])?;
    let source = regtest_source(&server)?;

    let probed = source.probe_capabilities().await?;

    assert!(probed.supports(NodeCapability::JsonRpc));
    assert!(probed.supports(NodeCapability::OpenRpcDiscovery));
    assert!(probed.supports(NodeCapability::BestChainBlocks));
    assert!(probed.supports(NodeCapability::TipId));
    assert!(probed.supports(NodeCapability::TreeState));
    assert!(probed.supports(NodeCapability::SubtreeRoots));
    assert!(probed.supports(NodeCapability::TransactionBroadcast));
    assert!(probed.supports(NodeCapability::ChainValuePools));
    assert!(probed.supports(NodeCapability::StandardFee));
    assert_eq!(source.capabilities(), probed);

    Ok(())
}

#[tokio::test]
async fn probe_capabilities_rejects_missing_openrpc_discovery() -> eyre::Result<()> {
    let server = JsonRpcTestServer::start([
        method("rpc.discover").reply(RpcReply::error_with_code(-32601, "Method not found"))
    ])?;
    let source = regtest_source(&server)?;

    let error = match source.probe_capabilities().await {
        Ok(capabilities) => {
            return Err(eyre::eyre!(
                "a Zebra source without OpenRPC discovery must fail closed, got {capabilities:?}"
            ));
        }
        Err(error) => error,
    };

    assert!(matches!(
        error,
        SourceError::NodeCapabilityMissing {
            capability: NodeCapability::OpenRpcDiscovery,
        }
    ));

    Ok(())
}

#[tokio::test]
async fn probe_capabilities_requires_atomic_tip_method() -> eyre::Result<()> {
    let server =
        JsonRpcTestServer::start([method("rpc.discover").reply(RpcReply::result(json!({
            "openrpc": "1.3.2",
            "methods": [
                {"name": "getbestblockhash"},
                {"name": "getblockheader"},
                {"name": "rpc.discover"},
            ],
        })))])?;
    let source = regtest_source(&server)?;

    let probed = source.probe_capabilities().await?;

    assert!(!probed.supports(NodeCapability::TipId));
    assert!(probed.supports(NodeCapability::OpenRpcDiscovery));
    assert!(!probed.supports(NodeCapability::BestChainBlocks));
    assert!(!probed.supports(NodeCapability::TreeState));
    assert!(!probed.supports(NodeCapability::SubtreeRoots));
    assert!(!probed.supports(NodeCapability::TransactionBroadcast));
    assert!(!probed.supports(NodeCapability::ChainValuePools));

    Ok(())
}

#[tokio::test]
async fn probe_capabilities_keeps_only_advertised_capabilities_on_success() -> eyre::Result<()> {
    let server =
        JsonRpcTestServer::start([method("rpc.discover").reply(RpcReply::result(json!({
            "openrpc": "1.3.2",
            "methods": [
                {"name": "getbestblockheightandhash"},
                {"name": "rpc.discover"},
            ],
        })))])?;
    let source = regtest_source(&server)?;

    let probed = source.probe_capabilities().await?;

    assert!(probed.supports(NodeCapability::TipId));
    assert!(probed.supports(NodeCapability::OpenRpcDiscovery));
    assert!(!probed.supports(NodeCapability::BestChainBlocks));
    assert!(!probed.supports(NodeCapability::TreeState));
    assert!(!probed.supports(NodeCapability::SubtreeRoots));
    assert!(!probed.supports(NodeCapability::TransactionBroadcast));
    assert!(!probed.supports(NodeCapability::ChainValuePools));

    Ok(())
}

fn discover_reply_with_getblockchaininfo() -> RpcReply {
    RpcReply::result(json!({
        "openrpc": "1.3.2",
        "methods": [
            {"name": "getblock"},
            {"name": "getbestblockheightandhash"},
            {"name": "z_gettreestate"},
            {"name": "z_getsubtreesbyindex"},
            {"name": "getblockchaininfo"},
            {"name": "rpc.discover"},
        ],
    }))
}

async fn probe_with_blockchain_info_reply(
    blockchain_info: RpcReply,
) -> eyre::Result<zinder_source::NodeCapabilities> {
    let server = JsonRpcTestServer::start([
        method("rpc.discover").reply(discover_reply_with_getblockchaininfo()),
        method("getblockchaininfo").reply(blockchain_info),
    ])?;
    let source = regtest_source(&server)?;
    Ok(source.probe_capabilities().await?)
}

#[tokio::test]
async fn probe_capabilities_grants_historical_block_bodies_for_archive_node() -> eyre::Result<()> {
    let probed =
        probe_with_blockchain_info_reply(RpcReply::result(json!({"blocks": 10, "pruned": false})))
            .await?;

    assert!(probed.supports(NodeCapability::HistoricalBlockBodies));
    assert!(probed.supports(NodeCapability::ChainValuePools));

    Ok(())
}

#[tokio::test]
async fn probe_capabilities_withholds_historical_block_bodies_for_pruned_node() -> eyre::Result<()>
{
    let probed = probe_with_blockchain_info_reply(RpcReply::result(json!({
        "blocks": 20_000,
        "pruned": true,
        "pruneheight": 10_000,
    })))
    .await?;

    assert!(!probed.supports(NodeCapability::HistoricalBlockBodies));
    assert!(probed.supports(NodeCapability::TreeState));

    Ok(())
}

#[tokio::test]
async fn probe_capabilities_withholds_historical_block_bodies_without_pruned_field()
-> eyre::Result<()> {
    let probed = probe_with_blockchain_info_reply(RpcReply::result(json!({"blocks": 10}))).await?;

    assert!(!probed.supports(NodeCapability::HistoricalBlockBodies));

    Ok(())
}

#[tokio::test]
async fn probe_capabilities_withholds_historical_block_bodies_when_storage_call_fails()
-> eyre::Result<()> {
    let probed =
        probe_with_blockchain_info_reply(RpcReply::error_with_code(-28, "node warming up")).await?;

    assert!(!probed.supports(NodeCapability::HistoricalBlockBodies));
    assert!(probed.supports(NodeCapability::TipId));

    Ok(())
}

/// Admission tells a pruned node, which it excludes, from one whose storage
/// mode it could not read, which it probes again.
#[tokio::test]
async fn storage_mode_separates_reported_modes_from_a_failed_call() -> eyre::Result<()> {
    for (reply, expected) in [
        (
            RpcReply::result(json!({"blocks": 10, "pruned": false})),
            Some(NodeStorageMode::Archive),
        ),
        (
            RpcReply::result(json!({"blocks": 10, "pruned": true, "pruneheight": 4})),
            Some(NodeStorageMode::Pruned {
                earliest_retained_height: BlockHeight::new(4),
            }),
        ),
        (
            RpcReply::result(json!({"blocks": 10, "pruned": true})),
            Some(NodeStorageMode::PrunedHorizonUnverifiable),
        ),
        (
            RpcReply::result(json!({"blocks": 10})),
            Some(NodeStorageMode::Unreported),
        ),
        (RpcReply::error_with_code(-28, "node warming up"), None),
    ] {
        let server = JsonRpcTestServer::start([method("getblockchaininfo").reply(reply)])?;
        let source = regtest_source(&server)?;

        let storage_mode = source.fetch_storage_mode().await;
        match expected {
            Some(expected) => assert_eq!(storage_mode?, expected),
            None => assert!(matches!(
                storage_mode,
                Err(SourceError::NodeUnavailable { .. })
            )),
        }
    }
    Ok(())
}

/// A pruned node's horizon is verified only at or below its reported tip.
///
/// The horizon must be an unsigned height. Zero, the horizon of an archive
/// that just enabled pruning, and a horizon equal to the tip are accepted;
/// every other value leaves the horizon unverifiable.
#[tokio::test]
async fn pruned_storage_mode_verifies_its_horizon_against_the_reported_tip() -> eyre::Result<()> {
    let verified = |height| {
        Some(NodeStorageMode::Pruned {
            earliest_retained_height: BlockHeight::new(height),
        })
    };
    let unverifiable = Some(NodeStorageMode::PrunedHorizonUnverifiable);
    for (blockchain_info, expected) in [
        (
            json!({"blocks": 2_050, "pruned": true, "pruneheight": 0}),
            verified(0),
        ),
        (
            json!({"blocks": 2_050, "pruned": true, "pruneheight": 50}),
            verified(50),
        ),
        (
            json!({"blocks": 2_050, "pruned": true, "pruneheight": 2_050}),
            verified(2_050),
        ),
        (
            json!({"blocks": 2_050, "pruned": true, "pruneheight": 2_051}),
            unverifiable,
        ),
        (
            json!({"blocks": 2_050, "pruned": true, "pruneheight": null}),
            unverifiable,
        ),
        (
            json!({"blocks": 2_050, "pruned": true, "pruneheight": -1}),
            unverifiable,
        ),
        (
            json!({"blocks": 2_050, "pruned": true, "pruneheight": 50.5}),
            unverifiable,
        ),
        (
            json!({"blocks": 2_050, "pruned": true, "pruneheight": "50"}),
            unverifiable,
        ),
        (
            json!({"blocks": 2_050, "pruned": true, "pruneheight": 4_294_967_296_u64}),
            unverifiable,
        ),
        (json!({"pruned": true, "pruneheight": 50}), unverifiable),
        (
            json!({"blocks": 2_050, "pruned": false}),
            Some(NodeStorageMode::Archive),
        ),
        (
            json!({"blocks": 2_050, "pruned": false, "pruneheight": null}),
            Some(NodeStorageMode::Archive),
        ),
        // An archive report carries no horizon, so one beside `pruned: false`
        // contradicts it, well-formed or not.
        (
            json!({"blocks": 2_050, "pruned": false, "pruneheight": 850}),
            unverifiable,
        ),
        (
            json!({"blocks": 2_050, "pruned": false, "pruneheight": "850"}),
            unverifiable,
        ),
    ] {
        let server = JsonRpcTestServer::start([
            method("getblockchaininfo").reply(RpcReply::result(blockchain_info.clone()))
        ])?;
        let source = regtest_source(&server)?;

        assert_eq!(
            Some(source.fetch_storage_mode().await?),
            expected,
            "{blockchain_info}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn probe_capabilities_skips_storage_call_when_getblockchaininfo_is_not_advertised()
-> eyre::Result<()> {
    let server = JsonRpcTestServer::start([
        method("rpc.discover").reply(RpcReply::result(json!({
            "openrpc": "1.3.2",
            "methods": [
                {"name": "getblock"},
                {"name": "getbestblockheightandhash"},
                {"name": "rpc.discover"},
            ],
        }))),
        method("getblockchaininfo").reply(RpcReply::result(json!({"pruned": false}))),
    ])?;
    let source = regtest_source(&server)?;

    let probed = source.probe_capabilities().await?;

    assert!(!probed.supports(NodeCapability::HistoricalBlockBodies));
    assert!(server.requests_for("getblockchaininfo")?.is_empty());

    Ok(())
}

/// `zakura_state::HistoricalTreeUnavailable` as Zakura v1.9.0 renders it.
const ZAKURA_FAST_SYNCED_TREE_STATE_MESSAGE: &str = "historical note commitment tree at Height(1000000) is unavailable: this node was fast-synced with verified commitment trees, so per-height trees below the last checkpoint Height(3418406) were never written";

/// `zakura_state::HistoricalSubtreeUnavailable` with the `NotStored` reason.
const ZAKURA_SUBTREE_NOT_STORED_MESSAGE: &str = "historical sapling note commitment subtree NoteCommitmentSubtreeIndex(0) is unavailable at last checkpoint Height(3418406): this node did not record the subtree and continuing synchronization will not restore it; use another node";

/// `zakura_state::HistoricalSubtreeUnavailable` with the `Indeterminate` reason.
const ZAKURA_SUBTREE_INDETERMINATE_MESSAGE: &str = "historical sapling note commitment subtree NoteCommitmentSubtreeIndex(0) is unavailable at last checkpoint Height(3418406): this node has not reached the last checkpoint, so it cannot yet tell whether the subtree was skipped; subtrees completed below the last checkpoint are never recorded";

/// Zebra 7.1.0's refusal of a stored block with missing transaction rows
/// (`zebra_state::BlockReadError::BlockBodyUnavailable`, JSON-RPC code -1).
const ZEBRA_INCOMPLETE_BLOCK_BODY_MESSAGE: &str =
    "block body unavailable at height Height(1): stored transactions are incomplete";

/// Zebra 7.1.0's refusal of a stored block with inconsistent metadata
/// (`zebra_state::BlockReadError::CorruptBlock`, JSON-RPC code -1).
const ZEBRA_CORRUPT_BLOCK_MESSAGE: &str = "corrupt block metadata at height Height(1)";

#[tokio::test]
async fn unreadable_stored_block_refusal_is_a_missing_capability() -> eyre::Result<()> {
    for message in [
        ZEBRA_INCOMPLETE_BLOCK_BODY_MESSAGE,
        ZEBRA_CORRUPT_BLOCK_MESSAGE,
    ] {
        let server = JsonRpcTestServer::start([
            method("getblock").reply(RpcReply::error_with_code(-1, message))
        ])?;
        let source = regtest_source(&server)?;

        let error = match source.fetch_block_at(BlockHeight::new(1)).await {
            Ok(source_block) => return Err(eyre!("expected block error, got {source_block:?}")),
            Err(error) => error,
        };

        assert!(
            matches!(
                &error,
                SourceError::HistoricalBlockBodyUnavailable { height, reason }
                    if *height == BlockHeight::new(1) && reason == message
            ),
            "unexpected error for {message:?}: {error:?}"
        );
        assert_eq!(
            error.upstream_classification(),
            zinder_source::SourceFailureClass::CapabilityMissing,
        );
        assert!(error.is_node_capability_missing());
    }

    Ok(())
}

#[tokio::test]
async fn checkpoint_refusal_of_an_unreadable_stored_block_is_a_missing_capability()
-> eyre::Result<()> {
    // Zebra 7.2.0 and earlier read the block body to answer `z_gettreestate`.
    let server = JsonRpcTestServer::start([method("z_gettreestate").reply(
        RpcReply::error_with_code(-1, ZEBRA_INCOMPLETE_BLOCK_BODY_MESSAGE),
    )])?;
    let source = regtest_source(&server)?;

    let error = match source
        .fetch_chain_checkpoint(BlockHeight::new(100), &checkpoint_activations(1, 1)?)
        .await
    {
        Ok(checkpoint) => return Err(eyre!("expected checkpoint error, got {checkpoint:?}")),
        Err(error) => error,
    };

    assert!(matches!(
        error,
        SourceError::HistoricalBlockBodyUnavailable { height, .. }
            if height == BlockHeight::new(100)
    ));
    assert!(error.is_node_capability_missing());

    Ok(())
}

#[tokio::test]
async fn fast_synced_checkpoint_refusal_is_a_missing_capability() -> eyre::Result<()> {
    let server = JsonRpcTestServer::start([method("z_gettreestate").reply(
        RpcReply::error_with_code(-1, ZAKURA_FAST_SYNCED_TREE_STATE_MESSAGE),
    )])?;
    let source = regtest_source(&server)?;

    let error = match source
        .fetch_chain_checkpoint(BlockHeight::new(100), &checkpoint_activations(1, 1)?)
        .await
    {
        Ok(checkpoint) => return Err(eyre!("expected checkpoint error, got {checkpoint:?}")),
        Err(error) => error,
    };

    assert!(matches!(
        error,
        SourceError::HistoricalTreeStateUnavailable { height, .. }
            if height == BlockHeight::new(100)
    ));
    assert_eq!(
        error.upstream_classification(),
        zinder_source::SourceFailureClass::CapabilityMissing,
    );
    assert!(error.is_node_capability_missing());

    Ok(())
}

async fn subtree_roots_error(message: &str) -> eyre::Result<SourceError> {
    let server = JsonRpcTestServer::start([
        method("z_getsubtreesbyindex").reply(RpcReply::error_with_code(-1, message))
    ])?;
    let source = regtest_source(&server)?;

    match source
        .fetch_subtree_roots(
            ShieldedProtocol::Sapling,
            SubtreeRootIndex::new(0),
            std::num::NonZeroU32::new(1).ok_or_else(|| eyre!("invalid max entries"))?,
        )
        .await
    {
        Ok(subtree_roots) => Err(eyre!("expected subtree roots error, got {subtree_roots:?}")),
        Err(error) => Ok(error),
    }
}

#[tokio::test]
async fn not_stored_subtree_refusal_is_a_missing_capability() -> eyre::Result<()> {
    let error = subtree_roots_error(ZAKURA_SUBTREE_NOT_STORED_MESSAGE).await?;

    assert!(matches!(
        error,
        SourceError::HistoricalSubtreeRootsUnavailable {
            protocol: ShieldedProtocol::Sapling,
            start_index,
            ..
        } if start_index == SubtreeRootIndex::new(0)
    ));
    assert_eq!(
        error.upstream_classification(),
        zinder_source::SourceFailureClass::CapabilityMissing,
    );
    assert!(error.is_node_capability_missing());

    Ok(())
}

#[tokio::test]
async fn indeterminate_subtree_refusal_stays_a_changed_upstream_view() -> eyre::Result<()> {
    let error = subtree_roots_error(ZAKURA_SUBTREE_INDETERMINATE_MESSAGE).await?;

    assert!(matches!(
        error,
        SourceError::SubtreeRootsUnavailable {
            protocol: ShieldedProtocol::Sapling,
            ..
        }
    ));
    assert_eq!(
        error.upstream_classification(),
        zinder_source::SourceFailureClass::UpstreamViewChanged,
    );
    assert!(!error.is_node_capability_missing());

    Ok(())
}

const CHECKPOINT_BLOCK_HASH_HEX: &str =
    "010101010101010101010101010101010101010101010101010101010101010f";
const ONE_LEAF_SAPLING_FINAL_STATE_HEX: &str = "010100000000000000000000000000000000000000000000000000000000000000001f00000000000000000000000000000000000000000000000000000000000000";

fn checkpoint_activations(
    sapling_height: u32,
    orchard_height: u32,
) -> eyre::Result<NetworkUpgradeActivations> {
    checkpoint_activations_with_ironwood(sapling_height, orchard_height, None)
}

fn checkpoint_activations_with_ironwood(
    sapling_height: u32,
    orchard_height: u32,
    ironwood_height: Option<u32>,
) -> eyre::Result<NetworkUpgradeActivations> {
    let mut activations = vec![
        NetworkUpgradeActivation {
            branch_id: ConsensusBranchId::new(1),
            activation_height: BlockHeight::new(sapling_height),
            name: "Sapling".to_owned(),
        },
        NetworkUpgradeActivation {
            branch_id: ConsensusBranchId::new(2),
            activation_height: BlockHeight::new(orchard_height),
            name: "NU5".to_owned(),
        },
    ];
    if let Some(ironwood_height) = ironwood_height {
        activations.push(NetworkUpgradeActivation {
            branch_id: ConsensusBranchId::new(3),
            activation_height: BlockHeight::new(ironwood_height),
            name: "NU6.3".to_owned(),
        });
    }
    Ok(NetworkUpgradeActivations::new(
        Network::ZcashRegtest,
        activations,
    )?)
}

fn sapling_frontier_rpc_parts(
    frontier: &Frontier<SaplingNode, 32>,
) -> eyre::Result<(String, String)> {
    let tree = CommitmentTree::from_frontier(frontier);
    let mut final_state_bytes = Vec::new();
    write_commitment_tree(&tree, &mut final_state_bytes)?;
    let mut final_root_bytes = frontier.root().to_bytes();
    final_root_bytes.reverse();
    Ok((
        hex::encode(final_root_bytes),
        hex::encode(final_state_bytes),
    ))
}

fn empty_sapling_frontier_rpc_parts() -> eyre::Result<(String, String)> {
    sapling_frontier_rpc_parts(&Frontier::empty())
}

fn one_leaf_sapling_frontier_rpc_parts() -> eyre::Result<(String, String)> {
    let leaf_bytes = {
        let mut bytes = [0; 32];
        bytes[0] = 1;
        bytes
    };
    let leaf = Option::<SaplingNode>::from(SaplingNode::from_bytes(leaf_bytes))
        .ok_or_else(|| eyre!("one is a canonical Sapling field element"))?;
    let frontier: Frontier<SaplingNode, 32> =
        Frontier::from_parts(Position::from(0), leaf, Vec::new())
            .map_err(|error| eyre!("valid one-leaf frontier rejected: {error:?}"))?;
    sapling_frontier_rpc_parts(&frontier)
}

fn one_leaf_orchard_frontier_rpc_parts(leaf_byte: u8) -> eyre::Result<(String, String)> {
    let leaf_bytes = {
        let mut bytes = [0; 32];
        bytes[0] = leaf_byte;
        bytes
    };
    let leaf = Option::<MerkleHashOrchard>::from(MerkleHashOrchard::from_bytes(&leaf_bytes))
        .ok_or_else(|| eyre!("small integers are canonical Orchard field elements"))?;
    let frontier: Frontier<MerkleHashOrchard, 32> =
        Frontier::from_parts(Position::from(0), leaf, Vec::new())
            .map_err(|error| eyre!("valid one-leaf frontier rejected: {error:?}"))?;
    let tree = CommitmentTree::from_frontier(&frontier);
    let mut final_state_bytes = Vec::new();
    write_commitment_tree(&tree, &mut final_state_bytes)?;
    Ok((
        hex::encode(frontier.root().to_bytes()),
        hex::encode(final_state_bytes),
    ))
}

fn full_sapling_frontier_state_hex() -> eyre::Result<String> {
    let leaf_bytes = {
        let mut bytes = [0; 32];
        bytes[0] = 1;
        bytes
    };
    let leaf = Option::<SaplingNode>::from(SaplingNode::from_bytes(leaf_bytes))
        .ok_or_else(|| eyre!("one is a canonical Sapling field element"))?;
    let tree =
        CommitmentTree::<SaplingNode, 32>::from_parts(Some(leaf), Some(leaf), vec![Some(leaf); 31])
            .map_err(|()| eyre!("depth-32 legacy tree accepts 31 parent slots"))?;
    let mut final_state_bytes = Vec::new();
    write_commitment_tree(&tree, &mut final_state_bytes)?;
    Ok(hex::encode(final_state_bytes))
}

fn checkpoint_response(final_root: Option<&str>, final_state: Option<&str>) -> Value {
    json!({
        "height": 100,
        "hash": CHECKPOINT_BLOCK_HASH_HEX,
        "time": 1_774_668_700,
        "sapling": {"commitments": {
            "finalRoot": final_root,
            "finalState": final_state,
        }},
        "orchard": {"commitments": {}},
    })
}

fn checkpoint_response_with_all_frontiers(
    sapling: (&str, &str),
    orchard: (&str, &str),
    ironwood: (&str, &str),
) -> Value {
    json!({
        "height": 100,
        "hash": CHECKPOINT_BLOCK_HASH_HEX,
        "time": 1_774_668_700,
        "sapling": {"commitments": {
            "finalRoot": sapling.0,
            "finalState": sapling.1,
        }},
        "orchard": {"commitments": {
            "finalRoot": orchard.0,
            "finalState": orchard.1,
        }},
        "ironwood": {"commitments": {
            "finalRoot": ironwood.0,
            "finalState": ironwood.1,
        }},
    })
}

async fn fetch_checkpoint_response(
    response: Value,
    activations: &NetworkUpgradeActivations,
) -> eyre::Result<Result<zinder_core::CommitmentTreeCheckpoint, SourceError>> {
    let server =
        JsonRpcTestServer::start([method("z_gettreestate").reply(RpcReply::result(response))])?;
    let source = regtest_source(&server)?;
    Ok(source
        .fetch_chain_checkpoint(BlockHeight::new(100), activations)
        .await)
}

#[tokio::test]
async fn fetch_chain_checkpoint_uses_one_tree_state_request_and_decodes_nonempty_frontier()
-> eyre::Result<()> {
    let (final_root, final_state) = one_leaf_sapling_frontier_rpc_parts()?;
    assert_eq!(final_state, ONE_LEAF_SAPLING_FINAL_STATE_HEX);
    let server = JsonRpcTestServer::start([method("z_gettreestate").reply(RpcReply::result(
        checkpoint_response(Some(&final_root), Some(&final_state)),
    ))])?;
    let source = regtest_source(&server)?;
    let activations = checkpoint_activations(1, 200)?;

    let checkpoint = source
        .fetch_chain_checkpoint(BlockHeight::new(100), &activations)
        .await?;

    assert_eq!(checkpoint.block_id.height, BlockHeight::new(100));
    assert_eq!(checkpoint.block_time_seconds, 1_774_668_700);
    assert_eq!(
        checkpoint.block_id.hash,
        decode_rpc_block_hash(CHECKPOINT_BLOCK_HASH_HEX)?
    );
    assert_eq!(checkpoint.tip_metadata().sapling_commitment_tree_size, 1);
    assert_eq!(
        checkpoint
            .frontiers
            .sapling()
            .ok_or_else(|| eyre!("sapling frontier must be present"))?
            .final_state_bytes(),
        hex::decode(ONE_LEAF_SAPLING_FINAL_STATE_HEX)?,
    );
    assert_eq!(server.requests()?.len(), 1);
    assert_eq!(
        server.requests_for("z_gettreestate")?[0].params,
        json!(["100"])
    );
    assert!(server.requests_for("getblock")?.is_empty());
    Ok(())
}

#[tokio::test]
async fn fetch_chain_checkpoint_accepts_active_empty_canonical_frontier() -> eyre::Result<()> {
    let (final_root, final_state) = empty_sapling_frontier_rpc_parts()?;
    assert_eq!(final_state, "000000");
    let checkpoint = fetch_checkpoint_response(
        checkpoint_response(Some(&final_root), Some(&final_state)),
        &checkpoint_activations(1, 200)?,
    )
    .await??;

    assert_eq!(checkpoint.tip_metadata().sapling_commitment_tree_size, 0);
    assert!(checkpoint.frontiers.sapling().is_some());
    assert!(checkpoint.frontiers.orchard().is_none());
    assert!(checkpoint.frontiers.ironwood().is_none());
    Ok(())
}

#[tokio::test]
async fn fetch_chain_checkpoint_accepts_schedule_with_post_canopy_pools_disabled()
-> eyre::Result<()> {
    let activations = NetworkUpgradeActivations::new(
        Network::ZcashRegtest,
        vec![NetworkUpgradeActivation {
            branch_id: ConsensusBranchId::new(1),
            activation_height: BlockHeight::new(1),
            name: "Sapling".to_owned(),
        }],
    )?;
    let (final_root, final_state) = empty_sapling_frontier_rpc_parts()?;

    let checkpoint = fetch_checkpoint_response(
        checkpoint_response(Some(&final_root), Some(&final_state)),
        &activations,
    )
    .await??;

    assert!(checkpoint.frontiers.sapling().is_some());
    assert!(checkpoint.frontiers.orchard().is_none());
    assert!(checkpoint.frontiers.ironwood().is_none());
    Ok(())
}

#[tokio::test]
async fn fetch_chain_checkpoint_decodes_same_height_pool_activations_independently()
-> eyre::Result<()> {
    let sapling = one_leaf_sapling_frontier_rpc_parts()?;
    let orchard = one_leaf_orchard_frontier_rpc_parts(1)?;
    let ironwood = one_leaf_orchard_frontier_rpc_parts(2)?;
    let response = checkpoint_response_with_all_frontiers(
        (&sapling.0, &sapling.1),
        (&orchard.0, &orchard.1),
        (&ironwood.0, &ironwood.1),
    );
    let checkpoint = fetch_checkpoint_response(
        response,
        &checkpoint_activations_with_ironwood(1, 1, Some(1))?,
    )
    .await??;

    assert_eq!(checkpoint.tip_metadata().sapling_commitment_tree_size, 1);
    assert_eq!(checkpoint.tip_metadata().orchard_commitment_tree_size, 1);
    assert_eq!(checkpoint.tip_metadata().ironwood_commitment_tree_size, 1);
    assert_eq!(
        checkpoint
            .frontiers
            .orchard()
            .ok_or_else(|| eyre!("orchard frontier must be present"))?
            .final_root()
            .as_bytes(),
        <[u8; 32]>::try_from(hex::decode(&orchard.0)?.as_slice())?,
        "Orchard finalRoot bytes must stay in direct RPC order",
    );
    assert_eq!(
        checkpoint
            .frontiers
            .ironwood()
            .ok_or_else(|| eyre!("ironwood frontier must be present"))?
            .final_state_bytes(),
        hex::decode(&ironwood.1)?,
    );
    assert_ne!(
        checkpoint
            .frontiers
            .orchard()
            .ok_or_else(|| eyre!("orchard frontier must be present"))?
            .final_root(),
        checkpoint
            .frontiers
            .ironwood()
            .ok_or_else(|| eyre!("ironwood frontier must be present"))?
            .final_root(),
        "Orchard and Ironwood use independent frontiers",
    );
    Ok(())
}

#[tokio::test]
async fn fetch_chain_checkpoint_rejects_height_mismatch() -> eyre::Result<()> {
    let (final_root, final_state) = empty_sapling_frontier_rpc_parts()?;
    let mut response = checkpoint_response(Some(&final_root), Some(&final_state));
    response["height"] = json!(99);
    let outcome = fetch_checkpoint_response(response, &checkpoint_activations(1, 200)?).await?;
    assert!(matches!(
        outcome,
        Err(SourceError::SourceProtocolMismatch { .. })
    ));
    Ok(())
}

#[tokio::test]
async fn fetch_chain_checkpoint_for_block_keys_the_tree_state_request_by_block_hash()
-> eyre::Result<()> {
    let (final_root, final_state) = empty_sapling_frontier_rpc_parts()?;
    let server = JsonRpcTestServer::start([method("z_gettreestate").reply(RpcReply::result(
        checkpoint_response(Some(&final_root), Some(&final_state)),
    ))])?;
    let source = regtest_source(&server)?;
    let block_id = BlockId::new(
        BlockHeight::new(100),
        decode_rpc_block_hash(CHECKPOINT_BLOCK_HASH_HEX)?,
    );

    let checkpoint = source
        .fetch_chain_checkpoint_for_block(block_id, &checkpoint_activations(1, 200)?)
        .await?;

    assert_eq!(checkpoint.block_id, block_id);
    assert_eq!(
        server.requests_for("z_gettreestate")?[0].params,
        json!([CHECKPOINT_BLOCK_HASH_HEX])
    );
    Ok(())
}

#[tokio::test]
async fn fetch_chain_checkpoint_for_block_rejects_a_tree_state_for_another_block()
-> eyre::Result<()> {
    let (final_root, final_state) = empty_sapling_frontier_rpc_parts()?;
    let server = JsonRpcTestServer::start([method("z_gettreestate").reply(RpcReply::result(
        checkpoint_response(Some(&final_root), Some(&final_state)),
    ))])?;
    let source = regtest_source(&server)?;
    let requested = BlockId::new(
        BlockHeight::new(100),
        decode_rpc_block_hash(&"01".repeat(32))?,
    );

    let outcome = source
        .fetch_chain_checkpoint_for_block(requested, &checkpoint_activations(1, 200)?)
        .await;

    assert!(matches!(
        outcome,
        Err(SourceError::SourceProtocolMismatch { .. })
    ));
    Ok(())
}

#[tokio::test]
async fn fetch_chain_checkpoint_for_block_reports_a_block_that_left_the_best_chain()
-> eyre::Result<()> {
    let server = JsonRpcTestServer::start([method("z_gettreestate").reply(
        RpcReply::error_with_code(-8, "the requested block is not in the main chain"),
    )])?;
    let source = regtest_source(&server)?;
    let block_id = BlockId::new(
        BlockHeight::new(100),
        decode_rpc_block_hash(CHECKPOINT_BLOCK_HASH_HEX)?,
    );

    let error = source
        .fetch_chain_checkpoint_for_block(block_id, &checkpoint_activations(1, 200)?)
        .await
        .err()
        .ok_or_else(|| eyre!("a block outside the best chain has no tree state"))?;

    assert!(matches!(
        error,
        SourceError::BlockUnavailable { height, .. } if height == BlockHeight::new(100)
    ));
    assert_eq!(
        error.upstream_classification(),
        SourceFailureClass::UpstreamViewChanged
    );
    Ok(())
}

/// Zebra 7.3.0 and Zakura refuse a height-keyed read whose block or active
/// pool tree leaves the best chain between their lookups, where Zebra 7.2.0
/// answered with an empty tree for an active pool.
#[tokio::test]
async fn fetch_chain_checkpoint_reports_a_height_whose_tree_state_left_the_best_chain()
-> eyre::Result<()> {
    let server = JsonRpcTestServer::start([method("z_gettreestate").reply(
        RpcReply::error_with_code(-8, "the requested block is not in the main chain"),
    )])?;
    let source = regtest_source(&server)?;

    let error = source
        .fetch_chain_checkpoint(BlockHeight::new(100), &checkpoint_activations(1, 200)?)
        .await
        .err()
        .ok_or_else(|| eyre!("a height outside the best chain has no tree state"))?;

    assert!(matches!(
        error,
        SourceError::BlockUnavailable { height, .. } if height == BlockHeight::new(100)
    ));
    assert_eq!(
        error.upstream_classification(),
        SourceFailureClass::UpstreamViewChanged
    );
    Ok(())
}

#[tokio::test]
async fn fetch_chain_checkpoint_for_block_classifies_refusals_that_are_not_a_changed_view()
-> eyre::Result<()> {
    let block_id = BlockId::new(
        BlockHeight::new(100),
        decode_rpc_block_hash(CHECKPOINT_BLOCK_HASH_HEX)?,
    );
    for (code, message, expected_class) in [
        (-28, "node warming up", SourceFailureClass::NodeUnreachable),
        (
            -8,
            "parse error: could not convert the input string to a hash or height",
            SourceFailureClass::ProtocolMismatch,
        ),
        (
            -1,
            ZAKURA_FAST_SYNCED_TREE_STATE_MESSAGE,
            SourceFailureClass::CapabilityMissing,
        ),
        (
            -1,
            ZEBRA_INCOMPLETE_BLOCK_BODY_MESSAGE,
            SourceFailureClass::CapabilityMissing,
        ),
        (
            -1,
            ZEBRA_CORRUPT_BLOCK_MESSAGE,
            SourceFailureClass::CapabilityMissing,
        ),
    ] {
        let server = JsonRpcTestServer::start([
            method("z_gettreestate").reply(RpcReply::error_with_code(code, message))
        ])?;
        let source = regtest_source(&server)?;

        let error = source
            .fetch_chain_checkpoint_for_block(block_id, &checkpoint_activations(1, 200)?)
            .await
            .err()
            .ok_or_else(|| eyre!("a refused block hash has no tree state"))?;

        assert_eq!(error.upstream_classification(), expected_class, "{error}");
    }
    Ok(())
}

#[tokio::test]
async fn fetch_chain_checkpoint_rejects_one_sided_frontier() -> eyre::Result<()> {
    let (final_root, _) = empty_sapling_frontier_rpc_parts()?;
    let outcome = fetch_checkpoint_response(
        checkpoint_response(Some(&final_root), None),
        &checkpoint_activations(1, 200)?,
    )
    .await?;
    assert!(matches!(
        outcome,
        Err(SourceError::MalformedCommitmentTreeFrontier {
            protocol: ShieldedProtocol::Sapling,
            ..
        })
    ));
    Ok(())
}

#[tokio::test]
async fn fetch_chain_checkpoint_rejects_trailing_frontier_bytes() -> eyre::Result<()> {
    let (final_root, final_state) = empty_sapling_frontier_rpc_parts()?;
    let outcome = fetch_checkpoint_response(
        checkpoint_response(Some(&final_root), Some(&format!("{final_state}00"))),
        &checkpoint_activations(1, 200)?,
    )
    .await?;
    assert!(matches!(
        outcome,
        Err(SourceError::InvalidCommitmentTreeFrontierEncoding {
            protocol: ShieldedProtocol::Sapling,
            ..
        })
    ));
    Ok(())
}

#[tokio::test]
async fn fetch_chain_checkpoint_rejects_frontier_root_mismatch() -> eyre::Result<()> {
    let (_, final_state) = empty_sapling_frontier_rpc_parts()?;
    let wrong_root = hex::encode([0; 32]);
    let outcome = fetch_checkpoint_response(
        checkpoint_response(Some(&wrong_root), Some(&final_state)),
        &checkpoint_activations(1, 200)?,
    )
    .await?;
    assert!(matches!(
        outcome,
        Err(SourceError::CommitmentTreeFrontierRootMismatch {
            protocol: ShieldedProtocol::Sapling,
        })
    ));
    Ok(())
}

#[tokio::test]
async fn fetch_chain_checkpoint_rejects_tree_size_outside_u32_contract() -> eyre::Result<()> {
    let final_state = full_sapling_frontier_state_hex()?;
    let placeholder_root = hex::encode([0; 32]);
    let outcome = fetch_checkpoint_response(
        checkpoint_response(Some(&placeholder_root), Some(&final_state)),
        &checkpoint_activations(1, 200)?,
    )
    .await?;
    assert!(matches!(
        outcome,
        Err(SourceError::CommitmentTreeSizeOutOfRange {
            protocol: ShieldedProtocol::Sapling,
            tree_size: 4_294_967_296,
        })
    ));
    Ok(())
}

#[tokio::test]
async fn fetch_chain_checkpoint_rejects_inactive_present_frontier() -> eyre::Result<()> {
    let (final_root, final_state) = empty_sapling_frontier_rpc_parts()?;
    let outcome = fetch_checkpoint_response(
        checkpoint_response(Some(&final_root), Some(&final_state)),
        &checkpoint_activations(200, 300)?,
    )
    .await?;
    assert!(matches!(
        outcome,
        Err(SourceError::CommitmentTreeFrontierActivationMismatch {
            protocol: ShieldedProtocol::Sapling,
            ..
        })
    ));
    Ok(())
}

#[tokio::test]
async fn fetch_chain_checkpoint_rejects_active_missing_frontier() -> eyre::Result<()> {
    let outcome = fetch_checkpoint_response(
        checkpoint_response(None, None),
        &checkpoint_activations(1, 200)?,
    )
    .await?;
    assert!(matches!(
        outcome,
        Err(SourceError::CommitmentTreeFrontierActivationMismatch {
            protocol: ShieldedProtocol::Sapling,
            ..
        })
    ));
    Ok(())
}

#[tokio::test]
async fn fetch_chain_checkpoint_rejects_activation_table_without_required_upgrades()
-> eyre::Result<()> {
    let activations = NetworkUpgradeActivations::new(
        Network::ZcashRegtest,
        vec![NetworkUpgradeActivation {
            branch_id: ConsensusBranchId::new(2),
            activation_height: BlockHeight::new(200),
            name: "NU5".to_owned(),
        }],
    )?;
    let outcome = fetch_checkpoint_response(json!({}), &activations).await?;
    assert!(matches!(
        outcome,
        Err(SourceError::SourceProtocolMismatch { .. })
    ));
    Ok(())
}

#[tokio::test]
async fn fetch_chain_checkpoint_rejects_activation_table_for_another_network_before_rpc()
-> eyre::Result<()> {
    let activations = NetworkUpgradeActivations::new(
        Network::ZcashTestnet,
        vec![
            NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(1),
                activation_height: BlockHeight::new(1),
                name: "Sapling".to_owned(),
            },
            NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(2),
                activation_height: BlockHeight::new(1),
                name: "NU5".to_owned(),
            },
        ],
    )?;
    let server =
        JsonRpcTestServer::start([method("z_gettreestate").reply(RpcReply::result(json!({})))])?;
    let source = regtest_source(&server)?;

    let outcome = source
        .fetch_chain_checkpoint(BlockHeight::new(100), &activations)
        .await;

    assert!(matches!(
        outcome,
        Err(SourceError::SourceProtocolMismatch { .. })
    ));
    assert!(server.requests()?.is_empty());
    Ok(())
}

#[tokio::test]
async fn fetch_network_upgrade_activations_parses_getblockchaininfo_upgrades() -> eyre::Result<()> {
    let server =
        JsonRpcTestServer::start([method("getblockchaininfo").reply(RpcReply::result(json!({
            "upgrades": {
                "76b809bb": {
                    "name": "Sapling",
                    "activationheight": 280_000,
                    "status": "active"
                },
                "c2d6d0b4": {
                    "name": "NU5",
                    "activationheight": 1_842_420,
                    "status": "active"
                }
            }
        })))])?;
    let source = ZebraJsonRpcSource::new(
        Network::ZcashTestnet,
        server.url(),
        NodeAuth::None,
        Duration::from_secs(5),
    )?;

    let activations = source.fetch_network_upgrade_activations().await?;

    assert_eq!(activations.network(), Network::ZcashTestnet);
    assert_eq!(
        activations.activation_height_by_name("Sapling"),
        Some(zinder_core::BlockHeight::new(280_000))
    );
    assert_eq!(
        activations.activation_height_by_name("NU5"),
        Some(zinder_core::BlockHeight::new(1_842_420))
    );
    assert_eq!(
        activations
            .activation_height_by_branch_id(zinder_core::ConsensusBranchId::new(0x76b8_09bb)),
        Some(zinder_core::BlockHeight::new(280_000))
    );
    assert_eq!(
        activations.consensus_branch_id_at(zinder_core::BlockHeight::new(2_000_000)),
        zinder_core::ConsensusBranchId::new(0xc2d6_d0b4)
    );
    Ok(())
}

#[tokio::test]
async fn fetch_network_upgrade_activations_activates_nu6_2() -> eyre::Result<()> {
    let server =
        JsonRpcTestServer::start([method("getblockchaininfo").reply(RpcReply::result(json!({
            "upgrades": {
                "c8e71055": {
                    "name": "NU6",
                    "activationheight": 2_976_000,
                    "status": "active"
                },
                "5437f330": {
                    "name": "NU6.2",
                    "activationheight": 3_146_400,
                    "status": "active"
                }
            }
        })))])?;
    let source = ZebraJsonRpcSource::new(
        Network::ZcashTestnet,
        server.url(),
        NodeAuth::None,
        Duration::from_secs(5),
    )?;

    let activations = source.fetch_network_upgrade_activations().await?;

    assert_eq!(
        activations.activation_height_by_name("NU6.2"),
        Some(zinder_core::BlockHeight::new(3_146_400))
    );
    assert_eq!(
        activations
            .activation_height_by_branch_id(zinder_core::ConsensusBranchId::new(0x5437_f330)),
        Some(zinder_core::BlockHeight::new(3_146_400))
    );
    assert_eq!(
        activations.consensus_branch_id_at(zinder_core::BlockHeight::new(3_146_400)),
        zinder_core::ConsensusBranchId::new(0x5437_f330)
    );
    assert_eq!(
        activations.consensus_branch_id_at(zinder_core::BlockHeight::new(3_146_399)),
        zinder_core::ConsensusBranchId::new(0xc8e7_1055)
    );
    Ok(())
}

#[tokio::test]
async fn fetch_chain_value_pools_at_tip_preserves_source_tip_and_pool_entries() -> eyre::Result<()>
{
    let server =
        JsonRpcTestServer::start([method("getblockchaininfo").reply(RpcReply::result(json!({
            "blocks": 1_234_567,
            "bestblockhash": "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
            "valuePools": [
                {
                    "id": "transparent",
                    "monitored": true,
                    "chainValueZat": 1_000_000
                },
                {
                    "id": "sapling",
                    "monitored": true,
                    "chainValueZat": 2_000_000
                },
                {
                    "id": "lockbox",
                    "monitored": false
                }
            ],
            // Zebra 7.2.0 reports the NU7 NSM balance beside `valuePools`, not in it.
            "nsmValueBalance": {
                "id": "nsm",
                "monitored": true,
                "chainValue": 0.0,
                "chainValueZat": 0
            }
        })))])?;
    let source = regtest_source(&server)?;

    let value_pools = source.fetch_chain_value_pools_at_tip().await?;

    assert_eq!(
        value_pools.source_tip,
        BlockId::new(
            BlockHeight::new(1_234_567),
            BlockHash::from_bytes([
                0x1f, 0x1e, 0x1d, 0x1c, 0x1b, 0x1a, 0x19, 0x18, 0x17, 0x16, 0x15, 0x14, 0x13, 0x12,
                0x11, 0x10, 0x0f, 0x0e, 0x0d, 0x0c, 0x0b, 0x0a, 0x09, 0x08, 0x07, 0x06, 0x05, 0x04,
                0x03, 0x02, 0x01, 0x00,
            ])
        )
    );
    assert_eq!(value_pools.pools.len(), 3);
    assert_eq!(value_pools.pools[0].id, "transparent");
    assert!(value_pools.pools[0].monitored);
    assert_eq!(value_pools.pools[0].chain_value_zat, Some(1_000_000));
    assert_eq!(value_pools.pools[1].id, "sapling");
    assert!(value_pools.pools[1].monitored);
    assert_eq!(value_pools.pools[1].chain_value_zat, Some(2_000_000));
    assert_eq!(value_pools.pools[2].id, "lockbox");
    assert!(!value_pools.pools[2].monitored);
    assert_eq!(value_pools.pools[2].chain_value_zat, None);
    Ok(())
}

#[tokio::test]
async fn fetch_chain_value_pools_at_tip_requires_value_pools_field() -> eyre::Result<()> {
    let server =
        JsonRpcTestServer::start([method("getblockchaininfo").reply(RpcReply::result(json!({
            "blocks": 1_234_567,
            "bestblockhash": "ab".repeat(32)
        })))])?;
    let source = regtest_source(&server)?;

    let outcome = source.fetch_chain_value_pools_at_tip().await;

    assert!(matches!(
        outcome,
        Err(SourceError::NodeCapabilityMissing {
            capability: NodeCapability::ChainValuePools
        })
    ));
    Ok(())
}

#[tokio::test]
async fn fetch_block_value_pool_balances_binds_exact_block_and_preserves_pool_order()
-> eyre::Result<()> {
    let block_hash_hex = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
    let block_id = BlockId::new(BlockHeight::new(42), decode_rpc_block_hash(block_hash_hex)?);
    let server = JsonRpcTestServer::start([method("getblock").reply(RpcReply::result(json!({
        "hash": block_hash_hex,
        "height": 42,
        "time": 1_774_668_700,
        "valuePools": [
            {"id": "transparent", "monitored": true, "chainValueZat": 11},
            {"id": "future-pool", "monitored": false},
            {"id": "orchard", "monitored": true, "chainValueZat": 33}
        ],
        "nsmValueBalance": {
            "id": "nsm",
            "monitored": true,
            "chainValue": 0.0,
            "chainValueZat": 0,
            "valueDelta": 0.0,
            "valueDeltaZat": 0
        }
    })))])?;
    let source = regtest_source(&server)?;
    assert!(
        source
            .capabilities()
            .supports(NodeCapability::BlockValuePoolBalances)
    );

    let balances = source.fetch_block_value_pool_balances(block_id).await?;

    assert_eq!(balances.block_id, block_id);
    assert_eq!(balances.block_time_seconds, 1_774_668_700);
    assert_eq!(
        balances
            .pools
            .iter()
            .map(|pool| pool.id.as_str())
            .collect::<Vec<_>>(),
        vec!["transparent", "future-pool", "orchard"]
    );
    assert_eq!(balances.pools[0].value_zat, Some(11));
    assert!(!balances.pools[1].monitored);
    assert_eq!(balances.pools[1].value_zat, None);
    assert_eq!(balances.pools[2].value_zat, Some(33));
    assert!(
        source
            .capabilities()
            .supports(NodeCapability::BlockValuePoolBalances)
    );
    assert_eq!(
        server.requests_for("getblock")?[0].params,
        json!([block_hash_hex, 1])
    );

    Ok(())
}

#[tokio::test]
async fn fetch_block_value_pool_balances_rejects_response_identity_mismatches() -> eyre::Result<()>
{
    let requested_hash_hex = "01".repeat(32);
    let block_id = BlockId::new(
        BlockHeight::new(42),
        decode_rpc_block_hash(&requested_hash_hex)?,
    );
    for response in [
        json!({
            "hash": requested_hash_hex,
            "height": 43,
            "time": 1,
            "valuePools": [{"id": "transparent", "monitored": true, "chainValueZat": 1}]
        }),
        json!({
            "hash": "02".repeat(32),
            "height": 42,
            "time": 1,
            "valuePools": [{"id": "transparent", "monitored": true, "chainValueZat": 1}]
        }),
    ] {
        let server =
            JsonRpcTestServer::start([method("getblock").reply(RpcReply::result(response))])?;
        let source = regtest_source(&server)?;

        assert!(matches!(
            source.fetch_block_value_pool_balances(block_id).await,
            Err(SourceError::SourceProtocolMismatch { .. })
        ));
    }

    Ok(())
}

#[tokio::test]
async fn fetch_block_value_pool_balances_rejects_invalid_pool_entries() -> eyre::Result<()> {
    let block_hash_hex = "03".repeat(32);
    let block_id = BlockId::new(
        BlockHeight::new(42),
        decode_rpc_block_hash(&block_hash_hex)?,
    );
    for value_pools in [
        json!([{"id": "", "monitored": true, "chainValueZat": 1}]),
        json!([
            {"id": "sapling", "monitored": true, "chainValueZat": 1},
            {"id": "sapling", "monitored": false}
        ]),
        json!([{"id": "orchard", "monitored": true, "chainValueZat": -1}]),
    ] {
        let server =
            JsonRpcTestServer::start([method("getblock").reply(RpcReply::result(json!({
                "hash": block_hash_hex,
                "height": 42,
                "time": 1,
                "valuePools": value_pools
            })))])?;
        let source = regtest_source(&server)?;

        assert!(matches!(
            source.fetch_block_value_pool_balances(block_id).await,
            Err(SourceError::SourceProtocolMismatch { .. })
        ));
        assert!(
            source
                .capabilities()
                .supports(NodeCapability::BlockValuePoolBalances)
        );
    }

    Ok(())
}

#[tokio::test]
async fn fetch_block_value_pool_balances_requires_verbose_value_pools() -> eyre::Result<()> {
    let block_hash_hex = "04".repeat(32);
    let block_id = BlockId::new(
        BlockHeight::new(42),
        decode_rpc_block_hash(&block_hash_hex)?,
    );
    let server = JsonRpcTestServer::start([method("getblock").reply(RpcReply::result(json!({
        "hash": block_hash_hex,
        "height": 42,
        "time": 1
    })))])?;
    let source = regtest_source(&server)?;

    assert!(matches!(
        source.fetch_block_value_pool_balances(block_id).await,
        Err(SourceError::NodeCapabilityMissing {
            capability: NodeCapability::BlockValuePoolBalances
        })
    ));

    Ok(())
}

fn fixture_block() -> eyre::Result<Value> {
    serde_json::from_str(zinder_testkit::block_fixtures::Z3_REGTEST_BLOCK_1)
        .map_err(|error| eyre!("failed to parse fixture block: {error}"))
}

fn string_field<'fixture>(
    fixture: &'fixture Value,
    field_name: &'static str,
) -> eyre::Result<&'fixture str> {
    fixture
        .get(field_name)
        .and_then(Value::as_str)
        .ok_or_else(|| eyre!("fixture field {field_name} must be a string"))
}

#[tokio::test]
async fn poll_upstream_health_falls_back_to_verification_progress() -> eyre::Result<()> {
    let server =
        JsonRpcTestServer::start([method("getblockchaininfo").reply(RpcReply::result(json!({
            "blocks": 50,
            "estimatedheight": 1_000,
            "verificationprogress": 0.5,
            "valuePools": [],
            "upgrades": {},
        })))])?;
    let source = testnet_source(&server)?;

    let snapshot = source.poll_upstream_health().await?;
    assert!(!snapshot.ready_for_queries);
    assert_eq!(
        snapshot.source,
        UPSTREAM_HEALTH_SOURCE_VERIFICATION_PROGRESS_FALLBACK
    );
    assert_eq!(
        snapshot.reason.as_ref(),
        UPSTREAM_HEALTH_REASON_VERIFICATION_PROGRESS_BELOW_FLOOR
    );
    assert_eq!(snapshot.upstream_committed_height, Some(50));
    assert_eq!(snapshot.upstream_estimated_height, Some(1_000));
    assert_eq!(snapshot.upstream_verification_progress, Some(0.5));
    Ok(())
}

#[tokio::test]
async fn poll_upstream_health_treats_regtest_tip_observation_as_ready() -> eyre::Result<()> {
    let server =
        JsonRpcTestServer::start([method("getblockchaininfo").reply(RpcReply::result(json!({
            "blocks": 125,
            "estimatedheight": 6_519_740,
            "verificationprogress": 1.0,
            "valuePools": [],
            "upgrades": {},
        })))])?;
    let source = regtest_source(&server)?;

    let snapshot = source.poll_upstream_health().await?;
    assert!(snapshot.ready_for_queries);
    assert_eq!(snapshot.upstream_committed_height, Some(125));
    assert_eq!(snapshot.upstream_estimated_height, Some(6_519_740));
    Ok(())
}

#[tokio::test]
async fn poll_upstream_health_flags_estimated_gap_when_progress_is_above_floor() -> eyre::Result<()>
{
    let server =
        JsonRpcTestServer::start([method("getblockchaininfo").reply(RpcReply::result(json!({
            "blocks": 100,
            "estimatedheight": 200,
            "verificationprogress": 0.9995,
            "valuePools": [],
            "upgrades": {},
        })))])?;
    let source = testnet_source(&server)?;

    let snapshot = source.poll_upstream_health().await?;
    assert!(!snapshot.ready_for_queries);
    assert_eq!(
        snapshot.reason.as_ref(),
        UPSTREAM_HEALTH_REASON_ESTIMATED_GAP_ABOVE_FLOOR
    );
    assert_eq!(snapshot.upstream_committed_height, Some(100));
    assert_eq!(snapshot.upstream_estimated_height, Some(200));
    Ok(())
}

#[tokio::test]
async fn poll_upstream_health_reports_ready_when_progress_and_gap_within_floors() -> eyre::Result<()>
{
    let server =
        JsonRpcTestServer::start([method("getblockchaininfo").reply(RpcReply::result(json!({
            "blocks": 2_500_000,
            "estimatedheight": 2_500_005,
            "verificationprogress": 0.9999,
            "valuePools": [],
            "upgrades": {},
        })))])?;
    let source = testnet_source(&server)?;

    let snapshot = source.poll_upstream_health().await?;
    assert!(snapshot.ready_for_queries);
    assert_eq!(
        snapshot.source,
        UPSTREAM_HEALTH_SOURCE_VERIFICATION_PROGRESS_FALLBACK
    );
    assert_eq!(snapshot.upstream_committed_height, Some(2_500_000));
    assert_eq!(snapshot.upstream_estimated_height, Some(2_500_005));
    Ok(())
}

#[tokio::test]
async fn poll_upstream_health_falls_back_when_ready_endpoint_unreachable() -> eyre::Result<()> {
    let server =
        JsonRpcTestServer::start([method("getblockchaininfo").reply(RpcReply::result(json!({
            "blocks": 50,
            "estimatedheight": 1_000,
            "verificationprogress": 0.4,
            "valuePools": [],
            "upgrades": {},
        })))])?;
    // Point the health probe at a port that nothing listens on so the
    // first call errors out and the source falls back to the JSON-RPC
    // path within the same `poll_upstream_health` invocation.
    let source = testnet_source(&server)?.with_health_config(Some(NodeHealthConfig::new(
        "http://127.0.0.1:1/ready".to_owned(),
        Duration::from_millis(500),
        0.999,
        10,
    )));

    let snapshot = source.poll_upstream_health().await?;
    assert!(!snapshot.ready_for_queries);
    assert_eq!(
        snapshot.source,
        UPSTREAM_HEALTH_SOURCE_VERIFICATION_PROGRESS_FALLBACK
    );
    assert_eq!(snapshot.upstream_committed_height, Some(50));
    Ok(())
}

/// A `/ready` endpoint that never answers holds the poll for two seconds.
///
/// The poll then falls back to JSON-RPC whatever its interval, so a caller
/// with a short deadline still gets an answer.
#[tokio::test]
async fn poll_upstream_health_falls_back_when_ready_endpoint_never_answers() -> eyre::Result<()> {
    let server =
        JsonRpcTestServer::start([method("getblockchaininfo").reply(RpcReply::result(json!({
            "blocks": 50,
            "estimatedheight": 50,
            "verificationprogress": 1.0,
            "valuePools": [],
            "upgrades": {},
        })))])?;
    // Never accepts: the kernel completes the handshake, and the probe's
    // request then waits for an answer that never comes.
    let silent_listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let source = testnet_source(&server)?.with_health_config(Some(NodeHealthConfig::new(
        format!("http://{}/ready", silent_listener.local_addr()?),
        Duration::from_secs(30),
        0.999,
        10,
    )));

    let snapshot = tokio::time::timeout(Duration::from_secs(5), source.poll_upstream_health())
        .await
        .map_err(|_elapsed| eyre!("the poll waited out the silent ready endpoint's interval"))??;

    assert!(snapshot.ready_for_queries);
    assert_eq!(
        snapshot.source,
        UPSTREAM_HEALTH_SOURCE_VERIFICATION_PROGRESS_FALLBACK
    );
    Ok(())
}

/// A failed ready probe logs the health address with its credentials
/// redacted, so a standby evaluation of a fallback never writes them.
#[tokio::test]
async fn a_failed_ready_probe_logs_the_health_address_without_credentials() -> eyre::Result<()> {
    let capture = LogCapture::install_for_target("zinder::source");
    let server =
        JsonRpcTestServer::start([method("getblockchaininfo").reply(RpcReply::result(json!({
            "blocks": 50,
            "estimatedheight": 50,
            "verificationprogress": 1.0,
            "valuePools": [],
            "upgrades": {},
        })))])?;
    let source = testnet_source(&server)?.with_health_config(Some(NodeHealthConfig::new(
        "http://zebra:health-secret@127.0.0.1:1/ready?token=query-secret".to_owned(),
        Duration::from_millis(500),
        0.999,
        10,
    )));

    source.poll_upstream_health().await?;

    let events = capture.events();
    let unreachable = events
        .iter()
        .find(|event| event.field("event") == Some("upstream_health_endpoint_unreachable"))
        .ok_or_else(|| eyre!("the failed ready probe was not logged"))?;
    assert_eq!(
        unreachable.field("addr"),
        Some("http://[REDACTED]@127.0.0.1:1/ready?[REDACTED]")
    );
    for event in &events {
        for field in event.fields.values() {
            assert!(!field.contains("secret"), "{event:?}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn poll_upstream_health_uses_ready_endpoint_when_configured() -> eyre::Result<()> {
    assert_ready_endpoint_is_polled("127.0.0.1:0").await
}

/// An IPv6 literal keeps its brackets in the URI host; the probe must still connect.
#[tokio::test]
async fn poll_upstream_health_uses_an_ipv6_ready_endpoint() -> eyre::Result<()> {
    assert_ready_endpoint_is_polled("[::1]:0").await
}

async fn assert_ready_endpoint_is_polled(bind: &str) -> eyre::Result<()> {
    use std::net::SocketAddr;

    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    let listener = TcpListener::bind(bind).await?;
    let bound: SocketAddr = listener.local_addr()?;
    let accept_handle = tokio::spawn(async move {
        let (mut stream, _) = listener
            .accept()
            .await
            .map_err(|error| eyre!("accept failed: {error}"))?;
        let mut request_buffer = [0_u8; 1024];
        let _bytes_read = stream
            .read(&mut request_buffer)
            .await
            .map_err(|error| eyre!("request read failed: {error}"))?;
        stream
            .write_all(
                b"HTTP/1.1 503 Service Unavailable\r\n\
                  Content-Length: 18\r\n\
                  Content-Type: text/plain\r\n\
                  Connection: close\r\n\
                  \r\n\
                  insufficient peers",
            )
            .await
            .map_err(|error| eyre!("response write failed: {error}"))?;
        stream
            .shutdown()
            .await
            .map_err(|error| eyre!("stream shutdown failed: {error}"))?;
        Ok::<(), eyre::Report>(())
    });

    let json_rpc_server = JsonRpcTestServer::start(Vec::<zinder_testkit::JsonRpcStub>::new())?;
    let source = regtest_source(&json_rpc_server)?.with_health_config(Some(NodeHealthConfig::new(
        format!("http://{bound}/ready"),
        Duration::from_secs(5),
        0.999,
        10,
    )));

    let snapshot = source.poll_upstream_health().await?;
    accept_handle
        .await
        .map_err(|error| eyre!("ready endpoint task panicked: {error}"))??;

    assert!(!snapshot.ready_for_queries);
    assert_eq!(snapshot.source, "zebra_ready_endpoint");
    assert_eq!(snapshot.reason.as_ref(), "insufficient peers");
    Ok(())
}

/// First-contact verification asks the node for the block at the reader's
/// tip height, so a node on another chain with the same activation table is
/// told apart by its block hash.
#[tokio::test]
async fn holds_block_compares_the_block_hash_at_its_height() -> eyre::Result<()> {
    let held = BlockId::new(BlockHeight::new(7), BlockHash::from_bytes([0x07; 32]));
    let held_hash_hex = json!(zinder_core::wire::encode_rpc_block_hash_hex(held.hash));
    let server = JsonRpcTestServer::start([
        method("getblockhash").reply(RpcReply::result(held_hash_hex.clone())),
        method("getblockhash").reply(RpcReply::result(held_hash_hex)),
    ])?;
    let source = regtest_source(&server)?;

    assert!(zinder_source::BroadcastNodeProbe::holds_block(&source, held).await?);
    let other = BlockId::new(held.height, BlockHash::from_bytes([0x70; 32]));
    assert!(!zinder_source::BroadcastNodeProbe::holds_block(&source, other).await?);
    let requests = server.requests_for("getblockhash")?;
    assert_eq!(requests.len(), 2);
    assert!(
        requests.iter().all(|request| request.params == json!([7])),
        "getblockhash takes the height as a number: {requests:?}"
    );
    Ok(())
}

/// A node that has not reached the reader's tip holds no block there, which
/// is a retryable read failure rather than evidence of another chain.
#[tokio::test]
async fn holds_block_above_the_node_tip_is_block_unavailable() -> eyre::Result<()> {
    let server = JsonRpcTestServer::start([
        method("getblockhash").reply(RpcReply::error("height out of range"))
    ])?;
    let source = regtest_source(&server)?;

    let error = zinder_source::BroadcastNodeProbe::holds_block(
        &source,
        BlockId::new(BlockHeight::new(9), BlockHash::from_bytes([0x09; 32])),
    )
    .await
    .err()
    .ok_or_else(|| eyre!("a block above the node tip must not be reported as held"))?;
    assert!(
        matches!(
            error,
            SourceError::BlockUnavailable { height, .. } if height == BlockHeight::new(9)
        ),
        "unexpected error: {error:?}"
    );
    Ok(())
}

fn broadcast_source(
    json_rpc_addr: &str,
    broadcast_timeout: Option<Duration>,
) -> Result<ZebraJsonRpcSource, SourceError> {
    ZebraJsonRpcSource::with_options(
        Network::ZcashRegtest,
        json_rpc_addr,
        NodeAuth::None,
        zinder_source::ZebraJsonRpcSourceOptions {
            request_timeout: Duration::from_secs(30),
            max_response_bytes: NonZeroU64::MIN.saturating_add((1 << 20) - 1),
            broadcast_timeout,
            ..zinder_source::ZebraJsonRpcSourceOptions::default()
        },
    )
}

/// A node that accepts the connection and never answers holds a broadcast
/// only until `broadcast_timeout`, and the failure is classified as an
/// unreachable node, which a reader's broadcast fails over on.
#[tokio::test]
async fn broadcast_to_a_hung_node_times_out_as_node_unreachable() -> eyre::Result<()> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let held_connections = tokio::spawn(async move {
        let mut open_connections = Vec::new();
        while let Ok((connection, _)) = listener.accept().await {
            open_connections.push(connection);
        }
        open_connections.len()
    });
    let source = broadcast_source(
        &format!("http://{address}"),
        Some(Duration::from_millis(200)),
    )?;

    let outcome = tokio::time::timeout(
        Duration::from_secs(10),
        source.broadcast_transaction(RawTransactionBytes::new([0x01])),
    )
    .await?;
    held_connections.abort();

    let error = outcome
        .err()
        .ok_or_else(|| eyre!("a broadcast to a hung node must fail"))?;
    assert_eq!(
        error.upstream_classification(),
        SourceFailureClass::NodeUnreachable,
        "unexpected error: {error:?}"
    );
    Ok(())
}

/// A stopped node refuses the connection, which is also an unreachable node.
#[tokio::test]
async fn broadcast_to_a_refusing_node_fails_as_node_unreachable() -> eyre::Result<()> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    drop(listener);
    let source = broadcast_source(&format!("http://{address}"), Some(Duration::from_secs(5)))?;

    let error = source
        .broadcast_transaction(RawTransactionBytes::new([0x01]))
        .await
        .err()
        .ok_or_else(|| eyre!("a broadcast to a stopped node must fail"))?;

    assert_eq!(
        error.upstream_classification(),
        SourceFailureClass::NodeUnreachable,
        "unexpected error: {error:?}"
    );
    Ok(())
}

#[tokio::test]
async fn mined_transaction_bytes_batch_preserves_order_handles_not_found_and_splits_oversized()
-> eyre::Result<()> {
    let id_a = TransactionId::from_bytes([0x11; 32]);
    let id_missing = TransactionId::from_bytes([0x22; 32]);
    let id_b = TransactionId::from_bytes([0x33; 32]);
    let id_bad = TransactionId::from_bytes([0x44; 32]);
    let hash_hex = "ab".repeat(32);
    let block_hash = decode_rpc_block_hash(&hash_hex)?;
    let txid_a = zinder_core::wire::encode_rpc_transaction_id_hex(id_a);
    let txid_missing = zinder_core::wire::encode_rpc_transaction_id_hex(id_missing);
    let txid_bad = zinder_core::wire::encode_rpc_transaction_id_hex(id_bad);
    let hash_for_reply = hash_hex.clone();
    let server =
        JsonRpcTestServer::start([method("getrawtransaction").reply_with(move |params| {
            let requested = params[0].as_str().unwrap_or_default();
            if requested == txid_missing {
                return RpcReply::error_with_code(-5, "transaction not found");
            }
            if requested == txid_bad {
                return RpcReply::result(json!({
                    "txid": requested,
                    "height": 7,
                    "blockhash": hash_for_reply,
                    "hex": "zz",
                }));
            }
            let body = if requested == txid_a { "0102" } else { "0304" };
            RpcReply::result(json!({
                "txid": requested,
                "height": 7,
                "blockhash": hash_for_reply,
                "hex": body,
            }))
        })])?;
    let source = regtest_source(&server)?;
    let outcomes = source
        .fetch_mined_transaction_bytes_batch(&[id_a, id_missing, id_b, id_bad])
        .await?;
    assert_eq!(server.batch_sizes(), vec![4]);
    assert_eq!(outcomes.len(), 4);
    assert_eq!(
        outcomes[0].as_ref().ok().and_then(Clone::clone),
        Some((BlockId::new(BlockHeight::new(7), block_hash), vec![1, 2]))
    );
    assert!(matches!(outcomes[1], Ok(None)));
    assert_eq!(
        outcomes[2].as_ref().ok().and_then(Clone::clone),
        Some((BlockId::new(BlockHeight::new(7), block_hash), vec![3, 4]))
    );
    assert!(matches!(
        outcomes[3],
        Err(SourceError::InvalidRawTransactionHex { .. })
    ));
    Ok(())
}

#[tokio::test]
async fn mined_transaction_bytes_batch_splits_oversized_responses() -> eyre::Result<()> {
    let id_a = TransactionId::from_bytes([0x11; 32]);
    let id_missing = TransactionId::from_bytes([0x22; 32]);
    let id_b = TransactionId::from_bytes([0x33; 32]);
    let hash_hex = "ab".repeat(32);
    // Tight response cap forces recursive split until individual calls fit.
    let big_hex = "aa".repeat(256);
    let hash_for_split = hash_hex.clone();
    let split_server =
        JsonRpcTestServer::start([method("getrawtransaction").reply_with(move |params| {
            RpcReply::result(json!({
                "txid": params[0],
                "height": 9,
                "blockhash": hash_for_split,
                "hex": big_hex,
            }))
        })])?;
    let split_source = ZebraJsonRpcSource::with_options(
        Network::ZcashRegtest,
        split_server.url(),
        NodeAuth::None,
        zinder_source::ZebraJsonRpcSourceOptions {
            request_timeout: Duration::from_secs(5),
            max_response_bytes: NonZeroU64::new(1024).ok_or_else(|| eyre!("nonzero"))?,
            ..zinder_source::ZebraJsonRpcSourceOptions::default()
        },
    )?;
    let split_outcomes = split_source
        .fetch_mined_transaction_bytes_batch(&[id_a, id_b, id_missing])
        .await?;
    assert_eq!(split_outcomes.len(), 3);
    assert!(split_outcomes.iter().all(Result::is_ok));
    assert_eq!(split_server.batch_sizes().first().copied().unwrap_or(0), 3);
    Ok(())
}

#[tokio::test]
async fn mined_transaction_bytes_batch_falls_back_on_non_array_reply() -> eyre::Result<()> {
    let id_a = TransactionId::from_bytes([0x51; 32]);
    let id_b = TransactionId::from_bytes([0x52; 32]);
    let hash_hex = "cd".repeat(32);
    let block_hash = decode_rpc_block_hash(&hash_hex)?;
    let hash_for_reply = hash_hex.clone();
    let server =
        JsonRpcTestServer::start([method("getrawtransaction").reply_with(move |params| {
            RpcReply::result(json!({
                "txid": params[0],
                "height": 3,
                "blockhash": hash_for_reply,
                "hex": "0a0b",
            }))
        })])?;
    server.shape_batch_responses(|_| {
        vec![zinder_testkit::BatchResponseShape::SingleErrorObject {
            code: -32600,
            message: "batch requests are not supported".to_owned(),
        }]
    });
    let source = regtest_source(&server)?;
    let outcomes = source
        .fetch_mined_transaction_bytes_batch(&[id_a, id_b])
        .await?;
    assert_eq!(outcomes.len(), 2);
    for outcome in outcomes {
        assert_eq!(
            outcome?,
            Some((
                BlockId::new(BlockHeight::new(3), block_hash),
                vec![0x0a, 0x0b]
            ))
        );
    }
    assert_eq!(server.batch_sizes(), vec![2]);
    Ok(())
}

#[tokio::test]
async fn fetch_block_transactions_verifies_header_and_extracts_in_order() -> eyre::Result<()> {
    let fixture = fixture_block()?;
    let raw_hex = string_field(&fixture, "raw_block_hex")?.to_owned();
    let raw_bytes = hex::decode(&raw_hex)?;
    let header = zinder_source::block_header_from_raw_block_bytes(BlockHeight::new(1), &raw_bytes)?;
    let decoded = zinder_source::decode::decode_block(&raw_bytes)?;
    let coinbase = decoded
        .transactions()
        .first()
        .ok_or_else(|| eyre!("fixture block lacks coinbase"))?;
    let coinbase_id = coinbase.transaction_id();
    let expected_bytes = raw_bytes[coinbase.byte_range()].to_vec();
    let missing_id = TransactionId::from_bytes([0xff; 32]);

    let raw_for_server = raw_hex.clone();
    let server = JsonRpcTestServer::start([
        method("getblock").reply_with(move |_| RpcReply::result(json!(raw_for_server)))
    ])?;
    let source = regtest_source(&server)?;
    let block_id = header.block_id;
    let extracted = source
        .fetch_block_transactions(block_id, &[missing_id, coinbase_id])
        .await?
        .ok_or_else(|| eyre!("expected block"))?;
    assert_eq!(extracted, vec![None, Some(expected_bytes)]);

    // Mismatched hash must fail closed with SourceProtocolMismatch.
    let wrong_block = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([0xee; 32]));
    let mismatch = source
        .fetch_block_transactions(wrong_block, &[coinbase_id])
        .await;
    assert!(matches!(
        mismatch,
        Err(SourceError::SourceProtocolMismatch { .. })
    ));

    // Outside-best-chain refusal maps cleanly to Ok(None).
    let absent_server = JsonRpcTestServer::start([
        method("getblock").reply(RpcReply::error_with_code(-5, "block not in the main chain"))
    ])?;
    let absent_source = regtest_source(&absent_server)?;
    assert_eq!(
        absent_source
            .fetch_block_transactions(block_id, &[coinbase_id])
            .await?,
        None
    );
    Ok(())
}
