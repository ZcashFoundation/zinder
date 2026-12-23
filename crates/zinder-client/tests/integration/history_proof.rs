//! Anchored history proofs and verified tree states read through the SDK
//! from a production `ChainIndex` listener.
//!
//! Each case publishes the solved history-chain fixture into a light-client
//! proof store, follows it across the NU7 activation, serves the store over
//! gRPC, and verifies what `RemoteChainIndex` returns under anchors and an
//! activation schedule the wallet takes from the fixture. The `RocksDB`
//! store is written by the production ingest construction and follower; the
//! `PostgreSQL` cases and the cross-store byte comparison need a disposable
//! database.

mod cases;
mod chain;
mod postgres;
mod replay;
mod rocksdb;
mod server;

use zinder_ingest::RawBlobPolicy;

use self::{
    chain::{Branch, HistoryBranches},
    rocksdb::RocksDbHistoryStore,
};

macro_rules! rocksdb_cases {
    ($($case:ident),+ $(,)?) => {
        $(
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn $case() -> eyre::Result<()> {
                cases::$case::<RocksDbHistoryStore>().await
            }
        )+
    };
}

rocksdb_cases!(
    scans_handle_pin_expiry_between_witness_pages,
    dense_witness_pages_bind_a_v6_sapling_spend,
    authenticated_scans_follow_the_named_branch,
    authenticated_scans_reject_changed_fields_and_missing_blocks,
    disabled_proofs_do_not_change_ordinary_reads,
    proof_wire_limits_and_pins_are_enforced,
    anchored_tree_states_verify_in_every_history_epoch,
    one_proof_bridges_every_activation_under_the_anchor,
    consensus_headers_are_the_fixture_headers,
    an_anchor_the_server_does_not_serve_is_refused,
    a_trusted_schedule_or_proof_that_disagrees_fails_closed,
    a_reorg_across_an_activation_serves_the_winning_branch,
);

/// A store that retains raw blocks reassembles headers from them and serves
/// the same evidence as one that keeps only the solutions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_and_lean_stores_serve_identical_history_evidence() -> eyre::Result<()> {
    let chain = HistoryBranches::load()?;
    let lean = cases::deploy::<RocksDbHistoryStore>(&chain, RawBlobPolicy::None).await?;
    let full = cases::deploy::<RocksDbHistoryStore>(&chain, RawBlobPolicy::All).await?;
    assert_eq!(
        cases::served_evidence(&lean.connect()?, &chain, Branch::Main).await?,
        cases::served_evidence(&full.connect()?, &chain, Branch::Main).await?,
    );
    lean.shut_down().await?;
    full.shut_down().await
}

async fn check_replay(
    replay: replay::Replay,
    check: impl AsyncFnOnce(zinder_client::RemoteChainIndex) -> eyre::Result<()>,
) -> eyre::Result<()> {
    use zinder_client::{Network, RemoteChainIndex, RemoteOpenOptions};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let token = tokio_util::sync::CancellationToken::new();
    let shutdown = token.clone().drop_guard();
    let server = tokio::spawn(
        zinder_runtime::public_grpc_server(zinder_runtime::ClientAddressSource::Connection)
            .add_service(replay)
            .serve_with_incoming_shutdown(listener, token.cancelled_owned()),
    );
    let index = RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint,
        network: Network::ZcashMainnet,
    })?;
    let assertions = check(index).await;
    drop(shutdown);
    server.await??;
    assertions
}

fn replay_anchor() -> eyre::Result<zinder_client::HistoryAnchor> {
    use zinder_client::{BlockHeight, BlockId, HistoryAnchor, Network};
    Ok(HistoryAnchor::new(
        Network::ZcashMainnet,
        BlockId::new(
            BlockHeight::new(replay::HEIGHT),
            zinder_core::wire::decode_rpc_block_hash_hex(replay::HASH)?,
        ),
    )?)
}

// The fixture server expires a view after returning the proof. A refresh
// must repeat both reads, never replace the checkpoint, and stay bounded.
#[tokio::test]
async fn a_verified_read_refreshes_only_an_implicit_pin_and_only_once() -> eyre::Result<()> {
    use std::sync::atomic::Ordering;
    use zinder_client::{BlockHeight, BlockId, ChainIndex, IndexerError};
    use zinder_core::wire::decode_rpc_block_hash_hex;

    let leaf = BlockHeight::new(replay::LEAF);
    let anchor = replay_anchor()?;
    for (expires, pinned, omit_state, attempts) in [
        (0, false, false, 1),
        (1, false, false, 2),
        (2, false, false, 2),
        (1, true, false, 1),
        (0, true, true, 0),
    ] {
        let replay = replay::Replay {
            expires,
            omit_state,
            ..Default::default()
        };
        let calls = replay.calls.clone();
        check_replay(replay, async |index| {
            let answer = if pinned {
                index
                    .snapshot()
                    .await?
                    .verified_tree_state_at(leaf, &anchor)
                    .await
            } else {
                index.verified_tree_state_at(leaf, &anchor, None).await
            };
            if omit_state {
                assert!(matches!(
                    answer,
                    Err(IndexerError::FailedPrecondition { .. })
                ));
            } else if expires >= attempts {
                assert!(matches!(
                    answer,
                    Err(IndexerError::ChainEpochPinUnavailable)
                ));
            } else {
                let state = answer?;
                assert_eq!(
                    state.block().block_id(),
                    BlockId::new(leaf, decode_rpc_block_hash_hex(replay::LEAF_HASH)?)
                );
            }
            assert_eq!(calls.tips.load(Ordering::SeqCst), usize::from(pinned));
            assert_eq!(calls.proofs.load(Ordering::SeqCst), attempts);
            assert_eq!(
                calls.pinned_proofs.load(Ordering::SeqCst),
                usize::from(pinned) * attempts
            );
            assert_eq!(calls.states.load(Ordering::SeqCst), attempts);
            Ok(())
        })
        .await?;
    }
    Ok(())
}

/// The replayed checkpoint under a schedule that stops before NU5.
fn anchor_without_nu5() -> eyre::Result<zinder_client::HistoryAnchor> {
    use zinder_client::{
        BlockHeight, ConsensusBranchId, HistoryAnchor, Network, NetworkUpgradeActivation,
        NetworkUpgradeActivations,
    };
    let activations = [
        (903_000, 0xf5b9_230b, "Heartwood"),
        (1_046_400, 0xe9ff_75a6, "Canopy"),
    ]
    .map(|(height, branch_id, name)| NetworkUpgradeActivation {
        activation_height: BlockHeight::new(height),
        branch_id: ConsensusBranchId::new(branch_id),
        name: name.to_owned(),
    });
    Ok(HistoryAnchor::with_activations(
        replay_anchor()?.block(),
        NetworkUpgradeActivations::new(Network::ZcashMainnet, activations.into())?,
    ))
}

#[tokio::test]
async fn an_outdated_schedule_is_reported_before_any_dependent_read() -> eyre::Result<()> {
    use std::sync::atomic::Ordering;
    use zinder_client::{BlockHeight, BlockHeightRange, ChainIndex, IndexerError, RetryPolicy};

    let [leaf, activation] = [replay::LEAF, replay::ACTIVATION].map(BlockHeight::new);
    let range = BlockHeightRange::inclusive(activation, activation);
    for (anchor, is_outdated) in [(anchor_without_nu5()?, true), (replay_anchor()?, false)] {
        for scans in [false, true] {
            let replay = replay::Replay::default();
            let calls = replay.calls.clone();
            check_replay(replay, async |index| {
                let refused = if scans {
                    index.authenticated_scan(range, &anchor, None).await.err()
                } else {
                    let heights = [leaf, activation];
                    let states = index.verified_tree_states_at(&heights, &anchor, None);
                    states.await.err()
                };
                if is_outdated {
                    let refused = refused.ok_or_else(|| eyre::eyre!("verified without NU5"))?;
                    assert!(
                        matches!(refused, IndexerError::UpgradeScheduleMismatch { .. }),
                        "{refused:?}"
                    );
                    assert_eq!(refused.retry_policy(), RetryPolicy::ClientActionRequired);
                }
                Ok(())
            })
            .await?;
            assert_eq!(calls.proofs.load(Ordering::SeqCst), 1);
            let dependent =
                calls.states.load(Ordering::SeqCst) + calls.others.load(Ordering::SeqCst);
            assert_eq!(dependent == 0, is_outdated, "{dependent} dependent reads");
        }
    }
    Ok(())
}

// Node versions are the server's claim, so neither answer blames the client.
#[tokio::test]
async fn an_unreadable_node_version_is_typed_only_when_it_is_newer() -> eyre::Result<()> {
    use zinder_client::{BlockHeight, ChainIndex, IndexerError, RetryPolicy};

    let anchor = replay_anchor()?;
    for version in [0, 4] {
        let replay = replay::Replay {
            node_version: Some(version),
            ..Default::default()
        };
        check_replay(replay, async |index| {
            let leaf = BlockHeight::new(replay::LEAF);
            let raw = index.history_proof(anchor.block(), &[leaf], None).await;
            let verified = index.verified_tree_state_at(leaf, &anchor, None).await;
            for error in [raw.err(), verified.err()] {
                let error = error.ok_or_else(|| eyre::eyre!("version {version} was read"))?;
                if version == 0 {
                    assert!(matches!(error, IndexerError::MalformedResponse { .. }));
                } else {
                    assert!(matches!(error, IndexerError::UnsupportedProofFormat { .. }));
                }
                assert_ne!(error.retry_policy(), RetryPolicy::ClientActionRequired);
            }
            Ok(())
        })
        .await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_batch_reuses_the_activation_path_and_discards_partial_reads_on_expiry()
-> eyre::Result<()> {
    use std::sync::atomic::Ordering;
    use zinder_client::{BlockHeight, ChainIndex, IndexerError};

    let heights = [replay::ACTIVATION, replay::LEAF].map(BlockHeight::new);
    let anchor = replay_anchor()?;
    for (expires, pinned, change_time, omit_state, attempts) in [
        (0, false, false, false, 1),
        (1, false, false, false, 2),
        (2, false, false, false, 2),
        (1, true, false, false, 1),
        (0, false, true, false, 1),
        (0, false, false, true, 0),
    ] {
        let replay = replay::Replay {
            expires,
            expires_after: 1,
            change_time,
            omit_state,
            ..Default::default()
        };
        let calls = replay.calls.clone();
        check_replay(replay, async |index| {
            let answer = if pinned {
                index
                    .snapshot()
                    .await?
                    .verified_tree_states_at(&heights, &anchor)
                    .await
            } else {
                index.verified_tree_states_at(&heights, &anchor, None).await
            };
            if omit_state {
                assert!(matches!(
                    answer,
                    Err(IndexerError::FailedPrecondition { .. })
                ));
            } else if change_time {
                assert!(matches!(
                    answer,
                    Err(IndexerError::TreeStateVerificationFailed { .. })
                ));
            } else if expires >= attempts {
                assert!(matches!(
                    answer,
                    Err(IndexerError::ChainEpochPinUnavailable)
                ));
            } else {
                let states = answer?;
                let returned = states
                    .iter()
                    .map(|state| state.block().block_id().height)
                    .collect::<Vec<_>>();
                assert_eq!(returned, heights);
            }
            Ok(())
        })
        .await?;
        assert_eq!(calls.tips.load(Ordering::SeqCst), usize::from(pinned));
        assert_eq!(calls.proofs.load(Ordering::SeqCst), attempts);
        assert_eq!(calls.states.load(Ordering::SeqCst), attempts * 2);
    }
    Ok(())
}
