//! History-proof cases every light-client proof store must pass, written
//! against [`HistoryStore`] and the SDK alone.
//!
//! The wallet trusts the fixture's anchor blocks and activation schedule;
//! every other byte comes from the server through `RemoteChainIndex`.

use eyre::{OptionExt as _, ensure, eyre};
use zinder_client::{
    BlockHeight, BlockSelector, Capability, CapabilityDescriptor, ChainIndex, ChainSnapshot,
    ConsensusBranchId, ErrorReason, HistoryAnchor, HistoryProof, IndexerError, Network,
    NetworkUpgradeActivations, RemoteChainIndex, VerifiedTreeState,
};
use zinder_core::history::{HistoryPath, HistoryVersion};
use zinder_ingest::RawBlobPolicy;
use zinder_proto::v1::chain::{self, chain_index_client::ChainIndexClient};

use super::{
    chain::{Branch, HistoryBranches},
    server::{HistoryDeployment, HistoryStore, MAIN_TIP},
};

mod dense;
pub(super) use dense::{
    dense_witness_pages_bind_a_v6_sapling_spend, scans_handle_pin_expiry_between_witness_pages,
};

/// One leaf in each of the fixture's eight history epochs, scrambled so
/// results must follow the request order.
const ONE_LEAF_PER_EPOCH: [u32; 8] = [26, 2, 17, 8, 20, 5, 14, 11];

/// Each epoch the fixture's main branch commits under its tip: start,
/// branch, tree version, and the height whose header commits it.
const MAIN_EPOCHS: [(u32, u32, HistoryVersion, u32); 8] = [
    (1, 0xf5b9_230b, HistoryVersion::V1, 4),
    (4, 0xe9ff_75a6, HistoryVersion::V1, 7),
    (7, 0xc2d6_d0b4, HistoryVersion::V2, 10),
    (10, 0xc8e7_1055, HistoryVersion::V2, 13),
    (13, 0x4dec_4df0, HistoryVersion::V2, 16),
    (16, 0x5437_f330, HistoryVersion::V2, 19),
    (19, 0x37a5_165b, HistoryVersion::V3, 25),
    (25, 0x7719_0ad9, HistoryVersion::V3, 30),
];

/// Publishes the fixture's main branch through [`MAIN_TIP`] and serves it.
pub(super) async fn deploy<S: HistoryStore>(
    chain: &HistoryBranches,
    policy: RawBlobPolicy,
) -> eyre::Result<HistoryDeployment<S>> {
    HistoryDeployment::on_main(chain, policy, true).await
}

fn heights(values: &[u32]) -> Vec<BlockHeight> {
    values.iter().copied().map(BlockHeight::new).collect()
}

/// A verified tree state at a leaf in every epoch carries the fixture's
/// block identity, time, and independently derived roots, and the same
/// state an unverified read returns.
pub(super) async fn anchored_tree_states_verify_in_every_history_epoch<S: HistoryStore>()
-> eyre::Result<()> {
    let chain = HistoryBranches::load()?;
    let deployment = deploy::<S>(&chain, RawBlobPolicy::None).await?;
    let index = deployment.connect()?;
    let anchor = chain.anchor(Branch::Main, MAIN_TIP)?;
    // Every activation block, the first leaf, and the anchor's parent.
    let edges = [1, 4, 7, 10, 13, 16, 19, 25, MAIN_TIP.value() - 1];
    for height in heights(&ONE_LEAF_PER_EPOCH)
        .into_iter()
        .chain(heights(&edges))
    {
        let verified = index.verified_tree_state_at(height, &anchor, None).await?;
        let block = verified.block();
        let expected = chain.block(Branch::Main, height)?;
        assert_eq!(block.block_id(), chain.block_id(Branch::Main, height)?);
        assert_eq!(block.block_time(), expected.block_time_seconds);
        assert_eq!(block.anchor(), anchor.block());
        assert_eq!(block.roots(), chain.roots(Branch::Main, height)?);
        let unverified = index.tree_state_at(height, None).await?;
        assert_eq!(
            verified.into_state(),
            unverified,
            "height {}",
            height.value()
        );
    }

    let snapshot = ChainSnapshot::capture(&index).await?;
    let pinned = snapshot
        .verified_tree_state_at(BlockHeight::new(25), &anchor)
        .await?;
    assert_eq!(
        pinned.block().roots(),
        chain.roots(Branch::Main, BlockHeight::new(25))?
    );
    reject_mismatched_tree_states(&pinned)?;
    deployment.shut_down().await
}

fn reject_mismatched_tree_states(verified: &VerifiedTreeState) -> eyre::Result<()> {
    let reject = |state| {
        assert!(matches!(
            VerifiedTreeState::bind(state, verified.block().clone()),
            Err(IndexerError::TreeStateVerificationFailed { .. })
        ));
    };
    let state = verified.state();
    let mut wrong_block = state.clone();
    wrong_block.block_hash = verified.block().anchor().hash;
    reject(wrong_block);
    let mut wrong_height = state.clone();
    wrong_height.height = BlockHeight::new(24);
    reject(wrong_height);
    let mut wrong_time = state.clone();
    wrong_time.block_time_seconds ^= 1;
    reject(wrong_time);

    let payload: serde_json::Value = serde_json::from_slice(&state.payload_bytes)?;
    let mut unknown = payload.clone();
    unknown["extra"] = serde_json::json!({});
    let mut duplicate = serde_json::to_string(&payload)?;
    duplicate.insert_str(1, &format!("\"sapling\":{},", payload["sapling"]));
    let mut oversized = payload.clone();
    oversized["sapling"]["commitments"]["finalState"] = "00"
        .repeat(zinder_core::MAX_COMMITMENT_TREE_FRONTIER_FINAL_STATE_BYTES + 1)
        .into();
    for payload_bytes in [
        serde_json::to_vec(&unknown)?,
        duplicate.into_bytes(),
        serde_json::to_vec(&oversized)?,
    ] {
        reject(zinder_client::TreeStateArtifact {
            payload_bytes,
            ..state.clone()
        });
    }
    for pool in ["sapling", "orchard", "ironwood"] {
        let mut missing = payload.clone();
        missing
            .as_object_mut()
            .and_then(|object| object.remove(pool))
            .ok_or_eyre("fixture must exercise every active pool")?;
        let mut empty = payload.clone();
        // The empty frontier is valid on its own. Its root must not replace a
        // populated pool's committed root.
        empty[pool]["commitments"]["finalState"] = "000000".into();
        let mut absent = payload.clone();
        absent[pool] = serde_json::Value::Null;
        let mut trailing = payload.clone();
        let encoded = payload[pool]["commitments"]["finalState"]
            .as_str()
            .ok_or_eyre("missing frontier")?;
        trailing[pool]["commitments"]["finalState"] = format!("{encoded}00").into();
        for changed in [missing, empty, absent, trailing] {
            let mut corrupted = state.clone();
            corrupted.payload_bytes = serde_json::to_vec(&changed)?;
            reject(corrupted);
        }
    }
    Ok(())
}

/// One proof for leaves in every epoch commits each epoch in order, bridges
/// every later epoch at its activation block, and verifies in request
/// order. A single early leaf needs the same bridges.
pub(super) async fn one_proof_bridges_every_activation_under_the_anchor<S: HistoryStore>()
-> eyre::Result<()> {
    let chain = HistoryBranches::load()?;
    let deployment = deploy::<S>(&chain, RawBlobPolicy::None).await?;
    let index = deployment.connect()?;
    let anchor = chain.anchor(Branch::Main, MAIN_TIP)?;
    let snapshot = ChainSnapshot::capture(&index).await?;
    let requested = heights(&ONE_LEAF_PER_EPOCH);

    let proof = snapshot.history_proof(anchor.block(), &requested).await?;
    check_main_epochs(&proof, &requested)?;
    let verified = snapshot.verified_history(&anchor, &requested).await?;
    let verified_ids = verified
        .iter()
        .map(zinder_client::VerifiedHistoryBlock::block_id)
        .collect::<Vec<_>>();
    let expected_ids = requested
        .iter()
        .map(|height| chain.block_id(Branch::Main, *height))
        .collect::<eyre::Result<Vec<_>>>()?;
    assert_eq!(verified_ids, expected_ids);
    let states = snapshot
        .verified_tree_states_at(&requested, &anchor)
        .await?;
    assert_eq!(states.len(), verified.len());
    for (state, block) in states.iter().zip(verified) {
        assert_eq!(state.block(), &block);
    }

    let first_leaf = heights(&[2]);
    let bridged = snapshot.history_proof(anchor.block(), &first_leaf).await?;
    check_main_epochs(&bridged, &first_leaf)?;
    anchor.verify(&first_leaf, &bridged)?;

    // An anchor at an activation block commits only the previous epoch, and
    // the block after it commits the new epoch's first leaf.
    for (anchor_height, leaf, epoch_start) in [(25, 24, 19), (26, 25, 25), (4, 3, 1)] {
        let anchor = chain.anchor(Branch::Main, BlockHeight::new(anchor_height))?;
        let leaf = heights(&[leaf]);
        let proof = snapshot.history_proof(anchor.block(), &leaf).await?;
        let [epoch] = proof.epochs.as_slice() else {
            return Err(eyre!(
                "anchor {anchor_height} commits {} epochs",
                proof.epochs.len()
            ));
        };
        assert_eq!(epoch.epoch.start, BlockHeight::new(epoch_start));
        assert_eq!(epoch.committing_height, BlockHeight::new(anchor_height));
        snapshot.verified_history(&anchor, &leaf).await?;
    }
    deployment.shut_down().await
}

/// Checks `proof` against the fixture's epochs from the earliest requested
/// leaf through the main tip.
fn check_main_epochs(proof: &HistoryProof, requested: &[BlockHeight]) -> eyre::Result<()> {
    let earliest = requested
        .iter()
        .min()
        .ok_or_eyre("a proof request has a leaf")?
        .value();
    let expected = MAIN_EPOCHS
        .iter()
        .filter(|(start, ..)| epoch_end(*start) > earliest)
        .collect::<Vec<_>>();
    ensure!(
        proof.epochs.len() == expected.len(),
        "the proof commits {} epochs, not {}",
        proof.epochs.len(),
        expected.len()
    );
    for (index, (epoch, (start, branch, version, committing))) in
        proof.epochs.iter().zip(expected).enumerate()
    {
        assert_eq!(epoch.epoch.start, BlockHeight::new(*start));
        assert_eq!(epoch.epoch.branch_id, ConsensusBranchId::new(*branch));
        assert_eq!(epoch.epoch.version, *version);
        assert_eq!(epoch.committing_height, BlockHeight::new(*committing));
        // Committing headers carry an auth data root from NU5 onward.
        assert_eq!(
            epoch.auth_data_root.is_some(),
            *committing >= 7,
            "epoch at {start}"
        );
        let mut paths = requested
            .iter()
            .copied()
            .filter(|height| (*start..epoch_end(*start)).contains(&height.value()))
            .collect::<Vec<_>>();
        // Every epoch after the first is bridged at its activation block.
        if index > 0 && !paths.contains(&BlockHeight::new(*start)) {
            paths.push(BlockHeight::new(*start));
        }
        paths.sort();
        let served = epoch
            .paths
            .iter()
            .map(|path| path.height)
            .collect::<Vec<_>>();
        assert_eq!(served, paths, "epoch at {start}");
    }
    Ok(())
}

/// First height after the main-branch epoch starting at `start`.
fn epoch_end(start: u32) -> u32 {
    MAIN_EPOCHS
        .iter()
        .map(|(next, ..)| *next)
        .find(|next| *next > start)
        .unwrap_or(u32::MAX)
}

/// Consensus headers by height and by hash are the fixture's header bytes,
/// solution included.
pub(super) async fn consensus_headers_are_the_fixture_headers<S: HistoryStore>() -> eyre::Result<()>
{
    let chain = HistoryBranches::load()?;
    let deployment = deploy::<S>(&chain, RawBlobPolicy::None).await?;
    let index = deployment.connect()?;
    let snapshot = ChainSnapshot::capture(&index).await?;
    for height in heights(&[1, 3, 7, 19, 25, MAIN_TIP.value()]) {
        let expected = chain.consensus_header(Branch::Main, height)?;
        let by_height = snapshot
            .consensus_header_by_selector(BlockSelector::Height(height))
            .await?;
        let by_hash = snapshot
            .consensus_header_by_selector(BlockSelector::Hash(
                chain.block_id(Branch::Main, height)?.hash,
            ))
            .await?;
        assert_eq!(by_height, expected, "height {}", height.value());
        assert_eq!(by_hash, expected, "height {}", height.value());
    }
    deployment.shut_down().await
}

/// The server refuses an anchor outside its chain with a typed reason, and
/// the SDK refuses malformed requests before sending them.
pub(super) async fn an_anchor_the_server_does_not_serve_is_refused<S: HistoryStore>()
-> eyre::Result<()> {
    let chain = HistoryBranches::load()?;
    let deployment = deploy::<S>(&chain, RawBlobPolicy::None).await?;
    let index = deployment.connect()?;
    let leaf = BlockHeight::new(20);

    // The replacement branch's block at the main tip height, and its tip
    // above the served chain.
    for anchor in [
        chain.anchor(Branch::Replacement, MAIN_TIP)?,
        chain.anchor(Branch::Replacement, chain.tip(Branch::Replacement)?.height)?,
    ] {
        let refused = index
            .verified_tree_state_at(leaf, &anchor, None)
            .await
            .err()
            .ok_or_eyre("a tree state verified under an anchor the server does not serve")?;
        assert_eq!(
            refused.reason(),
            Some(ErrorReason::HistoryAnchorUnavailable),
            "{refused:?}"
        );
        let raw = index
            .history_proof(anchor.block(), &[leaf], None)
            .await
            .err()
            .ok_or_eyre("a proof was served under an unserved anchor")?;
        assert_eq!(
            raw.reason(),
            Some(ErrorReason::HistoryAnchorUnavailable),
            "{raw:?}"
        );
    }

    let anchor = chain.anchor(Branch::Main, MAIN_TIP)?;
    let nine = heights(&[1, 2, 3, 4, 5, 6, 7, 8, 9]);
    for refused_heights in [
        vec![MAIN_TIP],
        vec![BlockHeight::new(0)],
        vec![leaf, leaf],
        Vec::new(),
        nine,
    ] {
        let refused = ChainSnapshot::capture(&index)
            .await?
            .verified_history(&anchor, &refused_heights)
            .await
            .err()
            .ok_or_else(|| eyre!("verified {refused_heights:?}"))?;
        assert!(
            matches!(refused, IndexerError::InvalidRequest { .. }),
            "{refused_heights:?}: {refused:?}"
        );
    }
    deployment.shut_down().await
}

/// Genuine evidence fails verification under a schedule, anchor, or bytes
/// that disagree with it.
pub(super) async fn a_trusted_schedule_or_proof_that_disagrees_fails_closed<S: HistoryStore>()
-> eyre::Result<()> {
    let chain = HistoryBranches::load()?;
    let deployment = deploy::<S>(&chain, RawBlobPolicy::None).await?;
    let index = deployment.connect()?;
    let anchor = chain.anchor(Branch::Main, MAIN_TIP)?;
    let leaves = heights(&[2, 26]);
    let proof = index.history_proof(anchor.block(), &leaves, None).await?;
    anchor.verify(&leaves, &proof)?;

    let mut tampered = Vec::new();
    for edit in [
        flip_leaf as fn(&mut HistoryProof) -> Option<()>,
        flip_sibling,
        flip_peak,
        flip_header,
        drop_epoch,
        shift_committing_height,
    ] {
        let mut changed = proof.clone();
        edit(&mut changed).ok_or_eyre("the proof has the edited part")?;
        tampered.push(changed);
    }
    for changed in &tampered {
        ensure!(
            anchor.verify(&leaves, changed).is_err(),
            "a tampered proof verified: {changed:?}"
        );
    }
    let parent = chain.anchor(Branch::Main, BlockHeight::new(MAIN_TIP.value() - 1))?;
    ensure!(
        parent.verify(&leaves, &proof).is_err(),
        "a proof verified under another anchor"
    );

    let refusal_with = async |upgrade, height| -> eyre::Result<IndexerError> {
        let moved = HistoryAnchor::with_activations(
            anchor.block(),
            moved_activation(chain.activations(), upgrade, BlockHeight::new(height))?,
        );
        index
            .verified_tree_state_at(BlockHeight::new(2), &moved, None)
            .await
            .err()
            .ok_or_eyre("a proof verified under a schedule the chain does not follow")
    };
    // The anchor commits to the last tree, so it proves only where NU7 starts.
    let refused = refusal_with("NU7", 26).await?;
    assert!(
        matches!(refused, IndexerError::UpgradeScheduleMismatch { .. }),
        "{refused:?}"
    );
    assert_eq!(
        refused.retry_policy(),
        zinder_client::RetryPolicy::ClientActionRequired
    );
    let refused = refusal_with("Canopy", 5).await?;
    assert!(
        matches!(refused, IndexerError::HistoryVerificationFailed { .. }),
        "{refused:?}"
    );
    assert_eq!(
        refused.retry_policy(),
        zinder_client::RetryPolicy::OperatorActionRequired
    );
    deployment.shut_down().await
}

fn first_path_with_siblings(proof: &mut HistoryProof) -> Option<&mut HistoryPath> {
    proof
        .epochs
        .iter_mut()
        .flat_map(|epoch| epoch.paths.iter_mut())
        .find(|path| !path.siblings.is_empty())
}

fn flip(bytes: &mut [u8]) -> Option<()> {
    *bytes.first_mut()? ^= 1;
    Some(())
}

fn flip_leaf(proof: &mut HistoryProof) -> Option<()> {
    flip(&mut proof.epochs.last_mut()?.paths.last_mut()?.leaf)
}

fn flip_sibling(proof: &mut HistoryProof) -> Option<()> {
    flip(first_path_with_siblings(proof)?.siblings.first_mut()?)
}

fn flip_peak(proof: &mut HistoryProof) -> Option<()> {
    flip(proof.epochs.first_mut()?.peaks.first_mut()?)
}

fn flip_header(proof: &mut HistoryProof) -> Option<()> {
    // The Merkle root, which the solution covers.
    *proof.epochs.first_mut()?.header.get_mut(36)? ^= 1;
    Some(())
}

fn drop_epoch(proof: &mut HistoryProof) -> Option<()> {
    (proof.epochs.len() > 1).then(|| {
        proof.epochs.remove(1);
    })
}

fn shift_committing_height(proof: &mut HistoryProof) -> Option<()> {
    let epoch = proof.epochs.first_mut()?;
    epoch.committing_height = epoch.committing_height.next()?;
    Some(())
}

fn moved_activation(
    activations: &NetworkUpgradeActivations,
    name: &str,
    height: BlockHeight,
) -> eyre::Result<NetworkUpgradeActivations> {
    let moved = activations
        .activations()
        .iter()
        .cloned()
        .map(|mut activation| {
            if activation.name == name {
                activation.activation_height = height;
            }
            activation
        })
        .collect();
    Ok(NetworkUpgradeActivations::new(
        Network::ZcashRegtest,
        moved,
    )?)
}

/// A reorg that replaces blocks across the NU7 activation serves proofs for
/// the winning branch, refuses the replaced anchor, and answers a pin on the
/// replaced epoch from that epoch or refuses it.
pub(super) async fn a_reorg_across_an_activation_serves_the_winning_branch<S: HistoryStore>()
-> eyre::Result<()> {
    let chain = HistoryBranches::load()?;
    let mut deployment = deploy::<S>(&chain, RawBlobPolicy::None).await?;
    let index = deployment.connect()?;
    let replaced_anchor = chain.anchor(Branch::Main, MAIN_TIP)?;
    let stale = ChainSnapshot::capture(&index).await?;
    let across = heights(&[chain.fork_height().value(), 24, 25, 26]);
    let before = stale.verified_history(&replaced_anchor, &across).await?;
    let pinned = stale.chain_epoch().pin();
    let pinned_height = BlockHeight::new(25);
    let original_state = index
        .verified_tree_state_at(pinned_height, &replaced_anchor, Some(pinned))
        .await?;

    deployment.reorg(&chain).await?;
    let winning_tip = chain.tip(Branch::Replacement)?;
    let winning_anchor = chain.anchor(Branch::Replacement, winning_tip.height)?;
    let after = ChainSnapshot::capture(&index)
        .await?
        .verified_history(&winning_anchor, &across)
        .await?;
    for (height, (before, after)) in across.iter().zip(before.iter().zip(&after)) {
        assert_eq!(before.block_id(), chain.block_id(Branch::Main, *height)?);
        assert_eq!(
            after.block_id(),
            chain.block_id(Branch::Replacement, *height)?
        );
        assert_eq!(after.roots(), chain.roots(Branch::Replacement, *height)?);
    }
    let nu7_activation = BlockHeight::new(25);
    ensure!(
        chain.roots(Branch::Main, nu7_activation)?
            != chain.roots(Branch::Replacement, nu7_activation)?,
        "the fixture's replacement must change the roots at the NU7 activation"
    );
    let verified = index
        .verified_tree_state_at(nu7_activation, &winning_anchor, None)
        .await?;
    assert_eq!(
        verified.block().roots(),
        chain.roots(Branch::Replacement, nu7_activation)?
    );

    let refused = index
        .verified_tree_state_at(nu7_activation, &replaced_anchor, None)
        .await
        .err()
        .ok_or_eyre("a tree state verified under the replaced anchor")?;
    assert_eq!(
        refused.reason(),
        Some(ErrorReason::HistoryAnchorUnavailable),
        "{refused:?}"
    );

    match index
        .verified_tree_state_at(pinned_height, &replaced_anchor, Some(pinned))
        .await
    {
        Ok(read) => assert_eq!(read, original_state),
        Err(IndexerError::ChainEpochPinUnavailable) => {}
        Err(error) => {
            return Err(eyre!(
                "a pinned proof must preserve the branch or refuse the pin: {error}"
            ));
        }
    }
    match stale.verified_history(&replaced_anchor, &across).await {
        Ok(retained) => assert_eq!(retained, before),
        Err(error) => assert_eq!(
            error.reason(),
            Some(ErrorReason::ChainEpochPinUnavailable),
            "{error:?}"
        ),
    }
    ensure!(
        stale
            .verified_history(&winning_anchor, &across)
            .await
            .is_err(),
        "a pin on the replaced epoch verified under the winning anchor"
    );
    deployment.shut_down().await
}

/// Every proof and consensus header a wallet reads under the tip of
/// `branch`, each checked under that anchor, for comparison across stores.
pub(super) async fn served_evidence(
    index: &RemoteChainIndex,
    chain: &HistoryBranches,
    branch: Branch,
) -> eyre::Result<(Vec<HistoryProof>, Vec<Vec<u8>>)> {
    let tip = chain.tip(branch)?;
    let anchor = chain.anchor(branch, tip.height)?;
    let mut proofs = Vec::new();
    for leaves in [
        heights(&ONE_LEAF_PER_EPOCH),
        heights(&[1]),
        heights(&[tip.height.value() - 1]),
    ] {
        let proof = index.history_proof(anchor.block(), &leaves, None).await?;
        anchor.verify(&leaves, &proof)?;
        proofs.push(proof);
    }
    let mut headers = Vec::new();
    for height in 1..=tip.height.value() {
        headers.push(
            index
                .consensus_header_by_selector(BlockSelector::Height(BlockHeight::new(height)), None)
                .await?,
        );
    }
    Ok((proofs, headers))
}

fn wire_request(
    chain: &HistoryBranches,
    heights: Vec<u32>,
) -> eyre::Result<chain::HistoryProofRequest> {
    let anchor = chain.tip(Branch::Main)?;
    Ok(chain::HistoryProofRequest {
        anchor: Some(chain::BlockId {
            height: anchor.height.value(),
            block_hash: zinder_core::wire::encode_rpc_block_hash_hex(anchor.hash),
        }),
        leaf_heights: heights,
        ..Default::default()
    })
}

fn header_request(include_consensus_header: bool) -> chain::BlockSelectorRequest {
    chain::BlockSelectorRequest {
        selector: Some(chain::BlockSelector {
            selector: Some(chain::block_selector::Selector::Height(2)),
        }),
        include_consensus_header,
        ..Default::default()
    }
}

fn assert_refusal<T>(
    call: Result<tonic::Response<T>, tonic::Status>,
    expected: &ErrorReason,
) -> eyre::Result<tonic::Status> {
    use tonic_types::StatusExt as _;

    let status = call.err().ok_or_eyre("server accepted a refused request")?;
    let details = status.get_error_details();
    let reason = details.error_info().ok_or_eyre("no typed reason")?;
    assert_eq!(reason.domain, zinder_proto::ZINDER_ERROR_DOMAIN);
    assert_eq!(&ErrorReason::from_wire_name(&reason.reason), expected);
    Ok(status)
}

pub(super) async fn disabled_proofs_do_not_change_ordinary_reads<S: HistoryStore>()
-> eyre::Result<()> {
    let chain = HistoryBranches::load()?;
    let deployment = HistoryDeployment::<S>::on_main(&chain, RawBlobPolicy::All, false).await?;
    let index = deployment.connect()?;
    let server = index.server_info().await?;
    assert!(!server.supports(Capability::CompactBlockWitnesses));
    assert!(!server.supports(Capability::HistoryProof));
    assert!(!server.supports(Capability::ConsensusHeader));
    let height = BlockHeight::new(25);
    let anchor = chain.anchor(Branch::Main, MAIN_TIP)?;
    assert_eq!(
        index.tree_state_at(height, None).await?.block_hash,
        chain.block_id(Branch::Main, height)?.hash
    );
    assert!(matches!(
        index.verified_tree_state_at(height, &anchor, None).await,
        Err(IndexerError::FailedPrecondition { .. })
    ));
    assert!(matches!(
        index
            .consensus_header_by_selector(BlockSelector::from_height(height), None)
            .await,
        Err(IndexerError::FailedPrecondition { .. })
    ));
    let mut client = ChainIndexClient::connect(deployment.endpoint().to_owned()).await?;
    let header = client
        .block_header_by_selector(header_request(false))
        .await?
        .into_inner()
        .block_header
        .ok_or_eyre("ordinary header missing")?;
    assert!(header.consensus_header.is_none());
    assert_refusal(
        client.block_header_by_selector(header_request(true)).await,
        &ErrorReason::EndpointCapabilityUnavailable,
    )?;
    assert_refusal(
        client.history_proof(wire_request(&chain, vec![25])?).await,
        &ErrorReason::EndpointCapabilityUnavailable,
    )?;
    deployment.shut_down().await
}

async fn check_pinned_proof_coverage(
    client: &mut ChainIndexClient<tonic::transport::Channel>,
    view: &chain::ChainView,
) -> eyre::Result<()> {
    let pin = view
        .chain_epoch
        .as_ref()
        .and_then(|epoch| epoch.visible_tip.clone())
        .ok_or_eyre("header tip missing")?;
    assert!(view.coverage.is_some());
    let mut header = header_request(true);
    header.at_visible_tip = Some(pin.clone());
    let consensus = client.block_header_by_selector(header).await?.into_inner();
    assert_eq!(consensus.chain_view.as_ref(), Some(view));
    let proof = chain::HistoryProofRequest {
        anchor: Some(chain::BlockId {
            height: pin.height,
            block_hash: pin.hash.clone(),
        }),
        leaf_heights: vec![2, pin.height - 1],
        at_visible_tip: Some(pin),
        ..Default::default()
    };
    let response = client.history_proof(proof).await?.into_inner();
    assert_eq!(response.chain_view.as_ref(), Some(view));
    Ok(())
}

pub(super) async fn proof_wire_limits_and_pins_are_enforced<S: HistoryStore>() -> eyre::Result<()> {
    let chain = HistoryBranches::load()?;
    let mut deployment =
        HistoryDeployment::<S>::at_baseline(&chain, RawBlobPolicy::None, true).await?;
    let mut client = ChainIndexClient::connect(deployment.endpoint().to_owned()).await?;
    let original = client
        .visible_tip_block(chain::VisibleTipBlockRequest::default())
        .await?
        .into_inner()
        .chain_view
        .ok_or_eyre("baseline view missing")?;
    deployment.follow_main(&chain).await?;
    let ordinary = client
        .block_header_by_selector(header_request(false))
        .await?
        .into_inner();
    assert!(
        ordinary
            .block_header
            .ok_or_eyre("ordinary header missing")?
            .consensus_header
            .is_none()
    );
    let current = ordinary.chain_view.ok_or_eyre("header view missing")?;
    assert_ne!(original.chain_epoch, current.chain_epoch);
    for view in [&original, &current] {
        check_pinned_proof_coverage(&mut client, view).await?;
    }
    for req in [
        chain::HistoryProofRequest::default(),
        wire_request(&chain, Vec::new())?,
        wire_request(&chain, vec![1, 1])?,
        wire_request(&chain, vec![0])?,
        wire_request(&chain, vec![MAIN_TIP.value()])?,
        wire_request(&chain, vec![1, MAIN_TIP.value() + 1])?,
    ] {
        assert_refusal(
            client.history_proof(req).await,
            &ErrorReason::InvalidHistoryProofRequest,
        )?;
    }
    for count in [9, 16, 17] {
        assert_refusal(
            client
                .history_proof(wire_request(&chain, (1..=count).collect())?)
                .await,
            &ErrorReason::HistoryProofTooLarge,
        )?;
    }
    let mut stale = wire_request(&chain, vec![25])?;
    stale.at_visible_tip = Some(chain::BlockTip {
        height: MAIN_TIP.value(),
        hash: zinder_core::wire::encode_rpc_block_hash_hex(
            chain.block_id(Branch::Replacement, MAIN_TIP)?.hash,
        ),
    });
    assert_refusal(
        client.history_proof(stale).await,
        &ErrorReason::ChainEpochPinUnavailable,
    )?;
    let mut unknown = wire_request(&chain, vec![25])?;
    unknown.at_epoch_id = Some(u64::MAX);
    assert_refusal(
        client.history_proof(unknown).await,
        &ErrorReason::ChainEpochPinUnavailable,
    )?;
    deployment.shut_down().await
}

pub(super) async fn authenticated_scans_follow_the_named_branch<S: HistoryStore>()
-> eyre::Result<()> {
    use zinder_client::BlockHeightRange;

    let chain = HistoryBranches::load()?;
    let anchor = chain.anchor(Branch::Main, MAIN_TIP)?;
    let range = BlockHeightRange::inclusive(BlockHeight::new(2), BlockHeight::new(29));
    let lean = deploy::<S>(&chain, RawBlobPolicy::None).await?;
    let index = lean.connect()?;
    ensure!(
        !index
            .server_info()
            .await?
            .supports(Capability::CompactBlockWitnesses)
    );
    ensure!(
        index
            .authenticated_scan(range, &anchor, None)
            .await
            .is_err()
    );
    lean.shut_down().await?;

    let mut deployment = deploy::<S>(&chain, RawBlobPolicy::All).await?;
    let index = deployment.connect()?;
    ensure!(
        index
            .server_info()
            .await?
            .supports(Capability::CompactBlockWitnesses)
    );
    let snapshot = ChainSnapshot::capture(&index).await?;
    let checked = snapshot.authenticated_scan(range, &anchor).await?;
    assert_eq!(checked.prior().state().height, BlockHeight::new(1));
    assert_eq!(checked.end().state().height, range.end);
    assert_eq!(checked.blocks().len(), 28);
    check_shielded_fields(&chain, range, &checked)?;
    for (first, last) in [(2, 2), (4, 7), (9, 18), (22, 26), (26, 26)] {
        let span = BlockHeightRange::inclusive(BlockHeight::new(first), BlockHeight::new(last));
        let subset = index.authenticated_scan(span, &anchor, None).await?;
        assert_eq!(
            subset.blocks(),
            &checked.blocks()[(first as usize - 2)..=(last as usize - 2)]
        );
    }
    deployment.reorg(&chain).await?;
    let wrong = index
        .authenticated_scan(range, &anchor, None)
        .await
        .err()
        .ok_or_eyre("old anchor accepted")?;
    assert_eq!(wrong.reason(), Some(ErrorReason::HistoryAnchorUnavailable));
    let winner = chain.anchor(Branch::Replacement, chain.tip(Branch::Replacement)?.height)?;
    let fresh = index.authenticated_scan(range, &winner, None).await?;
    for block in fresh.blocks() {
        assert_eq!(
            block.block_hash(),
            chain.block_id(Branch::Replacement, block.height())?.hash
        );
    }
    assert_ne!(checked.end().block().roots(), fresh.end().block().roots());
    match snapshot.authenticated_scan(range, &anchor).await {
        Ok(still_pinned) => assert_eq!(checked, still_pinned),
        Err(IndexerError::ChainEpochPinUnavailable) => {}
        Err(other) => return Err(other.into()),
    }
    deployment.shut_down().await
}

fn check_shielded_fields(
    chain: &HistoryBranches,
    range: zinder_client::BlockHeightRange,
    checked: &zinder_client::AuthenticatedScan,
) -> eyre::Result<()> {
    let mut active = Vec::new();
    for (height, block) in range.into_iter().zip(checked.blocks()) {
        assert_eq!(block.height(), height);
        assert_eq!(
            block.block_hash(),
            chain.block_id(Branch::Main, height)?.hash
        );
        if !block.transactions().is_empty() {
            active.push(height.value());
        }
        for tx in block.transactions() {
            assert!(tx.data.fee_zat.is_none());
            assert!(
                tx.data.transparent_inputs.is_empty()
                    && tx.data.transparent_outputs.is_empty()
                    && tx.data.post_quantum_inputs.is_empty()
                    && tx.data.post_quantum_outputs.is_empty()
            );
        }
    }
    assert_eq!(active, [4, 5, 6, 7, 19, 23, 26]);
    Ok(())
}

pub(super) async fn authenticated_scans_reject_changed_fields_and_missing_blocks<
    S: HistoryStore,
>() -> eyre::Result<()> {
    use zinder_core::history::verify_compact_scan;
    let chain = HistoryBranches::load()?;
    let deployment = deploy::<S>(&chain, RawBlobPolicy::All).await?;
    let index = deployment.connect()?;
    let anchor = chain.anchor(Branch::Main, MAIN_TIP)?;
    let range =
        zinder_client::BlockHeightRange::inclusive(BlockHeight::new(2), BlockHeight::new(29));
    let snapshot = ChainSnapshot::capture(&index).await?;
    let checked = snapshot.authenticated_scan(range, &anchor).await?;
    let proof = snapshot
        .history_proof(anchor.block(), &heights(&[1, 29]))
        .await?;
    let witnesses = witness_page(deployment.endpoint(), snapshot.chain_epoch().pin()).await?;
    let check = |blocks: &[zinder_client::CompactBlock],
                 page: &[zinder_core::history::CompactBlockWitness]| {
        verify_compact_scan(chain.activations(), anchor.block(), &proof, blocks, page)
    };
    check(checked.blocks(), &witnesses)?;
    assert_eq!(
        witnesses,
        witness_page(deployment.endpoint(), snapshot.chain_epoch().pin()).await?
    );
    assert_eq!(witnesses.len(), 28);
    assert!(witnesses[0].transactions.is_empty() && witnesses[0].final_roots.is_empty());
    // At NU6.3 all three roots are present. Later only Ironwood changes.
    assert_eq!(witnesses[17].final_roots.len(), 96);
    assert_eq!(witnesses[21].final_roots.len(), 32);
    assert!(check(checked.blocks(), &witnesses[1..]).is_err());
    assert!(check(&checked.blocks()[1..], &witnesses).is_err());
    for (height, change) in changed_scan_fields() {
        let mut blocks = checked.blocks().to_vec();
        let pos = height - 2;
        let mut parts = blocks[pos].clone().into_parts();
        change(&mut parts);
        blocks[pos] = zinder_client::CompactBlock::new(
            parts.block_id,
            parts.previous_block_hash,
            parts.time,
            parts.transactions,
            parts.chain_metadata,
        )?;
        assert!(
            check(&blocks, &witnesses).is_err(),
            "accepted changed compact fields at {height}"
        );
    }
    let mut hidden = checked.blocks().to_vec();
    let mut altered = witnesses.clone();
    let mut parts = hidden[21].clone().into_parts();
    parts.transactions.clear();
    hidden[21] = zinder_client::CompactBlock::new(
        parts.block_id,
        parts.previous_block_hash,
        parts.time,
        parts.transactions,
        parts.chain_metadata,
    )?;
    altered[21].transactions.clear();
    altered[21].final_roots.clear();
    assert!(check(&hidden, &altered).is_err());
    for change in changed_witnesses() {
        let mut page = witnesses.clone();
        change(&mut page);
        assert!(check(checked.blocks(), &page).is_err());
    }
    deployment.shut_down().await
}

type ScanChange = (usize, fn(&mut zinder_core::CompactBlockParts));

fn changed_scan_fields() -> [ScanChange; 12] {
    [
        (4, |b| {
            b.transactions[0].data.sapling_outputs[0].ciphertext[4] ^= 1;
        }),
        (6, |b| {
            b.transactions[0].data.sapling_outputs[0].commitment[0] ^= 1;
        }),
        (7, |b| {
            b.transactions[0].data.orchard_actions[0].ephemeral_key[2] ^= 1;
        }),
        (7, |b| {
            b.transactions[0].data.orchard_actions[0].nullifier[1] ^= 1;
        }),
        (19, |b| {
            b.transactions[0].data.ironwood_actions[0].nullifier[3] ^= 1;
        }),
        (23, |b| {
            b.transactions[0].data.ironwood_actions[0].ciphertext[51] ^= 1;
        }),
        (26, |b| {
            b.transactions[0]
                .data
                .post_quantum_inputs
                .push(zinder_core::CompactTransparentInput {
                    previous_transaction_id: zinder_core::TransactionId::from_bytes([1; 32]),
                    previous_output_index: 0,
                });
        }),
        (26, |b| {
            b.transactions[0]
                .data
                .post_quantum_outputs
                .push(zinder_core::PostQuantumOutput {
                    value_zat: 1,
                    format: 0,
                    scheme: 0,
                    commitment: [1; 32],
                });
        }),
        (26, |b| b.transactions[0].index += 1),
        (26, |b| {
            b.transactions[0].transaction_id = zinder_core::TransactionId::from_bytes([0; 32]);
        }),
        (20, |b| b.time ^= 1),
        (28, |b| {
            b.previous_block_hash = zinder_core::BlockHash::from_bytes([0; 32]);
        }),
    ]
}

type WitnessChange = fn(&mut [zinder_core::history::CompactBlockWitness]);

fn changed_witnesses() -> [WitnessChange; 10] {
    [
        |p| p[9].bits ^= 1,
        |p| p[2].final_roots[0] ^= 1,
        |p| p[17].final_roots.truncate(32),
        |p| p[21].final_roots.extend([0; 32]),
        |p| p[2].transactions[36] ^= 1,
        |p| p[5].transactions.push(1),
        |p| p[17].transactions.truncate(177),
        |p| p[21].transactions[178] ^= 1,
        |p| p[24].transactions[177] = 2,
        |p| p.swap(2, 3),
    ]
}

async fn witness_page(
    endpoint: &str,
    tip: zinder_client::VisibleTipPin,
) -> eyre::Result<Vec<zinder_core::history::CompactBlockWitness>> {
    use tonic_types::StatusExt as _;

    let mut client = ChainIndexClient::connect(endpoint.to_owned()).await?;
    let pin = zinder_proto::wire::visible_tip_pin_message(tip);
    let request = chain::CompactBlockWitnessesRequest {
        start_height: 2,
        end_height: 29,
        at_visible_tip: Some(pin),
    };
    let pin = &request.at_visible_tip;
    for (start_height, end_height, at_visible_tip, field) in [
        (2, 29, None, "at_visible_tip"),
        (2, 29, Some(chain::BlockTip::default()), "at_visible_tip"),
        (0, 29, pin.clone(), "start_height"),
        (30, 29, pin.clone(), "end_height"),
        (2, 130, pin.clone(), "end_height"),
    ] {
        let bad = chain::CompactBlockWitnessesRequest {
            start_height,
            end_height,
            at_visible_tip,
        };
        let status = assert_refusal(
            client.compact_block_witnesses(bad).await,
            &ErrorReason::InvalidHistoryProofRequest,
        )?;
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert!(status.message().contains(field), "{}", status.message());
        let details = status.get_error_details();
        let bad_request = details
            .bad_request()
            .ok_or_eyre("no witness field violation")?;
        let [violation] = bad_request.field_violations.as_slice() else {
            return Err(eyre!("expected one witness field violation"));
        };
        assert_eq!(violation.field, field);
        assert_ne!(violation.description, "");
    }
    let stale = chain::CompactBlockWitnessesRequest {
        at_visible_tip: Some(chain::BlockTip {
            height: MAIN_TIP.value(),
            hash: "00".repeat(32),
        }),
        ..request.clone()
    };
    assert_refusal(
        client.compact_block_witnesses(stale).await,
        &ErrorReason::ChainEpochPinUnavailable,
    )?;
    let wire = client.compact_block_witnesses(request).await?.into_inner();
    let view = wire.chain_view.ok_or_eyre("witness view missing")?;
    assert!(view.freshness.is_some());
    assert_eq!(
        view.chain_epoch.and_then(|epoch| epoch.visible_tip),
        Some(zinder_proto::wire::visible_tip_pin_message(tip))
    );
    Ok(wire
        .witnesses
        .into_iter()
        .map(zinder_proto::wire::decode_compact_witness)
        .collect())
}
