use eyre::{Result, ensure, eyre};

use super::super::tests::{
    ANCHOR, Fixture, NU7_ACTIVATION, NU7_LEAF, NU63_LEAF, edited, flip, heights, load_fixture,
    refusal, sha256d,
};
use super::*;
use crate::{
    BlockHash, ConsensusBranchId, NetworkUpgradeActivation,
    history::{HistoryEpochProof, HistoryVersion},
};
use HistoryVerificationError as E;

const NU63_BRANCH: ConsensusBranchId = ConsensusBranchId::new(0x37a5_165b);
const NU63_ACTIVATION: BlockHeight = BlockHeight::new(3_428_143);
const NU7_BRANCH: ConsensusBranchId = ConsensusBranchId::new(0x7719_0ad9);
const UNKNOWN_BRANCH: ConsensusBranchId = ConsensusBranchId::new(0xdead_beef);

/// The fixture as a wallet whose schedule was edited after NU6.3 sees it.
fn fixture_with(
    edit: impl FnOnce(&mut Vec<NetworkUpgradeActivation>, NetworkUpgradeActivation),
) -> Result<Fixture> {
    let mut fixture = load_fixture()?;
    let mut activations = fixture.schedule.activations().to_vec();
    let nu7 = activations.pop().ok_or_else(|| eyre!("empty schedule"))?;
    ensure!(nu7.branch_id == NU7_BRANCH, "NU7 is the fixture's last");
    edit(&mut activations, nu7);
    fixture.schedule = NetworkUpgradeActivations::new(fixture.schedule.network(), activations)?;
    Ok(fixture)
}

fn outdated() -> Result<Fixture> {
    fixture_with(|_, _| ())
}

fn mismatch(expected: (ConsensusBranchId, u32), committed: (ConsensusBranchId, u32)) -> E {
    E::ScheduleMismatch {
        expected_branch_id: expected.0,
        expected_activation_height: BlockHeight::new(expected.1),
        committed_branch_id: committed.0,
        committed_activation_height: BlockHeight::new(committed.1),
    }
}

fn unscheduled(branch: ConsensusBranchId) -> E {
    E::UnscheduledUpgrade {
        committed_branch_id: branch,
        committed_activation_height: BlockHeight::new(NU7_ACTIVATION),
    }
}

fn is_proven(error: E) -> bool {
    matches!(
        error,
        E::UnscheduledUpgrade { .. } | E::ScheduleMismatch { .. }
    )
}

fn last(proof: &mut HistoryProof) -> &mut HistoryEpochProof {
    let index = proof.epochs.len() - 1;
    &mut proof.epochs[index]
}

/// The part of the genuine proof a server sends for `requested`.
fn served(fixture: &Fixture, requested: &[u32]) -> HistoryProof {
    edited(fixture, |proof| {
        if requested.iter().all(|height| *height >= NU7_ACTIVATION) {
            proof.epochs.remove(0);
            proof.epochs[0].paths.remove(0);
        }
        if !requested.contains(&NU7_LEAF) {
            last(proof)
                .paths
                .retain(|path| path.height.value() != NU7_LEAF);
        }
    })
}

#[test]
fn a_missing_upgrade_is_proven_wherever_the_requested_range_lies() -> Result<()> {
    let fixture = outdated()?;
    let expected = unscheduled(NU7_BRANCH);
    for requested in [&[NU63_LEAF][..], &[NU63_LEAF, NU7_LEAF], &[NU7_LEAF]] {
        let proof = served(&fixture, requested);
        assert_eq!(
            refusal(&fixture, fixture.anchor, requested, &proof)?,
            expected,
            "{requested:?}"
        );
    }
    assert_eq!(
        expected.to_string(),
        "the trusted checkpoint follows a network upgrade this client does not have (branch \
         0x77190ad9 from height 3543405): update the client. If it is already current, check \
         its activation schedule and the checkpoint"
    );
    Ok(())
}

#[test]
fn the_same_upgrade_at_another_height_is_proven() -> Result<()> {
    for (scheduled, expected) in [
        (NU7_ACTIVATION - 50, (NU7_BRANCH, NU7_ACTIVATION - 50)),
        (NU7_ACTIVATION + 50, (NU7_BRANCH, NU7_ACTIVATION + 50)),
        // Not active below the anchor yet, so the schedule expects NU6.3.
        (ANCHOR + 50, (NU63_BRANCH, NU63_ACTIVATION.value())),
    ] {
        let fixture = fixture_with(|activations, nu7| {
            activations.push(NetworkUpgradeActivation {
                activation_height: BlockHeight::new(scheduled),
                ..nu7
            });
        })?;
        assert_eq!(
            refusal(
                &fixture,
                fixture.anchor,
                &[NU63_LEAF, NU7_LEAF],
                &fixture.proof
            )?,
            mismatch(expected, (NU7_BRANCH, NU7_ACTIVATION)),
            "NU7 at {scheduled}"
        );
    }
    Ok(())
}

/// Rewrites the anchor header to commit to the last tree under `branch_id`.
fn recommit(fixture: &mut Fixture, branch_id: ConsensusBranchId) -> Result<()> {
    let section = last(&mut fixture.proof);
    section.epoch.branch_id = branch_id;
    let tree = ExpectedEpoch {
        epoch: section.epoch,
        committing_height: fixture.anchor.height,
        commits_auth_data: true,
    };
    let root = bag_peaks(tree.epoch, &decode_peaks(&tree, &section.peaks)?)?;
    let commitment = block_commitment(history_root(branch_id, &root), section.auth_data_root);
    section.header[68..100].copy_from_slice(&commitment);
    fixture.anchor.hash = BlockHash::from_bytes(sha256d(&section.header));
    Ok(())
}

#[test]
fn a_checkpoint_from_a_chain_that_missed_an_upgrade_names_both_sides() -> Result<()> {
    let late = ConsensusBranchId::new(0x42e1_3092);
    let fixture = fixture_with(|activations, nu7| {
        activations.push(nu7);
        activations.push(NetworkUpgradeActivation {
            branch_id: late,
            activation_height: BlockHeight::new(ANCHOR - 1),
            name: "NU8".to_owned(),
        });
    })?;
    let requested = [NU63_LEAF, NU7_LEAF];
    let error = refusal(&fixture, fixture.anchor, &requested, &fixture.proof)?;
    assert_eq!(
        error,
        mismatch((late, ANCHOR - 1), (NU7_BRANCH, NU7_ACTIVATION))
    );
    assert!(
        error.to_string().ends_with(
            "check its activation schedule and get a checkpoint from an up-to-date node"
        )
    );
    Ok(())
}

#[test]
fn an_upgrade_no_release_knows_is_proven() -> Result<()> {
    let mut fixture = load_fixture()?;
    recommit(&mut fixture, UNKNOWN_BRANCH)?;
    let error = refusal(
        &fixture,
        fixture.anchor,
        &[NU63_LEAF, NU7_LEAF],
        &fixture.proof,
    )?;
    assert_eq!(error, unscheduled(UNKNOWN_BRANCH));
    Ok(())
}

#[test]
fn an_anchor_at_the_activation_still_verifies_without_the_upgrade() -> Result<()> {
    let mut fixture = outdated()?;
    fixture.proof.epochs.truncate(1);
    fixture.anchor = BlockId::new(
        BlockHeight::new(NU7_ACTIVATION),
        BlockHash::from_bytes(sha256d(&fixture.proof.epochs[0].header)),
    );
    let verified = super::super::verify_history(
        &fixture.schedule,
        fixture.anchor,
        &heights(&[NU63_LEAF]),
        &fixture.proof,
    )?;
    assert_eq!(verified.len(), 1);
    Ok(())
}

type Forgery = (&'static str, fn(&mut HistoryProof));

/// Claims a server can alter without breaking the anchor's hash, and headers.
fn forgeries() -> [Forgery; 15] {
    [
        ("unknown branch", |p| {
            last(p).epoch.branch_id = UNKNOWN_BRANCH;
        }),
        ("other known branch", |p| {
            last(p).epoch.branch_id = NU63_BRANCH;
        }),
        ("earlier start", |p| {
            last(p).epoch.start = BlockHeight::new(NU7_ACTIVATION - 1);
        }),
        ("later start", |p| {
            last(p).epoch.start = BlockHeight::new(NU7_ACTIVATION + 1);
        }),
        ("start zero", |p| last(p).epoch.start = BlockHeight::new(0)),
        ("start at the anchor", |p| {
            last(p).epoch.start = BlockHeight::new(ANCHOR);
        }),
        ("start above the anchor", |p| {
            last(p).epoch.start = BlockHeight::new(u32::MAX);
        }),
        ("node version", |p| {
            let section = last(p);
            section.epoch.version = HistoryVersion::V2;
            section.epoch.branch_id = UNKNOWN_BRANCH;
        }),
        ("header nonce", |p| {
            let section = last(p);
            section.epoch.branch_id = UNKNOWN_BRANCH;
            flip(&mut section.header, 120);
        }),
        ("header truncated", |p| {
            let section = last(p);
            section.epoch.branch_id = UNKNOWN_BRANCH;
            section.header.pop();
        }),
        ("authorization root", |p| {
            let section = last(p);
            section.epoch.branch_id = UNKNOWN_BRANCH;
            section.auth_data_root = Some([7; 32]);
        }),
        ("authorization root absent", |p| {
            let section = last(p);
            section.epoch.branch_id = UNKNOWN_BRANCH;
            section.auth_data_root = None;
        }),
        ("peak bytes", |p| {
            let section = last(p);
            section.epoch.branch_id = UNKNOWN_BRANCH;
            flip(&mut section.peaks[0], 0);
        }),
        ("peak added", |p| {
            let section = last(p);
            section.epoch.branch_id = UNKNOWN_BRANCH;
            section.peaks.push(section.peaks[0].clone());
        }),
        ("no sections", |p| p.epochs.clear()),
    ]
}

/// Edits of the evidence alone, which leave the genuine upgrade claimed.
fn evidence_edits() -> [Forgery; 6] {
    [
        ("header nonce", |p| flip(&mut last(p).header, 120)),
        ("header commitment", |p| flip(&mut last(p).header, 68)),
        ("authorization root", |p| {
            last(p).auth_data_root = Some([7; 32]);
        }),
        ("peak bytes", |p| flip(&mut last(p).peaks[0], 0)),
        ("peak removed", |p| {
            last(p).peaks.pop();
        }),
        ("peak added", |p| {
            let section = last(p);
            section.peaks.push(section.peaks[0].clone());
        }),
    ]
}

#[test]
fn nothing_a_server_forges_proves_a_mismatch() -> Result<()> {
    let requested = [NU63_LEAF, NU7_LEAF];
    // A wallet with the right schedule never sees a mismatch.
    let current = load_fixture()?;
    for (name, forge) in forgeries().into_iter().chain(evidence_edits()) {
        let proof = edited(&current, forge);
        let error = refusal(&current, current.anchor, &requested, &proof)?;
        ensure!(!is_proven(error), "{name}");
    }
    // An outdated wallet keeps the shape error when the claim is not genuine.
    let outdated = outdated()?;
    for (name, forge) in forgeries().into_iter().chain(evidence_edits()) {
        let proof = edited(&outdated, forge);
        assert_eq!(
            refusal(&outdated, outdated.anchor, &requested, &proof)?,
            E::UnexpectedProofShape,
            "{name}"
        );
    }
    let other_anchor = BlockId::new(outdated.anchor.height, BlockHash::from_bytes([9; 32]));
    assert_eq!(
        refusal(&outdated, other_anchor, &requested, &outdated.proof)?,
        E::UnexpectedProofShape
    );
    Ok(())
}

#[test]
fn a_bad_path_is_reported_as_one_only_when_the_schedule_matches() -> Result<()> {
    let requested = [NU63_LEAF, NU7_LEAF];
    let bad_path: fn(&mut HistoryProof) = |p| flip(&mut last(p).paths[1].leaf, 0);
    let current = load_fixture()?;
    assert_eq!(
        refusal(
            &current,
            current.anchor,
            &requested,
            &edited(&current, bad_path)
        )?,
        E::InvalidPath {
            height: BlockHeight::new(NU7_LEAF)
        }
    );
    let outdated = outdated()?;
    ensure!(is_proven(refusal(
        &outdated,
        outdated.anchor,
        &requested,
        &edited(&outdated, bad_path)
    )?));
    Ok(())
}
