//! A wallet whose schedule lacks an upgrade its trusted checkpoint follows.

use super::*;

/// The SDK's Mainnet schedule without NU8, and the NU8 entry.
fn without_nu8() -> eyre::Result<(NetworkUpgradeActivations, NetworkUpgradeActivation)> {
    let current = HistoryAnchor::new(Network::ZcashMainnet, block(4_000_000))?.schedule;
    let mut activations = current.activations().to_vec();
    let nu8 = activations
        .pop()
        .ok_or_else(|| eyre::eyre!("empty schedule"))?;
    eyre::ensure!(nu8.name.eq_ignore_ascii_case("nu8"), "last is {}", nu8.name);
    Ok((
        NetworkUpgradeActivations::new(Network::ZcashMainnet, activations)?,
        nu8,
    ))
}

#[test]
fn a_genuine_mainnet_proof_names_the_upgrade_an_outdated_client_lacks() -> eyre::Result<()> {
    let (outdated, nu8) = without_nu8()?;
    let hash = "a6b6a2d402a635ec21dfe9bffb1211181b82709064fa463234dbee0000000000";
    let checkpoint = BlockId::new(
        BlockHeight::new(3_705_061),
        zinder_core::wire::decode_internal_block_hash(&hex::decode(hash)?)?,
    );
    let wire = include_bytes!("../../../tests/fixtures/history-proof/mainnet-nu8-scan.bin");
    let proof = decode_history_proof(HistoryProofResponse::decode(&wire[..])?.epochs)?;
    let anchor = HistoryAnchor::with_activations(checkpoint, outdated);
    let heights = [3_705_057, 3_705_059].map(BlockHeight::new);

    let Err(error) = anchor.verify(&heights, &proof) else {
        eyre::bail!("verified without NU8")
    };
    let HistoryVerificationError::UnscheduledUpgrade {
        committed_activation_height,
        ..
    } = error
    else {
        eyre::bail!("unexpected refusal: {error}")
    };
    assert_eq!(committed_activation_height, nu8.activation_height);
    assert!(matches!(
        anchor.check_schedule(&proof),
        Err(IndexerError::UpgradeScheduleMismatch { source }) if source == error
    ));
    Ok(())
}

#[test]
fn only_a_proven_mismatch_asks_the_client_to_change() {
    use HistoryVerificationError as E;

    let height = BlockHeight::new(7);
    let branch = ConsensusBranchId::new(0xdead_beef);
    let mismatch = E::ScheduleMismatch {
        expected_branch_id: branch,
        expected_activation_height: height,
        committed_branch_id: branch,
        committed_activation_height: height,
    };
    let unscheduled = E::UnscheduledUpgrade {
        committed_branch_id: branch,
        committed_activation_height: height,
    };
    for source in [mismatch, unscheduled] {
        let proven = invalid_proof(source);
        assert_eq!(proven.to_string(), source.to_string());
        assert_eq!(proven.retry_policy(), RetryPolicy::ClientActionRequired);
    }

    for local in [
        E::InvalidRequest,
        E::HeightOutsideHistory { height },
        E::UnsupportedUpgrade { height },
        E::InvalidSchedule,
    ] {
        assert_eq!(
            invalid_proof(local).retry_policy(),
            RetryPolicy::ClientError
        );
    }
    for evidence in [
        E::UnexpectedProofShape,
        E::MalformedNode,
        E::InvalidLeaf { height },
        E::InvalidPath { height },
        E::InvalidCompactBlock { height },
        E::UnsupportedTransactionFormat { height },
        E::MalformedHeader { height },
        E::AnchorMismatch,
        E::CommitmentMismatch { height },
        E::ActivationMismatch { height },
        E::InvalidTarget { height },
        E::InvalidSolution { height },
    ] {
        assert_eq!(
            invalid_proof(evidence).retry_policy(),
            RetryPolicy::OperatorActionRequired
        );
    }
}
