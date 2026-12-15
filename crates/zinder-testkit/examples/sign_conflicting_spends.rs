//! Signs two distinct transactions that spend the same Ironwood note of
//! the broadcast test key in the next Regtest block. The running node supplies
//! its activation heights and current tip.
//!
//! Run `sign_conflicting_spends <node-json-rpc-url>` with one JSON object on stdin.
//!
//! ```text
//! {"funding":"<hex>","commitments":["<hex>",...]}
//! ```
//!
//! `funding` is the raw transaction that created the note, such as a
//! Ironwood shielding spend from `sign_test_spend`. `commitments` lists every
//! Ironwood note commitment from height 1 through the tip in chain order, as
//! the 32 bytes of each `CompactBlock` Ironwood action's `cmx`, and must include
//! the funded note exactly once. Writes `{"first":"<hex>","second":"<hex>"}` to
//! standard output. Both transactions reveal the note's nullifier and return
//! its value, less the ZIP-317 fee, to the test key's Orchard receiver, so a
//! node accepts at most one of them. The binary never broadcasts, and its
//! errors carry no transaction or commitment bytes.

use std::{io::Read as _, time::Duration};

use eyre::{OptionExt as _, Result, ensure, eyre};
use incrementalmerkletree::{frontier::CommitmentTree, witness::IncrementalWitness};
use orchard::{
    Note,
    keys::{FullViewingKey, Scope, SpendAuthorizingKey, SpendingKey},
    note::{ExtractedNoteCommitment, Nullifier},
    tree::{MerkleHashOrchard, MerklePath},
};
use zcash_primitives::transaction::{
    Transaction,
    builder::{BuildConfig, Builder, BundlePadding},
    fees::zip317,
};
use zcash_protocol::{
    consensus::{BlockHeight, BranchId},
    memo::MemoBytes,
    value::Zatoshis,
};
use zcash_transparent::builder::TransparentSigningSet;
use zinder_core::Network;
use zinder_source::{NodeAuth, NodeSource as _, ZebraJsonRpcSource};
use zinder_testkit::{
    LocalNetwork, OrchardTestKey, TRANSPARENT_BROADCAST_TEST_SEED, local_network_from_activations,
};
use zip32::AccountId;

#[allow(
    clippy::print_stdout,
    reason = "operator-facing binary that emits two raw transactions as JSON"
)]
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [url] = args.as_slice() else {
        return Err(eyre!("usage: sign_conflicting_spends <node-json-rpc-url>"));
    };
    let mut input = String::new();
    std::io::stdin().read_to_string(&mut input)?;
    let request = SpendRequest::parse(&input)?;
    let source = ZebraJsonRpcSource::new(
        Network::ZcashRegtest,
        url.as_str(),
        NodeAuth::None,
        Duration::from_secs(30),
    )?;
    let activations = source.fetch_network_upgrade_activations().await?;
    let params = local_network_from_activations(&activations)?;
    let next = source
        .tip_id()
        .await?
        .height
        .value()
        .checked_add(1)
        .ok_or_eyre("Regtest tip has no successor")?;
    let [first, second] = sign_conflicting_spends(&request, params, next)?;
    println!(
        "{}",
        serde_json::json!({ "first": hex::encode(first), "second": hex::encode(second) })
    );
    Ok(())
}

/// The funded note's transaction and the Ironwood tree at the tip.
struct SpendRequest {
    funding: Vec<u8>,
    commitments: Vec<[u8; 32]>,
}

impl SpendRequest {
    fn parse(input: &str) -> Result<Self> {
        let request: serde_json::Value = serde_json::from_str(input)
            .map_err(|error| eyre!("standard input is not JSON: {error}"))?;
        let funding = request["funding"]
            .as_str()
            .and_then(|funding| hex::decode(funding).ok())
            .ok_or_eyre("`funding` must be a hex string")?;
        let commitments = request["commitments"]
            .as_array()
            .ok_or_eyre("`commitments` must be an array")?
            .iter()
            .map(|commitment| {
                commitment
                    .as_str()
                    .and_then(|commitment| hex::decode(commitment).ok())
                    .and_then(|bytes| <[u8; 32]>::try_from(bytes).ok())
                    .ok_or_eyre("each commitment must be 32 bytes of hex")
            })
            .collect::<Result<_>>()?;
        Ok(Self {
            funding,
            commitments,
        })
    }
}

/// The test seed's Orchard spending key, which also receives Ironwood notes.
fn test_spending_key() -> Result<SpendingKey> {
    let spending_key = SpendingKey::from_zip32_seed(
        &TRANSPARENT_BROADCAST_TEST_SEED,
        zcash_protocol::constants::regtest::COIN_TYPE,
        AccountId::ZERO,
    )
    .map_err(|error| eyre!("test spending key derivation failed: {error}"))?;
    let expected = OrchardTestKey::from_seed(&TRANSPARENT_BROADCAST_TEST_SEED)?.address();
    ensure!(
        FullViewingKey::from(&spending_key).address_at(0_u32, Scope::External) == expected,
        "spending key does not match OrchardTestKey"
    );
    Ok(spending_key)
}

/// Builds two signed transactions that spend the request's funded note, and
/// checks that they share its nullifier and differ in transaction ID.
fn sign_conflicting_spends(
    request: &SpendRequest,
    params: LocalNetwork,
    next: u32,
) -> Result<[Vec<u8>; 2]> {
    let target_height = BlockHeight::from_u32(next);
    let branch_id = BranchId::for_height(&params, target_height);
    let spending_key = test_spending_key()?;
    let fvk = FullViewingKey::from(&spending_key);

    let note = funded_note(&request.funding, branch_id, &fvk)?;
    let merkle_path = witness(
        &request.commitments,
        ExtractedNoteCommitment::from(note.commitment()),
    )?;
    let spend = NoteSpend {
        params,
        target_height,
        fvk: &fvk,
        note,
        merkle_path,
    };
    let fee = spend
        .builder(Zatoshis::ZERO)?
        .get_fee(&zip317::FeeRule::standard())
        .map_err(|error| eyre!("ZIP-317 fee computation failed: {error}"))?;
    let change = (Zatoshis::from_u64(note.value().inner())? - fee)
        .filter(|change| !change.is_zero())
        .ok_or_eyre("the note does not cover the ZIP-317 fee")?;

    let saks = [SpendAuthorizingKey::from(&spending_key)];
    let sign = || -> Result<Vec<u8>> {
        let outcome = spend
            .builder(change)?
            .mock_build(&TransparentSigningSet::new(), &[], &saks, rand::rng())
            .map_err(|error| eyre!("transaction build failed: {error}"))?;
        let mut bytes = Vec::new();
        outcome.transaction().write(&mut bytes)?;
        Ok(bytes)
    };
    let spends = [sign()?, sign()?];

    let nullifier = note.nullifier(&fvk);
    let [first, second] = spends
        .each_ref()
        .map(|bytes| Transaction::read(bytes.as_slice(), branch_id));
    let (first, second) = (first?, second?);
    for transaction in [&first, &second] {
        ensure!(
            ironwood_nullifiers(transaction).any(|spent| spent == nullifier),
            "a spend does not reveal the note's nullifier"
        );
    }
    ensure!(
        first.txid() != second.txid(),
        "the two spends share a transaction ID"
    );
    Ok(spends)
}

/// Decrypts the one Ironwood note in `funding` that pays the test key.
fn funded_note(funding: &[u8], branch_id: BranchId, fvk: &FullViewingKey) -> Result<Note> {
    let funding = Transaction::read(funding, branch_id)?;
    let bundle = funding
        .ironwood_bundle()
        .ok_or_eyre("the funding transaction has no Ironwood bundle")?;
    let notes = bundle.decrypt_outputs_with_keys(&[fvk.to_ivk(Scope::External)]);
    let [(_, _, note, _, _)] = notes.as_slice() else {
        return Err(eyre!(
            "the funding transaction pays {} Ironwood notes to the test key, not 1",
            notes.len()
        ));
    };
    Ok(*note)
}

/// Returns the Merkle path of `cmx` in the Ironwood tree of `commitments`,
/// which must contain it exactly once.
fn witness(commitments: &[[u8; 32]], cmx: ExtractedNoteCommitment) -> Result<MerklePath> {
    let cmx_bytes = cmx.to_bytes();
    let mut matches = (0..commitments.len()).filter(|index| commitments[*index] == cmx_bytes);
    let position = matches
        .next()
        .ok_or_eyre("the funded note is not in the Ironwood commitment tree")?;
    ensure!(
        matches.next().is_none(),
        "the funded note's commitment appears twice"
    );

    let mut leaves = commitments.iter().map(|commitment| {
        Option::from(MerkleHashOrchard::from_bytes(commitment))
            .ok_or_eyre("a commitment is not a Pallas base field element")
    });
    let mut tree = CommitmentTree::<MerkleHashOrchard, 32>::empty();
    for leaf in leaves.by_ref().take(position + 1) {
        tree.append(leaf?)
            .map_err(|()| eyre!("the Ironwood tree is full"))?;
    }
    let mut witness =
        IncrementalWitness::from_tree(tree).ok_or_eyre("the Ironwood tree is empty")?;
    for leaf in leaves {
        witness
            .append(leaf?)
            .map_err(|()| eyre!("the Ironwood tree is full"))?;
    }
    Ok(MerklePath::from(
        witness.path().ok_or_eyre("the witness has no path")?,
    ))
}

/// The Ironwood spend both transactions share: the same note, path, and
/// anchor, with fresh randomness for each build.
struct NoteSpend<'a> {
    params: LocalNetwork,
    target_height: BlockHeight,
    fvk: &'a FullViewingKey,
    note: Note,
    merkle_path: MerklePath,
}

impl NoteSpend<'_> {
    /// Returns a builder that spends the note into one Ironwood note of
    /// `change` for the test key.
    fn builder(&self, change: Zatoshis) -> Result<Builder<LocalNetwork, ()>> {
        let anchor = self
            .merkle_path
            .root(ExtractedNoteCommitment::from(self.note.commitment()));
        let mut builder = Builder::new(
            self.params,
            self.target_height,
            BuildConfig::Standard {
                sapling_anchor: None,
                orchard_anchor: None,
                ironwood_anchor: Some(anchor),
                orchard_padding: BundlePadding::DEFAULT,
                ironwood_padding: BundlePadding::DEFAULT,
            },
        );
        builder
            .add_ironwood_spend::<std::convert::Infallible>(
                self.fvk.clone(),
                self.note,
                self.merkle_path.clone(),
            )
            .map_err(|error| eyre!("could not add the Ironwood spend: {error}"))?;
        builder
            .add_ironwood_output::<std::convert::Infallible>(
                None,
                self.fvk.address_at(0_u32, Scope::External),
                change,
                MemoBytes::empty(),
            )
            .map_err(|error| eyre!("could not add the Ironwood output: {error}"))?;
        Ok(builder)
    }
}

fn ironwood_nullifiers(transaction: &Transaction) -> impl Iterator<Item = Nullifier> + '_ {
    transaction
        .ironwood_bundle()
        .into_iter()
        .flat_map(|bundle| bundle.actions().iter().map(|action| *action.nullifier()))
}

#[cfg(test)]
mod tests {
    #![allow(
        missing_docs,
        reason = "Unit test names describe the behavior under test."
    )]

    use eyre::{OptionExt as _, Result, ensure};
    use incrementalmerkletree::{Hashable as _, frontier::Frontier};
    use orchard::{circuit::VerifyingKey, tree::MerkleHashOrchard};
    use zcash_primitives::transaction::Transaction;
    use zcash_protocol::consensus::{BlockHeight, BranchId};
    use zinder_testkit::{
        OrchardTestKey, P2pkhShieldingSpendArgs, ShieldedOutputPool,
        TRANSPARENT_BROADCAST_TEST_SEED, TransparentTestKey,
    };

    use super::{SpendRequest, sign_conflicting_spends};
    use zinder_testkit::regtest_local_network;

    const TARGET_HEIGHT: u32 = 1_102;

    /// Shields a transparent output into one Ironwood note of the test key in
    /// the block before `TARGET_HEIGHT`, and returns the raw transaction.
    fn funding_transaction() -> Result<Vec<u8>> {
        let key = TransparentTestKey::from_seed_with_local_network(
            &TRANSPARENT_BROADCAST_TEST_SEED,
            regtest_local_network(),
        )?;
        let recipient = OrchardTestKey::from_seed(&TRANSPARENT_BROADCAST_TEST_SEED)?.address();
        Ok(key.build_p2pkh_shielding_spend(&P2pkhShieldingSpendArgs {
            coinbase_txid_be: [7; 32],
            coinbase_vout: 0,
            coinbase_value_zats: 10_000_000,
            pool: ShieldedOutputPool::Ironwood,
            recipient: &recipient,
            target_height: TARGET_HEIGHT - 1,
        })?)
    }

    #[test]
    fn both_spends_reveal_one_nullifier_with_valid_proofs_at_the_tip_anchor() -> Result<()> {
        let params = regtest_local_network();
        let branch_id = BranchId::for_height(&params, BlockHeight::from_u32(TARGET_HEIGHT));
        let funding = funding_transaction()?;
        let unrelated = MerkleHashOrchard::empty_leaf().to_bytes();
        let mut commitments = vec![unrelated];
        commitments.extend(
            Transaction::read(funding.as_slice(), branch_id)?
                .ironwood_bundle()
                .ok_or_eyre("the shielding spend has no Ironwood bundle")?
                .actions()
                .iter()
                .map(|action| action.cmx().to_bytes()),
        );
        commitments.push(unrelated);

        let mut tip = Frontier::<MerkleHashOrchard, 32>::empty();
        for commitment in &commitments {
            let leaf = Option::from(MerkleHashOrchard::from_bytes(commitment))
                .ok_or_eyre("invalid commitment")?;
            ensure!(tip.append(leaf), "tree full");
        }
        let tip_anchor = orchard::Anchor::from(tip.root());

        let without_note = SpendRequest {
            funding: funding.clone(),
            commitments: vec![unrelated],
        };
        ensure!(
            sign_conflicting_spends(&without_note, params, TARGET_HEIGHT).is_err(),
            "a note outside the tree must not be spent"
        );

        let request = SpendRequest {
            funding,
            commitments,
        };
        let spends = sign_conflicting_spends(&request, params, TARGET_HEIGHT)?;
        for bytes in &spends {
            let transaction = Transaction::read(bytes.as_slice(), branch_id)?;
            let bundle = transaction
                .ironwood_bundle()
                .ok_or_eyre("a spend has no Ironwood bundle")?;
            ensure!(
                *bundle.anchor() == tip_anchor,
                "a spend is not anchored at the tip"
            );
            let verifying_key = VerifyingKey::build(bundle.bundle_version().circuit_version());
            ensure!(
                bundle.verify_proof(&verifying_key).is_ok(),
                "a spend proof does not verify"
            );
        }
        Ok(())
    }
}
