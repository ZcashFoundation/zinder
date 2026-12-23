//! A version 7 transaction with all four transparent and shielded bundles.

use super::*;
use std::ops::Range;
use zcash_primitives::transaction::bytes::{OrchardActionBytes, TransactionBytes};

const TRANSACTION: &[u8] =
    include_bytes!("../../../../../tests/fixtures/history-proof/v7-all-pools.dat");
const OPENING: &[u8] =
    include_bytes!("../../../../../tests/fixtures/history-proof/v7-all-pools-opening.bin");
/// `zinder-source` pins the same digest for the opening it produces.
const OPENING_DIGEST: &str = "a970a4331ca7a7bc33eca9028c9b6206092582aeef083d046093bc821cc04b09";
/// Header, value pool deltas digest, and the byte that names unscanned bundles.
const UNSCANNED_AT: usize = 48;

type Hide = fn(&mut Fields);

fn compact_actions_of(actions: &[OrchardActionBytes]) -> eyre::Result<Vec<CompactShieldedAction>> {
    actions
        .iter()
        .map(|action| {
            Ok(CompactShieldedAction {
                nullifier: *action.nullifier(),
                commitment: *action.cmx(),
                ephemeral_key: *action.ephemeral_key(),
                ciphertext: action.enc_ciphertext()[..52].try_into()?,
            })
        })
        .collect()
}

fn transaction() -> eyre::Result<(Hash, u32, Fields)> {
    let tx = TransactionBytes::read(TRANSACTION)?;
    let branch = tx
        .raw_consensus_branch_id()
        .ok_or_else(|| eyre::eyre!("missing branch"))?;
    let body = tx
        .body()
        .as_v7()
        .ok_or_else(|| eyre::eyre!("expected version 7"))?;
    let pool = || eyre::eyre!("missing shielded bundle");
    let sapling = body.sapling().ok_or_else(pool)?;
    let fields = Fields {
        sapling_spends: sapling
            .spends()
            .iter()
            .map(|spend| crate::CompactSaplingSpend {
                nullifier: *spend.nullifier(),
            })
            .collect(),
        sapling_outputs: sapling
            .outputs()
            .iter()
            .map(|output| {
                Ok(crate::CompactSaplingOutput {
                    commitment: *output.cmu(),
                    ephemeral_key: *output.ephemeral_key(),
                    ciphertext: output.enc_ciphertext()[..52].try_into()?,
                })
            })
            .collect::<eyre::Result<_>>()?,
        orchard_actions: compact_actions_of(body.orchard().ok_or_else(pool)?.actions())?,
        ironwood_actions: compact_actions_of(body.ironwood().ok_or_else(pool)?.actions())?,
        ..Fields::default()
    };
    Ok((*tx.v7_txid(&())?.as_ref(), branch, fields))
}

fn open(bytes: &[u8], fields: &Fields, branch: u32) -> Result<Hash, Refusal> {
    let mut reader = Reader::new(bytes);
    let id = effects_id(&mut reader, fields, branch)?;
    reader.finish()?;
    Ok(id)
}

#[test]
fn an_opening_rebuilds_the_zip_248_transaction_id() -> eyre::Result<()> {
    let (id, branch, fields) = transaction()?;
    let digest = digest(b"ZinderV7Opening_", &[OPENING]);
    assert_eq!(hex::encode(digest), OPENING_DIGEST);
    assert_eq!(open(OPENING, &fields, branch)?, id);
    assert_eq!(
        open(OPENING, &fields, branch ^ 1),
        Err(Refusal::Malformed(Malformed))
    );
    for at in 0..OPENING.len() {
        let mut altered = OPENING.to_vec();
        altered[at] ^= 1;
        assert_ne!(open(&altered, &fields, branch), Ok(id), "byte {at}");
    }
    Ok(())
}

#[test]
fn an_opening_cannot_hide_or_relabel_a_shielded_bundle() -> eyre::Result<()> {
    let (id, branch, fields) = transaction()?;
    // Each case also drops the opening bytes of the fields it hides, so the
    // opening still parses and only the rebuilt ID gives the server away.
    let cases: [(Hide, Range<usize>); 5] = [
        (|fields| fields.sapling_spends.clear(), 81..113),
        (|fields| fields.sapling_outputs.clear(), 113..177),
        (|fields| fields.orchard_actions.clear(), 177..242),
        (|fields| fields.ironwood_actions.clear(), 242..307),
        (
            |fields| std::mem::swap(&mut fields.orchard_actions, &mut fields.ironwood_actions),
            0..0,
        ),
    ];
    for (hide, dropped) in cases {
        let mut hidden = fields.clone();
        hide(&mut hidden);
        let mut opening = OPENING.to_vec();
        opening.drain(dropped);
        let rebuilt = open(&opening, &hidden, branch);
        assert!(rebuilt.is_ok_and(|other| other != id));
    }
    // An added coinbase digest parses after the transparent one and changes the ID.
    let mut coinbase = OPENING.to_vec();
    coinbase[UNSCANNED_AT] |= 2;
    coinbase.splice(81..81, [0; 32]);
    assert!(open(&coinbase, &fields, branch).is_ok_and(|other| other != id));
    // No bit can offer a digest for a shielded or unregistered bundle.
    for bit in 2..8 {
        let mut offered = OPENING.to_vec();
        offered[UNSCANNED_AT] |= 1 << bit;
        let refusal = if bit < 5 {
            Refusal::Malformed(Malformed)
        } else {
            Refusal::UnsupportedFormat
        };
        assert_eq!(open(&offered, &fields, branch), Err(refusal));
    }
    Ok(())
}

#[test]
fn only_a_header_for_this_branch_claims_a_newer_version() -> eyre::Result<()> {
    let (_, branch, fields) = transaction()?;
    let mut newer = OPENING.to_vec();
    newer[0] = 8;
    assert_eq!(
        open(&newer, &fields, branch),
        Err(Refusal::UnsupportedFormat)
    );
    // A Sapling balance of -1.5 ZEC, where a moved transaction leaves the reader.
    newer[..8].copy_from_slice(&(-150_000_000_i64).to_le_bytes());
    newer[8..12].copy_from_slice(&[0xab; 4]);
    assert_eq!(
        open(&newer, &fields, branch),
        Err(Refusal::Malformed(Malformed))
    );
    Ok(())
}
