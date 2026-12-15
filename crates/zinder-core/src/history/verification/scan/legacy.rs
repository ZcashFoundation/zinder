//! Compare the shielded fields of a Merkle-authenticated v4 preimage.
//! The wallet only receives these bytes after checking the transaction ID.

use zcash_primitives::transaction::bytes::TransactionBytes;

use super::super::reader::Malformed;
use crate::CompactTransactionData as Fields;

pub(super) fn check_v4(raw: &[u8], fields: &Fields, coinbase: bool) -> Result<(), Malformed> {
    let mut remaining = raw;
    let tx = TransactionBytes::read(&mut remaining).map_err(|_| Malformed)?;
    let body = tx.body().as_legacy().ok_or(Malformed)?;
    let sapling = body.sapling().ok_or(Malformed)?;
    let has_coinbase = matches!(body.transparent().inputs(), [input]
        if input.prevout().index() == u32::MAX && input.prevout().hash().as_ref() == &[0; 32]);
    if !remaining.is_empty()
        || has_coinbase != coinbase
        || !fields.orchard_actions.is_empty()
        || !fields.ironwood_actions.is_empty()
        || fields.sapling_spends.len() != sapling.spends().len()
        || fields.sapling_outputs.len() != sapling.outputs().len()
    {
        return Err(Malformed);
    }
    for (spend, scan) in sapling.spends().iter().zip(&fields.sapling_spends) {
        if *spend.nullifier() != scan.nullifier {
            return Err(Malformed);
        }
    }
    for (output, scan) in sapling.outputs().iter().zip(&fields.sapling_outputs) {
        if *output.cmu() != scan.commitment
            || *output.ephemeral_key() != scan.ephemeral_key
            || output.enc_ciphertext()[..52] != scan.ciphertext
        {
            return Err(Malformed);
        }
    }
    Ok(())
}
