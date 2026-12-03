//! Deferred curve-point decoding for blocks the admitted validator accepted.
//!
//! TEST PROTOTYPE: this module needs the trusted-scope drafts of
//! `sapling-crypto`, `orchard`, and `reddsa` that the workspace patches in.

/// Runs `parse` with shielded curve-point decompression deferred on this thread.
///
/// Inside the scope, Sapling value commitments, Orchard and Ironwood `cv_net`,
/// and Sapling and Orchard spend-authorization `rk` keys keep the 32 bytes
/// they were parsed from instead of being decompressed and checked. Zinder
/// only re-encodes these values (`to_bytes` returns the parsed bytes), so a
/// valid encoding yields byte-identical transaction IDs, authorizing-data
/// digests, compact blocks, and commitment-tree inputs. Orchard `epk` is
/// still decoded, because `orchard::Action::from_parts` checks it for every
/// action.
///
/// Use it only for bytes the admitted validator already accepted: an invalid
/// encoding parsed here is stored as given instead of being rejected. Never
/// parse mempool or other network input inside it.
///
/// The flags are thread-local, so `parse` must not block on rayon or drive an
/// async executor.
pub fn with_validator_accepted_encodings<R>(parse: impl FnOnce() -> R) -> R {
    sapling::trusted::with_trusted_encodings(|| {
        orchard::trusted::with_trusted_encodings(|| reddsa::trusted::with_trusted_encodings(parse))
    })
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use zebra_chain::{
        block::Block as ZebraBlock,
        serialization::{ZcashDeserialize, ZcashSerialize},
        transaction::Transaction as ZebraTransaction,
    };
    use zinder_core::{Network, NetworkUpgradeActivations};

    use super::with_validator_accepted_encodings;
    use crate::{parse_transaction_public_fact_set, transaction_public_fact_set_from_parsed};

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    /// Encodings that are neither canonical Jubjub nor canonical Pallas points.
    const INVALID_POINT: [u8; 32] = [0xff; 32];

    const SAPLING_SPEND_BLOCK: &str = include_str!(
        "../../../services/zinder-ingest/tests/fixtures/zcash-mainnet-sapling-spend-block-419202.json"
    );
    const ORCHARD_BLOCK: &str = include_str!(
        "../../../services/zinder-ingest/tests/fixtures/zcash-testnet-orchard-block-1842462.json"
    );

    fn fixture_block(fixture_json: &str) -> Result<ZebraBlock, Box<dyn std::error::Error>> {
        let fixture: serde_json::Value = serde_json::from_str(fixture_json)?;
        let raw_block = hex::decode(
            fixture
                .get("raw_block_hex")
                .and_then(serde_json::Value::as_str)
                .ok_or("block fixture is missing raw_block_hex")?,
        )?;
        Ok(ZebraBlock::zcash_deserialize(&mut Cursor::new(raw_block))?)
    }

    fn parse(bytes: &[u8]) -> Result<ZebraTransaction, String> {
        ZebraTransaction::zcash_deserialize(&mut Cursor::new(bytes))
            .map_err(|error| error.to_string())
    }

    /// Replaces the only occurrence of `field` in `transaction` with `replacement`.
    fn replace_field(
        transaction: &[u8],
        field: [u8; 32],
        replacement: [u8; 32],
    ) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        let mut positions = transaction
            .windows(32)
            .enumerate()
            .filter(|(_, window)| *window == field)
            .map(|(position, _)| position);
        let position = positions.next().ok_or("field not found")?;
        if positions.next().is_some() {
            return Err("field occurs more than once".into());
        }
        let mut mutated = transaction.to_vec();
        mutated[position..position + 32].copy_from_slice(&replacement);
        Ok(mutated)
    }

    /// Checks that `mutated` fails a full parse and parses, byte for byte,
    /// inside the scope.
    fn assert_rejected_eagerly_and_deferred_in_scope(mutated: &[u8], field: &str) -> TestResult {
        assert!(parse(mutated).is_err(), "{field}: eager parse accepted");
        let deferred = with_validator_accepted_encodings(|| parse(mutated))?;
        assert_eq!(deferred.zcash_serialize_to_vec()?, mutated, "{field}");
        Ok(())
    }

    #[test]
    fn scope_defers_sapling_value_commitment_and_rk_checks() -> TestResult {
        let block = fixture_block(SAPLING_SPEND_BLOCK)?;
        let transaction = block
            .transactions
            .iter()
            .find(|transaction| transaction.sapling_spends_count() > 0)
            .ok_or("fixture has no Sapling spend")?;
        let bytes = transaction.zcash_serialize_to_vec()?;
        let spend = transaction
            .sapling_spends()
            .next()
            .ok_or("fixture has no Sapling spend")?;
        let cv = replace_field(&bytes, spend.cv().to_bytes(), INVALID_POINT)?;
        assert_rejected_eagerly_and_deferred_in_scope(&cv, "Sapling cv")?;
        let rk = replace_field(&bytes, <[u8; 32]>::from(*spend.rk()), INVALID_POINT)?;
        assert_rejected_eagerly_and_deferred_in_scope(&rk, "Sapling rk")?;
        Ok(())
    }

    #[test]
    fn scope_defers_orchard_cv_net_and_rk_but_still_checks_epk() -> TestResult {
        let block = fixture_block(ORCHARD_BLOCK)?;
        let transaction = block
            .transactions
            .iter()
            .find(|transaction| transaction.orchard_actions().count() > 0)
            .ok_or("fixture has no Orchard action")?;
        let bytes = transaction.zcash_serialize_to_vec()?;
        let action = transaction
            .orchard_actions()
            .next()
            .ok_or("fixture has no Orchard action")?;
        let cv_net = replace_field(&bytes, action.cv_net().to_bytes(), INVALID_POINT)?;
        assert_rejected_eagerly_and_deferred_in_scope(&cv_net, "Orchard cv_net")?;
        let rk = replace_field(&bytes, <[u8; 32]>::from(action.rk()), INVALID_POINT)?;
        assert_rejected_eagerly_and_deferred_in_scope(&rk, "Orchard rk")?;
        let epk = replace_field(&bytes, action.encrypted_note().epk_bytes, INVALID_POINT)?;
        assert!(parse(&epk).is_err());
        assert!(with_validator_accepted_encodings(|| parse(&epk)).is_err());
        Ok(())
    }

    #[test]
    fn scope_ends_with_the_closure() -> TestResult {
        let block = fixture_block(SAPLING_SPEND_BLOCK)?;
        let transaction = block
            .transactions
            .iter()
            .find(|transaction| transaction.sapling_spends_count() > 0)
            .ok_or("fixture has no Sapling spend")?;
        let bytes = transaction.zcash_serialize_to_vec()?;
        let spend = transaction
            .sapling_spends()
            .next()
            .ok_or("fixture has no Sapling spend")?;
        let cv = replace_field(&bytes, spend.cv().to_bytes(), INVALID_POINT)?;
        with_validator_accepted_encodings(|| parse(&cv))?;
        assert!(parse(&cv).is_err());
        Ok(())
    }

    #[test]
    fn deferred_fact_sets_match_eager_fact_sets_for_fixture_transactions() -> TestResult {
        let activations = NetworkUpgradeActivations::empty(Network::ZcashRegtest);
        for fixture_json in [SAPLING_SPEND_BLOCK, ORCHARD_BLOCK] {
            for transaction in &fixture_block(fixture_json)?.transactions {
                let bytes = transaction.zcash_serialize_to_vec()?;
                let eager = parse(&bytes)?;
                let deferred = with_validator_accepted_encodings(|| parse(&bytes))?;
                assert_eq!(
                    transaction_public_fact_set_from_parsed(
                        &deferred,
                        bytes.len(),
                        None,
                        &activations
                    )?,
                    transaction_public_fact_set_from_parsed(
                        &eager,
                        bytes.len(),
                        None,
                        &activations
                    )?,
                );
                assert_eq!(
                    with_validator_accepted_encodings(|| parse_transaction_public_fact_set(
                        &bytes,
                        None,
                        &activations
                    ))?,
                    parse_transaction_public_fact_set(&bytes, None, &activations)?,
                );
                assert_eq!(format!("{deferred:?}"), format!("{eager:?}"));
                assert_eq!(deferred.zcash_serialize_to_vec()?, bytes);
            }
        }
        Ok(())
    }
}
