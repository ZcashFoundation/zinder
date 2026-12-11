//! Mempool entry hydration from source observations.
//!
//! Translates a source-observed [`MempoolSourceEntry`] into the canonical
//! public [`MempoolEntry`] consumed by the live `MempoolIndex` and by the
//! mempool surface RPCs. The translation:
//!
//! 1. Refuses bytes longer than [`MAX_RAW_TRANSACTION_BYTES`], the largest
//!    transaction a block can hold, then decodes the raw transaction bytes
//!    through `zinder_source::decode`, the decoder chain ingestion uses. A
//!    refusal that names a newer protocol,
//!    [`DecodeError::newer_protocol`], becomes an opaque entry that keeps the
//!    node-reported identity and raw bytes and carries no decoded facts. Every
//!    other refusal, including bytes left after the transaction, fails
//!    hydration.
//! 2. Builds native structured wallet scan data on the ingest write side.
//! 3. Extracts the transparent outputs and outpoint spends carried by every
//!    decoded entry and checked by the index's live-outpoint invariants: the
//!    script ones from the scan data, then a version 7 transaction's
//!    post-quantum ones, which the scan data leaves out.
//! 4. Keeps the transaction as an opaque entry when its decoded entry would
//!    not fit an otherwise empty snapshot page, so every admitted entry does.
//!    The lists of step 3 repeat each input and output, so an entry can
//!    encode to more than twice its raw bytes.
//! 5. Stamps the visible [`ChainEpoch`] supplied by ingest at observation
//!    time. The chain epoch is the one stored alongside the source entry's
//!    wall-clock observation time, not the chain epoch at the moment a
//!    consumer reads the entry.

use std::time::Duration;

use thiserror::Error;
use zinder_core::{
    AuthDigest, ChainEpoch, MAX_RAW_TRANSACTION_BYTES, MempoolEntry, MempoolObservation,
    MempoolTransactionData, RawTransactionBytes, TransactionId,
    wire::encode_rpc_transaction_id_hex,
};
use zinder_source::{
    MempoolHydrationFailureReason, MempoolSourceEntry, SourceFailureClass,
    decode::{DecodeError, DecodedTransaction, decode_transaction},
};

use zinder_proto::wire::mempool_entry_encoded_len;

use crate::source_recovery::default_recovery_backoff;
use crate::writer::ingest_control::MAX_MEMPOOL_SNAPSHOT_RESPONSE_BYTES;

/// Bytes a `MempoolSnapshotResponse` reserves for everything but its
/// entries: the chain view, the event and page cursors, the source tip, and
/// the snapshot age.
pub(crate) const SNAPSHOT_ENVELOPE_HEADROOM_BYTES: usize = 4 * 1_024;

/// The most bytes one entry may take in a snapshot response, so that any
/// admitted entry fits an otherwise empty page.
pub(crate) const MAX_SNAPSHOT_ENTRY_BYTES: usize =
    MAX_MEMPOOL_SNAPSHOT_RESPONSE_BYTES - SNAPSHOT_ENVELOPE_HEADROOM_BYTES;

/// Error returned while finalizing a [`MempoolEntry`] from a source entry.
///
/// A refusal that names a newer protocol is not an error: it becomes an opaque
/// entry.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum MempoolEntryBuildError {
    /// The source transaction is longer than [`MAX_RAW_TRANSACTION_BYTES`],
    /// the largest transaction a block can hold.
    #[error(
        "mempool transaction is {byte_count} bytes, above the {MAX_RAW_TRANSACTION_BYTES}-byte limit"
    )]
    TransactionTooLarge {
        /// Length of the source transaction's raw bytes.
        byte_count: usize,
    },

    /// The decoder refused the bytes for a reason other than a newer protocol,
    /// such as a malformed, truncated, or empty payload, or bytes after the
    /// transaction.
    #[error("mempool transaction bytes do not decode: {source}")]
    TransactionDecodeFailed {
        /// The decoder's refusal.
        #[source]
        source: DecodeError,
    },

    /// The source-reported identifier disagrees with the parsed transaction.
    #[error("mempool transaction id mismatch: source {source_id:?}, parsed {parsed_id:?}")]
    TransactionIdMismatch {
        /// Identifier reported by the source observation.
        source_id: TransactionId,
        /// Identifier derived from the raw consensus transaction bytes.
        parsed_id: TransactionId,
    },

    /// The source-reported authorization digest disagrees with the parsed transaction.
    #[error(
        "mempool authorization digest mismatch: source {source_digest:?}, parsed {parsed_digest:?}"
    )]
    AuthDigestMismatch {
        /// Authorization digest reported by the source observation.
        source_digest: Option<AuthDigest>,
        /// Authorization digest derived from the raw consensus transaction bytes.
        parsed_digest: Option<AuthDigest>,
    },

    /// Building native compact transaction data failed.
    #[error("mempool compact-transaction build failed: {source}")]
    CompactTransactionBuildFailed {
        /// Why the decoder could not produce scan data.
        #[source]
        source: DecodeError,
    },

    /// The transaction reports more transparent outputs than `u32::MAX`.
    #[error("mempool transparent output index overflowed u32")]
    TransparentOutputIndexOverflow,
}

/// Finalizes a source-observed mempool entry into the canonical public
/// [`MempoolEntry`].
///
/// A refusal that names a newer protocol yields an opaque entry and increments
/// `zinder_mempool_opaque_entries_total`. The node admitted the transaction to
/// its mempool, which corroborates that the bytes use a protocol this build
/// does not decode. A decoded entry that would not fit an otherwise empty
/// snapshot page, with 4 KiB reserved for the response envelope, is kept
/// opaque too, because the node relays it in every snapshot and refusing it
/// would withdraw the mempool until it leaves.
/// Bytes longer than [`MAX_RAW_TRANSACTION_BYTES`], any other refusal, and
/// decodable bytes that contradict the source-reported identity are an error.
pub fn build_mempool_entry(
    source_entry: MempoolSourceEntry,
    visible_chain_epoch: ChainEpoch,
) -> Result<MempoolEntry, MempoolEntryBuildError> {
    // No block holds a longer transaction, and the bound keeps an opaque
    // entry, whose length nothing else limits, within one snapshot response.
    let byte_count = source_entry.raw_transaction_bytes.as_slice().len();
    if byte_count > MAX_RAW_TRANSACTION_BYTES {
        return Err(MempoolEntryBuildError::TransactionTooLarge { byte_count });
    }
    let observation = MempoolObservation {
        first_seen_unix_millis: source_entry.observed_at_unix_millis,
        first_seen_chain_epoch: visible_chain_epoch,
    };
    // Readers parse an entry's bytes as exactly one transaction, so bytes
    // after it are refused rather than kept unchecked.
    let parsed_transaction = match decode_transaction(source_entry.raw_transaction_bytes.as_slice())
    {
        Ok(parsed_transaction) => parsed_transaction,
        Err(decode_error) if decode_error.newer_protocol().is_some() => {
            return Ok(opaque_mempool_entry(
                source_entry.transaction_id,
                source_entry.auth_digest,
                source_entry.raw_transaction_bytes,
                observation,
                &OpaqueCause::NewerProtocol(&decode_error),
            ));
        }
        Err(source) => return Err(MempoolEntryBuildError::TransactionDecodeFailed { source }),
    };
    let parsed_transaction_id = parsed_transaction.transaction_id();
    if parsed_transaction_id != source_entry.transaction_id {
        return Err(MempoolEntryBuildError::TransactionIdMismatch {
            source_id: source_entry.transaction_id,
            parsed_id: parsed_transaction_id,
        });
    }
    let parsed_auth_digest = parsed_transaction.auth_digest();
    if let Some(source_digest) = source_entry.auth_digest
        && parsed_auth_digest != Some(source_digest)
    {
        return Err(MempoolEntryBuildError::AuthDigestMismatch {
            source_digest: Some(source_digest),
            parsed_digest: parsed_auth_digest,
        });
    }
    let auth_digest = source_entry.auth_digest.or(parsed_auth_digest);

    let mut compact_transaction_data = parsed_transaction
        .compact_transaction_data()
        .map_err(|source| MempoolEntryBuildError::CompactTransactionBuildFailed { source })?;
    compact_transaction_data.fee_zat = stated_compact_fee(&parsed_transaction);
    let entry = MempoolEntry::new(
        source_entry.transaction_id,
        auth_digest,
        source_entry.raw_transaction_bytes,
        MempoolTransactionData {
            compact_transaction_data,
            post_quantum: parsed_transaction.post_quantum_transparent_facts(),
        },
        observation,
    )
    .map_err(|_| MempoolEntryBuildError::TransparentOutputIndexOverflow)?;
    let encoded_bytes = encoded_repeated_snapshot_entry_len(mempool_entry_encoded_len(&entry));
    if encoded_bytes <= MAX_SNAPSHOT_ENTRY_BYTES {
        return Ok(entry);
    }
    let parts = entry.into_parts();
    Ok(opaque_mempool_entry(
        parts.transaction_id,
        parts.auth_digest,
        parts.raw_transaction_bytes,
        parts.observation,
        &OpaqueCause::EntryTooLarge { encoded_bytes },
    ))
}

/// Returns the bytes `entry` takes in the repeated `entries` field of a
/// `MempoolSnapshotResponse`.
pub(crate) fn encoded_repeated_snapshot_entry_len(payload_len: usize) -> usize {
    // `MempoolSnapshotResponse.entries` uses field tag 4 (`(4 << 3) | 2`),
    // whose wire key is 1 byte, followed by the length-delimiter varint.
    1_usize
        .saturating_add(prost::encoding::encoded_len_varint(
            u64::try_from(payload_len).unwrap_or(u64::MAX),
        ))
        .saturating_add(payload_len)
}

/// Returns the fee a pending transaction states, as its mined compact data
/// will carry it.
///
/// Only a version 7 transaction states a fee, and only a fee that fits the
/// `uint32` lightwalletd `CompactTx.fee` is kept.
///
/// The node admitted the transaction, so a fee bundle that adds value is left
/// unknown rather than refusing the entry.
fn stated_compact_fee(transaction: &DecodedTransaction) -> Option<u64> {
    let fee_zat = transaction.stated_fee_zat().ok().flatten()?;
    u32::try_from(fee_zat).ok().map(u64::from)
}

impl MempoolEntryBuildError {
    /// Returns the `reason` label `zinder_mempool_hydration_failures_total`
    /// records for this failure.
    #[must_use]
    pub const fn hydration_failure_reason(&self) -> MempoolHydrationFailureReason {
        match self {
            Self::TransactionTooLarge { .. } => MempoolHydrationFailureReason::TransactionTooLarge,
            Self::TransactionDecodeFailed { .. } => {
                MempoolHydrationFailureReason::TransactionParseFailed
            }
            Self::TransactionIdMismatch { .. } => {
                MempoolHydrationFailureReason::TransactionIdMismatch
            }
            Self::AuthDigestMismatch { .. } => MempoolHydrationFailureReason::AuthDigestMismatch,
            Self::CompactTransactionBuildFailed { .. } => {
                MempoolHydrationFailureReason::CompactTransactionBuildFailed
            }
            Self::TransparentOutputIndexOverflow => {
                MempoolHydrationFailureReason::TransparentOutputIndexOverflow
            }
        }
    }
}

/// Records a node mempool transaction that failed hydration and returns how
/// long the mempool owner waits before it reopens the node's mempool.
///
/// The node admitted the transaction, so bytes that fail hydration mean a node
/// or transport fault, or a decoder disagreement, that only an operator can
/// resolve. Both storage backends withdraw the mempool rather than serve it
/// without the transaction, and retry at the operator-action recovery backoff,
/// so a persistent fault costs one node snapshot per backoff interval.
pub(crate) fn record_mempool_hydration_failure(
    transaction_id: TransactionId,
    error: &MempoolEntryBuildError,
) -> Duration {
    metrics::counter!(
        "zinder_mempool_hydration_failures_total",
        "reason" => error.hydration_failure_reason().as_label()
    )
    .increment(1);
    let retry_after = default_recovery_backoff().for_class(SourceFailureClass::Malformed);
    tracing::warn!(
        target: "zinder::ingest",
        event = "mempool_transaction_hydration_failed",
        transaction_id = %encode_rpc_transaction_id_hex(transaction_id),
        reason = error.hydration_failure_reason().as_label(),
        error = %error,
        retry_after_ms = u64::try_from(retry_after.as_millis()).unwrap_or(u64::MAX),
        "node mempool transaction failed hydration; withdrawing the mempool until the node snapshot hydrates"
    );
    retry_after
}

/// Why ingest keeps a node mempool transaction as an opaque entry.
enum OpaqueCause<'refusal> {
    /// The decoder refused the bytes as a newer protocol.
    NewerProtocol(&'refusal DecodeError),
    /// The decoded entry takes `encoded_bytes` in a snapshot response, more
    /// than [`MAX_SNAPSHOT_ENTRY_BYTES`].
    EntryTooLarge { encoded_bytes: usize },
}

impl OpaqueCause<'_> {
    const fn label(&self) -> &'static str {
        match self {
            Self::NewerProtocol(_) => "newer_protocol",
            Self::EntryTooLarge { .. } => "entry_too_large",
        }
    }
}

impl std::fmt::Display for OpaqueCause<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NewerProtocol(decode_error) => write!(
                formatter,
                "the transaction uses a protocol this build does not decode: {decode_error}"
            ),
            Self::EntryTooLarge { encoded_bytes } => write!(
                formatter,
                "the decoded entry takes {encoded_bytes} bytes, above the \
                 {MAX_SNAPSHOT_ENTRY_BYTES}-byte snapshot entry limit"
            ),
        }
    }
}

fn opaque_mempool_entry(
    transaction_id: TransactionId,
    auth_digest: Option<AuthDigest>,
    raw_transaction_bytes: RawTransactionBytes,
    observation: MempoolObservation,
    cause: &OpaqueCause<'_>,
) -> MempoolEntry {
    metrics::counter!("zinder_mempool_opaque_entries_total", "reason" => cause.label())
        .increment(1);
    tracing::warn!(
        target: "zinder::ingest",
        event = "mempool_transaction_kept_opaque",
        transaction_id = %encode_rpc_transaction_id_hex(transaction_id),
        raw_transaction_byte_count = raw_transaction_bytes.as_slice().len(),
        reason = cause.label(),
        error = %cause,
        "keeping a node mempool transaction as an opaque entry"
    );
    MempoolEntry::opaque(
        transaction_id,
        auth_digest,
        raw_transaction_bytes,
        observation,
    )
}

#[cfg(test)]
mod tests {
    #![allow(
        missing_docs,
        reason = "Unit test names describe the behavior under test."
    )]

    use metrics_exporter_prometheus::PrometheusBuilder;
    use serde_json::Value;
    use zinder_source::decode::{DecodedTransaction, decode_block, decode_transaction};

    use super::{MempoolEntryBuildError, build_mempool_entry};
    use zinder_core::{
        AuthDigest, BlockHash, BlockHeight, ChainEpoch, ChainEpochId, ChainTipMetadata,
        MAX_RAW_TRANSACTION_BYTES, Network, RawTransactionBytes, TransactionId,
        UnixTimestampMillis,
    };
    use zinder_source::MempoolSourceEntry;
    use zinder_store::CURRENT_ARTIFACT_SCHEMA_VERSION;
    use zinder_testkit::Nu8RegtestChain;

    fn synthetic_chain_epoch() -> ChainEpoch {
        ChainEpoch {
            id: ChainEpochId::new(1),
            network: Network::ZcashRegtest,
            visible_tip_height: BlockHeight::new(100),
            visible_tip_hash: BlockHash::from_bytes([0x42; 32]),
            settled_tip_height: BlockHeight::new(100),
            settled_tip_hash: BlockHash::from_bytes([0x42; 32]),
            artifact_schema_version: CURRENT_ARTIFACT_SCHEMA_VERSION,
            tip_metadata: ChainTipMetadata::empty(),
            created_at: UnixTimestampMillis::new(1_700_000_000_000),
        }
    }

    #[test]
    fn build_mempool_entry_lists_post_quantum_outputs_and_spends()
    -> Result<(), Box<dyn std::error::Error>> {
        let chain = Nu8RegtestChain::load()?;
        for (height, index) in [(123, 1), (125, 1)] {
            let height = BlockHeight::new(height);
            let oracle = chain
                .oracles(height)
                .get(index)
                .ok_or("the fixture transaction has no oracle")?;
            let entry = build_mempool_entry(
                MempoolSourceEntry {
                    transaction_id: oracle.transaction_id,
                    auth_digest: oracle.auth_digest,
                    raw_transaction_bytes: RawTransactionBytes::new(
                        chain.transaction_bytes(height, index)?,
                    ),
                    observed_at_unix_millis: UnixTimestampMillis::new(1_700_000_000_000),
                },
                synthetic_chain_epoch(),
            )?;
            let decoded = entry.decoded().ok_or("the entry is opaque")?;

            assert_eq!(decoded.transparent_outputs(), oracle.mempool_outputs());
            assert_eq!(decoded.transparent_spends(), oracle.mempool_spends());
        }
        Ok(())
    }

    /// A decoded transaction with its serialized bytes.
    type FixtureTransaction = (DecodedTransaction, Vec<u8>);

    /// Each transaction of a fixture block with its serialized bytes.
    fn fixture_transactions(
        fixture_json: &str,
    ) -> Result<Vec<FixtureTransaction>, Box<dyn std::error::Error>> {
        let fixture: Value = serde_json::from_str(fixture_json)?;
        let raw_block_bytes = hex::decode(
            fixture
                .get("raw_block_hex")
                .and_then(Value::as_str)
                .ok_or("fixture raw_block_hex is missing")?,
        )?;
        decode_block(&raw_block_bytes)?
            .transactions()
            .iter()
            .map(|transaction| {
                let transaction_bytes = raw_block_bytes
                    .get(transaction.byte_range())
                    .ok_or("transaction range leaves the block")?
                    .to_vec();
                Ok((transaction.clone(), transaction_bytes))
            })
            .collect()
    }

    fn first_witnessed_transaction(
        fixture_json: &str,
    ) -> Result<FixtureTransaction, Box<dyn std::error::Error>> {
        fixture_transactions(fixture_json)?
            .into_iter()
            .find(|(transaction, _)| transaction.auth_digest().is_some())
            .ok_or_else(|| "fixture block has no witnessed transaction".into())
    }

    fn first_transaction(
        fixture_json: &str,
    ) -> Result<FixtureTransaction, Box<dyn std::error::Error>> {
        fixture_transactions(fixture_json)?
            .into_iter()
            .next()
            .ok_or_else(|| "fixture block has no transaction".into())
    }

    /// The first version 6 transaction of the Ironwood fixture, whose header
    /// the tests rewrite into newer-protocol forms.
    fn version_six_transaction() -> Result<FixtureTransaction, Box<dyn std::error::Error>> {
        fixture_transactions(include_str!(
            "../../tests/fixtures/z3-regtest-ironwood-block-603.json"
        ))?
        .into_iter()
        .find(|(transaction, transaction_bytes)| {
            transaction.auth_digest().is_some()
                && transaction_bytes.get(..4) == Some(&0x8000_0006_u32.to_le_bytes()[..])
        })
        .ok_or_else(|| "fixture block has no version 6 transaction".into())
    }

    fn with_header_field(mut bytes: Vec<u8>, offset: usize, field: u32) -> Vec<u8> {
        if let Some(slot) = bytes.get_mut(offset..offset + 4) {
            slot.copy_from_slice(&field.to_le_bytes());
        }
        bytes
    }

    fn observed(
        transaction_id: TransactionId,
        auth_digest: Option<AuthDigest>,
        raw_transaction_bytes: Vec<u8>,
    ) -> MempoolSourceEntry {
        MempoolSourceEntry {
            transaction_id,
            auth_digest,
            raw_transaction_bytes: RawTransactionBytes::new(raw_transaction_bytes),
            observed_at_unix_millis: UnixTimestampMillis::new(1_700_000_000_000),
        }
    }

    /// A transaction in a newer protocol becomes an opaque entry under the
    /// node's identity.
    ///
    /// The transactions name an unknown consensus branch, an overwintered
    /// version above 7, version 7 under a version group ID this build does
    /// not decode, a version 7 bundle this build does not decode, and a
    /// version 7 post-quantum output under a scheme this build does not
    /// define.
    #[test]
    fn build_mempool_entry_keeps_a_newer_protocol_transaction_opaque()
    -> Result<(), Box<dyn std::error::Error>> {
        let recorder = PrometheusBuilder::new().build_recorder();
        let metrics_handle = recorder.handle();
        let (_, transaction_bytes) = version_six_transaction()?;
        let unknown_branch = with_header_field(transaction_bytes.clone(), 8, 0x7719_0AD8);
        let version_eight = with_header_field(transaction_bytes.clone(), 0, 0x8000_0008);
        let other_version_7_draft = with_header_field(
            with_header_field(transaction_bytes, 0, 0x8000_0007),
            4,
            0xFFFF_FFF7,
        );
        let unregistered_bundle = version_7_with_unregistered_bundle_type();
        let unknown_branch_changed_transparent =
            version_7_with_changed_transparent_effect(0xDEAD_BEEF, false);
        let unregistered_bundle_changed_transparent =
            version_7_with_changed_transparent_effect(0x42E1_3092, true);
        let undefined_post_quantum_scheme =
            Nu8RegtestChain::load()?.with_post_quantum_output_pair(0, 2)?;
        let node_identity = (
            TransactionId::from_bytes([0xEE; 32]),
            Some(AuthDigest::from_bytes([0xAB; 32])),
        );

        for raw_transaction_bytes in [
            unknown_branch,
            version_eight,
            other_version_7_draft,
            unregistered_bundle,
            unknown_branch_changed_transparent,
            unregistered_bundle_changed_transparent,
            undefined_post_quantum_scheme,
        ] {
            assert!(
                zinder_source::decode::decode_transaction(&raw_transaction_bytes)
                    .err()
                    .and_then(|refusal| refusal.newer_protocol())
                    .is_some()
            );
            let entry = metrics::with_local_recorder(&recorder, || {
                build_mempool_entry(
                    observed(
                        node_identity.0,
                        node_identity.1,
                        raw_transaction_bytes.clone(),
                    ),
                    synthetic_chain_epoch(),
                )
            })?;

            assert!(entry.is_opaque());
            assert!(entry.decoded().is_none());
            assert_eq!(entry.transaction_id(), node_identity.0);
            assert_eq!(entry.auth_digest(), node_identity.1);
            assert_eq!(
                entry.raw_transaction_bytes().as_slice(),
                raw_transaction_bytes.as_slice()
            );
            assert_eq!(entry.first_seen_chain_epoch(), synthetic_chain_epoch());
        }
        assert!(
            metrics_handle
                .render()
                .contains(r#"zinder_mempool_opaque_entries_total{reason="newer_protocol"} 7"#)
        );

        // A v7 transaction naming a recognized pre-NU8 branch (NU7) with an
        // unregistered bundle and byte-layer failure is malformed, not a newer
        // protocol, so mempool hydration refuses it rather than keeping it
        // opaque.
        let pre_nu8_v7 = version_7_with_changed_transparent_effect(0x7719_0AD9, true);
        let pre_nu8_err = build_mempool_entry(
            observed(node_identity.0, node_identity.1, pre_nu8_v7),
            synthetic_chain_epoch(),
        )
        .err()
        .ok_or("pre-NU8 v7 transaction was admitted to the mempool")?;
        assert!(
            matches!(
                pre_nu8_err,
                MempoolEntryBuildError::TransactionDecodeFailed {
                    source: zinder_source::decode::DecodeError::Malformed { .. }
                }
            ),
            "{pre_nu8_err:?}"
        );
        Ok(())
    }

    /// Returns the bytes `entry` takes in a snapshot response.
    fn snapshot_entry_bytes(entry: &zinder_core::MempoolEntry) -> usize {
        use prost::Message as _;

        super::encoded_repeated_snapshot_entry_len(
            zinder_proto::wire::mempool_entry_message(entry).encoded_len(),
        )
    }

    /// A transaction whose decoded entry would not fit an otherwise empty
    /// snapshot page is kept opaque, so every admitted entry fits one.
    ///
    /// Each post-quantum output takes 42 bytes of the transaction but about
    /// 188 bytes of its entry, so 25,000 more outputs make a transaction of
    /// about 1.05 MB whose decoded entry would take about 4.7 MB.
    #[test]
    fn build_mempool_entry_keeps_an_entry_too_large_for_a_snapshot_page_opaque()
    -> Result<(), Box<dyn std::error::Error>> {
        let recorder = PrometheusBuilder::new().build_recorder();
        let metrics_handle = recorder.handle();
        let chain = Nu8RegtestChain::load()?;
        let build = |extra_outputs| -> Result<_, Box<dyn std::error::Error>> {
            let raw_transaction_bytes = chain.with_extra_post_quantum_outputs(extra_outputs)?;
            let transaction = decode_transaction(&raw_transaction_bytes)?;
            assert_eq!(
                transaction.post_quantum_transparent_facts().outputs.len(),
                extra_outputs + 1
            );
            let entry = metrics::with_local_recorder(&recorder, || {
                build_mempool_entry(
                    observed(
                        transaction.transaction_id(),
                        transaction.auth_digest(),
                        raw_transaction_bytes.clone(),
                    ),
                    synthetic_chain_epoch(),
                )
            })?;
            assert_eq!(
                entry.raw_transaction_bytes().as_slice(),
                raw_transaction_bytes.as_slice()
            );
            assert!(snapshot_entry_bytes(&entry) <= super::MAX_SNAPSHOT_ENTRY_BYTES);
            Ok((raw_transaction_bytes.len(), entry))
        };

        let (_, fits) = build(10_000)?;
        assert!(!fits.is_opaque());
        let (raw_byte_count, too_large) = build(25_000)?;
        assert_eq!(raw_byte_count, 1_050_178);
        assert!(too_large.is_opaque());
        assert!(
            metrics_handle
                .render()
                .contains(r#"zinder_mempool_opaque_entries_total{reason="entry_too_large"} 1"#)
        );
        Ok(())
    }

    /// Bytes longer than the largest transaction a block can hold are refused
    /// before decoding, even when their header names a newer protocol.
    #[test]
    fn build_mempool_entry_refuses_a_transaction_larger_than_a_block()
    -> Result<(), Box<dyn std::error::Error>> {
        let (_, transaction_bytes) = version_six_transaction()?;
        let version_eight = with_header_field(transaction_bytes, 0, 0x8000_0008);
        let padded_to = |byte_count: usize| {
            let mut raw_transaction_bytes = version_eight.clone();
            raw_transaction_bytes.resize(byte_count, 0);
            observed(
                TransactionId::from_bytes([0xEE; 32]),
                None,
                raw_transaction_bytes,
            )
        };

        let at_limit = build_mempool_entry(
            padded_to(MAX_RAW_TRANSACTION_BYTES),
            synthetic_chain_epoch(),
        )?;
        assert!(at_limit.is_opaque());
        assert!(snapshot_entry_bytes(&at_limit) <= super::MAX_SNAPSHOT_ENTRY_BYTES);
        let error = build_mempool_entry(
            padded_to(MAX_RAW_TRANSACTION_BYTES + 1),
            synthetic_chain_epoch(),
        )
        .err()
        .ok_or("a transaction larger than a block was kept")?;
        assert!(matches!(
            error,
            MempoolEntryBuildError::TransactionTooLarge { byte_count }
                if byte_count == MAX_RAW_TRANSACTION_BYTES + 1
        ));
        assert_eq!(
            error.hydration_failure_reason().as_label(),
            "transaction_too_large"
        );
        Ok(())
    }

    /// A version 7 transaction under NU8 whose only entry is an unregistered
    /// bundle type (bundle type 7), which this build does not decode.
    fn version_7_with_unregistered_bundle_type() -> Vec<u8> {
        let mut transaction: Vec<u8> = [0x8000_0007_u32, 0x8787_A320, 0x42E1_3092, 0]
            .iter()
            .flat_map(|field| field.to_le_bytes())
            .collect();
        // One value pool delta of unregistered bundle type 7, variant 0, then
        // empty effecting and authorizing maps.
        transaction.extend([1, 7, 0]);
        transaction.extend((-1_i64).to_le_bytes());
        transaction.extend([0, 0]);
        transaction
    }

    /// A fully framed v7 transaction whose recognized transparent effect entry
    /// carries one trailing byte that fails today's payload parser, under
    /// `branch_id` and optionally carrying unregistered bundle type 7.
    fn version_7_with_changed_transparent_effect(
        branch_id: u32,
        include_unregistered_bundle_7: bool,
    ) -> Vec<u8> {
        let mut transaction: Vec<u8> = [0x8000_0007_u32, 0x8787_A320, branch_id, 0]
            .iter()
            .flat_map(|field| field.to_le_bytes())
            .collect();
        if include_unregistered_bundle_7 {
            transaction.extend([1, 7, 0]);
            transaction.extend((-1_i64).to_le_bytes());
        } else {
            transaction.push(0);
        }
        // Effect map: 1 entry, bundle type 0 (transparent), variant 0, 9 bytes
        // (empty transparent counts + lock_time + 1 extra trailing byte).
        transaction.extend([1, 0, 0, 9, 0, 0, 0, 0, 0, 0, 0, 0, 0x01]);
        // Auth map: empty.
        transaction.push(0);
        transaction
    }

    /// A version 7 transaction, which this build decodes, is a decoded entry,
    /// not an opaque one.
    #[test]
    fn build_mempool_entry_decodes_a_version_7_transaction()
    -> Result<(), Box<dyn std::error::Error>> {
        // The post-quantum spend: one script output and one post-quantum
        // input.
        let (transaction, raw_transaction_bytes) = nu8_fixture_transaction(112, 1)?;
        assert_eq!(transaction.version(), zinder_core::TransactionVersion::V7);
        let entry = build_mempool_entry(
            observed(
                transaction.transaction_id(),
                transaction.auth_digest(),
                raw_transaction_bytes,
            ),
            synthetic_chain_epoch(),
        )?;

        assert!(!entry.is_opaque());
        assert_eq!(entry.transaction_id(), transaction.transaction_id());
        // The node's `getblock` answer gives this transaction a 21,200
        // zatoshi fee.
        assert_eq!(
            entry
                .decoded()
                .map(|decoded| decoded.compact_transaction_data().fee_zat),
            Some(Some(21_200))
        );
        Ok(())
    }

    /// The transaction at `index` of the NU8 fixture block at `height`.
    fn nu8_fixture_transaction(
        height: u32,
        index: usize,
    ) -> Result<FixtureTransaction, Box<dyn std::error::Error>> {
        let transaction_bytes =
            Nu8RegtestChain::load()?.transaction_bytes(BlockHeight::new(height), index)?;
        Ok((decode_transaction(&transaction_bytes)?, transaction_bytes))
    }

    /// Malformed, truncated, and empty payloads are refused, not served.
    #[test]
    fn build_mempool_entry_refuses_bytes_that_name_no_newer_protocol()
    -> Result<(), Box<dyn std::error::Error>> {
        let (transaction, transaction_bytes) = version_six_transaction()?;
        let truncated = transaction_bytes
            .get(..transaction_bytes.len() / 2)
            .ok_or("fixture transaction is empty")?
            .to_vec();
        for raw_transaction_bytes in [Vec::new(), vec![0; 4], vec![0x05, 0x00], truncated] {
            let outcome = build_mempool_entry(
                observed(
                    transaction.transaction_id(),
                    transaction.auth_digest(),
                    raw_transaction_bytes,
                ),
                synthetic_chain_epoch(),
            );
            assert!(
                matches!(
                    outcome,
                    Err(MempoolEntryBuildError::TransactionDecodeFailed { .. })
                ),
                "{outcome:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn build_mempool_entry_rejects_source_transaction_id_mismatch()
    -> Result<(), Box<dyn std::error::Error>> {
        let (transaction, raw_transaction_bytes) =
            first_transaction(include_str!("../../tests/fixtures/z3-regtest-block-1.json"))?;
        let parsed_transaction_id = transaction.transaction_id();
        let source_entry = MempoolSourceEntry {
            transaction_id: TransactionId::from_bytes([0xFF; 32]),
            auth_digest: None,
            raw_transaction_bytes: RawTransactionBytes::new(raw_transaction_bytes),
            observed_at_unix_millis: UnixTimestampMillis::new(1_700_000_000_000),
        };

        let outcome = build_mempool_entry(source_entry, synthetic_chain_epoch());

        assert!(matches!(
            outcome,
            Err(MempoolEntryBuildError::TransactionIdMismatch {
                source_id,
                parsed_id,
            }) if source_id == TransactionId::from_bytes([0xFF; 32])
                && parsed_id == parsed_transaction_id
        ));
        Ok(())
    }

    #[test]
    fn build_mempool_entry_rejects_source_auth_digest_mismatch()
    -> Result<(), Box<dyn std::error::Error>> {
        let (transaction, raw_transaction_bytes) =
            first_transaction(include_str!("../../tests/fixtures/z3-regtest-block-1.json"))?;
        let source_entry = MempoolSourceEntry {
            transaction_id: transaction.transaction_id(),
            auth_digest: Some(AuthDigest::from_bytes([0xAB; 32])),
            raw_transaction_bytes: RawTransactionBytes::new(raw_transaction_bytes),
            observed_at_unix_millis: UnixTimestampMillis::new(1_700_000_000_000),
        };

        let outcome = build_mempool_entry(source_entry, synthetic_chain_epoch());

        assert!(matches!(
            outcome,
            Err(MempoolEntryBuildError::AuthDigestMismatch {
                source_digest: Some(_),
                parsed_digest: None,
            })
        ));
        Ok(())
    }

    #[test]
    fn build_mempool_entry_derives_auth_digest_when_source_omits_it()
    -> Result<(), Box<dyn std::error::Error>> {
        let (transaction, raw_transaction_bytes) = first_witnessed_transaction(include_str!(
            "../../tests/fixtures/z3-regtest-ironwood-block-603.json"
        ))?;
        let source_entry = MempoolSourceEntry {
            transaction_id: transaction.transaction_id(),
            auth_digest: None,
            raw_transaction_bytes: RawTransactionBytes::new(raw_transaction_bytes),
            observed_at_unix_millis: UnixTimestampMillis::new(1_700_000_000_000),
        };

        let entry = build_mempool_entry(source_entry, synthetic_chain_epoch())?;

        assert_eq!(entry.auth_digest(), transaction.auth_digest());
        Ok(())
    }

    #[test]
    fn build_mempool_entry_strictly_rejects_supplied_witness_digest_mismatch()
    -> Result<(), Box<dyn std::error::Error>> {
        let (transaction, raw_transaction_bytes) = first_witnessed_transaction(include_str!(
            "../../tests/fixtures/z3-regtest-ironwood-block-603.json"
        ))?;
        let source_entry = MempoolSourceEntry {
            transaction_id: transaction.transaction_id(),
            auth_digest: Some(AuthDigest::from_bytes([0xAB; 32])),
            raw_transaction_bytes: RawTransactionBytes::new(raw_transaction_bytes),
            observed_at_unix_millis: UnixTimestampMillis::new(1_700_000_000_000),
        };

        let outcome = build_mempool_entry(source_entry, synthetic_chain_epoch());

        assert!(matches!(
            outcome,
            Err(MempoolEntryBuildError::AuthDigestMismatch {
                source_digest: Some(_),
                parsed_digest: Some(_),
            })
        ));
        Ok(())
    }

    /// A decoded entry's bytes must be exactly one transaction.
    ///
    /// Explorer and Cipherscan reads parse them with a check that every byte
    /// is used, so bytes after the transaction are refused whatever identity
    /// the node reports.
    #[test]
    fn build_mempool_entry_refuses_bytes_after_the_transaction()
    -> Result<(), Box<dyn std::error::Error>> {
        let activations = zinder_core::NetworkUpgradeActivations::empty(Network::ZcashRegtest);
        for fixture_json in [
            include_str!("../../tests/fixtures/z3-regtest-block-1.json"),
            include_str!("../../tests/fixtures/z3-regtest-ironwood-block-603.json"),
        ] {
            for (transaction, transaction_bytes) in fixture_transactions(fixture_json)? {
                let entry = build_mempool_entry(
                    observed(
                        transaction.transaction_id(),
                        transaction.auth_digest(),
                        transaction_bytes.clone(),
                    ),
                    synthetic_chain_epoch(),
                )?;
                assert!(!entry.is_opaque());
                decode_transaction(entry.raw_transaction_bytes().as_slice())?
                    .public_facts(None, &activations)?;

                let mut with_trailing_byte = transaction_bytes;
                with_trailing_byte.push(0);
                let identities = [
                    (transaction.transaction_id(), transaction.auth_digest()),
                    (
                        TransactionId::from_bytes([0xFF; 32]),
                        transaction.auth_digest(),
                    ),
                    (
                        transaction.transaction_id(),
                        Some(AuthDigest::from_bytes([0xAB; 32])),
                    ),
                ];
                for (transaction_id, auth_digest) in identities {
                    let outcome = build_mempool_entry(
                        observed(transaction_id, auth_digest, with_trailing_byte.clone()),
                        synthetic_chain_epoch(),
                    );
                    assert!(matches!(
                        outcome,
                        Err(MempoolEntryBuildError::TransactionDecodeFailed {
                            source: zinder_source::decode::DecodeError::TrailingBytes { .. },
                        })
                    ));
                }
            }
        }
        Ok(())
    }
}
