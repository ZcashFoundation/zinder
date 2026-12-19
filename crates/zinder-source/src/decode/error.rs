//! Why the decoder refused serialized bytes.

use std::io::Cursor;

use thiserror::Error;
use zcash_primitives::transaction::TxVersion as LibrustzcashTransactionVersion;
use zcash_protocol::{
    consensus::BranchId as LibrustzcashBranchId,
    constants::{V3_TX_VERSION, V4_TX_VERSION, V5_TX_VERSION, V6_TX_VERSION, V7_TX_VERSION},
};
use zebra_chain::block::MAX_BLOCK_BYTES;
use zinder_core::{
    BlockHeight, NetworkUpgradeActivations, TransactionId,
    wire::{
        encode_rpc_merkle_root_hex, encode_rpc_transaction_id_hex, encode_version_group_id_hex,
    },
};

use super::{
    transaction::NEWEST_TRANSACTION_VERSION,
    v7_refusal::{V7_HEADER, V7_VERSION_GROUP_ID},
};

/// Why [`decode_block`](super::decode_block),
/// [`decode_transaction`](super::decode_transaction), or a fact read from a
/// decoded transaction failed.
///
/// [`DecodeError::newer_protocol`] tells a refusal that a later build may
/// lift apart from bytes no build accepts.
#[derive(Clone, Debug, Eq, PartialEq, Error)]
#[non_exhaustive]
pub enum DecodeError {
    /// The bytes are not a well-formed block or transaction.
    #[error("{reason}")]
    Malformed {
        /// The decoder's description of the failure.
        reason: String,
    },

    /// A transaction header names a version and version group this build
    /// does not decode.
    #[error("{reason} ({})", describe_refused_format(*header, *version_group_id))]
    UnsupportedTransactionFormat {
        /// The transaction's first four bytes: the overwintered flag and the
        /// version.
        header: u32,
        /// The version group ID that follows an overwintered header.
        version_group_id: u32,
        /// The decoder's description of the failure.
        reason: String,
    },

    /// A version 5 or later transaction names a consensus branch this build
    /// does not know.
    #[error("{reason}")]
    UnknownConsensusBranch {
        /// The consensus branch ID the transaction names.
        branch_id: u32,
        /// The decoder's description of the failure.
        reason: String,
    },

    /// A version 7 transaction carries a bundle type this build does not
    /// decode: one the ZIP 248 registry does not list or marks reserved.
    #[error("{reason} (bundle type {bundle_type})")]
    UnsupportedBundleType {
        /// The bundle type the transaction carries.
        bundle_type: u32,
        /// The decoder's description of the failure.
        reason: String,
    },

    /// A version 7 transaction carries a registered bundle type under a
    /// variant other than 0, the only variant ZIP 248 registers.
    #[error("{reason} (bundle type {bundle_type}, variant {variant})")]
    UnsupportedBundleVariant {
        /// The bundle type the transaction carries.
        bundle_type: u32,
        /// The variant of that bundle type.
        variant: u32,
        /// The decoder's description of the failure.
        reason: String,
    },

    /// A version 7 transaction creates a post-quantum output under a format
    /// and scheme pair this build does not define, and decodes once that
    /// pair is replaced by a defined one.
    #[error("{reason} (post-quantum output format {format}, scheme {scheme})")]
    UnsupportedPostQuantumScheme {
        /// The output's format byte.
        format: u8,
        /// The output's scheme byte, within its format.
        scheme: u8,
        /// The decoder's description of the failure.
        reason: String,
    },

    /// The decoder finished one block or transaction before the end of its
    /// input.
    #[error("decoder consumed {consumed_byte_count} of {total_byte_count} bytes")]
    TrailingBytes {
        /// Bytes the decoded block or transaction occupies.
        consumed_byte_count: usize,
        /// Bytes supplied to the decoder.
        total_byte_count: usize,
    },

    /// The block lists no transactions, so it has no coinbase.
    #[error("block lists no transactions")]
    MissingCoinbase,

    /// The block's transaction IDs do not hash to its header Merkle root.
    #[error(
        "transaction Merkle root {} does not match header Merkle root {}",
        encode_rpc_merkle_root_hex(*computed),
        encode_rpc_merkle_root_hex(*header)
    )]
    TransactionMerkleRootMismatch {
        /// Merkle root the block header commits to, in internal byte order.
        header: [u8; 32],
        /// Merkle root of the block's transaction IDs, in internal byte order.
        computed: [u8; 32],
    },

    /// The block lists one transaction ID more than once.
    #[error(
        "block lists transaction {} more than once",
        encode_rpc_transaction_id_hex(*transaction_id)
    )]
    DuplicateTransactionId {
        /// The repeated transaction ID.
        transaction_id: TransactionId,
    },

    /// A transaction component index does not fit the `u32` that public
    /// wires carry.
    #[error("{component} index exceeds u32")]
    ComponentIndexOverflow {
        /// Component whose zero-based index overflowed.
        component: &'static str,
    },
}

/// A protocol feature that a refused transaction uses and that only a later
/// build can decode, as [`DecodeError::newer_protocol`] reports it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum NewerProtocol {
    /// A version 5 or later transaction names this consensus branch, which
    /// this build does not know.
    ConsensusBranch {
        /// The consensus branch ID the transaction names.
        branch_id: u32,
    },
    /// An overwintered transaction uses a version above every version this
    /// build decodes, or version 7 under a version group ID this build does
    /// not decode.
    TransactionVersion {
        /// The transaction version, without the overwintered flag.
        version: u32,
        /// The version group ID that follows the header.
        version_group_id: u32,
    },
    /// A version 7 transaction carries a bundle type this build does not
    /// decode.
    BundleType {
        /// The bundle type the transaction carries.
        bundle_type: u32,
    },
    /// A version 7 transaction carries a bundle type this build decodes under
    /// a variant other than 0.
    BundleVariant {
        /// The bundle type the transaction carries.
        bundle_type: u32,
        /// The variant of that bundle type.
        variant: u32,
    },
    /// A version 7 transaction creates a post-quantum output under a format
    /// and scheme pair this build does not define.
    PostQuantumScheme {
        /// The output's format byte.
        format: u8,
        /// The output's scheme byte, within its format.
        scheme: u8,
    },
}

impl NewerProtocol {
    /// Returns the version identified by a format, bundle, or scheme refusal.
    /// A consensus-branch refusal identifies the branch instead.
    #[must_use]
    pub const fn transaction_version(self) -> Option<u32> {
        match self {
            Self::ConsensusBranch { .. } => None,
            Self::TransactionVersion { version, .. } => Some(version),
            Self::BundleType { .. }
            | Self::BundleVariant { .. }
            | Self::PostQuantumScheme { .. } => Some(V7_TX_VERSION),
        }
    }
}

/// Returns whether this build decodes transactions that name consensus
/// branch `branch_id`.
#[must_use]
pub fn decodes_consensus_branch(branch_id: u32) -> bool {
    LibrustzcashBranchId::try_from(branch_id).is_ok()
}

/// Returns whether consensus branch `branch_id` admits overwintered
/// transactions of `version`.
///
/// Version 7 is admitted only under NU8. A branch this build does not know
/// admits no version.
#[must_use]
pub fn admits_transaction_version(branch_id: u32, version: u32) -> bool {
    let Ok(branch) = LibrustzcashBranchId::try_from(branch_id) else {
        return false;
    };
    let version = match version {
        V3_TX_VERSION => LibrustzcashTransactionVersion::V3,
        V4_TX_VERSION => LibrustzcashTransactionVersion::V4,
        V5_TX_VERSION => LibrustzcashTransactionVersion::V5,
        V6_TX_VERSION => LibrustzcashTransactionVersion::V6,
        V7_TX_VERSION => LibrustzcashTransactionVersion::V7,
        _ => return false,
    };
    version.valid_in_branch(branch)
}

/// Returns the lowest height at which `activations` admits version 7
/// transactions, the only ones with post-quantum inputs and outputs, or
/// `None` when it schedules no such upgrade.
#[must_use]
pub fn post_quantum_activation_height(
    activations: &NetworkUpgradeActivations,
) -> Option<BlockHeight> {
    activations
        .activations()
        .iter()
        .filter(|upgrade| admits_transaction_version(upgrade.branch_id.value(), V7_TX_VERSION))
        .map(|upgrade| upgrade.activation_height)
        .min()
}

impl DecodeError {
    /// Returns the newer protocol feature this refusal names, or `None` when
    /// the bytes are malformed or use a format no build accepts.
    ///
    /// It is `Some` only for a consensus branch this build does not know, for
    /// an overwintered transaction version above 7, the newest this build
    /// decodes, for version 7 under a version group ID other than
    /// `0x8787A320`, the one ZIP 248 assigns, for a version 7
    /// bundle type or variant this build does not decode, and for a version 7
    /// post-quantum output whose format and scheme pair this build does not
    /// define in a transaction that otherwise decodes. The ZIP 248 bundle
    /// registry is open: a later revision can add a bundle, a post-quantum
    /// scheme, or a version group ID this build does not know. Garbage can
    /// still match, so a caller that acts on it corroborates it with an
    /// independent source, such as the node's upgrade schedule.
    #[must_use]
    pub const fn newer_protocol(&self) -> Option<NewerProtocol> {
        match *self {
            Self::UnknownConsensusBranch { branch_id, .. } => {
                Some(NewerProtocol::ConsensusBranch { branch_id })
            }
            Self::UnsupportedTransactionFormat {
                header,
                version_group_id,
                ..
            } if is_undecoded_format(header, version_group_id) => {
                Some(NewerProtocol::TransactionVersion {
                    version: header & 0x7FFF_FFFF,
                    version_group_id,
                })
            }
            Self::UnsupportedBundleType { bundle_type, .. } => {
                Some(NewerProtocol::BundleType { bundle_type })
            }
            Self::UnsupportedBundleVariant {
                bundle_type,
                variant,
                ..
            } => Some(NewerProtocol::BundleVariant {
                bundle_type,
                variant,
            }),
            Self::UnsupportedPostQuantumScheme { format, scheme, .. } => {
                Some(NewerProtocol::PostQuantumScheme { format, scheme })
            }
            Self::Malformed { .. }
            | Self::UnsupportedTransactionFormat { .. }
            | Self::TrailingBytes { .. }
            | Self::MissingCoinbase
            | Self::TransactionMerkleRootMismatch { .. }
            | Self::DuplicateTransactionId { .. }
            | Self::ComponentIndexOverflow { .. } => None,
        }
    }

    /// Returns the refusal of a whole input `input_byte_count` bytes long,
    /// which is malformed bytes when the input is longer than
    /// `MAX_BLOCK_BYTES`.
    ///
    /// No block holds such an input, so a newer protocol its first bytes seem
    /// to name cannot explain it. The refusal keeps the library's reason.
    pub(super) fn for_input_of_length(self, input_byte_count: usize) -> Self {
        let within_limit =
            u64::try_from(input_byte_count).is_ok_and(|byte_count| byte_count <= MAX_BLOCK_BYTES);
        if within_limit || self.newer_protocol().is_none() {
            return self;
        }
        match self {
            Self::UnsupportedTransactionFormat { reason, .. }
            | Self::UnknownConsensusBranch { reason, .. }
            | Self::UnsupportedBundleType { reason, .. }
            | Self::UnsupportedBundleVariant { reason, .. }
            | Self::UnsupportedPostQuantumScheme { reason, .. } => Self::Malformed { reason },
            error @ (Self::Malformed { .. }
            | Self::TrailingBytes { .. }
            | Self::MissingCoinbase
            | Self::TransactionMerkleRootMismatch { .. }
            | Self::DuplicateTransactionId { .. }
            | Self::ComponentIndexOverflow { .. }) => error,
        }
    }

    /// Refuses a transaction that is not a coinbase transaction but has a
    /// transparent input that spends the null outpoint, which only a coinbase
    /// input may name.
    pub(super) fn null_outpoint_spend() -> Self {
        Self::Malformed {
            reason: "a transparent input of a non-coinbase transaction spends the null outpoint"
                .to_owned(),
        }
    }

    /// Classifies a library refusal of `transaction_bytes`, which start with
    /// the transaction the library failed to decode.
    ///
    /// The classification reads only the transaction header after the
    /// library has refused the bytes, so it never changes what decodes.
    pub(super) fn from_transaction_refusal(transaction_bytes: &[u8], reason: String) -> Self {
        let mut header_reader = Cursor::new(transaction_bytes);
        let Ok(version) = LibrustzcashTransactionVersion::read(&mut header_reader) else {
            return unsupported_format(transaction_bytes, reason);
        };
        let carries_branch_id = match version {
            LibrustzcashTransactionVersion::V5
            | LibrustzcashTransactionVersion::V6
            | LibrustzcashTransactionVersion::V7 => true,
            LibrustzcashTransactionVersion::Sprout(_)
            | LibrustzcashTransactionVersion::V3
            | LibrustzcashTransactionVersion::V4 => false,
        };
        match read_u32_le(transaction_bytes, 8) {
            Some(branch_id) if carries_branch_id && !decodes_consensus_branch(branch_id) => {
                Self::UnknownConsensusBranch { branch_id, reason }
            }
            Some(_) | None => Self::Malformed { reason },
        }
    }
}

/// Returns whether an overwintered `header` and the `version_group_id` after
/// it name a transaction format that only another build decodes.
const fn is_undecoded_format(header: u32, version_group_id: u32) -> bool {
    header >> 31 == 1
        && (header & 0x7FFF_FFFF > NEWEST_TRANSACTION_VERSION
            || (header == V7_HEADER && version_group_id != V7_VERSION_GROUP_ID))
}

/// Names the transaction version and version group ID of a refused header,
/// so an operator can tell which format a later build may decode.
fn describe_refused_format(header: u32, version_group_id: u32) -> String {
    let version = header & 0x7FFF_FFFF;
    format!(
        "transaction version {version}, version group ID {}",
        encode_version_group_id_hex(version_group_id)
    )
}

/// Names the header of a transaction whose version the library refused, or
/// reports the bytes malformed when they end before the header does or name
/// no version at all.
fn unsupported_format(transaction_bytes: &[u8], reason: String) -> DecodeError {
    let Some(header) = read_u32_le(transaction_bytes, 0) else {
        return DecodeError::Malformed { reason };
    };
    let overwintered = header >> 31 == 1;
    if !overwintered {
        // A pre-Overwinter header is only refused for version 0, which no
        // network upgrade ever defined.
        return DecodeError::Malformed { reason };
    }
    match read_u32_le(transaction_bytes, 4) {
        Some(version_group_id) => DecodeError::UnsupportedTransactionFormat {
            header,
            version_group_id,
            reason,
        },
        None => DecodeError::Malformed { reason },
    }
}

pub(super) fn read_u32_le(bytes: &[u8], offset: usize) -> Option<u32> {
    let end = offset.checked_add(4)?;
    let field: [u8; 4] = bytes.get(offset..end)?.try_into().ok()?;
    Some(u32::from_le_bytes(field))
}

#[cfg(test)]
mod tests {
    use super::{DecodeError, NewerProtocol, admits_transaction_version, decodes_consensus_branch};

    /// The NU8 consensus branch.
    const NU8_BRANCH_ID: u32 = 0x42E1_3092;

    fn header_bytes(fields: &[u32]) -> Vec<u8> {
        fields
            .iter()
            .flat_map(|field| field.to_le_bytes())
            .collect()
    }

    #[test]
    fn refusals_name_unknown_formats_and_branches_and_otherwise_malformed_bytes() {
        let classify =
            |bytes: &[u8]| DecodeError::from_transaction_refusal(bytes, "refused".to_owned());

        // An overwintered version 7 header with an unassigned version group.
        assert_eq!(
            classify(&header_bytes(&[0x8000_0007, 0x1234_5678, 0])),
            DecodeError::UnsupportedTransactionFormat {
                header: 0x8000_0007,
                version_group_id: 0x1234_5678,
                reason: "refused".to_owned(),
            }
        );
        // A version 5 header naming a retired NU7 draft branch ID.
        assert_eq!(
            classify(&header_bytes(&[0x8000_0005, 0x26A7_270A, 0x7719_0AD8])),
            DecodeError::UnknownConsensusBranch {
                branch_id: 0x7719_0AD8,
                reason: "refused".to_owned(),
            }
        );
        // A version 5 header with a known branch ID fails later in the body.
        assert_eq!(
            classify(&header_bytes(&[0x8000_0005, 0x26A7_270A, 0xC2D6_D0B4])),
            DecodeError::Malformed {
                reason: "refused".to_owned()
            }
        );
        // Pre-Overwinter version 0, a truncated header, and no bytes at all.
        for malformed in [header_bytes(&[0]), vec![0x05, 0x00], Vec::new()] {
            assert_eq!(
                classify(&malformed),
                DecodeError::Malformed {
                    reason: "refused".to_owned()
                }
            );
        }
        // An overwintered header that ends before its version group ID.
        assert_eq!(
            classify(&header_bytes(&[0x8000_0007])),
            DecodeError::Malformed {
                reason: "refused".to_owned()
            }
        );
    }

    #[test]
    fn an_unsupported_format_names_its_version_and_version_group() {
        let refusal = DecodeError::from_transaction_refusal(
            &header_bytes(&[0x8000_0007, 0xFFFF_FFF7, 0]),
            "Unknown transaction format".to_owned(),
        );
        assert_eq!(
            refusal.to_string(),
            "Unknown transaction format (transaction version 7, version group ID fffffff7)"
        );
    }

    #[test]
    fn only_unknown_branches_formats_and_bundles_name_a_newer_protocol() {
        let classify =
            |bytes: &[u8]| DecodeError::from_transaction_refusal(bytes, "refused".to_owned());

        assert_eq!(
            classify(&header_bytes(&[0x8000_0005, 0x26A7_270A, 0x7719_0AD8])).newer_protocol(),
            Some(NewerProtocol::ConsensusBranch {
                branch_id: 0x7719_0AD8
            })
        );
        assert_eq!(
            classify(&header_bytes(&[0x8000_0008, 0x1234_5678, 0])).newer_protocol(),
            Some(NewerProtocol::TransactionVersion {
                version: 8,
                version_group_id: 0x1234_5678,
            })
        );
        // Refuse the former Zakura placeholder, the ID from
        // zcash/librustzcash#2271, and an unassigned group ID.
        for version_group_id in [0xFFFF_FFF7, 0x6E75_5F38, 0x1234_5678] {
            assert_eq!(
                classify(&header_bytes(&[
                    0x8000_0007,
                    version_group_id,
                    NU8_BRANCH_ID
                ]))
                .newer_protocol(),
                Some(NewerProtocol::TransactionVersion {
                    version: 7,
                    version_group_id,
                }),
                "{version_group_id:#010x}"
            );
        }
        // A version 5 transaction under a version group no upgrade assigned
        // is malformed, not newer, and so is version 7 refused under the
        // version group this build decodes.
        for header in [
            [0x8000_0005, 0x1234_5678, 0],
            [0x8000_0007, 0x8787_A320, NU8_BRANCH_ID],
        ] {
            assert_eq!(
                classify(&header_bytes(&header)).newer_protocol(),
                None,
                "{header:#010x?}"
            );
        }
        // A known branch, NU8 included, refused later in the body.
        for refused in [
            header_bytes(&[0x8000_0005, 0x26A7_270A, 0xC2D6_D0B4]),
            header_bytes(&[0x8000_0005, 0x26A7_270A, NU8_BRANCH_ID]),
            header_bytes(&[0]),
            Vec::new(),
        ] {
            assert_eq!(classify(&refused).newer_protocol(), None);
        }
        assert_eq!(DecodeError::MissingCoinbase.newer_protocol(), None);
        let unregistered_bundle = DecodeError::UnsupportedBundleType {
            bundle_type: 0x55,
            reason: "refused".to_owned(),
        };
        let nonzero_variant = DecodeError::UnsupportedBundleVariant {
            bundle_type: 0,
            variant: 1,
            reason: "refused".to_owned(),
        };
        assert_eq!(
            unregistered_bundle.newer_protocol(),
            Some(NewerProtocol::BundleType { bundle_type: 0x55 })
        );
        assert_eq!(
            nonzero_variant.newer_protocol(),
            Some(NewerProtocol::BundleVariant {
                bundle_type: 0,
                variant: 1,
            })
        );
        assert_eq!(unregistered_bundle.to_string(), "refused (bundle type 85)");
        assert_eq!(
            nonzero_variant.to_string(),
            "refused (bundle type 0, variant 1)"
        );
    }

    #[test]
    fn an_undefined_post_quantum_pair_names_a_newer_protocol() {
        let undefined_scheme = DecodeError::UnsupportedPostQuantumScheme {
            format: 0,
            scheme: 2,
            reason: "refused".to_owned(),
        };
        assert_eq!(
            undefined_scheme.newer_protocol(),
            Some(NewerProtocol::PostQuantumScheme {
                format: 0,
                scheme: 2,
            })
        );
        assert_eq!(
            undefined_scheme.to_string(),
            "refused (post-quantum output format 0, scheme 2)"
        );
    }

    #[test]
    fn branches_admit_the_versions_their_upgrade_defines() {
        const OVERWINTER: u32 = 0x5BA8_1B19;
        const NU5: u32 = 0xC2D6_D0B4;
        const NU7: u32 = 0x7719_0AD9;
        for (branch_id, admitted) in [
            (OVERWINTER, &[3][..]),
            (NU5, &[4, 5]),
            (NU7, &[5, 6]),
            (NU8_BRANCH_ID, &[5, 6, 7]),
            (0xFFFF_FFFF, &[]),
        ] {
            for version in 1..=8 {
                assert_eq!(
                    admits_transaction_version(branch_id, version),
                    admitted.contains(&version),
                    "version {version} under {branch_id:#010x}"
                );
            }
        }
    }

    #[test]
    fn decodes_every_known_consensus_branch_and_no_other() {
        for known in [
            0,
            0x5BA8_1B19,
            0xC2D6_D0B4,
            0x37A5_165B,
            0x7719_0AD9,
            NU8_BRANCH_ID,
        ] {
            assert!(decodes_consensus_branch(known), "{known:#010x}");
        }
        for unknown in [0x7719_0AD8, 0xFFFF_FFFF, 1] {
            assert!(!decodes_consensus_branch(unknown), "{unknown:#010x}");
        }
    }
}
