//! Zinder protocol ownership boundary.
//!
//! Service protocol schemas and generated modules live here so service crates
//! do not hand-write protocol-shaped payload structs.

use std::num::NonZeroU32;

pub mod capabilities;
mod encoded_block_range;
pub mod error_policy;
pub mod wire;
pub use capabilities::{
    AdvertisePolicy, CAPABILITIES, Capability, CapabilityDescriptor, CapabilitySpec,
    CapabilitySurface, ExplorerReadiness, always_on_capability_strings, capabilities_for_surface,
};
pub use error_policy::{BoundaryError, RetryDisposition, ZINDER_ERROR_DOMAIN};
#[cfg(feature = "grpc")]
pub use error_policy::{
    ReasonPolicy, reason_policy, status_for_reason, status_with_reason,
    status_with_reason_and_metadata,
};

/// Wire-contract revision advertised in every `ops.ServerInfo` response.
///
/// Monotonically increasing marker, incremented whenever the semantics of an
/// existing wire surface are revised in place. Consumers require the minimum
/// revision they implement and may accept newer revisions when the server's
/// advertised capabilities satisfy their requirements.
pub const CONTRACT_REVISION: u32 = 22;

pub use zinder_core::history::{MAX_HISTORY_PROOF_HEADERS, MAX_HISTORY_PROOF_LEAVES};
/// Maximum number of encoded nodes, counting repeated nodes on shared paths.
pub const MAX_HISTORY_PROOF_NODES: usize = 512;
/// Maximum encoded size of a native history proof response.
pub const MAX_HISTORY_PROOF_RESPONSE_BYTES: usize = 256 * 1024;

/// Maximum inclusive span of one compact witness page.
pub const MAX_COMPACT_WITNESS_PAGE_BLOCKS: u32 = 128;
/// Maximum encoded size of a page, including its chain view.
pub const MAX_COMPACT_WITNESS_PAGE_BYTES: usize = 7 * 512 * 1024;

/// Whether the inclusive range fits a single compact witness request.
#[must_use]
pub const fn valid_compact_witness_range(range: zinder_core::BlockHeightRange) -> bool {
    let start = range.start.value();
    let end = range.end.value();
    start > 0 && end >= start && end - start < MAX_COMPACT_WITNESS_PAGE_BLOCKS
}

/// Most heights one bounded `ChainIndex` range request may name.
///
/// From [`CONTRACT_REVISION`] 17, `CompactNullifiersInRange` and
/// `FullBlocksInRange` are always bounded, and `CompactBlocksInRange` is
/// bounded only on a server that does not advertise
/// [`capabilities::CHAIN_READ_WIDE_COMPACT_BLOCK_RANGE_V1`]. Earlier
/// revisions bound every native range method. A bounded server refuses a wider
/// range with `BLOCK_RANGE_TOO_LARGE`.
pub const BOUNDED_RANGE_MAX_BLOCKS: NonZeroU32 = NonZeroU32::MIN.saturating_add(999);

/// Byte limit for an encoded Explorer transaction detail, including spend records.
///
/// An output takes at least nine serialized transaction bytes. Its detail
/// can add up to 256 bytes of encoding and spend coordinates besides the
/// script itself. The remaining budget covers the raw transaction, copied
/// scripts, and metadata.
pub const MAX_EXPLORER_TRANSACTION_DETAIL_RESPONSE_BYTES: usize =
    32 * zinder_core::MAX_RAW_TRANSACTION_BYTES;

/// Milliseconds an ingest-control caller can wait for `MempoolEvents` response
/// headers. Unlike a gRPC deadline, this budget ends once the stream opens.
pub const MEMPOOL_EVENTS_OPEN_TIMEOUT_MS_HEADER: &str = "x-zinder-mempool-events-open-timeout-ms";

/// Encoded descriptor set for native Zinder v1 protobuf services.
///
/// Wire it into `tonic_reflection::server::Builder::configure().register_encoded_file_descriptor_set(...)`
/// to expose `grpc.reflection.v1.ServerReflection` on the native query server.
pub const ZINDER_V1_FILE_DESCRIPTOR_SET: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/generated/zinder_v1_descriptor.bin"
));

/// Encoded descriptor set for the vendored lightwalletd compatibility schemas.
pub const LIGHTWALLETD_COMPAT_FILE_DESCRIPTOR_SET: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/generated/lightwalletd_compat_descriptor.bin"
));

/// Encoded descriptor set for Darkside test control and its wallet message imports.
pub const DARKSIDE_FILE_DESCRIPTOR_SET: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/generated/darkside_descriptor.bin"
));

/// Native Zinder protocol modules.
pub mod v1 {
    /// Private ingest control-plane protocol messages.
    pub mod ingest {
        #![allow(
            clippy::allow_attributes_without_reason,
            clippy::default_trait_access,
            clippy::derive_partial_eq_without_eq,
            clippy::disallowed_names,
            clippy::doc_markdown,
            clippy::missing_fields_in_debug,
            clippy::must_use_candidate,
            clippy::too_long_first_doc_paragraph,
            clippy::too_many_lines,
            missing_docs,
            reason = "Generated protobuf code mirrors owned schemas."
        )]

        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/generated/zinder.v1.ingest.rs"
        ));
    }

    /// Operations-plane protocol messages (readiness, error vocabulary,
    /// shared ServerInfo) consumed by the ops endpoint and any future
    /// orchestrator-facing gRPC surface.
    pub mod ops {
        #![allow(
            clippy::allow_attributes_without_reason,
            clippy::default_trait_access,
            clippy::derive_partial_eq_without_eq,
            clippy::disallowed_names,
            clippy::doc_markdown,
            clippy::missing_fields_in_debug,
            clippy::must_use_candidate,
            clippy::too_long_first_doc_paragraph,
            clippy::too_many_lines,
            missing_docs,
            reason = "Generated protobuf code mirrors owned schemas."
        )]

        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/generated/zinder.v1.ops.rs"
        ));
    }

    /// Explorer-shaped read protocol messages served by zinder-explorer.
    pub mod explorer {
        #![allow(
            clippy::allow_attributes_without_reason,
            clippy::default_trait_access,
            clippy::derive_partial_eq_without_eq,
            clippy::disallowed_names,
            clippy::doc_markdown,
            clippy::missing_fields_in_debug,
            clippy::must_use_candidate,
            clippy::too_many_lines,
            missing_docs,
            reason = "Generated protobuf code mirrors owned schemas."
        )]

        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/generated/zinder.v1.explorer.rs"
        ));
    }

    /// Native chain protocol: the `ChainIndex` service and the chain, block,
    /// transaction, tree-state, event, and mempool messages it shares with
    /// every other native service.
    pub mod chain {
        #![allow(
            clippy::allow_attributes_without_reason,
            clippy::default_trait_access,
            clippy::derive_partial_eq_without_eq,
            clippy::disallowed_names,
            clippy::doc_markdown,
            clippy::large_enum_variant,
            clippy::missing_fields_in_debug,
            clippy::must_use_candidate,
            clippy::too_many_lines,
            missing_docs,
            reason = "Generated protobuf code mirrors owned schemas."
        )]

        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/generated/zinder.v1.chain.rs"
        ));
    }

    /// Native wallet projection protocol: the `WalletIndex` service and its
    /// transparent-address and outpoint messages.
    pub mod wallet {
        #![allow(
            clippy::allow_attributes_without_reason,
            clippy::default_trait_access,
            clippy::derive_partial_eq_without_eq,
            clippy::disallowed_names,
            clippy::doc_markdown,
            clippy::large_enum_variant,
            clippy::missing_fields_in_debug,
            clippy::must_use_candidate,
            clippy::too_many_lines,
            missing_docs,
            reason = "Generated protobuf code mirrors owned schemas."
        )]

        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/generated/zinder.v1.wallet.rs"
        ));
    }
}

/// Compatibility protocol modules kept separate from native Zinder contracts.
pub mod compat {
    /// Vendored lightwalletd-compatible protocol messages.
    pub mod lightwalletd {
        #![allow(
            clippy::allow_attributes_without_reason,
            clippy::default_trait_access,
            clippy::derive_partial_eq_without_eq,
            clippy::doc_markdown,
            clippy::doc_overindented_list_items,
            clippy::disallowed_names,
            clippy::must_use_candidate,
            clippy::too_many_lines,
            clippy::too_long_first_doc_paragraph,
            missing_docs,
            reason = "Generated protobuf code mirrors vendored schemas."
        )]

        pub use crate::encoded_block_range::{
            BoundedChunkRetention, EncodedBlock, EncodedBlockBatcher, EncodedBlockFrame,
            InvalidEncodedBlock,
        };
        #[cfg(feature = "grpc")]
        pub use crate::encoded_block_range::{
            EncodedBlockFrameStream, EncodedBlockRange, EncodedBlockRangeNullifiers,
            EncodedBlockRangeStream, EncodedUnaryBlocks,
        };

        /// Upstream `lightwallet-protocol` commit served by this compatibility pin.
        pub const LIGHTWALLETD_PROTOCOL_COMMIT: &str = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/generated/lightwalletd_protocol_commit.txt"
        ));

        /// Upstream `lightwallet-protocol` release tag that
        /// [`LIGHTWALLETD_PROTOCOL_COMMIT`] points to, such as `v0.7.0`.
        ///
        /// `LightdInfo.lightwalletProtocolVersion` carries this tag, as
        /// lightwalletd does, because wallets parse that field as
        /// `vMAJOR.MINOR.PATCH` to decide which protocol features they may use.
        pub const LIGHTWALLETD_PROTOCOL_VERSION: &str = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/generated/lightwalletd_protocol_version.txt"
        ));

        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/generated/cash.z.wallet.sdk.rpc.rs"
        ));
    }
}

/// Vendored upstream protocol modules consumed by Zinder source adapters.
pub mod external {
    /// Vendored Zebra indexer client protocol.
    ///
    /// The mempool change stream and chain-tip notification stream from a
    /// Zebra deployment built with `--features indexer`. Zinder consumes
    /// these as a client; the adapter implementation lives in
    /// `zinder-source`.
    pub mod zebra_indexer_rpc {
        #![allow(
            clippy::allow_attributes_without_reason,
            clippy::default_trait_access,
            clippy::derive_partial_eq_without_eq,
            clippy::doc_markdown,
            clippy::disallowed_names,
            clippy::must_use_candidate,
            clippy::too_many_lines,
            missing_docs,
            reason = "Generated protobuf code mirrors vendored schemas."
        )]

        /// Upstream Zebra commit served by this vendored proto pin.
        pub const ZEBRA_INDEXER_PROTOCOL_COMMIT: &str = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/generated/zebra_indexer_protocol_commit.txt"
        ));

        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/generated/zebra.indexer.rpc.rs"
        ));
    }
}
