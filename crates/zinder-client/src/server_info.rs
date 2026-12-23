//! Client-owned wallet endpoint metadata.

use std::num::NonZeroU32;

use zinder_core::{ArtifactSchemaVersion, Network};

use crate::{Capability, CapabilityDescriptor, DataCoveragePolicy};

/// Oldest native contract revision this client can safely consume.
///
/// Revision 1 is the first native contract, so every server that reports a
/// revision meets the floor. Raise this when a later revision becomes
/// required.
pub const MIN_SUPPORTED_CONTRACT_REVISION: u32 = 1;

/// Metadata of the node endpoint a query broadcasts transactions through.
///
/// The query starts without contacting its nodes and verifies each configured
/// endpoint on first contact. The descriptor describes the first verified
/// endpoint in broadcast preference order, so it can change when broadcasts
/// move to another endpoint. While no endpoint has passed verification, the
/// server reports it empty: no version and no capabilities. A query
/// configured without a node always reports it empty.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct NodeServerInfo {
    /// Node-reported semantic version, when available.
    pub version: Option<String>,
    /// Exact upstream-node capability strings.
    pub capabilities: Vec<String>,
}

impl NodeServerInfo {
    /// Creates a broadcast-node descriptor from an optional version and
    /// upstream capability list.
    #[must_use]
    pub fn new(version: Option<String>, capabilities: Vec<String>) -> Self {
        Self {
            version,
            capabilities,
        }
    }
}

/// Wallet endpoint identity, capability, and schema metadata.
///
/// This is a client-owned representation. Generated protobuf messages remain
/// private to the remote transport conversion.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct ServerInfo {
    /// Network served by the endpoint.
    pub network: Network,
    /// Stable service identifier, such as `zinder-query`.
    pub service_name: String,
    /// Service semantic version.
    pub service_version: String,
    /// Wallet capabilities, including unknown additive values.
    pub capabilities: Vec<Capability>,
    /// Monotonic native contract revision.
    pub contract_revision: u32,
    /// Full source commit embedded by the release build.
    pub build_git_commit: String,
    /// Canonical artifact schema version.
    pub schema_version: ArtifactSchemaVersion,
    /// Configured canonical reorg window depth in blocks.
    pub reorg_window_blocks: u32,
    /// Broadcast node metadata, empty until one of the endpoint's nodes
    /// passes first-contact verification. Read it on each `ServerInfo` call
    /// rather than caching the first answer.
    ///
    /// The release query always sets this field. Empty means a descriptor
    /// with no version and no capabilities, so check `capabilities.is_empty()`
    /// rather than `is_none()`; `None` means the server sent no descriptor.
    pub node: Option<NodeServerInfo>,
    /// Data classes the endpoint serves, or `None` when it advertises no
    /// policy. Endpoints with [`Capability::DataCoverage`] set it.
    pub data_coverage: Option<DataCoveragePolicy>,
}

impl CapabilityDescriptor for ServerInfo {
    fn has(&self, capability: &str) -> bool {
        self.capabilities
            .iter()
            .any(|advertised| advertised.as_str() == capability)
    }
}

impl ServerInfo {
    /// Creates a wallet endpoint descriptor initialized with identity metadata
    /// and the current protocol contract revision.
    #[must_use]
    pub fn new(
        network: Network,
        service_name: impl Into<String>,
        service_version: impl Into<String>,
    ) -> Self {
        Self {
            network,
            service_name: service_name.into(),
            service_version: service_version.into(),
            capabilities: Vec::new(),
            contract_revision: zinder_proto::CONTRACT_REVISION,
            build_git_commit: String::new(),
            schema_version: ArtifactSchemaVersion::new(1),
            reorg_window_blocks: 0,
            node: None,
            data_coverage: None,
        }
    }

    /// Returns the per-call native compact-block range limit.
    ///
    /// Wide-range endpoints return `None`. Requests still have to stay within
    /// retained history and at or below the visible tip.
    #[must_use]
    pub fn compact_block_range_limit(&self) -> Option<NonZeroU32> {
        (!self.supports(Capability::WideCompactBlockRange))
            .then_some(crate::BOUNDED_RANGE_MAX_BLOCKS)
    }
}
