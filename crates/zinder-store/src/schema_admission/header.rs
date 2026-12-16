//! The frozen store header and its byte codec.

use serde::Serialize;
use thiserror::Error;
use zinder_core::Network;

/// A store or migration schema number. Zero is never a valid schema.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct SchemaVersion(u16);

impl SchemaVersion {
    /// The first schema of every 1.x store.
    pub const BASELINE: Self = Self(1);

    /// Returns the schema, or `None` for zero.
    #[must_use]
    pub const fn new(schema: u16) -> Option<Self> {
        if schema == 0 {
            None
        } else {
            Some(Self(schema))
        }
    }

    /// Returns the schema number.
    #[must_use]
    pub const fn get(self) -> u16 {
        self.0
    }
}

impl std::fmt::Display for SchemaVersion {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

/// The lineage a store header names. Names are stable across releases.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum StoreIdentity {
    /// The canonical chain store, on either engine.
    Canonical,
    /// The wallet projection store.
    Wallet,
    /// The Explorer materialized-view container.
    MaterializedViews,
}

impl StoreIdentity {
    /// Returns the stable persisted name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Canonical => "canonical",
            Self::Wallet => "wallet",
            Self::MaterializedViews => "materialized-views",
        }
    }

    fn from_name(name: &[u8]) -> Option<Self> {
        [Self::Canonical, Self::Wallet, Self::MaterializedViews]
            .into_iter()
            .find(|identity| identity.as_str().as_bytes() == name)
    }

    /// Whether the store's writer rebuilds it from other stores instead of
    /// migrating it in place.
    pub(super) const fn is_derived(self) -> bool {
        match self {
            Self::Canonical => false,
            Self::Wallet | Self::MaterializedViews => true,
        }
    }
}

/// Why a header record cannot be read. Each defect makes the store unusable
/// without changing it.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq, Serialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
#[non_exhaustive]
pub enum HeaderDefect {
    /// No header exists, but the store holds metadata that only a 1.x store
    /// writes, such as a migration journal. The store is incomplete or
    /// damaged rather than pre-baseline, whatever earlier layout it also
    /// resembles.
    #[error("store header is missing beside 1.x store metadata")]
    MissingHeader,
    /// The record does not start with [`STORE_HEADER_MAGIC`].
    #[error("store header magic is missing")]
    MissingMagic,
    /// The record is shorter or longer than its identity length implies.
    #[error("store header length {found} does not match its frozen shape")]
    Length {
        /// Bytes found.
        found: usize,
    },
    /// The identity is empty.
    #[error("store header has no identity")]
    MissingIdentity,
    /// The identity names no known store lineage.
    #[error("store header identity is not a known store lineage")]
    UnknownIdentity,
    /// The network is absent or not a known network.
    #[error("store header network is not a known network")]
    UnknownNetwork,
    /// The schema is zero or outside the 16-bit range.
    #[error("store header schema {schema} is invalid")]
    InvalidSchema {
        /// The recorded schema.
        schema: i64,
    },
    /// The compatibility floor is zero, outside the 16-bit range, or above
    /// the schema.
    #[error("store header compatibility floor {compat_floor} is invalid")]
    InvalidCompatFloor {
        /// The recorded floor.
        compat_floor: i64,
    },
}

/// Leading bytes of every encoded header. Stores written before the 1.0
/// baseline never carry them, so an older store that also recorded schema 1
/// cannot be mistaken for a baseline store.
pub const STORE_HEADER_MAGIC: [u8; 8] = *b"ZNDRSTHD";

/// The frozen record every store carries. Its shape never changes: the
/// identity, the network, the store's schema (S), and the oldest binary schema
/// that can still use it (the compatibility floor, F).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct StoreHeader {
    identity: StoreIdentity,
    #[serde(serialize_with = "serialize_network")]
    network: Network,
    schema: SchemaVersion,
    compat_floor: SchemaVersion,
}

impl StoreHeader {
    /// Builds a header, or `None` when the floor exceeds the schema.
    #[must_use]
    pub fn new(
        identity: StoreIdentity,
        network: Network,
        schema: SchemaVersion,
        compat_floor: SchemaVersion,
    ) -> Option<Self> {
        (compat_floor <= schema).then_some(Self {
            identity,
            network,
            schema,
            compat_floor,
        })
    }

    /// Builds a header whose floor the caller already checked against its
    /// schema.
    pub(super) const fn trusted(
        identity: StoreIdentity,
        network: Network,
        schema: SchemaVersion,
        compat_floor: SchemaVersion,
    ) -> Self {
        Self {
            identity,
            network,
            schema,
            compat_floor,
        }
    }

    /// Validates a PostgreSQL 1.x header row: the identity and network as
    /// `TEXT`, the network in its Zinder-native chain name, and
    /// `schema_version` and `compat_floor` as `INT4`.
    ///
    /// Every 1.x PostgreSQL store, canonical or derived, keeps this row in
    /// its own single-row header table. The schema owner writes it when it
    /// provisions the schema and changes S and F only in an upgrade step;
    /// it is immutable to every runtime role. It is separate from the
    /// writer's control records. The 0.x schemas have
    /// no such row: they record the network only in writer control records
    /// (`store_metadata.network` as text in the canonical schema,
    /// `wallet_control.network_id` as `INT4` in the wallet schema), which
    /// this function never reads, so a 0.x store is
    /// [`PreBaseline`](super::StoreContents::PreBaseline).
    ///
    /// # Errors
    ///
    /// Returns the first [`HeaderDefect`] in identity, network, schema, floor
    /// order.
    pub fn from_postgres_row(
        identity: &str,
        network: &str,
        schema_version: i32,
        compat_floor: i32,
    ) -> Result<Self, HeaderDefect> {
        let network = zinder_core::wire::decode_zinder_native_chain_name(network).ok();
        Self::from_parts(
            identity.as_bytes(),
            network,
            i64::from(schema_version),
            i64::from(compat_floor),
        )
    }

    fn from_parts(
        identity: &[u8],
        network: Option<Network>,
        schema: i64,
        compat_floor: i64,
    ) -> Result<Self, HeaderDefect> {
        if identity.is_empty() {
            return Err(HeaderDefect::MissingIdentity);
        }
        let identity = StoreIdentity::from_name(identity).ok_or(HeaderDefect::UnknownIdentity)?;
        let network = network.ok_or(HeaderDefect::UnknownNetwork)?;
        let schema_version = u16::try_from(schema)
            .ok()
            .and_then(SchemaVersion::new)
            .ok_or(HeaderDefect::InvalidSchema { schema })?;
        let floor = u16::try_from(compat_floor)
            .ok()
            .and_then(SchemaVersion::new)
            .ok_or(HeaderDefect::InvalidCompatFloor { compat_floor })?;
        Self::new(identity, network, schema_version, floor)
            .ok_or(HeaderDefect::InvalidCompatFloor { compat_floor })
    }

    /// Encodes the frozen byte shape: [`STORE_HEADER_MAGIC`], a one-byte
    /// identity length, the identity, the network identifier as a big-endian
    /// u32, then the schema and floor as big-endian u16s.
    #[must_use]
    pub fn encode(self) -> Vec<u8> {
        let identity = self.identity.as_str().as_bytes();
        let mut encoded = Vec::with_capacity(STORE_HEADER_MAGIC.len() + 1 + identity.len() + 8);
        encoded.extend_from_slice(&STORE_HEADER_MAGIC);
        // Identity names are short ASCII constants, so the length fits a byte.
        encoded.push(u8::try_from(identity.len()).unwrap_or(u8::MAX));
        encoded.extend_from_slice(identity);
        encoded.extend_from_slice(&self.network.id().to_be_bytes());
        encoded.extend_from_slice(&self.schema.get().to_be_bytes());
        encoded.extend_from_slice(&self.compat_floor.get().to_be_bytes());
        encoded
    }

    /// Decodes the frozen byte shape exactly; trailing bytes are a defect.
    ///
    /// # Errors
    ///
    /// Returns a [`HeaderDefect`] for any record that is not a complete,
    /// valid header.
    pub fn decode(encoded: &[u8]) -> Result<Self, HeaderDefect> {
        let length = HeaderDefect::Length {
            found: encoded.len(),
        };
        let Some(rest) = encoded.strip_prefix(&STORE_HEADER_MAGIC) else {
            return Err(HeaderDefect::MissingMagic);
        };
        let (&identity_length, rest) = rest.split_first().ok_or(length)?;
        let identity_length = usize::from(identity_length);
        if rest.len() != identity_length + 8 {
            return Err(length);
        }
        let (identity, fields) = rest.split_at(identity_length);
        let [n0, n1, n2, n3, s0, s1, f0, f1] = fields else {
            return Err(length);
        };
        Self::from_parts(
            identity,
            Network::from_id(u32::from_be_bytes([*n0, *n1, *n2, *n3])),
            i64::from(u16::from_be_bytes([*s0, *s1])),
            i64::from(u16::from_be_bytes([*f0, *f1])),
        )
    }

    /// Returns the store lineage.
    #[must_use]
    pub const fn identity(self) -> StoreIdentity {
        self.identity
    }

    /// Returns the store's network.
    #[must_use]
    pub const fn network(self) -> Network {
        self.network
    }

    /// Returns the store's schema (S).
    #[must_use]
    pub const fn schema(self) -> SchemaVersion {
        self.schema
    }

    /// Returns the oldest binary schema that can use the store (F).
    #[must_use]
    pub const fn compat_floor(self) -> SchemaVersion {
        self.compat_floor
    }

    /// Whether a binary built for `binary_schema` can use the store:
    /// `F <= B <= S`.
    pub(super) fn admits(self, binary_schema: SchemaVersion) -> bool {
        self.compat_floor <= binary_schema && binary_schema <= self.schema
    }
}

#[allow(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde passes serialized fields by reference"
)]
pub(super) fn serialize_network<S: serde::Serializer>(
    network: &Network,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(zinder_core::wire::encode_zinder_native_chain_name(*network))
}
