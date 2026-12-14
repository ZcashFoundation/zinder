//! Supported test chains and the boundaries of the public Testnet sample.
use zakura_pir_publisher::transparent::filter::BlockHash;
use zinder_client::Network;

/// The public Testnet sample contains 10,000 blocks, including the two
/// mixed transactions pinned in the ingest fixtures.
pub const TESTNET_END: u64 = 1_844_506;
/// Display-order hash at the end of the Testnet sample.
pub const TESTNET_HASH: &str = "00078355748ccc6cd477e7375ffdb86de13021a41da60fc330a463d5da4a1a68";

/// The local follower and the fixed Testnet replay have distinct anchors.
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub enum Dataset {
    /// An isolated Regtest chain starting at genesis.
    #[default]
    Regtest,
    /// The fixed public Testnet range ending at [TESTNET_END].
    Testnet,
    /// The Testnet branch followed from a pinned parent before mixed script and post-quantum activity.
    LiveTestnet,
}

impl Dataset {
    pub(crate) fn network(self) -> Network {
        match self {
            Self::Regtest => Network::ZcashRegtest,
            Self::Testnet | Self::LiveTestnet => Network::ZcashTestnet,
        }
    }

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Regtest => "regtest",
            Self::Testnet | Self::LiveTestnet => "testnet",
        }
    }

    pub(crate) fn genesis(self) -> String {
        BlockHash::from_internal_bytes(self.network().genesis_hash().as_bytes()).to_display_hex()
    }

    /// First height for which this publication supplies transparent events.
    pub fn first(self) -> u64 {
        match self {
            Self::Regtest => crate::START,
            Self::Testnet => TESTNET_END - 9_999,
            Self::LiveTestnet => 4_724_000,
        }
    }

    /// Anchor preceding the compact blocks available to both readers.
    pub fn parent(self) -> (u64, &'static str) {
        match self {
            Self::Regtest => (0, crate::GENESIS),
            Self::LiveTestnet => (
                self.first() - 1,
                "00008ccac5d423c712867f7c0826ef3bf4c7a67544eb30a30f757b92587b78f4",
            ),
            Self::Testnet => (
                self.first() - 1,
                "000b9decf622eb68429a602c51a8b572a1781ecd165589dc21a8ca70b6816d46",
            ),
        }
    }

    /// Check the full identity of a history or display publication.
    pub fn accepts(self, name: &str, genesis: &str, start: u64) -> bool {
        name == self.name() && start == self.first() && genesis == self.genesis()
    }
}
