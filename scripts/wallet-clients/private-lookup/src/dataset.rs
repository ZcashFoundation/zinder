//! Network and coverage shared by both private datasets.
use zakura_pir_publisher::transparent::filter::BlockHash;
use zinder_client::Network;

/// Chain data used to construct and validate history and display maps.
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub enum Dataset {
    /// An isolated Regtest chain starting at genesis.
    #[default]
    Regtest,
}

impl Dataset {
    pub(crate) fn network(self) -> Network {
        Network::ZcashRegtest
    }

    pub(crate) fn name(self) -> &'static str {
        "regtest"
    }

    pub(crate) fn genesis(self) -> String {
        BlockHash::from_internal_bytes(self.network().genesis_hash().as_bytes()).to_display_hex()
    }

    /// First height for which this publication supplies transparent events.
    pub fn first(self) -> u64 {
        crate::START
    }

    /// Anchor preceding the compact blocks available to both readers.
    pub fn parent(self) -> (u64, &'static str) {
        (0, crate::GENESIS)
    }

    /// Check the full identity of a history or display publication.
    pub fn accepts(self, name: &str, genesis: &str, start: u64) -> bool {
        name == self.name() && start == self.first() && genesis == self.genesis()
    }
}
