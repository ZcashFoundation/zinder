//! The client parses transparent address text into the lock hash the server
//! derives from the same text.

use eyre::eyre;
use zinder_client::{Network, TransparentLockHash};
use zinder_source::parse_transparent_receiver;
use zinder_testkit::{Nu8ChainState, Nu8RegtestChain};

#[test]
fn every_fixture_address_hashes_as_the_server_parses_it() -> eyre::Result<()> {
    let chain = Nu8RegtestChain::load()?;
    let capture = chain.address_capture(Nu8ChainState::Final)?;
    let mut post_quantum = 0_usize;
    for text in capture.answers.keys() {
        let receiver = parse_transparent_receiver(text, Network::ZcashRegtest)?;
        post_quantum += usize::from(receiver.is_post_quantum());
        assert_eq!(
            TransparentLockHash::of_address(text, Network::ZcashRegtest)?,
            receiver.lock_hash(),
            "{text}"
        );
    }
    if post_quantum == 0 || post_quantum == capture.answers.len() {
        return Err(eyre!(
            "the fixture must hold script and post-quantum addresses"
        ));
    }
    Ok(())
}
