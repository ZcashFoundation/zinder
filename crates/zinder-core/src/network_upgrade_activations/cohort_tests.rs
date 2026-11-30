use zcash_protocol::consensus::{MAIN_NETWORK, NetworkUpgrade, Parameters, TEST_NETWORK};

use super::{BlockHeight, Network, tests::zebra_table};

#[test]
fn zebra_fixture_heights_match_the_pinned_consensus_cohort()
-> Result<(), Box<dyn std::error::Error>> {
    let mainnet = zebra_table(Network::ZcashMainnet, true)?;
    let testnet = zebra_table(Network::ZcashTestnet, true)?;
    for (name, upgrade) in [
        ("NU6.3", NetworkUpgrade::Nu6_3),
        ("NU7", NetworkUpgrade::Nu7),
    ] {
        for (fixture, cohort_height) in [
            (&mainnet, MAIN_NETWORK.activation_height(upgrade)),
            (&testnet, TEST_NETWORK.activation_height(upgrade)),
        ] {
            let cohort_height = cohort_height.ok_or("upgrade is missing from zcash_protocol")?;
            assert_eq!(
                fixture.activation_height_by_name(name),
                Some(BlockHeight::new(u32::from(cohort_height))),
                "{:?} {name} fixture height differs from zcash_protocol",
                fixture.network(),
            );
        }
    }
    Ok(())
}
