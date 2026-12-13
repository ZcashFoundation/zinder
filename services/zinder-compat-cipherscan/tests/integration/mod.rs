#![allow(
    missing_docs,
    reason = "Integration test names describe behavior through the release binary."
)]

mod cipherscan_canonical_end_to_end;
mod supply_through_wallet_query;
mod wallet_upgrade_hold;

#[path = "../../../zinder-explorer/tests/common/nu8_store.rs"]
mod nu8_store;
