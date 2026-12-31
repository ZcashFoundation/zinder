mod address_lock_hash;
mod call_deadline;
mod capability_coverage;
mod chain_event_resume;
mod error_reason_roundtrip;
#[cfg(feature = "history-proofs")]
mod history_proof;
mod public_vocabulary;
mod remote_chain_index;
mod remote_transport;
mod rustdoc_coverage;
mod transaction_bytes_preflight;
mod transaction_lookup;
mod wallet_scan;

/// Server info of a reader that serves visible-tip pins.
fn visible_tip_pin_server_info() -> zinder_proto::v1::chain::ServerInfoResponse {
    use zinder_proto::v1::chain;
    chain::ServerInfoResponse {
        info: Some(chain::IndexServerInfo {
            common: Some(zinder_proto::v1::ops::ServerInfo {
                network: zinder_core::wire::encode_zinder_native_chain_name(
                    zinder_client::Network::ZcashRegtest,
                )
                .to_owned(),
                contract_revision: zinder_proto::CONTRACT_REVISION,
                capabilities: vec![
                    zinder_proto::capabilities::CHAIN_READ_VISIBLE_TIP_PIN_V1.to_owned(),
                ],
                ..Default::default()
            }),
            ..Default::default()
        }),
    }
}
