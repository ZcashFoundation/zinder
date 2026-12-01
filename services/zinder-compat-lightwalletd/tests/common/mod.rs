pub(crate) mod nullifier_parity;
pub(crate) mod verified_node;

pub(crate) mod canonical_control;
pub(crate) use canonical_control::{MutableCanonicalControl, writer_status_for_fence};

pub(crate) mod wallet_handshake;

#[allow(
    dead_code,
    reason = "shared by integration and perf tests that serve canonical reads through light-wallet mode"
)]
pub(crate) fn light_wallet_adapter(
    slot: zinder_compat_lightwalletd::CanonicalReaderSlot,
) -> eyre::Result<
    zinder_compat_lightwalletd::LightwalletdGrpcAdapter<
        zinder_compat_lightwalletd::NodeBackedLightWallet,
    >,
> {
    use zinder_query::CanonicalReader as _;
    let network = slot.capture().chain_epoch().network;
    let node = zinder_source::ZebraJsonRpcSource::new(
        network,
        "http://127.0.0.1:9",
        zinder_source::NodeAuth::None,
        std::time::Duration::from_secs(1),
    )?;
    Ok(
        zinder_compat_lightwalletd::LightwalletdGrpcAdapter::for_light_wallet(
            slot,
            node,
            zinder_query::DEFAULT_TREE_STATE_REPLAY_WAIT,
            zinder_query::DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT,
            zinder_query::ForwardedReadLimit::default(),
        ),
    )
}
