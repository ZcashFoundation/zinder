//! A recorded Mainnet proof and tree state served over loopback. Only the
//! view changes. The test can expire it between the proof and state reads.
use prost::Message as _;
use std::{
    convert::Infallible,
    future::{Ready, ready},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
};
use tonic::{
    Request, Response, Status,
    body::Body,
    codegen::{BoxFuture, Service, http},
    server::{NamedService, UnaryService},
};
use zinder_client::Network;
use zinder_core::wire::encode_zinder_native_chain_name;
use zinder_proto::{
    capabilities, status_for_reason,
    v1::{chain, ops},
};

pub(super) const LEAF: u32 = 1_687_103;
pub(super) const ACTIVATION: u32 = LEAF + 1;
const ACTIVATION_HASH: &str = "0000000000d723156d9b65ffcf4984da7a19675ed7e2f06d9e5d5188af087bf8";
pub(super) const LEAF_HASH: &str =
    "000000000162bdf56998ca7703adad22cdce21252f6354c077e82ccf434e761f";
pub(super) const HEIGHT: u32 = 1_687_120;
pub(super) const HASH: &str = "0000000000cfe1f0e40f455a959238fa0d067f0105abe278fb6c6fe69edf0576";

#[derive(Default)]
pub(super) struct Calls {
    pub(super) tips: AtomicUsize,
    pub(super) proofs: AtomicUsize,
    pub(super) states: AtomicUsize,
    pub(super) pinned_proofs: AtomicUsize,
    /// Calls to any RPC this replay does not serve.
    pub(super) others: AtomicUsize,
}

#[derive(Clone, Default)]
pub(super) struct Replay {
    pub(super) calls: Arc<Calls>,
    pub(super) expires: usize,
    pub(super) expires_after: usize,
    pub(super) change_time: bool,
    pub(super) omit_state: bool,
    pub(super) node_version: Option<u32>,
}

impl Replay {
    fn tip(&self) -> chain::BlockTip {
        let rotated =
            self.expires > 0 && self.calls.states.load(Ordering::SeqCst) > self.expires_after;
        // A later synthetic view is a routing pin only. The independently
        // trusted header at HEIGHT stays the same across the retry.
        if rotated {
            chain::BlockTip {
                height: HEIGHT + 1,
                hash: "21".repeat(32),
            }
        } else {
            chain::BlockTip {
                height: HEIGHT,
                hash: HASH.to_owned(),
            }
        }
    }

    fn view(&self) -> chain::ChainView {
        let tip = self.tip();
        chain::ChainView {
            chain_epoch: Some(chain::ChainEpoch {
                chain_epoch_id: u64::from(tip.height),
                network_name: encode_zinder_native_chain_name(Network::ZcashMainnet).to_owned(),
                artifact_schema_version: 1,
                visible_tip: Some(tip),
                settled_tip: Some(chain::BlockTip {
                    height: LEAF,
                    hash: LEAF_HASH.to_owned(),
                }),
                ..Default::default()
            }),
            ..Default::default()
        }
    }
}

impl NamedService for Replay {
    const NAME: &'static str = chain::chain_index_server::SERVICE_NAME;
}

impl Service<http::Request<Body>> for Replay {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let replay = self.clone();
        Box::pin(async move {
            use tonic::server::Grpc;
            use tonic_prost::ProstCodec;
            Ok(match request.uri().path() {
                "/zinder.v1.chain.ChainIndex/ServerInfo" => {
                    Grpc::new(ProstCodec::<
                        chain::ServerInfoResponse,
                        chain::ServerInfoRequest,
                    >::default())
                    .unary(replay, request)
                    .await
                }
                "/zinder.v1.chain.ChainIndex/VisibleTipBlock" => {
                    Grpc::new(ProstCodec::<
                        chain::VisibleTipBlockResponse,
                        chain::VisibleTipBlockRequest,
                    >::default())
                    .unary(replay, request)
                    .await
                }
                "/zinder.v1.chain.ChainIndex/HistoryProof" => {
                    Grpc::new(ProstCodec::<
                        chain::HistoryProofResponse,
                        chain::HistoryProofRequest,
                    >::default())
                    .unary(replay, request)
                    .await
                }
                "/zinder.v1.chain.ChainIndex/TreeStateAtHeight" => {
                    Grpc::new(ProstCodec::<
                        chain::TreeStateResponse,
                        chain::TreeStateAtHeightRequest,
                    >::default())
                    .unary(replay, request)
                    .await
                }
                _ => {
                    replay.calls.others.fetch_add(1, Ordering::SeqCst);
                    Status::unimplemented("unexpected RPC").into_http()
                }
            })
        })
    }
}

impl UnaryService<chain::ServerInfoRequest> for Replay {
    type Response = chain::ServerInfoResponse;
    type Future = Ready<Result<Response<Self::Response>, Status>>;

    fn call(&mut self, _: Request<chain::ServerInfoRequest>) -> Self::Future {
        let mut supported = vec![
            capabilities::CHAIN_READ_VISIBLE_TIP_BLOCK_V1.to_owned(),
            capabilities::CHAIN_READ_HISTORY_PROOF_V1.to_owned(),
            capabilities::CHAIN_READ_VISIBLE_TIP_PIN_V1.to_owned(),
            capabilities::CHAIN_READ_COMPACT_BLOCK_RANGE_V1.to_owned(),
            capabilities::CHAIN_READ_COMPACT_BLOCK_WITNESSES_V1.to_owned(),
        ];
        if !self.omit_state {
            supported.push(capabilities::CHAIN_READ_TREE_STATE_AT_HEIGHT_V1.to_owned());
        }
        ready(Ok(Response::new(chain::ServerInfoResponse {
            info: Some(chain::IndexServerInfo {
                common: Some(ops::ServerInfo {
                    network: encode_zinder_native_chain_name(Network::ZcashMainnet).to_owned(),
                    contract_revision: zinder_proto::CONTRACT_REVISION,
                    capabilities: supported,
                    ..Default::default()
                }),
                schema_version: 1,
                ..Default::default()
            }),
        })))
    }
}

impl UnaryService<chain::VisibleTipBlockRequest> for Replay {
    type Response = chain::VisibleTipBlockResponse;
    type Future = Ready<Result<Response<Self::Response>, Status>>;

    fn call(&mut self, _: Request<chain::VisibleTipBlockRequest>) -> Self::Future {
        self.calls.tips.fetch_add(1, Ordering::SeqCst);
        let tip = self.tip();
        ready(Ok(Response::new(chain::VisibleTipBlockResponse {
            chain_view: Some(self.view()),
            visible_tip_block: Some(chain::BlockId {
                height: tip.height,
                block_hash: tip.hash,
            }),
        })))
    }
}

impl UnaryService<chain::HistoryProofRequest> for Replay {
    type Response = chain::HistoryProofResponse;
    type Future = Ready<Result<Response<Self::Response>, Status>>;

    fn call(&mut self, request: Request<chain::HistoryProofRequest>) -> Self::Future {
        let request = request.into_inner();
        self.calls.proofs.fetch_add(1, Ordering::SeqCst);
        if !matches!(
            request.leaf_heights.as_slice(),
            [LEAF] | [ACTIVATION, LEAF] | [LEAF, ACTIVATION]
        ) || request.at_epoch_id.is_some()
        {
            return ready(Err(Status::invalid_argument("unexpected height or epoch")));
        }
        if request.at_visible_tip.is_some() {
            self.calls.pinned_proofs.fetch_add(1, Ordering::SeqCst);
            if request.at_visible_tip != Some(self.tip()) {
                return ready(Err(Status::invalid_argument("unexpected proof pin")));
            }
        }
        if !request
            .anchor
            .is_some_and(|id| id.height == HEIGHT && id.block_hash == HASH)
        {
            return ready(Err(status_for_reason(
                ops::ErrorReason::HistoryAnchorUnavailable,
                "unknown anchor",
            )));
        }
        let bytes = include_bytes!("../../fixtures/history-proof/mainnet-birthday.bin");
        ready(
            chain::HistoryProofResponse::decode(&bytes[..])
                .map(|mut proof| {
                    proof.chain_view = Some(self.view());
                    if let (Some(version), Some(section)) =
                        (self.node_version, proof.epochs.last_mut())
                    {
                        section.node_version = version;
                    }
                    Response::new(proof)
                })
                .map_err(|error| Status::internal(error.to_string())),
        )
    }
}

impl UnaryService<chain::TreeStateAtHeightRequest> for Replay {
    type Response = chain::TreeStateResponse;
    type Future = Ready<Result<Response<Self::Response>, Status>>;

    fn call(&mut self, request: Request<chain::TreeStateAtHeightRequest>) -> Self::Future {
        let request = request.into_inner();
        let view = self.view();
        if request.at_visible_tip
            != view
                .chain_epoch
                .as_ref()
                .and_then(|epoch| epoch.visible_tip.clone())
            || !matches!(request.height, LEAF | ACTIVATION)
            || request.at_epoch_id.is_some()
        {
            return ready(Err(Status::invalid_argument(
                "unexpected state height or pin",
            )));
        }
        let read = self.calls.states.fetch_add(1, Ordering::SeqCst);
        let attempt_len = self.expires_after + 1;
        if read / attempt_len < self.expires && read % attempt_len == self.expires_after {
            return ready(Err(status_for_reason(
                ops::ErrorReason::ChainEpochPinUnavailable,
                "view retired",
            )));
        }
        let (hash, time, payload): (&str, u32, &[u8]) = if request.height == LEAF {
            (
                LEAF_HASH,
                1_654_019_287,
                include_bytes!("../../fixtures/history-proof/mainnet-birthday.json"),
            )
        } else {
            (
                ACTIVATION_HASH,
                1_654_019_405,
                include_bytes!("../../fixtures/history-proof/mainnet-nu5-activation.json"),
            )
        };
        ready(Ok(Response::new(chain::TreeStateResponse {
            chain_view: Some(view),
            height: request.height,
            block_hash: hash.to_owned(),
            payload_bytes: payload.to_vec(),
            block_time_seconds: Some(time + u32::from(self.change_time && request.height == LEAF)),
        })))
    }
}
