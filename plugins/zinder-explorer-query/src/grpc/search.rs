//! `ExplorerQuery.Search` handler.
//!
//! Routes a raw user input string through the pure-input classifier in
//! [`zinder_core::explorer_search`], confirms non-shielded candidates
//! against the upstream wallet plane, and wraps the typed candidates in
//! the cross-cutting [`ExplorerFreshness`] envelope per
//! [ADR-0019](../../../docs/adrs/0019-explorer-plane.md).
//!
//! The handler enforces the privacy invariant from
//! [ADR-0019](../../../docs/adrs/0019-explorer-plane.md):
//! shielded receivers, viewing keys, and shielded receivers inside a
//! unified address never reach a `ChainIndex` call. The wallet client
//! is only consulted to disambiguate `HashCandidate` arms and confirm
//! `Block { height }` candidates against the live tip.

use tonic::{Request, Response, Status};
use zinder_core::Network;
use zinder_core::explorer_reasons::{
    SHIELDED_RECEIVER_IN_UNIFIED, SHIELDED_RECEIVER_MAINNET_NO_HISTORY,
    SHIELDED_RECEIVER_TESTNET_NO_HISTORY, TEX_TRANSPARENT_SOURCE_ONLY,
    UNIFIED_ADDRESS_NO_TRANSPARENT_RECEIVER, UNIFIED_RECEIVER_UNKNOWN_TYPECODE,
    VIEWING_KEY_NEVER_INDEXED,
};
use zinder_core::explorer_search::{
    SearchClassification, ShieldedReceiverKind, TexAddressClassification,
    TransparentAddressClassification, UnifiedAddressClassification,
    UnifiedAddressReceiverClassification, classify_search_input,
};
use zinder_core::wire::{encode_transparent_lock_hash, encode_zinder_native_chain_name};
use zinder_proto::capabilities::EXPLORER_SEARCH_V1;
use zinder_proto::v1::chain::{self, chain_index_client::ChainIndexClient};
use zinder_proto::v1::chain::{BlockSelector, block_selector, transaction_location};
use zinder_proto::v1::explorer::{
    BlockMatch, ExplorerFreshness, NotPubliclyIndexable, NotPubliclyIndexableReason,
    SearchCandidate, SearchRequest, SearchResponse, ShieldedAddressMatch, TexAddressMatch,
    TransactionMatch, TransparentAddressMatch, UnclassifiedMatch, UnifiedAddressMatch,
    UnifiedAddressReceiver, UnifiedAddressReceiverKind, ViewingKeyMatch, search_candidate,
    unified_address_receiver,
};
use zinder_proto::wire::{
    TransactionAbsence, post_quantum_lock_message, upgrade_not_decodable_refusal,
};
use zinder_runtime::AuthenticatedChannel;

use super::chain_epoch::resolve_chain_epoch;
use super::freshness::{
    UpstreamObservationCache, attach_upstream_observation, optional_view_freshness,
};
use zinder_explorer_views::MaterializedViewStore;

const CONFIDENCE_HIGH: f32 = 1.0;
const CONFIDENCE_AMBIGUOUS: f32 = 0.5;

/// Executes one `ExplorerQuery.Search` request.
pub(crate) async fn query_search(
    materialized_view_store: Option<&MaterializedViewStore>,
    chain_client: &mut ChainIndexClient<AuthenticatedChannel>,
    network: Network,
    upstream_observation_cache: &UpstreamObservationCache,
    request: Request<SearchRequest>,
) -> Result<Response<SearchResponse>, Status> {
    let inner = request.into_inner();
    let classifications = classify_search_input(&inner.query, network);
    let mut candidates = Vec::with_capacity(classifications.len());
    for classification in classifications {
        candidates.extend(project_classification(chain_client, network, classification).await?);
    }
    let freshness = attach_upstream_observation(
        upstream_observation_cache,
        build_freshness(materialized_view_store, chain_client).await?,
    );
    Ok(Response::new(SearchResponse {
        freshness: Some(freshness),
        candidates,
    }))
}

async fn project_classification(
    chain_client: &mut ChainIndexClient<AuthenticatedChannel>,
    network: Network,
    classification: SearchClassification,
) -> Result<Vec<SearchCandidate>, Status> {
    match classification {
        SearchClassification::Block { height } => probe_block_height(chain_client, height).await,
        SearchClassification::HashCandidate {
            rpc_hex,
            internal_bytes: _,
        } => probe_hash_candidate(chain_client, rpc_hex).await,
        SearchClassification::TransparentAddress(classification) => Ok(vec![candidate_with_match(
            search_candidate::Match::TransparentAddress(transparent_match(&classification)),
            CONFIDENCE_HIGH,
        )]),
        SearchClassification::TexAddress(classification) => Ok(vec![candidate_with_match(
            search_candidate::Match::TexAddress(tex_match(&classification)),
            CONFIDENCE_HIGH,
        )]),
        SearchClassification::UnifiedAddress(classification) => {
            let has_transparent = classification.receivers.iter().any(|receiver| {
                matches!(
                    receiver,
                    UnifiedAddressReceiverClassification::Transparent(_)
                        | UnifiedAddressReceiverClassification::PostQuantum(_)
                )
            });
            let mut candidates = vec![candidate_with_match(
                search_candidate::Match::UnifiedAddress(unified_match(
                    network,
                    classification.clone(),
                )),
                CONFIDENCE_HIGH,
            )];
            if !has_transparent {
                candidates.push(candidate_with_match(
                    search_candidate::Match::ShieldedAddress(ShieldedAddressMatch {
                        not_publicly_indexable: Some(NotPubliclyIndexable {
                            reason: NotPubliclyIndexableReason::UnifiedAddressNoTransparentReceiver
                                as i32,
                            human_reason: UNIFIED_ADDRESS_NO_TRANSPARENT_RECEIVER.to_owned(),
                            canonical_form: Some(classification.canonical_form),
                        }),
                    }),
                    CONFIDENCE_HIGH,
                ));
            }
            Ok(candidates)
        }
        SearchClassification::ShieldedAddress {
            canonical,
            network: address_network,
        } => Ok(vec![candidate_with_match(
            search_candidate::Match::ShieldedAddress(ShieldedAddressMatch {
                not_publicly_indexable: Some(NotPubliclyIndexable {
                    reason: shielded_address_reason(address_network) as i32,
                    human_reason: shielded_address_human_reason(address_network).to_owned(),
                    canonical_form: Some(canonical),
                }),
            }),
            CONFIDENCE_HIGH,
        )]),
        SearchClassification::ViewingKey => Ok(vec![candidate_with_match(
            search_candidate::Match::ViewingKey(ViewingKeyMatch {
                not_publicly_indexable: Some(NotPubliclyIndexable {
                    reason: NotPubliclyIndexableReason::ViewingKey as i32,
                    human_reason: VIEWING_KEY_NEVER_INDEXED.to_owned(),
                    canonical_form: None,
                }),
            }),
            CONFIDENCE_HIGH,
        )]),
        SearchClassification::Unclassified { hint } => Ok(vec![candidate_with_match(
            search_candidate::Match::Unclassified(UnclassifiedMatch { hint }),
            CONFIDENCE_HIGH,
        )]),
    }
}

async fn probe_block_height(
    chain_client: &mut ChainIndexClient<AuthenticatedChannel>,
    height: u32,
) -> Result<Vec<SearchCandidate>, Status> {
    let response = chain_client
        .block_id_by_selector(Request::new(chain::BlockSelectorRequest {
            include_consensus_header: false,
            selector: Some(BlockSelector {
                selector: Some(block_selector::Selector::Height(height)),
            }),
            at_epoch_id: None,
            at_visible_tip: None,
        }))
        .await;
    match response {
        Ok(envelope) => match envelope.into_inner().block_id {
            Some(block_id) => Ok(vec![candidate_with_match(
                search_candidate::Match::Block(BlockMatch {
                    block_height: block_id.height,
                    block_hash: block_id.block_hash,
                }),
                CONFIDENCE_HIGH,
            )]),
            None => Ok(Vec::new()),
        },
        Err(status) if status.code() == tonic::Code::NotFound => Ok(Vec::new()),
        Err(status) => Err(status),
    }
}

async fn probe_hash_candidate(
    chain_client: &mut ChainIndexClient<AuthenticatedChannel>,
    rpc_hex: String,
) -> Result<Vec<SearchCandidate>, Status> {
    let mut candidates = Vec::new();
    if let Some(block_id) = resolve_block_by_hash(chain_client, &rpc_hex).await? {
        candidates.push(candidate_with_match(
            search_candidate::Match::Block(BlockMatch {
                block_height: block_id.height,
                block_hash: block_id.block_hash,
            }),
            CONFIDENCE_AMBIGUOUS,
        ));
    }
    let transaction_match = match resolve_transaction_by_hash(chain_client, rpc_hex.clone()).await {
        Ok(transaction_match) => transaction_match,
        // A hash that names a block names no transaction, so a lookup that
        // cannot rule one out hides nothing.
        Err(refusal)
            if !candidates.is_empty()
                && (refusal.code() == tonic::Code::NotFound
                    || upgrade_not_decodable_refusal(&refusal).is_some()) =>
        {
            None
        }
        Err(status) => return Err(status),
    };
    if let Some(transaction_match) = transaction_match {
        candidates.push(candidate_with_match(
            search_candidate::Match::Transaction(transaction_match),
            CONFIDENCE_AMBIGUOUS,
        ));
    }
    if candidates.len() == 1
        && let Some(only) = candidates.first_mut()
    {
        only.confidence = CONFIDENCE_HIGH;
    }
    Ok(candidates)
}

async fn resolve_block_by_hash(
    chain_client: &mut ChainIndexClient<AuthenticatedChannel>,
    rpc_hex: &str,
) -> Result<Option<chain::BlockId>, Status> {
    match chain_client
        .block_id_by_selector(Request::new(chain::BlockSelectorRequest {
            include_consensus_header: false,
            selector: Some(BlockSelector {
                selector: Some(block_selector::Selector::Hash(rpc_hex.to_owned())),
            }),
            at_epoch_id: None,
            at_visible_tip: None,
        }))
        .await
    {
        Ok(response) => Ok(response.into_inner().block_id),
        Err(status) if status.code() == tonic::Code::NotFound => Ok(None),
        Err(status) => Err(status),
    }
}

async fn resolve_transaction_by_hash(
    chain_client: &mut ChainIndexClient<AuthenticatedChannel>,
    rpc_hex: String,
) -> Result<Option<TransactionMatch>, Status> {
    let response = chain_client
        .transaction(Request::new(chain::TransactionRequest {
            transaction_id: rpc_hex.clone(),
            at_epoch_id: None,
            at_visible_tip: None,
            status_only: false,
        }))
        .await;
    match response {
        Ok(envelope) => Ok(envelope
            .into_inner()
            .location
            .and_then(|location| location.location)
            .and_then(|location| build_transaction_match(rpc_hex, location))),
        Err(status) if matches!(TransactionAbsence::from_status(&status), Ok(Some(_))) => Ok(None),
        Err(status) => Err(status),
    }
}

fn build_transaction_match(
    rpc_hex: String,
    location: transaction_location::Location,
) -> Option<TransactionMatch> {
    match location {
        transaction_location::Location::Mined(mined) => {
            let block_location = mined.location?;
            Some(TransactionMatch {
                transaction_id: rpc_hex,
                in_mempool: false,
                mined_block_height: block_location.block_height,
                mined_block_hash: block_location.block_hash,
            })
        }
        transaction_location::Location::InMempool(_) => Some(TransactionMatch {
            transaction_id: rpc_hex,
            in_mempool: true,
            mined_block_height: 0,
            mined_block_hash: String::new(),
        }),
    }
}

fn transparent_match(classification: &TransparentAddressClassification) -> TransparentAddressMatch {
    TransparentAddressMatch {
        canonical_form: classification.canonical_form.clone(),
        lock_hash: encode_transparent_lock_hash(classification.lock_hash).to_vec(),
        is_p2pkh: classification.is_p2pkh,
        post_quantum: classification.post_quantum.as_ref().map(|lookup| {
            post_quantum_lock_message(lookup.format(), lookup.scheme(), lookup.commitment())
        }),
    }
}

fn tex_match(classification: &TexAddressClassification) -> TexAddressMatch {
    TexAddressMatch {
        canonical_tex_form: classification.canonical_tex_form.clone(),
        equivalent_p2pkh_form: classification.equivalent_p2pkh_form.clone(),
        transparent: Some(transparent_match(&classification.transparent)),
        transparent_source_only: true,
        spend_side_note: TEX_TRANSPARENT_SOURCE_ONLY.to_owned(),
    }
}

fn unified_match(
    network: Network,
    classification: UnifiedAddressClassification,
) -> UnifiedAddressMatch {
    UnifiedAddressMatch {
        canonical_form: classification.canonical_form,
        network: encode_zinder_native_chain_name(network).to_owned(),
        receivers: classification
            .receivers
            .into_iter()
            .map(unified_receiver)
            .collect(),
    }
}

fn unified_receiver(receiver: UnifiedAddressReceiverClassification) -> UnifiedAddressReceiver {
    match receiver {
        UnifiedAddressReceiverClassification::Transparent(classification) => {
            let kind = if classification.is_p2pkh {
                UnifiedAddressReceiverKind::P2pkh
            } else {
                UnifiedAddressReceiverKind::P2sh
            };
            UnifiedAddressReceiver {
                kind: kind as i32,
                body: Some(unified_address_receiver::Body::Transparent(
                    transparent_match(&classification),
                )),
            }
        }
        UnifiedAddressReceiverClassification::PostQuantum(classification) => {
            UnifiedAddressReceiver {
                kind: UnifiedAddressReceiverKind::PostQuantum as i32,
                body: Some(unified_address_receiver::Body::Transparent(
                    transparent_match(&classification),
                )),
            }
        }
        UnifiedAddressReceiverClassification::Shielded { kind } => {
            let receiver_kind = match kind {
                ShieldedReceiverKind::Sapling => UnifiedAddressReceiverKind::Sapling,
                ShieldedReceiverKind::Orchard => UnifiedAddressReceiverKind::Orchard,
            };
            UnifiedAddressReceiver {
                kind: receiver_kind as i32,
                body: Some(unified_address_receiver::Body::Shielded(
                    NotPubliclyIndexable {
                        reason: NotPubliclyIndexableReason::ShieldedReceiverInUnified as i32,
                        human_reason: SHIELDED_RECEIVER_IN_UNIFIED.to_owned(),
                        canonical_form: None,
                    },
                )),
            }
        }
        UnifiedAddressReceiverClassification::Unknown { typecode } => UnifiedAddressReceiver {
            kind: UnifiedAddressReceiverKind::Unknown as i32,
            body: Some(unified_address_receiver::Body::Shielded(
                NotPubliclyIndexable {
                    reason: NotPubliclyIndexableReason::ShieldedReceiverInUnified as i32,
                    human_reason: format!(
                        "{UNIFIED_RECEIVER_UNKNOWN_TYPECODE} (typecode 0x{typecode:02x})"
                    ),
                    canonical_form: None,
                },
            )),
        },
    }
}

const fn candidate_with_match(
    match_arm: search_candidate::Match,
    confidence: f32,
) -> SearchCandidate {
    SearchCandidate {
        r#match: Some(match_arm),
        confidence,
    }
}

#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "Network is non-exhaustive; any future variant must default to the privacy-conservative testnet vocabulary"
)]
const fn shielded_address_reason(network: zinder_core::Network) -> NotPubliclyIndexableReason {
    match network {
        zinder_core::Network::ZcashMainnet => NotPubliclyIndexableReason::ShieldedAddressMainnet,
        _ => NotPubliclyIndexableReason::ShieldedAddressTestnet,
    }
}

#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "Network is non-exhaustive; any future variant must default to the privacy-conservative testnet vocabulary"
)]
const fn shielded_address_human_reason(network: zinder_core::Network) -> &'static str {
    match network {
        zinder_core::Network::ZcashMainnet => SHIELDED_RECEIVER_MAINNET_NO_HISTORY,
        _ => SHIELDED_RECEIVER_TESTNET_NO_HISTORY,
    }
}

async fn build_freshness(
    materialized_view_store: Option<&MaterializedViewStore>,
    chain_client: &mut ChainIndexClient<AuthenticatedChannel>,
) -> Result<ExplorerFreshness, Status> {
    let chain_epoch = resolve_chain_epoch(chain_client, None).await?;
    Ok(optional_view_freshness(
        materialized_view_store,
        EXPLORER_SEARCH_V1,
        Some(chain_epoch),
        0,
    ))
}
