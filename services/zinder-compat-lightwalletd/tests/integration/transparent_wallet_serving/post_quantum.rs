use eyre::{Result, eyre};
use tokio_stream::StreamExt as _;
use tonic::transport::Channel;
use zinder_core::wire::{
    PostQuantumLookupError, encode_internal_block_hash, encode_internal_transaction_id,
    parse_post_quantum_lookup,
};
use zinder_query::WalletQueryApi as _;
use zinder_testkit::{NU8_ACTIVATION_HEIGHT, Nu8AddressAnswer, Nu8ChainState, Nu8RegtestChain};

use super::*;

const SPENT_ADDRESS: &str = "turegtest1tfskvad8h4e6w67rky9ftysqf20twdxntuld6cns4ak23c8ncxw823v8zvy0pe7ydm0dgdpzallq383x2qhn4scu";
const UNSPENT_ADDRESS: &str = "turegtest1890xy3g370vg3rs4j57pawnrap46ezdz87krckvxq5gehuz0xm358nq8ms2tguc5nsphwukeyynczjkaqvawq5gf";

#[tokio::test]
async fn wallet_preset_serves_captured_post_quantum_history_balances_and_outputs() -> Result<()> {
    let chain = Nu8RegtestChain::load()?;
    let capture = chain.address_capture(Nu8ChainState::Final)?;
    let mut store = publish_nu8_chain(&chain).await?;
    let (slot, updater) =
        WalletServingPairSlot::with_updater(take_pair(&mut store)?, EpochPinRetention::default());
    let query = WalletServingQuery::from_serving_pair_slot(slot);
    let adapter = LightwalletdGrpcAdapter::from_admitted_compatibility_query(query.clone())?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let server = Server::builder()
        .add_service(adapter.into_server())
        .serve_with_incoming(TcpListenerStream::new(listener));
    let exercise = async {
        let mut client = CompactTxStreamerClient::connect(url).await?;
        assert_bonsai_history(
            &mut client,
            &chain,
            SPENT_ADDRESS,
            &capture.answers[SPENT_ADDRESS],
        )
        .await?;
        for address in [SPENT_ADDRESS, UNSPENT_ADDRESS] {
            assert_balances_and_utxos(&mut client, &query, address, &capture.answers[address])
                .await?;
        }
        assert_non_canonical_single_receiver_accepted(
            &mut client,
            &chain,
            &capture.answers[SPENT_ADDRESS],
            &capture.answers[UNSPENT_ADDRESS],
            capture.tip,
        )
        .await?;
        assert_companion_receiver_refused(&mut client).await?;
        assert_unadmitted_index_refused(&query).await?;
        let mut reorg_store = publish_replaced_tip(&chain).await?;
        drop(updater.publish(take_pair(&mut reorg_store)?)?);
        let reorged = chain.address_capture(Nu8ChainState::ShallowReorgedOut)?;
        let answer = &reorged.answers[SPENT_ADDRESS];
        let reorg_tip = query.visible_tip_block(None).await?;
        assert_eq!(reorg_tip.height, capture.tip.height);
        assert_ne!(reorg_tip.block_hash, capture.tip.hash);
        assert_balances_and_utxos(&mut client, &query, SPENT_ADDRESS, answer).await?;
        assert_history(
            &mut client,
            &chain,
            SPENT_ADDRESS,
            answer,
            &lightwalletd::BlockId {
                height: u64::from(reorg_tip.height.value()),
                hash: encode_internal_block_hash(reorg_tip.block_hash).to_vec(),
            },
        )
        .await?;
        Ok(())
    };
    tokio::select! {
        result = server => Err(eyre!("wallet RPC server stopped: {result:?}")),
        result = tokio::time::timeout(Duration::from_secs(30), exercise) => result?,
    }
}

/// Follows the Bonsai discovery preflight and rechecks the same tip after history.
async fn assert_bonsai_history(
    client: &mut CompactTxStreamerClient<Channel>,
    chain: &Nu8RegtestChain,
    address: &str,
    answer: &Nu8AddressAnswer,
) -> Result<()> {
    let lightd_info = client
        .get_lightd_info(lightwalletd::Empty {})
        .await?
        .into_inner();
    assert!(lightd_info.pq_transparent_support);
    assert_eq!(lightd_info.chain_name, "test");
    assert_eq!(lightd_info.consensus_branch_id, "42e13092");
    let block = |height| lightwalletd::BlockId {
        height,
        hash: Vec::new(),
    };
    let first = client.get_block(block(1)).await?.into_inner();
    assert_eq!(
        first.prev_hash,
        encode_internal_block_hash(Network::ZcashRegtest.genesis_hash())
    );
    let tip = client
        .get_block(block(lightd_info.block_height))
        .await?
        .into_inner();
    assert_eq!(tip.hash, encode_internal_block_hash(chain.tip()?.hash));

    assert_history(
        client,
        chain,
        address,
        answer,
        &lightwalletd::BlockId {
            height: tip.height,
            hash: tip.hash,
        },
    )
    .await
}

async fn assert_history(
    client: &mut CompactTxStreamerClient<Channel>,
    chain: &Nu8RegtestChain,
    address: &str,
    answer: &Nu8AddressAnswer,
    tip: &lightwalletd::BlockId,
) -> Result<()> {
    let block = |height| lightwalletd::BlockId {
        height,
        hash: Vec::new(),
    };
    let filter = lightwalletd::TransparentAddressBlockFilter {
        address: address.to_owned(),
        range: Some(lightwalletd::BlockRange {
            start: Some(block(u64::from(NU8_ACTIVATION_HEIGHT.value()))),
            end: Some(block(tip.height)),
            pool_types: Vec::new(),
        }),
    };
    let expected = history_from_capture(chain, address, answer)?;
    let history = client
        .get_taddress_transactions(filter.clone())
        .await?
        .into_inner()
        .collect::<Result<Vec<_>, _>>()
        .await?;
    assert_eq!(history, expected);
    let rechecked = client.get_block(block(tip.height)).await?.into_inner();
    assert_eq!(rechecked.hash, tip.hash);

    let txids = client
        .get_taddress_txids(filter)
        .await?
        .into_inner()
        .collect::<Result<Vec<_>, _>>()
        .await?;
    assert_eq!(txids, expected);
    Ok(())
}

fn history_from_capture(
    chain: &Nu8RegtestChain,
    address: &str,
    answer: &Nu8AddressAnswer,
) -> Result<Vec<lightwalletd::RawTransaction>> {
    let key = parse_post_quantum_lookup(address, Network::ZcashRegtest)?;
    let mut txids = Vec::new();
    let mut history = Vec::new();
    let mut saw_spend_only = false;
    for &height in chain.source_blocks().keys() {
        for (index, tx) in chain.oracles(height).iter().enumerate() {
            if answer.transaction_ids.contains(&tx.transaction_id) {
                txids.push(tx.transaction_id);
                history.push(lightwalletd::RawTransaction {
                    data: chain.transaction_bytes(height, index)?,
                    height: u64::from(height.value()),
                });
                saw_spend_only |= !tx.post_quantum_inputs.is_empty()
                    && tx.post_quantum_outputs.iter().all(|output| {
                        (output.format, output.scheme, &output.commitment)
                            != (key.format(), key.scheme(), key.commitment())
                    });
            }
        }
    }
    assert_eq!(txids, answer.transaction_ids);
    if answer.transaction_ids.len() > 1 {
        assert!(
            saw_spend_only,
            "the capture must prove history finds a spend with no matching output"
        );
    }
    Ok(history)
}

async fn assert_balances_and_utxos(
    client: &mut CompactTxStreamerClient<Channel>,
    query: &WalletServingQuery<()>,
    address: &str,
    answer: &Nu8AddressAnswer,
) -> Result<()> {
    let key = parse_post_quantum_lookup(address, Network::ZcashRegtest)?;
    let lock_hash = key.lock_hash();
    let epoch = query.visible_tip_block(None).await?.chain_epoch.id;
    let native_balance = query
        .transparent_address_balance(vec![lock_hash], Some(epoch))
        .await?;
    assert_eq!(native_balance.confirmed_zat, answer.balance_zat);
    let addresses = vec![address.to_owned(), address.to_owned()];
    let unary = client
        .get_taddress_balance(lightwalletd::AddressList {
            addresses: addresses.clone(),
        })
        .await?
        .into_inner();
    let streamed = client
        .get_taddress_balance_stream(tokio_stream::iter(
            addresses
                .clone()
                .into_iter()
                .map(|address| lightwalletd::Address { address }),
        ))
        .await?
        .into_inner();
    assert_eq!(unary.value_zat, i64::try_from(answer.balance_zat)?);
    assert_eq!(streamed, unary);

    let request = lightwalletd::GetAddressUtxosArg {
        addresses,
        ..Default::default()
    };
    let unary = client
        .get_address_utxos(request.clone())
        .await?
        .into_inner()
        .address_utxos;
    let streamed = client
        .get_address_utxos_stream(request)
        .await?
        .into_inner()
        .collect::<Result<Vec<_>, _>>()
        .await?;
    assert_eq!(streamed, unary);
    assert_eq!(unary.len(), answer.unspent_outputs.len());

    let mut native = query
        .transparent_addresses_unspent_outputs(vec![lock_hash], BlockHeight::new(0), Some(epoch))
        .await?;
    for (reply, fact) in unary.iter().zip(&answer.unspent_outputs) {
        let (_, native) = native
            .next_with_tx_index()
            .await
            .transpose()?
            .ok_or_else(|| eyre!("native API omitted a captured output"))?;
        assert_eq!(native.outpoint, fact.outpoint);
        assert_eq!(native.value_zat, fact.value_zat);
        assert_eq!(native.block_height, fact.block_height);
        assert_eq!(native.lock.lock_hash(), lock_hash);
        assert_eq!(reply.address, key.canonical());
        assert_eq!(
            reply.txid,
            encode_internal_transaction_id(fact.outpoint.transaction_id)
        );
        assert_eq!(reply.index, i32::try_from(fact.outpoint.output_index)?);
        assert_eq!(reply.height, u64::from(fact.block_height.value()));
        assert_eq!(reply.value_zat, i64::try_from(fact.value_zat)?);
        assert_eq!(reply.script, [] as [u8; 0]);
        assert_eq!(
            reply.pq,
            Some(lightwalletd::PqOutputData {
                format: u32::from(key.format()),
                scheme: u32::from(key.scheme()),
                commitment: key.commitment().to_vec(),
            })
        );
    }
    assert!(native.next_with_tx_index().await.is_none());
    Ok(())
}

async fn assert_non_canonical_single_receiver_accepted(
    client: &mut CompactTxStreamerClient<Channel>,
    chain: &Nu8RegtestChain,
    spent_answer: &Nu8AddressAnswer,
    unspent_answer: &Nu8AddressAnswer,
    tip: zinder_core::BlockId,
) -> Result<()> {
    // Uppercase single-receiver spelling is accepted, deduplicated against its
    // canonical lowercase form, and replies report the canonical address.
    let uppercase_unspent = UNSPENT_ADDRESS.to_ascii_uppercase();
    let balance = client
        .get_taddress_balance(lightwalletd::AddressList {
            addresses: vec![UNSPENT_ADDRESS.to_owned(), uppercase_unspent.clone()],
        })
        .await?
        .into_inner();
    assert_eq!(
        balance.value_zat,
        i64::try_from(unspent_answer.balance_zat)?
    );

    let utxos = client
        .get_address_utxos(lightwalletd::GetAddressUtxosArg {
            addresses: vec![UNSPENT_ADDRESS.to_owned(), uppercase_unspent.clone()],
            ..Default::default()
        })
        .await?
        .into_inner()
        .address_utxos;
    assert_eq!(utxos.len(), unspent_answer.unspent_outputs.len());
    for utxo in &utxos {
        assert_eq!(utxo.address, UNSPENT_ADDRESS);
    }

    let streamed_utxos = client
        .get_address_utxos_stream(lightwalletd::GetAddressUtxosArg {
            addresses: vec![uppercase_unspent],
            ..Default::default()
        })
        .await?
        .into_inner()
        .collect::<Result<Vec<_>, _>>()
        .await?;
    assert_eq!(streamed_utxos, utxos);

    let uppercase_spent = SPENT_ADDRESS.to_ascii_uppercase();
    assert_history(
        client,
        chain,
        &uppercase_spent,
        spent_answer,
        &lightwalletd::BlockId {
            height: u64::from(tip.height.value()),
            hash: encode_internal_block_hash(tip.hash).to_vec(),
        },
    )
    .await?;

    // Single-receiver PQ address carrying Address Expiry metadata (`pq_expiry_height` regtest vector).
    let with_expiry = concat!(
        "turegtest1hk7793e4xk9k7vseukkrqc9d46n289gswm2nt3kem5tpy6hvtx3xgqvq9kx",
        "prj9rj4asq99e4km3n2pevjsmqgv05gcs5g7ghr"
    );
    let parsed_expiry = parse_post_quantum_lookup(with_expiry, Network::ZcashRegtest)?;
    let expiry_utxos = client
        .get_address_utxos(lightwalletd::GetAddressUtxosArg {
            addresses: vec![with_expiry.to_owned(), parsed_expiry.canonical().to_owned()],
            ..Default::default()
        })
        .await?
        .into_inner()
        .address_utxos;
    assert_eq!(expiry_utxos, [] as [lightwalletd::GetAddressUtxosReply; 0]);
    Ok(())
}

// The Orchard + PQ Regtest vector from zakura-address 7.0.0-alpha.5.
async fn assert_companion_receiver_refused(
    client: &mut CompactTxStreamerClient<Channel>,
) -> Result<()> {
    let address = concat!(
        "turegtest1gggutvzns44dnzj3v9gnvwtrjcrhg042ay8eqtwma0k7my6vk90yruazft9gk9q8yk2",
        "spz9pcksj0q0nccenc94e8r7h6g9mchg0e8xgnxcvajuartwhfmgadm8whhmhefnq4qsecgwtmw",
        "qekakawzvmwy2r6srv"
    );
    assert_eq!(
        parse_post_quantum_lookup(address, Network::ZcashRegtest),
        Err(PostQuantumLookupError::NotPermittedBesidePostQuantum { typecode: 0x03 }),
    );
    let status = client
        .get_address_utxos(lightwalletd::GetAddressUtxosArg {
            addresses: vec![address.to_owned()],
            ..Default::default()
        })
        .await
        .err()
        .ok_or_else(|| eyre!("accepted a post-quantum address with an Orchard receiver"))?;
    assert_eq!(status.code(), Code::InvalidArgument);
    Ok(())
}

async fn assert_unadmitted_index_refused(query: &WalletServingQuery<()>) -> Result<()> {
    let no_index = LightwalletdGrpcAdapter::new(query.clone());
    assert!(
        !no_index
            .get_lightd_info(Request::new(lightwalletd::Empty {}))
            .await?
            .into_inner()
            .pq_transparent_support
    );
    let status = no_index
        .get_taddress_balance(Request::new(lightwalletd::AddressList {
            addresses: vec![UNSPENT_ADDRESS.to_owned()],
        }))
        .await
        .err()
        .ok_or_else(|| eyre!("an adapter without an admitted index returned a balance"))?;
    assert_eq!(status.code(), Code::Unimplemented);

    // Every address is validated before returning UNIMPLEMENTED for unsupported PQ.
    let invalid_utxo_status = no_index
        .get_address_utxos(Request::new(lightwalletd::GetAddressUtxosArg {
            addresses: vec![UNSPENT_ADDRESS.to_owned(), "not-an-address".to_owned()],
            ..Default::default()
        }))
        .await
        .err()
        .ok_or_else(|| eyre!("accepted an invalid address after a PQ address"))?;
    assert_eq!(invalid_utxo_status.code(), Code::InvalidArgument);

    let invalid_balance_status = no_index
        .get_taddress_balance(Request::new(lightwalletd::AddressList {
            addresses: vec![UNSPENT_ADDRESS.to_owned(), "not-an-address".to_owned()],
        }))
        .await
        .err()
        .ok_or_else(|| eyre!("accepted an invalid balance address after a PQ address"))?;
    assert_eq!(invalid_balance_status.code(), Code::InvalidArgument);
    Ok(())
}

async fn publish_replaced_tip(chain: &Nu8RegtestChain) -> Result<WalletServingStoreFixture> {
    use zinder_ingest::{
        CommitmentTreeSizes, RawBlobPolicy, position_canonical_block, prepare_canonical_block,
    };
    use zinder_store::{CanonicalBuildBlock, CanonicalLiveReplacement, CanonicalReplacementBlock};

    let temporary = tempfile::TempDir::new()?;
    let path = temporary.path().join("canonical");
    let fork = chain.address_capture(Nu8ChainState::ShallowReorgedOut)?.tip;
    let activations = chain.activations();
    let store = publish_nu8_canonical(chain, &path, fork.height).await?;
    let fence = store.event_fence();
    let replacement = zinder_testkit::coinbase_only_nu8_block(chain.tip()?)?;
    let mut blocks = chain.source_blocks().clone();
    blocks.insert(replacement.height, replacement.clone());
    let mut checkpoints = Nu8RegtestChain::tree_state_checkpoints_for(&blocks, activations)?;
    let checkpoint = checkpoints
        .remove(&replacement.height)
        .ok_or_else(|| eyre!("missing replacement checkpoint"))?;
    let parent = store.replacement_parent_checkpoint(fork, activations)?;
    let mut sizes = CommitmentTreeSizes::from_tip_metadata(parent.tip_metadata());
    let prepared = prepare_canonical_block(&replacement, activations, RawBlobPolicy::All)?;
    let positioned = position_canonical_block(prepared, &mut sizes)?;
    let block = CanonicalBuildBlock {
        facts: positioned.facts,
        replay_envelope: positioned.replay_envelope,
        compact_block: positioned.compact_block,
        tip_metadata: positioned.tip_metadata,
        tree_state_checkpoint: Some(checkpoint),
        transaction_blobs: positioned.retained_raw_blobs.transaction_blobs,
        block_blob: positioned.retained_raw_blobs.block_blob,
    };
    let (store, _) = store.commit_live_replacement(
        CanonicalLiveReplacement::new(
            fence,
            vec![CanonicalReplacementBlock::new(block, Vec::new())],
            zinder_core::UnixTimestampMillis::new(1_783_933_200_001),
        ),
        activations,
    )?;
    WalletServingStoreFixture::from_published_canonical(temporary, &path, store, activations)
}
