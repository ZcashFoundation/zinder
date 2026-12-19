use eyre::{Result, eyre};
use tokio_stream::StreamExt as _;
use tonic::transport::Channel;
use zinder_core::{
    TransactionVersion, TransparentInputFact,
    wire::{
        PostQuantumLookupError, encode_internal_block_hash, encode_internal_transaction_id,
        encode_post_quantum_lookup, parse_post_quantum_lookup,
    },
};
use zinder_query::WalletQueryApi as _;
use zinder_testkit::{NU8_ACTIVATION_HEIGHT, Nu8AddressAnswer, Nu8ChainState, Nu8RegtestChain};

use super::*;
use crate::common::lookup_vectors::{
    assert_post_quantum_admission, regtest_lookup_vectors, transparent_method_failures,
};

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
        assert_outputs_are_indexed_after_legacy_outputs(&mut client, &chain).await?;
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

/// Every post-quantum coin's reply index is its transaction's script output
/// count plus the coin's position among the post-quantum outputs.
async fn assert_outputs_are_indexed_after_legacy_outputs(
    client: &mut CompactTxStreamerClient<Channel>,
    chain: &Nu8RegtestChain,
) -> Result<()> {
    let utxos = client
        .get_address_utxos(lightwalletd::GetAddressUtxosArg {
            addresses: chain.post_quantum_lookup_strings().to_vec(),
            ..Default::default()
        })
        .await?
        .into_inner()
        .address_utxos;
    let oracles: Vec<_> = chain
        .source_blocks()
        .keys()
        .flat_map(|&height| chain.oracles(height))
        .collect();
    let mut follows_script_outputs = false;
    for utxo in &utxos {
        let oracle = oracles
            .iter()
            .find(|oracle| utxo.txid == encode_internal_transaction_id(oracle.transaction_id))
            .ok_or_else(|| eyre!("a reply names a transaction the chain does not hold"))?;
        let position = usize::try_from(utxo.index)?
            .checked_sub(oracle.script_outputs.len())
            .ok_or_else(|| eyre!("index {} falls among the script outputs", utxo.index))?;
        let output = oracle
            .post_quantum_outputs
            .get(position)
            .ok_or_else(|| eyre!("no post-quantum output at position {position}"))?;
        assert_eq!(utxo.value_zat, i64::try_from(output.value_zat)?);
        assert!(utxo.script.is_empty(), "a post-quantum coin has a script");
        assert_eq!(
            utxo.pq,
            Some(lightwalletd::PqOutputData {
                format: u32::from(output.format),
                scheme: u32::from(output.scheme),
                commitment: output.commitment.to_vec(),
            })
        );
        follows_script_outputs |= !oracle.script_outputs.is_empty();
    }
    assert!(
        follows_script_outputs,
        "the chain must hold an unspent post-quantum output after a script output"
    );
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

    // Every address is validated before returning UNIMPLEMENTED for unsupported PQ,
    // regardless of whether the invalid address comes before or after the PQ one.
    for addresses in [
        vec![UNSPENT_ADDRESS.to_owned(), "not-an-address".to_owned()],
        vec!["not-an-address".to_owned(), UNSPENT_ADDRESS.to_owned()],
    ] {
        let invalid_utxo_status = no_index
            .get_address_utxos(Request::new(lightwalletd::GetAddressUtxosArg {
                addresses: addresses.clone(),
                ..Default::default()
            }))
            .await
            .err()
            .ok_or_else(|| eyre!("accepted an invalid address alongside a PQ address"))?;
        assert_eq!(
            invalid_utxo_status.code(),
            Code::InvalidArgument,
            "utxos {addresses:?}"
        );

        let invalid_balance_status = no_index
            .get_taddress_balance(Request::new(lightwalletd::AddressList {
                addresses: addresses.clone(),
            }))
            .await
            .err()
            .ok_or_else(|| eyre!("accepted an invalid balance address alongside a PQ address"))?;
        assert_eq!(
            invalid_balance_status.code(),
            Code::InvalidArgument,
            "balance {addresses:?}"
        );
    }

    assert_utxo_refusal_precedence(&no_index).await
}

/// Both UTXO methods report an invalid address first, then an unsupported
/// post-quantum address, and only then an out-of-range `startHeight`.
async fn assert_utxo_refusal_precedence(
    no_index: &LightwalletdGrpcAdapter<WalletServingQuery<()>>,
) -> Result<()> {
    for (addresses, expected) in [
        (vec![UNSPENT_ADDRESS], Code::Unimplemented),
        (
            vec![UNSPENT_ADDRESS, "not-an-address"],
            Code::InvalidArgument,
        ),
    ] {
        let request = lightwalletd::GetAddressUtxosArg {
            addresses: addresses.iter().map(ToString::to_string).collect(),
            start_height: u64::MAX,
            ..Default::default()
        };
        let unary = no_index
            .get_address_utxos(Request::new(request.clone()))
            .await
            .err()
            .ok_or_else(|| eyre!("GetAddressUtxos accepted {addresses:?}"))?;
        assert_eq!(unary.code(), expected, "unary {addresses:?}: {unary:?}");
        let streamed = no_index
            .get_address_utxos_stream(Request::new(request))
            .await
            .err()
            .ok_or_else(|| eyre!("GetAddressUtxosStream accepted {addresses:?}"))?;
        assert_eq!(
            streamed.code(),
            expected,
            "stream {addresses:?}: {streamed:?}"
        );
        if expected == Code::InvalidArgument {
            for status in [unary, streamed] {
                assert!(
                    !status.message().contains("startHeight"),
                    "startHeight was reported before the address: {status:?}"
                );
            }
        }
    }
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
        proof_input: None,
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

/// Every address method applies the lookup rule when post-quantum is served.
///
/// Every accepted spelling of one key returns that key's coins under its
/// canonical address, another key returns none of them, and every refused
/// string is `INVALID_ARGUMENT`.
#[tokio::test]
async fn lookup_vectors_follow_the_lookup_rule_on_every_address_method() -> Result<()> {
    let vectors = regtest_lookup_vectors()?;
    let held_address = vectors
        .iter()
        .find(|vector| vector.name == "pq_only")
        .map(|vector| vector.address.clone())
        .ok_or_else(|| eyre!("no bare lookup vector"))?;
    let held = parse_post_quantum_lookup(&held_address, Network::ZcashRegtest)?;
    let mut store = mixed_output_store(&held)?;
    let adapter = build_wallet_serving_adapter(&mut store)?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let server = Server::builder()
        .add_service(adapter.into_server())
        .serve_with_incoming(TcpListenerStream::new(listener));
    let exercise = async {
        let mut client = CompactTxStreamerClient::connect(url).await?;
        let mut held_spellings = 0;
        for vector in &vectors {
            let name = &vector.name;
            for (method, failure) in transparent_method_failures(&mut client, &vector.address).await
            {
                let expected = vector.canonical.is_none().then_some(Code::InvalidArgument);
                assert_eq!(
                    failure.as_ref().map(tonic::Status::code),
                    expected,
                    "{method} {name}: {failure:?}"
                );
            }
            let Some(canonical) = &vector.canonical else {
                continue;
            };
            let replies = client
                .get_address_utxos(lightwalletd::GetAddressUtxosArg {
                    addresses: vec![vector.address.clone()],
                    ..Default::default()
                })
                .await?
                .into_inner()
                .address_utxos;
            let described: Vec<_> = replies
                .iter()
                .map(|reply| (reply.address.as_str(), reply.index, reply.value_zat))
                .collect();
            if *canonical == held_address {
                held_spellings += 1;
                assert_eq!(
                    described,
                    [
                        (canonical.as_str(), 2, 3_000),
                        (canonical.as_str(), 3, 4_000)
                    ],
                    "{name}"
                );
            } else {
                assert_eq!(described, [], "{name}");
            }
        }
        assert!(held_spellings > 1, "no vector respells the held key");
        Ok(())
    };
    tokio::select! {
        result = server => Err(eyre!("wallet RPC server stopped: {result:?}")),
        result = tokio::time::timeout(Duration::from_secs(30), exercise) => result?,
    }
}

/// A store whose one transaction pays two script outputs, then two outputs
/// to `key`, on a schedule with NU8.
fn mixed_output_store(
    key: &zinder_core::wire::PostQuantumLookup,
) -> Result<WalletServingStoreFixture> {
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(1);
    let block = chain
        .block_at(BlockHeight::new(1))
        .ok_or_else(|| eyre!("missing fixture block 1"))?;
    let mut rows = FixtureTransactionRows::from_raw_transaction(
        TransactionId::from_bytes([0x64; 32]),
        block.height,
        block.hash,
        0,
        vec![0xD4],
    );
    rows.facts.public_facts.version = TransactionVersion::V7;
    let to_key = |index, value_zat| {
        TransparentOutputFact::post_quantum(
            index,
            value_zat,
            key.format(),
            key.scheme(),
            *key.commitment(),
        )
    };
    rows.facts.transparent_outputs = vec![
        TransparentOutputFact::script(0, 1_000, vec![0x51]),
        TransparentOutputFact::script(1, 2_000, vec![0x52]),
        to_key(2, 3_000),
        to_key(3, 4_000),
    ];
    let chain = chain.with_transaction_rows(rows);
    WalletServingStoreFixture::from_chain(&chain, Nu8RegtestChain::load()?.activations())
}

fn pq_history_completeness_fixture() -> Result<(ChainFixture, String, [TransactionId; 3])> {
    let commitment = [0x5a; 32];
    let address = encode_post_quantum_lookup(Network::ZcashRegtest, 1, &commitment);
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(3);
    let block_at = |height| {
        chain
            .block_at(BlockHeight::new(height))
            .cloned()
            .ok_or_else(|| eyre!("missing fixture block {height}"))
    };
    let (b1, b2, b3) = (block_at(1)?, block_at(2)?, block_at(3)?);
    let (tx_a, tx_b, tx_c) = (
        TransactionId::from_bytes([0x61; 32]),
        TransactionId::from_bytes([0x62; 32]),
        TransactionId::from_bytes([0x63; 32]),
    );
    let pq_out = |index, amount_zat| {
        TransparentOutputFact::post_quantum(index, amount_zat, 0, 1, commitment)
    };

    let mut rows_a =
        FixtureTransactionRows::from_raw_transaction(tx_a, b1.height, b1.hash, 0, vec![0xA1]);
    rows_a.facts.public_facts.version = TransactionVersion::V7;
    rows_a.facts.transparent_outputs = vec![pq_out(0, 5_000), pq_out(1, 7_000)];

    let mut rows_b =
        FixtureTransactionRows::from_raw_transaction(tx_b, b2.height, b2.hash, 1, vec![0xB2]);
    rows_b.facts.public_facts.version = TransactionVersion::V7;
    rows_b.post_quantum_inputs = vec![
        TransparentInputFact::new(0, TransparentOutPoint::new(tx_a, 0)),
        TransparentInputFact::new(1, TransparentOutPoint::new(tx_a, 1)),
    ];
    rows_b.facts.transparent_outputs = vec![pq_out(0, 9_000), pq_out(1, 2_000)];

    let mut rows_c =
        FixtureTransactionRows::from_raw_transaction(tx_c, b3.height, b3.hash, 1, vec![0xC3]);
    rows_c.facts.public_facts.version = TransactionVersion::V7;
    rows_c.post_quantum_inputs = vec![TransparentInputFact::new(
        0,
        TransparentOutPoint::new(tx_b, 0),
    )];

    let chain = chain
        .with_transaction_rows(rows_a)
        .with_transaction_rows(FixtureTransactionRows::coinbase(
            TransactionId::from_bytes([0x72; 32]),
            b2.height,
            b2.hash,
            vec![0x02],
        ))
        .with_transaction_rows(rows_b)
        .with_transaction_rows(FixtureTransactionRows::coinbase(
            TransactionId::from_bytes([0x73; 32]),
            b3.height,
            b3.hash,
            vec![0x03],
        ))
        .with_transaction_rows(rows_c);
    Ok((chain, address, [tx_a, tx_b, tx_c]))
}

#[tokio::test]
async fn post_quantum_history_includes_prior_spends_and_deduplicates_multi_op_txs() -> Result<()> {
    let (chain, address, _) = pq_history_completeness_fixture()?;
    let activations = Nu8RegtestChain::load()?.activations().clone();
    let mut store = WalletServingStoreFixture::from_chain(&chain, &activations)?;
    let slot = WalletServingPairSlot::new(take_pair(&mut store)?);
    let adapter = LightwalletdGrpcAdapter::from_admitted_compatibility_query(
        WalletServingQuery::from_serving_pair_slot(slot),
    )?;
    let full = [(vec![0xA1], 1), (vec![0xB2], 2), (vec![0xC3], 3)];
    for (start, end, expected) in [(1, 3, &full[..]), (2, 3, &full[1..]), (3, 3, &full[2..])] {
        let filter = transparent_history_filter(address.clone(), start, end);
        let txs = adapter
            .get_taddress_transactions(Request::new(filter.clone()))
            .await?
            .into_inner()
            .collect::<Result<Vec<_>, _>>()
            .await?;
        let txids = adapter
            .get_taddress_txids(Request::new(filter))
            .await?
            .into_inner()
            .collect::<Result<Vec<_>, _>>()
            .await?;
        let expected_msgs: Vec<_> = expected
            .iter()
            .map(|(data, height)| lightwalletd::RawTransaction {
                data: data.clone(),
                height: *height,
            })
            .collect();
        assert_eq!(txs, expected_msgs, "transactions {start}..={end}");
        assert_eq!(txids, expected_msgs, "txids {start}..={end}");
    }
    Ok(())
}

#[tokio::test]
async fn post_quantum_history_preserves_wire_bounds_even_when_there_are_no_matches() -> Result<()> {
    let (chain, address, _) = pq_history_completeness_fixture()?;
    let activations = Nu8RegtestChain::load()?.activations().clone();
    let mut store = WalletServingStoreFixture::from_chain(&chain, &activations)?;
    let adapter = build_wallet_serving_adapter(&mut store)?;
    let unused = encode_post_quantum_lookup(Network::ZcashRegtest, 1, &[0x99; 32]);
    for receiver in [&address, &unused] {
        for (start, end, code) in [
            (1, 5, Code::OutOfRange),
            (4, 5, Code::OutOfRange),
            (3, u64::MAX, Code::OutOfRange),
            (4, 3, Code::InvalidArgument),
            (u64::MAX, u64::MAX - 1, Code::InvalidArgument),
        ] {
            let filter = transparent_history_filter(receiver.clone(), start, end);
            assert_history_refused(&adapter, filter, code).await?;
        }
    }
    for range in [None, Some(lightwalletd::BlockRange::default())] {
        let filter = lightwalletd::TransparentAddressBlockFilter {
            address: address.clone(),
            range,
        };
        assert_history_refused(&adapter, filter, Code::InvalidArgument).await?;
    }
    for hash_at_start in [true, false] {
        let mut filter = transparent_history_filter(address.clone(), 1, 3);
        let range = filter
            .range
            .as_mut()
            .ok_or_else(|| eyre!("missing range"))?;
        let selector = if hash_at_start {
            &mut range.start
        } else {
            &mut range.end
        };
        selector
            .as_mut()
            .ok_or_else(|| eyre!("missing selector"))?
            .hash = vec![1; 32];
        assert_history_refused(&adapter, filter, Code::InvalidArgument).await?;
    }
    for end in [None, Some(0), Some(3)] {
        for mut rows in open_history(&adapter, &unused, 1, end).await? {
            assert!(rows.next().await.is_none());
        }
        for mut rows in open_history(&adapter, &address, 3, end).await? {
            let spend = rows
                .next()
                .await
                .transpose()?
                .ok_or_else(|| eyre!("missing spend"))?;
            assert_eq!((spend.height, spend.data), (3, vec![0xC3]));
            assert!(rows.next().await.is_none());
        }
        if end != Some(3) {
            for start in [4, u64::MAX] {
                for mut rows in open_history(&adapter, &address, start, end).await? {
                    assert!(rows.next().await.is_none());
                }
            }
        }
    }
    Ok(())
}

async fn assert_history_refused(
    adapter: &WalletServingAdapter,
    filter: lightwalletd::TransparentAddressBlockFilter,
    code: Code,
) -> Result<()> {
    for response in [
        adapter
            .get_taddress_transactions(Request::new(filter.clone()))
            .await,
        adapter.get_taddress_txids(Request::new(filter)).await,
    ] {
        let status = response
            .err()
            .ok_or_else(|| eyre!("accepted invalid history range"))?;
        assert_eq!(status.code(), code);
    }
    Ok(())
}

type HistoryStream = <WalletServingAdapter as CompactTxStreamer>::GetTaddressTransactionsStream;

async fn open_history(
    adapter: &WalletServingAdapter,
    address: &str,
    start: u64,
    end: Option<u64>,
) -> Result<[HistoryStream; 2]> {
    let filter = history_filter_with_end(address.to_owned(), start, end);
    Ok([
        adapter
            .get_taddress_transactions(Request::new(filter.clone()))
            .await?
            .into_inner(),
        adapter
            .get_taddress_txids(Request::new(filter))
            .await?
            .into_inner(),
    ])
}

#[tokio::test]
async fn post_quantum_history_pins_the_default_end_and_rechecks_even_an_empty_stream() -> Result<()>
{
    let (chain, address, _) = pq_history_completeness_fixture()?;
    let activations = Nu8RegtestChain::load()?.activations().clone();
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).through(BlockHeight::new(2)),
        &activations,
    )?;
    let mut initial = writer.serving_store_fixture()?;
    let (slot, updater) =
        WalletServingPairSlot::with_updater(take_pair(&mut initial)?, EpochPinRetention::default());
    let adapter = LightwalletdGrpcAdapter::from_admitted_compatibility_query(
        WalletServingQuery::from_serving_pair_slot(slot),
    )?;
    let absent = open_history(&adapter, &address, 2, None).await?;
    let zero = open_history(&adapter, &address, 2, Some(0)).await?;
    writer.append_live_block(&chain)?;
    let mut extended = writer.serving_store_fixture()?;
    drop(updater.publish(take_pair(&mut extended)?)?);
    for rows in absent.into_iter().chain(zero) {
        let txs = rows.collect::<Result<Vec<_>, _>>().await?;
        assert_eq!(txs.len(), 1);
        assert_eq!(txs[0].height, 2);
    }

    let unused = encode_post_quantum_lookup(Network::ZcashRegtest, 1, &[0x99; 32]);
    let empty = open_history(&adapter, &unused, 2, Some(3)).await?;
    let mut partial = open_history(&adapter, &address, 2, Some(3)).await?;
    for rows in &mut partial {
        assert_eq!(rows.next().await.transpose()?.map(|tx| tx.height), Some(2));
    }
    let earlier = open_history(&adapter, &address, 2, Some(2)).await?;
    let height = BlockHeight::new(3);
    let fork = chain.fork_at(height)?.extend_blocks(1);
    let hash = fork.tip_hash().ok_or_else(|| eyre!("missing fork tip"))?;
    let fork = fork.with_transaction_rows(FixtureTransactionRows::coinbase(
        TransactionId::from_bytes([0x74; 32]),
        height,
        hash,
        vec![0x04],
    ));
    writer.replace_live_blocks(&fork, height)?;
    let mut replaced = writer.serving_store_fixture()?;
    drop(updater.publish(take_pair(&mut replaced)?)?);
    for mut rows in empty {
        assert_eq!(
            first_stream_error(&mut rows).await?.code(),
            Code::Unavailable
        );
        assert!(rows.next().await.is_none());
    }
    for rows in partial {
        // The producer may already have queued the displaced spend.
        let status = rows
            .collect::<Result<Vec<_>, _>>()
            .await
            .err()
            .ok_or_else(|| eyre!("reorganized history ended successfully"))?;
        assert_eq!(status.code(), Code::Unavailable);
    }
    for rows in earlier {
        let txs = rows.collect::<Result<Vec<_>, _>>().await?;
        assert_eq!(txs.len(), 1);
        assert_eq!(txs[0].height, 2);
    }
    Ok(())
}

#[test]
fn post_quantum_history_cannot_open_on_a_lagging_wallet_index() -> Result<()> {
    let (chain, _, _) = pq_history_completeness_fixture()?;
    let activations = Nu8RegtestChain::load()?.activations().clone();
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).through(BlockHeight::new(2)),
        &activations,
    )?;
    let mut lagging = writer.serving_store_fixture()?;
    writer.append_live_block(&chain)?;
    let mut current = writer.serving_store_fixture()?;
    let (canonical, _) = current.take_readers()?;
    let (_, wallet) = lagging.take_readers()?;
    assert!(matches!(
        WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        ),
        Err(zinder_query::QueryError::WalletProjectionRead { .. })
    ));
    Ok(())
}

#[tokio::test]
async fn post_quantum_history_stream_aborts_on_read_error() -> Result<()> {
    let (chain, address, [_, tx_b, _]) = pq_history_completeness_fixture()?;
    let activations = Nu8RegtestChain::load()?.activations().clone();
    let mut store = WalletServingStoreFixture::from_chain(&chain, &activations)?;
    let (canonical_reader, wallet_reader) = store.take_readers()?;
    let canonical_reader = InstrumentedCanonicalReader {
        missing_transaction_id: Some(tx_b),
        ..InstrumentedCanonicalReader::new(canonical_reader)?
    };
    let adapter = build_wallet_serving_adapter_from_readers(
        Arc::new(canonical_reader),
        Arc::new(RocksDbWalletReader::new(wallet_reader)),
    )?;
    for mut stream in open_history(&adapter, &address, 1, Some(3)).await? {
        let first = stream
            .next()
            .await
            .transpose()?
            .ok_or_else(|| eyre!("first PQ transaction must arrive before failure"))?;
        assert_eq!(first.data, vec![0xA1]);
        assert_eq!(first.height, 1);
        assert_eq!(
            first_stream_error(&mut stream).await?.code(),
            Code::NotFound
        );
        assert!(
            stream.next().await.is_none(),
            "PQ history stream must abort after an error instead of returning trailing items"
        );
    }
    Ok(())
}

#[tokio::test]
async fn post_quantum_history_rejects_a_body_mined_outside_the_requested_range() -> Result<()> {
    let (chain, address, [_, _, spend]) = pq_history_completeness_fixture()?;
    let activations = Nu8RegtestChain::load()?.activations().clone();
    let mut store = WalletServingStoreFixture::from_chain(&chain, &activations)?;
    let (canonical, wallet) = store.take_readers()?;
    let adapter = build_wallet_serving_adapter_from_readers(
        Arc::new(InstrumentedCanonicalReader {
            misplaced_transaction_id: Some(spend),
            ..InstrumentedCanonicalReader::new(canonical)?
        }),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?;
    for rows in open_history(&adapter, &address, 3, Some(3)).await? {
        assert_eq!(first_stream_error(rows).await?.code(), Code::DataLoss);
    }
    Ok(())
}

fn checkpointed_pq_history_fixture() -> Result<(ChainFixture, String)> {
    let commitment = [0x5b; 32];
    let address = encode_post_quantum_lookup(Network::ZcashRegtest, 1, &commitment);
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(3);
    let (b2, b3) = (
        chain
            .block_at(BlockHeight::new(2))
            .cloned()
            .ok_or_else(|| eyre!("missing block 2"))?,
        chain
            .block_at(BlockHeight::new(3))
            .cloned()
            .ok_or_else(|| eyre!("missing block 3"))?,
    );
    let (tx_b, tx_c) = (
        TransactionId::from_bytes([0x82; 32]),
        TransactionId::from_bytes([0x83; 32]),
    );
    let mut rows_b =
        FixtureTransactionRows::from_raw_transaction(tx_b, b2.height, b2.hash, 0, vec![0xB2]);
    rows_b.facts.public_facts.version = TransactionVersion::V7;
    rows_b.facts.transparent_outputs = vec![TransparentOutputFact::post_quantum(
        0, 5_000, 0, 1, commitment,
    )];
    let mut rows_c =
        FixtureTransactionRows::from_raw_transaction(tx_c, b3.height, b3.hash, 1, vec![0xC3]);
    rows_c.facts.public_facts.version = TransactionVersion::V7;
    rows_c.post_quantum_inputs = vec![TransparentInputFact::new(
        0,
        TransparentOutPoint::new(tx_b, 0),
    )];
    let chain = chain
        .with_transaction_rows(rows_b)
        .with_transaction_rows(FixtureTransactionRows::coinbase(
            TransactionId::from_bytes([0x73; 32]),
            b3.height,
            b3.hash,
            vec![0x03],
        ))
        .with_transaction_rows(rows_c);
    Ok((chain, address))
}

#[tokio::test]
async fn post_quantum_history_on_checkpointed_store_returns_failed_precondition_for_excluded_range()
-> Result<()> {
    let (chain, address) = checkpointed_pq_history_fixture()?;

    let activations = Nu8RegtestChain::load()?.activations().clone();
    let mut store = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).with_history_floor(BlockHeight::new(1)),
        &activations,
    )?
    .into_serving_store_fixture()?;
    let slot = WalletServingPairSlot::new(take_pair(&mut store)?);
    let adapter = LightwalletdGrpcAdapter::from_admitted_compatibility_query(
        WalletServingQuery::from_serving_pair_slot(slot),
    )?;

    let excluded_filter = transparent_history_filter(address.clone(), 1, 3);
    let tx_status = adapter
        .get_taddress_transactions(Request::new(excluded_filter.clone()))
        .await
        .err()
        .ok_or_else(|| eyre!("expected FAILED_PRECONDITION on checkpoint-excluded range"))?;
    assert_eq!(tx_status.code(), Code::FailedPrecondition);
    assert_eq!(
        tx_status
            .get_error_details()
            .error_info()
            .map(|info| info.reason.as_str()),
        Some("CANONICAL_HISTORY_UNAVAILABLE")
    );

    let txids_status = adapter
        .get_taddress_txids(Request::new(excluded_filter))
        .await
        .err()
        .ok_or_else(|| eyre!("expected FAILED_PRECONDITION on checkpoint-excluded txids range"))?;
    assert_eq!(txids_status.code(), Code::FailedPrecondition);
    assert_eq!(
        txids_status
            .get_error_details()
            .error_info()
            .map(|info| info.reason.as_str()),
        Some("CANONICAL_HISTORY_UNAVAILABLE")
    );

    let retained = adapter
        .get_taddress_transactions(Request::new(transparent_history_filter(address, 2, 3)))
        .await?
        .into_inner()
        .collect::<Result<Vec<_>, _>>()
        .await?;
    assert_eq!(
        retained,
        vec![
            lightwalletd::RawTransaction {
                data: vec![0xB2],
                height: 2,
            },
            lightwalletd::RawTransaction {
                data: vec![0xC3],
                height: 3,
            },
        ]
    );
    Ok(())
}

/// A wallet reader that does not declare the post-quantum lookups, as the
/// PostgreSQL one does not, withholds support although its index is READY.
#[tokio::test]
async fn a_wallet_reader_without_post_quantum_lookups_withholds_support() -> Result<()> {
    let (chain, _, _) = pq_history_completeness_fixture()?;
    let activations = Nu8RegtestChain::load()?.activations().clone();
    let mut store = WalletServingStoreFixture::from_chain(&chain, &activations)?;
    let (adapter, _) = counting_utxo_adapter(&mut store, None)?;
    assert_post_quantum_admission(&adapter, UNSPENT_ADDRESS, false).await
}

/// A query wrapper advertises and admits lookups by one answer.
///
/// A generic adapter is not admitted with a wallet address index, so it
/// withholds support although the wrapped pair serves the lookups.
#[tokio::test]
async fn a_wrapped_query_refuses_the_lookups_it_does_not_advertise() -> Result<()> {
    let (chain, _, _) = pq_history_completeness_fixture()?;
    let activations = Nu8RegtestChain::load()?.activations().clone();
    let mut store = WalletServingStoreFixture::from_chain(&chain, &activations)?;
    let slot = WalletServingPairSlot::new(take_pair(&mut store)?);
    let query = WalletServingQuery::from_serving_pair_slot(slot);
    let admitted = LightwalletdGrpcAdapter::from_admitted_compatibility_query(query.clone())?;
    assert_post_quantum_admission(&admitted, UNSPENT_ADDRESS, true).await?;

    let wrapper = DelegatingQuery(query);
    let upgrades = wrapper.served_network_upgrades().await?;
    assert!(upgrades.serves_post_quantum_addresses);
    let generic = LightwalletdGrpcAdapter::new(wrapper);
    assert_post_quantum_admission(&generic, UNSPENT_ADDRESS, false).await
}

#[derive(Clone)]
struct DelegatingQuery(WalletServingQuery<()>);

crate::common::delegate_wallet_query_api!(DelegatingQuery, 0);

/// Support starts at the history floor that keeps the whole NU8 block.
///
/// The stored history starts at height 2, and the first post-quantum coin is
/// in that block. An index that starts one block above NU8 can miss a coin.
/// One that starts at NU8, or one block below it, holds every coin.
#[tokio::test]
async fn post_quantum_support_needs_history_from_the_nu8_block_on() -> Result<()> {
    let (chain, address) = checkpointed_pq_history_fixture()?;
    for (nu8_height, supported) in [(1, false), (2, true), (3, true)] {
        let upgrades = Nu8RegtestChain::load()?
            .activations()
            .activations()
            .iter()
            .cloned()
            .map(|upgrade| {
                let height = if upgrade.name == "NU8" { nu8_height } else { 1 };
                zinder_core::NetworkUpgradeActivation {
                    activation_height: BlockHeight::new(height),
                    ..upgrade
                }
            })
            .collect();
        let activations = NetworkUpgradeActivations::new(Network::ZcashRegtest, upgrades)?;
        let mut store = CanonicalWriterFixture::publish(
            &CanonicalBaseline::new(&chain).with_history_floor(BlockHeight::new(1)),
            &activations,
        )?
        .into_serving_store_fixture()?;
        let adapter = build_wallet_serving_adapter(&mut store)?;
        if !supported {
            assert_post_quantum_admission(&adapter, UNSPENT_ADDRESS, false).await?;
            continue;
        }
        let lightd_info = adapter
            .get_lightd_info(Request::new(lightwalletd::Empty {}))
            .await?
            .into_inner();
        assert!(lightd_info.pq_transparent_support, "NU8 at {nu8_height}");
        // The coin is created in the first stored block and spent in the next.
        let history = adapter
            .get_taddress_transactions(Request::new(transparent_history_filter(
                address.clone(),
                2,
                3,
            )))
            .await?
            .into_inner()
            .map(|row| row.map(|transaction| transaction.height))
            .collect::<Result<Vec<_>, _>>()
            .await?;
        assert_eq!(history, [2, 3], "NU8 at {nu8_height}");
    }
    Ok(())
}

/// A refresh that adds or removes NU8 while `GetLightdInfo` runs gives
/// `pqTransparentSupport` the new schedule, as the next lookup sees it.
/// `pqCompactSupport` is true on both schedules.
#[tokio::test]
async fn lightd_info_takes_post_quantum_address_support_from_the_refreshed_pair() -> Result<()> {
    let with_nu8 = Nu8RegtestChain::load()?.activations().clone();
    let without_nu8 = NetworkUpgradeActivations::new(
        Network::ZcashRegtest,
        with_nu8
            .activations()
            .iter()
            .filter(|upgrade| upgrade.name != "NU8")
            .cloned()
            .collect(),
    )?;
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(1);
    for (before, after, scheduled) in [
        (&with_nu8, &without_nu8, false),
        (&without_nu8, &with_nu8, true),
    ] {
        let mut initial = WalletServingStoreFixture::from_chain(&chain, before)?;
        let mut next = WalletServingStoreFixture::from_chain_after_admitted_live_append(
            &chain.clone().extend_blocks(1),
            before,
            after,
        )?;
        let (canonical, wallet) = initial.take_readers()?;
        let canonical = InstrumentedCanonicalReader::new(canonical)?;
        let refresh = Arc::clone(&canonical.refresh_on_header_read);
        let pair = WalletServingReadPair::new(
            Arc::new(canonical),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?;
        let (slot, updater) =
            WalletServingPairSlot::with_updater(Arc::new(pair), EpochPinRetention::default());
        let query = WalletServingQuery::from_serving_pair_slot(slot);
        *refresh.lock() = Some((updater, take_pair(&mut next)?));
        let before_refresh = query.served_network_upgrades().await?;
        assert_eq!(before_refresh.serves_post_quantum_addresses, !scheduled);
        let adapter = LightwalletdGrpcAdapter::from_admitted_compatibility_query(query)?;

        let lightd_info = adapter
            .get_lightd_info(Request::new(lightwalletd::Empty {}))
            .await?
            .into_inner();

        assert!(refresh.lock().is_none(), "the refresh did not run");
        assert_eq!(lightd_info.pq_transparent_support, scheduled);
        assert!(lightd_info.pq_compact_support);
        assert_post_quantum_admission(&adapter, UNSPENT_ADDRESS, scheduled).await?;
    }
    Ok(())
}

#[tokio::test]
async fn post_quantum_history_allows_floor_at_activation() -> Result<()> {
    let (chain, address) = checkpointed_pq_history_fixture()?;
    let unused = encode_post_quantum_lookup(Network::ZcashRegtest, 1, &[0x99; 32]);
    let upgrades = Nu8RegtestChain::load()?
        .activations()
        .activations()
        .iter()
        .cloned()
        .map(|upgrade| {
            let height = if upgrade.name == "NU8" { 2 } else { 1 };
            zinder_core::NetworkUpgradeActivation {
                activation_height: BlockHeight::new(height),
                ..upgrade
            }
        })
        .collect();
    let activations = NetworkUpgradeActivations::new(Network::ZcashRegtest, upgrades)?;

    // floor == activation (height 2): retained range is permitted on both RPCs.
    let mut at_activation_store = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).with_history_floor(BlockHeight::new(1)),
        &activations,
    )?
    .into_serving_store_fixture()?;
    let at_activation_adapter = build_wallet_serving_adapter(&mut at_activation_store)?;
    for rows in open_history(&at_activation_adapter, &address, 2, Some(3)).await? {
        let heights = rows
            .collect::<Result<Vec<_>, _>>()
            .await?
            .into_iter()
            .map(|tx| tx.height)
            .collect::<Vec<_>>();
        assert_eq!(heights, [2, 3]);
    }
    for mut rows in open_history(&at_activation_adapter, &unused, 2, Some(3)).await? {
        assert!(rows.next().await.is_none());
    }
    // start < floor still fails with FAILED_PRECONDITION / CANONICAL_HISTORY_UNAVAILABLE.
    let excluded_filter = transparent_history_filter(address, 1, 3);
    for status in [
        at_activation_adapter
            .get_taddress_transactions(Request::new(excluded_filter.clone()))
            .await
            .err()
            .ok_or_else(|| eyre!("expected FAILED_PRECONDITION for start < floor"))?,
        at_activation_adapter
            .get_taddress_txids(Request::new(excluded_filter))
            .await
            .err()
            .ok_or_else(|| eyre!("expected FAILED_PRECONDITION for txids start < floor"))?,
    ] {
        assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
        assert_eq!(
            status
                .get_error_details()
                .error_info()
                .map(|info| info.reason.as_str()),
            Some("CANONICAL_HISTORY_UNAVAILABLE"),
            "{status:?}"
        );
    }
    Ok(())
}

fn writer_status_snapshot(
    writer: &CanonicalWriterFixture,
) -> Result<zinder_proto::v1::ingest::CanonicalWriterStatusResponse> {
    let primary = writer.canonical_primary()?;
    Ok(writer_status_for_fence(
        primary.event_fence(),
        Network::ZcashRegtest,
        primary.network_upgrade_schedule(),
    ))
}

async fn spawn_canonical_control_server(
    initial: zinder_proto::v1::ingest::CanonicalWriterStatusResponse,
) -> Result<(
    Arc<parking_lot::Mutex<zinder_proto::v1::ingest::CanonicalWriterStatusResponse>>,
    zinder_runtime::CanonicalWriterStatusClient,
    tokio::task::JoinHandle<std::result::Result<(), tonic::transport::Error>>,
)> {
    let status_cell = Arc::new(parking_lot::Mutex::new(initial));
    let control = MutableCanonicalControl {
        status: Arc::clone(&status_cell),
    };
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(
        Server::builder()
            .add_service(CanonicalControlServer::new(control))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let client =
        zinder_runtime::CanonicalWriterStatusClient::connect(&format!("http://{addr}"), None)
            .await?;
    Ok((status_cell, client, server))
}

#[tokio::test]
async fn post_quantum_history_verifies_against_live_canonical_writer_when_wallet_pair_lags()
-> Result<()> {
    let (chain, address, _) = pq_history_completeness_fixture()?;
    let activations = Nu8RegtestChain::load()?.activations().clone();
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).through(BlockHeight::new(1)),
        &activations,
    )?;
    writer.append_live_block(&chain)?;
    let (status_cell, writer_client, server) =
        spawn_canonical_control_server(writer_status_snapshot(&writer)?).await?;

    let mut initial = writer.serving_store_fixture()?;
    let (slot, updater) =
        WalletServingPairSlot::with_updater(take_pair(&mut initial)?, EpochPinRetention::default());
    let adapter = LightwalletdGrpcAdapter::from_admitted_compatibility_query(
        WalletServingQuery::from_serving_pair_slot(slot),
    )?
    .with_canonical_writer_status(writer_client);

    // Matching writer tip: default and explicit ends succeed.
    for end in [None, Some(0), Some(2)] {
        for rows in open_history(&adapter, &address, 2, end).await? {
            let txs = rows.collect::<Result<Vec<_>, _>>().await?;
            assert_eq!(txs.len(), 1);
            assert_eq!(txs[0].height, 2);
        }
    }

    // Writer advances to height 3 while the wallet pair lags at height 2.
    writer.append_live_block(&chain)?;
    *status_cell.lock() = writer_status_snapshot(&writer)?;
    for end in [None, Some(0)] {
        let filter = history_filter_with_end(address.clone(), 2, end);
        assert_history_refused(&adapter, filter, Code::Unavailable).await?;
    }
    for rows in open_history(&adapter, &address, 2, Some(2)).await? {
        let status = rows
            .collect::<Result<Vec<_>, _>>()
            .await
            .err()
            .ok_or_else(|| eyre!("unsettled end succeeded on lagging wallet pair"))?;
        assert_eq!(status.code(), Code::Unavailable);
    }
    for rows in open_history(&adapter, &address, 1, Some(1)).await? {
        let txs = rows.collect::<Result<Vec<_>, _>>().await?;
        assert_eq!(txs.len(), 1);
        assert_eq!(txs[0].height, 1);
    }

    // Publish height 3, then replace it while the wallet pair lags on old height 3.
    let mut extended = writer.serving_store_fixture()?;
    drop(updater.publish(take_pair(&mut extended)?)?);
    let unused = encode_post_quantum_lookup(Network::ZcashRegtest, 1, &[0x99; 32]);
    let empty = open_history(&adapter, &unused, 2, Some(3)).await?;
    let mut partial = open_history(&adapter, &address, 2, Some(3)).await?;
    for rows in &mut partial {
        assert_eq!(rows.next().await.transpose()?.map(|tx| tx.height), Some(2));
    }

    let height = BlockHeight::new(3);
    let fork = chain.fork_at(height)?.extend_blocks(1);
    let hash = fork.tip_hash().ok_or_else(|| eyre!("missing fork tip"))?;
    let coinbase = FixtureTransactionRows::coinbase(
        TransactionId::from_bytes([0x74; 32]),
        height,
        hash,
        vec![4],
    );
    writer.replace_live_blocks(&fork.with_transaction_rows(coinbase), height)?;
    *status_cell.lock() = writer_status_snapshot(&writer)?;
    for mut rows in empty {
        assert_eq!(
            first_stream_error(&mut rows).await?.code(),
            Code::Unavailable
        );
        assert!(rows.next().await.is_none());
    }
    for rows in partial {
        let status = rows.collect::<Result<Vec<_>, _>>().await.err();
        assert_eq!(status.map(|error| error.code()), Some(Code::Unavailable));
    }

    status_cell.lock().fence = None;
    let filter = history_filter_with_end(address, 2, Some(3));
    assert_history_refused(&adapter, filter, Code::Unavailable).await?;
    server.abort();
    Ok(())
}
