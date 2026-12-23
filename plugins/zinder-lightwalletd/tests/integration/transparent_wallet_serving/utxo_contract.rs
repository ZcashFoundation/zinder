use std::{
    collections::{BTreeSet, HashSet},
    time::Duration,
};

use eyre::{Result, ensure, eyre};
use tokio::{net::TcpListener, sync::oneshot};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Server};
use zebra_chain::{
    parameters::NetworkKind as ZebraNetworkKind, transparent::Address as ZebraTransparentAddress,
};
use zinder_core::{
    BlockHeight, Network, TransactionId, TransparentLockHash, TransparentOutPoint,
    TransparentOutputFact, TransparentSpendFact, wire::encode_internal_transaction_id,
};
use zinder_lightwalletd::LightwalletdGrpcAdapter;
use zinder_proto::compat::lightwalletd::{
    self, GetAddressUtxosArg, GetAddressUtxosReply,
    compact_tx_streamer_client::CompactTxStreamerClient,
};
use zinder_query::{
    EpochPinRetention, RocksDbCanonicalReader, RocksDbWalletReader, WalletServingPairSlot,
    WalletServingQuery, WalletServingReadPair,
};
use zinder_store::{CanonicalReorgPolicy, RawBlobRetention};
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, FixtureTransactionRows,
    WalletServingStoreFixture, sample_regtest_upgrade_activations,
};

/// Independent expected unspent output specification used to verify listener
/// replies without deriving expectations from the Zinder serving path.
#[derive(Clone, Debug)]
struct ExpectedUtxoSpec {
    address: String,
    script: Vec<u8>,
    txid: TransactionId,
    tx_index: u32,
    output_index: u32,
    value_zat: u64,
    height: u32,
    spent: bool,
}

struct DeterministicUtxoDataset {
    chain: ChainFixture,
    busy_addresses: Vec<String>,
    sparse_addresses: Vec<String>,
    records: Vec<ExpectedUtxoSpec>,
}

struct UtxoQueryCase<'a> {
    label: &'a str,
    addresses: Vec<String>,
    start_height: u64,
    max_entries: u32,
}

struct LoopbackWalletServer {
    client: CompactTxStreamerClient<Channel>,
    shutdown_tx: oneshot::Sender<()>,
    server_task: tokio::task::JoinHandle<std::result::Result<(), tonic::transport::Error>>,
}

impl LoopbackWalletServer {
    async fn start(adapter: LightwalletdGrpcAdapter<WalletServingQuery<()>>) -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let listen_addr = listener.local_addr()?;
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let server_task = tokio::spawn(async move {
            Server::builder()
                .add_service(adapter.into_server())
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
                    let _ = shutdown_rx.await;
                })
                .await
        });
        let client = CompactTxStreamerClient::connect(format!("http://{listen_addr}")).await?;
        Ok(Self {
            client,
            shutdown_tx,
            server_task,
        })
    }

    async fn shutdown(self) -> Result<()> {
        drop(self.client);
        let _ = self.shutdown_tx.send(());
        self.server_task.await??;
        Ok(())
    }
}

fn seeded_transparent_address(seed: u32) -> ZebraTransparentAddress {
    let mut hash = [0_u8; 20];
    hash[..4].copy_from_slice(&seed.to_be_bytes());
    hash[19] = 0xA5;
    ZebraTransparentAddress::from_pub_key_hash(ZebraNetworkKind::Regtest, hash)
}

fn seeded_txid(height: u32, tx_index: u32, tag: u8) -> TransactionId {
    let mut bytes = [tag; 32];
    bytes[..4].copy_from_slice(&height.to_be_bytes());
    bytes[4..8].copy_from_slice(&tx_index.to_be_bytes());
    TransactionId::from_bytes(bytes)
}

fn build_deterministic_dataset() -> Result<DeterministicUtxoDataset> {
    let busy: Vec<ZebraTransparentAddress> = (1..=4).map(seeded_transparent_address).collect();
    let sparse: Vec<ZebraTransparentAddress> =
        (101..=104).map(seeded_transparent_address).collect();
    let mut chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(5);
    let mut records = Vec::new();

    for height in 1..=5_u32 {
        let block = chain
            .block_at(BlockHeight::new(height))
            .ok_or_else(|| eyre!("missing block at height {height}"))?
            .clone();
        let coinbase_id = seeded_txid(height, 0, 0xC0);
        chain = chain.with_transaction_rows(FixtureTransactionRows::coinbase(
            coinbase_id,
            block.height,
            block.hash,
            vec![0x01, 0x00, 0x00, u8::try_from(height).unwrap_or(u8::MAX)],
        ));
        for tx_index in 1..=2_u32 {
            let tx_id = seeded_txid(height, tx_index, 0x3C);
            let raw = format!("utxo-fixture-h{height}-t{tx_index}").into_bytes();
            let mut tx_rows = FixtureTransactionRows::from_raw_transaction(
                tx_id,
                block.height,
                block.hash,
                tx_index,
                raw,
            );
            let mut tx_outputs = Vec::new();
            for output_index in 0..2_u32 {
                let addr_idx = usize::try_from((height + tx_index + output_index) % 4)?;
                let addr = busy[addr_idx];
                let script = addr.script().as_raw_bytes().to_vec();
                let zatoshis = u64::from(height) * 1_000
                    + u64::from(tx_index) * 100
                    + u64::from(output_index) * 10
                    + 7;
                tx_outputs.push(TransparentOutputFact::script(
                    output_index,
                    zatoshis,
                    script.clone(),
                ));
                records.push(ExpectedUtxoSpec {
                    address: addr.to_string(),
                    script,
                    txid: tx_id,
                    tx_index,
                    output_index,
                    value_zat: zatoshis,
                    height,
                    spent: false,
                });
            }
            tx_rows.facts.public_facts.counts.transparent_output_count =
                u32::try_from(tx_outputs.len())?;
            tx_rows.facts.transparent_outputs = tx_outputs;
            chain = chain.with_transaction_rows(tx_rows);
        }
    }

    let chain = attach_fixture_spends(chain, &mut records)?;
    Ok(DeterministicUtxoDataset {
        chain,
        busy_addresses: busy.iter().map(ToString::to_string).collect(),
        sparse_addresses: sparse.iter().map(ToString::to_string).collect(),
        records,
    })
}

fn attach_fixture_spends(
    mut chain: ChainFixture,
    records: &mut [ExpectedUtxoSpec],
) -> Result<ChainFixture> {
    let spend_block = chain
        .block_at(BlockHeight::new(4))
        .ok_or_else(|| eyre!("missing block at height 4"))?
        .clone();
    let spender_txid = seeded_txid(4, 3, 0x5E);
    chain = chain.with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
        spender_txid,
        spend_block.height,
        spend_block.hash,
        3,
        b"utxo-fixture-spender".to_vec(),
    ));
    for (input_index, record_idx) in [0_usize, 5_usize].into_iter().enumerate() {
        let target = records
            .get_mut(record_idx)
            .ok_or_else(|| eyre!("missing record {record_idx}"))?;
        let created_block = chain
            .block_at(BlockHeight::new(target.height))
            .ok_or_else(|| eyre!("missing block at height {}", target.height))?
            .clone();
        target.spent = true;
        chain = chain.with_transparent_spend_fact(TransparentSpendFact::new(
            TransparentOutPoint::new(target.txid, target.output_index),
            u32::try_from(input_index)?,
            spender_txid,
            3,
            spend_block.height,
            spend_block.hash,
            target.value_zat,
            TransparentLockHash::of_script_pub_key(&target.script),
            created_block.height,
            created_block.hash,
        ));
    }
    Ok(chain)
}

fn expected_replies_for(
    records: &[ExpectedUtxoSpec],
    selectors: &[String],
    start_height: u64,
    max_entries: u32,
) -> Result<Vec<GetAddressUtxosReply>> {
    let selected: HashSet<&str> = selectors.iter().map(String::as_str).collect();
    let mut matching: Vec<&ExpectedUtxoSpec> = records
        .iter()
        .filter(|spec| {
            !spec.spent
                && selected.contains(spec.address.as_str())
                && u64::from(spec.height) >= start_height
        })
        .collect();
    matching.sort_by_key(|spec| (spec.height, spec.tx_index, spec.output_index));

    let cap = usize::try_from(max_entries)?;
    let mut kept = Vec::new();
    let mut idx = 0_usize;
    while idx < matching.len() {
        let height = matching[idx].height;
        let mut group_end = idx;
        while group_end < matching.len() && matching[group_end].height == height {
            group_end += 1;
        }
        let group_len = group_end - idx;
        if cap > 0 && !kept.is_empty() && kept.len() + group_len > cap {
            break;
        }
        for spec in &matching[idx..group_end] {
            kept.push(GetAddressUtxosReply {
                address: spec.address.clone(),
                txid: encode_internal_transaction_id(spec.txid).to_vec(),
                index: i32::try_from(spec.output_index)?,
                script: spec.script.clone(),
                value_zat: i64::try_from(spec.value_zat)?,
                height: u64::from(spec.height),
                pq: None,
            });
        }
        if cap > 0 && kept.len() >= cap {
            break;
        }
        idx = group_end;
    }
    Ok(kept)
}

fn selectors_of_len(dataset: &DeterministicUtxoDataset, count: usize) -> Vec<String> {
    let mut list = Vec::with_capacity(count);
    let busy_count = dataset.busy_addresses.len();
    for pos in 0..count {
        if pos == 0 || pos == 15 || pos == 16 || pos == 255 || pos == 256 || pos + 1 == count {
            list.push(dataset.busy_addresses[pos % busy_count].clone());
        } else {
            let seed = 10_000_u32.saturating_add(u32::try_from(pos).unwrap_or(u32::MAX));
            list.push(seeded_transparent_address(seed).to_string());
        }
    }
    list
}

async fn assert_unary_and_stream_match(
    client: &mut CompactTxStreamerClient<Channel>,
    records: &[ExpectedUtxoSpec],
    case: &UtxoQueryCase<'_>,
) -> Result<()> {
    let expected = expected_replies_for(
        records,
        &case.addresses,
        case.start_height,
        case.max_entries,
    )?;
    let arg = GetAddressUtxosArg {
        addresses: case.addresses.clone(),
        start_height: case.start_height,
        max_entries: case.max_entries,
    };

    let unary = client
        .get_address_utxos(arg.clone())
        .await
        .map_err(|status| eyre!("unary {} failed: {status:?}", case.label))?
        .into_inner()
        .address_utxos;
    assert_eq!(unary, expected, "unary mismatch for {}", case.label);

    let mut stream = client
        .get_address_utxos_stream(arg)
        .await
        .map_err(|status| eyre!("stream open {} failed: {status:?}", case.label))?
        .into_inner();
    let mut streamed = Vec::new();
    while let Some(reply) = stream
        .message()
        .await
        .map_err(|status| eyre!("stream item {} failed: {status:?}", case.label))?
    {
        streamed.push(reply);
    }
    assert_eq!(streamed, expected, "stream mismatch for {}", case.label);
    Ok(())
}

fn open_serving_pair(
    store_fixture: &mut WalletServingStoreFixture,
) -> Result<std::sync::Arc<WalletServingReadPair>> {
    let (canonical_reader, wallet_reader) = store_fixture.take_readers()?;
    Ok(std::sync::Arc::new(WalletServingReadPair::new(
        std::sync::Arc::new(RocksDbCanonicalReader::new(canonical_reader)?),
        std::sync::Arc::new(RocksDbWalletReader::new(wallet_reader)),
    )?))
}

#[tokio::test]
async fn indexed_utxo_rows_match_fixture() -> Result<()> {
    let dataset = build_deterministic_dataset()?;
    let activations = sample_regtest_upgrade_activations();
    let mut store_fixture = WalletServingStoreFixture::from_chain(&dataset.chain, &activations)?;
    let pair = open_serving_pair(&mut store_fixture)?;
    let query = WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(pair));
    let adapter = LightwalletdGrpcAdapter::from_admitted_compatibility_query(query)?;
    let mut loopback = LoopbackWalletServer::start(adapter).await?;

    let lightd = loopback
        .client
        .get_lightd_info(lightwalletd::Empty {})
        .await?
        .into_inner();
    ensure!(
        lightd.taddr_support,
        "indexed wallet listener must advertise taddr_support"
    );
    assert_eq!(lightd.block_height, 5);
    assert_eq!(lightd.chain_name, "test");

    let cases = vec![
        UtxoQueryCase {
            label: "duplicates-and-sparse",
            addresses: vec![
                dataset.busy_addresses[0].clone(),
                dataset.sparse_addresses[0].clone(),
                dataset.busy_addresses[0].clone(),
                dataset.busy_addresses[1].clone(),
                dataset.busy_addresses[0].clone(),
            ],
            start_height: 0,
            max_entries: 0,
        },
        UtxoQueryCase {
            label: "sparse-only",
            addresses: dataset.sparse_addresses.clone(),
            start_height: 0,
            max_entries: 0,
        },
        UtxoQueryCase {
            label: "start-height-3",
            addresses: dataset.busy_addresses.clone(),
            start_height: 3,
            max_entries: 0,
        },
        UtxoQueryCase {
            label: "start-height-tip",
            addresses: dataset.busy_addresses.clone(),
            start_height: 5,
            max_entries: 0,
        },
        UtxoQueryCase {
            label: "start-height-above-tip",
            addresses: dataset.busy_addresses.clone(),
            start_height: 6,
            max_entries: 0,
        },
        UtxoQueryCase {
            label: "max-entries-height-complete",
            addresses: dataset.busy_addresses.clone(),
            start_height: 1,
            max_entries: 5,
        },
    ];
    for case in &cases {
        assert_unary_and_stream_match(&mut loopback.client, &dataset.records, case).await?;
    }

    for count in [1_usize, 16, 17, 256, 257, 10_000] {
        let label = format!("selector-count-{count}");
        let case = UtxoQueryCase {
            label: &label,
            addresses: selectors_of_len(&dataset, count),
            start_height: 0,
            max_entries: 0,
        };
        assert_unary_and_stream_match(&mut loopback.client, &dataset.records, &case).await?;
    }

    loopback.shutdown().await
}

fn attach_single_output_at_height(
    chain: ChainFixture,
    height: u32,
    recipient_seed: u32,
    tx_tag: u8,
    zatoshis: u64,
) -> Result<(ChainFixture, ExpectedUtxoSpec)> {
    let block = chain
        .block_at(BlockHeight::new(height))
        .ok_or_else(|| eyre!("missing block {height}"))?
        .clone();
    let coinbase_id = seeded_txid(height, 0, tx_tag.wrapping_add(0x40));
    let chain = chain.with_transaction_rows(FixtureTransactionRows::coinbase(
        coinbase_id,
        block.height,
        block.hash,
        vec![0x01, 0x00, 0x00, u8::try_from(height).unwrap_or(u8::MAX)],
    ));
    let recipient = seeded_transparent_address(recipient_seed);
    let script = recipient.script().as_raw_bytes().to_vec();
    let tx_id = seeded_txid(height, 1, tx_tag);
    let mut tx_rows = FixtureTransactionRows::from_raw_transaction(
        tx_id,
        block.height,
        block.hash,
        1,
        format!("height-{height}-tag-{tx_tag}").into_bytes(),
    );
    tx_rows.facts.transparent_outputs =
        vec![TransparentOutputFact::script(0, zatoshis, script.clone())];
    tx_rows.facts.public_facts.counts.transparent_output_count = 1;
    let updated_chain = chain.with_transaction_rows(tx_rows);
    let spec = ExpectedUtxoSpec {
        address: recipient.to_string(),
        script,
        txid: tx_id,
        tx_index: 1,
        output_index: 0,
        value_zat: zatoshis,
        height,
        spent: false,
    };
    Ok((updated_chain, spec))
}

#[tokio::test]
async fn indexed_utxo_listener_reflects_publication_and_reorg() -> Result<()> {
    let activations = sample_regtest_upgrade_activations();
    let base_dataset = build_deterministic_dataset()?;
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&base_dataset.chain)
            .with_settled_tip(BlockHeight::new(4))
            .with_reorg_policy(CanonicalReorgPolicy::new(2)?),
        &activations,
    )?;
    let mut base_fixture = writer.serving_store_fixture()?;
    let (slot, updater) = WalletServingPairSlot::with_updater(
        open_serving_pair(&mut base_fixture)?,
        EpochPinRetention::default().request_scoped(),
    );
    let query = WalletServingQuery::from_serving_pair_slot(slot);
    let adapter = LightwalletdGrpcAdapter::from_admitted_compatibility_query(query)?;
    let mut loopback = LoopbackWalletServer::start(adapter).await?;

    let check = |label| UtxoQueryCase {
        label,
        addresses: base_dataset.busy_addresses.clone(),
        start_height: 0,
        max_entries: 0,
    };
    assert_unary_and_stream_match(
        &mut loopback.client,
        &base_dataset.records,
        &check("before-publication"),
    )
    .await?;

    let (appended_chain, pub_spec) = attach_single_output_at_height(
        base_dataset.chain.clone().extend_blocks(1),
        6,
        1,
        0x71,
        6_666,
    )?;
    let mut appended_records = base_dataset.records.clone();
    appended_records.push(pub_spec);
    writer.append_live_block(&appended_chain)?;
    let mut appended_fixture = writer.serving_store_fixture()?;
    drop(updater.publish(open_serving_pair(&mut appended_fixture)?)?);
    assert_unary_and_stream_match(
        &mut loopback.client,
        &appended_records,
        &check("after-publication"),
    )
    .await?;

    let (reorged_chain, reorg_spec) = attach_single_output_at_height(
        appended_chain
            .fork_at(BlockHeight::new(6))?
            .extend_blocks(1),
        6,
        2,
        0x82,
        9_999,
    )?;
    let mut reorged_records = base_dataset.records.clone();
    reorged_records.push(reorg_spec);
    writer.replace_live_blocks(&reorged_chain, BlockHeight::new(6))?;
    let mut reorged_fixture = writer.serving_store_fixture()?;
    drop(updater.publish(open_serving_pair(&mut reorged_fixture)?)?);
    assert_unary_and_stream_match(
        &mut loopback.client,
        &reorged_records,
        &check("after-reorg"),
    )
    .await?;

    loopback.shutdown().await
}

#[tokio::test]
async fn indexed_utxo_listener_slow_reader_and_cancellation() -> Result<()> {
    let dataset = build_deterministic_dataset()?;
    let activations = sample_regtest_upgrade_activations();
    let mut store_fixture = WalletServingStoreFixture::from_chain(&dataset.chain, &activations)?;
    let pair = open_serving_pair(&mut store_fixture)?;
    let query = WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(pair));
    let adapter = LightwalletdGrpcAdapter::from_admitted_compatibility_query(query)?;
    let mut loopback = LoopbackWalletServer::start(adapter).await?;

    let expected = expected_replies_for(&dataset.records, &dataset.busy_addresses, 0, 0)?;
    ensure!(
        expected.len() >= 10,
        "fixture must emit enough outputs to exercise slow reads and cancellation"
    );

    // Slow reader: read one row, sleep to exercise stream backpressure, then drain.
    let arg = GetAddressUtxosArg {
        addresses: dataset.busy_addresses.clone(),
        start_height: 0,
        max_entries: 0,
    };
    let mut slow_stream = loopback
        .client
        .get_address_utxos_stream(arg.clone())
        .await?
        .into_inner();
    let mut slow_collected = Vec::new();
    if let Some(first_row) = slow_stream.message().await? {
        slow_collected.push(first_row);
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    while let Some(next_row) = slow_stream.message().await? {
        slow_collected.push(next_row);
    }
    assert_eq!(slow_collected, expected);

    // Cancellation: read one row and drop the stream; subsequent calls still succeed.
    let mut cancelled_stream = loopback
        .client
        .get_address_utxos_stream(arg.clone())
        .await?
        .into_inner();
    let first_before_cancel = cancelled_stream
        .message()
        .await?
        .ok_or_else(|| eyre!("expected first row before cancellation"))?;
    assert_eq!(first_before_cancel, expected[0]);
    drop(cancelled_stream);

    let after_cancel = loopback
        .client
        .get_address_utxos(arg)
        .await?
        .into_inner()
        .address_utxos;
    assert_eq!(after_cancel, expected);
    let unique_heights: BTreeSet<u64> = after_cancel.iter().map(|row| row.height).collect();
    assert_eq!(unique_heights.len(), 5);

    loopback.shutdown().await
}
