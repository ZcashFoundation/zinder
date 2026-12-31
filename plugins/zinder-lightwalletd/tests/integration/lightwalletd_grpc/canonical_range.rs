mod admission;
mod high_concurrency;
pub(crate) mod reorg_contract;
mod tail_identity;
mod tip_clamp;
mod wire_splice_parity;

use super::{
    DrainedBlockRange, EpochPinRecorder, assert_one_linked_chain, assert_stream_ended_with,
    block_range_request, damage_compact_block_row, drain_slowly, fixture_block,
};
use eyre::eyre;
use http_body_util::BodyExt as _;
use prost::Message;
use std::{num::NonZeroU32, path::Path, sync::Arc, time::Duration};
use tokio::{net::TcpListener, task::JoinHandle};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Code,
    body::Body,
    codegen::{Bytes, Service as _, http},
    transport::{Channel, Server, server::Router},
};
use zinder_core::{
    BlockHeight, BlockHeightRange, BlockId, CompactBlock, CompactChainMetadata,
    CompactSaplingOutput, CompactSaplingSpend, CompactShieldedAction, CompactTransaction,
    CompactTransactionData, CompactTransparentInput, CompactTransparentOutput, Network,
    TransactionId, wire::encode_internal_block_hash,
};
use zinder_lightwalletd::{
    BLOCK_RANGE_FIRST_CHUNK_MAX_BYTES, CanonicalReaderSlot, LightwalletdGrpcAdapter,
};
use zinder_proto::compat::lightwalletd::{
    self, PoolType, compact_tx_streamer_client::CompactTxStreamerClient,
};
use zinder_query::{
    RocksDbCanonicalReader, RocksDbWalletReader, WalletServingPairSlot, WalletServingQuery,
    WalletServingReadPair,
};
use zinder_runtime::ResponseCompression;
use zinder_store::RawBlobRetention;
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, FixtureBlock, FixtureTransactionRows,
    WalletServingStoreFixture, sample_regtest_upgrade_activations,
};

const NETWORK: Network = Network::ZcashRegtest;
const SETTLED_END: u32 = 3;
const SETTLED_CHUNK_END: u32 = 1_000;
const SUBSET_SETTLED_END: u32 = 5;
const SUBSET_IRONWOOD_ACTIVATION: u32 = 4;

struct ReaderFixture {
    reader: Arc<RocksDbCanonicalReader>,
    query: WalletServingQuery<()>,
    _paths: WalletServingStoreFixture,
}

impl ReaderFixture {
    fn new(mut paths: WalletServingStoreFixture) -> eyre::Result<Self> {
        let (mut canonical, wallet) = paths.take_readers()?;
        canonical.try_catch_up()?;
        let reader = Arc::new(RocksDbCanonicalReader::new(canonical)?);
        let pair =
            WalletServingReadPair::new(reader.clone(), Arc::new(RocksDbWalletReader::new(wallet)))?;
        let query =
            WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(Arc::new(pair)));
        Ok(Self {
            reader,
            query,
            _paths: paths,
        })
    }
}

struct Endpoint {
    client: CompactTxStreamerClient<Channel>,
    task: JoinHandle<Result<(), tonic::transport::Error>>,
}

impl Endpoint {
    async fn start(router: Router) -> eyre::Result<Self> {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let addr = listener.local_addr()?;
        let task = tokio::spawn(router.serve_with_incoming(TcpListenerStream::new(listener)));
        let client = CompactTxStreamerClient::connect(format!("http://{addr}")).await?;
        Ok(Self { client, task })
    }

    async fn blocks(
        &mut self,
        request: lightwalletd::BlockRange,
    ) -> eyre::Result<Vec<lightwalletd::CompactBlock>> {
        let stream = self.client.get_block_range(request).await?.into_inner();
        let drained = drain_slowly(stream).await;
        if let Some(status) = drained.ending {
            return Err(status.into());
        }
        Ok(drained.blocks)
    }
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn writer(chain: &ChainFixture) -> eyre::Result<CanonicalWriterFixture> {
    CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(chain).with_settled_tip(BlockHeight::new(SETTLED_END)),
        &sample_regtest_upgrade_activations(),
    )
}

fn handoff_writer(chain: &ChainFixture) -> eyre::Result<CanonicalWriterFixture> {
    CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(chain).with_settled_tip(BlockHeight::new(SETTLED_CHUNK_END)),
        &sample_regtest_upgrade_activations(),
    )
}

fn direct_recorder(query: WalletServingQuery<()>) -> EpochPinRecorder<WalletServingQuery<()>> {
    let mut recorder = EpochPinRecorder::new(query);
    recorder.expose_encoded_range = true;
    recorder
}

fn wallet_chain(spend_count: usize) -> eyre::Result<ChainFixture> {
    let chain = ChainFixture::new(NETWORK)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(6);
    let block = fixture_block(&chain, BlockHeight::new(2))?;
    let txid = TransactionId::from_bytes([17; 32]);
    let mut rows = FixtureTransactionRows::from_raw_transaction(
        txid,
        block.height,
        block.hash,
        0,
        b"canonical range wallet lookup",
    );
    rows.facts.public_facts.counts.sapling_spend_count = u32::try_from(spend_count)?;
    let compact = CompactBlock::new(
        BlockId::new(block.height, block.hash),
        block.parent_hash,
        block.block_time_seconds,
        vec![CompactTransaction {
            index: 0,
            transaction_id: txid,
            data: CompactTransactionData {
                sapling_spends: vec![
                    CompactSaplingSpend {
                        nullifier: [11; 32],
                    };
                    spend_count
                ],
                ..Default::default()
            },
        }],
        CompactChainMetadata {
            sapling_commitment_tree_size: 0,
            orchard_commitment_tree_size: 0,
            ironwood_commitment_tree_size: 0,
        },
    )?;
    Ok(chain
        .with_transaction_rows(rows)
        .with_compact_block_artifact(compact))
}

#[tokio::test]
async fn generated_wallet_clients_cross_the_settled_boundary_in_both_directions() -> eyre::Result<()>
{
    let chain = wallet_chain(1)?;
    let store = ReaderFixture::new(writer(&chain)?.into_serving_store_fixture()?)?;
    let recorder = direct_recorder(store.query.clone());
    let mut wallet = Endpoint::start(
        Server::builder().add_service(LightwalletdGrpcAdapter::new(recorder.clone()).into_server()),
    )
    .await?;
    let mut light_wallet = Endpoint::start(
        Server::builder().add_service(
            crate::common::light_wallet_adapter(CanonicalReaderSlot::new(store.reader.clone()))?
                .into_server(),
        ),
    )
    .await?;
    let mut stock = Endpoint::start(Server::builder().add_service(
        LightwalletdGrpcAdapter::new(EpochPinRecorder::new(store.query)).into_server(),
    ))
    .await?;
    for (first, last) in [(1, 6), (6, 1)] {
        let req = block_range_request(first, last);
        let expected = stock.blocks(req.clone()).await?;
        assert_one_linked_chain(&expected, first, last);
        assert_eq!(wallet.blocks(req.clone()).await?, expected);
        assert_eq!(light_wallet.blocks(req).await?, expected);
    }
    assert_eq!(
        recorder.recorded_compact_block_ranges(),
        [] as [BlockHeightRange; 0]
    );

    check_other_wallet_calls(&mut wallet, &mut stock, &mut light_wallet, &recorder).await
}

#[allow(
    deprecated,
    reason = "Compatibility covers the legacy nullifier RPC used by existing wallets."
)]
async fn check_other_wallet_calls(
    wallet: &mut Endpoint,
    stock: &mut Endpoint,
    light_wallet: &mut Endpoint,
    recorder: &EpochPinRecorder<WalletServingQuery<()>>,
) -> eyre::Result<()> {
    let mut explicit = block_range_request(2, 2);
    explicit.pool_types = vec![PoolType::Transparent as i32];
    assert_ne!(
        stock.blocks(explicit.clone()).await?,
        stock.blocks(block_range_request(2, 2)).await?
    );
    assert_eq!(
        wallet.blocks(explicit.clone()).await?,
        stock.blocks(explicit).await?
    );
    let fallback_before_nullifiers = recorder.recorded_compact_block_ranges().len();
    for (first, last) in [(1, 6), (6, 1)] {
        let request = block_range_request(first, last);
        let expected = drain_slowly(
            stock
                .client
                .get_block_range_nullifiers(request.clone())
                .await?
                .into_inner(),
        )
        .await;
        let actual = drain_slowly(
            wallet
                .client
                .get_block_range_nullifiers(request)
                .await?
                .into_inner(),
        )
        .await;
        assert!(actual.ending.is_none() && expected.ending.is_none());
        assert_eq!(actual.blocks, expected.blocks);
    }
    assert_eq!(
        recorder.recorded_compact_block_ranges().len(),
        fallback_before_nullifiers
    );
    let tx = lightwalletd::TxFilter {
        hash: vec![17; 32],
        ..Default::default()
    };
    assert_eq!(
        wallet
            .client
            .get_transaction(tx.clone())
            .await?
            .into_inner()
            .data,
        b"canonical range wallet lookup"
    );
    assert_eq!(
        light_wallet
            .client
            .get_transaction(tx)
            .await?
            .into_inner()
            .data,
        b"canonical range wallet lookup"
    );
    Ok(())
}

#[tokio::test]
async fn descending_gap_retry_delivers_every_previously_checked_retained_block() -> eyre::Result<()>
{
    let chain = ChainFixture::new(NETWORK).extend_blocks(6_100);
    let baseline = CanonicalBaseline::new(&chain);
    let activations = sample_regtest_upgrade_activations();
    let before = ReaderFixture::new(
        CanonicalWriterFixture::publish(&baseline, &activations)?.into_serving_store_fixture()?,
    )?;
    let after = ReaderFixture::new(
        CanonicalWriterFixture::publish(
            &baseline.with_history_floor(BlockHeight::new(10)),
            &activations,
        )?
        .into_serving_store_fixture()?,
    )?;
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let recorder = direct_recorder(before.query.clone())
        .with_later_views(vec![after.query])
        .with_later_chunk_gate(gate.clone());
    let mut endpoint = Endpoint::start(
        Server::builder().add_service(LightwalletdGrpcAdapter::new(recorder.clone()).into_server()),
    )
    .await?;
    let stream = endpoint
        .client
        .get_block_range(block_range_request(1_010, 1))
        .await?
        .into_inner();
    super::later_chunk_read_at_gate(&recorder).await?;
    recorder.advance_view();
    gate.add_permits(1);
    let received = drain_slowly(stream).await;
    assert_stream_ended_with(received.ending.as_ref(), Code::NotFound);
    assert_one_linked_chain(&received.blocks, 1_010, 11);
    Ok(())
}

async fn crossing_a_replaced_live_suffix(
    replacement_tip: u32,
    expected_status: Code,
) -> eyre::Result<()> {
    const TIP: u32 = 2_015;
    const FORK: u32 = 1_998;
    const PREFIX_END: u64 = 2_000;
    let mut chain = ChainFixture::new(NETWORK)
        .with_raw_blob_retention(RawBlobRetention::None)
        .extend_blocks(TIP);
    for height_num in FORK..=TIP {
        let block = fixture_block(&chain, BlockHeight::new(height_num))?;
        let mut hash = [17; 32];
        hash[..4].copy_from_slice(&height_num.to_be_bytes());
        chain = chain.with_transaction_rows(FixtureTransactionRows::coinbase(
            TransactionId::from_bytes(hash),
            block.height,
            block.hash,
            format!("coinbase-{height_num}").into_bytes(),
        ));
    }
    let replacement = chain
        .fork_at(BlockHeight::new(FORK))?
        .extend_blocks(replacement_tip - FORK + 1);
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(FORK - 1)),
        &sample_regtest_upgrade_activations(),
    )?;
    let before = ReaderFixture::new(writer.serving_store_fixture()?)?;
    writer.replace_live_blocks(&replacement, BlockHeight::new(FORK))?;
    let after = ReaderFixture::new(writer.into_serving_store_fixture()?)?;
    // Two chunks (1..=1_000 opening + 1_001..=2_000 steady-state) read `before`;
    // chunk 3 hits `after`.
    let recorder =
        direct_recorder(before.query.clone()).with_later_views(vec![before.query, after.query]);
    let mut endpoint = Endpoint::start(
        Server::builder().add_service(LightwalletdGrpcAdapter::new(recorder.clone()).into_server()),
    )
    .await?;
    let stream = endpoint
        .client
        .get_block_range(block_range_request(1, u64::from(TIP)))
        .await?
        .into_inner();
    let drained = drain_slowly(stream).await;
    assert_stream_ended_with(drained.ending.as_ref(), expected_status);
    let last = drained
        .blocks
        .last()
        .ok_or_else(|| eyre!("missing original prefix before fork"))?
        .height;
    assert_eq!(last, PREFIX_END);
    assert_one_linked_chain(&drained.blocks, 1, last);
    for returned in drained.blocks {
        let original = fixture_block(&chain, BlockHeight::new(u32::try_from(returned.height)?))?;
        assert_eq!(returned.hash, encode_internal_block_hash(original.hash));
    }
    Ok(())
}

#[tokio::test]
async fn crossing_into_a_replaced_live_chunk_aborts_before_a_forked_block_is_sent()
-> eyre::Result<()> {
    crossing_a_replaced_live_suffix(2_015, Code::Aborted).await
}

#[tokio::test]
async fn crossing_into_a_shorter_live_view_ends_out_of_range_before_the_missing_chunk()
-> eyre::Result<()> {
    crossing_a_replaced_live_suffix(1_999, Code::OutOfRange).await
}

const SETTLED_OPENING_CHUNK_END: u32 = 1_000;

async fn stream_settled_prefix(
    endpoint: &mut Endpoint,
    recorder: &EpochPinRecorder<WalletServingQuery<()>>,
    tip: u32,
) -> eyre::Result<(
    tonic::Streaming<lightwalletd::CompactBlock>,
    Vec<lightwalletd::CompactBlock>,
)> {
    let mut stream = endpoint
        .client
        .get_block_range(block_range_request(1, u64::from(tip)))
        .await?
        .into_inner();
    let mut prefix = Vec::with_capacity(usize::try_from(SETTLED_OPENING_CHUNK_END)?);
    for _ in 0..SETTLED_OPENING_CHUNK_END {
        prefix.push(
            stream
                .message()
                .await?
                .ok_or_else(|| eyre!("range ended inside its settled prefix"))?,
        );
    }
    assert_one_linked_chain(&prefix, 1, u64::from(SETTLED_OPENING_CHUNK_END));
    super::later_chunk_read_at_gate(recorder).await?;
    Ok((stream, prefix))
}

#[tokio::test]
async fn retiring_the_epoch_during_a_covered_later_chunk_reads_the_linked_current_range()
-> eyre::Result<()> {
    const TIP: u32 = 1_005;
    let chain = ChainFixture::new(NETWORK).extend_blocks(TIP + 1);
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain)
            .through(BlockHeight::new(TIP))
            .with_settled_tip(BlockHeight::new(SETTLED_CHUNK_END)),
        &sample_regtest_upgrade_activations(),
    )?;
    let before = ReaderFixture::new(writer.serving_store_fixture()?)?;
    writer.append_live_block(&chain)?;
    let after = ReaderFixture::new(writer.into_serving_store_fixture()?)?;
    let recorder = direct_recorder(before.query).with_later_views(vec![after.query]);
    let mut endpoint = Endpoint::start(
        Server::builder().add_service(LightwalletdGrpcAdapter::new(recorder.clone()).into_server()),
    )
    .await?;
    let received = endpoint
        .blocks(block_range_request(1, u64::from(TIP)))
        .await?;
    assert_one_linked_chain(&received, 1, u64::from(TIP));
    let offered = recorder.offered_compact_block_ranges();
    assert_eq!(offered.len(), 2);
    assert_eq!(
        offered[0],
        BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(SETTLED_CHUNK_END))
    );
    assert!(offered[1].start.value() > 1 && offered[1].start.value() <= SETTLED_CHUNK_END + 1);
    assert_eq!(offered[1].end, BlockHeight::new(TIP));
    assert_eq!(recorder.recorded_epoch_ids().last(), Some(&None));
    Ok(())
}

#[tokio::test]
async fn a_replaced_tail_must_link_to_the_last_settled_block() -> eyre::Result<()> {
    const TIP: u32 = 1_015;
    const OPENING_END: u32 = 1_000;
    let chain = ChainFixture::new(NETWORK).extend_blocks(TIP);
    let publish_at = |target: &ChainFixture| -> eyre::Result<ReaderFixture> {
        let writer = CanonicalWriterFixture::publish(
            &CanonicalBaseline::new(target)
                .with_settled_tip(BlockHeight::new(OPENING_END))
                .with_reorg_policy(zinder_store::CanonicalReorgPolicy::new(TIP)?),
            &sample_regtest_upgrade_activations(),
        )?;
        ReaderFixture::new(writer.into_serving_store_fixture()?)
    };
    let initial = publish_at(&chain)?;

    for fork in [OPENING_END, OPENING_END + 1] {
        let branch = chain
            .fork_at(BlockHeight::new(fork))?
            .extend_blocks(TIP - fork + 1);
        let replacement = publish_at(&branch)?;
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let recorder = direct_recorder(initial.query.clone())
            .with_later_views(vec![replacement.query])
            .with_later_chunk_gate(gate.clone());
        let mut endpoint = Endpoint::start(
            Server::builder()
                .add_service(LightwalletdGrpcAdapter::new(recorder.clone()).into_server()),
        )
        .await?;
        let (stream, mut prefix) = stream_settled_prefix(&mut endpoint, &recorder, TIP).await?;
        let prefix_end = u32::try_from(
            prefix
                .last()
                .ok_or_else(|| eyre!("missing opening prefix"))?
                .height,
        )?;
        assert_eq!(prefix_end, OPENING_END);
        gate.add_permits(1);
        let tail = drain_slowly(stream).await;
        assert_eq!(
            recorder.offered_compact_block_ranges(),
            [
                BlockHeightRange::inclusive(
                    BlockHeight::new(1),
                    BlockHeight::new(SETTLED_CHUNK_END)
                ),
                BlockHeightRange::inclusive(
                    BlockHeight::new(OPENING_END + 1),
                    BlockHeight::new(TIP)
                ),
            ]
        );
        if fork == OPENING_END {
            assert_eq!(tail.blocks, [] as [lightwalletd::CompactBlock; 0]);
            assert_stream_ended_with(tail.ending.as_ref(), Code::Aborted);
        } else {
            assert!(tail.ending.is_none());
            for block in &tail.blocks {
                let expected =
                    fixture_block(&branch, BlockHeight::new(u32::try_from(block.height)?))?;
                assert_eq!(block.hash, encode_internal_block_hash(expected.hash));
            }
            prefix.extend(tail.blocks);
            assert_one_linked_chain(&prefix, 1, u64::from(TIP));
        }
    }
    Ok(())
}

#[tokio::test]
async fn cancelling_at_the_chunk_handoff_returns_the_only_stream_slot() -> eyre::Result<()> {
    use super::REFUSAL_WAIT;
    const TIP: u32 = 1_015;
    let chain = ChainFixture::new(NETWORK).extend_blocks(TIP);
    let fixture = ReaderFixture::new(handoff_writer(&chain)?.into_serving_store_fixture()?)?;
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let recorder = direct_recorder(fixture.query).with_later_chunk_gate(gate.clone());
    let adapter = LightwalletdGrpcAdapter::new(recorder.clone())
        .with_max_concurrent_block_range_streams(NonZeroU32::MIN)
        .with_block_range_admission_wait(REFUSAL_WAIT);
    let mut endpoint =
        Endpoint::start(Server::builder().add_service(adapter.into_server())).await?;
    let (stream, _) = stream_settled_prefix(&mut endpoint, &recorder, TIP).await?;
    drop(stream);
    let busy = endpoint
        .client
        .get_block_range(block_range_request(1, 1))
        .await;
    assert_eq!(
        busy.err().map(|status| status.code()),
        Some(Code::Unavailable)
    );
    gate.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match endpoint
                .client
                .get_block_range(block_range_request(1, 1))
                .await
            {
                Ok(response) => {
                    let drained = drain_slowly(response.into_inner()).await;
                    assert!(drained.ending.is_none());
                    assert_one_linked_chain(&drained.blocks, 1, 1);
                    return Ok::<_, tonic::Status>(());
                }
                Err(status) if status.code() == Code::Unavailable => tokio::task::yield_now().await,
                Err(status) => return Err(status),
            }
        }
    })
    .await??;
    Ok(())
}

#[tokio::test]
async fn appending_above_a_settled_range_keeps_the_original_request_linked() -> eyre::Result<()> {
    const REQUEST_END: u32 = 1_005;
    let chain = ChainFixture::new(NETWORK).extend_blocks(REQUEST_END + 1);
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain)
            .through(BlockHeight::new(REQUEST_END))
            .with_settled_tip(BlockHeight::new(REQUEST_END - 5)),
        &sample_regtest_upgrade_activations(),
    )?;
    let before = ReaderFixture::new(writer.serving_store_fixture()?)?;
    writer.append_live_block(&chain)?;
    let after = ReaderFixture::new(writer.into_serving_store_fixture()?)?;
    let recorder = direct_recorder(before.query).with_later_views(vec![after.query]);
    let mut endpoint = Endpoint::start(
        Server::builder().add_service(LightwalletdGrpcAdapter::new(recorder.clone()).into_server()),
    )
    .await?;
    let received = endpoint
        .blocks(block_range_request(1, u64::from(REQUEST_END)))
        .await?;
    assert_one_linked_chain(&received, 1, u64::from(REQUEST_END));
    let received = endpoint
        .blocks(block_range_request(u64::from(REQUEST_END), 1))
        .await?;
    assert_one_linked_chain(&received, u64::from(REQUEST_END), 1);
    let final_offer = recorder
        .offered_compact_block_ranges()
        .last()
        .copied()
        .ok_or_else(|| eyre!("missing final descending read"))?;
    assert_eq!(final_offer.start, BlockHeight::new(1));
    assert_eq!(recorder.recorded_epoch_ids().last(), Some(&None));
    Ok(())
}

async fn drain_rpc_range(endpoint: &mut Endpoint, first: u64, last: u64) -> DrainedBlockRange {
    match endpoint
        .client
        .get_block_range(block_range_request(first, last))
        .await
    {
        Err(status) => DrainedBlockRange {
            blocks: Vec::new(),
            ending: Some(status),
        },
        Ok(response) => drain_slowly(response.into_inner()).await,
    }
}

#[tokio::test]
async fn a_malformed_live_row_ends_after_the_same_delivered_prefix_as_the_fallback_reader()
-> eyre::Result<()> {
    for (damaged_length, expected_count) in [(1, 0), (BLOCK_RANGE_FIRST_CHUNK_MAX_BYTES + 1, 3)] {
        let chain = wallet_chain(1)?;
        let writer = writer(&chain)?;
        let primary = writer.canonical_primary_path().to_path_buf();
        let paths = writer.into_serving_store_fixture()?;
        damage_compact_block_row(
            &primary,
            BlockHeight::new(4),
            Some(&vec![0; damaged_length]),
        )?;
        let fixture = ReaderFixture::new(paths)?;
        let mut stock = Endpoint::start(
            Server::builder().add_service(
                LightwalletdGrpcAdapter::new(EpochPinRecorder::new(fixture.query.clone()))
                    .into_server(),
            ),
        )
        .await?;
        let mut direct = Endpoint::start(
            Server::builder()
                .add_service(LightwalletdGrpcAdapter::new(fixture.query).into_server()),
        )
        .await?;
        for (start, end, prefix) in [
            (1, 6, expected_count),
            (6, 1, if expected_count == 0 { 0 } else { 2 }),
        ] {
            let expected = drain_rpc_range(&mut stock, start, end).await;
            assert_eq!(expected.blocks.len(), prefix);
            let status = expected
                .ending
                .ok_or_else(|| eyre!("fallback accepted invalid compact bytes"))?;
            let actual = drain_rpc_range(&mut direct, start, end).await;
            assert_eq!(actual.blocks, expected.blocks);
            assert_stream_ended_with(actual.ending.as_ref(), status.code());
        }
    }
    Ok(())
}

#[tokio::test]
async fn damaged_settled_shielded_segment_fails_closed_with_data_loss_in_both_orders()
-> eyre::Result<()> {
    use std::io::{Seek, SeekFrom, Write};

    let chain = ChainFixture::new(NETWORK).extend_blocks(4_196);
    let writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(4_096)),
        &sample_regtest_upgrade_activations(),
    )?;
    let primary = writer.canonical_primary_path().to_path_buf();
    let paths = writer.into_serving_store_fixture()?;
    let shielded_dir = primary.join("segments").join("shielded");
    let segment_path = shielded_dir.join("0000000001-0000004096.zshrng01");
    eyre::ensure!(
        segment_path.exists(),
        "missing settled ZSHRNG01 segment file"
    );
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .open(&segment_path)?;
    file.seek(SeekFrom::Start(64))?;
    file.write_all(&[0xff])?;
    drop(file);

    let fixture = ReaderFixture::new(paths)?;
    let mut direct = Endpoint::start(
        Server::builder().add_service(LightwalletdGrpcAdapter::new(fixture.query).into_server()),
    )
    .await?;
    for (first, last) in [(1, 3), (3, 1)] {
        let drained = drain_rpc_range(&mut direct, first, last).await;
        assert_eq!(drained.blocks, [] as [lightwalletd::CompactBlock; 0]);
        assert_stream_ended_with(drained.ending.as_ref(), Code::DataLoss);
    }
    Ok(())
}

#[allow(
    clippy::disallowed_methods,
    reason = "test inspects or mutates raw RocksDB column families outside the bounded production open path"
)]
fn pad_live_tail_shielded_payload_with_unknown_fields(
    primary: &Path,
    height: BlockHeight,
    min_len: usize,
) -> eyre::Result<Vec<u8>> {
    use sha2::Digest as _;
    let options = rust_rocksdb::Options::default();
    let families = rust_rocksdb::DB::list_cf(&options, primary)?;
    let db = rust_rocksdb::DB::open_cf(&options, primary, &families)?;
    let family = db
        .cf_handle("live_tail_block")
        .ok_or_else(|| eyre!("the canonical primary has no live_tail_block family"))?;
    let encoded = db
        .get_cf(&family, height.value().to_be_bytes())?
        .ok_or_else(|| eyre!("missing live_tail_block row at middle height"))?;
    let body = encoded
        .get(..encoded.len().saturating_sub(32))
        .ok_or_else(|| eyre!("live_tail_block row missing trailer"))?;
    let len_bytes: [u8; 4] = body
        .get(85..89)
        .ok_or_else(|| eyre!("live_tail_block row missing shielded length"))?
        .try_into()?;
    let old_len = usize::try_from(u32::from_be_bytes(len_bytes))?;
    let mut shielded = body
        .get(89..89 + old_len)
        .ok_or_else(|| eyre!("live_tail_block shielded payload truncated"))?
        .to_vec();
    let suffix = &body[89 + old_len..];
    // Unknown varint field 127 is skipped by the typed protobuf decoder.
    while shielded.len() <= min_len {
        shielded.extend_from_slice(&[0xf8, 0x07, 1]);
    }
    let mut updated = Vec::with_capacity(body.len() + shielded.len() + 32);
    updated.extend_from_slice(&body[..85]);
    updated.extend_from_slice(&u32::try_from(shielded.len())?.to_be_bytes());
    updated.extend_from_slice(&shielded);
    updated.extend_from_slice(suffix);
    let digest = sha2::Sha256::digest(&updated);
    updated.extend_from_slice(&digest);
    Ok(updated)
}

#[tokio::test]
async fn unknown_protobuf_fields_in_live_tail_respect_first_chunk_byte_budget() -> eyre::Result<()>
{
    let chain = ChainFixture::new(NETWORK).extend_blocks(6);
    let writer = writer(&chain)?;
    let primary = writer.canonical_primary_path().to_owned();
    let paths = writer.into_serving_store_fixture()?;
    let tail_mid = BlockHeight::new(5);
    let updated_row = pad_live_tail_shielded_payload_with_unknown_fields(
        &primary,
        tail_mid,
        BLOCK_RANGE_FIRST_CHUNK_MAX_BYTES,
    )?;
    damage_compact_block_row(&primary, tail_mid, Some(&updated_row))?;
    let fixture = ReaderFixture::new(paths)?;
    let recorder = direct_recorder(fixture.query);
    let mut wallet = Endpoint::start(
        Server::builder().add_service(LightwalletdGrpcAdapter::new(recorder.clone()).into_server()),
    )
    .await?;
    let asc = wallet.blocks(block_range_request(4, 6)).await?;
    assert_one_linked_chain(&asc, 4, 6);
    assert!(recorder.offered_compact_block_ranges().len() >= 2);
    Ok(())
}

fn dense_history() -> eyre::Result<ChainFixture> {
    let mut chain = ChainFixture::new(NETWORK)
        .with_raw_blob_retention(RawBlobRetention::None)
        .extend_blocks(40);
    for number in 2_u8..=40 {
        let block = fixture_block(&chain, BlockHeight::new(u32::from(number)))?;
        let txid = TransactionId::from_bytes([number; 32]);
        let mut rows = FixtureTransactionRows::from_raw_transaction(
            txid,
            block.height,
            block.hash,
            0,
            [number],
        );
        rows.facts.public_facts.counts.sapling_spend_count = 2048;
        let compact = CompactBlock::new(
            BlockId::new(block.height, block.hash),
            block.parent_hash,
            block.block_time_seconds,
            vec![CompactTransaction {
                index: 0,
                transaction_id: txid,
                data: CompactTransactionData {
                    sapling_spends: vec![
                        CompactSaplingSpend {
                            nullifier: [number; 32]
                        };
                        2048
                    ],
                    ..Default::default()
                },
            }],
            CompactChainMetadata {
                sapling_commitment_tree_size: 0,
                orchard_commitment_tree_size: 0,
                ironwood_commitment_tree_size: 0,
            },
        )?;
        chain = chain
            .with_transaction_rows(rows)
            .with_compact_block_artifact(compact);
    }
    Ok(chain)
}

/// Only a listener with response compression compresses a dense range.
///
/// Without it, a client that advertises `gzip` or `zstd`, as Python grpcio
/// does by default, keeps the direct encoded body.
#[tokio::test]
async fn dense_canonical_range_compresses_only_when_the_listener_enables_it() -> eyre::Result<()> {
    const ACCEPTED: [Option<&str>; 5] = [
        None,
        Some("identity"),
        Some("identity,deflate,gzip"),
        Some("gzip"),
        Some("zstd"),
    ];

    let chain = dense_history()?;
    let writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(20)),
        &sample_regtest_upgrade_activations(),
    )?;
    let reader = ReaderFixture::new(writer.into_serving_store_fixture()?)?;
    let message = block_range_request(2, 4).encode_to_vec();
    let mut frame = vec![0];
    frame.extend_from_slice(&u32::try_from(message.len())?.to_be_bytes());
    frame.extend(message);
    let frame = Bytes::from(frame);

    let mut identity_bytes: Option<Bytes> = None;
    for compression in [
        ResponseCompression::DISABLED,
        ResponseCompression::DISABLED.with_gzip().with_zstd(),
    ] {
        let mut server = LightwalletdGrpcAdapter::new(reader.query.clone())
            .with_response_compression(compression)
            .into_server();
        for accepted in ACCEPTED {
            let mut request =
                http::Request::post("/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlockRange")
                    .header("content-type", "application/grpc");
            if let Some(encoding) = accepted {
                request = request.header("grpc-accept-encoding", encoding);
            }
            let response = server
                .call(request.body(Body::new(http_body_util::Full::new(frame.clone())))?)
                .await?;
            let negotiated = accepted
                .filter(|_| !compression.is_disabled())
                .and_then(|encoding| encoding.rsplit(',').next())
                .filter(|encoding| matches!(*encoding, "gzip" | "zstd"));
            assert_eq!(
                response
                    .headers()
                    .get("grpc-encoding")
                    .map(http::HeaderValue::to_str)
                    .transpose()?,
                negotiated,
                "{compression:?} {accepted:?}"
            );
            let compressed = negotiated.is_some();
            assert_eq!(
                response
                    .extensions()
                    .get::<lightwalletd::BoundedChunkRetention>()
                    .is_some(),
                !compressed,
                "{compression:?} {accepted:?}"
            );
            let body = response.into_body().collect().await?;
            assert_eq!(
                body.trailers()
                    .and_then(|trailers| trailers.get("grpc-status")),
                Some(&http::HeaderValue::from_static("0"))
            );
            let bytes = body.to_bytes();
            assert_eq!(bytes.first().copied(), Some(u8::from(compressed)));
            if let Some(identity) = &identity_bytes {
                if compressed {
                    assert!(bytes.len() < identity.len() / 2);
                } else {
                    assert_eq!(&bytes, identity, "{compression:?} {accepted:?}");
                }
            } else {
                assert!(bytes.len() > 128 * 1024);
                identity_bytes = Some(bytes);
            }
        }
    }
    Ok(())
}

async fn paced_clients(
    client: &CompactTxStreamerClient<Channel>,
    expected: &Arc<Vec<Vec<u8>>>,
    count: usize,
    cancel_fourth: bool,
) -> eyre::Result<usize> {
    let mut tasks = tokio::task::JoinSet::new();
    for idx in 0..count {
        let mut client = client.clone();
        let expected = Arc::clone(expected);
        let cancel = cancel_fourth && idx % 4 == 0;
        tasks.spawn(async move {
            let mut stream = client
                .get_block_range(block_range_request(1, 40))
                .await?
                .into_inner();
            let mut received = 0_usize;
            while let Some(block) = stream.message().await? {
                if cancel && received == 2 {
                    return Ok::<_, eyre::Report>(false);
                }
                eyre::ensure!(block.encode_to_vec() == expected[received]);
                received += 1;
            }
            eyre::ensure!(received == expected.len());
            Ok(true)
        });
    }
    let mut completed = 0_usize;
    while let Some(joined) = tasks.join_next().await {
        if joined?? {
            completed += 1;
        }
    }
    Ok(completed)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn paced_dense_ranges_complete_and_cancelled_readers_release_capacity() -> eyre::Result<()> {
    let chain = dense_history()?;
    let writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(20)),
        &sample_regtest_upgrade_activations(),
    )?;
    let reader = ReaderFixture::new(writer.into_serving_store_fixture()?)?;
    let mut stock = Endpoint::start(Server::builder().add_service(
        LightwalletdGrpcAdapter::new(EpochPinRecorder::new(reader.query.clone())).into_server(),
    ))
    .await?;
    let expected = Arc::new(
        stock
            .blocks(block_range_request(1, 40))
            .await?
            .iter()
            .map(Message::encode_to_vec)
            .collect::<Vec<_>>(),
    );
    assert!(
        expected.iter().map(Vec::len).sum::<usize>()
            > zinder_lightwalletd::BLOCK_RANGE_CHUNK_MAX_BYTES
    );
    let direct = Endpoint::start(
        Server::builder().add_service(
            LightwalletdGrpcAdapter::new(reader.query)
                .with_max_concurrent_block_range_streams(32_u32.try_into()?)
                .with_block_range_admission_wait(Duration::ZERO)
                .into_server(),
        ),
    )
    .await?;
    for (count, cancel, completed) in [
        (1, false, 1),
        (16, false, 16),
        (32, true, 24),
        (32, false, 32),
    ] {
        let actual = tokio::time::timeout(
            Duration::from_secs(45),
            paced_clients(&direct.client, &expected, count, cancel),
        )
        .await??;
        assert_eq!(actual, completed);
    }
    Ok(())
}

fn grpc_subset_commitment(seed: u8) -> [u8; 32] {
    let mut cmx = [0; 32];
    cmx[0] = seed;
    cmx
}

fn grpc_subset_action(seed: u8) -> CompactShieldedAction {
    CompactShieldedAction {
        nullifier: [seed; 32],
        commitment: grpc_subset_commitment(seed.wrapping_add(1)),
        ephemeral_key: [seed.wrapping_add(2); 32],
        ciphertext: [seed.wrapping_add(3); 52],
    }
}

fn grpc_subset_sapling_out(seed: u8) -> CompactSaplingOutput {
    CompactSaplingOutput {
        commitment: grpc_subset_commitment(seed),
        ephemeral_key: [seed.wrapping_add(1); 32],
        ciphertext: [seed.wrapping_add(2); 52],
    }
}

fn grpc_settled_subset_txs(height_num: u32) -> Vec<CompactTransaction> {
    match height_num {
        2 => vec![
            CompactTransaction {
                index: 0,
                transaction_id: TransactionId::from_bytes([0x21; 32]),
                data: CompactTransactionData {
                    transparent_inputs: vec![CompactTransparentInput {
                        previous_transaction_id: TransactionId::from_bytes([0x01; 32]),
                        previous_output_index: 0,
                    }],
                    transparent_outputs: vec![CompactTransparentOutput {
                        value_zat: 1_000,
                        script_pub_key: vec![0x51],
                    }],
                    ..Default::default()
                },
            },
            CompactTransaction {
                index: 1,
                transaction_id: TransactionId::from_bytes([0x22; 32]),
                data: CompactTransactionData {
                    fee_zat: Some(1_000),
                    sapling_outputs: vec![grpc_subset_sapling_out(0x23)],
                    orchard_actions: vec![grpc_subset_action(0x24)],
                    ..Default::default()
                },
            },
        ],
        3 => vec![CompactTransaction {
            index: 0,
            transaction_id: TransactionId::from_bytes([0x31; 32]),
            data: CompactTransactionData {
                fee_zat: Some(2_000),
                sapling_spends: vec![CompactSaplingSpend {
                    nullifier: [0x32; 32],
                }],
                sapling_outputs: vec![grpc_subset_sapling_out(0x33)],
                ..Default::default()
            },
        }],
        4 => vec![CompactTransaction {
            index: 1,
            transaction_id: TransactionId::from_bytes([0x41; 32]),
            data: CompactTransactionData {
                fee_zat: Some(2_500),
                orchard_actions: vec![grpc_subset_action(0x42)],
                ironwood_actions: vec![grpc_subset_action(0x46)],
                ..Default::default()
            },
        }],
        5 => vec![CompactTransaction {
            index: 1,
            transaction_id: TransactionId::from_bytes([0x51; 32]),
            data: CompactTransactionData {
                fee_zat: Some(3_000),
                sapling_outputs: vec![grpc_subset_sapling_out(0x52)],
                ironwood_actions: vec![grpc_subset_action(0x53)],
                ..Default::default()
            },
        }],
        _ => Vec::new(),
    }
}

fn grpc_tail_subset_txs(height_num: u32) -> Vec<CompactTransaction> {
    match height_num {
        6 => vec![CompactTransaction {
            index: 2,
            transaction_id: TransactionId::from_bytes([0x61; 32]),
            data: CompactTransactionData {
                fee_zat: Some(4_000),
                orchard_actions: vec![grpc_subset_action(0x62), grpc_subset_action(0x66)],
                ..Default::default()
            },
        }],
        7 => vec![CompactTransaction {
            index: 0,
            transaction_id: TransactionId::from_bytes([0x71; 32]),
            data: CompactTransactionData {
                fee_zat: Some(5_000),
                sapling_spends: vec![CompactSaplingSpend {
                    nullifier: [0x72; 32],
                }],
                orchard_actions: vec![grpc_subset_action(0x73)],
                ironwood_actions: vec![grpc_subset_action(0x77)],
                ..Default::default()
            },
        }],
        _ => Vec::new(),
    }
}

fn grpc_subset_txs(height_num: u32) -> Vec<CompactTransaction> {
    if height_num <= SUBSET_SETTLED_END {
        grpc_settled_subset_txs(height_num)
    } else {
        grpc_tail_subset_txs(height_num)
    }
}

fn subset_writer(chain: &ChainFixture) -> eyre::Result<CanonicalWriterFixture> {
    let entries = sample_regtest_upgrade_activations()
        .activations()
        .iter()
        .cloned()
        .map(|mut entry| {
            if entry.name == "NU6.3" {
                entry.activation_height = BlockHeight::new(SUBSET_IRONWOOD_ACTIVATION);
            }
            entry
        })
        .collect();
    let activations = zinder_core::NetworkUpgradeActivations::new(NETWORK, entries)?;
    CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(chain).with_settled_tip(BlockHeight::new(SUBSET_SETTLED_END)),
        &activations,
    )
}

fn attach_grpc_subset_rows(
    mut chain: ChainFixture,
    blk: &FixtureBlock,
    txs: &[CompactTransaction],
) -> eyre::Result<ChainFixture> {
    let Some(max_index) = txs.iter().map(|tx| tx.index).max() else {
        return Ok(chain);
    };
    for idx in 0..=max_index {
        let tx_id = txs.iter().find(|tx| tx.index == idx).map_or_else(
            || {
                let mut raw_id = [0xfe; 32];
                raw_id[0..4].copy_from_slice(&blk.height.value().to_le_bytes());
                raw_id[4..12].copy_from_slice(&idx.to_le_bytes());
                TransactionId::from_bytes(raw_id)
            },
            |found| found.transaction_id,
        );
        chain = chain.with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
            tx_id,
            blk.height,
            blk.hash,
            u32::try_from(idx)?,
            b"grpc-subset-tx".as_slice(),
        ));
    }
    Ok(chain)
}

fn grpc_subset_blocks(mut chain: ChainFixture) -> eyre::Result<ChainFixture> {
    let mut sapling_tree_size = 0_u32;
    let mut orchard_tree_size = 0_u32;
    let mut ironwood_tree_size = 0_u32;
    for height_num in 1_u32..=8 {
        let blk = fixture_block(&chain, BlockHeight::new(height_num))?;
        let txs = grpc_subset_txs(height_num);
        for tx in &txs {
            sapling_tree_size += u32::try_from(tx.data.sapling_outputs.len())?;
            orchard_tree_size += u32::try_from(tx.data.orchard_actions.len())?;
            ironwood_tree_size += u32::try_from(tx.data.ironwood_actions.len())?;
        }
        chain = attach_grpc_subset_rows(chain, &blk, &txs)?;
        let parent_hash = if height_num == 1 {
            NETWORK.genesis_hash()
        } else {
            blk.parent_hash
        };
        let compact = CompactBlock::new(
            BlockId::new(blk.height, blk.hash),
            parent_hash,
            blk.block_time_seconds,
            txs,
            CompactChainMetadata {
                sapling_commitment_tree_size: sapling_tree_size,
                orchard_commitment_tree_size: orchard_tree_size,
                ironwood_commitment_tree_size: ironwood_tree_size,
            },
        )?;
        chain = chain.with_compact_block_artifact(compact);
    }
    Ok(chain)
}

#[allow(
    deprecated,
    reason = "Compatibility covers GetBlockRangeNullifiers across all pool_types subsets."
)]
async fn assert_grpc_subset_parity(
    wallet: &mut Endpoint,
    light_wallet: &mut Endpoint,
    stock: &mut Endpoint,
    pools: &[i32],
) -> eyre::Result<()> {
    for (first, last) in [(1_u64, 3_u64), (3, 1), (4, 8), (8, 4), (1, 8), (8, 1)] {
        let mut req = block_range_request(first, last);
        req.pool_types = pools.to_vec();
        let encode_blocks = |blocks: Vec<lightwalletd::CompactBlock>| -> Vec<Vec<u8>> {
            blocks.iter().map(Message::encode_to_vec).collect()
        };
        let expected_range = encode_blocks(stock.blocks(req.clone()).await?);
        let wallet_range = encode_blocks(wallet.blocks(req.clone()).await?);
        let light_wallet_range = encode_blocks(light_wallet.blocks(req.clone()).await?);
        assert_eq!(
            wallet_range, expected_range,
            "GetBlockRange {pools:?} {first}..={last}"
        );
        assert_eq!(
            light_wallet_range, expected_range,
            "LightWallet {pools:?} {first}..={last}"
        );

        let expected_nf = drain_slowly(
            stock
                .client
                .get_block_range_nullifiers(req.clone())
                .await?
                .into_inner(),
        )
        .await;
        let actual_nf = drain_slowly(
            wallet
                .client
                .get_block_range_nullifiers(req)
                .await?
                .into_inner(),
        )
        .await;
        assert!(expected_nf.ending.is_none() && actual_nf.ending.is_none());
        assert_eq!(
            encode_blocks(actual_nf.blocks),
            encode_blocks(expected_nf.blocks),
            "Nullifiers {pools:?} {first}..={last}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn grpc_pool_subset_ranges_and_nullifiers_match_stock_wire_bytes_with_zero_fallback_reads()
-> eyre::Result<()> {
    let chain = grpc_subset_blocks(
        ChainFixture::new(NETWORK)
            .with_raw_blob_retention(RawBlobRetention::None)
            .extend_blocks(8),
    )?;
    let store = ReaderFixture::new(subset_writer(&chain)?.into_serving_store_fixture()?)?;
    let recorder = direct_recorder(store.query.clone());
    let mut wallet = Endpoint::start(
        Server::builder().add_service(LightwalletdGrpcAdapter::new(recorder.clone()).into_server()),
    )
    .await?;
    let mut light_wallet = Endpoint::start(
        Server::builder().add_service(
            crate::common::light_wallet_adapter(CanonicalReaderSlot::new(store.reader.clone()))?
                .into_server(),
        ),
    )
    .await?;
    let mut stock = Endpoint::start(Server::builder().add_service(
        LightwalletdGrpcAdapter::new(EpochPinRecorder::new(store.query)).into_server(),
    ))
    .await?;

    let sap = PoolType::Sapling as i32;
    let orc = PoolType::Orchard as i32;
    let irw = PoolType::Ironwood as i32;
    for pools in [
        Vec::new(),
        vec![sap],
        vec![orc],
        vec![irw],
        vec![sap, orc],
        vec![sap, irw],
        vec![orc, irw],
        vec![sap, orc, irw],
    ] {
        assert_grpc_subset_parity(&mut wallet, &mut light_wallet, &mut stock, &pools).await?;
    }
    assert_eq!(
        recorder.recorded_compact_block_ranges(),
        [] as [BlockHeightRange; 0]
    );

    let mut transparent_orchard = block_range_request(1, 8);
    transparent_orchard.pool_types = vec![PoolType::Transparent as i32, orc];
    assert_eq!(
        wallet.blocks(transparent_orchard.clone()).await?,
        stock.blocks(transparent_orchard).await?
    );
    assert_eq!(
        recorder.recorded_compact_block_ranges(),
        [] as [BlockHeightRange; 0]
    );
    assert!(
        recorder
            .recorded_encoded_ranges
            .lock()
            .iter()
            .any(|covered| *covered
                == BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(8))),
        "expected transparent + orchard range to stream via direct encoded wire splicing"
    );
    assert_pool_type_5_range_behavior(&mut wallet).await?;
    Ok(())
}

#[allow(
    deprecated,
    reason = "Compatibility covers GetBlockRangeNullifiers with PoolType 5."
)]
async fn assert_pool_type_5_range_behavior(wallet: &mut Endpoint) -> eyre::Result<()> {
    let mut pq_range = block_range_request(1, 8);
    pq_range.pool_types = vec![PoolType::PqTransparent as i32];
    let pq_blocks = wallet.blocks(pq_range.clone()).await?;
    assert_eq!(pq_blocks.len(), 8);
    for block in &pq_blocks {
        assert_eq!(block.vtx, Vec::new(), "height {}", block.height);
    }

    for mixed in [
        vec![99],
        vec![PoolType::PqTransparent as i32, 99],
        vec![99, PoolType::PqTransparent as i32],
        vec![PoolType::Invalid as i32],
        vec![PoolType::PqTransparent as i32, PoolType::Invalid as i32],
        vec![PoolType::Invalid as i32, PoolType::PqTransparent as i32],
    ] {
        let mut req = block_range_request(1, 8);
        req.pool_types = mixed.clone();
        let range_err = wallet
            .client
            .get_block_range(req.clone())
            .await
            .err()
            .ok_or_else(|| eyre::eyre!("expected INVALID_ARGUMENT for {mixed:?}"))?;
        assert_eq!(range_err.code(), Code::InvalidArgument, "{mixed:?}");
        let nf_err = wallet
            .client
            .get_block_range_nullifiers(req)
            .await
            .err()
            .ok_or_else(|| eyre::eyre!("expected INVALID_ARGUMENT nullifiers for {mixed:?}"))?;
        assert_eq!(nf_err.code(), Code::InvalidArgument, "{mixed:?}");
    }

    let default_nf = drain_slowly(
        wallet
            .client
            .get_block_range_nullifiers(block_range_request(1, 8))
            .await?
            .into_inner(),
    )
    .await;
    let pq_nf = drain_slowly(
        wallet
            .client
            .get_block_range_nullifiers(pq_range)
            .await?
            .into_inner(),
    )
    .await;
    assert_eq!(pq_nf.blocks, default_nf.blocks);
    Ok(())
}

#[test]
fn warm_live_tail_range_completes_without_blocking_pool_hops() -> eyre::Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(async {
            let chain = ChainFixture::new(NETWORK)
                .with_raw_blob_retention(RawBlobRetention::None)
                .extend_blocks(12);
            let schedule = sample_regtest_upgrade_activations();
            let writer = CanonicalWriterFixture::publish(
                &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(6)),
                &schedule,
            )?;
            let mut store = writer.into_serving_store_fixture()?;
            let (mut canonical, _) = store.take_readers()?;
            canonical.try_catch_up()?;
            let reader = Arc::new(zinder_query::RocksDbCanonicalReader::new(canonical)?);
            let slot = zinder_lightwalletd::CanonicalReaderSlot::new(reader);
            let node = zinder_testkit::JsonRpcTestServer::start([])?;
            let source = zinder_source::ZebraJsonRpcSource::new(
                NETWORK,
                node.url(),
                zinder_source::NodeAuth::None,
                std::time::Duration::from_secs(2),
            )?;
            let adapter = LightwalletdGrpcAdapter::for_light_wallet(
                slot,
                source,
                zinder_query::DEFAULT_TREE_STATE_REPLAY_WAIT,
                zinder_query::DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT,
                zinder_query::ForwardedReadLimit::default(),
            );
            let mut endpoint =
                Endpoint::start(Server::builder().add_service(adapter.into_server())).await?;

            // Warm the live-tail cache for blocks 1..=12 (no sealed segment yet).
            let warm = drain_slowly(
                endpoint
                    .client
                    .get_block_range(block_range_request(1, 12))
                    .await?
                    .into_inner(),
            )
            .await;
            assert!(warm.ending.is_none());
            assert_one_linked_chain(&warm.blocks, 1, 12);

            // Occupy the only blocking thread; a warm live-tail hit must finish inline.
            let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                let _ = entered_tx.send(());
                let _ = release_rx.recv();
            });
            entered_rx.await?;
            let hot = tokio::time::timeout(std::time::Duration::from_secs(2), async {
                let stream = endpoint
                    .client
                    .get_block_range(block_range_request(1, 12))
                    .await?
                    .into_inner();
                Ok::<_, tonic::Status>(drain_slowly(stream).await)
            })
            .await
            .map_err(|_| eyre!("warm live-tail GetBlockRange stalled on blocking pool"))??;
            let _ = release_tx.send(());
            blocker.await?;
            assert!(hot.ending.is_none());
            assert_eq!(hot.blocks, warm.blocks);
            Ok(())
        })
}

fn blocking_encoded_payloads(
    canonical: &zinder_store::RocksDbCanonicalSecondary,
    first: u32,
    last: u32,
) -> eyre::Result<Vec<Vec<u8>>> {
    let (range, order) = if first <= last {
        (
            BlockHeightRange::inclusive(BlockHeight::new(first), BlockHeight::new(last)),
            zinder_store::HeightOrder::Ascending,
        )
    } else {
        (
            BlockHeightRange::inclusive(BlockHeight::new(last), BlockHeight::new(first)),
            zinder_store::HeightOrder::Descending,
        )
    };
    let request = zinder_store::EncodedCompactBlockRangeRequest {
        range,
        order,
        selection: zinder_store::ShieldedProjectionSelection::DEFAULT_SHIELDED,
        include_transparent: false,
        include_pq_transparent: false,
        output: zinder_store::EncodedCompactBlockOutput::Blocks,
        max_bytes: usize::MAX,
        enforce_wire_fee_limit: true,
    };
    let encoded = canonical
        .encoded_compact_block_range_up_to(request, None)?
        .ok_or_else(|| eyre!("expected non-empty blocking range for {first}..={last}"))?;
    match encoded.payload {
        zinder_store::EncodedCompactBlockPayload::Blocks(blocks) => {
            Ok(blocks.into_iter().map(|b| b.payload().to_vec()).collect())
        }
        zinder_store::EncodedCompactBlockPayload::BatchedFrames(_) => {
            Err(eyre!("unexpected batched frames for unbatched request"))
        }
    }
}

async fn assert_inline_ranges_match_blocking(
    endpoint: &mut Endpoint,
    blocking_canonical: &zinder_store::RocksDbCanonicalSecondary,
    ranges: &[(u32, u32)],
) -> eyre::Result<()> {
    let mut expected = Vec::with_capacity(ranges.len());
    for &(first, last) in ranges {
        let blocking = blocking_encoded_payloads(blocking_canonical, first, last)?;
        let warm = drain_slowly(
            endpoint
                .client
                .get_block_range(block_range_request(u64::from(first), u64::from(last)))
                .await?
                .into_inner(),
        )
        .await;
        assert!(warm.ending.is_none(), "{first}..={last}: {:?}", warm.ending);
        let warm_bytes: Vec<Vec<u8>> = warm.blocks.iter().map(Message::encode_to_vec).collect();
        assert_eq!(warm_bytes, blocking, "warm mismatch for {first}..={last}");
        expected.push(blocking);
    }

    // Occupy the sole blocking thread so every range read must succeed inline.
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let blocker = tokio::task::spawn_blocking(move || {
        let _ = entered_tx.send(());
        let _ = release_rx.recv();
    });
    entered_rx.await?;
    let inline_result = tokio::time::timeout(Duration::from_secs(5), async {
        let mut results = Vec::with_capacity(ranges.len());
        for &(first, last) in ranges {
            let stream = endpoint
                .client
                .get_block_range(block_range_request(u64::from(first), u64::from(last)))
                .await?
                .into_inner();
            results.push(drain_slowly(stream).await);
        }
        Ok::<_, tonic::Status>(results)
    })
    .await
    .map_err(|_| eyre!("resident sealed/crossing GetBlockRange stalled on blocking pool"))??;
    let _ = release_tx.send(());
    blocker.await?;

    for ((&(first, last), hot), blocking) in ranges.iter().zip(inline_result).zip(expected) {
        assert!(hot.ending.is_none(), "{first}..={last}: {:?}", hot.ending);
        let hot_bytes: Vec<Vec<u8>> = hot.blocks.iter().map(Message::encode_to_vec).collect();
        assert_eq!(hot_bytes, blocking, "inline mismatch for {first}..={last}");
    }
    Ok(())
}

const RESIDENT_RANGES: [(u32, u32); 4] = [(1, 1_500), (1_500, 1), (3_500, 4_120), (4_120, 3_500)];

#[test]
fn resident_sealed_and_crossing_range_matches_blocking_inline_on_light_wallet() -> eyre::Result<()>
{
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(async {
            let chain = ChainFixture::new(NETWORK).extend_blocks(4_120);
            let schedule = sample_regtest_upgrade_activations();
            let mut writer = CanonicalWriterFixture::publish(
                &CanonicalBaseline::new(&chain)
                    .with_settled_tip(BlockHeight::new(4_096))
                    .with_reorg_policy(zinder_store::CanonicalReorgPolicy::new(24)?),
                &schedule,
            )?;
            let segment = writer
                .canonical_primary_path()
                .join("segments/shielded/0000000001-0000004096.zshrng01");
            eyre::ensure!(segment.is_file(), "missing settled ZSHRNG01 segment");
            let mut blocking_store = writer.serving_store_fixture()?;
            let (mut blocking_canonical, _) = blocking_store.take_readers()?;
            blocking_canonical.try_catch_up()?;
            let mut store = writer.into_serving_store_fixture()?;
            let (mut canonical, _) = store.take_readers()?;
            canonical.try_catch_up()?;
            let reader = Arc::new(RocksDbCanonicalReader::new(canonical)?);
            let slot = CanonicalReaderSlot::new(reader);
            let node = zinder_testkit::JsonRpcTestServer::start([])?;
            let source = zinder_source::ZebraJsonRpcSource::new(
                NETWORK,
                node.url(),
                zinder_source::NodeAuth::None,
                Duration::from_secs(2),
            )?;
            let adapter = LightwalletdGrpcAdapter::for_light_wallet(
                slot,
                source,
                zinder_query::DEFAULT_TREE_STATE_REPLAY_WAIT,
                zinder_query::DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT,
                zinder_query::ForwardedReadLimit::default(),
            );
            let mut endpoint =
                Endpoint::start(Server::builder().add_service(adapter.into_server())).await?;
            assert_inline_ranges_match_blocking(
                &mut endpoint,
                &blocking_canonical,
                &RESIDENT_RANGES,
            )
            .await
        })
}

#[test]
fn resident_sealed_and_crossing_range_matches_blocking_inline_on_wallet() -> eyre::Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(async {
            let chain = ChainFixture::new(NETWORK).extend_blocks(4_120);
            let schedule = sample_regtest_upgrade_activations();
            let mut writer = CanonicalWriterFixture::publish(
                &CanonicalBaseline::new(&chain)
                    .with_settled_tip(BlockHeight::new(4_096))
                    .with_reorg_policy(zinder_store::CanonicalReorgPolicy::new(24)?),
                &schedule,
            )?;
            let segment = writer
                .canonical_primary_path()
                .join("segments/shielded/0000000001-0000004096.zshrng01");
            eyre::ensure!(segment.is_file(), "missing settled ZSHRNG01 segment");
            let mut blocking_store = writer.serving_store_fixture()?;
            let (mut blocking_canonical, _) = blocking_store.take_readers()?;
            blocking_canonical.try_catch_up()?;
            let fixture = ReaderFixture::new(writer.into_serving_store_fixture()?)?;
            let adapter = LightwalletdGrpcAdapter::new(fixture.query);
            let mut endpoint =
                Endpoint::start(Server::builder().add_service(adapter.into_server())).await?;
            assert_inline_ranges_match_blocking(
                &mut endpoint,
                &blocking_canonical,
                &RESIDENT_RANGES,
            )
            .await
        })
}

fn open_light_wallet_reader(
    store: &mut WalletServingStoreFixture,
) -> eyre::Result<Arc<RocksDbCanonicalReader>> {
    let (mut canonical, _) = store.take_readers()?;
    canonical.try_catch_up()?;
    Ok(Arc::new(RocksDbCanonicalReader::new(canonical)?))
}

fn encode_grpc_frame(message: &impl Message) -> Bytes {
    let payload = message.encode_to_vec();
    let mut frame = Vec::with_capacity(5 + payload.len());
    frame.push(0);
    frame.extend_from_slice(&(u32::try_from(payload.len()).unwrap_or(u32::MAX)).to_be_bytes());
    frame.extend_from_slice(&payload);
    Bytes::from(frame)
}

fn decode_grpc_frames(mut bytes: &[u8]) -> eyre::Result<Vec<Vec<u8>>> {
    let mut messages = Vec::new();
    while !bytes.is_empty() {
        eyre::ensure!(bytes.len() >= 5, "truncated gRPC frame header");
        eyre::ensure!(bytes[0] == 0, "unexpected compressed gRPC frame");
        let len = usize::try_from(u32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]))?;
        bytes = &bytes[5..];
        eyre::ensure!(bytes.len() >= len, "truncated gRPC frame payload");
        messages.push(bytes[..len].to_vec());
        bytes = &bytes[len..];
    }
    Ok(messages)
}

async fn call_encoded_get_block_range<S>(server: &mut S, frame: &Bytes) -> eyre::Result<Body>
where
    S: tonic::codegen::Service<
            http::Request<Body>,
            Response = http::Response<Body>,
            Error = std::convert::Infallible,
        >,
{
    let request = http::Request::post("/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlockRange")
        .header("content-type", "application/grpc")
        .body(Body::new(http_body_util::Full::new(frame.clone())))?;
    let response = server.call(request).await?;
    Ok(response.into_body())
}

async fn collect_grpc_body(body: Body) -> eyre::Result<(Vec<Vec<u8>>, Option<String>)> {
    let collected = body.collect().await?;
    let status = collected
        .trailers()
        .and_then(|trailers| trailers.get("grpc-status"))
        .and_then(|header| header.to_str().ok())
        .map(str::to_owned);
    let payloads = decode_grpc_frames(&collected.to_bytes())?;
    Ok((payloads, status))
}

async fn warm_and_swap_inline_range(
    before_reader: Arc<RocksDbCanonicalReader>,
    after_reader: Arc<RocksDbCanonicalReader>,
    first: u64,
    last: u64,
) -> eyre::Result<(Vec<Vec<u8>>, Option<String>)> {
    let node = zinder_testkit::JsonRpcTestServer::start([])?;
    let source = zinder_source::ZebraJsonRpcSource::new(
        NETWORK,
        node.url(),
        zinder_source::NodeAuth::None,
        Duration::from_secs(2),
    )?;
    let slot = CanonicalReaderSlot::new(Arc::clone(&after_reader));
    let mut server = LightwalletdGrpcAdapter::for_light_wallet(
        slot.clone(),
        source,
        zinder_query::DEFAULT_TREE_STATE_REPLAY_WAIT,
        zinder_query::DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT,
        zinder_query::ForwardedReadLimit::default(),
    )
    .into_server();
    let frame = encode_grpc_frame(&block_range_request(first, last));

    // Warm both generations so chunk reads can run inline without waiting.
    let body = call_encoded_get_block_range(&mut server, &frame).await?;
    let _ = collect_grpc_body(body).await?;
    let _ = slot.publish(before_reader);
    let body = call_encoded_get_block_range(&mut server, &frame).await?;
    let _ = collect_grpc_body(body).await?;

    // Occupy the sole blocking thread before opening the stream and swapping to `after`.
    // Calling the encoded tower service directly avoids HTTP/2 buffering draining chunk 2
    // before the swap, so chunk 3 is guaranteed to read from `after`.
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let blocker = tokio::task::spawn_blocking(move || {
        let _ = entered_tx.send(());
        let _ = release_rx.recv();
    });
    entered_rx.await?;
    let body = tokio::time::timeout(
        Duration::from_secs(5),
        call_encoded_get_block_range(&mut server, &frame),
    )
    .await
    .map_err(|_| eyre!("inline reorg opening stalled on blocking pool"))??;
    let _ = slot.publish(after_reader);
    let drained = tokio::time::timeout(Duration::from_secs(5), collect_grpc_body(body))
        .await
        .map_err(|_| eyre!("inline reorg tail stalled on blocking pool"))??;
    let _ = release_tx.send(());
    blocker.await?;
    Ok(drained)
}

fn fixture_chain_with_coinbases(first: u32, last: u32) -> eyre::Result<ChainFixture> {
    let mut chain = ChainFixture::new(NETWORK).extend_blocks(last);
    for height in first..=last {
        let block = fixture_block(&chain, BlockHeight::new(height))?;
        let mut txid = [0x91; 32];
        txid[..4].copy_from_slice(&height.to_le_bytes());
        chain = chain.with_transaction_rows(FixtureTransactionRows::coinbase(
            TransactionId::from_bytes(txid),
            block.height,
            block.hash,
            height.to_le_bytes(),
        ));
    }
    Ok(chain)
}

#[test]
fn inline_unsent_reorg_above_sealed_prefix_matches_blocking() -> eyre::Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(async {
            let schedule = sample_regtest_upgrade_activations();
            let original = fixture_chain_with_coinbases(4_097, 4_108)?;
            let replacement = original.fork_at(BlockHeight::new(4_097))?.extend_blocks(12);
            let mut writer = CanonicalWriterFixture::publish(
                &CanonicalBaseline::new(&original)
                    .with_settled_tip(BlockHeight::new(4_096))
                    .with_reorg_policy(zinder_store::CanonicalReorgPolicy::new(12)?),
                &schedule,
            )?;
            let segment = writer
                .canonical_primary_path()
                .join("segments/shielded/0000000001-0000004096.zshrng01");
            eyre::ensure!(segment.is_file(), "missing settled ZSHRNG01 segment");
            let mut before_store = writer.serving_store_fixture()?;
            let before_reader = open_light_wallet_reader(&mut before_store)?;
            writer.replace_live_blocks(&replacement, BlockHeight::new(4_097))?;
            let mut after_store = writer.serving_store_fixture()?;
            let after_reader = open_light_wallet_reader(&mut after_store)?;
            let mut blocking_after_store = writer.into_serving_store_fixture()?;
            let (mut blocking_after_canonical, _) = blocking_after_store.take_readers()?;
            blocking_after_canonical.try_catch_up()?;

            let (actual, status) =
                warm_and_swap_inline_range(before_reader, after_reader, 2_097, 4_108).await?;
            assert_eq!(status.as_deref(), Some("0"));
            let expected = blocking_encoded_payloads(&blocking_after_canonical, 2_097, 4_108)?;
            assert_eq!(actual, expected);
            Ok(())
        })
}

#[test]
fn inline_reorg_replacing_sent_block_aborts_with_exact_prefix() -> eyre::Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(async {
            let schedule = sample_regtest_upgrade_activations();
            let original = fixture_chain_with_coinbases(250, 2_005)?;
            let replacement = original
                .fork_at(BlockHeight::new(250))?
                .extend_blocks(1_756);
            let mut writer = CanonicalWriterFixture::publish(
                &CanonicalBaseline::new(&original)
                    .with_settled_tip(BlockHeight::new(1))
                    .with_reorg_policy(zinder_store::CanonicalReorgPolicy::new(2_005)?),
                &schedule,
            )?;
            let mut before_store = writer.serving_store_fixture()?;
            let before_reader = open_light_wallet_reader(&mut before_store)?;
            let mut blocking_store = writer.serving_store_fixture()?;
            let (mut blocking_canonical, _) = blocking_store.take_readers()?;
            blocking_canonical.try_catch_up()?;
            writer.replace_live_blocks(&replacement, BlockHeight::new(250))?;
            let mut after_store = writer.into_serving_store_fixture()?;
            let after_reader = open_light_wallet_reader(&mut after_store)?;

            let (actual, status) =
                warm_and_swap_inline_range(before_reader, after_reader, 2, 2_005).await?;
            assert_eq!(status.as_deref(), Some("10"), "expected Code::Aborted (10)");
            let last_block = actual
                .last()
                .ok_or_else(|| eyre!("missing prefix before inline reorg abort"))?;
            let delivered_end =
                u32::try_from(lightwalletd::CompactBlock::decode(last_block.as_slice())?.height)?;
            assert!(
                (250..2_005).contains(&delivered_end),
                "unexpected abort boundary {delivered_end}"
            );
            let expected = blocking_encoded_payloads(&blocking_canonical, 2, delivered_end)?;
            assert_eq!(actual, expected);
            Ok(())
        })
}

#[test]
fn wallet_warm_live_tail_range_completes_without_blocking_pool_hops() -> eyre::Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(async {
            let chain = ChainFixture::new(NETWORK)
                .with_raw_blob_retention(RawBlobRetention::None)
                .extend_blocks(12);
            let schedule = sample_regtest_upgrade_activations();
            let writer = CanonicalWriterFixture::publish(
                &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(6)),
                &schedule,
            )?;
            let fixture = ReaderFixture::new(writer.into_serving_store_fixture()?)?;
            let adapter = LightwalletdGrpcAdapter::new(fixture.query);
            let mut endpoint =
                Endpoint::start(Server::builder().add_service(adapter.into_server())).await?;

            // Warm the live-tail cache for blocks 1..=12 (no sealed segment yet).
            let warm = drain_slowly(
                endpoint
                    .client
                    .get_block_range(block_range_request(1, 12))
                    .await?
                    .into_inner(),
            )
            .await;
            assert!(warm.ending.is_none());
            assert_one_linked_chain(&warm.blocks, 1, 12);

            // Occupy the only blocking thread; a warm live-tail hit must finish inline.
            let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                let _ = entered_tx.send(());
                let _ = release_rx.recv();
            });
            entered_rx.await?;
            let hot = tokio::time::timeout(std::time::Duration::from_secs(2), async {
                let stream = endpoint
                    .client
                    .get_block_range(block_range_request(1, 12))
                    .await?
                    .into_inner();
                Ok::<_, tonic::Status>(drain_slowly(stream).await)
            })
            .await
            .map_err(|_| eyre!("wallet warm live-tail GetBlockRange stalled on blocking pool"))??;
            let _ = release_tx.send(());
            blocker.await?;
            assert!(hot.ending.is_none());
            assert_eq!(hot.blocks, warm.blocks);
            Ok(())
        })
}

async fn assert_wallet_across_tip_paths(fixture: &ReaderFixture) -> eyre::Result<()> {
    use zinder_proto::compat::lightwalletd::compact_tx_streamer_server::CompactTxStreamer as _;

    let wallet_adapter = LightwalletdGrpcAdapter::new(fixture.query.clone());
    let mut wallet_endpoint =
        Endpoint::start(Server::builder().add_service(wallet_adapter.into_server())).await?;

    let frames = drain_slowly(
        wallet_endpoint
            .client
            .get_block_range(block_range_request(7, 312))
            .await?
            .into_inner(),
    )
    .await;
    assert_one_linked_chain(&frames.blocks, 7, 12);
    assert_stream_ended_with(frames.ending.as_ref(), Code::OutOfRange);

    let direct_adapter = LightwalletdGrpcAdapter::new(fixture.query.clone());
    let chunk_conv = drain_slowly(
        direct_adapter
            .get_block_range(tonic::Request::new(block_range_request(7, 312)))
            .await?
            .into_inner(),
    )
    .await;
    assert_one_linked_chain(&chunk_conv.blocks, 7, 12);
    assert_stream_ended_with(chunk_conv.ending.as_ref(), Code::OutOfRange);

    let mut transparent_req = block_range_request(7, 312);
    transparent_req.pool_types = vec![PoolType::Transparent as i32];
    let spliced = drain_slowly(
        wallet_endpoint
            .client
            .get_block_range(transparent_req)
            .await?
            .into_inner(),
    )
    .await;
    assert_one_linked_chain(&spliced.blocks, 7, 12);
    assert_stream_ended_with(spliced.ending.as_ref(), Code::OutOfRange);

    #[allow(
        deprecated,
        reason = "GetBlockRangeNullifiers across-tip behavior must remain covered for legacy callers."
    )]
    let nullifiers = drain_slowly(
        wallet_endpoint
            .client
            .get_block_range_nullifiers(block_range_request(7, 312))
            .await?
            .into_inner(),
    )
    .await;
    assert_one_linked_chain(&nullifiers.blocks, 7, 12);
    assert_stream_ended_with(nullifiers.ending.as_ref(), Code::OutOfRange);
    Ok(())
}

async fn assert_light_wallet_warm_across_tip(fixture: &ReaderFixture) -> eyre::Result<()> {
    let node = zinder_testkit::JsonRpcTestServer::start([])?;
    let source = zinder_source::ZebraJsonRpcSource::new(
        NETWORK,
        node.url(),
        zinder_source::NodeAuth::None,
        std::time::Duration::from_secs(2),
    )?;
    let lw_adapter = LightwalletdGrpcAdapter::for_light_wallet(
        CanonicalReaderSlot::new(fixture.reader.clone()),
        source,
        zinder_query::DEFAULT_TREE_STATE_REPLAY_WAIT,
        zinder_query::DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT,
        zinder_query::ForwardedReadLimit::default(),
    );
    let mut lw_endpoint =
        Endpoint::start(Server::builder().add_service(lw_adapter.into_server())).await?;
    let warmed = drain_slowly(
        lw_endpoint
            .client
            .get_block_range(block_range_request(7, 12))
            .await?
            .into_inner(),
    )
    .await;
    assert!(warmed.ending.is_none());
    assert_one_linked_chain(&warmed.blocks, 7, 12);

    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let blocker = tokio::task::spawn_blocking(move || {
        let _ = entered_tx.send(());
        let _ = release_rx.recv();
    });
    entered_rx.await?;
    let hot = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        let stream = lw_endpoint
            .client
            .get_block_range(block_range_request(7, 312))
            .await?
            .into_inner();
        Ok::<_, tonic::Status>(drain_slowly(stream).await)
    })
    .await
    .map_err(|_| eyre!("warm light-wallet across-tip range stalled on blocking pool"))??;
    let _ = release_tx.send(());
    blocker.await?;
    assert_one_linked_chain(&hot.blocks, 7, 12);
    assert_stream_ended_with(hot.ending.as_ref(), Code::OutOfRange);

    for (start, end) in [(13, 14), (13, 7)] {
        let Err(status) = lw_endpoint
            .client
            .get_block_range(block_range_request(start, end))
            .await
        else {
            return Err(eyre!("expected OutOfRange for {start}..={end}"));
        };
        assert_eq!(status.code(), Code::OutOfRange);
    }
    Ok(())
}

#[test]
fn wallet_warm_across_tip_range_completes_without_blocking_pool_hops() -> eyre::Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(async {
            let chain = ChainFixture::new(NETWORK)
                .with_raw_blob_retention(RawBlobRetention::None)
                .extend_blocks(12);
            let schedule = sample_regtest_upgrade_activations();
            let writer = CanonicalWriterFixture::publish(
                &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(6)),
                &schedule,
            )?;
            let fixture = ReaderFixture::new(writer.into_serving_store_fixture()?)?;
            let adapter = LightwalletdGrpcAdapter::new(fixture.query);
            let mut endpoint =
                Endpoint::start(Server::builder().add_service(adapter.into_server())).await?;

            let warm = drain_slowly(
                endpoint
                    .client
                    .get_block_range(block_range_request(1, 12))
                    .await?
                    .into_inner(),
            )
            .await;
            assert!(warm.ending.is_none());
            assert_one_linked_chain(&warm.blocks, 1, 12);

            let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                let _ = entered_tx.send(());
                let _ = release_rx.recv();
            });
            entered_rx.await?;
            let hot = tokio::time::timeout(std::time::Duration::from_secs(2), async {
                let stream = endpoint
                    .client
                    .get_block_range(block_range_request(1, 312))
                    .await?
                    .into_inner();
                Ok::<_, tonic::Status>(drain_slowly(stream).await)
            })
            .await
            .map_err(|_| {
                eyre!("wallet warm across-tip GetBlockRange stalled on blocking pool")
            })??;
            let _ = release_tx.send(());
            blocker.await?;
            assert_stream_ended_with(hot.ending.as_ref(), Code::OutOfRange);
            assert_eq!(hot.blocks, warm.blocks);
            Ok(())
        })
}

#[test]
fn across_tip_range_streams_through_tip_across_serving_paths_and_warm_inline() -> eyre::Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(async {
            let chain = ChainFixture::new(NETWORK)
                .with_raw_blob_retention(RawBlobRetention::None)
                .extend_blocks(12);
            let schedule = sample_regtest_upgrade_activations();
            let writer = CanonicalWriterFixture::publish(
                &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(6)),
                &schedule,
            )?;
            let fixture = ReaderFixture::new(writer.into_serving_store_fixture()?)?;
            assert_wallet_across_tip_paths(&fixture).await?;
            assert_light_wallet_warm_across_tip(&fixture).await
        })
}
