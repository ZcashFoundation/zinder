#![allow(
    missing_docs,
    reason = "Integration test names describe the pre-decode request bounds under test."
)]

use std::{
    num::NonZeroU16,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use eyre::{Result, eyre};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Code, Status, transport::Server};
use zebra_chain::{
    parameters::NetworkKind as ZebraNetworkKind, transparent::Address as ZebraTransparentAddress,
};
use zinder_core::{
    BlockHeight, BlockHeightRange, Network, TransparentLockHash, TransparentOutPoint,
    TransparentOutpointSpendStatus,
};
use zinder_lightwalletd::{COMPACT_TX_STREAMER_FIELD_LIMITS, LightwalletdGrpcAdapter};
use zinder_proto::{
    LIGHTWALLETD_COMPAT_FILE_DESCRIPTOR_SET,
    compat::lightwalletd::{self, compact_tx_streamer_client::CompactTxStreamerClient},
};
use zinder_query::{
    RocksDbCanonicalReader, RocksDbWalletReader, SpendStatusReadEnd, StorageReadError,
    WalletProjectionReader, WalletServingPairSlot, WalletServingQuery, WalletServingReadPair,
};
use zinder_runtime::{MAX_DECODING_MESSAGE_BYTES, RepeatedElementEncoding};
use zinder_testkit::{
    ChainFixture, RepeatedRequestField, WalletServingStoreFixture, repeated_request_fields,
    sample_regtest_upgrade_activations,
};
use zinder_wallet_projection::{
    WalletAddressTransactionHistoryPage, WalletAddressTransactionKey,
    WalletAddressUnspentOutputKey, WalletAddressUnspentOutputsPage, WalletProjectionReadyEvidence,
};

const COMPACT_TX_STREAMER: &str = "cash.z.wallet.sdk.rpc.CompactTxStreamer";
const SAPLING: i32 = lightwalletd::PoolType::Sapling as i32;
const FIXTURE_TIP_HEIGHT: u64 = 3;

/// Empty `string` or `bytes` elements that fill one request frame: each takes
/// two bytes on the wire and at least 24 once decoded.
const EMPTY_ELEMENTS_PER_FRAME: usize = (MAX_DECODING_MESSAGE_BYTES - 64) / 2;
/// Packed one-byte enum elements that fill one request frame: each takes one
/// byte on the wire and four once decoded.
const PACKED_ENUMS_PER_FRAME: usize = MAX_DECODING_MESSAGE_BYTES - 64;

#[test]
fn field_limits_cover_every_repeated_request_field() -> Result<()> {
    let mut bounded: Vec<RepeatedRequestField> = COMPACT_TX_STREAMER_FIELD_LIMITS
        .iter()
        .flat_map(|method| {
            method.fields().iter().map(|field| RepeatedRequestField {
                method: method.method().to_owned(),
                field_name: field.field_name().to_owned(),
                field_path: field.field_path().to_vec(),
                varint_elements: field.encoding() == RepeatedElementEncoding::Varint,
            })
        })
        .collect();
    bounded.sort();

    assert_eq!(
        bounded,
        repeated_request_fields(LIGHTWALLETD_COMPAT_FILE_DESCRIPTOR_SET, COMPACT_TX_STREAMER)?,
    );
    Ok(())
}

#[tokio::test]
async fn a_balance_request_of_empty_addresses_is_refused_before_decoding() -> Result<()> {
    let mut client = spawn_compat_server().await?;

    let refusal = client
        .get_taddress_balance(lightwalletd::AddressList {
            addresses: vec![String::new(); EMPTY_ELEMENTS_PER_FRAME],
        })
        .await
        .err();

    assert_refused_before_decoding(refusal.as_ref(), "GetTaddressBalance", "addresses")
}

#[tokio::test]
async fn a_balance_request_just_over_the_handler_cap_reaches_the_handler() -> Result<()> {
    let mut client = spawn_compat_server().await?;
    let over_handler_cap =
        usize::try_from(zinder_query::MAX_TRANSPARENT_ADDRESS_BALANCE_ADDRESSES)?.saturating_add(1);

    let refusal = client
        .get_taddress_balance(lightwalletd::AddressList {
            addresses: vec![String::new(); over_handler_cap],
        })
        .await
        .err()
        .ok_or_else(|| eyre!("empty addresses must be refused"))?;

    assert_eq!(refusal.code(), Code::InvalidArgument);
    assert!(
        !refusal.message().contains("elements; at most"),
        "the handler, not the pre-decode bound, must refuse: {refusal:?}",
    );
    Ok(())
}

#[tokio::test]
async fn a_mempool_request_of_empty_txid_suffixes_is_refused_before_decoding() -> Result<()> {
    let mut client = spawn_compat_server().await?;

    let refusal = client
        .get_mempool_tx(lightwalletd::GetMempoolTxRequest {
            exclude_txid_suffixes: vec![Vec::new(); EMPTY_ELEMENTS_PER_FRAME],
            pool_types: Vec::new(),
        })
        .await
        .err();

    assert_refused_before_decoding(refusal.as_ref(), "GetMempoolTx", "exclude_txid_suffixes")
}

#[tokio::test]
async fn mempool_suffix_counts_select_the_handler_or_predecode_refusal() -> Result<()> {
    let mut client = spawn_compat_server().await?;

    for count in [20_001u32, 40_000, 40_001] {
        let refusal = client
            .get_mempool_tx(lightwalletd::GetMempoolTxRequest {
                exclude_txid_suffixes: (0..count).map(|i| i.to_be_bytes().to_vec()).collect(),
                pool_types: Vec::new(),
            })
            .await
            .err()
            .ok_or_else(|| eyre!("expected a refusal for {count} suffixes"))?;

        assert_eq!(refusal.code(), Code::InvalidArgument);
        if count <= 40_000 {
            assert_eq!(
                refusal.message(),
                format!(
                    "exclude_txid_suffixes contains {count} entries; at most 20000 are allowed"
                ),
            );
        } else {
            assert_eq!(
                refusal.message(),
                "GetMempoolTx request field exclude_txid_suffixes carries 40001 elements; at most 40000 are accepted"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_block_range_of_packed_pool_types_is_refused_before_decoding() -> Result<()> {
    let mut client = spawn_compat_server().await?;
    let mut request = block_range(1, FIXTURE_TIP_HEIGHT);
    request.pool_types = vec![SAPLING; PACKED_ENUMS_PER_FRAME];

    let refusal = client.get_block_range(request).await.err();

    assert_refused_before_decoding(refusal.as_ref(), "GetBlockRange", "poolTypes")
}

#[tokio::test]
async fn an_address_filter_of_nested_pool_types_is_refused_before_decoding() -> Result<()> {
    let mut client = spawn_compat_server().await?;
    let mut range = block_range(1, FIXTURE_TIP_HEIGHT);
    range.pool_types = vec![SAPLING; PACKED_ENUMS_PER_FRAME];

    let refusal = client
        .get_taddress_txids(lightwalletd::TransparentAddressBlockFilter {
            address: String::new(),
            range: Some(range),
        })
        .await
        .err();

    assert_refused_before_decoding(refusal.as_ref(), "GetTaddressTxids", "range.poolTypes")
}

#[tokio::test]
async fn a_block_range_with_pool_types_still_streams_every_block() -> Result<()> {
    let mut client = spawn_compat_server().await?;
    let mut request = block_range(1, FIXTURE_TIP_HEIGHT);
    request.pool_types = vec![SAPLING, lightwalletd::PoolType::Orchard as i32];

    let mut blocks = client.get_block_range(request).await?.into_inner();
    let mut heights = Vec::new();
    while let Some(block) = blocks.message().await? {
        heights.push(block.height);
    }

    assert_eq!(heights, (1..=FIXTURE_TIP_HEIGHT).collect::<Vec<_>>());
    Ok(())
}

#[tokio::test]
#[allow(
    deprecated,
    reason = "The v0.6.2 wire contract includes GetBlockRangeNullifiers."
)]
async fn generated_client_rejects_unknown_and_invalid_pool_values_with_invalid_argument()
-> Result<()> {
    let mut client = spawn_compat_server().await?;
    let pq = lightwalletd::PoolType::PqTransparent as i32;
    let invalid = lightwalletd::PoolType::Invalid as i32;
    for pool_types in [
        vec![99, SAPLING, invalid],
        vec![99, -1],
        vec![99],
        vec![pq, 99],
        vec![99, pq],
        vec![invalid],
        vec![pq, invalid],
        vec![invalid, pq],
    ] {
        let range = lightwalletd::BlockRange {
            pool_types: pool_types.clone(),
            ..block_range(1, FIXTURE_TIP_HEIGHT)
        };
        for response in [
            client.get_block_range(range.clone()).await.map(|_| ()),
            client.get_block_range_nullifiers(range).await.map(|_| ()),
            client
                .get_mempool_tx(lightwalletd::GetMempoolTxRequest {
                    pool_types: pool_types.clone(),
                    exclude_txid_suffixes: Vec::new(),
                })
                .await
                .map(|_| ()),
        ] {
            let status = response
                .err()
                .ok_or_else(|| eyre!("invalid pool {pool_types:?} opened a stream"))?;
            assert_eq!(status.code(), Code::InvalidArgument, "{pool_types:?}");
            assert_eq!(
                status.message(),
                "invalid pool type requested",
                "{pool_types:?}"
            );
        }
    }
    Ok(())
}

fn block_range(start: u64, end: u64) -> lightwalletd::BlockRange {
    let block_id = |height| lightwalletd::BlockId {
        height,
        hash: Vec::new(),
    };
    lightwalletd::BlockRange {
        start: Some(block_id(start)),
        end: Some(block_id(end)),
        pool_types: Vec::new(),
    }
}

fn assert_refused_before_decoding(
    refusal: Option<&Status>,
    method: &str,
    field_name: &str,
) -> Result<()> {
    let refusal = refusal.ok_or_else(|| eyre!("{method} flood was accepted"))?;
    assert_eq!(refusal.code(), Code::InvalidArgument, "{refusal:?}");
    let expected_prefix = format!("{method} request field {field_name} carries ");
    assert!(
        refusal.message().starts_with(&expected_prefix),
        "expected a pre-decode refusal starting {expected_prefix:?}: {refusal:?}",
    );
    Ok(())
}

async fn spawn_compat_server() -> Result<CompactTxStreamerClient<tonic::transport::Channel>> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let tip_height = u32::try_from(FIXTURE_TIP_HEIGHT)?;
    let mut store_fixture = WalletServingStoreFixture::from_chain(
        &ChainFixture::new(Network::ZcashRegtest).extend_blocks(tip_height),
        &activations,
    )?;
    let (canonical, wallet) = store_fixture.take_readers()?;
    let wallet_query = WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(
        Arc::new(WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(RocksDbWalletReader::new(wallet)),
        )?),
    ));
    let server = LightwalletdGrpcAdapter::new(wallet_query).into_server();
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let server_addr = listener.local_addr()?;
    tokio::spawn(async move {
        // The fixture owns the store directories the server reads.
        let _store_fixture = store_fixture;
        Server::builder()
            .add_service(server)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
    });
    Ok(CompactTxStreamerClient::connect(format!("http://{server_addr}")).await?)
}

const UTXO_SELECTOR_LIMIT: usize = 10_000;

struct CountingWalletReader {
    inner: RocksDbWalletReader,
    utxo_reads: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl WalletProjectionReader for CountingWalletReader {
    fn network(&self) -> Network {
        self.inner.network()
    }

    fn ready_evidence(&self) -> &WalletProjectionReadyEvidence {
        self.inner.ready_evidence()
    }

    async fn address_unspent_outputs_page_from_height(
        &self,
        lock_hash: TransparentLockHash,
        start_height: BlockHeight,
        after: Option<WalletAddressUnspentOutputKey>,
        page_size: NonZeroU16,
    ) -> std::result::Result<WalletAddressUnspentOutputsPage, StorageReadError> {
        self.utxo_reads.fetch_add(1, Ordering::SeqCst);
        self.inner
            .address_unspent_outputs_page_from_height(lock_hash, start_height, after, page_size)
            .await
    }

    async fn address_transaction_history_range_page(
        &self,
        lock_hash: TransparentLockHash,
        height_range: BlockHeightRange,
        after: Option<WalletAddressTransactionKey>,
        page_size: NonZeroU16,
    ) -> std::result::Result<WalletAddressTransactionHistoryPage, StorageReadError> {
        self.inner
            .address_transaction_history_range_page(lock_hash, height_range, after, page_size)
            .await
    }

    async fn total_address_balance(
        &self,
        addresses: Vec<TransparentLockHash>,
    ) -> std::result::Result<u64, StorageReadError> {
        self.inner.total_address_balance(addresses).await
    }

    async fn outpoint_spend_statuses(
        &self,
        outpoints: Vec<TransparentOutPoint>,
        end: SpendStatusReadEnd,
    ) -> std::result::Result<Vec<TransparentOutpointSpendStatus>, StorageReadError> {
        self.inner.outpoint_spend_statuses(outpoints, end).await
    }
}

fn valid_regtest_addresses(count: usize) -> Result<Vec<String>> {
    (0..count)
        .map(|seed| {
            let mut hash = [0_u8; 20];
            hash[..4].copy_from_slice(&u32::try_from(seed)?.to_be_bytes());
            hash[19] = 0x5A;
            Ok(
                ZebraTransparentAddress::from_pub_key_hash(ZebraNetworkKind::Regtest, hash)
                    .to_string(),
            )
        })
        .collect()
}

async fn spawn_counting_compat_server() -> Result<(
    CompactTxStreamerClient<tonic::transport::Channel>,
    Arc<AtomicUsize>,
)> {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let tip_height = u32::try_from(FIXTURE_TIP_HEIGHT)?;
    let mut store_fixture = WalletServingStoreFixture::from_chain(
        &ChainFixture::new(Network::ZcashRegtest).extend_blocks(tip_height),
        &activations,
    )?;
    let (canonical, wallet) = store_fixture.take_readers()?;
    let utxo_reads = Arc::new(AtomicUsize::new(0));
    let counting_wallet = CountingWalletReader {
        inner: RocksDbWalletReader::new(wallet),
        utxo_reads: Arc::clone(&utxo_reads),
    };
    let wallet_query = WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(
        Arc::new(WalletServingReadPair::new(
            Arc::new(RocksDbCanonicalReader::new(canonical)?),
            Arc::new(counting_wallet),
        )?),
    ));
    let server = LightwalletdGrpcAdapter::new(wallet_query).into_server();
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let server_addr = listener.local_addr()?;
    tokio::spawn(async move {
        let _store_fixture = store_fixture;
        Server::builder()
            .add_service(server)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
    });
    let client = CompactTxStreamerClient::connect(format!("http://{server_addr}")).await?;
    Ok((client, utxo_reads))
}

#[tokio::test]
async fn utxo_selector_limit_before_decode() -> Result<()> {
    let (mut client, utxo_reads) = spawn_counting_compat_server().await?;
    let at_limit = valid_regtest_addresses(UTXO_SELECTOR_LIMIT)?;
    let mut over_limit = at_limit.clone();
    over_limit.push(valid_regtest_addresses(UTXO_SELECTOR_LIMIT + 1)?[UTXO_SELECTOR_LIMIT].clone());

    // 10,000 valid selectors reach the handler for unary GetAddressUtxos.
    utxo_reads.store(0, Ordering::SeqCst);
    let unary_ok = client
        .get_address_utxos(lightwalletd::GetAddressUtxosArg {
            addresses: at_limit.clone(),
            start_height: 0,
            max_entries: 0,
        })
        .await?
        .into_inner();
    assert_eq!(unary_ok.address_utxos, Vec::new());
    assert_eq!(utxo_reads.load(Ordering::SeqCst), UTXO_SELECTOR_LIMIT);

    // 10,001 valid selectors fail before decode and before any address reads.
    utxo_reads.store(0, Ordering::SeqCst);
    let unary_refusal = client
        .get_address_utxos(lightwalletd::GetAddressUtxosArg {
            addresses: over_limit.clone(),
            start_height: 0,
            max_entries: 0,
        })
        .await
        .err();
    assert_refused_before_decoding(unary_refusal.as_ref(), "GetAddressUtxos", "addresses")?;
    assert_eq!(utxo_reads.load(Ordering::SeqCst), 0);

    // 10,000 valid selectors reach the handler for streaming GetAddressUtxosStream.
    utxo_reads.store(0, Ordering::SeqCst);
    let mut stream = client
        .get_address_utxos_stream(lightwalletd::GetAddressUtxosArg {
            addresses: at_limit,
            start_height: 0,
            max_entries: 0,
        })
        .await?
        .into_inner();
    assert!(stream.message().await?.is_none());
    assert_eq!(utxo_reads.load(Ordering::SeqCst), UTXO_SELECTOR_LIMIT);

    // 10,001 valid selectors fail before decode and before any address reads.
    utxo_reads.store(0, Ordering::SeqCst);
    let stream_refusal = client
        .get_address_utxos_stream(lightwalletd::GetAddressUtxosArg {
            addresses: over_limit,
            start_height: 0,
            max_entries: 0,
        })
        .await
        .err();
    assert_refused_before_decoding(
        stream_refusal.as_ref(),
        "GetAddressUtxosStream",
        "addresses",
    )?;
    assert_eq!(utxo_reads.load(Ordering::SeqCst), 0);
    Ok(())
}
