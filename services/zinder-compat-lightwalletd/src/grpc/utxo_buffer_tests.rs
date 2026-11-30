use std::sync::atomic::AtomicUsize;

use tokio_stream::Stream as _;
use zebra_chain::{parameters::NetworkKind, transparent::Address};
use zinder_core::TransparentOutPoint;
use zinder_query::{
    RocksDbCanonicalReader, RocksDbWalletReader, WalletServingPairSlot, WalletServingReadPair,
};
use zinder_testkit::{
    ChainFixture, FixtureTransactionRows, WalletServingStoreFixture,
    sample_regtest_upgrade_activations,
};

use super::*;

struct ObservedMerge {
    merge: AddressUtxoMerge,
    peak_staged_rows: Arc<AtomicUsize>,
}

impl ResponseSource for ObservedMerge {
    type Message = lightwalletd::GetAddressUtxosReply;

    async fn next(&mut self) -> Option<Result<Self::Message, Status>> {
        let next = self.merge.next().await;
        // Include the row just moved out of the height buffer into the
        // reserved channel slot. The first yield observes the full height.
        let staging =
            self.merge.current_height.len() + usize::from(next.as_ref().is_some_and(Result::is_ok));
        self.peak_staged_rows.fetch_max(staging, Ordering::Relaxed);
        next
    }
}

#[tokio::test]
async fn zero_limit_utxo_stream_stages_one_block_with_a_full_channel() -> eyre::Result<()> {
    const HEIGHTS: u32 = 3;
    const ROWS_PER_HEIGHT: u32 = 8_192;
    let (chain, address) = output_chain(HEIGHTS, ROWS_PER_HEIGHT)?;
    let mut fixture =
        WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
    let (canonical, wallet) = fixture.take_readers()?;
    let pair = WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?;
    let query: WalletServingQuery<()> =
        WalletServingQuery::from_serving_pair_slot(WalletServingPairSlot::new(Arc::new(pair)));
    let adapter = LightwalletdGrpcAdapter::from_admitted_compatibility_query(query)?;

    for start_height in [HEIGHTS, 1] {
        let request = lightwalletd::GetAddressUtxosArg {
            addresses: vec![address.clone()],
            max_entries: 0,
            start_height: u64::from(start_height),
        };
        let peak_staged_rows = Arc::new(AtomicUsize::new(0));
        let source = ObservedMerge {
            merge: adapter.address_utxo_merge(request, None).await?,
            peak_staged_rows: Arc::clone(&peak_staged_rows),
        };
        let mut response = spawn_response_stream(source, ADDRESS_UTXO_STREAM_CHANNEL_CAPACITY);
        let peak_queued_rows = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let queued = response.size_hint().0;
                if queued >= ADDRESS_UTXO_STREAM_CHANNEL_CAPACITY {
                    break queued;
                }
                tokio::task::yield_now().await;
            }
        })
        .await?;
        let mut count = 0;
        while response.next().await.transpose()?.is_some() {
            count += 1;
        }
        assert_eq!(count, (HEIGHTS + 1 - start_height) * ROWS_PER_HEIGHT);
        let peak_staging = peak_staged_rows.load(Ordering::Relaxed);
        assert_eq!(peak_staging, u32_to_usize(ROWS_PER_HEIGHT));
        assert_eq!(peak_queued_rows, ADDRESS_UTXO_STREAM_CHANNEL_CAPACITY);
        assert!(
            peak_staging + peak_queued_rows
                <= MAX_TRANSPARENT_OUTPUTS_PER_BLOCK + ADDRESS_UTXO_STREAM_CHANNEL_CAPACITY
        );
    }
    Ok(())
}

fn output_chain(heights: u32, rows_per_height: u32) -> eyre::Result<(ChainFixture, String)> {
    let address = Address::from_pub_key_hash(NetworkKind::Regtest, [0x31; 20]);
    let script = address.script().as_raw_bytes().to_vec();
    let script_hash = TransparentAddressScriptHash::of_script_pub_key(&script);
    let mut chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(heights);
    for height in 1..=heights {
        let block = chain
            .block_at(BlockHeight::new(height))
            .ok_or_else(|| eyre::eyre!("missing block {height}"))?;
        let (block_height, block_hash) = (block.height, block.hash);
        let height_byte = u8::try_from(height)?;
        let txid = TransactionId::from_bytes([height_byte; 32]);
        chain = chain.with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
            txid,
            block_height,
            block_hash,
            0,
            vec![height_byte],
        ));
        for index in 0..rows_per_height {
            chain = chain.with_address_output_index(TransparentUnspentOutput::new(
                script_hash,
                script.clone(),
                TransparentOutPoint::new(txid, index),
                1,
                block_height,
                block_hash,
            ));
        }
    }
    Ok((chain, address.to_string()))
}
