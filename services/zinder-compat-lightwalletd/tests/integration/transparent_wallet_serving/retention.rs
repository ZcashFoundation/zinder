use tokio::sync::Notify;
use zinder_wallet_query::{QueryError, WalletQueryApi as _};

use super::*;

#[derive(Clone)]
struct PausedAddressQuery {
    inner: WalletServingQuery<()>,
    pause_at: usize,
    reads: Arc<AtomicUsize>,
    paused: Arc<Notify>,
    resume: Arc<Notify>,
}

impl PausedAddressQuery {
    async fn before_lookup(&self) {
        if self.reads.fetch_add(1, Ordering::SeqCst) == self.pause_at {
            self.paused.notify_one();
            self.resume.notified().await;
        }
    }
}

crate::common::delegate_wallet_query_api!(
    PausedAddressQuery,
    inner,
    before_address_read = before_lookup
);

#[derive(Clone, Copy)]
enum AddressRead {
    Balance,
    Outputs,
}

async fn publish_during_lookup(read: AddressRead, cancel: bool) -> eyre::Result<()> {
    let keys = [transparent_address(0x41), transparent_address(0x42)];
    let chain = utxo_chain(3, &keys, 2)?;
    let activations = sample_regtest_upgrade_activations();
    let mut initial = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).through(BlockHeight::new(2)),
        &activations,
    )?
    .into_serving_store_fixture()?;
    let mut next = WalletServingStoreFixture::from_chain_after_live_append(&chain, &activations)?;
    let (slot, updater) = WalletServingPairSlot::with_updater(
        take_pair(&mut initial)?,
        EpochPinRetention::default().request_scoped(),
    );
    let inner = WalletServingQuery::from_serving_pair_slot(slot);
    let epoch = inner.visible_tip_block(None).await?.chain_epoch.id;
    let query = PausedAddressQuery {
        inner: inner.clone(),
        pause_at: usize::from(matches!(read, AddressRead::Outputs)),
        reads: Arc::default(),
        paused: Arc::default(),
        resume: Arc::default(),
    };
    let adapter = LightwalletdGrpcAdapter::new(query.clone());
    let addresses: Vec<_> = keys.iter().map(ToString::to_string).collect();
    let mut request = Box::pin(async {
        match read {
            AddressRead::Balance => {
                let balance = adapter
                    .get_taddress_balance(Request::new(lightwalletd::AddressList { addresses }))
                    .await?
                    .into_inner();
                assert_eq!(balance.value_zat, 4);
            }
            AddressRead::Outputs => {
                let outputs = adapter
                    .get_address_utxos(Request::new(lightwalletd::GetAddressUtxosArg {
                        addresses,
                        ..Default::default()
                    }))
                    .await?
                    .into_inner();
                assert_eq!(outputs.address_utxos.len(), 4);
            }
        }
        Ok::<(), tonic::Status>(())
    });
    tokio::select! {
        () = query.paused.notified() => {}
        outcome = &mut request => return Err(eyre::eyre!("lookup was not paused: {outcome:?}")),
    }
    let replacement = take_pair(&mut next)?;
    drop(updater.publish(Arc::clone(&replacement))?);
    assert_eq!(
        inner.visible_tip_block(Some(epoch)).await?.chain_epoch.id,
        epoch
    );
    if cancel {
        drop(request);
    } else {
        query.resume.notify_one();
        request.await?;
    }
    drop(updater.publish(replacement)?);
    assert!(matches!(inner.visible_tip_block(Some(epoch)).await,
        Err(QueryError::ChainEpochPinUnavailable { chain_epoch_id }) if chain_epoch_id == epoch));
    Ok(())
}

#[tokio::test]
async fn balance_uses_the_captured_epoch_after_publication() -> eyre::Result<()> {
    publish_during_lookup(AddressRead::Balance, false).await
}

#[tokio::test]
async fn publication_between_address_opens_keeps_the_first_epoch() -> eyre::Result<()> {
    publish_during_lookup(AddressRead::Outputs, false).await
}

#[tokio::test]
async fn cancelling_address_lookups_releases_the_replaced_epoch() -> eyre::Result<()> {
    publish_during_lookup(AddressRead::Balance, true).await?;
    publish_during_lookup(AddressRead::Outputs, true).await
}

#[tokio::test]
async fn dropping_a_backpressured_utxo_stream_releases_its_epoch() -> eyre::Result<()> {
    let (chain, address) = utxos_at_each_height(3, 128)?;
    let activations = sample_regtest_upgrade_activations();
    let mut initial = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).through(BlockHeight::new(2)),
        &activations,
    )?
    .into_serving_store_fixture()?;
    let mut next = WalletServingStoreFixture::from_chain_after_live_append(&chain, &activations)?;
    let (slot, updater) = WalletServingPairSlot::with_updater(
        take_pair(&mut initial)?,
        EpochPinRetention::default().request_scoped(),
    );
    let query = WalletServingQuery::from_serving_pair_slot(slot);
    let epoch = query.visible_tip_block(None).await?.chain_epoch.id;
    let adapter = LightwalletdGrpcAdapter::new(query.clone());
    let mut outputs = adapter
        .get_address_utxos_stream(Request::new(all_address_utxos(address)))
        .await?
        .into_inner();
    assert_utxo_row(&mut outputs, 1, 0).await?;
    let replacement = take_pair(&mut next)?;
    drop(updater.publish(Arc::clone(&replacement))?);
    assert_eq!(
        query.visible_tip_block(Some(epoch)).await?.chain_epoch.id,
        epoch
    );
    drop(outputs);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            tokio::task::yield_now().await;
            drop(updater.publish(Arc::clone(&replacement))?);
            if matches!(query.visible_tip_block(Some(epoch)).await,
                Err(QueryError::ChainEpochPinUnavailable { chain_epoch_id }) if chain_epoch_id == epoch) {
                return Ok::<(), eyre::Report>(());
            }
        }
    }).await??;
    Ok(())
}
