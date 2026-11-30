use std::{
    num::{NonZeroU32, NonZeroU64},
    path::Path,
    sync::Arc,
};

use eyre::{Result, eyre};
use tonic::transport::Server;
use zebra_chain::{parameters::NetworkKind, transparent::Address};
use zinder_compat_lightwalletd::LightwalletdGrpcAdapter;
use zinder_core::{
    BlockHeight, TransparentAddressScriptHash, TransparentOutPoint, TransparentUnspentOutput,
    wire::encode_internal_transaction_id,
};
use zinder_proto::compat::lightwalletd;
use zinder_query::{
    RocksDbCanonicalReader, RocksDbWalletReader, WalletServingPairSlot, WalletServingQuery,
    WalletServingReadPair,
};
use zinder_store::{
    CanonicalEventHistoryRequest, CanonicalReorgPolicy, CanonicalStoreRequirements,
    DEFAULT_REORG_WINDOW_BLOCKS, RawBlobRetention, RocksDbCanonicalSecondary,
    RocksDbResourceBudget,
};
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, sample_regtest_upgrade_activations,
};
use zinder_wallet_projection::WalletCanonicalSourceIdentity;
use zinder_wallet_rocksdb::{
    RocksDbWalletBuildOptions, RocksDbWalletSecondary, build_wallet_from_canonical,
};

use super::{Endpoint, NETWORK, chain_with_coinbases, fixture_block};

const FORK: u32 = 2;
const TIP: u32 = DEFAULT_REORG_WINDOW_BLOCKS + FORK - 1;
const REWARD: u64 = 50_000_000;

async fn wallet_endpoint(
    canonical: RocksDbCanonicalSecondary,
    wallet_primary: &Path,
    wallet_secondary: &Path,
) -> Result<Endpoint> {
    let wallet = RocksDbWalletSecondary::open_ready(
        wallet_primary,
        wallet_secondary,
        NETWORK,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let pair = WalletServingReadPair::new(
        Arc::new(RocksDbCanonicalReader::new(canonical)?),
        Arc::new(RocksDbWalletReader::new(wallet)),
    )?;
    let query = WalletServingQuery::<()>::from_serving_pair_slot(WalletServingPairSlot::new(
        Arc::new(pair),
    ));
    Endpoint::start(Server::builder().add_service(
        LightwalletdGrpcAdapter::from_admitted_compatibility_query(query)?.into_server(),
    ))
    .await
}

async fn balance_and_outputs(
    endpoint: &mut Endpoint,
    address: &str,
) -> Result<(i64, Vec<lightwalletd::GetAddressUtxosReply>)> {
    let addresses = vec![address.to_owned()];
    let balance = endpoint
        .client
        .get_taddress_balance(lightwalletd::AddressList {
            addresses: addresses.clone(),
        })
        .await?
        .into_inner();
    let outputs = endpoint
        .client
        .get_address_utxos(lightwalletd::GetAddressUtxosArg {
            addresses,
            start_height: 0,
            max_entries: 0,
        })
        .await?
        .into_inner();
    Ok((balance.value_zat, outputs.address_utxos))
}

#[tokio::test]
async fn a_replacement_at_the_window_removes_a_mature_coinbase_from_utxos_and_balance() -> Result<()>
{
    let address = Address::from_pub_key_hash(NetworkKind::Regtest, [89; 20]);
    let script = address.script().as_raw_bytes().to_vec();
    let chain = chain_with_coinbases(FORK, TIP)?.with_raw_blob_retention(RawBlobRetention::All);
    let height = BlockHeight::new(FORK);
    let block = fixture_block(&chain, height)?;
    let txid = super::coinbase_id(FORK);
    let chain = chain.with_address_output_index(TransparentUnspentOutput::new(
        TransparentAddressScriptHash::of_script_pub_key(&script),
        script.clone(),
        TransparentOutPoint::new(txid, 0),
        REWARD,
        height,
        block.hash,
    ));
    let replacement = chain
        .fork_at(height)?
        .extend_blocks(DEFAULT_REORG_WINDOW_BLOCKS);
    let activations = sample_regtest_upgrade_activations();
    let policy = CanonicalReorgPolicy::new(DEFAULT_REORG_WINDOW_BLOCKS)?;
    let mut writer = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain)
            .with_settled_tip(BlockHeight::new(FORK - 1))
            .with_reorg_policy(policy),
        &activations,
    )?;
    let paths = tempfile::tempdir()?;
    let wallet_primary = paths.path().join("wallet");
    let mut wallet = build_wallet_from_canonical(
        writer.canonical_primary()?,
        &wallet_primary,
        RocksDbWalletBuildOptions {
            supported_reorg_depth: DEFAULT_REORG_WINDOW_BLOCKS,
            ..RocksDbWalletBuildOptions::for_local_tests()
        },
    )?
    .store;
    let canonical_path = writer.canonical_primary_path().to_path_buf();
    let canonical = |name| {
        RocksDbCanonicalSecondary::open_ready(
            &canonical_path,
            paths.path().join(name),
            &activations,
            CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::All),
            policy,
            RocksDbResourceBudget::for_local_tests(),
        )
    };
    let mut before = wallet_endpoint(
        canonical("before")?,
        &wallet_primary,
        &paths.path().join("wallet-before"),
    )
    .await?;
    let address = address.to_string();
    let before_tip = assert_mature_coinbase(&mut before, &address, script).await?;

    writer.replace_live_blocks(&replacement, height)?;
    let after_canonical = canonical("after")?;
    apply_replacement(&mut wallet, &after_canonical)?;
    let mut after = wallet_endpoint(
        after_canonical,
        &wallet_primary,
        &paths.path().join("wallet-after"),
    )
    .await?;
    let after_tip = after
        .client
        .get_latest_block(lightwalletd::ChainSpec {})
        .await?
        .into_inner();
    assert_eq!(after_tip.height, before_tip.height);
    assert_ne!(after_tip.hash, before_tip.hash);
    assert_eq!(
        balance_and_outputs(&mut after, &address).await?,
        (0, Vec::new())
    );
    Ok(())
}

async fn assert_mature_coinbase(
    endpoint: &mut Endpoint,
    address: &str,
    script: Vec<u8>,
) -> Result<lightwalletd::BlockId> {
    let (balance, outputs) = balance_and_outputs(endpoint, address).await?;
    assert_eq!(balance, i64::try_from(REWARD)?);
    assert_eq!(
        outputs,
        [lightwalletd::GetAddressUtxosReply {
            address: address.to_owned(),
            txid: encode_internal_transaction_id(super::coinbase_id(FORK)).to_vec(),
            index: 0,
            script,
            value_zat: i64::try_from(REWARD)?,
            height: u64::from(FORK),
        }]
    );
    let before_tip = endpoint
        .client
        .get_latest_block(lightwalletd::ChainSpec {})
        .await?
        .into_inner();
    assert_eq!(before_tip.height, u64::from(TIP));
    assert!(before_tip.height - outputs[0].height >= 100);
    Ok(before_tip)
}

fn apply_replacement(
    wallet: &mut zinder_wallet_rocksdb::RocksDbWalletStore,
    canonical: &RocksDbCanonicalSecondary,
) -> Result<()> {
    let source = WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence());
    let cursor = source.source_position().event_cursor.as_bytes();
    let events = canonical.canonical_event_history(CanonicalEventHistoryRequest::new(
        Some(&cursor),
        NonZeroU32::MIN,
    ))?;
    let event = *events
        .first()
        .ok_or_else(|| eyre!("missing canonical replacement event"))?;
    let reverted = event
        .reverted_range()
        .ok_or_else(|| eyre!("expected canonical replacement"))?;
    assert_eq!(reverted.start, BlockHeight::new(FORK));
    assert_eq!(reverted.end, BlockHeight::new(TIP));
    wallet.apply_canonical_event_range(
        source,
        event,
        event.resulting_fence(),
        source.settled_tip(),
        NonZeroU64::new(64 * 1024 * 1024).ok_or_else(|| eyre!("empty projection budget"))?,
        canonical.scan_canonical_replay_range(event.committed_range())?,
    )?;
    Ok(())
}
