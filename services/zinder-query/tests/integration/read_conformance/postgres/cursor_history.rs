//! A `PostgreSQL` chain-event cursor resumes only on the history that
//! numbered it.

use eyre::{ensure, eyre};
use zinder_core::BlockHeight;
use zinder_query::{CanonicalReader, StorageReadError};
use zinder_store::{ChainEventStreamFamily, RawBlobRetention};
use zinder_testkit::{CanonicalBaseline, sample_regtest_upgrade_activations};

use super::super::{
    ReaderHarness,
    canonical::{MANY_EVENTS, TIP, block_id, chain},
};
use super::PostgresReaderHarness;

/// A cursor whose event committed another tip in this store, as after a
/// restored backup re-ingested past it, is refused as from a replaced store.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_cursor_from_another_history_of_the_lineage_is_refused_as_replaced() -> eyre::Result<()> {
    let chain = chain(RawBlobRetention::None).extend_blocks(2);
    let mut harness = PostgresReaderHarness::publish(
        &CanonicalBaseline::new(&chain).through(BlockHeight::new(TIP)),
        &sample_regtest_upgrade_activations(),
    )?;
    let settled_tip = block_id(&chain, TIP)?;
    for _ in 0..2 {
        harness.append_live_block(&chain, settled_tip)?;
    }
    let cursor = harness
        .canonical_reader()?
        .wallet_chain_event_history(None, ChainEventStreamFamily::Visible, MANY_EVENTS)
        .await?
        .into_iter()
        .find(|event| event.event_sequence == 2)
        .ok_or_else(|| eyre!("the store must record event 2"))?
        .cursor;
    // The same store key now numbers a history in which event 2 committed
    // another block.
    let rewritten = harness.execute(
        "UPDATE {schema}.chain_epoch \
         SET visible_tip_hash = decode(repeat('55', 32), 'hex') WHERE epoch_id = 2",
    )?;
    ensure!(rewritten == 1, "the store must hold the epoch of event 2");

    match harness
        .canonical_reader()?
        .wallet_chain_event_history(Some(cursor), ChainEventStreamFamily::Visible, MANY_EVENTS)
        .await
    {
        Err(StorageReadError::ChainEventStoreReplaced { .. }) => Ok(()),
        other => Err(eyre!(
            "a cursor from another history must be refused as replaced, got {other:?}"
        )),
    }
}
