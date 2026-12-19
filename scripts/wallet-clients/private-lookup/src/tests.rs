use super::*;
use crate::{publication::Coverage, records::Records, source::Chain};
use axum::body::{Body, to_bytes};
use zinder_client::{BlockHash, BlockHeight, BlockId, CompactBlock, TransactionId, VisibleTipPin};
use zinder_core::{
    CompactChainMetadata, CompactTransaction, CompactTransactionData, CompactTransparentInput,
    CompactTransparentOutput,
};

fn block(height: u32, parent: BlockHash, txs: Vec<CompactTransaction>) -> Result<CompactBlock> {
    let mut hash = [0; 32];
    hash[..4].copy_from_slice(&height.to_le_bytes());
    Ok(CompactBlock::new(
        BlockId::new(BlockHeight::new(height), BlockHash::from_bytes(hash)),
        parent,
        0,
        txs,
        CompactChainMetadata {
            sapling_commitment_tree_size: 0,
            orchard_commitment_tree_size: 0,
            ironwood_commitment_tree_size: 0,
        },
    )?)
}

fn chain_with_spend(previous: u8) -> Result<Chain> {
    chain_with_edits(previous, |_, _| {})
}

fn chain_with_edits(
    previous: u8,
    mut edit: impl FnMut(u32, &mut Vec<CompactTransaction>),
) -> Result<Chain> {
    let mut chain = Chain::default();
    let mut parent = Network::ZcashRegtest.genesis_hash();
    for height in 1..=12 {
        let payment = CompactTransparentOutput {
            value_zat: 50_000,
            script_pub_key: hex::decode("76a914012345678901234567890123456789012345678988ac")?,
        };
        let mut txs = vec![CompactTransaction {
            index: 0,
            transaction_id: TransactionId::from_bytes([height as u8; 32]),
            data: CompactTransactionData {
                transparent_outputs: vec![payment.clone()],
                ..Default::default()
            },
        }];
        if height == 12 {
            txs.push(CompactTransaction {
                index: 1,
                transaction_id: TransactionId::from_bytes([99; 32]),
                data: CompactTransactionData {
                    transparent_inputs: vec![CompactTransparentInput {
                        previous_transaction_id: TransactionId::from_bytes([previous; 32]),
                        previous_output_index: 0,
                    }],
                    transparent_outputs: vec![CompactTransparentOutput {
                        value_zat: 48_000,
                        ..payment
                    }],
                    ..Default::default()
                },
            });
        }
        edit(height, &mut txs);
        let next = block(height, parent, txs)?;
        parent = next.block_hash();
        chain.append(next)?;
    }
    Ok(chain)
}

#[test]
fn rejects_a_different_genesis_and_broken_compact_links() -> Result<()> {
    let mut chain = Chain::default();
    assert_eq!(chain.hash(0), GENESIS);
    assert!(
        chain
            .append(block(1, Network::ZcashTestnet.genesis_hash(), vec![])?)
            .is_err()
    );
    let genesis = Network::ZcashRegtest.genesis_hash();
    chain.append(block(1, genesis, vec![])?)?;
    assert!(chain.append(block(2, genesis, vec![])?).is_err());
    assert!(
        chain
            .append(block(3, BlockHash::from_bytes([1; 32]), vec![])?)
            .is_err()
    );
    assert_eq!(chain.tip(), 1);
    Ok(())
}

#[test]
fn missing_transparent_fields_cannot_publish_an_empty_history() -> Result<()> {
    let mut chain = chain_with_spend(11)?;
    chain.append(block(13, chain.after(11)[0].block_hash(), vec![])?)?;
    let missing = Records::load(&chain, Default::default())
        .err()
        .context("accepted a filtered block")?;
    assert_eq!(missing.to_string(), "missing transparent coinbase at 13");
    Ok(())
}

#[test]
fn publisher_refuses_a_spend_without_its_creating_output() -> Result<()> {
    let missing = Records::load(&chain_with_spend(42)?, Default::default())
        .err()
        .context("accepted a missing output")?;
    assert_eq!(missing.to_string(), "missing previous output");
    for previous in [10, 11] {
        let records = Records::load(&chain_with_spend(previous)?, Default::default())?;
        assert_eq!(records.history.len(), 2);
        assert_eq!(records.display.len(), 3);
        assert_eq!(records.display[2].fee, 2_000);
        assert_eq!(
            records.display[2].source,
            records.display[0].outputs[0]
                .context("missing receipt")?
                .address
        );
    }
    Ok(())
}

#[test]
fn withholding_a_spend_display_record_keeps_its_history() -> Result<()> {
    use zakura_pir_publisher::transparent::display::height_counts;

    let chain = chain_with_spend(11)?;
    let publish = |withhold: Withhold| -> Result<(journal::Head, usize)> {
        let mut db = journal::open(None)?;
        let state = State::default().advance(&mut db, changes(&chain, 0, 0)?, withhold)?;
        let records = state
            .published()
            .context("missing publication")?
            .coverage
            .records;
        Ok((
            journal::load(&db)?.context("missing checkpoint")?.0,
            records,
        ))
    };
    let (full, all) = publish(Withhold::Nothing)?;
    let (gap, kept) = publish(Withhold::TipSpendDisplay)?;
    assert_eq!((all, kept), (3, 2));
    assert_eq!(full.history, gap.history);
    assert_ne!(full.display, gap.display);

    let mut records = Records::load(&chain, Default::default())?;
    let complete = records.display.clone();
    records.withhold_tip_spend_display()?;
    assert_eq!(records.display, complete[..2]);
    assert_eq!(records.entries(12, 12), &complete[1..2]);
    assert_eq!(
        records.counts[1],
        height_counts(&display::SEAL, &complete[1..2])
    );
    assert!(records.withhold_tip_spend_display().is_err());
    Ok(())
}

#[test]
fn rewinding_before_coverage_replaces_the_outputs_used_by_later_spends() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("publisher.sqlite");
    let mut db = journal::open(Some(&path))?;
    let original = chain_with_spend(10)?;
    let state = State::default().advance(&mut db, changes(&original, 0, 0)?, Withhold::Nothing)?;
    let state = state.advance(&mut db, changes(&original, 10, 0)?, Withhold::Nothing)?;
    let replacement = |previous| {
        chain_with_edits(previous, |height, txs| {
            if height == 10 {
                txs[0].transaction_id = TransactionId::from_bytes([110; 32]);
            }
        })
    };
    let stale = state
        .advance(
            &mut db,
            changes(&replacement(10)?, 9, 0)?,
            Withhold::Nothing,
        )
        .err()
        .context("spent an output from the replaced block")?;
    assert_eq!(stale.to_string(), "missing previous output");

    let branch = replacement(110)?;
    let state =
        State::restore(&db)?.advance(&mut db, changes(&branch, 9, 0)?, Withhold::Nothing)?;
    let fresh = Records::load(&branch, Default::default())?;
    assert_eq!(state.records.display, fresh.display);
    assert_eq!(
        state
            .published()
            .context("missing replacement")?
            .coverage
            .records,
        3
    );
    drop(db);
    let restarted = State::restore(&journal::open(Some(&path))?)?;
    assert_eq!(restarted.records.display, fresh.display);
    assert_eq!(restarted.chain.pin(), branch.pin());
    Ok(())
}

#[test]
fn sparse_transaction_indexes_keep_their_consensus_positions() -> Result<()> {
    use zakura_pir_publisher::transparent::events::TransparentEvent;

    let sparse = chain_with_edits(11, |height, txs| {
        if height == 12 {
            txs[1].index = 2;
        }
    })?;
    let records = Records::load(&sparse, Default::default())?;
    let positions: Vec<_> = records.history[1]
        .1
        .iter()
        .map(|(_, event)| match event {
            TransparentEvent::Receive(receive) => receive.transaction_index,
            TransparentEvent::Spend(spent) => spent.transaction_index,
        })
        .collect();
    assert_eq!(positions, [0, 2, 2]);

    let filtered = chain_with_edits(11, |height, txs| {
        if height == 12 {
            txs.remove(0);
        }
    })?;
    let missing = Records::load(&filtered, Default::default())
        .err()
        .context("accepted a filtered block")?;
    assert_eq!(missing.to_string(), "missing transparent coinbase at 12");
    Ok(())
}

#[test]
fn mixed_spends_need_an_exact_fee_and_shielded_only_transactions_leave_no_record() -> Result<()> {
    use crate::records::{Bodies, needs_body};
    use zinder_core::CompactSaplingSpend;

    let mut chain = chain_with_spend(11)?;
    let parent = chain.after(11)[0].block_hash();
    let mut coinbase = chain.after(11)[0].transactions()[0].clone();
    coinbase.transaction_id = TransactionId::from_bytes([13; 32]);
    let mut mixed = chain.after(11)[0].transactions()[1].clone();
    mixed.transaction_id = TransactionId::from_bytes([100; 32]);
    mixed.data.transparent_inputs[0].previous_transaction_id = TransactionId::from_bytes([12; 32]);
    mixed.data.transparent_outputs.clear();
    mixed
        .data
        .sapling_spends
        .push(CompactSaplingSpend { nullifier: [9; 32] });
    let mut private = mixed.clone();
    private.index = 2;
    private.transaction_id = TransactionId::from_bytes([101; 32]);
    private.data.transparent_inputs.clear();
    assert!(needs_body(&mixed));
    assert!(!needs_body(&private));
    let sample = |mixed| block(13, parent, vec![coinbase.clone(), mixed, private.clone()]);
    let mut pending = Records::load(&chain, Default::default())?;
    assert!(
        pending
            .append(sample(mixed.clone())?, &mut Bodies::new())
            .is_err()
    );
    let mut stale = Bodies::from([(mixed.transaction_id, (BlockHeight::new(12), vec![]))]);
    let mut pending = Records::load(&chain, Default::default())?;
    assert!(pending.append(sample(mixed.clone())?, &mut stale).is_err());
    mixed.data.fee_zat = Some(0);
    assert!(!needs_body(&mixed));
    chain.append(sample(mixed)?)?;
    let mut records = Records::load(&chain, Default::default())?;
    let entries = records.entries(13, 13);
    assert_eq!(entries.len(), 2);
    assert!(entries[1].shielded_components);
    assert_eq!(
        (
            entries[1].input_count,
            entries[1].output_count,
            entries[1].fee
        ),
        (1, 0, 0)
    );
    assert!(entries[1].outputs[0].is_none());
    assert_eq!(records.history[2].1.len(), 2);
    records.truncate(12)?;
    records.append(chain.after(12)[0].clone(), &mut Bodies::new())?;
    assert_eq!(
        records.display,
        Records::load(&chain, Default::default())?.display
    );
    Ok(())
}

#[test]
fn a_mixed_receipt_can_have_no_transparent_inputs() -> Result<()> {
    use zinder_core::CompactShieldedAction;
    let mut chain = chain_with_spend(11)?;
    let parent = chain.after(11)[0].block_hash();
    let mut coinbase = chain.after(11)[0].transactions()[0].clone();
    coinbase.transaction_id = TransactionId::from_bytes([13; 32]);
    let mut receipt = coinbase.clone();
    receipt.transaction_id = TransactionId::from_bytes([100; 32]);
    receipt.index = 1;
    receipt.data.fee_zat = Some(1234);
    receipt.data.orchard_actions.push(CompactShieldedAction {
        nullifier: [1; 32],
        commitment: [2; 32],
        ephemeral_key: [3; 32],
        ciphertext: [4; 52],
    });
    chain.append(block(13, parent, vec![coinbase, receipt])?)?;
    let records = Records::load(&chain, Default::default())?;
    let entry = &records.entries(13, 13)[1];
    assert!(
        entry.shielded_components && !entry.coinbase && !entry.shielded_and_transparent_funding
    );
    assert_eq!(
        (entry.input_count, entry.output_count, entry.fee),
        (0, 1, 1234)
    );
    assert!(entry.source.script().is_none());
    Ok(())
}

#[test]
fn network_and_coverage_are_part_of_both_map_identities() {
    use dataset::Dataset::{Regtest, Testnet};
    assert!(Regtest.accepts("regtest", GENESIS, START));
    assert!(!Testnet.accepts("regtest", GENESIS, START));
    assert!(Testnet.accepts("testnet", &Testnet.genesis(), Testnet.first()));
    assert!(!Testnet.accepts("testnet", GENESIS, Testnet.first()));
    assert!(!Testnet.accepts("testnet", &Testnet.genesis(), Testnet.first() - 1));
}

#[tokio::test]
async fn publisher_only_accepts_distinct_loopback_endpoints() -> Result<()> {
    for (rpc, listen) in [
        ("0.0.0.0:9102", "127.0.0.1:19090"),
        ("192.0.2.1:9102", "127.0.0.1:19090"),
        ("127.0.0.1:9102", "0.0.0.0:19090"),
        ("127.0.0.1:9102", "127.0.0.1:9102"),
        ("127.0.0.1:0", "127.0.0.1:19090"),
        ("127.0.0.1:9102", "127.0.0.1:0"),
    ] {
        let refused = timeout(
            Duration::from_secs(1),
            serve(
                rpc.parse()?,
                "127.0.0.1:9105".parse()?,
                "127.0.0.1:39232",
                listen.parse()?,
                None,
            ),
        )
        .await?;
        assert!(refused.is_err());
    }
    assert!(WriterReadiness::new("0.0.0.0:9105".parse()?, "node:39232").is_err());
    assert!(WriterReadiness::new("127.0.0.1:0".parse()?, "node:39232").is_err());
    for node in ["192.0.2.1:39232", "127.0.0.1:0", "node:1234"] {
        assert!(WriterReadiness::new("127.0.0.1:9105".parse()?, node).is_err());
    }
    Ok(())
}

fn request(path: &str) -> Result<Request> {
    Ok(Request::get(path).body(Body::empty())?)
}

#[tokio::test]
async fn both_maps_fail_closed_until_one_complete_publication_is_ready() -> Result<()> {
    let status = Arc::new(RwLock::new(Status::Starting));
    let app = router(status.clone());
    for phase in [Status::Starting, Status::Updating, Status::Unavailable] {
        *status.write() = phase;
        assert_eq!(
            app.clone().oneshot(request("/healthz")?).await?.status(),
            200
        );
        for path in [
            "/readyz",
            "/transparent/v1/shards",
            "/transparent/v1/txid/map",
        ] {
            let response = app.clone().oneshot(request(path)?).await?;
            assert_eq!(response.status(), 503);
            assert_eq!(
                response
                    .headers()
                    .get(header::RETRY_AFTER)
                    .context("missing retry hint")?,
                "1"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn in_flight_queries_keep_their_publication_during_replacement() -> Result<()> {
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let wait = started.clone();
    let resume = release.clone();
    let first = Router::new().route(
        "/read",
        get(move || async move {
            started.notify_one();
            resume.notified().await;
            "first"
        }),
    );
    let ready = |routes, generation| {
        Status::Ready(Arc::new(Publication {
            restored: false,
            pin: VisibleTipPin::new(
                BlockHeight::new(12),
                BlockHash::from_bytes([generation; 32]),
            ),
            coverage: Coverage {
                generation: u64::from(generation),
                read_from: Some(1),
                history: Default::default(),
                display: Default::default(),
                height: 12,
                hash: hex::encode([generation; 32]),
                records: 2,
            },
            routes,
        }))
    };
    let status = Arc::new(RwLock::new(ready(first, 1)));
    let app = router(status.clone());
    let pending = tokio::spawn(app.clone().oneshot(request("/read")?));
    timeout(Duration::from_secs(2), wait.notified()).await?;
    *status.write() = ready(Router::new().route("/read", get(|| async { "next" })), 2);
    let next = app.oneshot(request("/read")?).await?;
    assert_eq!(to_bytes(next.into_body(), 8).await?, "next");
    release.notify_one();
    let original = pending.await??;
    assert_eq!(to_bytes(original.into_body(), 8).await?, "first");
    Ok(())
}

fn changes(chain: &Chain, common: u64, settled: u64) -> Result<source::Changes> {
    Ok(source::Changes {
        common,
        blocks: chain.after(common).to_vec(),
        bodies: Default::default(),
        pin: chain.pin().context("missing test chain tip")?,
        settled,
        settled_hash: chain.block_hash(settled),
    })
}

#[test]
fn journal_has_one_writer_and_rejects_unknown_databases_without_changing_them() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("publisher.sqlite");
    let db = journal::open(Some(&file))?;
    assert!(journal::open(Some(&file)).is_err());
    drop(db);
    let reopened = journal::open(Some(&file))?;
    assert!(journal::load(&reopened)?.is_none());
    reopened.pragma_update(None, "user_version", 100)?;
    drop(reopened);
    let before = std::fs::read(&file)?;
    assert!(journal::open(Some(&file)).is_err());
    assert_eq!(std::fs::read(&file)?, before);

    let other = dir.path().join("other.sqlite");
    rusqlite::Connection::open(&other)?.execute_batch("CREATE TABLE unrelated (id INTEGER)")?;
    let before = std::fs::read(&other)?;
    assert!(journal::open(Some(&other)).is_err());
    assert_eq!(std::fs::read(&other)?, before);
    Ok(())
}

#[test]
fn reopening_validates_the_journal_and_tables_before_serving() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("publisher.sqlite");
    let chain = chain_with_spend(11)?;
    let mut db = journal::open(Some(&path))?;
    State::default().advance(&mut db, changes(&chain, 0, 0)?, Withhold::Nothing)?;
    drop(db);
    let mut db = journal::open(Some(&path))?;
    let restored = State::restore(&db)?;
    let saved = restored.published().context("missing restored data")?;
    assert!(saved.restored);
    assert_eq!(saved.coverage.generation, 1);
    assert_eq!(saved.coverage.read_from, None);
    assert_eq!(saved.coverage.records, 3);
    for a in [saved.coverage.history, saved.coverage.display] {
        assert_eq!((a.built, a.reused, a.loaded), (0, 0, 1));
    }
    for (mutation, reason) in [
        (
            "UPDATE head SET digest=zeroblob(32)",
            "corrupt publisher checkpoint",
        ),
        (
            "UPDATE blocks SET wire=zeroblob(1) WHERE height=3",
            "damaged compact block journal",
        ),
        (
            "DELETE FROM blocks WHERE height=12",
            "journal does not reach its checkpoint",
        ),
        (
            "DELETE FROM shards WHERE kind='history'",
            "invalid Regtest publisher checkpoint",
        ),
        (
            "UPDATE shards SET filter=zeroblob(3) WHERE kind='history'",
            "damaged history filter",
        ),
        (
            "UPDATE shards SET directory=zeroblob(1) WHERE kind='display'",
            "damaged PIR table",
        ),
    ] {
        let tx = db.transaction()?;
        assert_eq!(tx.execute(mutation, [])?, 1);
        let err = State::restore(&tx)
            .err()
            .context("accepted damaged state")?;
        assert_eq!(err.to_string(), reason);
        tx.rollback()?;
    }
    Ok(())
}

#[test]
fn failed_publication_leaves_the_previous_tables_and_branch_intact() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("publisher.sqlite");
    let mut db = journal::open(Some(&path))?;
    let full = chain_with_spend(11)?;
    let mut prefix = chain_with_spend(11)?;
    prefix.truncate(11);
    let old = State::default().advance(&mut db, changes(&prefix, 0, 0)?, Withhold::Nothing)?;
    let (checkpoint, _) = journal::load(&db)?.context("missing checkpoint")?;
    db.execute_batch(
        "CREATE TEMP TRIGGER fail_commit BEFORE INSERT ON head
         BEGIN SELECT RAISE(ABORT, 'interrupted publication'); END;",
    )?;
    let failure = old
        .advance(&mut db, changes(&full, 11, 0)?, Withhold::Nothing)
        .err()
        .context("commit should have failed")?;
    assert!(failure.to_string().contains("interrupted publication"));
    drop(db);
    let mut db = journal::open(Some(&path))?;
    let (recovered, _) = journal::load(&db)?.context("lost checkpoint")?;
    assert_eq!(checkpoint, recovered);
    let old = State::restore(&db)?;
    assert_eq!(old.chain.tip(), 11);
    let new = old.advance(&mut db, changes(&full, 11, 0)?, Withhold::Nothing)?;
    let published = new.published().context("missing spend")?;
    assert!(!published.restored);
    let view = &published.coverage;
    assert_eq!(
        (view.generation, view.read_from, view.records),
        (2, Some(12), 3)
    );
    let rewound = new.advance(&mut db, changes(&prefix, 11, 0)?, Withhold::Nothing)?;
    let published = rewound.published().context("missing rollback")?;
    assert!(!published.restored);
    let view = &published.coverage;
    assert_eq!(
        (view.generation, view.read_from, view.records),
        (3, None, 1)
    );
    let replayed = rewound.advance(&mut db, changes(&full, 11, 0)?, Withhold::Nothing)?;
    assert_eq!(
        replayed
            .published()
            .context("missing replay")?
            .coverage
            .records,
        3
    );
    assert_eq!(State::restore(&db)?.chain.pin(), full.pin());
    Ok(())
}

#[test]
fn append_never_rewrites_archives_or_existing_blocks_and_rejects_a_deep_fork() -> Result<()> {
    let payment = CompactTransparentOutput {
        value_zat: 50_000,
        script_pub_key: hex::decode("76a914012345678901234567890123456789012345678988ac")?,
    };
    let mut chain = Chain::default();
    let mut parent = Network::ZcashRegtest.genesis_hash();
    let mut extend = |chain: &mut Chain, height: u32| -> Result<()> {
        let mut id = [0; 32];
        id[..4].copy_from_slice(&height.to_le_bytes());
        let next = block(
            height,
            parent,
            vec![CompactTransaction {
                index: 0,
                transaction_id: TransactionId::from_bytes(id),
                data: CompactTransactionData {
                    transparent_outputs: vec![payment.clone()],
                    ..Default::default()
                },
            }],
        )?;
        parent = next.block_hash();
        chain.append(next)
    };
    for height in 1..=21_010 {
        extend(&mut chain, height)?;
    }
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("publisher.sqlite");
    let mut db = journal::open(Some(&path))?;
    let first =
        State::default().advance(&mut db, changes(&chain, 0, 20_010)?, Withhold::Nothing)?;
    assert_eq!(first.sealed(), 20_010);
    let (initial, _) = journal::load(&db)?.context("missing initial checkpoint")?;
    drop(first);
    drop(db);

    let mut db = journal::open(Some(&path))?;
    let first = State::restore(&db)?;
    db.execute_batch(
        "CREATE TEMP TRIGGER protect_tables BEFORE INSERT ON shards
         WHEN (new.kind='history' AND new.id<4) OR (new.kind='display' AND new.id<2)
         BEGIN SELECT RAISE(ABORT, 'replaced a sealed table'); END;
         CREATE TEMP TRIGGER protect_blocks BEFORE DELETE ON blocks
         WHEN old.height<=21010 BEGIN SELECT RAISE(ABORT, 'rewrote a shared block'); END;",
    )?;
    extend(&mut chain, 21_011)?;
    let updated = first.advance(&mut db, changes(&chain, 21_010, 20_011)?, Withhold::Nothing)?;
    let view = &updated.published().context("missing update")?.coverage;
    assert_eq!((view.history.built, view.history.reused), (1, 4));
    assert_eq!((view.display.built, view.display.reused), (1, 2));
    let before = journal::load(&db)?.context("missing checkpoint")?.0;

    let manifest = |db: &rusqlite::Connection, kind: &str, id: u64| -> Result<serde_json::Value> {
        let bytes: Vec<u8> = db.query_row(
            "SELECT manifest FROM shards WHERE kind=?1 AND id=?2",
            rusqlite::params![kind, id],
            |row| row.get(0),
        )?;
        Ok(serde_json::from_slice(&bytes)?)
    };
    let mut fresh = journal::open(None)?;
    State::default().advance(&mut fresh, changes(&chain, 0, 20_011)?, Withhold::Nothing)?;
    let rebuilt = journal::load(&fresh)?
        .context("missing fresh publication")?
        .0;
    for (kind, old, updated, rebuilt) in [
        (
            "history",
            &initial.history,
            &before.history,
            &rebuilt.history,
        ),
        (
            "display",
            &initial.display,
            &before.display,
            &rebuilt.display,
        ),
    ] {
        let (old_tail, old_sealed) = old.split_last().context("missing initial tail")?;
        let (updated_tail, updated_sealed) =
            updated.split_last().context("missing updated tail")?;
        let (rebuilt_tail, rebuilt_sealed) =
            rebuilt.split_last().context("missing rebuilt tail")?;
        assert_eq!(old_sealed, updated_sealed);
        assert_eq!(updated_sealed, rebuilt_sealed);

        let updated_manifest = manifest(&db, kind, updated.len() as u64 - 1)?;
        let mut rebuilt_manifest = manifest(&fresh, kind, rebuilt.len() as u64 - 1)?;
        assert_eq!(updated_manifest["revision"], 1);
        assert_eq!(updated_manifest["supersedes"], old_tail.as_str());
        assert_ne!(updated_tail, rebuilt_tail);
        rebuilt_manifest["revision"] = updated_manifest["revision"].clone();
        rebuilt_manifest["supersedes"] = updated_manifest["supersedes"].clone();
        assert_eq!(updated_manifest, rebuilt_manifest);
    }
    let err = updated
        .advance(&mut db, changes(&chain, 20_009, 20_011)?, Withhold::Nothing)
        .err()
        .context("accepted a replacement below the seal")?;
    assert_eq!(err.to_string(), "replacement crosses sealed PIR history");
    assert_eq!(journal::load(&db)?.context("lost checkpoint")?.0, before);
    Ok(())
}

#[test]
fn live_history_preserves_original_positions_and_filters_unrepresentable_displays() -> Result<()> {
    use crate::dataset::Dataset::LiveTestnet;
    use zakura_pir_publisher::transparent::events::TransparentEvent;
    let first = u32::try_from(LiveTestnet.first())?;
    let before = BlockHash::from_bytes(
        *zakura_pir_publisher::transparent::filter::BlockHash::from_display_hex(
            LiveTestnet.parent().1,
        )?
        .internal_bytes(),
    );
    let mut records = Records::new(LiveTestnet);
    let mut bodies = records::Bodies::new();
    let empty = records.append(block(first, before, vec![])?, &mut bodies)?;
    let id = TransactionId::from_bytes([17; 32]);
    let received = CompactTransaction {
        index: 3,
        transaction_id: id,
        data: CompactTransactionData {
            fee_zat: Some(53_000),
            transparent_outputs: vec![CompactTransparentOutput {
                value_zat: 945_000,
                script_pub_key: vec![0x51],
            }],
            ..Default::default()
        },
    };
    let spent = CompactTransaction {
        index: 7,
        transaction_id: TransactionId::from_bytes([19; 32]),
        data: CompactTransactionData {
            fee_zat: Some(2_000),
            transparent_inputs: vec![CompactTransparentInput {
                previous_transaction_id: id,
                previous_output_index: 0,
            }],
            ..Default::default()
        },
    };
    let next = block(first + 1, empty.block_hash(), vec![received, spent])?;
    assert!(
        records
            .required_bodies(std::slice::from_ref(&next))?
            .is_empty()
    );
    records.append(next.clone(), &mut bodies)?;
    assert!(records.history[0].1.is_empty());
    let events = &records.history[1].1;
    assert_eq!(events.len(), 2);
    assert!(
        matches!(&events[0].1,TransparentEvent::Receive(r) if r.transaction_index==3 && r.value==945_000)
    );
    assert!(matches!(&events[1].1,TransparentEvent::Spend(s) if s.transaction_index==7));
    assert!(records.display.is_empty());
    records.truncate(u64::from(first))?;
    records.append(next, &mut bodies)?;
    assert_eq!(records.history[1].1.len(), 2);
    Ok(())
}

#[test]
fn testnet_checkpoints_cannot_be_opened_as_regtest_or_vice_versa() -> Result<()> {
    use crate::dataset::Dataset::LiveTestnet;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("testnet.sqlite");
    drop(journal::open_for(Some(&path), LiveTestnet)?);
    let before = std::fs::read(&path)?;
    assert!(journal::open(Some(&path)).is_err());
    assert_eq!(std::fs::read(&path)?, before);
    let path = dir.path().join("regtest.sqlite");
    drop(journal::open(Some(&path))?);
    let before = std::fs::read(&path)?;
    assert!(journal::open_for(Some(&path), LiveTestnet).is_err());
    assert_eq!(std::fs::read(&path)?, before);
    Ok(())
}

#[test]
fn live_inputs_are_removed_on_rewind_and_checked_on_restore() -> Result<()> {
    use crate::dataset::Dataset::LiveTestnet;
    let first = u32::try_from(LiveTestnet.first())?;
    let mut db = journal::open_for(None, LiveTestnet)?;
    let previous = TransactionId::from_bytes([1; 32]);
    let recent = TransactionId::from_bytes([2; 32]);
    let inputs = records::Bodies::from([
        (previous, (BlockHeight::new(first - 1), vec![3, 4])),
        (recent, (BlockHeight::new(first), vec![5, 6])),
    ]);
    let tx = db.transaction()?;
    journal::update_inputs(&tx, u64::from(first - 1), &inputs)?;
    tx.commit()?;
    assert_eq!(journal::inputs(&db)?, inputs);
    let tx = db.transaction()?;
    journal::update_inputs(&tx, u64::from(first - 1), &Default::default())?;
    tx.commit()?;
    let kept = journal::inputs(&db)?;
    assert!(kept.contains_key(&previous) && !kept.contains_key(&recent));
    db.execute("UPDATE inputs SET height=height-1", [])?;
    assert!(journal::inputs(&db).is_err());
    Ok(())
}
