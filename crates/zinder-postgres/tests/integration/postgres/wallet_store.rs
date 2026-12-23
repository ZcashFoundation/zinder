use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::time::Duration;

use eyre::{Result, eyre};
use secrecy::SecretString;
use tokio::task::JoinHandle;
use tokio_postgres::types::Type;
use tokio_postgres::{Client, NoTls};
use zinder_canonical_facts::{
    CanonicalBlockFacts, CanonicalBlockFactsDigestVersion, CanonicalBlockFactsSequenceDigest,
    CanonicalBlockFactsSequenceDigestBuilder, CanonicalBlockFactsSequenceDigestVersion,
    CanonicalBlockReplayFormatVersion, CanonicalTransactionFacts, SerializedBytesDigest,
    ValidatedCanonicalBlockReplay,
};
use zinder_core::{
    BlockHash, BlockHeaderArtifact, BlockHeight, BlockHeightRange, BlockId, ChainEpochId, LockTime,
    Network, PrivacyShape, TransactionComponentCounts, TransactionId,
    TransactionIntrinsicValueBalances, TransactionPublicFacts, TransactionVersion,
    TransparentInputFact, TransparentLock, TransparentLockHash, TransparentOutPoint,
    TransparentOutputFact,
};
use zinder_postgres::{
    PostgresPoolConfig, PostgresStoreError, PostgresWalletSnapshot, PostgresWalletStore,
    PostgresWalletWriterFence, WALLET_ADDRESS_TX_CHUNK_ENTRIES, WalletSchemaRoles,
    prune_displaced_live_blocks_sql, render_schema_ddl, render_wallet_role_grants_ddl,
    render_wallet_schema_ddl,
};
use zinder_wallet_projection::TransparentUtxoSetCommitment;
use zinder_wallet_projection::{
    StoredWalletSpentOutput, StoredWalletUnspentOutput, WALLET_STORE_CONTROL_KEY,
    WalletAddressBalance, WalletAddressTransactionKey, WalletAddressUnspentOutputKey,
    WalletBlockHash, WalletOutpointKey, WalletProjectionBuildState, WalletProjectionContractError,
    WalletProjectionDigestBuilder, WalletProjectionReadyEvidence, WalletProjectionRowFamily,
    WalletProjectionSourcePosition, WalletReorgUndo, WalletStoreControlRecord,
    WalletTransitionError, WalletTransitionPlanLimits, WalletTransitionPublication,
    WalletTransitionRead, WalletTransitionRequest, WalletTransitionStore, WalletUtxoSetSummary,
    apply_wallet_transition, logical_entry_bytes, plan_wallet_transition,
};

struct PgStoreHarness {
    url: String,
    client: Client,
    driver: JoinHandle<()>,
    wallet_schema: String,
    canonical_schema: String,
    roles: Vec<String>,
}

impl PgStoreHarness {
    async fn setup(slug: &str) -> Result<Self> {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL").map_err(|_| {
            eyre!("ZINDER_TEST_POSTGRES_DATABASE_URL must be set to run ignored postgres tests")
        })?;
        let (client, connection) = tokio_postgres::connect(&url, NoTls).await?;
        let driver = tokio::spawn(async move {
            let _ = connection.await;
        });
        let pid = std::process::id();
        let wallet_schema = format!("zpg_ws_{slug}_{pid}");
        let canonical_schema = format!("zpg_cs_{slug}_{pid}");
        zinder_testkit::postgres::drop_test_schema(&client, &wallet_schema).await?;
        zinder_testkit::postgres::drop_test_schema(&client, &canonical_schema).await?;
        let ddl =
            render_wallet_schema_ddl(&wallet_schema, &canonical_schema, Network::ZcashRegtest)?;
        client.batch_execute(&ddl).await?;
        Ok(Self {
            url,
            client,
            driver,
            wallet_schema,
            canonical_schema,
            roles: Vec::new(),
        })
    }

    fn pool_config(&self) -> PostgresPoolConfig {
        PostgresPoolConfig::new(SecretString::from(self.url.clone()), &self.wallet_schema)
    }

    async fn create_disposable_roles(&mut self, slug: &str) -> Result<(String, String, String)> {
        let pid = std::process::id();
        let owner = format!("zpg_wso_{slug}_{pid}");
        let writer = format!("zpg_wsw_{slug}_{pid}");
        let reader = format!("zpg_wsr_{slug}_{pid}");
        for role in [&owner, &writer, &reader] {
            self.roles.push(role.clone());
            self.client
                .batch_execute(&format!(
                    "DO $$ BEGIN
                        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role}') THEN
                            CREATE ROLE {role} NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT LOGIN PASSWORD 'test_pw';
                        END IF;
                    END $$;"
                ))
                .await?;
        }
        Ok((owner, writer, reader))
    }

    async fn cleanup(self) -> Result<()> {
        zinder_testkit::postgres::drop_test_schema(&self.client, &self.wallet_schema).await?;
        zinder_testkit::postgres::drop_test_schema(&self.client, &self.canonical_schema).await?;
        for role in &self.roles {
            let sql = format!(
                "DO $$ BEGIN
                    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role}') THEN
                        DROP OWNED BY {role} CASCADE;
                        DROP ROLE {role};
                    END IF;
                END $$;"
            );
            self.client.batch_execute(&sql).await?;
        }
        drop(self.client);
        self.driver.abort();
        Ok(())
    }
}

#[derive(Clone, Debug)]
struct ReferenceWalletStore {
    unspent_outputs: BTreeMap<WalletOutpointKey, StoredWalletUnspentOutput>,
    unspent_outputs_by_address: BTreeSet<WalletAddressUnspentOutputKey>,
    spent_outputs: BTreeMap<WalletOutpointKey, StoredWalletSpentOutput>,
    address_transactions: BTreeMap<WalletAddressTransactionKey, TransactionId>,
    address_balances: BTreeMap<TransparentLockHash, WalletAddressBalance>,
    reorg_undo: BTreeMap<BlockHeight, WalletReorgUndo>,
    block_hashes: BTreeMap<BlockHeight, WalletBlockHash>,
    control: WalletStoreControlRecord,
}

impl ReferenceWalletStore {
    fn new_checkpointed(
        epoch_id: ChainEpochId,
        checkpoint_tip: BlockId,
        sequence_digest: CanonicalBlockFactsSequenceDigest,
        supported_reorg_depth: u32,
    ) -> Result<Self> {
        let block_hash_row = WalletBlockHash::new(checkpoint_tip);
        let mut block_hashes = BTreeMap::new();
        block_hashes.insert(checkpoint_tip.height, block_hash_row);

        let mut builder = WalletProjectionDigestBuilder::new();
        builder.append_row(
            WalletProjectionRowFamily::BlockHashByHeight,
            &block_hash_row.encode_key(),
            &block_hash_row.encode_value(),
        )?;
        let row_counts = builder.row_counts();
        let (projection_accumulator, projection_digest) = builder.finish_with_accumulator();

        let ready = WalletProjectionReadyEvidence {
            source_position: WalletProjectionSourcePosition::new(epoch_id, checkpoint_tip, 1),
            source_sequence_digest: sequence_digest,
            settled_tip: checkpoint_tip,
            projection_digest,
            projection_accumulator,
            row_counts,
            utxo_summary: WalletUtxoSetSummary {
                utxo_count: 0,
                total_value_zat: 0,
                commitment: TransparentUtxoSetCommitment::empty(),
            },
        };
        let control = WalletStoreControlRecord {
            network: Network::ZcashRegtest,
            supported_reorg_depth,
            writer_generation: 1,
            build_state: WalletProjectionBuildState::Ready(ready),
        };
        Ok(Self {
            unspent_outputs: BTreeMap::new(),
            unspent_outputs_by_address: BTreeSet::new(),
            spent_outputs: BTreeMap::new(),
            address_transactions: BTreeMap::new(),
            address_balances: BTreeMap::new(),
            reorg_undo: BTreeMap::new(),
            block_hashes,
            control,
        })
    }

    fn ready_evidence(&self) -> Result<&WalletProjectionReadyEvidence> {
        if let WalletProjectionBuildState::Ready(ready) = &self.control.build_state {
            Ok(ready)
        } else {
            Err(eyre!("expected READY control state"))
        }
    }

    fn collect_probe_keys(
        &self,
        chain: &FixtureChain,
        height_range: std::ops::RangeInclusive<u32>,
    ) -> BTreeMap<WalletProjectionRowFamily, BTreeSet<Vec<u8>>> {
        let mut keys: BTreeMap<WalletProjectionRowFamily, BTreeSet<Vec<u8>>> = BTreeMap::new();
        for key in self.unspent_outputs.keys().chain(&chain.all_outpoints) {
            keys.entry(WalletProjectionRowFamily::TransparentUnspentOutput)
                .or_default()
                .insert(key.as_bytes().to_vec());
            keys.entry(WalletProjectionRowFamily::TransparentSpentOutput)
                .or_default()
                .insert(key.as_bytes().to_vec());
        }
        for key in self.spent_outputs.keys() {
            keys.entry(WalletProjectionRowFamily::TransparentUnspentOutput)
                .or_default()
                .insert(key.as_bytes().to_vec());
            keys.entry(WalletProjectionRowFamily::TransparentSpentOutput)
                .or_default()
                .insert(key.as_bytes().to_vec());
        }
        for key in self
            .unspent_outputs_by_address
            .iter()
            .chain(&chain.all_addr_outpoints)
        {
            keys.entry(WalletProjectionRowFamily::TransparentUnspentOutputByAddress)
                .or_default()
                .insert(key.as_bytes().to_vec());
        }
        for key in self.address_transactions.keys().chain(&chain.all_addr_txs) {
            keys.entry(WalletProjectionRowFamily::TransparentAddressTransaction)
                .or_default()
                .insert(key.as_bytes().to_vec());
        }
        for lock_hash in self.address_balances.keys().chain(&chain.all_locks) {
            keys.entry(WalletProjectionRowFamily::TransparentAddressBalance)
                .or_default()
                .insert(lock_hash.as_bytes().to_vec());
        }
        for h in height_range {
            let h_bytes = h.to_be_bytes().to_vec();
            keys.entry(WalletProjectionRowFamily::ReorgUndo)
                .or_default()
                .insert(h_bytes.clone());
            keys.entry(WalletProjectionRowFamily::BlockHashByHeight)
                .or_default()
                .insert(h_bytes);
        }
        keys
    }
}

impl WalletTransitionRead for ReferenceWalletStore {
    type Error = PostgresStoreError;

    fn read_unspent_output(
        &self,
        key: WalletOutpointKey,
    ) -> std::result::Result<Option<StoredWalletUnspentOutput>, Self::Error> {
        Ok(self.unspent_outputs.get(&key).cloned())
    }

    fn read_unspent_output_by_address(
        &self,
        key: WalletAddressUnspentOutputKey,
    ) -> std::result::Result<bool, Self::Error> {
        Ok(self.unspent_outputs_by_address.contains(&key))
    }

    fn read_spent_output(
        &self,
        key: WalletOutpointKey,
    ) -> std::result::Result<Option<StoredWalletSpentOutput>, Self::Error> {
        Ok(self.spent_outputs.get(&key).copied())
    }

    fn read_address_transaction(
        &self,
        key: WalletAddressTransactionKey,
    ) -> std::result::Result<Option<TransactionId>, Self::Error> {
        Ok(self.address_transactions.get(&key).copied())
    }

    fn read_address_balance(
        &self,
        address: TransparentLockHash,
    ) -> std::result::Result<Option<WalletAddressBalance>, Self::Error> {
        Ok(self.address_balances.get(&address).copied())
    }

    fn read_reorg_undo(
        &self,
        height: BlockHeight,
    ) -> std::result::Result<Option<WalletReorgUndo>, Self::Error> {
        Ok(self.reorg_undo.get(&height).cloned())
    }

    fn reorg_undo_logical_bytes(&self) -> std::result::Result<u64, Self::Error> {
        let mut total = 0_u64;
        for (height, undo) in &self.reorg_undo {
            let encoded = undo.encode_value()?;
            let entry_bytes = logical_entry_bytes::<PostgresStoreError>(
                &height.value().to_be_bytes(),
                Some(&encoded),
            )
            .map_err(|err| PostgresStoreError::Config {
                reason: err.to_string(),
            })?;
            total = total
                .checked_add(entry_bytes)
                .ok_or_else(|| PostgresStoreError::Config {
                    reason: "undo bytes overflow".to_owned(),
                })?;
        }
        Ok(total)
    }

    fn read_block_hash(
        &self,
        height: BlockHeight,
    ) -> std::result::Result<Option<WalletBlockHash>, Self::Error> {
        Ok(self.block_hashes.get(&height).copied())
    }

    fn read_control(&self) -> std::result::Result<WalletStoreControlRecord, Self::Error> {
        Ok(self.control.clone())
    }
}

impl WalletTransitionStore for ReferenceWalletStore {
    fn apply_transition_batch(
        &mut self,
        publication: WalletTransitionPublication,
    ) -> std::result::Result<(), Self::Error> {
        if self.control.writer_generation != publication.expected_previous_writer_generation {
            return Err(PostgresStoreError::WalletWriterGenerationMismatch {
                expected: publication.expected_previous_writer_generation,
                observed: self.control.writer_generation,
            });
        }
        if Some(publication.control.writer_generation)
            != publication
                .expected_previous_writer_generation
                .checked_add(1)
        {
            return Err(PostgresStoreError::Config {
                reason: "invalid next generation".to_owned(),
            });
        }
        let batch = publication.rows;
        apply_opt_map(&mut self.unspent_outputs, batch.unspent_outputs);
        for (key, present) in batch.unspent_outputs_by_address {
            if present {
                self.unspent_outputs_by_address.insert(key);
            } else {
                self.unspent_outputs_by_address.remove(&key);
            }
        }
        apply_opt_map(&mut self.spent_outputs, batch.spent_outputs);
        apply_opt_map(&mut self.address_transactions, batch.address_transactions);
        apply_opt_map(&mut self.address_balances, batch.address_balances);
        apply_opt_map(&mut self.reorg_undo, batch.reorg_undo);
        apply_opt_map(&mut self.block_hashes, batch.block_hashes);
        self.control = publication.control;
        Ok(())
    }
}

fn apply_opt_map<K: Ord, V>(target: &mut BTreeMap<K, V>, delta: BTreeMap<K, Option<V>>) {
    for (key, maybe_val) in delta {
        match maybe_val {
            Some(entry) => {
                target.insert(key, entry);
            }
            None => {
                target.remove(&key);
            }
        }
    }
}

fn p2pkh_script(fill: u8) -> Vec<u8> {
    let mut script = vec![0x76, 0xa9, 0x14];
    script.extend_from_slice(&[fill; 20]);
    script.extend_from_slice(&[0x88, 0xac]);
    script
}

fn p2sh_script(fill: u8) -> Vec<u8> {
    let mut script = vec![0xa9, 0x14];
    script.extend_from_slice(&[fill; 20]);
    script.push(0x87);
    script
}

fn test_tx(
    txid: TransactionId,
    is_coinbase: bool,
    inputs: Vec<TransparentInputFact>,
    pq_inputs: Vec<TransparentInputFact>,
    outputs: Vec<TransparentOutputFact>,
) -> CanonicalTransactionFacts {
    CanonicalTransactionFacts {
        public_facts: TransactionPublicFacts {
            transaction_id: txid,
            auth_digest: None,
            wtxid: None,
            version: TransactionVersion::V4,
            consensus_branch_id: None,
            lock_time: LockTime::Unlocked,
            expiry_height: None,
            size_bytes: 120,
            counts: TransactionComponentCounts {
                transparent_input_count: u32::try_from(inputs.len()).unwrap_or(u32::MAX),
                transparent_output_count: u32::try_from(outputs.len()).unwrap_or(u32::MAX),
                ..TransactionComponentCounts::EMPTY
            },
            orchard_value_balance_zat: None,
            orchard_anchor: None,
            ironwood_value_balance_zat: None,
            privacy_shape: PrivacyShape::Unclassified,
            is_coinbase,
            unsupported_sections: Vec::new(),
            explicit_fee_zat: None,
            zip233_amount_zat: None,
        },
        serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[0x55]),
        intrinsic_value_balances: TransactionIntrinsicValueBalances::default(),
        transparent_inputs: inputs,
        transparent_outputs: outputs,
        post_quantum_inputs: pq_inputs,
        lockbox_deposits: Vec::new(),
    }
}

fn test_replay_block(
    height: u32,
    parent_hash: [u8; 32],
    block_hash: [u8; 32],
    transactions: Vec<CanonicalTransactionFacts>,
) -> ValidatedCanonicalBlockReplay {
    let block_id_hash = BlockHash::from_bytes(block_hash);
    let facts = CanonicalBlockFacts {
        block_header: BlockHeaderArtifact::new(
            BlockHeight::new(height),
            block_id_hash,
            BlockHash::from_bytes(parent_hash),
            [0; 32],
            [0; 32],
            i64::from(height),
            0,
            [0; 32],
            0,
            0,
        ),
        serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(
            &block_id_hash.as_bytes(),
        ),
        transactions,
    };
    ValidatedCanonicalBlockReplay::from_authenticated_facts(
        facts,
        CanonicalBlockReplayFormatVersion::CURRENT,
        CanonicalBlockFactsDigestVersion::CURRENT,
    )
}

fn replay_block_id(replay: &ValidatedCanonicalBlockReplay) -> BlockId {
    let header = &replay.facts().block_header;
    BlockId::new(header.height, header.block_hash)
}

fn sequence_digest_of(
    blocks: &[&ValidatedCanonicalBlockReplay],
) -> Result<CanonicalBlockFactsSequenceDigest> {
    let mut builder = CanonicalBlockFactsSequenceDigestBuilder::new(
        CanonicalBlockFactsSequenceDigestVersion::CURRENT,
    );
    for replay in blocks {
        builder.try_append(replay.reference_digest())?;
    }
    Ok(builder.finish())
}

fn transition_limits() -> Result<WalletTransitionPlanLimits> {
    let bytes = NonZeroU64::new(64 * 1024 * 1024).ok_or_else(|| eyre!("nonzero limit"))?;
    Ok(WalletTransitionPlanLimits::new(bytes))
}

fn assert_stores_match_all_families(
    pg: &impl WalletTransitionRead<Error = PostgresStoreError>,
    reference: &ReferenceWalletStore,
    probe_keys: &BTreeMap<WalletProjectionRowFamily, BTreeSet<Vec<u8>>>,
) -> Result<()> {
    let pg_ctrl = pg.read_control()?;
    let ref_ctrl = reference.read_control()?;
    assert_eq!(pg_ctrl, ref_ctrl);
    assert_eq!(
        pg.reorg_undo_logical_bytes()?,
        reference.reorg_undo_logical_bytes()?
    );

    for (&family, keys) in probe_keys {
        for key in keys {
            let pg_bytes = pg.read_encoded(family, key)?;
            let ref_bytes = reference.read_encoded(family, key)?;
            assert_eq!(
                pg_bytes,
                ref_bytes,
                "mismatch in family {family:?} for key {}",
                hex::encode(key)
            );
        }
    }
    Ok(())
}

struct FixtureChain {
    checkpoint: ValidatedCanonicalBlockReplay,
    block_101: ValidatedCanonicalBlockReplay,
    block_102_a: ValidatedCanonicalBlockReplay,
    block_102_b: ValidatedCanonicalBlockReplay,
    block_103: ValidatedCanonicalBlockReplay,
    block_104: ValidatedCanonicalBlockReplay,
    all_outpoints: Vec<WalletOutpointKey>,
    all_addr_outpoints: Vec<WalletAddressUnspentOutputKey>,
    all_addr_txs: Vec<WalletAddressTransactionKey>,
    all_locks: Vec<TransparentLockHash>,
    displaced_first_outpoint: TransparentOutPoint,
    pq_outpoint: TransparentOutPoint,
    a_only_outpoint: TransparentOutPoint,
}

struct Block101Seed {
    checkpoint: ValidatedCanonicalBlockReplay,
    block_101: ValidatedCanonicalBlockReplay,
    tx_101_cb: TransactionId,
    tx_101_same_block: TransactionId,
    same_block_outpoint: TransparentOutPoint,
    same_block_out: TransparentOutputFact,
    out_p2pkh: TransparentOutputFact,
    out_p2sh: TransparentOutputFact,
    out_pq: TransparentOutputFact,
    out_empty_raw: TransparentOutputFact,
}

fn build_fixture_chain() -> FixtureChain {
    let checkpoint = test_replay_block(100, [0x99; 32], [0xa0; 32], Vec::new());
    let out_p2pkh = TransparentOutputFact::script(0, 500, p2pkh_script(0x11));
    let out_p2sh = TransparentOutputFact::script(1, 700, p2sh_script(0x22));
    let out_pq = TransparentOutputFact {
        output_index: 2,
        value_zat: 900,
        lock: TransparentLock::PostQuantum {
            format: 1,
            scheme: 2,
            commitment: [0x33; 32],
        },
    };
    let out_empty_raw = TransparentOutputFact::script(3, 150, Vec::new());
    let tx_101_cb = TransactionId::from_bytes([0x10; 32]);
    let tx_101_same_block = TransactionId::from_bytes([0x11; 32]);
    let same_block_out = TransparentOutputFact::script(0, 400, [0x51]);
    let same_block_outpoint = TransparentOutPoint::new(tx_101_cb, 3);
    let block_101 = test_replay_block(
        101,
        [0xa0; 32],
        [0xa1; 32],
        vec![
            test_tx(
                tx_101_cb,
                true,
                vec![TransparentInputFact::new(
                    0,
                    TransparentOutPoint::COINBASE_SENTINEL,
                )],
                Vec::new(),
                vec![
                    out_p2pkh.clone(),
                    out_p2sh.clone(),
                    out_pq.clone(),
                    out_empty_raw.clone(),
                ],
            ),
            test_tx(
                tx_101_same_block,
                false,
                vec![TransparentInputFact::new(0, same_block_outpoint)],
                Vec::new(),
                vec![same_block_out.clone()],
            ),
        ],
    );
    build_fixture_branches(Block101Seed {
        checkpoint,
        block_101,
        tx_101_cb,
        tx_101_same_block,
        same_block_outpoint,
        same_block_out,
        out_p2pkh,
        out_p2sh,
        out_pq,
        out_empty_raw,
    })
}

fn build_fixture_branches(seed: Block101Seed) -> FixtureChain {
    let first_outpoint = TransparentOutPoint::new(seed.tx_101_cb, 0);
    let second_outpoint = TransparentOutPoint::new(seed.tx_101_cb, 1);
    let pq_outpoint = TransparentOutPoint::new(seed.tx_101_cb, 2);
    let tx_102_a_id = TransactionId::from_bytes([0x20; 32]);
    let out_102_a = TransparentOutputFact::script(0, 300, p2sh_script(0x22));
    let a_only_outpoint = TransparentOutPoint::new(tx_102_a_id, 0);
    let block_102_a = test_replay_block(
        102,
        [0xa1; 32],
        [0xa2; 32],
        vec![test_tx(
            tx_102_a_id,
            false,
            vec![TransparentInputFact::new(0, first_outpoint)],
            Vec::new(),
            vec![out_102_a.clone()],
        )],
    );
    let tx_102_b_id = TransactionId::from_bytes([0x21; 32]);
    let out_102_b = TransparentOutputFact::script(0, 400, p2pkh_script(0x11));
    let block_102_b = test_replay_block(
        102,
        [0xa1; 32],
        [0xb2; 32],
        vec![test_tx(
            tx_102_b_id,
            false,
            vec![TransparentInputFact::new(0, second_outpoint)],
            vec![TransparentInputFact::new(0, pq_outpoint)],
            vec![out_102_b.clone()],
        )],
    );
    let tx_103_id = TransactionId::from_bytes([0x30; 32]);
    let out_103 = TransparentOutputFact::script(0, 250, p2sh_script(0x22));
    let block_103 = test_replay_block(
        103,
        [0xb2; 32],
        [0xb3; 32],
        vec![test_tx(
            tx_103_id,
            true,
            vec![TransparentInputFact::new(
                0,
                TransparentOutPoint::COINBASE_SENTINEL,
            )],
            Vec::new(),
            vec![out_103],
        )],
    );
    let block_104 = test_replay_block(104, [0xb3; 32], [0xb4; 32], Vec::new());
    assemble_fixture_chain(
        seed,
        [block_102_a, block_102_b, block_103, block_104],
        &[
            first_outpoint,
            second_outpoint,
            pq_outpoint,
            a_only_outpoint,
        ],
        &[tx_102_b_id, tx_103_id],
        &[out_102_a.lock_hash(), out_102_b.lock_hash()],
    )
}

fn assemble_fixture_chain(
    seed: Block101Seed,
    later_blocks: [ValidatedCanonicalBlockReplay; 4],
    outpoints: &[TransparentOutPoint; 4],
    tx_ids: &[TransactionId; 2],
    branch_locks: &[TransparentLockHash; 2],
) -> FixtureChain {
    let [block_102_a, block_102_b, block_103, block_104] = later_blocks;
    let [first_op, second_op, pq_op, a_only_op] = *outpoints;
    let [tx_102_b_id, tx_103_id] = *tx_ids;
    let [lock_102_a, lock_102_b] = *branch_locks;
    let p2pkh_lock = seed.out_p2pkh.lock_hash();
    let p2sh_lock = seed.out_p2sh.lock_hash();
    let pq_lock = seed.out_pq.lock_hash();
    let empty_lock = seed.out_empty_raw.lock_hash();

    FixtureChain {
        checkpoint: seed.checkpoint,
        block_101: seed.block_101,
        block_102_a,
        block_102_b,
        block_103,
        block_104,
        all_outpoints: vec![
            WalletOutpointKey::new(first_op),
            WalletOutpointKey::new(second_op),
            WalletOutpointKey::new(pq_op),
            WalletOutpointKey::new(seed.same_block_outpoint),
            WalletOutpointKey::new(TransparentOutPoint::new(seed.tx_101_same_block, 0)),
            WalletOutpointKey::new(a_only_op),
            WalletOutpointKey::new(TransparentOutPoint::new(tx_102_b_id, 0)),
            WalletOutpointKey::new(TransparentOutPoint::new(tx_103_id, 0)),
        ],
        all_addr_outpoints: vec![
            WalletAddressUnspentOutputKey::from_parts(p2pkh_lock, BlockHeight::new(101), first_op),
            WalletAddressUnspentOutputKey::from_parts(p2sh_lock, BlockHeight::new(101), second_op),
            WalletAddressUnspentOutputKey::from_parts(pq_lock, BlockHeight::new(101), pq_op),
            WalletAddressUnspentOutputKey::from_parts(lock_102_a, BlockHeight::new(102), a_only_op),
            WalletAddressUnspentOutputKey::from_parts(
                lock_102_b,
                BlockHeight::new(102),
                TransparentOutPoint::new(tx_102_b_id, 0),
            ),
        ],
        all_addr_txs: vec![
            WalletAddressTransactionKey::new(p2pkh_lock, BlockHeight::new(101), 0),
            WalletAddressTransactionKey::new(p2pkh_lock, BlockHeight::new(102), 0),
            WalletAddressTransactionKey::new(p2sh_lock, BlockHeight::new(101), 0),
            WalletAddressTransactionKey::new(p2sh_lock, BlockHeight::new(102), 0),
            WalletAddressTransactionKey::new(pq_lock, BlockHeight::new(101), 0),
            WalletAddressTransactionKey::new(pq_lock, BlockHeight::new(102), 0),
            WalletAddressTransactionKey::new(empty_lock, BlockHeight::new(101), 0),
            WalletAddressTransactionKey::new(empty_lock, BlockHeight::new(101), 1),
        ],
        all_locks: vec![
            p2pkh_lock,
            p2sh_lock,
            pq_lock,
            empty_lock,
            seed.same_block_out.lock_hash(),
        ],
        displaced_first_outpoint: first_op,
        pq_outpoint: pq_op,
        a_only_outpoint: a_only_op,
    }
}

async fn apply_both<I>(
    pg_store: &mut PostgresWalletStore,
    ref_store: &mut ReferenceWalletStore,
    make_request: impl Fn() -> Result<WalletTransitionRequest<I>>,
) -> Result<(PostgresWalletStore,)>
where
    I: IntoIterator<Item = std::result::Result<ValidatedCanonicalBlockReplay, PostgresStoreError>>
        + Send
        + 'static,
    I::IntoIter: Send,
{
    apply_wallet_transition(ref_store, make_request()?)?;
    let req_pg = make_request()?;
    let mut owned_pg = std::mem::replace(
        pg_store,
        PostgresWalletStore::from_snapshot(
            pg_store.snapshot().clone(),
            pg_store.writer_fence().cloned(),
        ),
    );
    let returned = tokio::task::spawn_blocking(move || {
        apply_wallet_transition(&mut owned_pg, req_pg)?;
        Ok::<_, eyre::Report>(owned_pg)
    })
    .await??;
    Ok((returned,))
}

struct TransitionStep<'a> {
    epoch_id: ChainEpochId,
    rollback_range: Option<BlockHeightRange>,
    replay_range: BlockHeightRange,
    blocks: Vec<ValidatedCanonicalBlockReplay>,
    prefix_for_digest: &'a [&'a ValidatedCanonicalBlockReplay],
    settled_tip: BlockId,
    source_gen: u64,
    undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck,
    limits: WalletTransitionPlanLimits,
}

async fn run_transition_step(
    pg_store: PostgresWalletStore,
    ref_store: &mut ReferenceWalletStore,
    step: TransitionStep<'_>,
) -> Result<PostgresWalletStore> {
    let tip = step
        .prefix_for_digest
        .last()
        .map(|b| replay_block_id(b))
        .ok_or_else(|| eyre!("empty digest prefix"))?;
    let seq = sequence_digest_of(step.prefix_for_digest)?;
    let mut pg_mut = pg_store;
    let (updated,) = apply_both(&mut pg_mut, ref_store, || {
        let rows: Vec<std::result::Result<ValidatedCanonicalBlockReplay, PostgresStoreError>> =
            step.blocks.iter().cloned().map(Ok).collect();
        Ok(WalletTransitionRequest {
            rollback_range: step.rollback_range,
            replay_range: step.replay_range,
            replay_rows: rows,
            expected_tip: tip,
            expected_sequence_digest: seq,
            resulting_settled_tip: step.settled_tip,
            resulting_source_position: WalletProjectionSourcePosition::new(
                step.epoch_id,
                tip,
                step.source_gen,
            ),
            undo_suffix_check: step.undo_suffix_check,
            limits: step.limits,
        })
    })
    .await?;
    Ok(updated)
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn append_reorg_and_settlement_match_reference_store_across_all_seven_families() -> Result<()>
{
    let harness = PgStoreHarness::setup("full_cycle").await?;
    let pool_cfg = harness.pool_config();
    let fence =
        PostgresWalletStore::claim_writer_fence(&pool_cfg, "projector-1", Duration::from_secs(60))
            .await?;

    let chain = build_fixture_chain();
    let epoch_id = ChainEpochId::new(1);
    let checkpoint_tip = replay_block_id(&chain.checkpoint);
    let checkpoint_seq = sequence_digest_of(&[&chain.checkpoint])?;
    let limits = transition_limits()?;

    let mut ref_store =
        ReferenceWalletStore::new_checkpointed(epoch_id, checkpoint_tip, checkpoint_seq, 3)?;
    let mut pg_store = PostgresWalletStore::initialize_checkpointed(
        pool_cfg.clone(),
        ref_store.read_control()?,
        fence.clone(),
    )
    .await?;
    let probe_keys = ref_store.collect_probe_keys(&chain, 100..=105);

    pg_store = run_transition_step(
        pg_store,
        &mut ref_store,
        TransitionStep {
            epoch_id,
            rollback_range: None,
            replay_range: BlockHeightRange::inclusive(BlockHeight::new(101), BlockHeight::new(102)),
            blocks: vec![chain.block_101.clone(), chain.block_102_a.clone()],
            prefix_for_digest: &[&chain.checkpoint, &chain.block_101, &chain.block_102_a],
            settled_tip: checkpoint_tip,
            source_gen: 2,
            undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck::Incremental,
            limits,
        },
    )
    .await?;

    let (pg_snap_101, pg_snap_102_a) = open_append_snapshots(&pool_cfg, &chain).await?;
    verify_initial_append_state(&pg_store, &ref_store, &probe_keys).await?;

    pg_store = run_reorg_sequence(
        pg_store,
        &mut ref_store,
        &chain,
        &probe_keys,
        &pg_snap_102_a,
        epoch_id,
        checkpoint_tip,
        limits,
    )
    .await?;

    pg_store = apply_settlement_blocks(pg_store, &mut ref_store, &chain, epoch_id, limits).await?;

    verify_settled_state_and_rebuild(
        &pg_store,
        &ref_store,
        &chain,
        &probe_keys,
        pg_snap_101,
        checkpoint_tip,
        checkpoint_seq,
        epoch_id,
        limits,
    )
    .await?;
    verify_pruned_snapshot_and_contract_errors(&harness, &fence, &pg_store, &chain, pg_snap_102_a)
        .await?;
    harness.cleanup().await
}

async fn open_append_snapshots(
    pool_cfg: &PostgresPoolConfig,
    chain: &FixtureChain,
) -> Result<(PostgresWalletSnapshot, PostgresWalletSnapshot)> {
    let pg_snap_102_a =
        PostgresWalletSnapshot::open(pool_cfg.clone(), Network::ZcashRegtest).await?;
    let pg_snap_101 = PostgresWalletSnapshot::open_at_tip(
        pool_cfg.clone(),
        Network::ZcashRegtest,
        replay_block_id(&chain.block_101),
    )
    .await?;
    Ok((pg_snap_101, pg_snap_102_a))
}

async fn apply_settlement_blocks(
    pg_store: PostgresWalletStore,
    ref_store: &mut ReferenceWalletStore,
    chain: &FixtureChain,
    epoch_id: ChainEpochId,
    limits: WalletTransitionPlanLimits,
) -> Result<PostgresWalletStore> {
    let tip_102_b = replay_block_id(&chain.block_102_b);
    run_transition_step(
        pg_store,
        ref_store,
        TransitionStep {
            epoch_id,
            rollback_range: None,
            replay_range: BlockHeightRange::inclusive(BlockHeight::new(103), BlockHeight::new(104)),
            blocks: vec![chain.block_103.clone(), chain.block_104.clone()],
            prefix_for_digest: &[
                &chain.checkpoint,
                &chain.block_101,
                &chain.block_102_b,
                &chain.block_103,
                &chain.block_104,
            ],
            settled_tip: tip_102_b,
            source_gen: 6,
            undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck::Incremental,
            limits,
        },
    )
    .await
}

#[allow(clippy::too_many_arguments, reason = "test sequence helper")]
async fn run_reorg_sequence(
    mut pg_store: PostgresWalletStore,
    ref_store: &mut ReferenceWalletStore,
    chain: &FixtureChain,
    probe_keys: &BTreeMap<WalletProjectionRowFamily, BTreeSet<Vec<u8>>>,
    pg_snap_102_a: &PostgresWalletSnapshot,
    epoch_id: ChainEpochId,
    checkpoint_tip: BlockId,
    limits: WalletTransitionPlanLimits,
) -> Result<PostgresWalletStore> {
    let range_102 = BlockHeightRange::inclusive(BlockHeight::new(102), BlockHeight::new(102));
    pg_store = run_transition_step(
        pg_store,
        ref_store,
        TransitionStep {
            epoch_id,
            rollback_range: Some(range_102),
            replay_range: range_102,
            blocks: vec![chain.block_102_b.clone()],
            prefix_for_digest: &[&chain.checkpoint, &chain.block_101, &chain.block_102_b],
            settled_tip: checkpoint_tip,
            source_gen: 3,
            undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck::Full,
            limits,
        },
    )
    .await?;
    verify_reorg_and_old_branch_pin(&pg_store, ref_store, probe_keys, chain, pg_snap_102_a).await?;

    pg_store = run_transition_step(
        pg_store,
        ref_store,
        TransitionStep {
            epoch_id,
            rollback_range: Some(range_102),
            replay_range: range_102,
            blocks: vec![chain.block_102_a.clone()],
            prefix_for_digest: &[&chain.checkpoint, &chain.block_101, &chain.block_102_a],
            settled_tip: checkpoint_tip,
            source_gen: 4,
            undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck::Full,
            limits,
        },
    )
    .await?;
    run_transition_step(
        pg_store,
        ref_store,
        TransitionStep {
            epoch_id,
            rollback_range: Some(range_102),
            replay_range: range_102,
            blocks: vec![chain.block_102_b.clone()],
            prefix_for_digest: &[&chain.checkpoint, &chain.block_101, &chain.block_102_b],
            settled_tip: checkpoint_tip,
            source_gen: 5,
            undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck::Full,
            limits,
        },
    )
    .await
}

async fn verify_initial_append_state(
    pg_store: &PostgresWalletStore,
    ref_store: &ReferenceWalletStore,
    probe_keys: &BTreeMap<WalletProjectionRowFamily, BTreeSet<Vec<u8>>>,
) -> Result<()> {
    let pg_check = pg_store.snapshot().clone();
    let ref_check = ref_store.clone();
    let keys_clone = probe_keys.clone();
    tokio::task::spawn_blocking(move || {
        assert_stores_match_all_families(&pg_check, &ref_check, &keys_clone)
    })
    .await?
}

async fn verify_reorg_and_old_branch_pin(
    pg_store: &PostgresWalletStore,
    ref_store: &ReferenceWalletStore,
    probe_keys: &BTreeMap<WalletProjectionRowFamily, BTreeSet<Vec<u8>>>,
    chain: &FixtureChain,
    pg_snap_102_a: &PostgresWalletSnapshot,
) -> Result<()> {
    let pg_check = pg_store.snapshot().clone();
    let ref_check = ref_store.clone();
    let keys_clone = probe_keys.clone();
    let displaced_op = WalletOutpointKey::new(chain.displaced_first_outpoint);
    let pq_op = WalletOutpointKey::new(chain.pq_outpoint);
    let a_op = WalletOutpointKey::new(chain.a_only_outpoint);
    let snap_102_a_clone = pg_snap_102_a.clone();
    tokio::task::spawn_blocking(move || -> Result<()> {
        assert_stores_match_all_families(&pg_check, &ref_check, &keys_clone)?;
        assert!(pg_check.read_unspent_output(displaced_op)?.is_some());
        assert!(pg_check.read_spent_output(displaced_op)?.is_none());
        assert!(pg_check.read_spent_output(pq_op)?.is_some());
        assert!(pg_check.read_unspent_output(a_op)?.is_none());
        assert!(snap_102_a_clone.read_spent_output(displaced_op)?.is_some());
        assert!(snap_102_a_clone.read_unspent_output(a_op)?.is_some());
        Ok(())
    })
    .await?
}

#[allow(clippy::too_many_arguments, reason = "test verification helper")]
async fn verify_settled_state_and_rebuild(
    pg_store: &PostgresWalletStore,
    ref_store: &ReferenceWalletStore,
    chain: &FixtureChain,
    probe_keys: &BTreeMap<WalletProjectionRowFamily, BTreeSet<Vec<u8>>>,
    pg_snap_101: PostgresWalletSnapshot,
    checkpoint_tip: BlockId,
    checkpoint_seq: CanonicalBlockFactsSequenceDigest,
    epoch_id: ChainEpochId,
    limits: WalletTransitionPlanLimits,
) -> Result<()> {
    let tip_102_b = replay_block_id(&chain.block_102_b);
    let tip_104 = replay_block_id(&chain.block_104);
    let seq_104 = sequence_digest_of(&[
        &chain.checkpoint,
        &chain.block_101,
        &chain.block_102_b,
        &chain.block_103,
        &chain.block_104,
    ])?;
    let mut rebuilt =
        ReferenceWalletStore::new_checkpointed(epoch_id, checkpoint_tip, checkpoint_seq, 3)?;
    apply_wallet_transition(
        &mut rebuilt,
        WalletTransitionRequest {
            rollback_range: None,
            replay_range: BlockHeightRange::inclusive(BlockHeight::new(101), BlockHeight::new(104)),
            replay_rows: [
                Ok(chain.block_101.clone()),
                Ok(chain.block_102_b.clone()),
                Ok(chain.block_103.clone()),
                Ok(chain.block_104.clone()),
            ],
            expected_tip: tip_104,
            expected_sequence_digest: seq_104,
            resulting_settled_tip: tip_102_b,
            resulting_source_position: WalletProjectionSourcePosition::new(epoch_id, tip_104, 6),
            undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck::Full,
            limits,
        },
    )?;

    let pg_check = pg_store.snapshot().clone();
    let keys_clone = probe_keys.clone();
    let ref_clone = ref_store.clone();
    let probe_lock = chain.all_locks[0];
    tokio::task::spawn_blocking(move || -> Result<()> {
        assert_stores_match_all_families(&pg_check, &ref_clone, &keys_clone)?;
        assert_eq!(pg_check.ready_evidence()?, rebuilt.ready_evidence()?);
        assert!(pg_check.read_reorg_undo(BlockHeight::new(101))?.is_none());
        assert!(pg_check.read_reorg_undo(BlockHeight::new(102))?.is_none());
        assert!(pg_check.read_reorg_undo(BlockHeight::new(103))?.is_some());
        assert!(pg_check.read_reorg_undo(BlockHeight::new(104))?.is_some());
        let invalidated = pg_snap_101.read_address_balance(probe_lock);
        assert!(matches!(
            invalidated,
            Err(PostgresStoreError::WalletSnapshotInvalidated { .. })
        ));
        Ok(())
    })
    .await?
}

async fn verify_pruned_snapshot_and_contract_errors(
    harness: &PgStoreHarness,
    fence: &PostgresWalletWriterFence,
    pg_store: &PostgresWalletStore,
    chain: &FixtureChain,
    pg_snap_102_a: PostgresWalletSnapshot,
) -> Result<()> {
    let future_cutoff: std::time::SystemTime = harness
        .client
        .query_typed_one("SELECT clock_timestamp() + interval '60 seconds'", &[])
        .await?
        .get(0);
    let prune_sql = prune_displaced_live_blocks_sql(&harness.wallet_schema)?;
    let pruned = harness
        .client
        .query_typed(
            &prune_sql,
            &[
                (&fence.owner_id, Type::TEXT),
                (&i64::try_from(fence.lease_term)?, Type::INT8),
                (&future_cutoff, Type::TIMESTAMPTZ),
            ],
        )
        .await?;
    assert_eq!(pruned.len(), 1);

    let a_only = WalletOutpointKey::new(chain.a_only_outpoint);
    let invalidated_102_a =
        tokio::task::spawn_blocking(move || pg_snap_102_a.read_unspent_output(a_only)).await?;
    assert!(matches!(
        invalidated_102_a,
        Err(PostgresStoreError::WalletSnapshotInvalidated { .. })
    ));

    let bad_key = pg_store
        .snapshot()
        .read_encoded_async(WalletProjectionRowFamily::BlockHashByHeight, &[1, 2])
        .await;
    assert!(matches!(
        bad_key,
        Err(WalletTransitionError::Contract(
            WalletProjectionContractError::DurableFieldLengthMismatch { .. }
        ))
    ));
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn stale_expected_generation_and_fence_failures_leave_no_partial_rows() -> Result<()> {
    let harness = PgStoreHarness::setup("cas_fence").await?;
    let pool_cfg = harness.pool_config();
    let fence =
        PostgresWalletStore::claim_writer_fence(&pool_cfg, "projector-1", Duration::from_secs(60))
            .await?;

    let chain = build_fixture_chain();
    let epoch_id = ChainEpochId::new(1);
    let checkpoint_tip = replay_block_id(&chain.checkpoint);
    let checkpoint_seq = sequence_digest_of(&[&chain.checkpoint])?;
    let limits = transition_limits()?;

    let ref_store =
        ReferenceWalletStore::new_checkpointed(epoch_id, checkpoint_tip, checkpoint_seq, 3)?;
    let mut pg_store = PostgresWalletStore::initialize_checkpointed(
        pool_cfg.clone(),
        ref_store.read_control()?,
        fence.clone(),
    )
    .await?;

    let tip_101 = replay_block_id(&chain.block_101);
    let seq_101 = sequence_digest_of(&[&chain.checkpoint, &chain.block_101])?;
    let b101 = chain.block_101.clone();
    pg_store = tokio::task::spawn_blocking(move || -> Result<PostgresWalletStore> {
        apply_wallet_transition(
            &mut pg_store,
            WalletTransitionRequest {
                rollback_range: None,
                replay_range: BlockHeightRange::inclusive(
                    BlockHeight::new(101),
                    BlockHeight::new(101),
                ),
                replay_rows: [Ok(b101)],
                expected_tip: tip_101,
                expected_sequence_digest: seq_101,
                resulting_settled_tip: checkpoint_tip,
                resulting_source_position: WalletProjectionSourcePosition::new(
                    epoch_id, tip_101, 2,
                ),
                undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck::Incremental,
                limits,
            },
        )?;
        Ok(pg_store)
    })
    .await??;

    // Plan block 102_a without committing to produce a realistic non-empty WalletTransitionPublication.
    let ctrl_gen2 = pg_store.snapshot().control().clone();
    let snap_clone = pg_store.snapshot().clone();
    let b102a = chain.block_102_a.clone();
    let tip_102_a = replay_block_id(&chain.block_102_a);
    let seq_102_a = sequence_digest_of(&[&chain.checkpoint, &chain.block_101, &chain.block_102_a])?;
    let plan = tokio::task::spawn_blocking(move || -> Result<_> {
        let WalletProjectionBuildState::Ready(ready) = &ctrl_gen2.build_state else {
            return Err(eyre!("expected READY"));
        };
        let planned = plan_wallet_transition(
            &snap_clone,
            &ctrl_gen2,
            ready,
            WalletTransitionRequest {
                rollback_range: None,
                replay_range: BlockHeightRange::inclusive(
                    BlockHeight::new(102),
                    BlockHeight::new(102),
                ),
                replay_rows: [Ok(b102a)],
                expected_tip: tip_102_a,
                expected_sequence_digest: seq_102_a,
                resulting_settled_tip: checkpoint_tip,
                resulting_source_position: WalletProjectionSourcePosition::new(
                    epoch_id, tip_102_a, 3,
                ),
                undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck::Incremental,
                limits,
            },
        )?;
        Ok(planned)
    })
    .await??;

    assert_cas_and_fence_rejections(&harness, &mut pg_store, &fence, &plan).await?;
    harness.cleanup().await
}

#[allow(
    clippy::too_many_lines,
    reason = "one fixture walks the CAS, fence takeover and expired-lease refusals in order"
)]
async fn assert_cas_and_fence_rejections(
    harness: &PgStoreHarness,
    pg_store: &mut PostgresWalletStore,
    fence: &PostgresWalletWriterFence,
    plan: &zinder_wallet_projection::PlannedWalletTransition,
) -> Result<()> {
    let next_control = WalletStoreControlRecord {
        writer_generation: 3,
        build_state: WalletProjectionBuildState::Ready(plan.ready_evidence.clone()),
        ..pg_store.snapshot().control().clone()
    };
    let stale_pub = plan.to_publication(1, next_control.clone())?;
    let stale_outcome = pg_store
        .apply_transition_batch_async(std::sync::Arc::new(stale_pub))
        .await;
    assert!(matches!(
        stale_outcome,
        Err(PostgresStoreError::WalletWriterGenerationMismatch {
            expected: 1,
            observed: 2,
        })
    ));

    let valid_pub = std::sync::Arc::new(plan.to_publication(2, next_control)?);
    pg_store.set_writer_fence(Some(PostgresWalletWriterFence::new(
        "other-writer",
        fence.lease_term,
    )));
    assert!(matches!(
        pg_store
            .apply_transition_batch_async(std::sync::Arc::clone(&valid_pub))
            .await,
        Err(PostgresStoreError::WriterFenceLost { .. })
    ));
    pg_store.set_writer_fence(Some(PostgresWalletWriterFence::new(
        fence.owner_id.clone(),
        fence.lease_term + 1,
    )));
    assert!(matches!(
        pg_store
            .apply_transition_batch_async(std::sync::Arc::clone(&valid_pub))
            .await,
        Err(PostgresStoreError::WriterFenceLost { .. })
    ));

    harness
        .client
        .batch_execute(&format!(
            "UPDATE {}.wallet_writer_fence
             SET lease_expires_at = clock_timestamp() - interval '10 seconds'
             WHERE id = 1",
            harness.wallet_schema
        ))
        .await?;
    pg_store.set_writer_fence(Some(fence.clone()));
    assert!(matches!(
        pg_store
            .apply_transition_batch_async(std::sync::Arc::clone(&valid_pub))
            .await,
        Err(PostgresStoreError::WriterFenceLost { .. })
    ));

    let persisted_gen: i64 = harness
        .client
        .query_typed_one(
            &format!(
                "SELECT writer_generation FROM {}.wallet_control WHERE id = 1",
                harness.wallet_schema
            ),
            &[],
        )
        .await?
        .get(0);
    assert_eq!(persisted_gen, 2);

    let live_heights: Vec<i64> = harness
        .client
        .query_typed(
            &format!(
                "SELECT height FROM {}.live_block ORDER BY height ASC",
                harness.wallet_schema
            ),
            &[],
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(live_heights, vec![101]);
    Ok(())
}

fn build_tx_burst_blocks(
    target_script: &[u8],
) -> (ValidatedCanonicalBlockReplay, ValidatedCanonicalBlockReplay) {
    let mut txs_101 = Vec::new();
    for idx in 0_u32..130 {
        let mut txid_bytes = [0x10_u8; 32];
        txid_bytes[..4].copy_from_slice(&idx.to_be_bytes());
        let inputs = if idx == 0 {
            vec![TransparentInputFact::new(
                0,
                TransparentOutPoint::COINBASE_SENTINEL,
            )]
        } else {
            Vec::new()
        };
        txs_101.push(test_tx(
            TransactionId::from_bytes(txid_bytes),
            idx == 0,
            inputs,
            Vec::new(),
            vec![TransparentOutputFact::script(0, 10, target_script.to_vec())],
        ));
    }
    let block_101 = test_replay_block(101, [0xa0; 32], [0xa1; 32], txs_101);

    let mut txs_102 = Vec::new();
    for idx in 0_u32..5 {
        let mut txid_bytes = [0x20_u8; 32];
        txid_bytes[..4].copy_from_slice(&idx.to_be_bytes());
        txs_102.push(test_tx(
            TransactionId::from_bytes(txid_bytes),
            false,
            Vec::new(),
            Vec::new(),
            vec![TransparentOutputFact::script(0, 10, target_script.to_vec())],
        ));
    }
    let block_102 = test_replay_block(102, [0xa1; 32], [0xa2; 32], txs_102);
    (block_101, block_102)
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn single_repeatable_read_transaction_and_settled_chunk_packing() -> Result<()> {
    let mut harness = PgStoreHarness::setup("txn_chunks").await?;
    let (owner, writer, reader) = harness.create_disposable_roles("txn_chunks").await?;
    harness
        .client
        .batch_execute(&render_schema_ddl(
            &harness.canonical_schema,
            Network::ZcashRegtest,
        ))
        .await?;
    let roles = WalletSchemaRoles::new(&owner, &writer, &reader)?;
    let grants =
        render_wallet_role_grants_ddl(&harness.wallet_schema, &harness.canonical_schema, &roles)?;
    harness.client.batch_execute(&grants).await?;

    let pool_cfg = harness.pool_config();
    let fence =
        PostgresWalletStore::claim_writer_fence(&pool_cfg, "projector-1", Duration::from_secs(60))
            .await?;

    let epoch_id = ChainEpochId::new(1);
    let checkpoint = test_replay_block(100, [0x99; 32], [0xa0; 32], Vec::new());
    let checkpoint_tip = replay_block_id(&checkpoint);
    let checkpoint_seq = sequence_digest_of(&[&checkpoint])?;
    let limits = transition_limits()?;

    let mut ref_store =
        ReferenceWalletStore::new_checkpointed(epoch_id, checkpoint_tip, checkpoint_seq, 8)?;
    let mut pg_store =
        PostgresWalletStore::initialize_checkpointed(pool_cfg, ref_store.read_control()?, fence)
            .await?;

    let target_script = p2pkh_script(0x77);
    let target_lock_hash = TransparentLockHash::of_script_pub_key(&target_script);
    let (block_101, block_102) = build_tx_burst_blocks(&target_script);
    let planned_digest =
        plan_101_inside_read_txn(&pg_store, &checkpoint, &block_101, epoch_id, limits).await?;

    pg_store = run_transition_step(
        pg_store,
        &mut ref_store,
        TransitionStep {
            epoch_id,
            rollback_range: None,
            replay_range: BlockHeightRange::inclusive(BlockHeight::new(101), BlockHeight::new(101)),
            blocks: vec![block_101.clone()],
            prefix_for_digest: &[&checkpoint, &block_101],
            settled_tip: replay_block_id(&block_101),
            source_gen: 2,
            undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck::Incremental,
            limits,
        },
    )
    .await?;
    assert_eq!(
        planned_digest,
        pg_store.snapshot().ready_evidence()?.projection_digest
    );

    pg_store = run_transition_step(
        pg_store,
        &mut ref_store,
        TransitionStep {
            epoch_id,
            rollback_range: None,
            replay_range: BlockHeightRange::inclusive(BlockHeight::new(102), BlockHeight::new(102)),
            blocks: vec![block_102.clone()],
            prefix_for_digest: &[&checkpoint, &block_101, &block_102],
            settled_tip: replay_block_id(&block_102),
            source_gen: 3,
            undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck::Incremental,
            limits,
        },
    )
    .await?;
    let _ = pg_store;

    verify_settled_chunks_as_reader(&harness, &ref_store, target_lock_hash, &reader).await?;
    harness.cleanup().await
}

async fn plan_101_inside_read_txn(
    pg_store: &PostgresWalletStore,
    checkpoint: &ValidatedCanonicalBlockReplay,
    block_101: &ValidatedCanonicalBlockReplay,
    epoch_id: ChainEpochId,
    limits: WalletTransitionPlanLimits,
) -> Result<zinder_wallet_projection::WalletProjectionDigest> {
    let tip_101 = replay_block_id(block_101);
    let seq_101 = sequence_digest_of(&[checkpoint, block_101])?;
    let b101_c = block_101.clone();
    let ctrl_100 = pg_store.snapshot().control().clone();
    let snap = pg_store.snapshot().clone();
    let planned = tokio::task::spawn_blocking(move || -> Result<_> {
        let planned = snap.read_transaction(move |txn_view| {
            let WalletProjectionBuildState::Ready(ready) = &ctrl_100.build_state else {
                return Err(PostgresStoreError::StoreNotReady {
                    schema: String::new(),
                });
            };
            plan_wallet_transition(
                txn_view,
                &ctrl_100,
                ready,
                WalletTransitionRequest {
                    rollback_range: None,
                    replay_range: BlockHeightRange::inclusive(
                        BlockHeight::new(101),
                        BlockHeight::new(101),
                    ),
                    replay_rows: [Ok(b101_c)],
                    expected_tip: tip_101,
                    expected_sequence_digest: seq_101,
                    resulting_settled_tip: tip_101,
                    resulting_source_position: WalletProjectionSourcePosition::new(
                        epoch_id, tip_101, 2,
                    ),
                    undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck::Incremental,
                    limits,
                },
            )
            .map_err(|err| PostgresStoreError::Config {
                reason: err.to_string(),
            })
        })?;
        Ok(planned)
    })
    .await??;
    Ok(planned.ready_evidence.projection_digest)
}

async fn verify_settled_chunks_as_reader(
    harness: &PgStoreHarness,
    ref_store: &ReferenceWalletStore,
    target_lock_hash: TransparentLockHash,
    reader: &str,
) -> Result<()> {
    let chunk_counts: Vec<i16> = harness
        .client
        .query_typed(
            &format!(
                "SELECT entry_count FROM {}.settled_address_tx_chunk
                 WHERE lock_hash = $1 ORDER BY first_height ASC, first_tx_index ASC",
                harness.wallet_schema
            ),
            &[(&target_lock_hash.as_bytes().as_slice(), Type::BYTEA)],
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(
        chunk_counts,
        vec![i16::try_from(WALLET_ADDRESS_TX_CHUNK_ENTRIES)?, 7]
    );

    let mut parsed_url = url::Url::parse(&harness.url)?;
    parsed_url
        .set_username(reader)
        .map_err(|()| eyre!("set username"))?;
    parsed_url
        .set_password(Some("test_pw"))
        .map_err(|()| eyre!("set password"))?;
    let reader_cfg = PostgresPoolConfig::new(
        SecretString::from(String::from(parsed_url)),
        &harness.wallet_schema,
    );
    let reader_snap = PostgresWalletSnapshot::open(reader_cfg, Network::ZcashRegtest).await?;
    let ref_clone = ref_store.clone();
    tokio::task::spawn_blocking(move || -> Result<()> {
        reader_snap.read_transaction(move |txn_view| {
            for (height_val, count) in [(101_u32, 130_u32), (102_u32, 5_u32)] {
                for idx in 0..count {
                    let key = WalletAddressTransactionKey::new(
                        target_lock_hash,
                        BlockHeight::new(height_val),
                        idx,
                    );
                    let expected = ref_clone
                        .read_address_transaction(key)?
                        .map(|tx| tx.as_bytes().to_vec());
                    let actual = txn_view
                        .read_encoded(
                            WalletProjectionRowFamily::TransparentAddressTransaction,
                            key.as_bytes(),
                        )
                        .map_err(|err| PostgresStoreError::Config {
                            reason: err.to_string(),
                        })?;
                    assert_eq!(actual, expected);
                }
            }
            let bal_pg = txn_view.read_address_balance(target_lock_hash)?;
            let bal_ref = ref_clone.read_address_balance(target_lock_hash)?;
            assert_eq!(bal_pg, bal_ref);
            assert_eq!(bal_pg.map(|bal| bal.balance_zat), Some(1_350));
            // Verify misses past the final packed entry in chunk 1 (101, 130) and
            // past the final chunk at (102, 5) return None cleanly.
            for (miss_h, miss_idx) in [(101_u32, 130_u32), (102_u32, 5_u32), (102_u32, 99_u32)] {
                let miss_key = WalletAddressTransactionKey::new(
                    target_lock_hash,
                    BlockHeight::new(miss_h),
                    miss_idx,
                );
                assert_eq!(txn_view.read_address_transaction(miss_key)?, None);
            }
            let _ = WALLET_STORE_CONTROL_KEY;
            Ok(())
        })?;
        Ok(())
    })
    .await?
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn read_control_refuses_historical_pin() -> Result<()> {
    let harness = PgStoreHarness::setup("hist_ctrl").await?;
    let pool_cfg = harness.pool_config();
    let fence =
        PostgresWalletStore::claim_writer_fence(&pool_cfg, "projector-1", Duration::from_secs(60))
            .await?;

    let chain = build_fixture_chain();
    let epoch_id = ChainEpochId::new(1);
    let checkpoint_tip = replay_block_id(&chain.checkpoint);
    let checkpoint_seq = sequence_digest_of(&[&chain.checkpoint])?;
    let limits = transition_limits()?;

    let mut ref_store =
        ReferenceWalletStore::new_checkpointed(epoch_id, checkpoint_tip, checkpoint_seq, 3)?;
    let wrong_fence = PostgresWalletWriterFence::new("wrong-projector", fence.lease_term);
    let unfenced_init = PostgresWalletStore::initialize_checkpointed(
        pool_cfg.clone(),
        ref_store.read_control()?,
        wrong_fence,
    )
    .await;
    assert!(matches!(
        unfenced_init,
        Err(PostgresStoreError::WriterFenceLost { .. })
    ));

    let pg_store = PostgresWalletStore::initialize_checkpointed(
        pool_cfg.clone(),
        ref_store.read_control()?,
        fence,
    )
    .await?;
    let _pg_store = run_transition_step(
        pg_store,
        &mut ref_store,
        TransitionStep {
            epoch_id,
            rollback_range: None,
            replay_range: BlockHeightRange::inclusive(BlockHeight::new(101), BlockHeight::new(102)),
            blocks: vec![chain.block_101.clone(), chain.block_102_a.clone()],
            prefix_for_digest: &[&chain.checkpoint, &chain.block_101, &chain.block_102_a],
            settled_tip: checkpoint_tip,
            source_gen: 2,
            undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck::Incremental,
            limits,
        },
    )
    .await?;

    assert_historical_pin_read_control_refused(&pool_cfg, &chain).await?;
    harness.cleanup().await
}

async fn assert_historical_pin_read_control_refused(
    pool_cfg: &PostgresPoolConfig,
    chain: &FixtureChain,
) -> Result<()> {
    let tip_101 = replay_block_id(&chain.block_101);
    let tip_102_a = replay_block_id(&chain.block_102_a);
    let hist_snap =
        PostgresWalletSnapshot::open_at_tip(pool_cfg.clone(), Network::ZcashRegtest, tip_101)
            .await?;
    let curr_snap = PostgresWalletSnapshot::open(pool_cfg.clone(), Network::ZcashRegtest).await?;

    tokio::task::spawn_blocking(move || -> Result<()> {
        let ctrl = curr_snap.read_control()?;
        let WalletProjectionBuildState::Ready(ready) = ctrl.build_state else {
            return Err(eyre!("expected READY control"));
        };
        assert_eq!(ready.source_position.tip, tip_102_a);

        // Historical pin still answers point reads, but refuses read_control.
        assert_eq!(
            hist_snap.read_block_hash(BlockHeight::new(101))?,
            Some(WalletBlockHash::new(tip_101))
        );
        assert!(matches!(
            hist_snap.read_control(),
            Err(PostgresStoreError::InvalidRequest { .. })
        ));
        let txn_err = hist_snap.read_transaction(|txn_view| txn_view.read_control());
        assert!(matches!(
            txn_err,
            Err(PostgresStoreError::InvalidRequest { .. })
        ));
        Ok(())
    })
    .await?
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn prune_displaced_live_blocks_respects_fence_grace_period_and_settled_tip() -> Result<()> {
    let harness = PgStoreHarness::setup("prune_store").await?;
    let pool_cfg = harness.pool_config();
    let fence =
        PostgresWalletStore::claim_writer_fence(&pool_cfg, "projector-1", Duration::from_secs(60))
            .await?;

    let chain = build_fixture_chain();
    let epoch_id = ChainEpochId::new(1);
    let checkpoint_tip = replay_block_id(&chain.checkpoint);
    let checkpoint_seq = sequence_digest_of(&[&chain.checkpoint])?;

    let mut ref_store =
        ReferenceWalletStore::new_checkpointed(epoch_id, checkpoint_tip, checkpoint_seq, 4)?;
    let pg_store = PostgresWalletStore::initialize_checkpointed(
        pool_cfg,
        ref_store.read_control()?,
        fence.clone(),
    )
    .await?;

    let (mut pg_store, block_103_a) =
        setup_displaced_prune_blocks(pg_store, &mut ref_store, &chain, epoch_id).await?;

    verify_prune_semantics(&harness, &mut pg_store, &fence, &chain, &block_103_a).await?;
    harness.cleanup().await
}

fn build_block_103_a() -> ValidatedCanonicalBlockReplay {
    let tx_103_a = TransactionId::from_bytes([0x39; 32]);
    test_replay_block(
        103,
        [0xb2; 32],
        [0xa3; 32],
        vec![test_tx(
            tx_103_a,
            true,
            vec![TransparentInputFact::new(
                0,
                TransparentOutPoint::COINBASE_SENTINEL,
            )],
            Vec::new(),
            vec![TransparentOutputFact::script(0, 275, p2sh_script(0x23))],
        )],
    )
}

async fn setup_displaced_prune_blocks(
    mut pg_store: PostgresWalletStore,
    ref_store: &mut ReferenceWalletStore,
    chain: &FixtureChain,
    epoch_id: ChainEpochId,
) -> Result<(PostgresWalletStore, ValidatedCanonicalBlockReplay)> {
    let checkpoint_tip = replay_block_id(&chain.checkpoint);
    let limits = transition_limits()?;

    // Append 101 + 102_a, then reorg to 102_b + 103_a (displacing 102_a).
    pg_store = run_transition_step(
        pg_store,
        ref_store,
        TransitionStep {
            epoch_id,
            rollback_range: None,
            replay_range: BlockHeightRange::inclusive(BlockHeight::new(101), BlockHeight::new(102)),
            blocks: vec![chain.block_101.clone(), chain.block_102_a.clone()],
            prefix_for_digest: &[&chain.checkpoint, &chain.block_101, &chain.block_102_a],
            settled_tip: checkpoint_tip,
            source_gen: 2,
            undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck::Incremental,
            limits,
        },
    )
    .await?;

    let block_103_a = build_block_103_a();
    pg_store = run_transition_step(
        pg_store,
        ref_store,
        TransitionStep {
            epoch_id,
            rollback_range: Some(BlockHeightRange::inclusive(
                BlockHeight::new(102),
                BlockHeight::new(102),
            )),
            replay_range: BlockHeightRange::inclusive(BlockHeight::new(102), BlockHeight::new(103)),
            blocks: vec![chain.block_102_b.clone(), block_103_a.clone()],
            prefix_for_digest: &[
                &chain.checkpoint,
                &chain.block_101,
                &chain.block_102_b,
                &block_103_a,
            ],
            settled_tip: checkpoint_tip,
            source_gen: 3,
            undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck::Full,
            limits,
        },
    )
    .await?;

    // Reorg 103_a -> 103_b + 104 while settling through 102_b.
    // Displaced 102_a is at height <= settled_tip (102); displaced 103_a is > settled_tip.
    pg_store = run_transition_step(
        pg_store,
        ref_store,
        TransitionStep {
            epoch_id,
            rollback_range: Some(BlockHeightRange::inclusive(
                BlockHeight::new(103),
                BlockHeight::new(103),
            )),
            replay_range: BlockHeightRange::inclusive(BlockHeight::new(103), BlockHeight::new(104)),
            blocks: vec![chain.block_103.clone(), chain.block_104.clone()],
            prefix_for_digest: &[
                &chain.checkpoint,
                &chain.block_101,
                &chain.block_102_b,
                &chain.block_103,
                &chain.block_104,
            ],
            settled_tip: replay_block_id(&chain.block_102_b),
            source_gen: 4,
            undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck::Full,
            limits,
        },
    )
    .await?;

    Ok((pg_store, block_103_a))
}

async fn verify_prune_semantics(
    harness: &PgStoreHarness,
    pg_store: &mut PostgresWalletStore,
    fence: &PostgresWalletWriterFence,
    chain: &FixtureChain,
    block_103_a: &ValidatedCanonicalBlockReplay,
) -> Result<()> {
    let pool_cfg = harness.pool_config();
    let hash_102_a = replay_block_id(&chain.block_102_a).hash.as_bytes();
    let hash_103_a = replay_block_id(block_103_a).hash.as_bytes();

    // Age both displaced blocks past a 60s grace period.
    harness
        .client
        .execute_typed(
            &format!(
                "UPDATE {}.live_block
                 SET displaced_at = clock_timestamp() - interval '120 seconds'
                 WHERE block_hash = ANY($1::bytea[])",
                harness.wallet_schema
            ),
            &[(
                &vec![hash_102_a.as_slice(), hash_103_a.as_slice()],
                Type::BYTEA_ARRAY,
            )],
        )
        .await?;

    // Missing fence and expired lease must fail with WriterFenceLost without deleting anything.
    pg_store.set_writer_fence(None);
    assert!(matches!(
        pg_store
            .prune_displaced_live_blocks(Duration::from_secs(60))
            .await,
        Err(PostgresStoreError::WriterFenceLost { .. })
    ));
    harness
        .client
        .batch_execute(&format!(
            "UPDATE {}.wallet_writer_fence
             SET lease_expires_at = clock_timestamp() - interval '10 seconds'
             WHERE id = 1",
            harness.wallet_schema
        ))
        .await?;
    pg_store.set_writer_fence(Some(fence.clone()));
    assert!(matches!(
        pg_store
            .prune_displaced_live_blocks(Duration::from_secs(60))
            .await,
        Err(PostgresStoreError::WriterFenceLost { .. })
    ));
    assert_live_block_and_deltas_present(&harness.client, &harness.wallet_schema, &hash_102_a)
        .await?;

    // Reclaim a live lease. A long grace period prunes nothing; a 60s grace
    // period prunes only 102_a (height <= settled_tip), keeping 103_a (> settled_tip)
    // and active live blocks.
    let live_fence =
        PostgresWalletStore::claim_writer_fence(&pool_cfg, "projector-1", Duration::from_secs(60))
            .await?;
    pg_store.set_writer_fence(Some(live_fence));
    assert_eq!(
        pg_store
            .prune_displaced_live_blocks(Duration::from_secs(3600))
            .await?,
        0
    );
    assert_eq!(
        pg_store
            .prune_displaced_live_blocks(Duration::from_secs(60))
            .await?,
        1
    );

    assert_live_block_and_deltas_gone(&harness.client, &harness.wallet_schema, &hash_102_a).await?;
    assert_live_block_and_deltas_present(&harness.client, &harness.wallet_schema, &hash_103_a)
        .await?;
    let active_heights: Vec<i64> = harness
        .client
        .query_typed(
            &format!(
                "SELECT height FROM {}.live_block WHERE displaced = FALSE ORDER BY height ASC",
                harness.wallet_schema
            ),
            &[],
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(active_heights, vec![103, 104]);
    Ok(())
}

fn build_seed_512_block(
    height: u32,
    parent_hash: [u8; 32],
    block_hash: [u8; 32],
) -> (ValidatedCanonicalBlockReplay, Vec<TransparentOutPoint>) {
    let mut outputs = Vec::with_capacity(512);
    let mut outpoints = Vec::with_capacity(512);
    let txid = TransactionId::from_bytes([0x41; 32]);
    let values = [50_u64, 500, 20_000, 3_000_000, 500_000_000, 50_000_000_000];
    for idx in 0_u32..512 {
        let value_zat = values[usize::try_from(idx).unwrap_or(0) % values.len()];
        let script = match idx % 3 {
            0 => p2pkh_script(u8::try_from(idx % 251).unwrap_or(1)),
            1 => p2sh_script(u8::try_from(idx % 251).unwrap_or(2)),
            _ => vec![0x51, u8::try_from(idx % 200 + 1).unwrap_or(1)],
        };
        outputs.push(TransparentOutputFact::script(idx, value_zat, script));
        outpoints.push(TransparentOutPoint::new(txid, idx));
    }
    let tx = test_tx(
        txid,
        true,
        vec![TransparentInputFact::new(
            0,
            TransparentOutPoint::COINBASE_SENTINEL,
        )],
        Vec::new(),
        outputs,
    );
    (
        test_replay_block(height, parent_hash, block_hash, vec![tx]),
        outpoints,
    )
}

fn build_1024_outpoint_block(
    height: u32,
    parent_hash: [u8; 32],
    block_hash: [u8; 32],
    spent_outpoints: &[TransparentOutPoint],
) -> ValidatedCanonicalBlockReplay {
    let mut inputs = Vec::with_capacity(spent_outpoints.len());
    for (idx, outpoint) in spent_outpoints.iter().enumerate() {
        inputs.push(TransparentInputFact::new(
            u32::try_from(idx).unwrap_or(u32::MAX),
            *outpoint,
        ));
    }
    let mut outputs = Vec::with_capacity(512);
    for idx in 0_u32..512 {
        outputs.push(TransparentOutputFact::script(
            idx,
            1_000,
            p2pkh_script(u8::try_from((idx % 16) + 1).unwrap_or(1)),
        ));
    }
    let mut txid_bytes = [0x88_u8; 32];
    txid_bytes[..4].copy_from_slice(&height.to_be_bytes());
    let tx = test_tx(
        TransactionId::from_bytes(txid_bytes),
        false,
        inputs,
        Vec::new(),
        outputs,
    );
    test_replay_block(height, parent_hash, block_hash, vec![tx])
}

fn window_block_hash(height: u32) -> [u8; 32] {
    let mut hash = [0xaa_u8; 32];
    hash[..4].copy_from_slice(&height.to_be_bytes());
    hash
}

fn build_1000_block_window_tail(mut prev_hash: [u8; 32]) -> Vec<ValidatedCanonicalBlockReplay> {
    let tx_102_a = TransactionId::from_bytes([0x62; 32]);
    let tx_102_b = TransactionId::from_bytes([0x63; 32]);
    let out_102_pq = TransparentOutputFact {
        output_index: 0,
        value_zat: 12_345_678,
        lock: TransparentLock::PostQuantum {
            format: 1,
            scheme: 2,
            commitment: [0x55; 32],
        },
    };
    let out_102_same = TransparentOutputFact::script(1, 250, p2pkh_script(0x42));
    let hash_102 = window_block_hash(102);
    let block_102 = test_replay_block(
        102,
        prev_hash,
        hash_102,
        vec![
            test_tx(
                tx_102_a,
                false,
                Vec::new(),
                Vec::new(),
                vec![out_102_pq, out_102_same],
            ),
            test_tx(
                tx_102_b,
                false,
                vec![TransparentInputFact::new(
                    0,
                    TransparentOutPoint::new(tx_102_a, 1),
                )],
                Vec::new(),
                vec![TransparentOutputFact::script(0, 200, p2sh_script(0x43))],
            ),
        ],
    );
    let hash_103 = window_block_hash(103);
    let block_103 = test_replay_block(
        103,
        hash_102,
        hash_103,
        vec![test_tx(
            TransactionId::from_bytes([0x64; 32]),
            false,
            Vec::new(),
            vec![TransparentInputFact::new(
                0,
                TransparentOutPoint::new(tx_102_a, 0),
            )],
            vec![TransparentOutputFact::script(
                0,
                9_000_000,
                p2pkh_script(0x44),
            )],
        )],
    );
    let mut blocks = Vec::with_capacity(999);
    blocks.push(block_102);
    blocks.push(block_103);
    prev_hash = hash_103;
    for height in 104_u32..=1100 {
        let next_hash = window_block_hash(height);
        blocks.push(test_replay_block(height, prev_hash, next_hash, Vec::new()));
        prev_hash = next_hash;
    }
    blocks
}

async fn plan_1024_outpoint_block_with_statement_count(
    snap: PostgresWalletSnapshot,
    control: WalletStoreControlRecord,
    candidate_block: ValidatedCanonicalBlockReplay,
    seq_digest: CanonicalBlockFactsSequenceDigest,
    epoch_id: ChainEpochId,
) -> Result<u64> {
    let candidate_tip = replay_block_id(&candidate_block);
    let candidate_height = candidate_block.facts().block_header.height;
    let limits = transition_limits()?.with_max_undo_bytes(64 * 1024 * 1024);
    tokio::task::spawn_blocking(move || -> Result<u64> {
        let stmts = snap.read_transaction(move |txn_view| {
            let WalletProjectionBuildState::Ready(ready) = &control.build_state else {
                return Err(PostgresStoreError::StoreNotReady {
                    schema: String::new(),
                });
            };
            let _planned = plan_wallet_transition(
                txn_view,
                &control,
                ready,
                WalletTransitionRequest {
                    rollback_range: None,
                    replay_range: BlockHeightRange::inclusive(candidate_height, candidate_height),
                    replay_rows: [Ok(candidate_block)],
                    expected_tip: candidate_tip,
                    expected_sequence_digest: seq_digest,
                    resulting_settled_tip: ready.settled_tip,
                    resulting_source_position: WalletProjectionSourcePosition::new(
                        epoch_id,
                        candidate_tip,
                        control.writer_generation + 1,
                    ),
                    undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck::Incremental,
                    limits,
                },
            )
            .map_err(|err| PostgresStoreError::Config {
                reason: err.to_string(),
            })?;
            Ok(txn_view.statement_count())
        })?;
        Ok(stmts)
    })
    .await?
}

async fn verify_cached_reorg_undo_bytes_statement_count(
    snap: PostgresWalletSnapshot,
    expected_bytes: u64,
) -> Result<()> {
    tokio::task::spawn_blocking(move || -> Result<()> {
        snap.read_transaction(move |txn_view| {
            let first = txn_view.reorg_undo_logical_bytes()?;
            let after_first = txn_view.statement_count();
            let second = txn_view.reorg_undo_logical_bytes()?;
            let after_second = txn_view.statement_count();
            if first != expected_bytes || second != expected_bytes {
                return Err(PostgresStoreError::Config {
                    reason: format!(
                        "reorg_undo_logical_bytes mismatch: first={first}, second={second}, expected={expected_bytes}"
                    ),
                });
            }
            if after_first != 2 || after_second != 3 {
                return Err(PostgresStoreError::Config {
                    reason: format!(
                        "expected 2 statements for first reorg_undo_logical_bytes and 1 for second, got ({after_first}, {after_second})"
                    ),
                });
            }
            Ok(())
        })?;
        Ok(())
    })
    .await?
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn planning_pass_statement_count_is_independent_of_live_window_width() -> Result<()> {
    let harness_w1 = PgStoreHarness::setup("perf_w1").await?;
    let harness_w1000 = PgStoreHarness::setup("perf_w1000").await?;
    let epoch_id = ChainEpochId::new(1);
    let limits = transition_limits()?.with_max_undo_bytes(64 * 1024 * 1024);

    let checkpoint = test_replay_block(100, [0x99; 32], [0xa0; 32], Vec::new());
    let checkpoint_tip = replay_block_id(&checkpoint);
    let checkpoint_seq = sequence_digest_of(&[&checkpoint])?;
    let hash_101 = window_block_hash(101);
    let (block_101, seed_outpoints) = build_seed_512_block(101, [0xa0; 32], hash_101);

    let stmts_w1 = run_w1_planning_probe(
        &harness_w1,
        &checkpoint,
        &block_101,
        &seed_outpoints,
        (epoch_id, checkpoint_tip, checkpoint_seq, limits),
    )
    .await?;

    let stmts_w1000 = run_w1000_planning_probe(
        &harness_w1000,
        &checkpoint,
        &block_101,
        &seed_outpoints,
        (epoch_id, checkpoint_tip, checkpoint_seq, limits),
    )
    .await?;

    // Planning pass SQL statements at W=1,000 match W=1 identically and stay
    // strictly bounded by the block's outpoint reads + 2 (fork walk + undo bytes).
    assert_eq!(stmts_w1000, stmts_w1);
    assert!(
        stmts_w1000 <= 4 * 1024 + 64,
        "expected fixed statement bound independent of W=1000, got {stmts_w1000}"
    );

    harness_w1.cleanup().await?;
    harness_w1000.cleanup().await
}

async fn run_w1_planning_probe(
    harness: &PgStoreHarness,
    checkpoint: &ValidatedCanonicalBlockReplay,
    block_101: &ValidatedCanonicalBlockReplay,
    seed_outpoints: &[TransparentOutPoint],
    meta: (
        ChainEpochId,
        BlockId,
        CanonicalBlockFactsSequenceDigest,
        WalletTransitionPlanLimits,
    ),
) -> Result<u64> {
    let (epoch_id, checkpoint_tip, checkpoint_seq, limits) = meta;
    let pool_cfg = harness.pool_config();
    let fence =
        PostgresWalletStore::claim_writer_fence(&pool_cfg, "projector-1", Duration::from_secs(60))
            .await?;
    let mut ref_store =
        ReferenceWalletStore::new_checkpointed(epoch_id, checkpoint_tip, checkpoint_seq, 1_024)?;
    let mut pg_store =
        PostgresWalletStore::initialize_checkpointed(pool_cfg, ref_store.read_control()?, fence)
            .await?;
    pg_store = run_transition_step(
        pg_store,
        &mut ref_store,
        TransitionStep {
            epoch_id,
            rollback_range: None,
            replay_range: BlockHeightRange::inclusive(BlockHeight::new(101), BlockHeight::new(101)),
            blocks: vec![block_101.clone()],
            prefix_for_digest: &[checkpoint, block_101],
            settled_tip: checkpoint_tip,
            source_gen: 2,
            undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck::Incremental,
            limits,
        },
    )
    .await?;
    let second_block = build_1024_outpoint_block(
        102,
        replay_block_id(block_101).hash.as_bytes(),
        window_block_hash(9_001),
        seed_outpoints,
    );
    let seq_102 = sequence_digest_of(&[checkpoint, block_101, &second_block])?;
    plan_1024_outpoint_block_with_statement_count(
        pg_store.snapshot().clone(),
        pg_store.snapshot().control().clone(),
        second_block,
        seq_102,
        epoch_id,
    )
    .await
}

async fn run_w1000_planning_probe(
    harness: &PgStoreHarness,
    checkpoint: &ValidatedCanonicalBlockReplay,
    block_101: &ValidatedCanonicalBlockReplay,
    seed_outpoints: &[TransparentOutPoint],
    meta: (
        ChainEpochId,
        BlockId,
        CanonicalBlockFactsSequenceDigest,
        WalletTransitionPlanLimits,
    ),
) -> Result<u64> {
    let (epoch_id, checkpoint_tip, checkpoint_seq, limits) = meta;
    let pool_cfg = harness.pool_config();
    let fence =
        PostgresWalletStore::claim_writer_fence(&pool_cfg, "projector-1", Duration::from_secs(60))
            .await?;
    let mut ref_store =
        ReferenceWalletStore::new_checkpointed(epoch_id, checkpoint_tip, checkpoint_seq, 1_024)?;
    let mut pg_store =
        PostgresWalletStore::initialize_checkpointed(pool_cfg, ref_store.read_control()?, fence)
            .await?;

    let mut window_blocks = Vec::with_capacity(1_000);
    window_blocks.push(block_101.clone());
    window_blocks.extend(build_1000_block_window_tail(
        replay_block_id(block_101).hash.as_bytes(),
    ));
    let mut prefix: Vec<&ValidatedCanonicalBlockReplay> = Vec::with_capacity(1_001);
    prefix.push(checkpoint);
    prefix.extend(window_blocks.iter());
    pg_store = run_transition_step(
        pg_store,
        &mut ref_store,
        TransitionStep {
            epoch_id,
            rollback_range: None,
            replay_range: BlockHeightRange::inclusive(
                BlockHeight::new(101),
                BlockHeight::new(1100),
            ),
            blocks: window_blocks.clone(),
            prefix_for_digest: &prefix,
            settled_tip: checkpoint_tip,
            source_gen: 2,
            undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck::Incremental,
            limits,
        },
    )
    .await?;
    let ref_bytes = ref_store.reorg_undo_logical_bytes()?;
    verify_cached_reorg_undo_bytes_statement_count(pg_store.snapshot().clone(), ref_bytes).await?;

    let candidate_block = build_1024_outpoint_block(
        1101,
        window_block_hash(1100),
        window_block_hash(9_002),
        seed_outpoints,
    );
    prefix.push(&candidate_block);
    let seq_1101 = sequence_digest_of(&prefix)?;
    plan_1024_outpoint_block_with_statement_count(
        pg_store.snapshot().clone(),
        pg_store.snapshot().control().clone(),
        candidate_block,
        seq_1101,
        epoch_id,
    )
    .await
}

async fn assert_live_block_and_deltas_present(
    client: &Client,
    schema: &str,
    block_hash: &[u8; 32],
) -> Result<()> {
    let block_cnt: i64 = client
        .query_typed_one(
            &format!("SELECT COUNT(*) FROM {schema}.live_block WHERE block_hash = $1"),
            &[(&block_hash.as_slice(), Type::BYTEA)],
        )
        .await?
        .get(0);
    assert_eq!(block_cnt, 1);
    let created_cnt: i64 = client
        .query_typed_one(
            &format!("SELECT COUNT(*) FROM {schema}.live_created_output WHERE block_hash = $1"),
            &[(&block_hash.as_slice(), Type::BYTEA)],
        )
        .await?
        .get(0);
    assert!(created_cnt > 0);
    Ok(())
}

async fn assert_live_block_and_deltas_gone(
    client: &Client,
    schema: &str,
    block_hash: &[u8; 32],
) -> Result<()> {
    for table in [
        "live_block",
        "live_created_output",
        "live_spent_output",
        "live_address_transaction",
        "live_address_balance_delta",
    ] {
        let cnt: i64 = client
            .query_typed_one(
                &format!("SELECT COUNT(*) FROM {schema}.{table} WHERE block_hash = $1"),
                &[(&block_hash.as_slice(), Type::BYTEA)],
            )
            .await?
            .get(0);
        assert_eq!(
            cnt, 0,
            "expected {table} rows for pruned block to be cascaded"
        );
    }
    Ok(())
}

fn build_many_distinct_keys_block(
    height: u32,
    parent_hash: [u8; 32],
    block_hash: [u8; 32],
    spent_outpoints: &[TransparentOutPoint],
    output_count: u32,
) -> ValidatedCanonicalBlockReplay {
    let inputs: Vec<TransparentInputFact> = spent_outpoints
        .iter()
        .enumerate()
        .map(|(idx, outpoint)| {
            TransparentInputFact::new(u32::try_from(idx).unwrap_or(u32::MAX), *outpoint)
        })
        .collect();
    let outputs: Vec<TransparentOutputFact> = (0_u32..output_count)
        .map(|idx| {
            let mut pkh = [0_u8; 20];
            pkh[..4].copy_from_slice(&height.to_be_bytes());
            pkh[4..8].copy_from_slice(&idx.to_be_bytes());
            let mut script = Vec::with_capacity(25);
            script.extend_from_slice(&[0x76, 0xa9, 0x14]);
            script.extend_from_slice(&pkh);
            script.extend_from_slice(&[0x88, 0xac]);
            TransparentOutputFact::script(idx, 1_000 + u64::from(idx), script)
        })
        .collect();
    let mut txid_bytes = [0x89_u8; 32];
    txid_bytes[..4].copy_from_slice(&height.to_be_bytes());
    let tx = test_tx(
        TransactionId::from_bytes(txid_bytes),
        false,
        inputs,
        Vec::new(),
        outputs,
    );
    test_replay_block(height, parent_hash, block_hash, vec![tx])
}

fn measure_single_key_baseline_statements(
    txn_view: &zinder_postgres::PostgresWalletReadTxn<'_>,
    candidate_block: &ValidatedCanonicalBlockReplay,
    spent_outpoints: &[TransparentOutPoint],
) -> std::result::Result<u64, PostgresStoreError> {
    let before = txn_view.statement_count();
    let facts = candidate_block.facts();
    let height = facts.block_header.height;
    let _ = txn_view.read_block_hash(height)?;
    let _ = txn_view.read_reorg_undo(height)?;
    let mut touched = BTreeSet::new();
    for &outpoint in spent_outpoints {
        let key = WalletOutpointKey::new(outpoint);
        if let Some(unspent) = txn_view.read_unspent_output(key)? {
            let lock_hash = unspent.lock_hash();
            let addr_key = WalletAddressUnspentOutputKey::from_parts(
                lock_hash,
                unspent.created_at.block_height,
                outpoint,
            );
            let _ = txn_view.read_unspent_output_by_address(addr_key)?;
            let _ = txn_view.read_address_balance(lock_hash)?;
            touched.insert(lock_hash);
        }
        let _ = txn_view.read_spent_output(key)?;
    }
    for tx in &facts.transactions {
        let txid = tx.public_facts.transaction_id;
        for out in &tx.transparent_outputs {
            let outpoint = TransparentOutPoint::new(txid, out.output_index);
            let key = WalletOutpointKey::new(outpoint);
            let _ = txn_view.read_unspent_output(key)?;
            let _ = txn_view.read_spent_output(key)?;
            let lock_hash = out.lock.lock_hash();
            let _ = txn_view.read_unspent_output_by_address(
                WalletAddressUnspentOutputKey::from_parts(lock_hash, height, outpoint),
            )?;
            let _ = txn_view.read_address_balance(lock_hash)?;
            touched.insert(lock_hash);
        }
    }
    for lock_hash in touched {
        let _ = txn_view
            .read_address_transaction(WalletAddressTransactionKey::new(lock_hash, height, 0))?;
    }
    Ok(txn_view.statement_count() - before)
}

struct PlanProbeInput {
    control: WalletStoreControlRecord,
    candidate_block: ValidatedCanonicalBlockReplay,
    seq_digest: CanonicalBlockFactsSequenceDigest,
    spent_outpoints: Vec<TransparentOutPoint>,
    undo_check: zinder_wallet_projection::WalletUndoSuffixCheck,
}

async fn plan_candidate_and_measure_statements(
    snap: PostgresWalletSnapshot,
    probe: PlanProbeInput,
) -> Result<(u64, u64)> {
    let PlanProbeInput {
        control,
        candidate_block,
        seq_digest,
        spent_outpoints,
        undo_check,
    } = probe;
    let candidate_tip = replay_block_id(&candidate_block);
    let candidate_height = candidate_block.facts().block_header.height;
    let limits = transition_limits()?.with_max_undo_bytes(64 * 1024 * 1024);
    tokio::task::spawn_blocking(move || -> Result<(u64, u64)> {
        let counts = snap.read_transaction(move |txn_view| {
            let WalletProjectionBuildState::Ready(ready) = &control.build_state else {
                return Err(PostgresStoreError::StoreNotReady {
                    schema: String::new(),
                });
            };
            let planned = plan_wallet_transition(
                txn_view,
                &control,
                ready,
                WalletTransitionRequest {
                    rollback_range: None,
                    replay_range: BlockHeightRange::inclusive(candidate_height, candidate_height),
                    replay_rows: [Ok(candidate_block.clone())],
                    expected_tip: candidate_tip,
                    expected_sequence_digest: seq_digest,
                    resulting_settled_tip: ready.settled_tip,
                    resulting_source_position: WalletProjectionSourcePosition::new(
                        ChainEpochId::new(1),
                        candidate_tip,
                        control.writer_generation + 1,
                    ),
                    undo_suffix_check: undo_check,
                    limits,
                },
            )
            .map_err(|err| PostgresStoreError::Config {
                reason: err.to_string(),
            })?;
            let after_batched = txn_view.statement_count();
            let before_single_key = measure_single_key_baseline_statements(
                txn_view,
                &candidate_block,
                &spent_outpoints,
            )?;
            assert!(planned.durable_point_reads > 0);
            Ok((before_single_key, after_batched))
        })?;
        Ok(counts)
    })
    .await?
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn planning_pass_statement_count_is_bounded_by_families_not_keys() -> Result<()> {
    let harness = PgStoreHarness::setup("batched_stmt_bound").await?;
    let checkpoint = test_replay_block(100, [0x99; 32], [0xa0; 32], Vec::new());
    let hash_101 = window_block_hash(101);
    let (block_101, seed_outpoints) = build_seed_512_block(101, [0xa0; 32], hash_101);
    let pg_store = setup_512_seed_store(&harness, &checkpoint, &block_101).await?;

    let small_spends = seed_outpoints[..32].to_vec();
    let small_block =
        build_many_distinct_keys_block(102, hash_101, window_block_hash(9_101), &small_spends, 32);
    let seq_small = sequence_digest_of(&[&checkpoint, &block_101, &small_block])?;
    let (before_small, after_small) = plan_candidate_and_measure_statements(
        pg_store.snapshot().clone(),
        PlanProbeInput {
            control: pg_store.snapshot().control().clone(),
            candidate_block: small_block,
            seq_digest: seq_small,
            spent_outpoints: small_spends,
            undo_check: zinder_wallet_projection::WalletUndoSuffixCheck::Incremental,
        },
    )
    .await?;

    let large_block = build_many_distinct_keys_block(
        102,
        hash_101,
        window_block_hash(9_102),
        &seed_outpoints,
        512,
    );
    let seq_large = sequence_digest_of(&[&checkpoint, &block_101, &large_block])?;
    let (before_large, after_large_incr) = plan_candidate_and_measure_statements(
        pg_store.snapshot().clone(),
        PlanProbeInput {
            control: pg_store.snapshot().control().clone(),
            candidate_block: large_block.clone(),
            seq_digest: seq_large,
            spent_outpoints: seed_outpoints.clone(),
            undo_check: zinder_wallet_projection::WalletUndoSuffixCheck::Incremental,
        },
    )
    .await?;
    let (_, after_large_full) = plan_candidate_and_measure_statements(
        pg_store.snapshot().clone(),
        PlanProbeInput {
            control: pg_store.snapshot().control().clone(),
            candidate_block: large_block,
            seq_digest: seq_large,
            spent_outpoints: seed_outpoints,
            undo_check: zinder_wallet_projection::WalletUndoSuffixCheck::Full,
        },
    )
    .await?;

    assert_eq!(
        after_small, after_large_incr,
        "batched statement count must stay constant across 64 vs 1024 outpoints"
    );
    assert!(
        after_large_incr <= 12 && after_large_full <= 16,
        "expected family-bounded statement counts (incr={after_large_incr}, full={after_large_full}, baseline={before_large})"
    );
    assert!(
        before_large > 2_500 && before_small > 150,
        "expected unbatched baseline to scale with keys: small={before_small}, large={before_large}"
    );
    harness.cleanup().await
}

async fn setup_512_seed_store(
    harness: &PgStoreHarness,
    checkpoint: &ValidatedCanonicalBlockReplay,
    block_101: &ValidatedCanonicalBlockReplay,
) -> Result<PostgresWalletStore> {
    let epoch_id = ChainEpochId::new(1);
    let limits = transition_limits()?.with_max_undo_bytes(64 * 1024 * 1024);
    let checkpoint_tip = replay_block_id(checkpoint);
    let checkpoint_seq = sequence_digest_of(&[checkpoint])?;
    let pool_cfg = harness.pool_config();
    let fence =
        PostgresWalletStore::claim_writer_fence(&pool_cfg, "projector-1", Duration::from_secs(60))
            .await?;
    let mut ref_store =
        ReferenceWalletStore::new_checkpointed(epoch_id, checkpoint_tip, checkpoint_seq, 64)?;
    let pg_store =
        PostgresWalletStore::initialize_checkpointed(pool_cfg, ref_store.read_control()?, fence)
            .await?;
    run_transition_step(
        pg_store,
        &mut ref_store,
        TransitionStep {
            epoch_id,
            rollback_range: None,
            replay_range: BlockHeightRange::inclusive(BlockHeight::new(101), BlockHeight::new(101)),
            blocks: vec![block_101.clone()],
            prefix_for_digest: &[checkpoint, block_101],
            settled_tip: checkpoint_tip,
            source_gen: 2,
            undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck::Incremental,
            limits,
        },
    )
    .await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn batched_wallet_reads_preserve_order_duplicates_and_corruption_errors() -> Result<()> {
    let harness = PgStoreHarness::setup("batched_reads").await?;
    let epoch_id = ChainEpochId::new(1);
    let limits = transition_limits()?;
    let chain = build_fixture_chain();
    let checkpoint_tip = replay_block_id(&chain.checkpoint);
    let checkpoint_seq = sequence_digest_of(&[&chain.checkpoint])?;
    let pool_cfg = harness.pool_config();
    let fence =
        PostgresWalletStore::claim_writer_fence(&pool_cfg, "projector-1", Duration::from_secs(60))
            .await?;
    let mut ref_store =
        ReferenceWalletStore::new_checkpointed(epoch_id, checkpoint_tip, checkpoint_seq, 16)?;
    let mut pg_store =
        PostgresWalletStore::initialize_checkpointed(pool_cfg, ref_store.read_control()?, fence)
            .await?;
    pg_store = run_transition_step(
        pg_store,
        &mut ref_store,
        TransitionStep {
            epoch_id,
            rollback_range: None,
            replay_range: BlockHeightRange::inclusive(BlockHeight::new(101), BlockHeight::new(102)),
            blocks: vec![chain.block_101.clone(), chain.block_102_b.clone()],
            prefix_for_digest: &[&chain.checkpoint, &chain.block_101, &chain.block_102_b],
            settled_tip: replay_block_id(&chain.block_101),
            source_gen: 2,
            undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck::Full,
            limits,
        },
    )
    .await?;

    verify_batched_reads_match_reference(&pg_store, &ref_store, &chain).await?;
    verify_batched_reads_detect_corruption(&harness, &pg_store).await?;
    harness.cleanup().await
}

#[derive(Clone)]
struct BatchedReadRequests {
    outpoints: Vec<WalletOutpointKey>,
    addr_outpoints: Vec<WalletAddressUnspentOutputKey>,
    addr_txs: Vec<WalletAddressTransactionKey>,
    locks: Vec<TransparentLockHash>,
    heights: Vec<BlockHeight>,
}

#[derive(Clone)]
struct BatchedReadExpectations {
    unspent: Vec<Option<StoredWalletUnspentOutput>>,
    addr_out: Vec<bool>,
    spent: Vec<Option<StoredWalletSpentOutput>>,
    addr_tx: Vec<Option<TransactionId>>,
    bal: Vec<Option<WalletAddressBalance>>,
    undo: Vec<Option<WalletReorgUndo>>,
    bh: Vec<Option<WalletBlockHash>>,
}

fn assert_batched_reader_matches(
    reader: &impl WalletTransitionRead<Error = PostgresStoreError>,
    req: &BatchedReadRequests,
    expected: &BatchedReadExpectations,
) -> std::result::Result<(), PostgresStoreError> {
    assert_eq!(reader.read_unspent_outputs(&[])?, vec![]);
    assert_eq!(
        reader.read_unspent_outputs(&req.outpoints)?,
        expected.unspent
    );
    assert_eq!(
        reader.read_unspent_outputs_by_address(&req.addr_outpoints)?,
        expected.addr_out
    );
    assert_eq!(reader.read_spent_outputs(&req.outpoints)?, expected.spent);
    assert_eq!(
        reader.read_address_transactions(&req.addr_txs)?,
        expected.addr_tx
    );
    assert_eq!(reader.read_address_balances(&req.locks)?, expected.bal);
    assert_eq!(reader.read_reorg_undos(&req.heights)?, expected.undo);
    assert_eq!(reader.inspect_reorg_undos(&req.heights)?, expected.undo);
    assert_eq!(reader.read_block_hashes(&req.heights)?, expected.bh);
    Ok(())
}

async fn verify_batched_reads_match_reference(
    pg_store: &PostgresWalletStore,
    ref_store: &ReferenceWalletStore,
    chain: &FixtureChain,
) -> Result<()> {
    let absent_out = WalletOutpointKey::new(TransparentOutPoint::new(
        TransactionId::from_bytes([0xfe; 32]),
        99,
    ));
    let req = BatchedReadRequests {
        outpoints: vec![
            chain.all_outpoints[0],
            absent_out,
            chain.all_outpoints[1],
            chain.all_outpoints[0],
        ],
        addr_outpoints: vec![
            chain.all_addr_outpoints[0],
            WalletAddressUnspentOutputKey::from_parts(
                TransparentLockHash::from_bytes([0xfe; 32]),
                BlockHeight::new(100),
                absent_out.outpoint(),
            ),
            chain.all_addr_outpoints[0],
        ],
        addr_txs: vec![
            chain.all_addr_txs[0],
            WalletAddressTransactionKey::new(
                TransparentLockHash::from_bytes([0xfe; 32]),
                BlockHeight::new(101),
                0,
            ),
            chain.all_addr_txs[0],
        ],
        locks: vec![
            chain.all_locks[0],
            TransparentLockHash::from_bytes([0xfe; 32]),
            chain.all_locks[0],
        ],
        heights: vec![
            BlockHeight::new(101),
            BlockHeight::new(999),
            BlockHeight::new(102),
            BlockHeight::new(101),
        ],
    };
    let expected = BatchedReadExpectations {
        unspent: ref_store.read_unspent_outputs(&req.outpoints)?,
        addr_out: ref_store.read_unspent_outputs_by_address(&req.addr_outpoints)?,
        spent: ref_store.read_spent_outputs(&req.outpoints)?,
        addr_tx: ref_store.read_address_transactions(&req.addr_txs)?,
        bal: ref_store.read_address_balances(&req.locks)?,
        undo: ref_store.read_reorg_undos(&req.heights)?,
        bh: ref_store.read_block_hashes(&req.heights)?,
    };
    let snap = pg_store.snapshot().clone();
    tokio::task::spawn_blocking(move || -> Result<()> {
        assert_batched_reader_matches(&snap, &req, &expected)?;
        snap.read_transaction(move |txn| {
            let before = txn.statement_count();
            assert_eq!(txn.read_unspent_outputs(&[])?, vec![]);
            assert_eq!(txn.statement_count(), before);
            assert_batched_reader_matches(txn, &req, &expected)
        })?;
        Ok(())
    })
    .await?
}

async fn verify_batched_reads_detect_corruption(
    harness: &PgStoreHarness,
    pg_store: &PostgresWalletStore,
) -> Result<()> {
    let dup_outpoint = TransparentOutPoint::new(TransactionId::from_bytes([0x21; 32]), 0);
    let txid_bytes = dup_outpoint.transaction_id.as_bytes();
    let idx_i64 = i64::from(dup_outpoint.output_index);
    let lock_hash_bytes = [0x44_u8; 32];
    let mut encoded_lock = vec![0_u8, 0x51];
    encoded_lock.shrink_to_fit();
    harness
        .client
        .execute_typed(
            &format!(
                "INSERT INTO {}.settled_unspent_output (
                     creating_txid, output_index, lock_hash, encoded_lock,
                     creating_height, creating_tx_index, value_zat
                 ) VALUES ($1, $2, $3, $4, 101, 0, 100)",
                harness.wallet_schema
            ),
            &[
                (&txid_bytes.as_slice(), Type::BYTEA),
                (&idx_i64, Type::INT8),
                (&lock_hash_bytes.as_slice(), Type::BYTEA),
                (&encoded_lock.as_slice(), Type::BYTEA),
            ],
        )
        .await?;

    let snap = pg_store.snapshot().clone();
    let dup_key = WalletOutpointKey::new(dup_outpoint);
    tokio::task::spawn_blocking(move || -> Result<()> {
        let single_err = snap.read_unspent_output(dup_key);
        let batch_err = snap.read_unspent_outputs(&[dup_key]);
        assert!(matches!(
            single_err,
            Err(PostgresStoreError::WalletProjectionCorrupt { .. })
        ));
        assert!(matches!(
            batch_err,
            Err(PostgresStoreError::WalletProjectionCorrupt { .. })
        ));
        Ok(())
    })
    .await?
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn set_based_settled_address_tx_chunk_append_handles_partial_overflow_and_ordering()
-> Result<()> {
    let harness = PgStoreHarness::setup("settled_chunks").await?;
    let epoch_id = ChainEpochId::new(1);
    let limits = transition_limits()?;
    let checkpoint = test_replay_block(100, [0x99; 32], [0xa0; 32], Vec::new());
    let checkpoint_tip = replay_block_id(&checkpoint);
    let checkpoint_seq = sequence_digest_of(&[&checkpoint])?;

    let pool_cfg = harness.pool_config();
    let fence =
        PostgresWalletStore::claim_writer_fence(&pool_cfg, "projector-1", Duration::from_secs(60))
            .await?;
    let mut ref_store =
        ReferenceWalletStore::new_checkpointed(epoch_id, checkpoint_tip, checkpoint_seq, 64)?;
    let mut pg_store =
        PostgresWalletStore::initialize_checkpointed(pool_cfg, ref_store.read_control()?, fence)
            .await?;

    let first_script = p2pkh_script(0x51);
    let second_script = p2pkh_script(0x52);
    let third_script = p2pkh_script(0x53);

    let block_101 = build_multi_tx_address_block(
        101,
        [0xa0; 32],
        window_block_hash(101),
        &[(first_script.clone(), 100), (second_script.clone(), 128)],
    );
    pg_store = run_settled_block_step(
        pg_store,
        &mut ref_store,
        (epoch_id, 2, limits),
        &block_101,
        &[&checkpoint, &block_101],
    )
    .await?;

    let block_102 = build_multi_tx_address_block(
        102,
        window_block_hash(101),
        window_block_hash(102),
        &[
            (first_script.clone(), 50),
            (second_script.clone(), 10),
            (third_script.clone(), 260),
        ],
    );
    pg_store = run_settled_block_step(
        pg_store,
        &mut ref_store,
        (epoch_id, 3, limits),
        &block_102,
        &[&checkpoint, &block_101, &block_102],
    )
    .await?;

    verify_settled_chunk_counts_and_parity(
        &harness,
        pg_store.snapshot().clone(),
        ref_store,
        (&first_script, &second_script, &third_script),
    )
    .await?;
    verify_out_of_order_settled_chunk_rejected(
        &harness,
        pg_store,
        (&checkpoint, &block_101, &block_102),
        (
            TransparentLockHash::of_script_pub_key(&first_script),
            first_script,
            epoch_id,
            limits,
        ),
    )
    .await?;
    harness.cleanup().await
}

async fn run_settled_block_step(
    pg_store: PostgresWalletStore,
    ref_store: &mut ReferenceWalletStore,
    meta: (ChainEpochId, u64, WalletTransitionPlanLimits),
    block: &ValidatedCanonicalBlockReplay,
    prefix: &[&ValidatedCanonicalBlockReplay],
) -> Result<PostgresWalletStore> {
    let (epoch_id, source_gen, limits) = meta;
    let height = block.facts().block_header.height;
    run_transition_step(
        pg_store,
        ref_store,
        TransitionStep {
            epoch_id,
            rollback_range: None,
            replay_range: BlockHeightRange::inclusive(height, height),
            blocks: vec![block.clone()],
            prefix_for_digest: prefix,
            settled_tip: replay_block_id(block),
            source_gen,
            undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck::Full,
            limits,
        },
    )
    .await
}

async fn verify_settled_chunk_counts_and_parity(
    harness: &PgStoreHarness,
    snap: PostgresWalletSnapshot,
    ref_store: ReferenceWalletStore,
    scripts: (&[u8], &[u8], &[u8]),
) -> Result<()> {
    let first_lock = TransparentLockHash::of_script_pub_key(scripts.0);
    let second_lock = TransparentLockHash::of_script_pub_key(scripts.1);
    let third_lock = TransparentLockHash::of_script_pub_key(scripts.2);
    assert_chunk_counts(
        &harness.client,
        &harness.wallet_schema,
        first_lock,
        &[128, 22],
    )
    .await?;
    assert_chunk_counts(
        &harness.client,
        &harness.wallet_schema,
        second_lock,
        &[128, 10],
    )
    .await?;
    assert_chunk_counts(
        &harness.client,
        &harness.wallet_schema,
        third_lock,
        &[128, 128, 4],
    )
    .await?;

    let mut probe_keys: BTreeMap<WalletProjectionRowFamily, BTreeSet<Vec<u8>>> = BTreeMap::new();
    let addr_tx_set = probe_keys
        .entry(WalletProjectionRowFamily::TransparentAddressTransaction)
        .or_default();
    addr_tx_set.insert(
        WalletAddressTransactionKey::new(first_lock, BlockHeight::new(101), 0)
            .as_bytes()
            .to_vec(),
    );
    addr_tx_set.insert(
        WalletAddressTransactionKey::new(first_lock, BlockHeight::new(102), 49)
            .as_bytes()
            .to_vec(),
    );
    addr_tx_set.insert(
        WalletAddressTransactionKey::new(third_lock, BlockHeight::new(102), 259)
            .as_bytes()
            .to_vec(),
    );
    tokio::task::spawn_blocking(move || {
        assert_stores_match_all_families(&snap, &ref_store, &probe_keys)
    })
    .await??;
    Ok(())
}

async fn verify_out_of_order_settled_chunk_rejected(
    harness: &PgStoreHarness,
    mut pg_store: PostgresWalletStore,
    prefix: (
        &ValidatedCanonicalBlockReplay,
        &ValidatedCanonicalBlockReplay,
        &ValidatedCanonicalBlockReplay,
    ),
    meta: (
        TransparentLockHash,
        Vec<u8>,
        ChainEpochId,
        WalletTransitionPlanLimits,
    ),
) -> Result<()> {
    let (checkpoint, block_101, block_102) = prefix;
    let (first_lock, first_script, epoch_id, limits) = meta;
    let block_103_dup_order = build_multi_tx_address_block(
        103,
        window_block_hash(102),
        window_block_hash(103),
        &[(first_script, 1)],
    );
    harness
        .client
        .execute_typed(
            &format!(
                "UPDATE {}.settled_address_tx_chunk
                 SET last_height = 200
                 WHERE lock_hash = $1 AND first_height = 102",
                harness.wallet_schema
            ),
            &[(&first_lock.as_bytes().as_slice(), Type::BYTEA)],
        )
        .await?;
    let seq_103 = sequence_digest_of(&[checkpoint, block_101, block_102, &block_103_dup_order])?;
    let settled_103 = replay_block_id(&block_103_dup_order);
    let err = tokio::task::spawn_blocking(move || {
        apply_wallet_transition(
            &mut pg_store,
            WalletTransitionRequest {
                rollback_range: None,
                replay_range: BlockHeightRange::inclusive(
                    BlockHeight::new(103),
                    BlockHeight::new(103),
                ),
                replay_rows: [Ok(block_103_dup_order)],
                expected_tip: settled_103,
                expected_sequence_digest: seq_103,
                resulting_settled_tip: settled_103,
                resulting_source_position: WalletProjectionSourcePosition::new(
                    epoch_id,
                    settled_103,
                    4,
                ),
                undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck::Full,
                limits,
            },
        )
    })
    .await?;
    assert!(matches!(
        err,
        Err(WalletTransitionError::Store(
            PostgresStoreError::WalletProjectionCorrupt { .. }
        ))
    ));
    Ok(())
}

fn build_multi_tx_address_block(
    height: u32,
    parent_hash: [u8; 32],
    block_hash: [u8; 32],
    batches: &[(Vec<u8>, u32)],
) -> ValidatedCanonicalBlockReplay {
    let mut txs = Vec::new();
    let mut tx_seq = 0_u32;
    for (script, count) in batches {
        for _ in 0..*count {
            let mut txid_bytes = [0_u8; 32];
            txid_bytes[..4].copy_from_slice(&height.to_be_bytes());
            txid_bytes[4..8].copy_from_slice(&tx_seq.to_be_bytes());
            txs.push(test_tx(
                TransactionId::from_bytes(txid_bytes),
                tx_seq == 0,
                Vec::new(),
                Vec::new(),
                vec![TransparentOutputFact::script(0, 100, script.clone())],
            ));
            tx_seq += 1;
        }
    }
    test_replay_block(height, parent_hash, block_hash, txs)
}

async fn assert_chunk_counts(
    client: &Client,
    schema: &str,
    lock_hash: TransparentLockHash,
    expected_counts: &[i16],
) -> Result<()> {
    let counts: Vec<i16> = client
        .query_typed(
            &format!(
                "SELECT entry_count
                 FROM {schema}.settled_address_tx_chunk
                 WHERE lock_hash = $1
                 ORDER BY first_height ASC, first_tx_index ASC"
            ),
            &[(&lock_hash.as_bytes().as_slice(), Type::BYTEA)],
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(counts, expected_counts);
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn addresses_unspent_outputs_first_pages_matches_single_address_reads() -> Result<()> {
    let harness = PgStoreHarness::setup("utxo_first_pages").await?;
    let (pg_store, selectors) = setup_first_pages_parity_store(&harness).await?;
    let snap = pg_store.snapshot();
    snap.read_transaction_async(move |txn| assert_first_pages_parity(txn, &selectors))
        .await?;
    let _ = pg_store;
    harness.cleanup().await
}

async fn setup_first_pages_parity_store(
    harness: &PgStoreHarness,
) -> Result<(PostgresWalletStore, Vec<TransparentLockHash>)> {
    let pool_cfg = harness.pool_config();
    let fence =
        PostgresWalletStore::claim_writer_fence(&pool_cfg, "projector-1", Duration::from_secs(60))
            .await?;
    let epoch_id = ChainEpochId::new(1);
    let checkpoint = test_replay_block(100, [0x99; 32], [0xa0; 32], Vec::new());
    let checkpoint_tip = replay_block_id(&checkpoint);
    let checkpoint_seq = sequence_digest_of(&[&checkpoint])?;
    let limits = transition_limits()?;

    let mut ref_store =
        ReferenceWalletStore::new_checkpointed(epoch_id, checkpoint_tip, checkpoint_seq, 8)?;
    let mut pg_store =
        PostgresWalletStore::initialize_checkpointed(pool_cfg, ref_store.read_control()?, fence)
            .await?;

    let (selectors, block_101, block_102, block_103) = build_first_pages_parity_blocks();
    let settled_101 = replay_block_id(&block_101);
    pg_store = run_transition_step(
        pg_store,
        &mut ref_store,
        TransitionStep {
            epoch_id,
            rollback_range: None,
            replay_range: BlockHeightRange::inclusive(BlockHeight::new(101), BlockHeight::new(101)),
            blocks: vec![block_101.clone()],
            prefix_for_digest: &[&checkpoint, &block_101],
            settled_tip: settled_101,
            source_gen: 2,
            undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck::Incremental,
            limits,
        },
    )
    .await?;
    pg_store = run_transition_step(
        pg_store,
        &mut ref_store,
        TransitionStep {
            epoch_id,
            rollback_range: None,
            replay_range: BlockHeightRange::inclusive(BlockHeight::new(102), BlockHeight::new(103)),
            blocks: vec![block_102.clone(), block_103.clone()],
            prefix_for_digest: &[&checkpoint, &block_101, &block_102, &block_103],
            settled_tip: settled_101,
            source_gen: 3,
            undo_suffix_check: zinder_wallet_projection::WalletUndoSuffixCheck::Incremental,
            limits,
        },
    )
    .await?;
    Ok((pg_store, selectors))
}

fn assert_first_pages_parity(
    txn: &zinder_postgres::PostgresWalletReadTxn<'_>,
    selectors: &[TransparentLockHash],
) -> std::result::Result<(), PostgresStoreError> {
    txn.validate_active_pin()?;
    assert_eq!(
        txn.addresses_unspent_outputs_first_pages_from_height(
            Vec::new(),
            BlockHeight::new(0),
            std::num::NonZeroU16::MIN,
        )?,
        Vec::new(),
    );
    for start in [0_u32, 101, 102, 103, 104] {
        let start_height = BlockHeight::new(start);
        for raw_page_size in [1_u16, 2, 3, 10] {
            let page_size =
                std::num::NonZeroU16::new(raw_page_size).unwrap_or(std::num::NonZeroU16::MIN);
            let batched = txn.addresses_unspent_outputs_first_pages_from_height(
                selectors.to_vec(),
                start_height,
                page_size,
            )?;
            let mut expected = Vec::with_capacity(selectors.len());
            for &lock_hash in selectors {
                expected.push(txn.address_unspent_outputs_page_from_height(
                    lock_hash,
                    start_height,
                    None,
                    page_size,
                )?);
            }
            assert_eq!(batched, expected);
        }
    }
    Ok(())
}

fn build_first_pages_parity_blocks() -> (
    Vec<TransparentLockHash>,
    ValidatedCanonicalBlockReplay,
    ValidatedCanonicalBlockReplay,
    ValidatedCanonicalBlockReplay,
) {
    let scripts: Vec<Vec<u8>> = (0x50..=0x54).map(p2pkh_script).collect();
    let tx_101_a = TransactionId::from_bytes([0x11; 32]);
    let tx_101_b = TransactionId::from_bytes([0x12; 32]);
    let tx_102_a = TransactionId::from_bytes([0x21; 32]);
    let tx_103_a = TransactionId::from_bytes([0x31; 32]);
    let block_101 = test_replay_block(
        101,
        [0xa0; 32],
        [0xa1; 32],
        vec![
            test_tx(
                tx_101_a,
                true,
                Vec::new(),
                Vec::new(),
                vec![
                    TransparentOutputFact::script(0, 1_000, scripts[1].clone()),
                    TransparentOutputFact::script(1, 2_000, scripts[2].clone()),
                    TransparentOutputFact::script(2, 3_000, scripts[2].clone()),
                ],
            ),
            test_tx(
                tx_101_b,
                false,
                Vec::new(),
                Vec::new(),
                vec![
                    TransparentOutputFact::script(0, 4_000, scripts[3].clone()),
                    TransparentOutputFact::script(1, 5_000, scripts[3].clone()),
                ],
            ),
        ],
    );
    let block_102 = test_replay_block(
        102,
        [0xa1; 32],
        [0xa2; 32],
        vec![test_tx(
            tx_102_a,
            false,
            vec![TransparentInputFact::new(
                0,
                TransparentOutPoint::new(tx_101_b, 0),
            )],
            Vec::new(),
            vec![
                TransparentOutputFact::script(0, 6_000, scripts[2].clone()),
                TransparentOutputFact::script(1, 7_000, scripts[4].clone()),
                TransparentOutputFact::script(2, 8_000, scripts[4].clone()),
            ],
        )],
    );
    let block_103 = test_replay_block(
        103,
        [0xa2; 32],
        [0xa3; 32],
        vec![test_tx(
            tx_103_a,
            false,
            vec![TransparentInputFact::new(
                0,
                TransparentOutPoint::new(tx_102_a, 1),
            )],
            Vec::new(),
            vec![TransparentOutputFact::script(0, 9_000, scripts[2].clone())],
        )],
    );
    let locks: Vec<TransparentLockHash> = scripts
        .iter()
        .map(|script| TransparentLockHash::of_script_pub_key(script))
        .collect();
    let selectors = vec![
        locks[0], locks[1], locks[2], locks[3], locks[4], locks[2], locks[1],
    ];
    (selectors, block_101, block_102, block_103)
}
