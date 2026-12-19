use std::collections::{BTreeMap, BTreeSet};
use std::num::{NonZeroU16, NonZeroU32, NonZeroU64};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use eyre::{Result, eyre};
use secrecy::SecretString;
use tempfile::TempDir;
use tokio::task::JoinHandle;
use tokio_postgres::types::Type;
use tokio_postgres::{Client, NoTls};
use zinder_canonical_facts::{
    CanonicalBlockFacts, CanonicalBlockFactsDigestVersion,
    CanonicalBlockFactsSequenceDigestBuilder, CanonicalBlockFactsSequenceDigestVersion,
    CanonicalBlockReplayFormatVersion, CanonicalTransactionFacts, SerializedBytesDigest,
    ValidatedCanonicalBlockReplay, encode_canonical_block_replay,
};
use zinder_core::{
    BlockHash, BlockHeaderArtifact, BlockHeight, BlockHeightRange, BlockId, ChainEpochId,
    ChainTipMetadata, CommitmentTreeCheckpoint, CommitmentTreeFrontier, CommitmentTreeFrontiers,
    CompactBlock, CompactChainMetadata, LockTime, Network, NetworkUpgradeActivations, PrivacyShape,
    ShieldedProtocol, TransactionComponentCounts, TransactionId, TransactionIntrinsicValueBalances,
    TransactionPublicFacts, TransactionVersion, TransparentInputFact, TransparentLock,
    TransparentLockHash, TransparentOutPoint, TransparentOutputFact, UnixTimestampMillis,
};
use zinder_postgres::{
    LiveAppendCommit, PostgresCanonicalBuilder, PostgresPoolConfig, PostgresReaderConfig,
    PostgresSslMode, PostgresStoreError, PostgresWalletSnapshot, PostgresWalletStore,
    PostgresWriterConfig, render_wallet_schema_ddl,
};
use zinder_segment_store::{FsSegmentBlobStore, SegmentBlobStore};
use zinder_store::{
    CanonicalBaselinePublication, CanonicalBuildBlock, CanonicalReorgPolicy,
    CanonicalStoreBuildPlan, RawBlobRetention, RocksDbCanonicalBuilder, RocksDbResourceBudget,
};
use zinder_testkit::sample_regtest_upgrade_activations;
use zinder_wallet_projection::TransparentUtxoSetCommitment;
use zinder_wallet_projection::{
    StoredWalletSpentOutput, StoredWalletUnspentOutput, WalletAddressBalance,
    WalletAddressTransactionKey, WalletAddressUnspentOutputKey, WalletBlockHash, WalletOutpointKey,
    WalletProjectionAccumulator, WalletProjectionBuildState, WalletProjectionFamilyRowCounts,
    WalletProjectionReadyEvidence, WalletProjectionRowFamily, WalletProjectionSourcePosition,
    WalletReorgUndo, WalletStoreControlRecord, WalletTransitionBatch, WalletTransitionPlanLimits,
    WalletTransitionPublication, WalletTransitionRead, WalletTransitionRequest,
    WalletTransitionStore, WalletUndoSuffixCheck, WalletUtxoSetSummary, apply_wallet_transition,
    logical_entry_bytes,
};
use zinder_wallet_projector::postgres_build::{
    PostgresWalletBuildError, PostgresWalletBuildOptions, build_postgres_wallet_from_canonical,
    build_postgres_wallet_from_canonical_with_cancellation,
};
use zinder_wallet_rocksdb::{RocksDbWalletBuildOptions, build_wallet_from_canonical};

mod follow;
mod runtime;

const CURSOR_AUTH_KEY: [u8; 32] = [0x42; 32];

struct PgBuildTestEnv {
    url: String,
    client: Client,
    driver: JoinHandle<()>,
    canonical_schema: String,
    wallet_schema: String,
    segment_dir: TempDir,
    blob_store: Arc<dyn SegmentBlobStore>,
}

impl PgBuildTestEnv {
    async fn setup(slug: &str) -> Result<Self> {
        let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL").map_err(|_| {
            eyre!("ZINDER_TEST_POSTGRES_DATABASE_URL must be set to run ignored postgres tests")
        })?;
        let (client, connection) = tokio_postgres::connect(&url, NoTls).await?;
        let driver = tokio::spawn(async move {
            let _ = connection.await;
        });
        let pid = std::process::id();
        let canonical_schema = format!("zpg_pbc_{slug}_{pid}");
        let wallet_schema = format!("zpg_pbw_{slug}_{pid}");
        zinder_testkit::postgres::drop_test_schema(&client, &canonical_schema).await?;
        zinder_testkit::postgres::drop_test_schema(&client, &wallet_schema).await?;
        let wallet_ddl =
            render_wallet_schema_ddl(&wallet_schema, &canonical_schema, Network::ZcashRegtest)?;
        client.batch_execute(&wallet_ddl).await?;
        // The rehearsal build's canonical writer fills a table that only its
        // schema step creates, so the store is provisioned as that step
        // leaves it.
        #[cfg(zinder_migration_rehearsal)]
        client
            .batch_execute(&format!(
                "{}CREATE TABLE {canonical_schema}.rehearsal_block_summary (
                     height INT8 PRIMARY KEY,
                     block_hash BYTEA NOT NULL,
                     parent_hash BYTEA NOT NULL
                 );",
                zinder_postgres::render_schema_ddl(&canonical_schema, Network::ZcashRegtest)
            ))
            .await?;

        let segment_dir = TempDir::new()?;
        let blob_store: Arc<dyn SegmentBlobStore> =
            Arc::new(FsSegmentBlobStore::open(segment_dir.path())?);
        Ok(Self {
            url,
            client,
            driver,
            canonical_schema,
            wallet_schema,
            segment_dir,
            blob_store,
        })
    }

    fn canonical_pool(&self) -> PostgresPoolConfig {
        let mut cfg =
            PostgresPoolConfig::new(SecretString::from(self.url.clone()), &self.canonical_schema);
        cfg.ssl_mode = PostgresSslMode::Prefer;
        cfg.max_connections = NonZeroU16::new(4).unwrap_or(NonZeroU16::MIN);
        cfg
    }

    fn wallet_pool(&self) -> PostgresPoolConfig {
        let mut cfg =
            PostgresPoolConfig::new(SecretString::from(self.url.clone()), &self.wallet_schema);
        cfg.ssl_mode = PostgresSslMode::Prefer;
        cfg.max_connections = NonZeroU16::new(4).unwrap_or(NonZeroU16::MIN);
        cfg
    }

    fn writer_config(&self, segment_blocks: u32) -> PostgresWriterConfig {
        let mut cfg = PostgresWriterConfig::new(
            self.canonical_pool(),
            Arc::clone(&self.blob_store),
            "canonical-writer",
        );
        cfg.segment_blocks = segment_blocks;
        cfg.lease_ttl = Duration::from_secs(60);
        cfg
    }

    fn reader_config(&self, network: Network) -> PostgresReaderConfig {
        PostgresReaderConfig {
            pool: self.canonical_pool(),
            blob_store: Arc::clone(&self.blob_store),
            expected_network: network,
            require_raw_blobs: false,
            min_reorg_window_blocks: 1,
            required_history_from: Some(BlockHeight::new(1)),
            require_complete_subtree_root_prefix: false,
            index_cache_entries: 64,
        }
    }

    fn build_options(
        &self,
        network: Network,
        supported_reorg_depth: u32,
        chunk_blocks: u32,
    ) -> Result<PostgresWalletBuildOptions> {
        let mut opts = PostgresWalletBuildOptions::new(
            self.reader_config(network),
            self.wallet_pool(),
            "projector-cold-build",
            supported_reorg_depth,
        );
        opts.chunk_blocks = NonZeroU32::new(chunk_blocks).ok_or_else(|| eyre!("chunk > 0"))?;
        Ok(opts)
    }

    async fn cleanup(self) -> Result<()> {
        zinder_testkit::postgres::drop_test_schema(&self.client, &self.wallet_schema).await?;
        zinder_testkit::postgres::drop_test_schema(&self.client, &self.canonical_schema).await?;
        drop(self.client);
        drop(self.blob_store);
        drop(self.segment_dir);
        self.driver.abort();
        Ok(())
    }
}

#[derive(Clone)]
struct InMemoryWalletOracle {
    unspent_outputs: BTreeMap<WalletOutpointKey, StoredWalletUnspentOutput>,
    unspent_outputs_by_address: BTreeSet<WalletAddressUnspentOutputKey>,
    spent_outputs: BTreeMap<WalletOutpointKey, StoredWalletSpentOutput>,
    address_transactions: BTreeMap<WalletAddressTransactionKey, TransactionId>,
    address_balances: BTreeMap<TransparentLockHash, WalletAddressBalance>,
    reorg_undo: BTreeMap<BlockHeight, WalletReorgUndo>,
    block_hashes: BTreeMap<BlockHeight, WalletBlockHash>,
    control: WalletStoreControlRecord,
}

impl InMemoryWalletOracle {
    fn from_scratch(
        network: Network,
        epoch_id: ChainEpochId,
        event_sequence: u64,
        supported_reorg_depth: u32,
    ) -> Self {
        let predecessor = BlockId::new(BlockHeight::new(0), network.genesis_hash());
        let acc = WalletProjectionAccumulator::empty();
        let digest = acc.display_digest();
        let seq = CanonicalBlockFactsSequenceDigestBuilder::new(
            CanonicalBlockFactsSequenceDigestVersion::V1,
        )
        .finish();
        let ready = WalletProjectionReadyEvidence {
            source_position: WalletProjectionSourcePosition::new(
                epoch_id,
                predecessor,
                event_sequence,
            ),
            source_sequence_digest: seq,
            settled_tip: predecessor,
            projection_digest: digest,
            projection_accumulator: acc,
            row_counts: WalletProjectionFamilyRowCounts::default(),
            utxo_summary: WalletUtxoSetSummary {
                utxo_count: 0,
                total_value_zat: 0,
                commitment: TransparentUtxoSetCommitment::empty(),
            },
        };
        Self {
            unspent_outputs: BTreeMap::new(),
            unspent_outputs_by_address: BTreeSet::new(),
            spent_outputs: BTreeMap::new(),
            address_transactions: BTreeMap::new(),
            address_balances: BTreeMap::new(),
            reorg_undo: BTreeMap::new(),
            block_hashes: BTreeMap::new(),
            control: WalletStoreControlRecord {
                network,
                supported_reorg_depth,
                writer_generation: 0,
                build_state: WalletProjectionBuildState::Ready(ready),
            },
        }
    }

    fn ready_evidence(&self) -> Result<&WalletProjectionReadyEvidence> {
        if let WalletProjectionBuildState::Ready(ready) = &self.control.build_state {
            Ok(ready)
        } else {
            Err(eyre!("oracle control is not READY"))
        }
    }
}

impl WalletTransitionRead for InMemoryWalletOracle {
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
            let entry = logical_entry_bytes::<PostgresStoreError>(
                &height.value().to_be_bytes(),
                Some(&encoded),
            )
            .map_err(|err| PostgresStoreError::InvalidRequest {
                reason: err.to_string(),
            })?;
            total = total.saturating_add(entry);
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

impl WalletTransitionStore for InMemoryWalletOracle {
    fn apply_transition_batch(
        &mut self,
        publication: WalletTransitionPublication,
    ) -> std::result::Result<(), Self::Error> {
        let WalletTransitionBatch {
            unspent_outputs,
            unspent_outputs_by_address,
            spent_outputs,
            address_transactions,
            address_balances,
            reorg_undo,
            block_hashes,
        } = publication.rows;
        apply_opt_map(&mut self.unspent_outputs, unspent_outputs);
        for (key, present) in unspent_outputs_by_address {
            if present {
                self.unspent_outputs_by_address.insert(key);
            } else {
                self.unspent_outputs_by_address.remove(&key);
            }
        }
        apply_opt_map(&mut self.spent_outputs, spent_outputs);
        apply_opt_map(&mut self.address_transactions, address_transactions);
        apply_opt_map(&mut self.address_balances, address_balances);
        apply_opt_map(&mut self.reorg_undo, reorg_undo);
        apply_opt_map(&mut self.block_hashes, block_hashes);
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

fn make_tx(
    txid: TransactionId,
    is_coinbase: bool,
    inputs: Vec<TransparentInputFact>,
    pq_inputs: Vec<TransparentInputFact>,
    outputs: Vec<TransparentOutputFact>,
) -> CanonicalTransactionFacts {
    let legacy_in = u32::try_from(inputs.len()).unwrap_or(u32::MAX);
    let pq_in = u32::try_from(pq_inputs.len()).unwrap_or(u32::MAX);
    let total_in = legacy_in.saturating_add(pq_in);
    let out_count = u32::try_from(outputs.len()).unwrap_or(u32::MAX);
    CanonicalTransactionFacts {
        public_facts: TransactionPublicFacts {
            transaction_id: txid,
            auth_digest: None,
            wtxid: None,
            version: TransactionVersion::V7,
            consensus_branch_id: None,
            lock_time: LockTime::Unlocked,
            expiry_height: None,
            size_bytes: 120,
            counts: TransactionComponentCounts {
                transparent_input_count: total_in,
                transparent_legacy_input_size_bytes: legacy_in.saturating_mul(44),
                transparent_pq_input_size_bytes: pq_in.saturating_mul(44),
                transparent_output_count: out_count,
                transparent_output_size_bytes: out_count.saturating_mul(32),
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

fn fixture_frontiers(
    activations: &NetworkUpgradeActivations,
    height: BlockHeight,
) -> Result<CommitmentTreeFrontiers> {
    let frontier = |protocol: ShieldedProtocol| {
        activations
            .activation_height_by_name(protocol.activation_upgrade_name())
            .is_some_and(|activation| activation <= height)
            .then(|| CommitmentTreeFrontier::empty(protocol))
    };
    Ok(CommitmentTreeFrontiers::from_validated_parts(
        frontier(ShieldedProtocol::Sapling),
        frontier(ShieldedProtocol::Orchard),
        frontier(ShieldedProtocol::Ironwood),
    )?)
}

fn build_block_from_facts(
    facts: CanonicalBlockFacts,
    activations: &NetworkUpgradeActivations,
) -> Result<CanonicalBuildBlock> {
    let header = &facts.block_header;
    let height = header.height;
    let block_hash = header.block_hash;
    let parent_hash = header.parent_hash;
    let block_time = u32::try_from(header.block_time).unwrap_or(1_700_000_000);
    let replay_envelope = encode_canonical_block_replay(
        &facts,
        CanonicalBlockReplayFormatVersion::CURRENT,
        CanonicalBlockFactsDigestVersion::CURRENT,
    )?;
    let compact_block = CompactBlock::empty(
        BlockId::new(height, block_hash),
        parent_hash,
        block_time,
        CompactChainMetadata {
            sapling_commitment_tree_size: 0,
            orchard_commitment_tree_size: 0,
            ironwood_commitment_tree_size: 0,
        },
    );
    Ok(CanonicalBuildBlock {
        compact_block,
        replay_envelope,
        tip_metadata: ChainTipMetadata::new(0, 0, 0),
        tree_state_checkpoint: Some(CommitmentTreeCheckpoint::new(
            BlockId::new(height, block_hash),
            block_time,
            fixture_frontiers(activations, height)?,
        )),
        transaction_blobs: Vec::new(),
        block_blob: None,
        proof_input: None,
        facts,
    })
}

fn make_block_facts(
    height_val: u32,
    parent_hash: BlockHash,
    block_byte: u8,
    transactions: Vec<CanonicalTransactionFacts>,
) -> CanonicalBlockFacts {
    let height = BlockHeight::new(height_val);
    let mut hash_bytes = [block_byte; 32];
    hash_bytes[0..4].copy_from_slice(&height_val.to_be_bytes());
    let block_hash = BlockHash::from_bytes(hash_bytes);
    let block_time = height_val.saturating_add(1_700_000_000);
    CanonicalBlockFacts {
        block_header: BlockHeaderArtifact::new(
            height,
            block_hash,
            parent_hash,
            [0; 32],
            [0; 32],
            i64::from(block_time),
            0,
            [0; 32],
            0,
            0,
        ),
        serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(
            &block_hash.as_bytes(),
        ),
        transactions,
    }
}

fn build_blocks_from_facts(
    facts: &[CanonicalBlockFacts],
    activations: &NetworkUpgradeActivations,
) -> Result<Vec<CanonicalBuildBlock>> {
    facts
        .iter()
        .cloned()
        .map(|facts| build_block_from_facts(facts, activations))
        .collect()
}

struct ChainFixture {
    facts: Vec<CanonicalBlockFacts>,
    all_outpoints: Vec<WalletOutpointKey>,
    all_addr_outpoints: Vec<WalletAddressUnspentOutputKey>,
    all_addr_txs: Vec<WalletAddressTransactionKey>,
    all_locks: Vec<TransparentLockHash>,
}

fn txid_tag(height: u32, idx: u8) -> TransactionId {
    let mut bytes = [idx; 32];
    bytes[0..4].copy_from_slice(&height.to_be_bytes());
    TransactionId::from_bytes(bytes)
}

struct FixtureBuilderState {
    parent: BlockHash,
    blocks: Vec<CanonicalBlockFacts>,
    all_outpoints: Vec<WalletOutpointKey>,
    all_addr_outpoints: Vec<WalletAddressUnspentOutputKey>,
    all_addr_txs: Vec<WalletAddressTransactionKey>,
    spendable_p2pkh: Vec<(BlockHeight, TransparentOutPoint)>,
    spendable_pq: Vec<TransparentOutPoint>,
    lock_a: TransparentLockHash,
    lock_b: TransparentLockHash,
    lock_pq: TransparentLock,
    lock_pq_hash: TransparentLockHash,
    lock_raw: TransparentLockHash,
}

impl FixtureBuilderState {
    fn new(network: Network, total_blocks: usize) -> Self {
        let lock_pq = TransparentLock::PostQuantum {
            format: 1,
            scheme: 2,
            commitment: [0x33; 32],
        };
        let lock_pq_hash = TransparentOutputFact {
            output_index: 0,
            value_zat: 1,
            lock: lock_pq.clone(),
        }
        .lock_hash();
        Self {
            parent: network.genesis_hash(),
            blocks: Vec::with_capacity(total_blocks),
            all_outpoints: Vec::new(),
            all_addr_outpoints: Vec::new(),
            all_addr_txs: Vec::new(),
            spendable_p2pkh: Vec::new(),
            spendable_pq: Vec::new(),
            lock_a: TransparentOutputFact::script(0, 1, p2pkh_script(0x11)).lock_hash(),
            lock_b: TransparentOutputFact::script(0, 1, p2sh_script(0x22)).lock_hash(),
            lock_pq,
            lock_pq_hash,
            lock_raw: TransparentOutputFact::script(0, 1, vec![0x51]).lock_hash(),
        }
    }

    fn build_coinbase_tx(
        &mut self,
        height_num: u32,
    ) -> (
        CanonicalTransactionFacts,
        TransparentOutPoint,
        TransparentOutPoint,
        TransparentOutPoint,
    ) {
        let cb_txid = txid_tag(height_num, 0xaa);
        let bh = BlockHeight::new(height_num);
        let op_a = TransparentOutPoint::new(cb_txid, 0);
        let op_b = TransparentOutPoint::new(cb_txid, 1);
        let op_pq = TransparentOutPoint::new(cb_txid, 2);
        let op_same = TransparentOutPoint::new(cb_txid, 3);
        for op in [op_a, op_b, op_pq, op_same] {
            self.all_outpoints.push(WalletOutpointKey::new(op));
        }
        for (lh, op) in [
            (self.lock_a, op_a),
            (self.lock_b, op_b),
            (self.lock_pq_hash, op_pq),
            (self.lock_raw, op_same),
        ] {
            self.all_addr_outpoints
                .push(WalletAddressUnspentOutputKey::from_parts(lh, bh, op));
            self.all_addr_txs
                .push(WalletAddressTransactionKey::new(lh, bh, 0));
            self.all_addr_txs
                .push(WalletAddressTransactionKey::new(lh, bh, 1));
        }
        let coinbase = make_tx(
            cb_txid,
            true,
            vec![TransparentInputFact::new(
                0,
                TransparentOutPoint::COINBASE_SENTINEL,
            )],
            Vec::new(),
            vec![
                TransparentOutputFact::script(0, 500 + u64::from(height_num), p2pkh_script(0x11)),
                TransparentOutputFact::script(1, 300, p2sh_script(0x22)),
                TransparentOutputFact {
                    output_index: 2,
                    value_zat: 700,
                    lock: self.lock_pq.clone(),
                },
                TransparentOutputFact::script(3, 250, vec![0x51]),
            ],
        );
        (coinbase, op_a, op_pq, op_same)
    }

    fn append_block(&mut self, height_num: u32) {
        let bh = BlockHeight::new(height_num);
        let (coinbase, op_a, op_pq, op_same) = self.build_coinbase_tx(height_num);

        let spend_txid = txid_tag(height_num, 0xbb);
        let mut inputs = vec![TransparentInputFact::new(0, op_same)];
        let mut pq_inputs = Vec::new();
        if let Some((_, prev_op)) = self.spendable_p2pkh.first().copied()
            && height_num.is_multiple_of(2)
        {
            self.spendable_p2pkh.remove(0);
            inputs.push(TransparentInputFact::new(1, prev_op));
        }
        if height_num >= 14
            && let Some(prev_pq) = self.spendable_pq.pop()
        {
            pq_inputs.push(TransparentInputFact::new(0, prev_pq));
        }
        let op_recycled = TransparentOutPoint::new(spend_txid, 0);
        self.all_outpoints.push(WalletOutpointKey::new(op_recycled));
        self.all_addr_outpoints
            .push(WalletAddressUnspentOutputKey::from_parts(
                self.lock_a,
                bh,
                op_recycled,
            ));

        let spend_tx = make_tx(
            spend_txid,
            false,
            inputs,
            pq_inputs,
            vec![TransparentOutputFact::script(0, 150, p2pkh_script(0x11))],
        );
        self.spendable_p2pkh.push((bh, op_a));
        if height_num % 3 == 1 {
            self.spendable_pq.push(op_pq);
        }

        let blk = make_block_facts(
            height_num,
            self.parent,
            u8::try_from(height_num).unwrap_or(1),
            vec![coinbase, spend_tx],
        );
        self.parent = blk.block_header.block_hash;
        self.blocks.push(blk);
    }
}

fn fixture_regtest_activations() -> NetworkUpgradeActivations {
    sample_regtest_upgrade_activations()
}

fn build_rich_chain_fixture(network: Network, total_blocks: u32) -> Result<ChainFixture> {
    let mut state = FixtureBuilderState::new(network, usize::try_from(total_blocks)?);
    for height_num in 1..=total_blocks {
        state.append_block(height_num);
    }
    let mut locks = BTreeSet::new();
    for lh in [
        state.lock_a,
        state.lock_b,
        state.lock_pq_hash,
        state.lock_raw,
    ] {
        locks.insert(lh);
    }
    Ok(ChainFixture {
        facts: state.blocks,
        all_outpoints: state.all_outpoints,
        all_addr_outpoints: state.all_addr_outpoints,
        all_addr_txs: state.all_addr_txs,
        all_locks: locks.into_iter().collect(),
    })
}

fn run_from_scratch_oracle(
    network: Network,
    facts_slice: &[CanonicalBlockFacts],
    settled_tip: BlockId,
    source_meta: (ChainEpochId, u64, u32),
) -> Result<InMemoryWalletOracle> {
    let (epoch_id, event_sequence, supported_reorg_depth) = source_meta;
    let mut oracle = InMemoryWalletOracle::from_scratch(
        network,
        epoch_id,
        event_sequence,
        supported_reorg_depth,
    );
    let mut seq_builder =
        CanonicalBlockFactsSequenceDigestBuilder::new(CanonicalBlockFactsSequenceDigestVersion::V1);
    let mut replays = Vec::with_capacity(facts_slice.len());
    for facts in facts_slice {
        let replay = ValidatedCanonicalBlockReplay::from_authenticated_facts(
            facts.clone(),
            CanonicalBlockReplayFormatVersion::CURRENT,
            CanonicalBlockFactsDigestVersion::CURRENT,
        );
        seq_builder.try_append(replay.reference_digest())?;
        replays.push(Ok(replay));
    }
    let last_hdr = &facts_slice
        .last()
        .ok_or_else(|| eyre!("fixture blocks must not be empty"))?
        .block_header;
    let visible_tip = BlockId::new(last_hdr.height, last_hdr.block_hash);
    let first_h = facts_slice[0].block_header.height;
    let limits = WalletTransitionPlanLimits::new(
        NonZeroU64::new(64 * 1024 * 1024).ok_or_else(|| eyre!("non-zero"))?,
    );
    apply_wallet_transition(
        &mut oracle,
        WalletTransitionRequest {
            rollback_range: None,
            replay_range: BlockHeightRange::inclusive(first_h, visible_tip.height),
            replay_rows: replays,
            expected_tip: visible_tip,
            expected_sequence_digest: seq_builder.finish(),
            resulting_settled_tip: settled_tip,
            resulting_source_position: WalletProjectionSourcePosition::new(
                epoch_id,
                visible_tip,
                event_sequence,
            ),
            undo_suffix_check: WalletUndoSuffixCheck::Full,
            limits,
        },
    )?;
    Ok(oracle)
}

async fn publish_postgres_canonical(
    env: &PgBuildTestEnv,
    activations: &NetworkUpgradeActivations,
    blocks: Vec<CanonicalBuildBlock>,
    layout: (usize, u32, u32),
) -> Result<(BlockId, BlockId)> {
    let (settled_index_1_based, segment_blocks, reorg_window) = layout;
    let last_hdr = &blocks
        .last()
        .ok_or_else(|| eyre!("empty canonical fixture"))?
        .facts
        .block_header;
    let visible_tip = BlockId::new(last_hdr.height, last_hdr.block_hash);
    let settled_hdr = &blocks[settled_index_1_based - 1].facts.block_header;
    let settled_tip = BlockId::new(settled_hdr.height, settled_hdr.block_hash);

    let plan = CanonicalStoreBuildPlan::complete(
        activations,
        0,
        visible_tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(reorg_window)?,
    )?;
    let mut builder = PostgresCanonicalBuilder::begin_construction(
        env.writer_config(segment_blocks),
        plan,
        CURSOR_AUTH_KEY,
    )
    .await?;
    builder.bulk_load_blocks(blocks, Vec::new()).await?;
    let (writer, _) = builder
        .finish_baseline(
            settled_tip,
            UnixTimestampMillis::new(1_700_000_000_000),
            activations,
        )
        .await?;
    writer.release_lease().await?;
    Ok((settled_tip, visible_tip))
}

fn build_rocksdb_reference_wallet(
    dir: &TempDir,
    activations: &NetworkUpgradeActivations,
    mut blocks: Vec<CanonicalBuildBlock>,
    tips: (BlockId, BlockId, u32),
) -> Result<WalletProjectionReadyEvidence> {
    let last_idx = blocks.len().saturating_sub(1);
    for (idx, blk) in blocks.iter_mut().enumerate() {
        if idx != last_idx {
            blk.tree_state_checkpoint = None;
        }
    }
    let (settled_tip, visible_tip, reorg_window) = tips;
    let plan = CanonicalStoreBuildPlan::complete(
        activations,
        0,
        visible_tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(reorg_window)?,
    )?;
    let mut builder = RocksDbCanonicalBuilder::create_fresh(
        dir.path().join("canonical"),
        plan,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    builder.bulk_load_blocks(activations, blocks.into_iter().map(Ok::<_, std::io::Error>))?;
    builder.load_subtree_roots(std::iter::empty())?;
    let tip_cp = CommitmentTreeCheckpoint::new(
        visible_tip,
        1_700_000_000 + visible_tip.height.value(),
        fixture_frontiers(activations, visible_tip.height)?,
    );
    builder.confirm_source_tip_checkpoint(&tip_cp)?;
    let validated = builder.prepare_cold_certified_publication()?;
    let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
        settled_tip,
        UnixTimestampMillis::new(1_700_000_000_000),
    ))?;
    let canonical = validated.publish_baseline(publication)?;
    let wallet_outcome = build_wallet_from_canonical(
        &canonical,
        dir.path().join("wallet"),
        RocksDbWalletBuildOptions::for_local_tests(),
    )?;
    Ok(wallet_outcome.store.ready_evidence().clone())
}

fn collect_probe_keys(
    fixture: &ChainFixture,
    oracle: &InMemoryWalletOracle,
    total_blocks: u32,
) -> BTreeMap<WalletProjectionRowFamily, BTreeSet<Vec<u8>>> {
    let mut keys: BTreeMap<WalletProjectionRowFamily, BTreeSet<Vec<u8>>> = BTreeMap::new();
    for key in oracle
        .unspent_outputs
        .keys()
        .chain(oracle.spent_outputs.keys())
        .chain(&fixture.all_outpoints)
    {
        keys.entry(WalletProjectionRowFamily::TransparentUnspentOutput)
            .or_default()
            .insert(key.as_bytes().to_vec());
        keys.entry(WalletProjectionRowFamily::TransparentSpentOutput)
            .or_default()
            .insert(key.as_bytes().to_vec());
    }
    for key in oracle
        .unspent_outputs_by_address
        .iter()
        .chain(&fixture.all_addr_outpoints)
    {
        keys.entry(WalletProjectionRowFamily::TransparentUnspentOutputByAddress)
            .or_default()
            .insert(key.as_bytes().to_vec());
    }
    for key in oracle
        .address_transactions
        .keys()
        .chain(&fixture.all_addr_txs)
    {
        keys.entry(WalletProjectionRowFamily::TransparentAddressTransaction)
            .or_default()
            .insert(key.as_bytes().to_vec());
    }
    for lock_hash in oracle.address_balances.keys().chain(&fixture.all_locks) {
        keys.entry(WalletProjectionRowFamily::TransparentAddressBalance)
            .or_default()
            .insert(lock_hash.as_bytes().to_vec());
    }
    for h in 1..=total_blocks + 1 {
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

async fn assert_pg_matches_oracle_all_families(
    pg_store: &PostgresWalletStore,
    oracle: &InMemoryWalletOracle,
    probe_keys: BTreeMap<WalletProjectionRowFamily, BTreeSet<Vec<u8>>>,
) -> Result<()> {
    let pg_snap = pg_store.snapshot().clone();
    let oracle_clone = oracle.clone();
    tokio::task::spawn_blocking(move || -> Result<()> {
        let pg_ctrl = pg_snap.read_control()?;
        let oracle_ctrl = oracle_clone.read_control()?;
        assert_eq!(pg_ctrl.network, oracle_ctrl.network);
        assert_eq!(
            pg_ctrl.supported_reorg_depth,
            oracle_ctrl.supported_reorg_depth
        );
        assert_eq!(pg_snap.ready_evidence()?, oracle_clone.ready_evidence()?);
        assert_eq!(
            pg_snap.reorg_undo_logical_bytes()?,
            oracle_clone.reorg_undo_logical_bytes()?
        );
        for (family, family_keys) in probe_keys {
            for key in family_keys {
                let pg_row = pg_snap.read_encoded(family, &key)?;
                let oracle_row = oracle_clone.read_encoded(family, &key)?;
                assert_eq!(
                    pg_row,
                    oracle_row,
                    "mismatch in {family:?} for key {}",
                    hex::encode(&key)
                );
            }
        }
        Ok(())
    })
    .await?
}

async fn assert_wallet_fence_released(env: &PgBuildTestEnv) -> Result<()> {
    let other_fence = PostgresWalletStore::claim_writer_fence(
        &env.wallet_pool(),
        "post-build-verifier",
        Duration::from_secs(5),
    )
    .await?;
    PostgresWalletStore::release_writer_fence(&env.wallet_pool(), &other_fence).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_cold_build_matches_rocksdb_and_oracle_across_all_families() -> Result<()> {
    let env = PgBuildTestEnv::setup("parity").await?;
    let activations = fixture_regtest_activations();
    let network = activations.network();
    let fixture = build_rich_chain_fixture(network, 16)?;
    let (settled_tip, visible_tip) = publish_postgres_canonical(
        &env,
        &activations,
        build_blocks_from_facts(&fixture.facts, &activations)?,
        (12, 4, 4),
    )
    .await?;

    let rocks_dir = TempDir::new()?;
    let rocks_ready = build_rocksdb_reference_wallet(
        &rocks_dir,
        &activations,
        build_blocks_from_facts(&fixture.facts, &activations)?,
        (settled_tip, visible_tip, 4),
    )?;
    let oracle = run_from_scratch_oracle(
        network,
        &fixture.facts,
        settled_tip,
        (ChainEpochId::new(1), 1, 100),
    )?;

    let opts = env.build_options(network, 100, 3)?;
    let outcome = build_postgres_wallet_from_canonical(opts).await?;
    assert!(outcome.store.writer_fence().is_none());
    assert_wallet_fence_released(&env).await?;

    assert!(outcome.report.max_chunk_blocks_loaded <= 3);
    assert_eq!(outcome.report.scanned_block_count, 16);
    assert!(outcome.report.applied_batch_count >= 6);

    let pg_ready = outcome.store.snapshot().ready_evidence()?.clone();
    assert_eq!(pg_ready, *oracle.ready_evidence()?);
    assert_eq!(pg_ready.projection_digest, rocks_ready.projection_digest);
    assert_eq!(
        pg_ready.projection_accumulator,
        rocks_ready.projection_accumulator
    );
    assert_eq!(pg_ready.row_counts, rocks_ready.row_counts);
    assert_eq!(pg_ready.utxo_summary, rocks_ready.utxo_summary);
    assert_eq!(pg_ready.settled_tip, rocks_ready.settled_tip);
    assert_eq!(
        pg_ready.source_sequence_digest,
        rocks_ready.source_sequence_digest
    );

    let reopened = PostgresWalletStore::open(env.wallet_pool(), network, None).await?;
    assert_eq!(reopened.snapshot().ready_evidence()?, &pg_ready);

    let probe_keys = collect_probe_keys(&fixture, &oracle, 16);
    assert_pg_matches_oracle_all_families(&outcome.store, &oracle, probe_keys).await?;
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_cold_build_adaptive_split_enforces_logical_byte_bound() -> Result<()> {
    let env = PgBuildTestEnv::setup("split").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let fixture = build_rich_chain_fixture(network, 10)?;
    let (settled_tip, _) = publish_postgres_canonical(
        &env,
        &activations,
        build_blocks_from_facts(&fixture.facts, &activations)?,
        (7, 4, 3),
    )
    .await?;
    let oracle = run_from_scratch_oracle(
        network,
        &fixture.facts,
        settled_tip,
        (ChainEpochId::new(1), 1, 16),
    )?;

    let tight_limit = NonZeroU64::new(12 * 1024).ok_or_else(|| eyre!("non-zero"))?;
    let mut opts = env.build_options(network, 16, 8)?;
    opts.max_transition_logical_bytes = tight_limit;
    opts.remember_durable_reads = false;

    let outcome = build_postgres_wallet_from_canonical(opts).await?;
    assert!(outcome.report.adaptive_split_count > 0);
    assert!(outcome.report.peak_batch_logical_bytes <= tight_limit.get());
    assert!(outcome.report.applied_batch_count > 2);
    assert_eq!(
        outcome.store.snapshot().ready_evidence()?,
        oracle.ready_evidence()?
    );

    let probe_keys = collect_probe_keys(&fixture, &oracle, 10);
    assert_pg_matches_oracle_all_families(&outcome.store, &oracle, probe_keys).await?;
    env.cleanup().await
}

/// Advisory-lock class of the crash test's commit gate. The second lock key is
/// the test process id, so concurrent test processes never share a gate.
const CRASH_GATE_LOCK_CLASS: i32 = 0x7a63_6763;

/// Installs a commit gate on the wallet's `settled_block_hash` and returns an
/// observer that raises `cancel` exactly once the build's first BUILDING batch
/// has committed.
///
/// The observer's connection holds a session advisory lock before the build
/// starts. A statement trigger makes every `settled_block_hash` insert wait for
/// that lock once another transaction has committed a row, so the build's
/// second settled commit cannot finish until the observer has seen the first
/// row, raised `cancel`, and only then released the lock. The build's next
/// cancellation check therefore always fires mid-build, however the tasks are
/// scheduled. If the observer dies, its connection closes and releases the
/// lock, so the build can never hang on the gate.
async fn cancel_after_first_settled_commit(
    env: &PgBuildTestEnv,
    cancel: Arc<AtomicBool>,
) -> Result<JoinHandle<Result<()>>> {
    let gate_key = i32::try_from(std::process::id())?;
    let (client, connection) = tokio_postgres::connect(&env.url, NoTls).await?;
    let driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    client
        .execute(
            "SELECT pg_advisory_lock($1, $2)",
            &[&CRASH_GATE_LOCK_CLASS, &gate_key],
        )
        .await?;
    let wallet = &env.wallet_schema;
    env.client
        .batch_execute(&format!(
            "CREATE FUNCTION {wallet}.crash_gate_wait() RETURNS trigger
             LANGUAGE plpgsql AS $gate$
             BEGIN
                 IF EXISTS (
                     SELECT 1 FROM {wallet}.settled_block_hash
                     WHERE xmin <> pg_current_xact_id()::xid
                 ) THEN
                     PERFORM pg_advisory_xact_lock({CRASH_GATE_LOCK_CLASS}, {gate_key});
                 END IF;
                 RETURN NULL;
             END
             $gate$;
             CREATE TRIGGER crash_gate BEFORE INSERT ON {wallet}.settled_block_hash
             FOR EACH STATEMENT EXECUTE FUNCTION {wallet}.crash_gate_wait();"
        ))
        .await?;
    let probe = client
        .prepare(&format!(
            "SELECT EXISTS (SELECT 1 FROM {wallet}.settled_block_hash)"
        ))
        .await?;
    Ok(tokio::spawn(async move {
        // The build waits on the gate, so this poll interval only sets how
        // quickly the build resumes; it cannot change where the build stops.
        while !client.query_one(&probe, &[]).await?.get::<_, bool>(0) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cancel.store(true, Ordering::Release);
        client
            .execute(
                "SELECT pg_advisory_unlock($1, $2)",
                &[&CRASH_GATE_LOCK_CLASS, &gate_key],
            )
            .await?;
        drop(client);
        driver.abort();
        Ok(())
    }))
}

/// Removes the commit gate [`cancel_after_first_settled_commit`] installed, so
/// later builds in the same schema run without it.
async fn remove_crash_gate(env: &PgBuildTestEnv) -> Result<()> {
    let wallet = &env.wallet_schema;
    env.client
        .batch_execute(&format!(
            "DROP TRIGGER crash_gate ON {wallet}.settled_block_hash;
             DROP FUNCTION {wallet}.crash_gate_wait();"
        ))
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_cold_build_crash_mid_build_never_publishes_ready_and_rebuilds() -> Result<()> {
    let env = PgBuildTestEnv::setup("crash").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let fixture = build_rich_chain_fixture(network, 12)?;
    let (settled_tip, _) = publish_postgres_canonical(
        &env,
        &activations,
        build_blocks_from_facts(&fixture.facts, &activations)?,
        (9, 4, 3),
    )
    .await?;
    let oracle = run_from_scratch_oracle(
        network,
        &fixture.facts,
        settled_tip,
        (ChainEpochId::new(1), 1, 16),
    )?;

    // Two-block chunks split the nine settled heights into several settled
    // commits, so the gated second commit is never the build's final one.
    let should_cancel = Arc::new(AtomicBool::new(false));
    let observer = cancel_after_first_settled_commit(&env, Arc::clone(&should_cancel)).await?;
    let cancel_flag = Arc::clone(&should_cancel);
    let opts = env.build_options(network, 16, 2)?;

    let crashed = build_postgres_wallet_from_canonical_with_cancellation(opts.clone(), move || {
        cancel_flag.load(Ordering::Acquire)
    })
    .await;

    assert!(matches!(crashed, Err(PostgresWalletBuildError::Cancelled)));
    assert!(should_cancel.load(Ordering::Acquire));
    observer.await??;
    remove_crash_gate(&env).await?;
    assert_wallet_fence_released(&env).await?;

    // Mid-build crash must NEVER publish READY, even when earlier chunks wrote settled rows.
    let snap_res = PostgresWalletSnapshot::open(env.wallet_pool(), network).await;
    assert!(matches!(
        snap_res,
        Err(PostgresStoreError::StoreNotReady { .. })
    ));

    let settled_rows: i64 = env
        .client
        .query_typed_one(
            &format!(
                "SELECT COUNT(*) FROM {}.settled_block_hash",
                env.wallet_schema
            ),
            &[],
        )
        .await?
        .get(0);
    assert!(settled_rows > 0, "expected partial BUILDING settled rows");

    let build_state: i16 = env
        .client
        .query_typed_one(
            &format!(
                "SELECT build_state FROM {}.wallet_control WHERE id = 1",
                env.wallet_schema
            ),
            &[],
        )
        .await?
        .get(0);
    assert_eq!(build_state, 1);

    // Restarting cold build cleanly discards incomplete BUILDING state and reaches READY.
    let rebuilt = build_postgres_wallet_from_canonical(opts).await?;
    assert_eq!(
        rebuilt.store.snapshot().ready_evidence()?,
        oracle.ready_evidence()?
    );
    let probe_keys = collect_probe_keys(&fixture, &oracle, 12);
    assert_pg_matches_oracle_all_families(&rebuilt.store, &oracle, probe_keys).await?;
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_cold_build_refuses_non_empty_unresumable_and_already_ready_wallets() -> Result<()>
{
    let env = PgBuildTestEnv::setup("refuse").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let fixture = build_rich_chain_fixture(network, 6)?;
    let (settled_tip, _) = publish_postgres_canonical(
        &env,
        &activations,
        build_blocks_from_facts(&fixture.facts, &activations)?,
        (4, 2, 2),
    )
    .await?;
    let oracle = run_from_scratch_oracle(
        network,
        &fixture.facts,
        settled_tip,
        (ChainEpochId::new(1), 1, 16),
    )?;

    // Stray projection rows without wallet_control must be refused by require_empty_wallet_store.
    env.client
        .execute_typed(
            &format!(
                "INSERT INTO {}.settled_block_hash (height, block_hash) VALUES (1, $1)",
                env.wallet_schema
            ),
            &[(&[0x11_u8; 32].as_slice(), Type::BYTEA)],
        )
        .await?;

    let opts = env.build_options(network, 16, 2)?;
    let non_empty_err = build_postgres_wallet_from_canonical(opts.clone()).await;
    assert!(matches!(
        non_empty_err,
        Err(PostgresWalletBuildError::WalletStore {
            source: PostgresStoreError::AdmissionRefused { .. }
        })
    ));
    assert_wallet_fence_released(&env).await?;

    // Clean the stray row, build to READY, then verify a second cold build is refused.
    env.client
        .batch_execute(&format!(
            "DELETE FROM {}.settled_block_hash",
            env.wallet_schema
        ))
        .await?;
    let first = build_postgres_wallet_from_canonical(opts.clone()).await?;
    let expected_ready = first.store.snapshot().ready_evidence()?.clone();
    assert_eq!(&expected_ready, oracle.ready_evidence()?);

    let second = build_postgres_wallet_from_canonical(opts).await;
    assert!(matches!(
        second,
        Err(PostgresWalletBuildError::WalletStore {
            source: PostgresStoreError::StoreAlreadyReady { .. }
        })
    ));
    assert_wallet_fence_released(&env).await?;

    let still_ready = PostgresWalletSnapshot::open(env.wallet_pool(), network).await?;
    assert_eq!(still_ready.ready_evidence()?, &expected_ready);
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn postgres_cold_build_pins_historical_epoch_and_handles_settled_only_tip() -> Result<()> {
    let env = PgBuildTestEnv::setup("hist").await?;
    let activations = sample_regtest_upgrade_activations();
    let network = activations.network();
    let fixture = build_rich_chain_fixture(network, 8)?;
    let e1_facts = &fixture.facts[..6];
    let e1_last = &e1_facts[5].block_header;
    let e1_tip = BlockId::new(e1_last.height, e1_last.block_hash);

    // Publish E_1 as settled-only (settled_tip == visible_tip == 6).
    let plan = CanonicalStoreBuildPlan::complete(
        &activations,
        0,
        e1_tip,
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(4)?,
    )?;
    let mut builder =
        PostgresCanonicalBuilder::begin_construction(env.writer_config(2), plan, CURSOR_AUTH_KEY)
            .await?;
    builder
        .bulk_load_blocks(build_blocks_from_facts(e1_facts, &activations)?, Vec::new())
        .await?;
    let (mut writer, _) = builder
        .finish_baseline(
            e1_tip,
            UnixTimestampMillis::new(1_700_000_000_000),
            &activations,
        )
        .await?;

    // Advance canonical to E_2..=E_3 (heights 7 and 8) while the build pins E_1.
    for facts in &fixture.facts[6..] {
        let h = facts.block_header.height.value();
        let settled_h = &fixture.facts[usize::try_from(h - 2)?].block_header;
        writer
            .commit_live_append(
                LiveAppendCommit {
                    block: build_block_from_facts(facts.clone(), &activations)?,
                    subtree_roots: Vec::new(),
                    settled_tip: BlockId::new(settled_h.height, settled_h.block_hash),
                    created_at: UnixTimestampMillis::new(1_700_000_000_000 + u64::from(h)),
                },
                &activations,
            )
            .await?;
    }
    writer.release_lease().await?;

    let oracle = run_from_scratch_oracle(network, e1_facts, e1_tip, (ChainEpochId::new(1), 1, 16))?;
    let mut opts = env.build_options(network, 16, 2)?;
    opts.canonical_epoch = Some(ChainEpochId::new(1));

    let outcome = build_postgres_wallet_from_canonical(opts).await?;
    let pg_ready = outcome.store.snapshot().ready_evidence()?;
    assert_eq!(pg_ready, oracle.ready_evidence()?);
    assert_eq!(pg_ready.settled_tip, e1_tip);
    assert_eq!(pg_ready.source_position.tip, e1_tip);
    assert_eq!(pg_ready.row_counts.reorg_undo_count, 0);
    assert_eq!(pg_ready.row_counts.block_hash_by_height_count, 6);

    let probe_keys = collect_probe_keys(&fixture, &oracle, 6);
    assert_pg_matches_oracle_all_families(&outcome.store, &oracle, probe_keys).await?;
    env.cleanup().await
}
