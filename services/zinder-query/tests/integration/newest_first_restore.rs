//! Newest-first wallet restore over the native range methods.
//!
//! The test wallet recognizes its own notes by commitment, standing in for
//! trial decryption, and knows each owned note's nullifier. It keeps every
//! nullifier it has scanned and decides spends locally, so no request it sends
//! names a nullifier or a transaction ID.

use std::collections::{BTreeMap, BTreeSet};

use eyre::eyre;
use futures_util::TryStreamExt as _;
use prost::Message as _;
use zinder_core::{
    BlockHeight, BlockId, CompactBlock, CompactChainMetadata, CompactSaplingOutput,
    CompactSaplingSpend, CompactTransaction, CompactTransactionData, Network, TransactionId,
};
use zinder_proto::v1::chain::{self, chain_index_server::ChainIndex as _};
use zinder_query::{
    AdmittedIngestControl, NativeIndexGrpcAdapter, WalletEndpointMetadata, WalletServingQuery,
};
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, FixtureTransactionRows,
    IngestControlFixture, WalletServingStoreFixture, sample_regtest_upgrade_activations,
};

/// The native adapter the test wallet calls.
type Adapter = NativeIndexGrpcAdapter<WalletServingQuery<(), AdmittedIngestControl>>;

const NETWORK: Network = Network::ZcashRegtest;
const TIP: u32 = 12;
const SETTLED_TIP: u32 = 9;
/// The dense range the newest-first restore defers.
const DEFERRED: (u32, u32) = (6, 8);

/// One note the test wallet owns: where it is created and, if it is spent,
/// where.
struct OwnedNote {
    seed: u8,
    value_zat: u64,
    created_at: u32,
    spent_at: Option<u32>,
}

/// A is spent inside the deferred range, B above it, and E is received
/// inside it.
const OWNED_NOTES: [OwnedNote; 5] = [
    OwnedNote {
        seed: 0xa0,
        value_zat: 10,
        created_at: 3,
        spent_at: Some(7),
    },
    OwnedNote {
        seed: 0xb0,
        value_zat: 20,
        created_at: 5,
        spent_at: Some(11),
    },
    OwnedNote {
        seed: 0xe0,
        value_zat: 3,
        created_at: 8,
        spent_at: None,
    },
    OwnedNote {
        seed: 0xc0,
        value_zat: 5,
        created_at: 9,
        spent_at: None,
    },
    OwnedNote {
        seed: 0xd0,
        value_zat: 7,
        created_at: 12,
        spent_at: None,
    },
];

fn commitment(seed: u8) -> [u8; 32] {
    let mut commitment = [0; 32];
    commitment[0] = seed;
    commitment
}

fn nullifier(seed: u8) -> [u8; 32] {
    [seed | 0x0f; 32]
}

fn sapling_output(seed: u8) -> CompactSaplingOutput {
    CompactSaplingOutput {
        commitment: commitment(seed),
        ephemeral_key: [seed.wrapping_add(1); 32],
        ciphertext: [seed.wrapping_add(2); 52],
    }
}

fn transaction_id(height: u32) -> TransactionId {
    let mut id = [0x5a; 32];
    id[..4].copy_from_slice(&height.to_le_bytes());
    TransactionId::from_bytes(id)
}

/// The block's one transaction: owned outputs and spends, plus one foreign
/// output and one foreign spend so the wallet sees data it does not own.
fn transaction_data(height: u32) -> eyre::Result<CompactTransactionData> {
    let foreign = 0x10 + u8::try_from(height)?;
    let mut sapling_outputs = vec![sapling_output(foreign)];
    let mut sapling_spends = vec![CompactSaplingSpend {
        nullifier: [foreign; 32],
    }];
    for note in &OWNED_NOTES {
        if note.created_at == height {
            sapling_outputs.push(sapling_output(note.seed));
        }
        if note.spent_at == Some(height) {
            sapling_spends.push(CompactSaplingSpend {
                nullifier: nullifier(note.seed),
            });
        }
    }
    Ok(CompactTransactionData {
        sapling_spends,
        sapling_outputs,
        ..CompactTransactionData::default()
    })
}

fn restore_chain() -> eyre::Result<ChainFixture> {
    let mut chain = ChainFixture::new(NETWORK).extend_blocks(TIP);
    let mut sapling_tree_size = 0_u32;
    for height in 1..=TIP {
        let block = chain
            .block_at(BlockHeight::new(height))
            .cloned()
            .ok_or_else(|| eyre!("fixture is missing block {height}"))?;
        let transaction = transaction_data(height)?;
        sapling_tree_size += u32::try_from(transaction.sapling_outputs.len())?;
        let txid = transaction_id(height);
        chain = chain.with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
            txid,
            block.height,
            block.hash,
            0,
            b"newest-first restore".as_slice(),
        ));
        let parent_hash = if height == 1 {
            NETWORK.genesis_hash()
        } else {
            block.parent_hash
        };
        chain = chain.with_compact_block_artifact(CompactBlock::new(
            BlockId::new(block.height, block.hash),
            parent_hash,
            block.block_time_seconds,
            vec![CompactTransaction {
                index: 0,
                transaction_id: txid,
                data: transaction,
            }],
            CompactChainMetadata {
                sapling_commitment_tree_size: sapling_tree_size,
                orchard_commitment_tree_size: 0,
                ironwood_commitment_tree_size: 0,
            },
        )?);
    }
    Ok(chain)
}

/// Wallet state built only from scanned blocks.
#[derive(Default)]
struct WalletScan {
    /// Owned notes found so far, keyed by commitment, with their height.
    found: BTreeMap<[u8; 32], u32>,
    /// Every nullifier the wallet has scanned, owned or not.
    seen_nullifiers: BTreeSet<[u8; 32]>,
    /// Heights scanned for nullifiers.
    nullifiers_scanned: BTreeSet<u32>,
    /// Heights scanned for outputs.
    outputs_scanned: BTreeSet<u32>,
    /// Every request the wallet sent, encoded.
    requests: Vec<Vec<u8>>,
}

/// What the wallet can claim from its scan so far.
#[derive(Debug, PartialEq, Eq)]
struct Balance {
    /// Notes whose nullifier every later block was checked for. Spending one
    /// also needs a witness at an acceptable anchor, which this test does not
    /// build.
    known_unspent_zat: u64,
    /// Found unspent notes with a later block not yet checked: the
    /// skipped-range rule keeps them out of the known-unspent balance.
    pending_zat: u64,
    /// Whether every block was scanned for outputs, so no note can be missing.
    complete: bool,
}

impl WalletScan {
    fn owned(commitment_bytes: &[u8]) -> Option<&'static OwnedNote> {
        OWNED_NOTES
            .iter()
            .find(|note| commitment(note.seed).as_slice() == commitment_bytes)
    }

    fn record_block(&mut self, block: &chain::CompactBlock) -> eyre::Result<()> {
        for transaction in &block.transactions {
            let fields = transaction
                .data
                .as_ref()
                .ok_or_else(|| eyre!("transaction without data"))?;
            for output in &fields.sapling_outputs {
                if Self::owned(&output.commitment).is_some() {
                    self.found
                        .insert(output.commitment.as_slice().try_into()?, block.height);
                }
            }
            for spend in &fields.sapling_spends {
                self.seen_nullifiers
                    .insert(spend.nullifier.as_slice().try_into()?);
            }
        }
        self.outputs_scanned.insert(block.height);
        self.nullifiers_scanned.insert(block.height);
        Ok(())
    }

    async fn scan_blocks(
        &mut self,
        adapter: &Adapter,
        start_height: u32,
        end_height: u32,
    ) -> eyre::Result<()> {
        use chain::compact_blocks_in_range_chunk::Body;

        let request = chain::CompactBlocksInRangeRequest {
            start_height,
            end_height,
            at_epoch_id: None,
            at_visible_tip: None,
            pool_types: vec![chain::CompactPool::Sapling.into()],
        };
        self.requests.push(request.encode_to_vec());
        let chunks: Vec<_> = adapter
            .compact_blocks_in_range(tonic::Request::new(request))
            .await?
            .into_inner()
            .try_collect()
            .await?;
        for chunk in chunks {
            if let Some(Body::Item(block)) = chunk.body {
                self.record_block(&block)?;
            }
        }
        Ok(())
    }

    async fn scan_nullifiers(
        &mut self,
        adapter: &Adapter,
        start_height: u32,
        end_height: u32,
    ) -> eyre::Result<()> {
        use chain::compact_nullifiers_in_range_chunk::Body;

        let request = chain::CompactNullifiersInRangeRequest {
            start_height,
            end_height,
            at_epoch_id: None,
            at_visible_tip: None,
            pool_types: vec![chain::CompactPool::Sapling.into()],
        };
        self.requests.push(request.encode_to_vec());
        let chunks: Vec<_> = adapter
            .compact_nullifiers_in_range(tonic::Request::new(request))
            .await?
            .into_inner()
            .try_collect()
            .await?;
        for chunk in chunks {
            if let Some(Body::Block(block)) = chunk.body {
                for transaction in &block.transactions {
                    for spent in &transaction.sapling_nullifiers {
                        self.seen_nullifiers.insert(spent.as_slice().try_into()?);
                    }
                }
                self.nullifiers_scanned.insert(block.height);
            }
        }
        Ok(())
    }

    fn balance(&self) -> eyre::Result<Balance> {
        let mut balance = Balance {
            known_unspent_zat: 0,
            pending_zat: 0,
            complete: (1..=TIP).all(|height| self.outputs_scanned.contains(&height)),
        };
        for (found, &height) in &self.found {
            let note = Self::owned(found).ok_or_else(|| eyre!("found an unowned note"))?;
            if self.seen_nullifiers.contains(&nullifier(note.seed)) {
                continue;
            }
            let later_blocks_checked =
                (height + 1..=TIP).all(|later| self.nullifiers_scanned.contains(&later));
            if later_blocks_checked {
                balance.known_unspent_zat += note.value_zat;
            } else {
                balance.pending_zat += note.value_zat;
            }
        }
        Ok(balance)
    }

    /// Checks that no request carried an owned nullifier or any transaction
    /// ID.
    fn assert_requests_name_no_spend_secrets(&self) {
        let secrets: Vec<[u8; 32]> = OWNED_NOTES
            .iter()
            .map(|note| nullifier(note.seed))
            .chain((1..=TIP).map(|height| transaction_id(height).as_bytes()))
            .collect();
        for request in &self.requests {
            for secret in &secrets {
                assert!(
                    !request.windows(secret.len()).any(|window| window == secret),
                    "a request carried a nullifier or a transaction ID"
                );
            }
        }
    }
}

async fn restore_adapter()
-> eyre::Result<(Adapter, WalletServingStoreFixture, IngestControlFixture)> {
    let chain = restore_chain()?;
    let store_fixture = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(SETTLED_TIP)),
        &sample_regtest_upgrade_activations(),
    )?
    .into_serving_store_fixture()?;
    let (query, store_fixture, ingest_control_fixture) =
        crate::common::native_serving_query_from(store_fixture).await?;
    Ok((
        NativeIndexGrpcAdapter::new(query, WalletEndpointMetadata::default()),
        store_fixture,
        ingest_control_fixture,
    ))
}

/// A newest-first restore that defers a dense range reaches an ascending
/// scan's balance.
///
/// Until the wallet checks the deferred range, a note found below it stays
/// out of the known-unspent balance even though no scanned block spends it.
#[tokio::test]
async fn newest_first_restore_across_a_deferred_range_matches_an_ascending_scan() -> eyre::Result<()>
{
    let (adapter, _store_fixture, _ingest_control_fixture) = restore_adapter().await?;
    let (deferred_low, deferred_high) = DEFERRED;

    let mut ascending = WalletScan::default();
    ascending.scan_blocks(&adapter, 1, TIP).await?;
    let expected = Balance {
        known_unspent_zat: 15,
        pending_zat: 0,
        complete: true,
    };
    assert_eq!(ascending.balance()?, expected);

    let mut newest_first = WalletScan::default();
    newest_first
        .scan_blocks(&adapter, TIP, deferred_high + 1)
        .await?;
    assert_eq!(
        newest_first.balance()?,
        Balance {
            known_unspent_zat: 12,
            pending_zat: 0,
            complete: false,
        }
    );

    newest_first
        .scan_blocks(&adapter, deferred_low - 1, 1)
        .await?;
    // B is spent above the deferred range. A looks unspent, but its spend
    // could be inside the deferred range, so it is pending, not known unspent.
    assert_eq!(
        newest_first.balance()?,
        Balance {
            known_unspent_zat: 12,
            pending_zat: 10,
            complete: false,
        }
    );

    newest_first
        .scan_nullifiers(&adapter, deferred_high, deferred_low)
        .await?;
    // The nullifier pass finds A's spend; E, received in the range, is still
    // undiscovered.
    assert_eq!(
        newest_first.balance()?,
        Balance {
            known_unspent_zat: 12,
            pending_zat: 0,
            complete: false,
        }
    );

    newest_first
        .scan_blocks(&adapter, deferred_high, deferred_low)
        .await?;
    assert_eq!(newest_first.balance()?, expected);

    ascending.assert_requests_name_no_spend_secrets();
    newest_first.assert_requests_name_no_spend_secrets();
    Ok(())
}
