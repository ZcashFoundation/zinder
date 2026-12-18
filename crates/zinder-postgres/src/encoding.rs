//! Deterministic binary and JSON record codecs shared by `zinder-postgres` writer and reader paths.

use serde::{Deserialize, Serialize};
use zinder_canonical_facts::{
    CanonicalBlockFacts, CanonicalBlockFactsSequenceDigest,
    CanonicalBlockFactsSequenceDigestVersion, decode_canonical_block_replay,
};
use zinder_core::{
    ArtifactSchemaVersion, BlockFinalNoteCommitmentRoots, BlockHash, BlockHeaderArtifact,
    BlockHeight, BlockId, ChainEpoch, ChainEpochId, ChainTipMetadata, CommitmentTreeFrontier,
    CommitmentTreeFrontiers, ConsensusBranchId, FinalNoteCommitmentRoot, Network,
    NetworkUpgradeActivation, NetworkUpgradeActivations, NetworkUpgradeActivationsFingerprint,
    ShieldedProtocol, TransparentLock, TransparentOutputFact, UnixTimestampMillis,
};
use zinder_segments::RawBlockTransactionSlice;
use zinder_store::{
    ArtifactFamily, CanonicalActivationSchedule, ChainEpochCommitted, ChainEvent,
    ChainEventCursorAnchor, ChainEventEnvelope, ChainEventLocator, ChainEventStreamFamily,
    ChainRangeReverted, RawBlobRetention, StoredCheckpointFrontier, StreamCursorTokenV1,
};

use crate::PostgresStoreError;

pub(crate) const RAW_RETENTION_NONE: &str = "none";
pub(crate) const RAW_RETENTION_ALL: &str = "all";

pub(crate) const MODULE_SHIELDED: i32 = 1 << 0;
pub(crate) const MODULE_SUPPLEMENT: i32 = 1 << 1;
pub(crate) const MODULE_RAW_BLOCK: i32 = 1 << 2;

const HEADER_RECORD_LEN: usize = 188;

struct ByteCursor<'a> {
    remaining: &'a [u8],
    family: ArtifactFamily,
}

impl<'a> ByteCursor<'a> {
    const fn new(bytes: &'a [u8], family: ArtifactFamily) -> Self {
        Self {
            remaining: bytes,
            family,
        }
    }

    fn take(&mut self, len: usize, label: &'static str) -> Result<&'a [u8], PostgresStoreError> {
        if self.remaining.len() < len {
            return Err(PostgresStoreError::corrupt(
                self.family,
                format!(
                    "truncated field '{label}': need {len} bytes, left {}",
                    self.remaining.len()
                ),
            ));
        }
        let (head, tail) = self.remaining.split_at(len);
        self.remaining = tail;
        Ok(head)
    }

    fn read_u8(&mut self, label: &'static str) -> Result<u8, PostgresStoreError> {
        Ok(self.take(1, label)?[0])
    }

    fn read_u32_be(&mut self, label: &'static str) -> Result<u32, PostgresStoreError> {
        let slice = self.take(4, label)?;
        let arr: [u8; 4] = slice.try_into().map_err(|_| {
            PostgresStoreError::corrupt(self.family, format!("invalid u32 width for '{label}'"))
        })?;
        Ok(u32::from_be_bytes(arr))
    }

    fn read_u64_be(&mut self, label: &'static str) -> Result<u64, PostgresStoreError> {
        let slice = self.take(8, label)?;
        let arr: [u8; 8] = slice.try_into().map_err(|_| {
            PostgresStoreError::corrupt(self.family, format!("invalid u64 width for '{label}'"))
        })?;
        Ok(u64::from_be_bytes(arr))
    }

    fn read_i64_be(&mut self, label: &'static str) -> Result<i64, PostgresStoreError> {
        let slice = self.take(8, label)?;
        let arr: [u8; 8] = slice.try_into().map_err(|_| {
            PostgresStoreError::corrupt(self.family, format!("invalid i64 width for '{label}'"))
        })?;
        Ok(i64::from_be_bytes(arr))
    }

    fn read_array32(&mut self, label: &'static str) -> Result<[u8; 32], PostgresStoreError> {
        let slice = self.take(32, label)?;
        slice.try_into().map_err(|_| {
            PostgresStoreError::corrupt(self.family, format!("invalid 32-byte field '{label}'"))
        })
    }

    fn read_len_prefixed(&mut self, label: &'static str) -> Result<Vec<u8>, PostgresStoreError> {
        let len = usize::try_from(self.read_u32_be(label)?).map_err(|_| {
            PostgresStoreError::corrupt(self.family, format!("length overflow for '{label}'"))
        })?;
        Ok(self.take(len, label)?.to_vec())
    }

    fn finish(self, label: &'static str) -> Result<(), PostgresStoreError> {
        if !self.remaining.is_empty() {
            return Err(PostgresStoreError::corrupt(
                self.family,
                format!("trailing {} bytes after '{label}'", self.remaining.len()),
            ));
        }
        Ok(())
    }
}

pub(crate) fn encode_raw_blob_retention(retention: RawBlobRetention) -> &'static str {
    match retention {
        RawBlobRetention::None => RAW_RETENTION_NONE,
        RawBlobRetention::All => RAW_RETENTION_ALL,
    }
}

pub(crate) fn decode_raw_blob_retention(raw: &str) -> Result<RawBlobRetention, PostgresStoreError> {
    match raw {
        RAW_RETENTION_NONE => Ok(RawBlobRetention::None),
        RAW_RETENTION_ALL => Ok(RawBlobRetention::All),
        other => Err(PostgresStoreError::AdmissionRefused {
            reason: format!("unknown raw_blob_retention '{other}' in postgres store_metadata"),
        }),
    }
}

pub(crate) fn u32_to_i32(uint_val: u32, label: &'static str) -> Result<i32, PostgresStoreError> {
    i32::try_from(uint_val).map_err(|_| PostgresStoreError::InvalidRequest {
        reason: format!("{label} exceeds PostgreSQL INT4 bounds: {uint_val}"),
    })
}

pub(crate) fn u64_to_i64(uint_val: u64, label: &'static str) -> Result<i64, PostgresStoreError> {
    i64::try_from(uint_val).map_err(|_| PostgresStoreError::InvalidRequest {
        reason: format!("{label} exceeds PostgreSQL INT8 bounds: {uint_val}"),
    })
}

pub(crate) fn i64_to_u32(
    raw: i64,
    family: ArtifactFamily,
    label: &'static str,
) -> Result<u32, PostgresStoreError> {
    u32::try_from(raw).map_err(|_| {
        PostgresStoreError::corrupt(family, format!("{label} is out of u32 range: {raw}"))
    })
}

pub(crate) fn i64_to_u64(
    raw: i64,
    family: ArtifactFamily,
    label: &'static str,
) -> Result<u64, PostgresStoreError> {
    u64::try_from(raw).map_err(|_| {
        PostgresStoreError::corrupt(family, format!("{label} is out of u64 range: {raw}"))
    })
}

pub(crate) fn slice_to_array32(
    bytes: &[u8],
    family: ArtifactFamily,
    label: &'static str,
) -> Result<[u8; 32], PostgresStoreError> {
    <[u8; 32]>::try_from(bytes).map_err(|_| {
        PostgresStoreError::corrupt(
            family,
            format!("{label} expected 32 bytes, found {}", bytes.len()),
        )
    })
}

pub(crate) fn slice_to_opt_array32(
    bytes: Option<&[u8]>,
    family: ArtifactFamily,
    label: &'static str,
) -> Result<Option<[u8; 32]>, PostgresStoreError> {
    bytes
        .map(|raw| slice_to_array32(raw, family, label))
        .transpose()
}

#[allow(
    clippy::wildcard_enum_match_arm,
    reason = "ShieldedProtocol is #[non_exhaustive] across crates"
)]
pub(crate) fn protocol_to_i16(protocol: ShieldedProtocol) -> Result<i16, PostgresStoreError> {
    match protocol {
        ShieldedProtocol::Sapling => Ok(1),
        ShieldedProtocol::Orchard => Ok(2),
        ShieldedProtocol::Ironwood => Ok(3),
        other => Err(PostgresStoreError::InvalidRequest {
            reason: format!("unsupported shielded protocol variant: {other:?}"),
        }),
    }
}

pub(crate) fn i16_to_protocol(
    raw: i16,
    family: ArtifactFamily,
) -> Result<ShieldedProtocol, PostgresStoreError> {
    match raw {
        1 => Ok(ShieldedProtocol::Sapling),
        2 => Ok(ShieldedProtocol::Orchard),
        3 => Ok(ShieldedProtocol::Ironwood),
        other => Err(PostgresStoreError::corrupt(
            family,
            format!("unknown shielded protocol id {other}"),
        )),
    }
}

pub(crate) fn encode_block_header_bytes(header: &BlockHeaderArtifact) -> Vec<u8> {
    let mut buf = Vec::with_capacity(HEADER_RECORD_LEN);
    buf.extend_from_slice(&header.height.value().to_be_bytes());
    buf.extend_from_slice(&header.block_hash.as_bytes());
    buf.extend_from_slice(&header.parent_hash.as_bytes());
    buf.extend_from_slice(&header.merkle_root_hash);
    buf.extend_from_slice(&header.commitment_bytes);
    buf.extend_from_slice(&header.block_time.to_be_bytes());
    buf.extend_from_slice(&header.bits.to_be_bytes());
    buf.extend_from_slice(&header.nonce);
    buf.extend_from_slice(&header.version.to_be_bytes());
    buf.extend_from_slice(&header.block_size_bytes.to_be_bytes());
    buf
}

pub(crate) fn decode_block_header_bytes(
    bytes: &[u8],
) -> Result<BlockHeaderArtifact, PostgresStoreError> {
    if bytes.len() != HEADER_RECORD_LEN {
        return Err(PostgresStoreError::corrupt(
            ArtifactFamily::BlockHeader,
            format!(
                "block header record length {} != {HEADER_RECORD_LEN}",
                bytes.len()
            ),
        ));
    }
    let mut cursor = ByteCursor::new(bytes, ArtifactFamily::BlockHeader);
    let height = BlockHeight::new(cursor.read_u32_be("height")?);
    let block_hash = BlockHash::from_bytes(cursor.read_array32("block_hash")?);
    let parent_hash = BlockHash::from_bytes(cursor.read_array32("parent_hash")?);
    let merkle_root_hash = cursor.read_array32("merkle_root_hash")?;
    let commitment_bytes = cursor.read_array32("commitment_bytes")?;
    let block_time = cursor.read_i64_be("block_time")?;
    let bits = cursor.read_u32_be("bits")?;
    let nonce = cursor.read_array32("nonce")?;
    let version = cursor.read_u32_be("version")?;
    let block_size_bytes = cursor.read_u64_be("block_size_bytes")?;
    cursor.finish("block_header")?;
    Ok(BlockHeaderArtifact::new(
        height,
        block_hash,
        parent_hash,
        merkle_root_hash,
        commitment_bytes,
        block_time,
        bits,
        nonce,
        version,
        block_size_bytes,
    ))
}

pub(crate) fn encode_chain_tip_metadata_bytes(metadata: ChainTipMetadata) -> Vec<u8> {
    let mut buf = Vec::with_capacity(12);
    buf.extend_from_slice(&metadata.sapling_commitment_tree_size.to_be_bytes());
    buf.extend_from_slice(&metadata.orchard_commitment_tree_size.to_be_bytes());
    buf.extend_from_slice(&metadata.ironwood_commitment_tree_size.to_be_bytes());
    buf
}

pub(crate) fn decode_chain_tip_metadata_bytes(
    bytes: &[u8],
    family: ArtifactFamily,
) -> Result<ChainTipMetadata, PostgresStoreError> {
    let mut cursor = ByteCursor::new(bytes, family);
    let sapling = cursor.read_u32_be("sapling_tree_size")?;
    let orchard = cursor.read_u32_be("orchard_tree_size")?;
    let ironwood = cursor.read_u32_be("ironwood_tree_size")?;
    cursor.finish("chain_tip_metadata")?;
    Ok(ChainTipMetadata::new(sapling, orchard, ironwood))
}

pub(crate) fn encode_frontiers_bytes(frontiers: &CommitmentTreeFrontiers) -> Vec<u8> {
    let mut out = Vec::with_capacity(512);
    for pool in [
        frontiers.sapling(),
        frontiers.orchard(),
        frontiers.ironwood(),
    ] {
        match pool {
            Some(frontier) => {
                out.push(1);
                out.extend_from_slice(&frontier.final_root().as_bytes());
                let state = frontier.final_state_bytes();
                let len_u32 = u32::try_from(state.len()).unwrap_or(u32::MAX);
                out.extend_from_slice(&len_u32.to_be_bytes());
                out.extend_from_slice(state);
            }
            None => out.push(0),
        }
    }
    out
}

pub(crate) fn decode_frontiers_bytes(
    bytes: &[u8],
    family: ArtifactFamily,
) -> Result<CommitmentTreeFrontiers, PostgresStoreError> {
    let mut cursor = ByteCursor::new(bytes, family);
    let sapling = decode_optional_frontier(&mut cursor, ShieldedProtocol::Sapling, family)?;
    let orchard = decode_optional_frontier(&mut cursor, ShieldedProtocol::Orchard, family)?;
    let ironwood = decode_optional_frontier(&mut cursor, ShieldedProtocol::Ironwood, family)?;
    cursor.finish("frontiers")?;
    CommitmentTreeFrontiers::from_validated_parts(sapling, orchard, ironwood)
        .map_err(|err| PostgresStoreError::corrupt(family, err.to_string()))
}

/// Decodes the framing of stored `frontiers_bytes`, keeping each present
/// frontier's stored root and `finalState` bytes unvalidated, in Sapling,
/// Orchard, and Ironwood order.
pub(crate) fn decode_stored_checkpoint_frontiers(
    bytes: &[u8],
) -> Result<[Option<StoredCheckpointFrontier>; 3], PostgresStoreError> {
    let family = ArtifactFamily::TreeState;
    let mut cursor = ByteCursor::new(bytes, family);
    let mut frontier = || {
        read_optional_frontier(&mut cursor, family).map(|stored| {
            stored.map(|(final_root, final_state)| StoredCheckpointFrontier {
                final_root,
                final_state,
            })
        })
    };
    let frontiers = [frontier()?, frontier()?, frontier()?];
    cursor.finish("frontiers")?;
    Ok(frontiers)
}

pub(crate) fn decode_served_tree_state(
    block: BlockId,
    block_time_seconds: u32,
    bytes: &[u8],
) -> Result<zinder_store::ServedTreeState, PostgresStoreError> {
    let family = ArtifactFamily::TreeState;
    let mut cursor = ByteCursor::new(bytes, family);
    let mut state =
        || read_optional_frontier(&mut cursor, family).map(|row| row.map(|(_, state)| state));
    let [sapling, orchard, ironwood] = [state()?, state()?, state()?];
    cursor.finish("frontiers")?;
    zinder_store::ServedTreeState::from_stored_final_states(
        block,
        block_time_seconds,
        sapling,
        orchard,
        ironwood,
    )
    .map_err(|err| PostgresStoreError::corrupt(family, err.to_string()))
}

fn decode_optional_frontier(
    cursor: &mut ByteCursor<'_>,
    protocol: ShieldedProtocol,
    family: ArtifactFamily,
) -> Result<Option<CommitmentTreeFrontier>, PostgresStoreError> {
    read_optional_frontier(cursor, family)?
        .map(|(root, state)| {
            CommitmentTreeFrontier::from_canonical_final_state(protocol, root, state)
                .map_err(|err| PostgresStoreError::corrupt(family, err.to_string()))
        })
        .transpose()
}

fn read_optional_frontier(
    cursor: &mut ByteCursor<'_>,
    family: ArtifactFamily,
) -> Result<Option<(FinalNoteCommitmentRoot, Vec<u8>)>, PostgresStoreError> {
    match cursor.read_u8("frontier_present")? {
        0 => Ok(None),
        1 => {
            let root = FinalNoteCommitmentRoot::from_bytes(cursor.read_array32("final_root")?);
            let state = cursor.read_len_prefixed("final_state")?;
            Ok(Some((root, state)))
        }
        other => Err(PostgresStoreError::corrupt(
            family,
            format!("invalid frontier presence flag {other}"),
        )),
    }
}

pub(crate) fn encode_raw_tx_slices_bytes(slices: &[RawBlockTransactionSlice]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + slices.len() * 8);
    let count = u32::try_from(slices.len()).unwrap_or(u32::MAX);
    out.extend_from_slice(&count.to_be_bytes());
    for slice in slices {
        out.extend_from_slice(&slice.offset.to_be_bytes());
        out.extend_from_slice(&slice.len.to_be_bytes());
    }
    out
}

pub(crate) fn decode_raw_tx_slices_bytes(
    bytes: &[u8],
) -> Result<Vec<RawBlockTransactionSlice>, PostgresStoreError> {
    let mut cursor = ByteCursor::new(bytes, ArtifactFamily::BlockBlob);
    let count = usize::try_from(cursor.read_u32_be("tx_slice_count")?).map_err(|_| {
        PostgresStoreError::corrupt(ArtifactFamily::BlockBlob, "tx_slice_count overflows usize")
    })?;
    let mut out = Vec::with_capacity(count.min(65_536));
    for _ in 0..count {
        let offset = cursor.read_u32_be("tx_offset")?;
        let len = cursor.read_u32_be("tx_len")?;
        out.push(RawBlockTransactionSlice::new(offset, len));
    }
    cursor.finish("raw_tx_slices")?;
    Ok(out)
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct PersistedActivationRevision {
    pub(crate) admitted_height: u32,
    pub(crate) admitted_hash: [u8; 32],
    pub(crate) entries: Vec<PersistedActivationEntry>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct PersistedActivationEntry {
    pub(crate) branch_id: u32,
    pub(crate) name: String,
    pub(crate) activation_height: u32,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct PersistedActivationJournal {
    pub(crate) construction_fingerprint: [u8; 32],
    pub(crate) revisions: Vec<PersistedActivationRevision>,
}

impl PersistedActivationJournal {
    pub(crate) fn from_activations(
        construction_fingerprint: NetworkUpgradeActivationsFingerprint,
        admitted_tip: BlockId,
        activations: &NetworkUpgradeActivations,
    ) -> Self {
        Self {
            construction_fingerprint: construction_fingerprint.as_bytes(),
            revisions: vec![PersistedActivationRevision::from_activations(
                admitted_tip,
                activations,
            )],
        }
    }

    pub(crate) fn push_revision(
        &mut self,
        admitted_tip: BlockId,
        activations: &NetworkUpgradeActivations,
    ) {
        self.revisions
            .push(PersistedActivationRevision::from_activations(
                admitted_tip,
                activations,
            ));
    }

    pub(crate) fn to_schedule(
        &self,
        network: Network,
    ) -> Result<Option<CanonicalActivationSchedule>, PostgresStoreError> {
        let Some(first_rev) = self.revisions.first() else {
            return Ok(None);
        };
        let construction_fp = NetworkUpgradeActivationsFingerprint::from_bytes(
            zinder_core::NetworkUpgradeActivationsFingerprintVersion::V1,
            self.construction_fingerprint,
        );
        let mut schedule = CanonicalActivationSchedule::first_revision(
            first_rev.to_activations(network)?,
            construction_fp,
            first_rev.admitted_tip(),
        )
        .map_err(|err| PostgresStoreError::admission(err.to_string()))?;
        for rev in &self.revisions[1..] {
            schedule = schedule
                .next_revision(rev.admitted_tip(), rev.to_activations(network)?)
                .map_err(|err| PostgresStoreError::admission(err.to_string()))?;
        }
        Ok(Some(schedule))
    }
}

impl PersistedActivationRevision {
    fn from_activations(admitted_tip: BlockId, activations: &NetworkUpgradeActivations) -> Self {
        Self {
            admitted_height: admitted_tip.height.value(),
            admitted_hash: admitted_tip.hash.as_bytes(),
            entries: activations
                .activations()
                .iter()
                .map(|entry| PersistedActivationEntry {
                    branch_id: entry.branch_id.value(),
                    name: entry.name.clone(),
                    activation_height: entry.activation_height.value(),
                })
                .collect(),
        }
    }

    const fn admitted_tip(&self) -> BlockId {
        BlockId::new(
            BlockHeight::new(self.admitted_height),
            BlockHash::from_bytes(self.admitted_hash),
        )
    }

    fn to_activations(
        &self,
        network: Network,
    ) -> Result<NetworkUpgradeActivations, PostgresStoreError> {
        let activations: Vec<NetworkUpgradeActivation> = self
            .entries
            .iter()
            .map(|entry| NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(entry.branch_id),
                activation_height: BlockHeight::new(entry.activation_height),
                name: entry.name.clone(),
            })
            .collect();
        NetworkUpgradeActivations::new(network, activations)
            .map_err(|err| PostgresStoreError::admission(err.to_string()))
    }
}

#[derive(Deserialize, Serialize)]
pub(crate) struct PersistedChainEventRecord {
    pub(crate) event_kind: u8,
    pub(crate) visible_epoch_id: u64,
    pub(crate) visible_tip_height: u32,
    pub(crate) visible_tip_hash: [u8; 32],
    pub(crate) settled_tip_height: u32,
    pub(crate) settled_tip_hash: [u8; 32],
    pub(crate) created_at_ms: u64,
    pub(crate) sapling_tree_size: u32,
    pub(crate) orchard_tree_size: u32,
    pub(crate) ironwood_tree_size: u32,
    pub(crate) range_start: u32,
    pub(crate) range_end: u32,
    pub(crate) locator_entries: Vec<(u32, [u8; 32])>,
    pub(crate) reverted_epoch_id: Option<u64>,
    pub(crate) reverted_tip_height: Option<u32>,
    pub(crate) reverted_tip_hash: Option<[u8; 32]>,
    pub(crate) reverted_settled_height: Option<u32>,
    pub(crate) reverted_settled_hash: Option<[u8; 32]>,
    pub(crate) reverted_created_at_ms: Option<u64>,
    pub(crate) reverted_sapling_size: Option<u32>,
    pub(crate) reverted_orchard_size: Option<u32>,
    pub(crate) reverted_ironwood_size: Option<u32>,
    pub(crate) reverted_range_end: Option<u32>,
}

pub(crate) const EVENT_KIND_COMMITTED: u8 = 1;
pub(crate) const EVENT_KIND_REVERTED: u8 = 2;

pub(crate) struct ChainEventDecodeContext {
    pub(crate) network: Network,
    pub(crate) cursor_auth_key: [u8; 32],
    pub(crate) artifact_schema_version: ArtifactSchemaVersion,
}

impl PersistedChainEventRecord {
    pub(crate) fn encode_json(&self) -> Result<Vec<u8>, PostgresStoreError> {
        serde_json::to_vec(self).map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::BlockHeader, err.to_string())
        })
    }

    /// Decodes the Visible-family envelope, whose cursor carries the locator
    /// the writer recorded at the visible tip.
    pub(crate) fn to_visible_envelope(
        &self,
        event_sequence: u64,
        ctx: &ChainEventDecodeContext,
    ) -> Result<ChainEventEnvelope, PostgresStoreError> {
        let epoch = self.decode_visible_epoch(ctx.network, ctx.artifact_schema_version);
        let range = zinder_core::BlockHeightRange::inclusive(
            BlockHeight::new(self.range_start),
            BlockHeight::new(self.range_end),
        );
        let anchors: Vec<ChainEventCursorAnchor> = self
            .locator_entries
            .iter()
            .map(|&(height, hash)| ChainEventCursorAnchor {
                height: BlockHeight::new(height),
                hash: BlockHash::from_bytes(hash),
            })
            .collect();
        let locator = ChainEventLocator::new(anchors).map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::BlockHeader, err.to_string())
        })?;
        let cursor = StreamCursorTokenV1::chain_event(
            ctx.network,
            ChainEventStreamFamily::Visible,
            event_sequence,
            &locator,
            ctx.cursor_auth_key,
        )
        .map_err(|err| PostgresStoreError::corrupt(ArtifactFamily::BlockHeader, err.to_string()))?;
        let event = match self.event_kind {
            EVENT_KIND_COMMITTED => ChainEvent::ChainCommitted {
                committed: ChainEpochCommitted::new(epoch, range),
            },
            EVENT_KIND_REVERTED => ChainEvent::ChainReorged {
                reverted: self.decode_reverted_range(ctx.network, ctx.artifact_schema_version)?,
                committed: ChainEpochCommitted::new(epoch, range),
            },
            other => {
                return Err(PostgresStoreError::corrupt(
                    ArtifactFamily::BlockHeader,
                    format!("unknown chain event kind {other}"),
                ));
            }
        };
        Ok(ChainEventEnvelope::new(
            cursor,
            event_sequence,
            epoch,
            epoch.settled_tip_height,
            event,
        ))
    }

    /// Returns the Settled-family commit of this transition, or `None` when it
    /// left the settled tip at or below `previous_settled_tip`.
    ///
    /// The commit covers the blocks above `previous_settled_tip` through this
    /// transition's settled tip. The baseline, which has no previous epoch,
    /// covers its first stored block through its settled tip.
    pub(crate) fn settled_commit(
        &self,
        previous_settled_tip: Option<BlockHeight>,
        network: Network,
        artifact_schema_version: ArtifactSchemaVersion,
    ) -> Option<ChainEpochCommitted> {
        let start = match previous_settled_tip {
            Some(previous) => previous.next()?,
            None => BlockHeight::new(self.range_start),
        };
        let settled_tip = BlockHeight::new(self.settled_tip_height);
        (start <= settled_tip).then(|| {
            ChainEpochCommitted::new(
                self.decode_visible_epoch(network, artifact_schema_version),
                zinder_core::BlockHeightRange::inclusive(start, settled_tip),
            )
        })
    }

    /// Returns the epoch this transition made visible.
    pub(crate) fn chain_epoch(
        &self,
        network: Network,
        artifact_schema_version: ArtifactSchemaVersion,
    ) -> ChainEpoch {
        self.decode_visible_epoch(network, artifact_schema_version)
    }

    /// Returns the settled tip this transition published.
    pub(crate) fn settled_tip(&self) -> ChainEventCursorAnchor {
        ChainEventCursorAnchor {
            height: BlockHeight::new(self.settled_tip_height),
            hash: BlockHash::from_bytes(self.settled_tip_hash),
        }
    }

    fn decode_visible_epoch(
        &self,
        network: Network,
        artifact_schema_version: ArtifactSchemaVersion,
    ) -> ChainEpoch {
        ChainEpoch {
            id: ChainEpochId::new(self.visible_epoch_id),
            network,
            visible_tip_height: BlockHeight::new(self.visible_tip_height),
            visible_tip_hash: BlockHash::from_bytes(self.visible_tip_hash),
            settled_tip_height: BlockHeight::new(self.settled_tip_height),
            settled_tip_hash: BlockHash::from_bytes(self.settled_tip_hash),
            artifact_schema_version,
            tip_metadata: ChainTipMetadata::new(
                self.sapling_tree_size,
                self.orchard_tree_size,
                self.ironwood_tree_size,
            ),
            created_at: UnixTimestampMillis::new(self.created_at_ms),
        }
    }

    fn decode_reverted_range(
        &self,
        network: Network,
        artifact_schema_version: ArtifactSchemaVersion,
    ) -> Result<ChainRangeReverted, PostgresStoreError> {
        let chain_epoch = ChainEpoch {
            id: ChainEpochId::new(required_reverted(
                self.reverted_epoch_id,
                "reverted_epoch_id",
            )?),
            network,
            visible_tip_height: BlockHeight::new(required_reverted(
                self.reverted_tip_height,
                "reverted_tip_height",
            )?),
            visible_tip_hash: BlockHash::from_bytes(required_reverted(
                self.reverted_tip_hash,
                "reverted_tip_hash",
            )?),
            settled_tip_height: BlockHeight::new(required_reverted(
                self.reverted_settled_height,
                "reverted_settled_height",
            )?),
            settled_tip_hash: BlockHash::from_bytes(required_reverted(
                self.reverted_settled_hash,
                "reverted_settled_hash",
            )?),
            artifact_schema_version,
            tip_metadata: ChainTipMetadata::new(
                required_reverted(self.reverted_sapling_size, "reverted_sapling_size")?,
                required_reverted(self.reverted_orchard_size, "reverted_orchard_size")?,
                required_reverted(self.reverted_ironwood_size, "reverted_ironwood_size")?,
            ),
            created_at: UnixTimestampMillis::new(required_reverted(
                self.reverted_created_at_ms,
                "reverted_created_at_ms",
            )?),
        };
        let block_range = zinder_core::BlockHeightRange::inclusive(
            BlockHeight::new(self.range_start),
            BlockHeight::new(required_reverted(
                self.reverted_range_end,
                "reverted_range_end",
            )?),
        );
        Ok(ChainRangeReverted::new(chain_epoch, block_range))
    }
}

fn required_reverted<T>(field: Option<T>, name: &str) -> Result<T, PostgresStoreError> {
    field.ok_or_else(|| {
        PostgresStoreError::corrupt(
            ArtifactFamily::BlockHeader,
            format!("reorg chain event lacks {name}"),
        )
    })
}

#[derive(Deserialize, Serialize)]
pub(crate) struct PersistedDisplacedSummary {
    pub(crate) block_hash: [u8; 32],
    pub(crate) header_bytes: Vec<u8>,
    pub(crate) transaction_ids: Vec<[u8; 32]>,
    pub(crate) coinbase_outputs: Vec<PersistedCoinbaseOutput>,
    pub(crate) displacement_epoch_id: u64,
    pub(crate) displaced_at_ms: u64,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct PersistedCoinbaseOutput {
    output_index: u32,
    value_zat: u64,
    lock: PersistedCoinbaseLock,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum PersistedCoinbaseLock {
    Script {
        script_pub_key: Vec<u8>,
    },
    PostQuantum {
        format: u8,
        scheme: u8,
        commitment: [u8; 32],
    },
}

impl From<&TransparentOutputFact> for PersistedCoinbaseOutput {
    fn from(output: &TransparentOutputFact) -> Self {
        let lock = match &output.lock {
            TransparentLock::Script { script_pub_key, .. } => PersistedCoinbaseLock::Script {
                script_pub_key: script_pub_key.clone(),
            },
            TransparentLock::PostQuantum {
                format,
                scheme,
                commitment,
            } => PersistedCoinbaseLock::PostQuantum {
                format: *format,
                scheme: *scheme,
                commitment: *commitment,
            },
        };
        Self {
            output_index: output.output_index,
            value_zat: output.value_zat,
            lock,
        }
    }
}

pub(crate) fn decode_sequence_digest_parts(
    seq_ver_raw: i32,
    seq_cnt_raw: i64,
    seq_digest_raw: &[u8],
) -> Result<CanonicalBlockFactsSequenceDigest, PostgresStoreError> {
    let seq_ver_typed = match seq_ver_raw {
        1 => CanonicalBlockFactsSequenceDigestVersion::V1,
        other => {
            return Err(PostgresStoreError::corrupt(
                ArtifactFamily::BlockHeader,
                format!("unsupported sequence_digest_version {other}"),
            ));
        }
    };
    let seq_block_count = i64_to_u64(
        seq_cnt_raw,
        ArtifactFamily::BlockHeader,
        "sequence_block_count",
    )?;
    let seq_digest_bytes = slice_to_array32(
        seq_digest_raw,
        ArtifactFamily::BlockHeader,
        "sequence_digest",
    )?;
    Ok(
        CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
            seq_ver_typed,
            seq_block_count,
            seq_digest_bytes,
        ),
    )
}

pub(crate) fn expected_block_count_through(
    first_available: BlockHeight,
    tip: BlockHeight,
    field: &'static str,
) -> Result<u64, PostgresStoreError> {
    let Some(span) = tip.value().checked_sub(first_available.value()) else {
        return Err(PostgresStoreError::corrupt(
            ArtifactFamily::BlockHeader,
            format!(
                "{field} tip {} precedes first_available {}",
                tip.value(),
                first_available.value()
            ),
        ));
    };
    Ok(u64::from(span) + 1)
}

pub(crate) fn validate_admitted_sequence_digest_counts(
    first_available: BlockHeight,
    visible_tip: BlockHeight,
    visible_block_count: u64,
    sealed_tip_raw: i64,
    sealed_block_count: u64,
) -> Result<(), PostgresStoreError> {
    let expected_visible =
        expected_block_count_through(first_available, visible_tip, "visible_sequence_block_count")?;
    if visible_block_count != expected_visible {
        return Err(PostgresStoreError::corrupt(
            ArtifactFamily::BlockHeader,
            format!(
                "visible_sequence_block_count {visible_block_count} != expected {expected_visible} (first_available={}, visible_tip={})",
                first_available.value(),
                visible_tip.value()
            ),
        ));
    }
    let expected_sealed = if sealed_tip_raw == -1 {
        0
    } else {
        let sealed_tip = BlockHeight::new(i64_to_u32(
            sealed_tip_raw,
            ArtifactFamily::BlockHeader,
            "sealed_tip",
        )?);
        expected_block_count_through(first_available, sealed_tip, "sequence_block_count")?
    };
    if sealed_block_count != expected_sealed {
        return Err(PostgresStoreError::corrupt(
            ArtifactFamily::BlockHeader,
            format!(
                "sequence_block_count {sealed_block_count} != expected {expected_sealed} (first_available={}, sealed_tip={sealed_tip_raw})",
                first_available.value(),
            ),
        ));
    }
    if sealed_block_count > visible_block_count {
        return Err(PostgresStoreError::corrupt(
            ArtifactFamily::BlockHeader,
            format!(
                "sealed sequence_block_count {sealed_block_count} exceeds visible_sequence_block_count {visible_block_count}"
            ),
        ));
    }
    Ok(())
}

impl From<PersistedCoinbaseOutput> for TransparentOutputFact {
    fn from(output: PersistedCoinbaseOutput) -> Self {
        let PersistedCoinbaseOutput {
            output_index,
            value_zat,
            lock,
        } = output;
        match lock {
            PersistedCoinbaseLock::Script { script_pub_key } => {
                Self::script(output_index, value_zat, script_pub_key)
            }
            PersistedCoinbaseLock::PostQuantum {
                format,
                scheme,
                commitment,
            } => Self::post_quantum(output_index, value_zat, format, scheme, commitment),
        }
    }
}

pub(crate) type DisplacedFinalRootsTuple = (
    [u8; 32],
    Option<[u8; 32]>,
    Option<[u8; 32]>,
    Option<[u8; 32]>,
);

#[derive(Deserialize, Serialize)]
pub(crate) struct PersistedDisplacedDetail {
    pub(crate) canonical_replay_bytes: Vec<u8>,
    pub(crate) raw_block_bytes: Option<Vec<u8>>,
    pub(crate) final_roots: Option<DisplacedFinalRootsTuple>,
    pub(crate) displacement_epoch_id: u64,
    pub(crate) displaced_at_ms: u64,
}

pub(crate) fn decode_displaced_roots_tuple(
    height: BlockHeight,
    raw: Option<DisplacedFinalRootsTuple>,
) -> Option<BlockFinalNoteCommitmentRoots> {
    let (hash, sapling, orchard, ironwood) = raw?;
    Some(BlockFinalNoteCommitmentRoots::new(
        height,
        BlockHash::from_bytes(hash),
        sapling.map(FinalNoteCommitmentRoot::from_bytes),
        orchard.map(FinalNoteCommitmentRoot::from_bytes),
        ironwood.map(FinalNoteCommitmentRoot::from_bytes),
    ))
}

pub(crate) fn decode_canonical_replay_for_block(
    bytes: &[u8],
) -> Result<CanonicalBlockFacts, PostgresStoreError> {
    decode_canonical_block_replay(bytes)
        .map(zinder_canonical_facts::ValidatedCanonicalBlockReplay::into_facts)
        .map_err(|err| PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    const REVERTED_FIELDS: [&str; 10] = [
        "reverted_epoch_id",
        "reverted_tip_height",
        "reverted_tip_hash",
        "reverted_settled_height",
        "reverted_settled_hash",
        "reverted_created_at_ms",
        "reverted_sapling_size",
        "reverted_orchard_size",
        "reverted_ironwood_size",
        "reverted_range_end",
    ];

    fn decode_context() -> ChainEventDecodeContext {
        ChainEventDecodeContext {
            network: Network::ZcashRegtest,
            cursor_auth_key: [0x42; 32],
            artifact_schema_version: ArtifactSchemaVersion::new(1),
        }
    }

    fn chain_event_record(event_kind: u8) -> PersistedChainEventRecord {
        let reorged = event_kind == EVENT_KIND_REVERTED;
        PersistedChainEventRecord {
            event_kind,
            visible_epoch_id: 8,
            visible_tip_height: 12,
            visible_tip_hash: [0x12; 32],
            settled_tip_height: 2,
            settled_tip_hash: [0x02; 32],
            created_at_ms: 2_000,
            sapling_tree_size: 20,
            orchard_tree_size: 21,
            ironwood_tree_size: 22,
            range_start: 10,
            range_end: 12,
            locator_entries: vec![(12, [0x12; 32])],
            reverted_epoch_id: reorged.then_some(7),
            reverted_tip_height: reorged.then_some(11),
            reverted_tip_hash: reorged.then_some([0x11; 32]),
            reverted_settled_height: reorged.then_some(1),
            reverted_settled_hash: reorged.then_some([0x01; 32]),
            reverted_created_at_ms: reorged.then_some(1_000),
            reverted_sapling_size: reorged.then_some(10),
            reverted_orchard_size: reorged.then_some(11),
            reverted_ironwood_size: reorged.then_some(12),
            reverted_range_end: reorged.then_some(11),
        }
    }

    fn test_failure(reason: impl Into<String>) -> PostgresStoreError {
        PostgresStoreError::corrupt(ArtifactFamily::BlockHeader, reason)
    }

    fn stored_record(event_kind: u8) -> Result<serde_json::Value, PostgresStoreError> {
        serde_json::to_value(chain_event_record(event_kind))
            .map_err(|err| test_failure(err.to_string()))
    }

    fn decode_stored(stored: &serde_json::Value) -> Result<ChainEventEnvelope, PostgresStoreError> {
        let record = PersistedChainEventRecord::deserialize(stored)
            .map_err(|err| test_failure(err.to_string()))?;
        record.to_visible_envelope(5, &decode_context())
    }

    #[test]
    fn reorg_event_lacking_a_reverted_field_is_refused() -> Result<(), PostgresStoreError> {
        for field in REVERTED_FIELDS {
            for stored_as_null in [false, true] {
                let mut stored = stored_record(EVENT_KIND_REVERTED)?;
                let fields = stored
                    .as_object_mut()
                    .ok_or_else(|| test_failure("chain event record is not a JSON object"))?;
                if stored_as_null {
                    fields.insert(field.to_owned(), serde_json::Value::Null);
                } else {
                    fields.remove(field);
                }

                let decoded = decode_stored(&stored);

                assert!(
                    matches!(
                        &decoded,
                        Err(PostgresStoreError::ArtifactCorrupt { reason, .. })
                            if reason == &format!("reorg chain event lacks {field}")
                    ),
                    "reorg event without {field} (stored as null: {stored_as_null}) decoded"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn complete_reorg_event_decodes_its_reverted_epoch() -> Result<(), PostgresStoreError> {
        let envelope = decode_stored(&stored_record(EVENT_KIND_REVERTED)?)?;

        let ChainEvent::ChainReorged {
            reverted,
            committed,
        } = envelope.event
        else {
            return Err(test_failure("reorg record did not decode as a reorg event"));
        };
        assert_eq!(reverted.chain_epoch.id, ChainEpochId::new(7));
        assert_eq!(
            reverted.chain_epoch.visible_tip_height,
            BlockHeight::new(11)
        );
        assert_eq!(
            reverted.chain_epoch.visible_tip_hash,
            BlockHash::from_bytes([0x11; 32])
        );
        assert_eq!(reverted.chain_epoch.settled_tip_height, BlockHeight::new(1));
        assert_eq!(
            reverted.chain_epoch.settled_tip_hash,
            BlockHash::from_bytes([0x01; 32])
        );
        assert_eq!(
            reverted.chain_epoch.created_at,
            UnixTimestampMillis::new(1_000)
        );
        assert_eq!(
            reverted.chain_epoch.tip_metadata,
            ChainTipMetadata::new(10, 11, 12)
        );
        assert_eq!(
            reverted.block_range,
            zinder_core::BlockHeightRange::inclusive(BlockHeight::new(10), BlockHeight::new(11))
        );
        assert_eq!(committed.chain_epoch.id, ChainEpochId::new(8));
        Ok(())
    }

    #[test]
    fn committed_event_decodes_without_reverted_fields() -> Result<(), PostgresStoreError> {
        let envelope = decode_stored(&stored_record(EVENT_KIND_COMMITTED)?)?;

        assert!(matches!(envelope.event, ChainEvent::ChainCommitted { .. }));
        assert_eq!(envelope.chain_epoch.id, ChainEpochId::new(8));
        Ok(())
    }

    #[test]
    fn settled_commit_covers_the_blocks_above_the_previous_settled_tip()
    -> Result<(), PostgresStoreError> {
        let record = chain_event_record(EVENT_KIND_COMMITTED);
        let commit = |previous: Option<u32>| {
            record.settled_commit(
                previous.map(BlockHeight::new),
                Network::ZcashRegtest,
                ArtifactSchemaVersion::new(1),
            )
        };
        let range = |start, end| {
            zinder_core::BlockHeightRange::inclusive(BlockHeight::new(start), BlockHeight::new(end))
        };

        let advanced = commit(Some(0))
            .ok_or_else(|| test_failure("a settlement advance must commit its range"))?;
        assert_eq!(advanced.chain_epoch.id, ChainEpochId::new(8));
        assert_eq!(advanced.block_range, range(1, 2));
        let baseline = chain_event_record(EVENT_KIND_COMMITTED);
        let mut baseline = baseline;
        baseline.range_start = 1;
        assert_eq!(
            baseline
                .settled_commit(None, Network::ZcashRegtest, ArtifactSchemaVersion::new(1))
                .map(|commit| commit.block_range),
            Some(range(1, 2))
        );
        for held in [2, 3] {
            assert!(
                commit(Some(held)).is_none(),
                "a settled tip held at {held} must commit nothing"
            );
        }
        Ok(())
    }

    fn v7_replay_parity_fixture(height: BlockHeight) -> CanonicalBlockFacts {
        use zinder_canonical_facts::{CanonicalTransactionFacts, SerializedBytesDigest};
        use zinder_core::{
            BlockHeaderArtifact, ConsensusBranchId, LockTime, LockboxDeposit, PrivacyShape,
            TransactionComponentCounts, TransactionId, TransactionIntrinsicValueBalances,
            TransactionPublicFacts, TransactionVersion, TransparentInputFact, TransparentOutPoint,
            TransparentOutputFact,
        };

        let counts = TransactionComponentCounts {
            transparent_input_count: 2,
            transparent_output_count: 1,
            transparent_legacy_input_size_bytes: 179,
            transparent_pq_input_size_bytes: 1_506,
            transparent_output_size_bytes: 42,
            ..TransactionComponentCounts::EMPTY
        };
        let tx = CanonicalTransactionFacts {
            public_facts: TransactionPublicFacts {
                transaction_id: TransactionId::from_bytes([0x44; 32]),
                auth_digest: Some(zinder_core::AuthDigest::from_bytes([0x55; 32])),
                wtxid: Some(zinder_core::Wtxid::from_bytes([0x66; 64])),
                version: TransactionVersion::V7,
                consensus_branch_id: Some(ConsensusBranchId::new(0x42E1_3092)),
                lock_time: LockTime::Unlocked,
                expiry_height: None,
                size_bytes: 1_750,
                counts,
                orchard_value_balance_zat: None,
                orchard_anchor: None,
                ironwood_value_balance_zat: None,
                privacy_shape: PrivacyShape::TransparentOnly,
                is_coinbase: false,
                unsupported_sections: Vec::new(),
                explicit_fee_zat: Some(4_000),
                zip233_amount_zat: Some(100),
            },
            serialized_bytes_digest: SerializedBytesDigest::from_bytes([0x77; 32]),
            intrinsic_value_balances: TransactionIntrinsicValueBalances::new(0, 0, 0, 0),
            transparent_inputs: vec![TransparentInputFact::new(
                0,
                TransparentOutPoint::new(TransactionId::from_bytes([0x12; 32]), 0),
            )],
            post_quantum_inputs: vec![TransparentInputFact::new(
                0,
                TransparentOutPoint::new(TransactionId::from_bytes([0x13; 32]), 1),
            )],
            transparent_outputs: vec![TransparentOutputFact::post_quantum(
                0, 9_000, 0, 1, [0x88; 32],
            )],
            lockbox_deposits: vec![LockboxDeposit::new(0, 500)],
        };
        CanonicalBlockFacts {
            block_header: BlockHeaderArtifact::new(
                height,
                BlockHash::from_bytes([0x02; 32]),
                BlockHash::from_bytes([0x01; 32]),
                [0xAA; 32],
                [0xBB; 32],
                1_750_000_000,
                0x1d00_ffff,
                [0xCC; 32],
                4,
                2_000,
            ),
            serialized_bytes_digest: SerializedBytesDigest::from_bytes([0xDD; 32]),
            transactions: vec![tx],
        }
    }

    #[test]
    fn canonical_replay_v5_postgres_decode_preserves_disjoint_input_sizes()
    -> Result<(), PostgresStoreError> {
        use zinder_canonical_facts::{
            CanonicalBlockFactsDigestVersion, CanonicalBlockReplayFormatVersion,
            encode_canonical_block_replay,
        };
        use zinder_core::{
            ActionCountingRule, ConsensusBranchId, NetworkUpgradeActivation,
            NetworkUpgradeActivations, ZIP317_REVISION_3_UPGRADE_NAME,
        };

        let height = BlockHeight::new(115);
        let facts = v7_replay_parity_fixture(height);
        let envelope = encode_canonical_block_replay(
            &facts,
            CanonicalBlockReplayFormatVersion::V1,
            CanonicalBlockFactsDigestVersion::V1,
        )
        .map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
        })?;
        let pg_decoded = decode_canonical_replay_for_block(envelope.as_bytes())?;
        assert_eq!(pg_decoded, facts);

        let activations = NetworkUpgradeActivations::new(
            Network::ZcashRegtest,
            vec![NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(0x42E1_3092),
                activation_height: BlockHeight::new(110),
                name: ZIP317_REVISION_3_UPGRADE_NAME.to_owned(),
            }],
        )
        .map_err(|err| {
            PostgresStoreError::corrupt(ArtifactFamily::CompactBlock, err.to_string())
        })?;
        let tx_facts = &pg_decoded.transactions[0];
        assert_eq!(
            tx_facts
                .public_facts
                .zip317_logical_actions(&activations, height),
            Some(4)
        );
        assert_eq!(
            tx_facts
                .public_facts
                .counts
                .logical_actions(ActionCountingRule::Revision3),
            Some(4)
        );
        assert_eq!(tx_facts.fee_facts(), facts.transactions[0].fee_facts());
        Ok(())
    }
}
