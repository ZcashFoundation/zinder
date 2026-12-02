//! Opaque, versioned resume token for an ascending compact-block sync.

use sha2::{Digest as _, Sha256};
use zinder_core::{BlockHash, BlockHeight, BlockId, Network};

use crate::IndexerError;

/// Token layout version this SDK writes and accepts.
const TOKEN_VERSION: u8 = 1;
/// Locator levels.
///
/// Level `k` keeps the two highest applied heights that are multiples of
/// `2^k`. The higher of the two is always a height of the level below, so
/// each level adds one block and the locator records at most 32.
const LOCATOR_LEVELS: u32 = 31;
/// Most applied blocks one checkpoint records, including the last one.
const LOCATOR_MAX_ENTRIES: usize = LOCATOR_LEVELS as usize + 1;
const HEIGHT_LEN: usize = 4;
const HASH_LEN: usize = 32;
const BLOCK_ID_LEN: usize = HEIGHT_LEN + HASH_LEN;
const CHECKSUM_LEN: usize = 32;
/// Version, network, range start, settled tip, flags, and locator count.
const HEADER_LEN: usize = 1 + 4 + HEIGHT_LEN + BLOCK_ID_LEN + 1 + 1;
const RANGE_PARENT_FLAG: u8 = 0x01;
const CHECKSUM_DOMAIN: &[u8] = b"zinder-client/compact-block-sync-checkpoint";

/// Durable position of an ascending compact-block sync.
///
/// The checkpoint is an opaque token. Persist [`Self::to_bytes`] verbatim in
/// the wallet transaction that applies a block or rolls the wallet back to
/// this checkpoint, and restore it with [`Self::from_bytes`]. The token
/// records the network, the sync's first height, the settlement anchor, the
/// block before the range, and a bounded locator of applied block hashes at
/// exponentially spaced heights. After a reorg, even one found after a process
/// restart, the SDK uses the locator to rewind to the highest applied block
/// that is still canonical instead of the settlement anchor.
///
/// Every token starts with a version byte. This SDK writes version 1 and
/// rejects any other version, a truncated or corrupt token, and a token whose
/// locator does not follow the layout, before it reads from the network.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct CompactBlockSyncCheckpoint {
    network: Network,
    range_start: BlockHeight,
    settled_tip: BlockId,
    range_parent: Option<BlockId>,
    /// Last applied block.
    block: BlockId,
    /// Earlier applied blocks at locator heights of `block`, highest first.
    ancestors: Vec<BlockId>,
}

/// Fields of a checkpoint saved by `zinder-client` 0.31 or 0.32, when
/// [`CompactBlockSyncCheckpoint`] was a struct with public fields.
///
/// Use it only to migrate stored progress with
/// [`CompactBlockSyncCheckpoint::from_legacy_parts`], then persist the token
/// [`CompactBlockSyncCheckpoint::to_bytes`] returns.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct LegacyCompactBlockSyncCheckpoint {
    /// First requested height.
    pub range_start: BlockHeight,
    /// Last compact block applied by the wallet.
    pub block: BlockId,
    /// Settlement cutoff saved with the block.
    pub settled_tip: BlockId,
    /// Identity of the applied block's parent, when saved.
    pub previous_block: Option<BlockId>,
    /// Identity of the block immediately before the range, when saved.
    pub range_parent: Option<BlockId>,
}

impl CompactBlockSyncCheckpoint {
    /// Largest encoded token, in bytes, so a wallet can size its storage.
    pub const MAX_ENCODED_LEN: usize =
        HEADER_LEN + HASH_LEN + LOCATOR_MAX_ENTRIES * BLOCK_ID_LEN + CHECKSUM_LEN;

    /// Network the sync reads.
    #[must_use]
    pub const fn network(&self) -> Network {
        self.network
    }

    /// First requested height. Pass this same start height on every resume.
    #[must_use]
    pub const fn range_start(&self) -> BlockHeight {
        self.range_start
    }

    /// Last compact block applied by the wallet.
    #[must_use]
    pub const fn block(&self) -> BlockId {
        self.block
    }

    /// Settlement cutoff of the epoch that delivered or verified this
    /// position. It can include heights the wallet has not read.
    #[must_use]
    pub const fn settled_tip(&self) -> BlockId {
        self.settled_tip
    }

    /// Builds a version-1 token from a checkpoint saved by an SDK release
    /// whose checkpoint had public fields.
    ///
    /// The token records the saved block and, when it is that block's parent,
    /// `previous_block`. After a deeper reorg it rewinds to the settled anchor
    /// or the block before the range, as those releases did. Each block the
    /// sync delivers afterwards extends the locator, so later reorgs rewind
    /// to the fork point. A `previous_block` or `range_parent` at a height
    /// those releases would not have verified is dropped, as they ignored it.
    ///
    /// # Errors
    ///
    /// Returns [`IndexerError::InvalidRequest`] when `block` is more than one
    /// height below `range_start`, which no release could resume either.
    pub fn from_legacy_parts(
        network: Network,
        legacy: LegacyCompactBlockSyncCheckpoint,
    ) -> Result<Self, IndexerError> {
        let floor = legacy.range_start.value().saturating_sub(1);
        let checkpoint = Self {
            network,
            range_start: legacy.range_start,
            settled_tip: legacy.settled_tip,
            range_parent: legacy
                .range_parent
                .filter(|parent| parent.height.next() == Some(legacy.range_start)),
            block: legacy.block,
            ancestors: legacy
                .previous_block
                .filter(|parent| {
                    parent.height.next() == Some(legacy.block.height)
                        && parent.height.value() >= floor
                })
                .into_iter()
                .collect(),
        };
        checkpoint.validate()?;
        Ok(checkpoint)
    }

    /// Encodes the checkpoint as its versioned token bytes.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut token = Vec::with_capacity(Self::MAX_ENCODED_LEN);
        token.push(TOKEN_VERSION);
        token.extend_from_slice(&self.network.id().to_be_bytes());
        token.extend_from_slice(&self.range_start.value().to_be_bytes());
        push_block_id(&mut token, self.settled_tip);
        token.push(if self.range_parent.is_some() {
            RANGE_PARENT_FLAG
        } else {
            0
        });
        if let Some(parent) = self.range_parent {
            token.extend_from_slice(&parent.hash.as_bytes());
        }
        // The locator holds at most `LOCATOR_MAX_ENTRIES` (32) blocks.
        token.push(u8::try_from(1 + self.ancestors.len()).unwrap_or(u8::MAX));
        push_block_id(&mut token, self.block);
        for ancestor in &self.ancestors {
            push_block_id(&mut token, *ancestor);
        }
        let checksum = token_checksum(&token);
        token.extend_from_slice(&checksum);
        token
    }

    /// Decodes a token returned by [`Self::to_bytes`].
    ///
    /// # Errors
    ///
    /// Returns [`IndexerError::InvalidRequest`] when the token is truncated,
    /// longer than [`Self::MAX_ENCODED_LEN`], fails its checksum, names an
    /// unsupported version or unknown network, or breaks the locator layout.
    /// A rejected token reads nothing from the network, so keep the wallet
    /// state unchanged and restore a trusted token or starting state.
    pub fn from_bytes(token: &[u8]) -> Result<Self, IndexerError> {
        let Some(&version) = token.first() else {
            return Err(invalid_token("is empty"));
        };
        if version != TOKEN_VERSION {
            return Err(invalid_token(format!(
                "has unsupported version {version}; this SDK reads version {TOKEN_VERSION}"
            )));
        }
        if token.len() > Self::MAX_ENCODED_LEN {
            return Err(invalid_token("is longer than its layout allows"));
        }
        let Some(body_len) = token.len().checked_sub(CHECKSUM_LEN) else {
            return Err(invalid_token("is truncated"));
        };
        let (body, checksum) = token.split_at(body_len);
        if token_checksum(body).as_slice() != checksum {
            return Err(invalid_token("failed its checksum"));
        }
        let checkpoint = TokenReader { body, offset: 1 }.read_checkpoint()?;
        checkpoint.validate()?;
        Ok(checkpoint)
    }

    fn validate(&self) -> Result<(), IndexerError> {
        let floor = self.range_start.value().saturating_sub(1);
        let mut previous = self.block.height.value();
        if previous < floor {
            return Err(invalid_token("records a block below its range"));
        }
        for ancestor in &self.ancestors {
            let height = ancestor.height.value();
            if height < floor
                || height >= previous
                || !is_locator_height(self.block.height, ancestor.height)
            {
                return Err(invalid_token("has a locator outside its layout"));
            }
            previous = height;
        }
        Ok(())
    }
}

/// Constructors the remote sync uses as it delivers and rewinds blocks.
#[cfg(feature = "remote")]
impl CompactBlockSyncCheckpoint {
    /// Checkpoint after the wallet applies `block`, the first block of a
    /// sync that has no saved checkpoint.
    pub(crate) fn first(
        network: Network,
        range_start: BlockHeight,
        block: BlockId,
        parent: Option<BlockId>,
        settled_tip: BlockId,
    ) -> Self {
        Self {
            network,
            range_start,
            settled_tip,
            range_parent: parent.filter(|_| block.height == range_start),
            block,
            ancestors: Vec::new(),
        }
    }

    /// Checkpoint after the wallet applies `block` on top of the block this
    /// checkpoint records. `parent` is the parent `block` names.
    pub(crate) fn advanced(
        &self,
        block: BlockId,
        parent: Option<BlockId>,
        settled_tip: BlockId,
    ) -> Self {
        let range_parent = if block.height == self.range_start {
            parent
        } else {
            self.range_parent
        };
        let applied = std::iter::once(self.block).chain(self.ancestors.iter().copied());
        Self {
            network: self.network,
            range_start: self.range_start,
            settled_tip,
            range_parent,
            block,
            ancestors: locator_below(block, applied),
        }
    }

    /// Checkpoint after the wallet rolls back to `block`, a verified
    /// canonical block at or below the last applied one.
    pub(crate) fn rewound_to(&self, block: BlockId, settled_tip: BlockId) -> Self {
        Self {
            network: self.network,
            range_start: self.range_start,
            settled_tip,
            range_parent: self.range_parent,
            block,
            ancestors: locator_below(block, self.ancestors.iter().copied()),
        }
    }

    /// Applied blocks below the last applied one, highest first.
    pub(crate) fn applied_ancestors(&self) -> &[BlockId] {
        &self.ancestors
    }

    /// Identity of the block immediately before the range, when known.
    pub(crate) const fn range_parent(&self) -> Option<BlockId> {
        self.range_parent
    }
}

/// Reports whether the locator of an applied block at `tip` records `height`.
///
/// For each level `k` below [`LOCATOR_LEVELS`], the locator keeps the highest
/// multiple of `2^k` at or below `tip` and the multiple before it. These
/// heights stay fixed as the tip advances, so the locator of a new block is
/// the new block plus the previous locator's entries that remain locator
/// heights. The spacing doubles going back: when the sync applied every
/// block since the range start or the last rewind, a reorg that displaces `d`
/// applied blocks leaves the block level `k` records, with
/// `2^(k-1) < d <= 2^k`, at or below the fork point and fewer than `3 * d`
/// blocks under it.
fn is_locator_height(tip: BlockHeight, height: BlockHeight) -> bool {
    let (tip, height) = (tip.value(), height.value());
    (0..LOCATOR_LEVELS).any(|level| {
        let highest = (tip >> level) << level;
        height == highest || highest.checked_sub(1 << level) == Some(height)
    })
}

/// Applied blocks from `applied` that stay in the locator of `block`, highest first.
#[cfg(feature = "remote")]
fn locator_below(block: BlockId, applied: impl Iterator<Item = BlockId>) -> Vec<BlockId> {
    applied
        .filter(|ancestor| {
            ancestor.height < block.height && is_locator_height(block.height, ancestor.height)
        })
        .collect()
}

fn push_block_id(token: &mut Vec<u8>, block: BlockId) {
    token.extend_from_slice(&block.height.value().to_be_bytes());
    token.extend_from_slice(&block.hash.as_bytes());
}

fn token_checksum(body: &[u8]) -> [u8; CHECKSUM_LEN] {
    Sha256::new()
        .chain_update(CHECKSUM_DOMAIN)
        .chain_update(body)
        .finalize()
        .into()
}

fn invalid_token(reason: impl std::fmt::Display) -> IndexerError {
    IndexerError::InvalidRequest {
        reason: format!("compact-block sync checkpoint {reason}"),
    }
}

/// Cursor over a checksummed token body.
struct TokenReader<'token> {
    body: &'token [u8],
    offset: usize,
}

impl TokenReader<'_> {
    fn read_checkpoint(mut self) -> Result<CompactBlockSyncCheckpoint, IndexerError> {
        let network_id = u32::from_be_bytes(self.take()?);
        let network = Network::from_id(network_id)
            .ok_or_else(|| invalid_token(format!("names unknown network {network_id}")))?;
        let range_start = BlockHeight::new(u32::from_be_bytes(self.take()?));
        let settled_tip = self.block_id()?;
        let [flags] = self.take()?;
        if flags & !RANGE_PARENT_FLAG != 0 {
            return Err(invalid_token("sets unknown flags"));
        }
        let range_parent = if flags & RANGE_PARENT_FLAG == 0 {
            None
        } else {
            let height = range_start
                .value()
                .checked_sub(1)
                .ok_or_else(|| invalid_token("records a parent for a range starting at genesis"))?;
            Some(BlockId::new(
                BlockHeight::new(height),
                BlockHash::from_bytes(self.take()?),
            ))
        };
        let [count] = self.take()?;
        let count = usize::from(count);
        if count == 0 || count > LOCATOR_MAX_ENTRIES {
            return Err(invalid_token("has a locator outside its bound"));
        }
        let block = self.block_id()?;
        let ancestors = (1..count)
            .map(|_| self.block_id())
            .collect::<Result<Vec<_>, _>>()?;
        if self.offset != self.body.len() {
            return Err(invalid_token("has trailing bytes"));
        }
        Ok(CompactBlockSyncCheckpoint {
            network,
            range_start,
            settled_tip,
            range_parent,
            block,
            ancestors,
        })
    }

    fn block_id(&mut self) -> Result<BlockId, IndexerError> {
        let height = BlockHeight::new(u32::from_be_bytes(self.take()?));
        Ok(BlockId::new(height, BlockHash::from_bytes(self.take()?)))
    }

    fn take<const LEN: usize>(&mut self) -> Result<[u8; LEN], IndexerError> {
        let end = self
            .offset
            .checked_add(LEN)
            .ok_or_else(|| invalid_token("is truncated"))?;
        let bytes = self
            .body
            .get(self.offset..end)
            .and_then(|bytes| <[u8; LEN]>::try_from(bytes).ok())
            .ok_or_else(|| invalid_token("is truncated"))?;
        self.offset = end;
        Ok(bytes)
    }
}

#[cfg(all(test, feature = "remote"))]
mod tests {
    use zinder_core::{BlockHash, BlockHeight, BlockId, Network};

    use super::{
        CHECKSUM_LEN, CompactBlockSyncCheckpoint, LOCATOR_MAX_ENTRIES,
        LegacyCompactBlockSyncCheckpoint, token_checksum,
    };
    use crate::IndexerError;

    /// Regtest sync of heights 10 through 12 with settlement at height 5.
    const REGTEST_VECTOR: &str = concat!(
        // version, network 3 (Regtest), range start 10
        "01000000030000000a",
        // settled tip: height 5, hash 0x55
        "0000000555555555555555555555555555555555555555555555555555555555",
        "55555555",
        // flags: range parent present; parent hash at height 9
        "0109090909090909090909090909090909090909090909090909090909090909",
        "09",
        // 3 locator entries: heights 12, 11, 10
        "030000000c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c",
        "0c0c0c0c0c",
        "0000000b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b",
        "0b0b0b0b",
        "0000000a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a",
        "0a0a0a0a",
        // SHA-256 checksum
        "6d86a51a23ea96d284d833b462575fb10df783a379cec914ba2b06f504d5ddd4",
    );
    /// Mainnet sync from genesis whose only applied block is height 0.
    const GENESIS_VECTOR: &str = concat!(
        // version, network 1 (Mainnet), range start 0
        "010000000100000000",
        // settled tip: height 5, hash 0x55
        "0000000555555555555555555555555555555555555555555555555555555555",
        "55555555",
        // flags: no range parent; 1 locator entry: height 0
        "0001000000000000000000000000000000000000000000000000000000000000",
        "000000000000",
        // SHA-256 checksum
        "7d452391cd3978b91ce953eb05a53161a1ab9541c74408a38c24c42f2511f9c7",
    );

    fn block(height: u32, byte: u8) -> BlockId {
        BlockId::new(BlockHeight::new(height), BlockHash::from_bytes([byte; 32]))
    }

    /// Applies `heights` in order, each block's hash byte equal to its height.
    fn sync(
        network: Network,
        range_start: u32,
        heights: std::ops::RangeInclusive<u32>,
    ) -> Option<CompactBlockSyncCheckpoint> {
        let settled_tip = block(5, 0x55);
        heights.fold(None, |saved, height| {
            let byte = u8::try_from(height % 251).unwrap_or_default();
            let parent = height
                .checked_sub(1)
                .map(|parent| block(parent, u8::try_from(parent % 251).unwrap_or_default()));
            let applied = block(height, byte);
            Some(saved.map_or_else(
                || {
                    CompactBlockSyncCheckpoint::first(
                        network,
                        BlockHeight::new(range_start),
                        applied,
                        parent,
                        settled_tip,
                    )
                },
                |saved: CompactBlockSyncCheckpoint| saved.advanced(applied, parent, settled_tip),
            ))
        })
    }

    fn regtest_checkpoint() -> Result<CompactBlockSyncCheckpoint, IndexerError> {
        sync(Network::ZcashRegtest, 10, 10..=12)
            .ok_or_else(|| IndexerError::invalid_request("fixture applied no block"))
    }

    fn decode_hex(token: &str) -> Result<Vec<u8>, IndexerError> {
        hex::decode(token).map_err(|error| IndexerError::invalid_request(error.to_string()))
    }

    /// Replaces a token's checksum so a test reaches the layout checks.
    fn reseal(mut token: Vec<u8>) -> Vec<u8> {
        token.truncate(token.len().saturating_sub(CHECKSUM_LEN));
        let checksum = token_checksum(&token);
        token.extend_from_slice(&checksum);
        token
    }

    fn rejection(token: &[u8]) -> String {
        match CompactBlockSyncCheckpoint::from_bytes(token) {
            Err(IndexerError::InvalidRequest { reason }) => reason,
            other => format!("unexpected decode outcome {other:?}"),
        }
    }

    #[test]
    fn golden_vectors_round_trip() -> Result<(), IndexerError> {
        let regtest = regtest_checkpoint()?;
        assert_eq!(hex::encode(regtest.to_bytes()), REGTEST_VECTOR);
        assert_eq!(
            CompactBlockSyncCheckpoint::from_bytes(&decode_hex(REGTEST_VECTOR)?)?,
            regtest
        );
        assert_eq!(regtest.network(), Network::ZcashRegtest);
        assert_eq!(regtest.range_start(), BlockHeight::new(10));
        assert_eq!(regtest.block(), block(12, 12));
        assert_eq!(regtest.settled_tip(), block(5, 0x55));
        assert_eq!(regtest.applied_ancestors(), [block(11, 11), block(10, 10)]);
        assert_eq!(regtest.range_parent(), Some(block(9, 9)));

        let genesis = sync(Network::ZcashMainnet, 0, 0..=0)
            .ok_or_else(|| IndexerError::invalid_request("fixture applied no block"))?;
        assert_eq!(hex::encode(genesis.to_bytes()), GENESIS_VECTOR);
        assert_eq!(
            CompactBlockSyncCheckpoint::from_bytes(&decode_hex(GENESIS_VECTOR)?)?,
            genesis
        );
        assert_eq!(genesis.range_parent(), None);
        Ok(())
    }

    #[test]
    fn rejects_an_unknown_version() -> Result<(), IndexerError> {
        for version in [0, 2, u8::MAX] {
            let mut token = decode_hex(REGTEST_VECTOR)?;
            if let Some(first) = token.first_mut() {
                *first = version;
            }
            assert_eq!(
                rejection(&reseal(token)),
                format!(
                    "compact-block sync checkpoint has unsupported version {version}; this SDK reads version 1"
                )
            );
        }
        Ok(())
    }

    #[test]
    fn rejects_corrupt_and_truncated_tokens() -> Result<(), IndexerError> {
        let token = decode_hex(REGTEST_VECTOR)?;
        let reason = |token: &[u8]| rejection(token);
        assert_eq!(reason(&[]), "compact-block sync checkpoint is empty");
        assert_eq!(reason(&[1]), "compact-block sync checkpoint is truncated");
        for index in 1..token.len() {
            let mut corrupt = token.clone();
            if let Some(byte) = corrupt.get_mut(index) {
                *byte ^= 0x01;
            }
            assert_eq!(
                reason(&corrupt),
                "compact-block sync checkpoint failed its checksum",
                "flipped byte {index}"
            );
        }
        let truncated = token.get(..token.len() - 1).unwrap_or_default();
        assert_eq!(
            reason(truncated),
            "compact-block sync checkpoint failed its checksum"
        );
        let mut oversized = token;
        oversized.resize(CompactBlockSyncCheckpoint::MAX_ENCODED_LEN + 1, 0);
        assert_eq!(
            reason(&oversized),
            "compact-block sync checkpoint is longer than its layout allows"
        );
        Ok(())
    }

    #[test]
    fn rejects_a_sealed_token_that_breaks_the_layout() -> Result<(), IndexerError> {
        let golden = decode_hex(REGTEST_VECTOR)?;
        let edit = |offset: usize, replacement: &[u8]| {
            let mut token = golden.clone();
            if let Some(bytes) = token.get_mut(offset..offset + replacement.len()) {
                bytes.copy_from_slice(replacement);
            }
            rejection(&reseal(token))
        };
        // Header: version (0), network (1..5), range start (5..9), settled tip
        // (9..45), flags (45), range parent hash (46..78), count (78), then
        // 36-byte locator entries from offset 79.
        assert_eq!(
            edit(1, &99_u32.to_be_bytes()),
            "compact-block sync checkpoint names unknown network 99"
        );
        assert_eq!(
            edit(45, &[0x03]),
            "compact-block sync checkpoint sets unknown flags"
        );
        assert_eq!(
            edit(78, &[0]),
            "compact-block sync checkpoint has a locator outside its bound"
        );
        assert_eq!(edit(78, &[4]), "compact-block sync checkpoint is truncated");
        assert_eq!(
            edit(78, &[2]),
            "compact-block sync checkpoint has trailing bytes"
        );
        // Ancestor at height 10 rewritten to 9, which is not a locator height of 12.
        assert_eq!(
            edit(79 + 2 * 36, &9_u32.to_be_bytes()),
            "compact-block sync checkpoint has a locator outside its layout"
        );
        // Range start 12 puts the recorded ancestors below the range.
        assert_eq!(
            edit(5, &12_u32.to_be_bytes()),
            "compact-block sync checkpoint has a locator outside its layout"
        );
        // Ancestors out of order.
        assert_eq!(
            edit(79 + 36, &10_u32.to_be_bytes()),
            "compact-block sync checkpoint has a locator outside its layout"
        );
        Ok(())
    }

    #[test]
    fn the_locator_stays_bounded_and_exponentially_spaced() -> Result<(), IndexerError> {
        let tip = (1 << 16) - 1;
        let checkpoint = sync(Network::ZcashTestnet, 1, 1..=tip)
            .ok_or_else(|| IndexerError::invalid_request("fixture applied no block"))?;
        let heights: Vec<u32> = std::iter::once(checkpoint.block())
            .chain(checkpoint.applied_ancestors().iter().copied())
            .map(|applied| applied.height.value())
            .collect();
        // Below a tip of `2^16 - 1`, the locator heights are `tip - (2^j - 1)`,
        // the spacing the server's chain-event cursor locator uses.
        assert_eq!(heights.len(), 16);
        assert!(heights.len() <= LOCATOR_MAX_ENTRIES);
        let gaps: Vec<u32> = heights.windows(2).map(|pair| pair[0] - pair[1]).collect();
        assert_eq!(
            gaps,
            (0..15).map(|level| 1_u32 << level).collect::<Vec<_>>()
        );
        let token = checkpoint.to_bytes();
        assert!(token.len() <= CompactBlockSyncCheckpoint::MAX_ENCODED_LEN);
        assert_eq!(CompactBlockSyncCheckpoint::from_bytes(&token)?, checkpoint);
        Ok(())
    }

    #[test]
    fn a_legacy_checkpoint_keeps_only_the_blocks_it_could_verify() -> Result<(), IndexerError> {
        let legacy = LegacyCompactBlockSyncCheckpoint {
            range_start: BlockHeight::new(10),
            block: block(12, 12),
            settled_tip: block(5, 0x55),
            previous_block: Some(block(11, 11)),
            range_parent: Some(block(9, 9)),
        };
        let migrated =
            CompactBlockSyncCheckpoint::from_legacy_parts(Network::ZcashRegtest, legacy)?;
        assert_eq!(migrated.block(), block(12, 12));
        assert_eq!(migrated.applied_ancestors(), [block(11, 11)]);
        assert_eq!(migrated.range_parent(), Some(block(9, 9)));
        assert_eq!(
            CompactBlockSyncCheckpoint::from_bytes(&migrated.to_bytes())?,
            migrated
        );

        let unverifiable = LegacyCompactBlockSyncCheckpoint {
            previous_block: Some(block(10, 10)),
            range_parent: Some(block(8, 8)),
            ..legacy
        };
        let migrated =
            CompactBlockSyncCheckpoint::from_legacy_parts(Network::ZcashRegtest, unverifiable)?;
        assert_eq!(migrated.applied_ancestors(), []);
        assert_eq!(migrated.range_parent(), None);

        let below_range = LegacyCompactBlockSyncCheckpoint {
            range_start: BlockHeight::new(14),
            ..legacy
        };
        assert!(matches!(
            CompactBlockSyncCheckpoint::from_legacy_parts(Network::ZcashRegtest, below_range),
            Err(IndexerError::InvalidRequest { reason })
                if reason == "compact-block sync checkpoint records a block below its range"
        ));
        Ok(())
    }

    #[test]
    fn a_rewind_keeps_only_locator_heights_of_the_new_block() -> Result<(), IndexerError> {
        let checkpoint = sync(Network::ZcashRegtest, 1, 1..=100)
            .ok_or_else(|| IndexerError::invalid_request("fixture applied no block"))?;
        let rewound = checkpoint.rewound_to(block(96, 96), block(90, 0x90));
        assert_eq!(rewound.block(), block(96, 96));
        assert_eq!(rewound.settled_tip(), block(90, 0x90));
        let heights: Vec<u32> = rewound
            .applied_ancestors()
            .iter()
            .map(|applied| applied.height.value())
            .collect();
        assert_eq!(heights, [88, 80, 64]);
        assert_eq!(
            CompactBlockSyncCheckpoint::from_bytes(&rewound.to_bytes())?,
            rewound
        );
        Ok(())
    }
}
