//! Order-independent, deletion-capable wallet projection row accumulator.

use crate::{LTHASH16_EXPANSION_LEN, expand_lthash16_element, fold_lthash16_elements};
use blake2b_simd::Params;

use crate::contract_error::encoded_len;
use crate::{
    WALLET_PROJECTION_VALUE_ENCODING_VERSION, WalletProjectionContractError,
    WalletProjectionDigest, WalletProjectionFamilyRowCounts,
};

/// Version of the full wallet-row accumulator durable encoding.
///
/// Version 1 expands rows with a `BLAKE2b` root and `ChaCha12`.
pub const WALLET_PROJECTION_ACCUMULATOR_VERSION: u16 = 1;

/// Length in bytes of the full wallet-row accumulator: 1,024 `u16` lanes.
pub const WALLET_PROJECTION_ACCUMULATOR_LEN: usize = LTHASH16_EXPANSION_LEN;

/// Length in bytes of the derived display digest.
const DISPLAY_DIGEST_LEN: usize = 32;

/// `BLAKE2b` root personalization for wallet projection rows. Its trailing
/// `1` matches [`WALLET_PROJECTION_ACCUMULATOR_VERSION`].
const PROJECTION_ROW_ROOT_PERSONAL: [u8; 16] = *b"ZinderWProjRoot1";

/// Domain-separated preimage prefix for one durable wallet row.
const PROJECTION_ROW_DOMAIN: &[u8] = b"zinder:wallet-projection:row:v1\0";

/// Fixed byte overhead of a row preimage outside `key` and `encoded_value`:
/// domain prefix + accumulator version (u16) + value version (u16) + family
/// tag (u8) + key length (u32) + value length (u32).
const PROJECTION_ROW_PREIMAGE_FIXED_OVERHEAD: usize =
    PROJECTION_ROW_DOMAIN.len() + 2 + 2 + 1 + 4 + 4;

/// Number of row preimages buffered before flushing one 4-way SIMD `BLAKE2b`
/// batch through [`fold_lthash16_elements`].
const ROW_BATCH_LANES: usize = 4;

/// Durable row families committed by the wallet projection accumulator.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[repr(u8)]
pub enum WalletProjectionRowFamily {
    /// Primary rows for currently unspent outputs.
    TransparentUnspentOutput = 1,
    /// Address-ordered secondary keys for unspent outputs.
    TransparentUnspentOutputByAddress = 2,
    /// Spending input positions keyed by the outpoints they consumed.
    TransparentSpentOutput = 3,
    /// Address-ordered transactions touching transparent state.
    TransparentAddressTransaction = 4,
    /// Current non-zero transparent address balances.
    TransparentAddressBalance = 5,
    /// Bounded inverse deltas used for canonical reorgs.
    ReorgUndo = 6,
    /// Canonical block hashes keyed by height.
    BlockHashByHeight = 7,
}

impl WalletProjectionRowFamily {
    const fn tag(self) -> u8 {
        self as u8
    }
}

/// Full, order-independent `LtHash16` accumulator over every durable row.
///
/// Each row expands into 1,024 little-endian `u16` lanes through
/// [`expand_lthash16_element`]. The accumulator adds or subtracts those lanes
/// modulo `2^16`, so an insert and
/// exact delete are inverse operations without rescanning historic rows. The
/// full 2048-byte state is durable; [`Self::display_digest`] derives the
/// compact 32-byte value exposed by readiness evidence.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct WalletProjectionAccumulator(Box<[u8; WALLET_PROJECTION_ACCUMULATOR_LEN]>);

impl Default for WalletProjectionAccumulator {
    fn default() -> Self {
        Self::empty()
    }
}

impl WalletProjectionAccumulator {
    /// Returns the all-zero accumulator for an empty wallet projection.
    #[must_use]
    pub fn empty() -> Self {
        Self(Box::new([0; WALLET_PROJECTION_ACCUMULATOR_LEN]))
    }

    /// Reconstructs an exact durable full accumulator.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, WalletProjectionContractError> {
        let accumulator = bytes.try_into().map_err(|_| {
            WalletProjectionContractError::ProjectionAccumulatorLengthMismatch {
                expected: WALLET_PROJECTION_ACCUMULATOR_LEN,
                actual: bytes.len(),
            }
        })?;
        Ok(Self(Box::new(accumulator)))
    }

    /// Returns the exact full durable accumulator bytes.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; WALLET_PROJECTION_ACCUMULATOR_LEN] {
        &self.0
    }

    /// Returns the compact BLAKE2b-256 display digest of the full accumulator.
    #[must_use]
    pub fn display_digest(&self) -> WalletProjectionDigest {
        let hash = Params::new()
            .hash_length(DISPLAY_DIGEST_LEN)
            .hash(self.0.as_slice());
        let mut digest = [0; DISPLAY_DIGEST_LEN];
        digest.copy_from_slice(hash.as_bytes());
        WalletProjectionDigest::from_bytes(digest)
    }

    fn add_accumulator(&mut self, other: &Self) {
        self.fold_lanes(&other.0, u16::wrapping_add);
    }

    fn fold_lanes(
        &mut self,
        lanes: &[u8; WALLET_PROJECTION_ACCUMULATOR_LEN],
        fold: impl Fn(u16, u16) -> u16,
    ) {
        let (accumulated_lanes, _) = self.0.as_chunks_mut::<2>();
        let (other_lanes, _) = lanes.as_chunks::<2>();
        for (accumulated, other) in accumulated_lanes.iter_mut().zip(other_lanes) {
            *accumulated =
                fold(u16::from_le_bytes(*accumulated), u16::from_le_bytes(*other)).to_le_bytes();
        }
    }
}

/// Incremental row accumulator and exact family counts.
///
/// The builder accepts rows in any order. Its removal operation is intended
/// for a row that was read and validated from durable storage; family-count
/// underflow is rejected before any caller can publish an invalid READY fence.
pub struct WalletProjectionDigestBuilder {
    accumulator: WalletProjectionAccumulator,
    row_counts: WalletProjectionFamilyRowCounts,
}

impl WalletProjectionDigestBuilder {
    /// Starts one empty wallet projection accumulator.
    #[must_use]
    pub fn new() -> Self {
        Self {
            accumulator: WalletProjectionAccumulator::empty(),
            row_counts: WalletProjectionFamilyRowCounts::default(),
        }
    }

    /// Resumes incremental accumulation from durable READY evidence.
    #[must_use]
    pub const fn from_parts(
        accumulator: WalletProjectionAccumulator,
        row_counts: WalletProjectionFamilyRowCounts,
    ) -> Self {
        Self {
            accumulator,
            row_counts,
        }
    }

    /// Adds one durable row to the full accumulator and family count.
    pub fn append_row(
        &mut self,
        family: WalletProjectionRowFamily,
        key: &[u8],
        encoded_value: &[u8],
    ) -> Result<(), WalletProjectionContractError> {
        let mut scratch = Vec::new();
        self.append_row_into(family, key, encoded_value, &mut scratch)
    }

    /// Adds one durable row to the full accumulator and family count, reusing
    /// `scratch` for the row preimage to avoid per-row allocations.
    pub fn append_row_into(
        &mut self,
        family: WalletProjectionRowFamily,
        key: &[u8],
        encoded_value: &[u8],
        scratch: &mut Vec<u8>,
    ) -> Result<(), WalletProjectionContractError> {
        // Construct the exact input and validate the counter before touching
        // any lane. Callers use this property to abandon a rejected atomic
        // transition without reconstructing the accumulator from history.
        encode_row_preimage_into(family, key, encoded_value, scratch)?;
        let next_count = self
            .row_count(family)
            .checked_add(1)
            .ok_or(WalletProjectionContractError::ProjectionDigestRowCountOverflow)?;
        self.accumulator
            .fold_lanes(&expand_row(scratch), u16::wrapping_add);
        *self.row_count_mut(family) = next_count;
        Ok(())
    }

    /// Removes one exact durable row from the full accumulator and family count.
    pub fn remove_row(
        &mut self,
        family: WalletProjectionRowFamily,
        key: &[u8],
        encoded_value: &[u8],
    ) -> Result<(), WalletProjectionContractError> {
        let mut scratch = Vec::new();
        self.remove_row_into(family, key, encoded_value, &mut scratch)
    }

    /// Removes one exact durable row from the full accumulator and family
    /// count, reusing `scratch` for the row preimage to avoid per-row
    /// allocations.
    pub fn remove_row_into(
        &mut self,
        family: WalletProjectionRowFamily,
        key: &[u8],
        encoded_value: &[u8],
        scratch: &mut Vec<u8>,
    ) -> Result<(), WalletProjectionContractError> {
        // As above, make every rejecting condition observable before the
        // inverse lane operation or count mutation.
        encode_row_preimage_into(family, key, encoded_value, scratch)?;
        let next_count = self
            .row_count(family)
            .checked_sub(1)
            .ok_or(WalletProjectionContractError::ProjectionDigestRowCountUnderflow)?;
        self.accumulator
            .fold_lanes(&expand_row(scratch), u16::wrapping_sub);
        *self.row_count_mut(family) = next_count;
        Ok(())
    }

    /// Adds a batch of durable rows using 4-way batched `LtHash16` hashing.
    ///
    /// Produces an accumulator and row counts bit-for-bit identical to calling
    /// [`Self::append_row`] on each row. Any length or count-overflow error
    /// leaves `self` unchanged.
    pub fn append_rows_batch<'a, I>(&mut self, rows: I) -> Result<(), WalletProjectionContractError>
    where
        I: IntoIterator<Item = (WalletProjectionRowFamily, &'a [u8], &'a [u8])>,
    {
        let mut staged = Self::new();
        let mut batcher = WalletProjectionDigestBatcher::new();
        for (family, key, encoded_value) in rows {
            batcher.push(&mut staged, family, key, encoded_value)?;
        }
        batcher.flush(&mut staged);
        self.combine(&staged)
    }

    /// Folds the rows accumulated by `other` into this builder.
    ///
    /// The accumulator is order independent, so independent readers may each
    /// accumulate a disjoint subset of the durable rows and combine the results
    /// without changing the final accumulator or counts. A row counter overflow
    /// is rejected before either the lanes or the counts change.
    pub fn combine(&mut self, other: &Self) -> Result<(), WalletProjectionContractError> {
        let combined_counts = WalletProjectionFamilyRowCounts {
            transparent_unspent_output_count: combine_count(
                self.row_counts.transparent_unspent_output_count,
                other.row_counts.transparent_unspent_output_count,
            )?,
            transparent_unspent_output_by_address_count: combine_count(
                self.row_counts.transparent_unspent_output_by_address_count,
                other.row_counts.transparent_unspent_output_by_address_count,
            )?,
            transparent_spent_output_count: combine_count(
                self.row_counts.transparent_spent_output_count,
                other.row_counts.transparent_spent_output_count,
            )?,
            transparent_address_transaction_count: combine_count(
                self.row_counts.transparent_address_transaction_count,
                other.row_counts.transparent_address_transaction_count,
            )?,
            transparent_address_balance_count: combine_count(
                self.row_counts.transparent_address_balance_count,
                other.row_counts.transparent_address_balance_count,
            )?,
            reorg_undo_count: combine_count(
                self.row_counts.reorg_undo_count,
                other.row_counts.reorg_undo_count,
            )?,
            block_hash_by_height_count: combine_count(
                self.row_counts.block_hash_by_height_count,
                other.row_counts.block_hash_by_height_count,
            )?,
        };
        self.accumulator.add_accumulator(&other.accumulator);
        self.row_counts = combined_counts;
        Ok(())
    }

    /// Returns the row counts observed by all seven family accumulators.
    #[must_use]
    pub const fn row_counts(&self) -> WalletProjectionFamilyRowCounts {
        self.row_counts
    }

    /// Returns the full accumulated state without consuming the builder.
    #[must_use]
    pub fn accumulator(&self) -> &WalletProjectionAccumulator {
        &self.accumulator
    }

    /// Returns the compact display digest derived from the full accumulator.
    #[must_use]
    pub fn finish(self) -> WalletProjectionDigest {
        self.accumulator.display_digest()
    }

    /// Returns the full accumulator and its derived display digest together.
    #[must_use]
    pub fn finish_with_accumulator(self) -> (WalletProjectionAccumulator, WalletProjectionDigest) {
        let digest = self.accumulator.display_digest();
        (self.accumulator, digest)
    }

    fn row_count_mut(&mut self, family: WalletProjectionRowFamily) -> &mut u64 {
        match family {
            WalletProjectionRowFamily::TransparentUnspentOutput => {
                &mut self.row_counts.transparent_unspent_output_count
            }
            WalletProjectionRowFamily::TransparentUnspentOutputByAddress => {
                &mut self.row_counts.transparent_unspent_output_by_address_count
            }
            WalletProjectionRowFamily::TransparentSpentOutput => {
                &mut self.row_counts.transparent_spent_output_count
            }
            WalletProjectionRowFamily::TransparentAddressTransaction => {
                &mut self.row_counts.transparent_address_transaction_count
            }
            WalletProjectionRowFamily::TransparentAddressBalance => {
                &mut self.row_counts.transparent_address_balance_count
            }
            WalletProjectionRowFamily::ReorgUndo => &mut self.row_counts.reorg_undo_count,
            WalletProjectionRowFamily::BlockHashByHeight => {
                &mut self.row_counts.block_hash_by_height_count
            }
        }
    }

    fn row_count(&self, family: WalletProjectionRowFamily) -> u64 {
        match family {
            WalletProjectionRowFamily::TransparentUnspentOutput => {
                self.row_counts.transparent_unspent_output_count
            }
            WalletProjectionRowFamily::TransparentUnspentOutputByAddress => {
                self.row_counts.transparent_unspent_output_by_address_count
            }
            WalletProjectionRowFamily::TransparentSpentOutput => {
                self.row_counts.transparent_spent_output_count
            }
            WalletProjectionRowFamily::TransparentAddressTransaction => {
                self.row_counts.transparent_address_transaction_count
            }
            WalletProjectionRowFamily::TransparentAddressBalance => {
                self.row_counts.transparent_address_balance_count
            }
            WalletProjectionRowFamily::ReorgUndo => self.row_counts.reorg_undo_count,
            WalletProjectionRowFamily::BlockHashByHeight => {
                self.row_counts.block_hash_by_height_count
            }
        }
    }
}

fn combine_count(left: u64, right: u64) -> Result<u64, WalletProjectionContractError> {
    left.checked_add(right)
        .ok_or(WalletProjectionContractError::ProjectionDigestRowCountOverflow)
}

impl Default for WalletProjectionDigestBuilder {
    fn default() -> Self {
        Self::new()
    }
}

/// Streaming 4-way SIMD batcher for [`WalletProjectionDigestBuilder`].
///
/// Encodes incoming row preimages into four reusable scratch buffers and folds
/// them into the target builder through [`fold_lthash16_elements`] every four
/// rows and on [`Self::flush`], eliminating per-row allocations while keeping
/// the accumulated bytes bit-for-bit identical to
/// [`WalletProjectionDigestBuilder::append_row`].
pub struct WalletProjectionDigestBatcher {
    preimages: [Vec<u8>; ROW_BATCH_LANES],
    len: usize,
}

impl Default for WalletProjectionDigestBatcher {
    fn default() -> Self {
        Self::new()
    }
}

impl WalletProjectionDigestBatcher {
    /// Creates an empty batcher with four reusable preimage scratch buffers.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            preimages: [Vec::new(), Vec::new(), Vec::new(), Vec::new()],
            len: 0,
        }
    }

    /// Encodes one durable row into the batch and increments its family count
    /// in `digest`, flushing a 4-way `LtHash16` batch whenever four rows are
    /// buffered.
    ///
    /// Callers must call [`Self::flush`] after the last row so any buffered
    /// tail (`1..=3` rows) is folded into `digest`.
    pub fn push(
        &mut self,
        digest: &mut WalletProjectionDigestBuilder,
        family: WalletProjectionRowFamily,
        key: &[u8],
        encoded_value: &[u8],
    ) -> Result<(), WalletProjectionContractError> {
        let next_count = digest
            .row_count(family)
            .checked_add(1)
            .ok_or(WalletProjectionContractError::ProjectionDigestRowCountOverflow)?;
        encode_row_preimage_into(family, key, encoded_value, &mut self.preimages[self.len])?;
        *digest.row_count_mut(family) = next_count;
        self.len += 1;
        if self.len == ROW_BATCH_LANES {
            self.flush(digest);
        }
        Ok(())
    }

    /// Folds any buffered tail (`1..=3` rows) into `digest` and resets the
    /// buffered count to zero while keeping scratch capacities for reuse.
    pub fn flush(&mut self, digest: &mut WalletProjectionDigestBuilder) {
        if self.len == 0 {
            return;
        }
        fold_lthash16_elements(
            &mut digest.accumulator.0,
            &PROJECTION_ROW_ROOT_PERSONAL,
            &self.preimages[..self.len],
            u16::wrapping_add,
        );
        self.len = 0;
    }
}

fn encode_row_preimage_into(
    family: WalletProjectionRowFamily,
    key: &[u8],
    encoded_value: &[u8],
    out: &mut Vec<u8>,
) -> Result<(), WalletProjectionContractError> {
    let key_len = encoded_len(key.len(), "projection accumulator key")?;
    let value_len = encoded_len(encoded_value.len(), "projection accumulator value")?;
    let exact_len = PROJECTION_ROW_PREIMAGE_FIXED_OVERHEAD
        .saturating_add(key.len())
        .saturating_add(encoded_value.len());
    out.clear();
    out.reserve(exact_len);
    out.extend_from_slice(PROJECTION_ROW_DOMAIN);
    out.extend_from_slice(&WALLET_PROJECTION_ACCUMULATOR_VERSION.to_be_bytes());
    out.extend_from_slice(&WALLET_PROJECTION_VALUE_ENCODING_VERSION.to_be_bytes());
    out.push(family.tag());
    out.extend_from_slice(&key_len.to_be_bytes());
    out.extend_from_slice(key);
    out.extend_from_slice(&value_len.to_be_bytes());
    out.extend_from_slice(encoded_value);
    Ok(())
}

#[cfg(test)]
fn row_preimage(
    family: WalletProjectionRowFamily,
    key: &[u8],
    encoded_value: &[u8],
) -> Result<Vec<u8>, WalletProjectionContractError> {
    let mut preimage = Vec::new();
    encode_row_preimage_into(family, key, encoded_value, &mut preimage)?;
    Ok(preimage)
}

fn expand_row(preimage: &[u8]) -> [u8; WALLET_PROJECTION_ACCUMULATOR_LEN] {
    expand_lthash16_element(&PROJECTION_ROW_ROOT_PERSONAL, preimage)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accumulator_accepts_interleaved_families_and_counts_rows() {
        let mut digest = WalletProjectionDigestBuilder::new();
        digest
            .append_row(
                WalletProjectionRowFamily::TransparentSpentOutput,
                b"a",
                b"spent",
            )
            .unwrap_or_else(|error| unreachable!("valid spent row: {error}"));
        digest
            .append_row(
                WalletProjectionRowFamily::TransparentUnspentOutput,
                b"a",
                b"one",
            )
            .unwrap_or_else(|error| unreachable!("valid first unspent row: {error}"));
        digest
            .append_row(
                WalletProjectionRowFamily::TransparentAddressBalance,
                b"address",
                b"balance",
            )
            .unwrap_or_else(|error| unreachable!("valid balance row: {error}"));
        digest
            .append_row(
                WalletProjectionRowFamily::TransparentUnspentOutput,
                b"b",
                b"two",
            )
            .unwrap_or_else(|error| unreachable!("valid second unspent row: {error}"));

        assert_eq!(
            digest.row_counts(),
            WalletProjectionFamilyRowCounts {
                transparent_unspent_output_count: 2,
                transparent_unspent_output_by_address_count: 0,
                transparent_spent_output_count: 1,
                transparent_address_transaction_count: 0,
                transparent_address_balance_count: 1,
                reorg_undo_count: 0,
                block_hash_by_height_count: 0,
            }
        );
    }

    #[test]
    fn accumulator_is_independent_of_row_order_within_a_family() {
        let mut forward = WalletProjectionDigestBuilder::new();
        forward
            .append_row(
                WalletProjectionRowFamily::TransparentUnspentOutput,
                b"a",
                b"one",
            )
            .unwrap_or_else(|error| unreachable!("valid first row: {error}"));
        forward
            .append_row(
                WalletProjectionRowFamily::TransparentUnspentOutput,
                b"b",
                b"two",
            )
            .unwrap_or_else(|error| unreachable!("valid second row: {error}"));

        let mut reverse = WalletProjectionDigestBuilder::new();
        reverse
            .append_row(
                WalletProjectionRowFamily::TransparentUnspentOutput,
                b"b",
                b"two",
            )
            .unwrap_or_else(|error| unreachable!("valid second row: {error}"));
        reverse
            .append_row(
                WalletProjectionRowFamily::TransparentUnspentOutput,
                b"a",
                b"one",
            )
            .unwrap_or_else(|error| unreachable!("valid first row: {error}"));

        assert_eq!(forward.row_counts(), reverse.row_counts());
        assert_eq!(forward.finish(), reverse.finish());
    }

    #[test]
    fn combined_partial_builders_equal_one_sequential_builder() {
        let rows: [(WalletProjectionRowFamily, &[u8], &[u8]); 5] = [
            (
                WalletProjectionRowFamily::TransparentUnspentOutput,
                b"a",
                b"one",
            ),
            (
                WalletProjectionRowFamily::TransparentAddressTransaction,
                b"b",
                b"two",
            ),
            (
                WalletProjectionRowFamily::TransparentAddressBalance,
                b"c",
                b"three",
            ),
            (WalletProjectionRowFamily::ReorgUndo, b"d", b"four"),
            (WalletProjectionRowFamily::BlockHashByHeight, b"e", b"five"),
        ];
        let mut sequential = WalletProjectionDigestBuilder::new();
        let mut first = WalletProjectionDigestBuilder::new();
        let mut second = WalletProjectionDigestBuilder::new();
        for (index, (family, key, value)) in rows.into_iter().enumerate() {
            sequential
                .append_row(family, key, value)
                .unwrap_or_else(|error| unreachable!("valid sequential row: {error}"));
            let partial = if index % 2 == 0 {
                &mut first
            } else {
                &mut second
            };
            partial
                .append_row(family, key, value)
                .unwrap_or_else(|error| unreachable!("valid partial row: {error}"));
        }

        first
            .combine(&second)
            .unwrap_or_else(|error| unreachable!("disjoint partial counts fit: {error}"));

        assert_eq!(first.row_counts(), sequential.row_counts());
        assert_eq!(first.accumulator(), sequential.accumulator());
    }

    #[test]
    fn combined_partial_builders_equal_the_serial_builder_for_every_split()
    -> Result<(), WalletProjectionContractError> {
        use WalletProjectionRowFamily::{
            BlockHashByHeight, ReorgUndo, TransparentAddressBalance, TransparentAddressTransaction,
            TransparentSpentOutput, TransparentUnspentOutput, TransparentUnspentOutputByAddress,
        };
        const PARTS: usize = 3;
        let rows = [
            (
                TransparentUnspentOutput,
                patterned_bytes(36, 0x31),
                patterned_bytes(109, 0x32),
            ),
            (
                TransparentUnspentOutputByAddress,
                patterned_bytes(72, 0x33),
                Vec::new(),
            ),
            (
                TransparentSpentOutput,
                patterned_bytes(36, 0x34),
                patterned_bytes(185, 0x35),
            ),
            (
                TransparentAddressTransaction,
                patterned_bytes(40, 0x36),
                patterned_bytes(32, 0x37),
            ),
            (
                TransparentAddressBalance,
                patterned_bytes(32, 0x38),
                9u64.to_be_bytes().to_vec(),
            ),
            (
                ReorgUndo,
                42u32.to_be_bytes().to_vec(),
                patterned_bytes(196, 0x39),
            ),
            (
                BlockHashByHeight,
                42u32.to_be_bytes().to_vec(),
                patterned_bytes(32, 0x3a),
            ),
        ];
        let mut serial = WalletProjectionDigestBuilder::new();
        for (family, key, encoded_value) in &rows {
            serial.append_row(*family, key, encoded_value)?;
        }
        let split_count = PARTS.pow(u32::try_from(rows.len()).unwrap_or(u32::MAX));
        for split in 0..split_count {
            let mut parts: [WalletProjectionDigestBuilder; PARTS] =
                core::array::from_fn(|_| WalletProjectionDigestBuilder::new());
            let mut assignment = split;
            for (family, key, encoded_value) in &rows {
                parts[assignment % PARTS].append_row(*family, key, encoded_value)?;
                assignment /= PARTS;
            }
            let [mut combined, middle, last] = parts;
            combined.combine(&last)?;
            combined.combine(&middle)?;
            assert_eq!(combined.row_counts(), serial.row_counts(), "split {split}");
            assert_eq!(
                combined.accumulator(),
                serial.accumulator(),
                "split {split}"
            );
        }
        Ok(())
    }

    #[test]
    fn combine_rejects_row_count_overflow_without_changing_the_builder() {
        let saturated = WalletProjectionFamilyRowCounts {
            reorg_undo_count: u64::MAX,
            ..WalletProjectionFamilyRowCounts::default()
        };
        let mut target = WalletProjectionDigestBuilder::from_parts(
            WalletProjectionAccumulator::empty(),
            saturated,
        );
        let mut other = WalletProjectionDigestBuilder::new();
        other
            .append_row(
                WalletProjectionRowFamily::TransparentUnspentOutput,
                b"a",
                b"one",
            )
            .unwrap_or_else(|error| unreachable!("valid row: {error}"));
        other
            .append_row(WalletProjectionRowFamily::ReorgUndo, b"b", b"two")
            .unwrap_or_else(|error| unreachable!("valid undo row: {error}"));

        assert!(matches!(
            target.combine(&other),
            Err(WalletProjectionContractError::ProjectionDigestRowCountOverflow)
        ));
        assert_eq!(target.row_counts(), saturated);
        assert_eq!(target.accumulator(), &WalletProjectionAccumulator::empty());
    }

    #[test]
    fn digest_is_independent_of_family_interleaving() {
        let mut family_order = WalletProjectionDigestBuilder::new();
        family_order
            .append_row(
                WalletProjectionRowFamily::TransparentUnspentOutput,
                b"a",
                b"one",
            )
            .unwrap_or_else(|error| unreachable!("valid unspent row: {error}"));
        family_order
            .append_row(
                WalletProjectionRowFamily::TransparentSpentOutput,
                b"b",
                b"two",
            )
            .unwrap_or_else(|error| unreachable!("valid spent row: {error}"));

        let mut reverse_order = WalletProjectionDigestBuilder::new();
        reverse_order
            .append_row(
                WalletProjectionRowFamily::TransparentSpentOutput,
                b"b",
                b"two",
            )
            .unwrap_or_else(|error| unreachable!("valid spent row: {error}"));
        reverse_order
            .append_row(
                WalletProjectionRowFamily::TransparentUnspentOutput,
                b"a",
                b"one",
            )
            .unwrap_or_else(|error| unreachable!("valid unspent row: {error}"));

        assert_eq!(family_order.finish(), reverse_order.finish());
    }

    #[test]
    fn accumulator_delete_restores_the_prior_full_state() {
        let mut accumulator = WalletProjectionDigestBuilder::new();
        accumulator
            .append_row(
                WalletProjectionRowFamily::TransparentSpentOutput,
                b"outpoint",
                b"spent-row",
            )
            .unwrap_or_else(|error| unreachable!("valid accumulator insertion: {error}"));
        let populated = accumulator.accumulator().clone();
        accumulator
            .remove_row(
                WalletProjectionRowFamily::TransparentSpentOutput,
                b"outpoint",
                b"spent-row",
            )
            .unwrap_or_else(|error| unreachable!("exact accumulator removal: {error}"));

        assert_ne!(populated, *accumulator.accumulator());
        assert_eq!(
            accumulator.accumulator(),
            &WalletProjectionAccumulator::empty()
        );
        assert_eq!(
            accumulator.remove_row(
                WalletProjectionRowFamily::TransparentSpentOutput,
                b"outpoint",
                b"spent-row",
            ),
            Err(WalletProjectionContractError::ProjectionDigestRowCountUnderflow)
        );
    }

    #[test]
    fn rejected_count_changes_leave_the_accumulator_and_counts_unchanged() {
        let mut overflow = WalletProjectionDigestBuilder::from_parts(
            WalletProjectionAccumulator::empty(),
            WalletProjectionFamilyRowCounts {
                transparent_unspent_output_count: u64::MAX,
                ..WalletProjectionFamilyRowCounts::default()
            },
        );
        let overflow_accumulator = overflow.accumulator().clone();
        let overflow_counts = overflow.row_counts();
        assert_eq!(
            overflow.append_row(
                WalletProjectionRowFamily::TransparentUnspentOutput,
                b"outpoint",
                b"row",
            ),
            Err(WalletProjectionContractError::ProjectionDigestRowCountOverflow)
        );
        assert_eq!(overflow.accumulator(), &overflow_accumulator);
        assert_eq!(overflow.row_counts(), overflow_counts);

        let mut underflow = WalletProjectionDigestBuilder::new();
        let underflow_accumulator = underflow.accumulator().clone();
        let underflow_counts = underflow.row_counts();
        assert_eq!(
            underflow.remove_row(
                WalletProjectionRowFamily::TransparentUnspentOutput,
                b"outpoint",
                b"row",
            ),
            Err(WalletProjectionContractError::ProjectionDigestRowCountUnderflow)
        );
        assert_eq!(underflow.accumulator(), &underflow_accumulator);
        assert_eq!(underflow.row_counts(), underflow_counts);
    }

    /// Deterministic bytes of `len`, distinct for each `seed`.
    fn patterned_bytes(len: usize, seed: u8) -> Vec<u8> {
        (0..=u8::MAX)
            .cycle()
            .take(len)
            .map(|byte| byte ^ seed)
            .collect()
    }

    /// BLAKE2b-256 fingerprint of a full 2048-byte expansion.
    fn expansion_fingerprint(expansion: &[u8; WALLET_PROJECTION_ACCUMULATOR_LEN]) -> String {
        hex::encode(Params::new().hash_length(32).hash(expansion).as_bytes())
    }

    /// Row sequence over all seven families that mixes inserts with exact
    /// removals. Every family keeps at least one row at the end, so the final
    /// accumulator depends on each family tag and on both lane folds.
    fn multi_family_builder() -> Result<WalletProjectionDigestBuilder, WalletProjectionContractError>
    {
        use WalletProjectionRowFamily::{
            BlockHashByHeight, ReorgUndo, TransparentAddressBalance, TransparentAddressTransaction,
            TransparentSpentOutput, TransparentUnspentOutput, TransparentUnspentOutputByAddress,
        };

        let address = [0xa1; 32];
        let spent_outpoint = patterned_bytes(36, 0x11);
        let spent_by_address = patterned_bytes(72, 0x12);
        let spent_unspent_value = patterned_bytes(109, 0x13);
        let live_outpoint = patterned_bytes(36, 0x21);
        let live_by_address = patterned_bytes(72, 0x22);
        let live_unspent_value = patterned_bytes(109, 0x23);
        let pruned_undo_key = 41u32.to_be_bytes();
        let live_undo_key = 42u32.to_be_bytes();

        let mut builder = WalletProjectionDigestBuilder::new();
        builder.append_row(TransparentAddressBalance, &address, &5u64.to_be_bytes())?;
        builder.remove_row(TransparentAddressBalance, &address, &5u64.to_be_bytes())?;
        builder.append_row(TransparentAddressBalance, &address, &9u64.to_be_bytes())?;

        builder.append_row(
            TransparentUnspentOutput,
            &spent_outpoint,
            &spent_unspent_value,
        )?;
        builder.append_row(TransparentUnspentOutputByAddress, &spent_by_address, &[])?;
        builder.remove_row(
            TransparentUnspentOutput,
            &spent_outpoint,
            &spent_unspent_value,
        )?;
        builder.remove_row(TransparentUnspentOutputByAddress, &spent_by_address, &[])?;

        builder.append_row(
            TransparentSpentOutput,
            &spent_outpoint,
            &patterned_bytes(38, 0x14),
        )?;
        builder.append_row(
            TransparentAddressTransaction,
            &patterned_bytes(40, 0x15),
            &patterned_bytes(32, 0x16),
        )?;
        builder.append_row(ReorgUndo, &pruned_undo_key, &patterned_bytes(236, 0x17))?;
        builder.remove_row(ReorgUndo, &pruned_undo_key, &patterned_bytes(236, 0x17))?;

        builder.append_row(
            TransparentUnspentOutput,
            &live_outpoint,
            &live_unspent_value,
        )?;
        builder.append_row(TransparentUnspentOutputByAddress, &live_by_address, &[])?;
        builder.append_row(ReorgUndo, &live_undo_key, &patterned_bytes(196, 0x27))?;
        builder.append_row(
            BlockHashByHeight,
            &live_undo_key,
            &patterned_bytes(32, 0x28),
        )?;
        Ok(builder)
    }

    /// Checks lanes and a digest from an independent implementation.
    #[test]
    fn multi_family_sequence_keeps_its_pinned_accumulator()
    -> Result<(), WalletProjectionContractError> {
        let builder = multi_family_builder()?;
        assert_eq!(
            builder.row_counts(),
            WalletProjectionFamilyRowCounts {
                transparent_unspent_output_count: 1,
                transparent_unspent_output_by_address_count: 1,
                transparent_spent_output_count: 1,
                transparent_address_transaction_count: 1,
                transparent_address_balance_count: 1,
                reorg_undo_count: 1,
                block_hash_by_height_count: 1,
            }
        );
        let lanes = builder.accumulator().as_bytes();
        assert_eq!(
            (
                hex::encode(&lanes[..16]),
                hex::encode(&lanes[1024..1040]),
                hex::encode(&lanes[2032..]),
                hex::encode(builder.finish().as_bytes()),
            ),
            (
                "3be984c9c4f369b7dc2b3d53c84b9fa6".to_owned(),
                "4f7e73809f7032cc6551c64669316ffa".to_owned(),
                "9afd073471ddd25a36a4b39de02cbf39".to_owned(),
                "9f99774e261e23cbe9084fb4f0499eb372d54748e7ee4f15a761ad4061405477".to_owned(),
            )
        );
        Ok(())
    }

    /// Fingerprints from the same independent reference as above.
    #[test]
    fn row_expansions_keep_their_pinned_bytes() {
        for (message, expected) in [
            (
                Vec::new(),
                "3b0c46d3915120433f935234e2b6061134cd259a5755a0fcdfde6bc3d6e92ae3",
            ),
            (
                patterned_bytes(64, 0x00),
                "449413001c1079b37a698b25bf319f074063b596e47b182df0db242d881260b9",
            ),
            (
                patterned_bytes(300, 0x5a),
                "2ed1331251ea65667df0af7413870f17281b7e1d202957a771da509b29b292e2",
            ),
        ] {
            assert_eq!(
                expansion_fingerprint(&expand_row(&message)),
                expected,
                "{}-byte preimage",
                message.len()
            );
        }
    }

    #[test]
    fn row_preimage_is_presized_and_into_helpers_reuse_scratch_without_reallocation()
    -> Result<(), WalletProjectionContractError> {
        let key = patterned_bytes(36, 0x11);
        let value = patterned_bytes(109, 0x22);
        let preimage = row_preimage(
            WalletProjectionRowFamily::TransparentUnspentOutput,
            &key,
            &value,
        )?;
        assert_eq!(
            preimage.len(),
            PROJECTION_ROW_PREIMAGE_FIXED_OVERHEAD + key.len() + value.len()
        );
        assert_eq!(preimage.capacity(), preimage.len());

        let mut serial = WalletProjectionDigestBuilder::new();
        let mut with_scratch = WalletProjectionDigestBuilder::new();
        let mut scratch = Vec::with_capacity(256);
        let ptr_before = scratch.as_ptr();
        let cap_before = scratch.capacity();

        for i in 0..32u8 {
            let k = patterned_bytes(36, i);
            let v = patterned_bytes(usize::from(i) * 3, i.wrapping_add(1));
            serial.append_row(WalletProjectionRowFamily::TransparentUnspentOutput, &k, &v)?;
            with_scratch.append_row_into(
                WalletProjectionRowFamily::TransparentUnspentOutput,
                &k,
                &v,
                &mut scratch,
            )?;
        }
        assert_eq!(with_scratch.accumulator(), serial.accumulator());
        assert_eq!(with_scratch.row_counts(), serial.row_counts());

        for i in 0..32u8 {
            let k = patterned_bytes(36, i);
            let v = patterned_bytes(usize::from(i) * 3, i.wrapping_add(1));
            serial.remove_row(WalletProjectionRowFamily::TransparentUnspentOutput, &k, &v)?;
            with_scratch.remove_row_into(
                WalletProjectionRowFamily::TransparentUnspentOutput,
                &k,
                &v,
                &mut scratch,
            )?;
        }
        assert_eq!(with_scratch.accumulator(), serial.accumulator());
        assert_eq!(
            with_scratch.accumulator(),
            &WalletProjectionAccumulator::empty()
        );
        assert_eq!(scratch.as_ptr(), ptr_before);
        assert_eq!(scratch.capacity(), cap_before);
        Ok(())
    }

    #[test]
    fn batched_row_hashing_matches_serial_bit_for_bit_across_all_tails()
    -> Result<(), WalletProjectionContractError> {
        use WalletProjectionRowFamily::{
            BlockHashByHeight, ReorgUndo, TransparentAddressBalance, TransparentAddressTransaction,
            TransparentSpentOutput, TransparentUnspentOutput, TransparentUnspentOutputByAddress,
        };
        let families = [
            TransparentUnspentOutput,
            TransparentUnspentOutputByAddress,
            TransparentSpentOutput,
            TransparentAddressTransaction,
            TransparentAddressBalance,
            ReorgUndo,
            BlockHashByHeight,
        ];

        for count in [0_usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 15, 16, 17, 33, 64, 65] {
            let rows: Vec<(WalletProjectionRowFamily, Vec<u8>, Vec<u8>)> = (0..count)
                .map(|index| {
                    let seed = u8::try_from(index & 0xff).unwrap_or(0);
                    let family = families[index % families.len()];
                    let key = patterned_bytes(36 + (index % 17), seed);
                    let value = patterned_bytes((index * 29) % 180, seed.wrapping_add(7));
                    (family, key, value)
                })
                .collect();

            let mut serial = WalletProjectionDigestBuilder::new();
            for (family, key, value) in &rows {
                serial.append_row(*family, key, value)?;
            }

            let mut via_batch = WalletProjectionDigestBuilder::new();
            via_batch.append_rows_batch(
                rows.iter()
                    .map(|(family, key, value)| (*family, key.as_slice(), value.as_slice())),
            )?;
            assert_eq!(
                via_batch.accumulator(),
                serial.accumulator(),
                "append_rows_batch mismatch for count {count}"
            );
            assert_eq!(via_batch.row_counts(), serial.row_counts());

            let mut via_batcher = WalletProjectionDigestBuilder::new();
            let mut batcher = WalletProjectionDigestBatcher::new();
            for (family, key, value) in &rows {
                batcher.push(&mut via_batcher, *family, key, value)?;
            }
            batcher.flush(&mut via_batcher);
            assert_eq!(
                via_batcher.accumulator(),
                serial.accumulator(),
                "batcher mismatch for count {count}"
            );
            assert_eq!(via_batcher.row_counts(), serial.row_counts());
        }
        Ok(())
    }

    #[test]
    fn append_rows_batch_rejects_overflow_without_mutating_builder() {
        let saturated = WalletProjectionFamilyRowCounts {
            transparent_unspent_output_count: u64::MAX,
            ..WalletProjectionFamilyRowCounts::default()
        };
        let mut builder = WalletProjectionDigestBuilder::from_parts(
            WalletProjectionAccumulator::empty(),
            saturated,
        );
        let rows: [(WalletProjectionRowFamily, &[u8], &[u8]); 2] = [
            (
                WalletProjectionRowFamily::TransparentSpentOutput,
                b"ok",
                b"row",
            ),
            (
                WalletProjectionRowFamily::TransparentUnspentOutput,
                b"overflow",
                b"row",
            ),
        ];
        assert_eq!(
            builder.append_rows_batch(rows),
            Err(WalletProjectionContractError::ProjectionDigestRowCountOverflow)
        );
        assert_eq!(builder.row_counts(), saturated);
        assert_eq!(builder.accumulator(), &WalletProjectionAccumulator::empty());
    }
}
