//! Homomorphic commitment to the transparent UTXO set (`LtHash16`).
//!
//! Each canonical UTXO element is expanded to 2,048 bytes by
//! [`expand_lthash16_element`] under [`UTXO_SET_COMMITMENT_PERSONAL`], read as
//! 1,024 little-endian `u16` lanes. The accumulator sums lanes componentwise
//! modulo `2^16`. The sum is order-independent and invertible, so folding a set
//! yields the same accumulator regardless of insertion order, and removing an
//! element subtracts its lanes back out. The 2,048-byte accumulator is the
//! commitment; a 32-byte display digest is `BLAKE2b-256` of it. The element
//! bytes come from [`encode_utxo_set_commitment_element`].

use blake2b_simd::Params;
use thiserror::Error;

use crate::lthash16::{LTHASH16_EXPANSION_LEN, expand_lthash16_element, fold_lthash16_elements};
use zinder_core::wire::{
    UTXO_SET_COMMITMENT_PERSONAL, UtxoSetCommitmentElement, encode_utxo_set_commitment_element_into,
};

/// Number of UTXO commitment preimages buffered before flushing one 4-way SIMD
/// `BLAKE2b` batch through [`fold_lthash16_elements`].
const UTXO_BATCH_LANES: usize = 4;

/// Length in bytes of the accumulator: 1,024 `u16` lanes.
pub const UTXO_SET_COMMITMENT_LEN: usize = LTHASH16_EXPANSION_LEN;

/// Length in bytes of the display digest.
pub const UTXO_SET_COMMITMENT_DIGEST_LEN: usize = 32;

/// Snapshot scheme identifying how a [`TransparentUtxoSetCommitment`] was built.
///
/// The scheme id is self-describing: a comparison across two commitments is
/// only meaningful when the schemes match. A future zcashd-comparable
/// membership rule is a new variant, never a reinterpretation of an existing
/// one.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub enum UtxoSetCommitmentScheme {
    /// Scheme not stated. Never produced by this crate; the absence sentinel a
    /// wire decoder maps an unset enum onto.
    Unspecified,
    /// Componentwise `u16`-lane homomorphic hash over the full transparent
    /// unspent set, script and post-quantum outputs alike. Each element
    /// encoding names its output's lock and is expanded by a `BLAKE2b` root
    /// that keys `ChaCha12`.
    LtHash16ChaCha12Locks,
}

impl UtxoSetCommitmentScheme {
    /// Returns the stable numeric scheme identifier.
    #[must_use]
    pub const fn id(self) -> u32 {
        match self {
            Self::Unspecified => 0,
            Self::LtHash16ChaCha12Locks => 1,
        }
    }

    /// Resolves a numeric scheme identifier into a known scheme.
    #[must_use]
    pub const fn from_id(scheme_id: u32) -> Option<Self> {
        match scheme_id {
            0 => Some(Self::Unspecified),
            1 => Some(Self::LtHash16ChaCha12Locks),
            _ => None,
        }
    }
}

/// A homomorphic commitment to the full transparent unspent set at one epoch.
///
/// Holds the scheme and the raw 2048-byte accumulator. The display digest is
/// derived on demand by [`Self::display_digest`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransparentUtxoSetCommitment {
    scheme: UtxoSetCommitmentScheme,
    accumulator: Box<[u8; UTXO_SET_COMMITMENT_LEN]>,
}

impl Default for TransparentUtxoSetCommitment {
    fn default() -> Self {
        Self::empty()
    }
}

impl TransparentUtxoSetCommitment {
    /// Returns the empty commitment: the all-zero accumulator under
    /// [`UtxoSetCommitmentScheme::LtHash16ChaCha12Locks`].
    ///
    /// Folding zero elements leaves the accumulator at this value, so an empty
    /// unspent set and a freshly constructed commitment compare equal.
    #[must_use]
    pub fn empty() -> Self {
        Self {
            scheme: UtxoSetCommitmentScheme::LtHash16ChaCha12Locks,
            accumulator: Box::new([0u8; UTXO_SET_COMMITMENT_LEN]),
        }
    }

    /// Reconstructs a commitment from a scheme and raw accumulator bytes.
    ///
    /// Returns `None` when `accumulator` is not exactly
    /// [`UTXO_SET_COMMITMENT_LEN`] bytes. The bytes are taken verbatim; this is
    /// the inverse of reading [`Self::accumulator`] and is how a wire decoder
    /// rebuilds a received commitment.
    #[must_use]
    pub fn from_parts(scheme: UtxoSetCommitmentScheme, accumulator: &[u8]) -> Option<Self> {
        let accumulator: [u8; UTXO_SET_COMMITMENT_LEN] = accumulator.try_into().ok()?;
        Some(Self {
            scheme,
            accumulator: Box::new(accumulator),
        })
    }

    /// Returns the scheme this commitment was built under.
    #[must_use]
    pub const fn scheme(&self) -> UtxoSetCommitmentScheme {
        self.scheme
    }

    /// Returns the raw 2048-byte accumulator.
    #[must_use]
    pub const fn accumulator(&self) -> &[u8; UTXO_SET_COMMITMENT_LEN] {
        &self.accumulator
    }

    /// Folds one transparent output into the accumulator.
    ///
    /// Expands the element and adds its 1,024 lanes to the accumulator
    /// componentwise modulo `2^16`.
    pub fn insert(&mut self, element: &UtxoSetCommitmentElement<'_>) {
        let mut scratch = Vec::new();
        self.insert_into(element, &mut scratch);
    }

    /// Folds one transparent output into the accumulator, reusing `scratch`
    /// for the element preimage to avoid per-element allocations.
    pub fn insert_into(&mut self, element: &UtxoSetCommitmentElement<'_>, scratch: &mut Vec<u8>) {
        self.combine_lanes_into(element, scratch, u16::wrapping_add);
    }

    /// Folds a batch of transparent outputs into the accumulator using 4-way
    /// batched `LtHash16` hashing.
    ///
    /// Produces an accumulator bit-for-bit identical to calling [`Self::insert`]
    /// on each element.
    pub fn insert_batch<'a, I>(&mut self, elements: I)
    where
        I: IntoIterator<Item = UtxoSetCommitmentElement<'a>>,
    {
        let mut batcher = TransparentUtxoSetCommitmentBatcher::new();
        for element in elements {
            batcher.push(self, &element);
        }
        batcher.flush(self);
    }

    /// Removes one transparent output from the accumulator.
    ///
    /// The exact inverse of [`Self::insert`]: subtracts the element's lanes
    /// componentwise modulo `2^16`. Subtracting an element that was never
    /// inserted yields a well-defined accumulator (the additive inverse of its
    /// lanes) rather than an error.
    pub fn subtract(&mut self, element: &UtxoSetCommitmentElement<'_>) {
        let mut scratch = Vec::new();
        self.subtract_into(element, &mut scratch);
    }

    /// Removes one transparent output from the accumulator, reusing `scratch`
    /// for the element preimage to avoid per-element allocations.
    pub fn subtract_into(&mut self, element: &UtxoSetCommitmentElement<'_>, scratch: &mut Vec<u8>) {
        self.combine_lanes_into(element, scratch, u16::wrapping_sub);
    }

    /// Adds every element folded into `other` to this commitment.
    ///
    /// Lanes are summed componentwise modulo `2^16`, so the result commits to
    /// the elements of both commitments, whatever order each was folded in.
    /// Commitments folded on separate threads over disjoint parts of a set
    /// combine into the commitment of the whole set.
    ///
    /// Both commitments must be [`UtxoSetCommitmentScheme::LtHash16ChaCha12Locks`], the
    /// scheme this lane sum belongs to. Otherwise this returns an error and
    /// leaves `self` unchanged.
    pub fn combine(&mut self, other: &Self) -> Result<(), UtxoSetCommitmentSchemeMismatch> {
        if self.scheme != UtxoSetCommitmentScheme::LtHash16ChaCha12Locks
            || other.scheme != UtxoSetCommitmentScheme::LtHash16ChaCha12Locks
        {
            return Err(UtxoSetCommitmentSchemeMismatch {
                target: self.scheme,
                added: other.scheme,
            });
        }
        fold_lanes(&mut self.accumulator, &other.accumulator, u16::wrapping_add);
        Ok(())
    }

    /// Returns the 32-byte display digest, `BLAKE2b-256` of the accumulator.
    #[must_use]
    pub fn display_digest(&self) -> [u8; UTXO_SET_COMMITMENT_DIGEST_LEN] {
        let hash = Params::new()
            .hash_length(UTXO_SET_COMMITMENT_DIGEST_LEN)
            .hash(self.accumulator.as_slice());
        let mut digest = [0u8; UTXO_SET_COMMITMENT_DIGEST_LEN];
        digest.copy_from_slice(hash.as_bytes());
        digest
    }

    fn combine_lanes_into(
        &mut self,
        element: &UtxoSetCommitmentElement<'_>,
        scratch: &mut Vec<u8>,
        combine: impl Fn(u16, u16) -> u16,
    ) {
        encode_utxo_set_commitment_element_into(element, scratch);
        fold_lanes(
            &mut self.accumulator,
            &expand_lthash16_element(&UTXO_SET_COMMITMENT_PERSONAL, scratch),
            combine,
        );
    }
}

/// Streaming 4-way SIMD batcher for [`TransparentUtxoSetCommitment`].
///
/// Encodes incoming commitment elements into four reusable scratch buffers and
/// folds them into the target commitment through [`fold_lthash16_elements`]
/// every four elements and on [`Self::flush`], eliminating per-element
/// allocations while staying bit-for-bit identical to
/// [`TransparentUtxoSetCommitment::insert`].
pub struct TransparentUtxoSetCommitmentBatcher {
    preimages: [Vec<u8>; UTXO_BATCH_LANES],
    len: usize,
}

impl Default for TransparentUtxoSetCommitmentBatcher {
    fn default() -> Self {
        Self::new()
    }
}

impl TransparentUtxoSetCommitmentBatcher {
    /// Creates an empty batcher with four reusable preimage scratch buffers.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            preimages: [Vec::new(), Vec::new(), Vec::new(), Vec::new()],
            len: 0,
        }
    }

    /// Encodes one transparent output into the batch, flushing a 4-way
    /// `LtHash16` batch whenever four elements are buffered.
    ///
    /// Callers must call [`Self::flush`] after the last element so any
    /// buffered tail (`1..=3` elements) is folded into `commitment`.
    pub fn push(
        &mut self,
        commitment: &mut TransparentUtxoSetCommitment,
        element: &UtxoSetCommitmentElement<'_>,
    ) {
        encode_utxo_set_commitment_element_into(element, &mut self.preimages[self.len]);
        self.len += 1;
        if self.len == UTXO_BATCH_LANES {
            self.flush(commitment);
        }
    }

    /// Folds any buffered tail (`1..=3` elements) into `commitment` and resets
    /// the buffered count to zero while keeping scratch capacities for reuse.
    pub fn flush(&mut self, commitment: &mut TransparentUtxoSetCommitment) {
        if self.len == 0 {
            return;
        }
        fold_lthash16_elements(
            &mut commitment.accumulator,
            &UTXO_SET_COMMITMENT_PERSONAL,
            &self.preimages[..self.len],
            u16::wrapping_add,
        );
        self.len = 0;
    }
}

/// Two UTXO set commitments that cannot be combined, because at least one of
/// them is not an [`UtxoSetCommitmentScheme::LtHash16ChaCha12Locks`] commitment.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
#[error(
    "cannot combine a {added:?} UTXO set commitment into a {target:?} one; both must be LtHash16ChaCha12Locks"
)]
pub struct UtxoSetCommitmentSchemeMismatch {
    /// Scheme of the commitment being added to.
    pub target: UtxoSetCommitmentScheme,
    /// Scheme of the commitment being added.
    pub added: UtxoSetCommitmentScheme,
}

/// Combines each little-endian `u16` lane of `lanes` into `accumulator`.
fn fold_lanes(
    accumulator: &mut [u8; UTXO_SET_COMMITMENT_LEN],
    lanes: &[u8; UTXO_SET_COMMITMENT_LEN],
    combine: impl Fn(u16, u16) -> u16,
) {
    let (accumulator_lanes, _) = accumulator.as_chunks_mut::<2>();
    let (other_lanes, _) = lanes.as_chunks::<2>();
    for (accumulator_lane, other_lane) in accumulator_lanes.iter_mut().zip(other_lanes) {
        *accumulator_lane = combine(
            u16::from_le_bytes(*accumulator_lane),
            u16::from_le_bytes(*other_lane),
        )
        .to_le_bytes();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zinder_core::wire::UtxoSetCommitmentLock;
    use zinder_core::{BlockHeight, TransactionId, TransparentOutPoint};

    /// Number of `u16` lanes in the accumulator.
    const COMMITMENT_LANE_COUNT: usize = UTXO_SET_COMMITMENT_LEN / 2;

    struct SampleUtxo {
        txid: [u8; 32],
        output_index: u32,
        value_zat: u64,
        script: Vec<u8>,
        height: u32,
    }

    impl SampleUtxo {
        fn new(index_seed: u8, output_index: u32, value_zat: u64, height: u32) -> Self {
            Self {
                txid: [index_seed; 32],
                output_index,
                value_zat,
                script: vec![0x6a, index_seed, 0xac],
                height,
            }
        }

        fn fold_into(&self, commitment: &mut TransparentUtxoSetCommitment) {
            commitment.insert(&UtxoSetCommitmentElement {
                network_id: 1,
                outpoint: TransparentOutPoint::new(
                    TransactionId::from_bytes(self.txid),
                    self.output_index,
                ),
                value_zat: self.value_zat,
                lock: UtxoSetCommitmentLock::Script(&self.script),
                block_height: BlockHeight::new(self.height),
            });
        }
    }

    #[test]
    fn empty_commitment_is_all_zero() {
        let commitment = TransparentUtxoSetCommitment::empty();
        assert_eq!(
            commitment.accumulator().as_slice(),
            &[0u8; UTXO_SET_COMMITMENT_LEN]
        );
        assert_eq!(
            commitment.scheme(),
            UtxoSetCommitmentScheme::LtHash16ChaCha12Locks
        );
    }

    #[test]
    fn insert_then_subtract_is_identity() {
        let mut commitment = TransparentUtxoSetCommitment::empty();
        let script = vec![0x76, 0xa9, 0x14, 0xff, 0x88, 0xac];
        let outpoint = TransparentOutPoint::new(TransactionId::from_bytes([7u8; 32]), 3);
        let lthash_element = UtxoSetCommitmentElement {
            network_id: 1,
            outpoint,
            value_zat: 12_345,
            lock: UtxoSetCommitmentLock::Script(&script),
            block_height: BlockHeight::new(900),
        };
        commitment.insert(&lthash_element);
        assert_ne!(commitment, TransparentUtxoSetCommitment::empty());
        commitment.subtract(&lthash_element);
        assert_eq!(commitment, TransparentUtxoSetCommitment::empty());
    }

    #[test]
    fn fold_is_order_independent() {
        let elements = [
            SampleUtxo::new(1, 0, 100, 10),
            SampleUtxo::new(2, 1, 200, 20),
            SampleUtxo::new(3, 2, 300, 30),
            SampleUtxo::new(4, 3, 400, 40),
        ];
        let mut forward = TransparentUtxoSetCommitment::empty();
        for element in &elements {
            element.fold_into(&mut forward);
        }
        let mut reverse = TransparentUtxoSetCommitment::empty();
        for element in elements.iter().rev() {
            element.fold_into(&mut reverse);
        }
        assert_eq!(forward, reverse);
    }

    #[test]
    fn union_equals_sum_of_subcommitments() {
        let left = SampleUtxo::new(11, 0, 1, 1);
        let right = SampleUtxo::new(22, 1, 2, 2);

        let mut union = TransparentUtxoSetCommitment::empty();
        left.fold_into(&mut union);
        right.fold_into(&mut union);

        let mut summed = TransparentUtxoSetCommitment::empty();
        left.fold_into(&mut summed);
        let mut second = TransparentUtxoSetCommitment::empty();
        right.fold_into(&mut second);
        for lane_index in 0..COMMITMENT_LANE_COUNT {
            let byte_index = lane_index * 2;
            let summed_lane = u16::from_le_bytes([
                summed.accumulator[byte_index],
                summed.accumulator[byte_index + 1],
            ]);
            let second_lane = u16::from_le_bytes([
                second.accumulator[byte_index],
                second.accumulator[byte_index + 1],
            ]);
            let combined = summed_lane.wrapping_add(second_lane).to_le_bytes();
            summed.accumulator[byte_index] = combined[0];
            summed.accumulator[byte_index + 1] = combined[1];
        }
        assert_eq!(union, summed);
    }

    #[test]
    fn combined_partial_commitments_equal_the_serial_fold_for_every_split()
    -> Result<(), UtxoSetCommitmentSchemeMismatch> {
        const PARTS: usize = 3;
        let elements: Vec<SampleUtxo> = (0..5u8)
            .map(|seed| {
                SampleUtxo::new(
                    seed.wrapping_mul(37).wrapping_add(1),
                    u32::from(seed),
                    u64::from(seed) * 1_000 + 7,
                    u32::from(seed) * 3 + 1,
                )
            })
            .collect();
        let mut serial = TransparentUtxoSetCommitment::empty();
        for element in &elements {
            element.fold_into(&mut serial);
        }
        let split_count = PARTS.pow(u32::try_from(elements.len()).unwrap_or(u32::MAX));
        for split in 0..split_count {
            let mut parts: [TransparentUtxoSetCommitment; PARTS] =
                core::array::from_fn(|_| TransparentUtxoSetCommitment::empty());
            let mut assignment = split;
            for element in &elements {
                element.fold_into(&mut parts[assignment % PARTS]);
                assignment /= PARTS;
            }
            let [mut combined, middle, last] = parts;
            combined.combine(&last)?;
            combined.combine(&middle)?;
            assert_eq!(combined, serial, "split {split}");
        }
        Ok(())
    }

    #[test]
    fn combining_an_empty_commitment_changes_nothing() -> Result<(), UtxoSetCommitmentSchemeMismatch>
    {
        let mut commitment = TransparentUtxoSetCommitment::empty();
        SampleUtxo::new(9, 1, 5, 2).fold_into(&mut commitment);
        let before = commitment.clone();
        commitment.combine(&TransparentUtxoSetCommitment::empty())?;
        assert_eq!(commitment, before);
        Ok(())
    }

    #[test]
    fn combine_refuses_a_commitment_of_another_scheme_without_changing_the_target() {
        let mut lthash = TransparentUtxoSetCommitment::empty();
        SampleUtxo::new(9, 1, 5, 2).fold_into(&mut lthash);
        let unspecified = TransparentUtxoSetCommitment::from_parts(
            UtxoSetCommitmentScheme::Unspecified,
            lthash.accumulator(),
        )
        .unwrap_or_default();
        let before = lthash.clone();
        assert_eq!(
            lthash.combine(&unspecified),
            Err(UtxoSetCommitmentSchemeMismatch {
                target: UtxoSetCommitmentScheme::LtHash16ChaCha12Locks,
                added: UtxoSetCommitmentScheme::Unspecified,
            })
        );
        assert_eq!(lthash, before);
        let mut target = unspecified.clone();
        assert!(target.combine(&before).is_err());
        assert_eq!(target, unspecified);
    }

    /// Checks digests from an independent implementation.
    ///
    /// `reference_expansion.py` in the accumulator scheme evidence, with the
    /// lock-tagged element encoding, computed them with Python's standard
    /// `hashlib.blake2b` and its own `ChaCha12`.
    #[test]
    fn display_digest_matches_reference_for_known_set() {
        let script = {
            let mut script = vec![0x76, 0xa9, 0x14];
            script.extend(std::iter::repeat_n(0xab, 20));
            script.extend_from_slice(&[0x88, 0xac]);
            script
        };
        let mut txid = [0u8; 32];
        for (index, byte) in txid.iter_mut().enumerate() {
            *byte = u8::try_from(index).unwrap_or(0);
        }
        let outpoint = TransparentOutPoint::new(TransactionId::from_bytes(txid), 2);
        let mut script_commitment = TransparentUtxoSetCommitment::empty();
        script_commitment.insert(&UtxoSetCommitmentElement {
            network_id: 1,
            outpoint,
            value_zat: 50_000,
            lock: UtxoSetCommitmentLock::Script(&script),
            block_height: BlockHeight::new(419_200),
        });
        assert_eq!(
            hex::encode(script_commitment.display_digest()),
            "18226ceb10c889953d3284291bd673d24931a5fda7052db465c67053d8cfbac1"
        );
        let mut post_quantum_commitment = TransparentUtxoSetCommitment::empty();
        post_quantum_commitment.insert(&UtxoSetCommitmentElement {
            network_id: 3,
            outpoint,
            value_zat: 10_000_000,
            lock: UtxoSetCommitmentLock::PostQuantum {
                format: 0,
                scheme: 1,
                commitment: &[0x5c; 32],
            },
            block_height: BlockHeight::new(111),
        });
        assert_eq!(
            hex::encode(post_quantum_commitment.display_digest()),
            "86de1e3374ab144f7c0e8728e2aba7b041b7763d54b3d8cba1cd190ff6679821"
        );
    }

    #[test]
    fn scheme_id_round_trips() {
        assert_eq!(
            UtxoSetCommitmentScheme::from_id(0),
            Some(UtxoSetCommitmentScheme::Unspecified)
        );
        assert_eq!(
            UtxoSetCommitmentScheme::from_id(1),
            Some(UtxoSetCommitmentScheme::LtHash16ChaCha12Locks)
        );
        assert_eq!(UtxoSetCommitmentScheme::from_id(2), None);
        assert_eq!(UtxoSetCommitmentScheme::LtHash16ChaCha12Locks.id(), 1);
    }

    #[test]
    fn batched_insert_matches_serial_bit_for_bit_across_all_tails() {
        let pq_commitments: Vec<[u8; 32]> = (0..40u8).map(|i| [i; 32]).collect();
        for count in [0_usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 15, 16, 17, 33] {
            let scripts: Vec<Vec<u8>> = (0..count).map(|i| vec![0x76; (i * 7) % 40]).collect();
            let elements: Vec<UtxoSetCommitmentElement<'_>> = (0..count)
                .map(|i| {
                    let seed = u8::try_from(i & 0xff).unwrap_or(0);
                    let index_u32 = u32::try_from(i).unwrap_or(0);
                    let lock = if i % 5 == 4 {
                        UtxoSetCommitmentLock::PostQuantum {
                            format: 0,
                            scheme: seed % 4,
                            commitment: &pq_commitments[i % pq_commitments.len()],
                        }
                    } else {
                        UtxoSetCommitmentLock::Script(&scripts[i])
                    };
                    UtxoSetCommitmentElement {
                        network_id: 1,
                        outpoint: TransparentOutPoint::new(
                            TransactionId::from_bytes([seed; 32]),
                            index_u32,
                        ),
                        value_zat: u64::from(index_u32) * 1_000 + 1,
                        lock,
                        block_height: BlockHeight::new(index_u32 + 1),
                    }
                })
                .collect();

            let mut serial = TransparentUtxoSetCommitment::empty();
            for element in &elements {
                serial.insert(element);
            }

            let mut via_batch = TransparentUtxoSetCommitment::empty();
            via_batch.insert_batch(elements.iter().copied());
            assert_eq!(via_batch, serial, "insert_batch mismatch for count {count}");

            let mut via_batcher = TransparentUtxoSetCommitment::empty();
            let mut batcher = TransparentUtxoSetCommitmentBatcher::new();
            for element in &elements {
                batcher.push(&mut via_batcher, element);
            }
            batcher.flush(&mut via_batcher);
            assert_eq!(via_batcher, serial, "batcher mismatch for count {count}");
        }
    }

    #[test]
    fn insert_into_and_subtract_into_reuse_scratch_without_reallocation() {
        let script = vec![0x76; 25];
        let mut scratch = Vec::with_capacity(128);
        let ptr_before = scratch.as_ptr();
        let cap_before = scratch.capacity();

        let mut commitment = TransparentUtxoSetCommitment::empty();
        for i in 0..32u32 {
            let element = UtxoSetCommitmentElement {
                network_id: 1,
                outpoint: TransparentOutPoint::new(
                    TransactionId::from_bytes([u8::try_from(i).unwrap_or(0); 32]),
                    i,
                ),
                value_zat: u64::from(i) * 500,
                lock: UtxoSetCommitmentLock::Script(&script),
                block_height: BlockHeight::new(i + 1),
            };
            commitment.insert_into(&element, &mut scratch);
            commitment.subtract_into(&element, &mut scratch);
        }
        assert_eq!(commitment, TransparentUtxoSetCommitment::empty());
        assert_eq!(scratch.as_ptr(), ptr_before);
        assert_eq!(scratch.capacity(), cap_before);
    }
}
