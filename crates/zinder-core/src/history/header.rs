use super::HistoryError;
use crate::{BlockHeaderArtifact, wire::encode_internal_block_hash};
use sha2::{Digest, Sha256};

const FIXED_HEADER_LEN: usize = 140;

// Regtest producers can serialize either supported solution size. The wallet
// independently checks the actual network parameters and proof of work.
pub(super) fn split_header(raw: &[u8]) -> Result<(&[u8], &[u8]), HistoryError> {
    let (prefix, len) = match raw.get(FIXED_HEADER_LEN..) {
        Some([36, ..]) => (1, 36),
        Some([253, 64, 5, ..]) => (3, 1344),
        _ => return Err(HistoryError::InvalidHeader),
    };
    let start = FIXED_HEADER_LEN + prefix;
    let header = raw.get(..start + len).ok_or(HistoryError::InvalidHeader)?;
    Ok((header, &header[start..]))
}

/// Copies just the Equihash solution from a block's consensus header.
///
/// # Errors
///
/// Refuses truncated headers or a noncanonical or unsupported solution length.
pub fn extract_solution(raw_block: &[u8]) -> Result<Vec<u8>, HistoryError> {
    Ok(split_header(raw_block)?.1.to_vec())
}

/// Reconstructs a header and checks the hash against its block identity.
///
/// # Errors
///
/// Refuses invalid solution lengths, timestamps, and inconsistent header facts.
pub fn consensus_header_from_solution(
    header: &BlockHeaderArtifact,
    solution: &[u8],
) -> Result<Vec<u8>, HistoryError> {
    let size: &[u8] = match solution.len() {
        36 => &[36],
        1344 => &[253, 64, 5],
        _ => return Err(HistoryError::InvalidHeader),
    };
    let time = u32::try_from(header.block_time).map_err(|_| HistoryError::InvalidHeader)?;
    let mut bytes = Vec::with_capacity(FIXED_HEADER_LEN + size.len() + solution.len());
    bytes.extend(header.version.to_le_bytes());
    bytes.extend(encode_internal_block_hash(header.parent_hash));
    bytes.extend(header.merkle_root_hash);
    bytes.extend(header.commitment_bytes);
    bytes.extend(time.to_le_bytes());
    bytes.extend(header.bits.to_le_bytes());
    bytes.extend(header.nonce);
    bytes.extend(size);
    bytes.extend(solution);
    let hash: [u8; 32] = Sha256::digest(Sha256::digest(&bytes)).into();
    if hash != encode_internal_block_hash(header.block_hash) {
        return Err(HistoryError::InvalidHeader);
    }
    Ok(bytes)
}

/// Checks the consensus header prefix of a block against all typed fields.
///
/// # Errors
///
/// Refuses malformed framing, a hash mismatch, or any inconsistent field.
pub fn consensus_header_from_block(
    header: &BlockHeaderArtifact,
    block: &[u8],
) -> Result<Vec<u8>, HistoryError> {
    let (prefix, solution) = split_header(block)?;
    let bytes = consensus_header_from_solution(header, solution)?;
    if bytes != prefix {
        return Err(HistoryError::InvalidHeader);
    }
    Ok(bytes)
}
