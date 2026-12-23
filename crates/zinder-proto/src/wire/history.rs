use zinder_core::{
    BlockHeight, ConsensusBranchId,
    history::{
        CompactBlockWitness, HistoryEpoch, HistoryEpochProof, HistoryError, HistoryPath,
        HistoryProof, HistoryVersion, MAX_HISTORY_NODE_BYTES,
    },
};

use crate::{
    MAX_HISTORY_PROOF_HEADERS, MAX_HISTORY_PROOF_LEAVES, MAX_HISTORY_PROOF_NODES, v1::chain,
};

/// Moves the complementary bytes for a single height into the wire response.
#[must_use]
pub fn encode_compact_witness(block: CompactBlockWitness) -> chain::CompactBlockWitness {
    chain::CompactBlockWitness {
        height: block.height.value(),
        bits: block.bits,
        final_roots: block.final_roots,
        transactions: block.transactions,
    }
}

/// Decodes untrusted bytes. The scan verifier checks their length and contents.
#[must_use]
pub fn decode_compact_witness(block: chain::CompactBlockWitness) -> CompactBlockWitness {
    CompactBlockWitness {
        height: BlockHeight::new(block.height),
        bits: block.bits,
        final_roots: block.final_roots,
        transactions: block.transactions,
    }
}

/// Moves the proof's consensus bytes into its wire representation.
#[must_use]
pub fn encode_history_proof(proof: HistoryProof) -> Vec<chain::HistoryEpochProof> {
    proof
        .epochs
        .into_iter()
        .map(|section| chain::HistoryEpochProof {
            start_height: section.epoch.start.value(),
            consensus_branch_id: section.epoch.branch_id.value(),
            node_version: match section.epoch.version {
                HistoryVersion::V1 => 1,
                HistoryVersion::V2 => 2,
                HistoryVersion::V3 => 3,
            },
            committing_height: section.committing_height.value(),
            consensus_header: section.header,
            auth_data_root: section.auth_data_root.map(Vec::from),
            peaks: section.peaks,
            paths: section
                .paths
                .into_iter()
                .map(|path| chain::HistoryPath {
                    height: path.height.value(),
                    leaf: path.leaf,
                    siblings: path.siblings,
                })
                .collect(),
        })
        .collect()
}

/// Decodes bounded, unverified evidence. Callers must still check it against
/// the requested leaves, trusted activation schedule, and anchor.
///
/// # Errors
///
/// Rejects malformed fields and excessive work. A node version above the ones
/// this release reads is [`HistoryError::UnsupportedEncoding`].
pub fn decode_history_proof(
    sections: Vec<chain::HistoryEpochProof>,
) -> Result<HistoryProof, HistoryError> {
    if sections.is_empty() {
        return Err(HistoryError::InvalidProof);
    }
    if sections.len() > MAX_HISTORY_PROOF_HEADERS {
        return Err(HistoryError::TooLarge);
    }
    let mut remaining = MAX_HISTORY_PROOF_NODES;
    let mut epochs = Vec::with_capacity(sections.len());
    for section in sections {
        if section.paths.is_empty() || section.peaks.is_empty() {
            return Err(HistoryError::InvalidProof);
        }
        // Every later epoch may need one more path for the activation block.
        if section.paths.len() > MAX_HISTORY_PROOF_LEAVES + 1 {
            return Err(HistoryError::TooLarge);
        }
        if !matches!(section.consensus_header.len(), 177 | 1487) {
            return Err(HistoryError::InvalidHeader);
        }
        let version = match section.node_version {
            1 => HistoryVersion::V1,
            2 => HistoryVersion::V2,
            3 => HistoryVersion::V3,
            0 => return Err(HistoryError::InvalidProof),
            _ => return Err(HistoryError::UnsupportedEncoding),
        };
        let nodes = section.peaks.iter().chain(
            section
                .paths
                .iter()
                .flat_map(|path| std::iter::once(&path.leaf).chain(&path.siblings)),
        );
        for node in nodes {
            remaining = remaining.checked_sub(1).ok_or(HistoryError::TooLarge)?;
            if !(1..=MAX_HISTORY_NODE_BYTES).contains(&node.len()) {
                return Err(HistoryError::InvalidNode);
            }
        }
        epochs.push(HistoryEpochProof {
            epoch: HistoryEpoch {
                start: BlockHeight::new(section.start_height),
                branch_id: ConsensusBranchId::new(section.consensus_branch_id),
                version,
            },
            committing_height: BlockHeight::new(section.committing_height),
            header: section.consensus_header,
            auth_data_root: section
                .auth_data_root
                .map(TryInto::try_into)
                .transpose()
                .map_err(|_| HistoryError::InvalidProof)?,
            peaks: section.peaks,
            paths: section
                .paths
                .into_iter()
                .map(|path| HistoryPath {
                    height: BlockHeight::new(path.height),
                    leaf: path.leaf,
                    siblings: path.siblings,
                })
                .collect(),
        });
    }
    Ok(HistoryProof { epochs })
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::*;

    fn section() -> chain::HistoryEpochProof {
        chain::HistoryEpochProof {
            start_height: 3,
            consensus_branch_id: 0xc2d6_d0b4,
            node_version: 2,
            committing_height: 5,
            consensus_header: vec![0x42; 1487],
            auth_data_root: Some(vec![0x81; 32]),
            peaks: vec![vec![0x33; 200]],
            paths: vec![chain::HistoryPath {
                height: 4,
                leaf: vec![0x11; 210],
                siblings: vec![vec![0x22; 210]],
            }],
        }
    }

    #[test]
    fn history_consensus_bytes_survive_the_wire() -> Result<(), Box<dyn std::error::Error>> {
        let wire = section();
        let decoded = chain::HistoryEpochProof::decode(wire.encode_to_vec().as_slice())?;
        let proof = decode_history_proof(vec![decoded])?;
        assert_eq!(encode_history_proof(proof), vec![wire]);
        Ok(())
    }

    #[test]
    fn only_a_node_version_above_the_known_ones_reads_as_newer() {
        for (version, refusal) in [
            (0, HistoryError::InvalidProof),
            (4, HistoryError::UnsupportedEncoding),
            (u32::MAX, HistoryError::UnsupportedEncoding),
        ] {
            let mut wire = section();
            wire.node_version = version;
            assert_eq!(decode_history_proof(vec![wire]), Err(refusal));
        }
    }

    #[test]
    fn history_decode_bounds_the_aggregate_work() {
        let mut epoch = section();
        epoch.paths[0].siblings = vec![vec![1]; MAX_HISTORY_PROOF_NODES / 2];
        assert_eq!(
            decode_history_proof(vec![epoch.clone(), epoch]),
            Err(HistoryError::TooLarge)
        );
        let mut malformed = section();
        malformed.auth_data_root = Some(vec![0; 31]);
        assert_eq!(
            decode_history_proof(vec![malformed]),
            Err(HistoryError::InvalidProof)
        );
    }
}
