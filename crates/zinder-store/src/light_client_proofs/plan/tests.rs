use zinder_core::{
    BlockHeight, ConsensusBranchId,
    history::{HistoryAppend, HistoryEpoch, HistoryError, HistoryVersion},
};

use super::{Node, Path, Row, peaks};
use crate::light_client_proofs::{MAX_LEVELS, encode_row};

const EPOCH: HistoryEpoch = HistoryEpoch {
    start: BlockHeight::new(903_000),
    branch_id: ConsensusBranchId::new(0xf5b9_230b),
    version: HistoryVersion::V1,
};

// Build the forest by carrying adjacent equal-sized trees instead of computing
// positions from a leaf's bits. Each merge records both children's witnesses.
fn append(forest: &mut Vec<Node>, paths: &mut [Vec<Node>], height: BlockHeight) {
    let mut right = Node {
        end: height,
        level: 0,
    };
    while forest.last().is_some_and(|left| left.level == right.level) {
        let Some(left) = forest.pop() else { break };
        let end = (right.end.value() - EPOCH.start.value() + 1) as usize;
        let width = 1 << right.level;
        for path in &mut paths[end - 2 * width..end - width] {
            path.push(right);
        }
        for path in &mut paths[end - width..end] {
            path.push(left);
        }
        right.level += 1;
    }
    forest.push(right);
}

#[test]
fn planned_peaks_and_siblings_match_incremental_tree_merges() -> Result<(), HistoryError> {
    let mut forest = Vec::new();
    let mut paths = Vec::new();
    for offset in 0..4096 {
        let through = BlockHeight::new(EPOCH.start.value() + offset);
        paths.push(Vec::new());
        append(&mut forest, &mut paths, through);
        let planned = peaks(EPOCH, through)?;
        assert_eq!(planned, forest);
        for (index, expected) in paths.iter().enumerate() {
            if offset >= 128
                && !(offset + 1).is_power_of_two()
                && index != 0
                && index + 1 != paths.len()
                && index != paths.len() / 2
            {
                continue;
            }
            let at = BlockHeight::new(
                EPOCH.start.value()
                    + u32::try_from(index).map_err(|_| HistoryError::InvalidLeaf)?,
            );
            let path = Path::new(at, &planned)?;
            assert_eq!(path.leaf.end, at);
            assert_eq!(
                path.siblings, *expected,
                "height {at:?} through {through:?}"
            );
        }
    }
    Ok(())
}

#[test]
fn path_addresses_stay_in_range_at_maximum_height() -> Result<(), HistoryError> {
    let epoch = HistoryEpoch {
        start: BlockHeight::new(1),
        ..EPOCH
    };
    let through = BlockHeight::new(u32::MAX);
    let forest = peaks(epoch, through)?;
    assert_eq!(forest.len(), u32::BITS as usize);
    assert_eq!(Path::new(through, &forest)?.siblings.len(), 0);
    let first = Path::new(epoch.start, &forest)?;
    assert_eq!(first.siblings.len(), 31);
    assert_eq!(
        first.siblings.last().map(|n| n.end),
        Some(BlockHeight::new(1 << 31))
    );
    assert_eq!(
        peaks(EPOCH, BlockHeight::new(1)),
        Err(HistoryError::InvalidSequence)
    );
    Ok(())
}

#[test]
fn a_well_formed_row_must_match_the_active_version_and_completed_subtrees()
-> Result<(), HistoryError> {
    let append = HistoryAppend {
        epoch: Some(EPOCH),
        auth_data_root: None,
        nodes: vec![vec![3; 200], vec![4; 202]],
    };
    let bytes = encode_row(&append, None)?;
    let row = Row::decode(&bytes)?;
    let second = BlockHeight::new(EPOCH.start.value() + 1);
    row.check_epoch(EPOCH, second)?;
    let orchard = HistoryEpoch {
        version: HistoryVersion::V2,
        ..EPOCH
    };
    assert_eq!(
        row.check_epoch(orchard, second),
        Err(HistoryError::InvalidNode)
    );
    for offset in [0, 2, 3] {
        let height = BlockHeight::new(EPOCH.start.value() + offset);
        assert_eq!(
            row.check_epoch(EPOCH, height),
            Err(HistoryError::InvalidNode)
        );
    }
    Ok(())
}

#[test]
fn row_framing_rejects_truncation_trailing_bytes_and_bad_lengths() -> Result<(), HistoryError> {
    for version in [HistoryVersion::V1, HistoryVersion::V2, HistoryVersion::V3] {
        let auth = (version != HistoryVersion::V1).then_some([7; 32]);
        let append = HistoryAppend {
            epoch: Some(HistoryEpoch { version, ..EPOCH }),
            auth_data_root: auth,
            nodes: vec![vec![3; 200], vec![4; 202]],
        };
        let solution = [9; 36];
        let bytes = encode_row(&append, Some(&solution))?;
        let row = Row::decode(&bytes)?;
        assert_eq!(row.nodes, append.nodes);
        assert_eq!(row.version, Some(version));
        assert_eq!(row.auth, auth);
        assert_eq!(row.solution, Some(solution.as_slice()));
        for cut in 0..bytes.len() {
            assert!(Row::decode(&bytes[..cut]).is_err());
        }
        let length_offset = if auth.is_some() { 37 } else { 5 };
        for offset in [0, 1, 2, 3, 4, length_offset, length_offset + 1] {
            let mut corrupted = bytes.clone();
            corrupted[offset] = 0xff;
            assert!(Row::decode(&corrupted).is_err());
        }
        let mut extra = bytes;
        extra.push(0);
        assert!(Row::decode(&extra).is_err());
    }
    Ok(())
}

#[test]
fn row_size_and_epoch_must_agree_even_when_all_fields_fit() -> Result<(), HistoryError> {
    let mut append = HistoryAppend {
        epoch: None,
        auth_data_root: None,
        nodes: Vec::new(),
    };
    let empty = encode_row(&append, None)?;
    assert_eq!(Row::decode(&empty)?.version, None);
    assert_eq!(Row::decode(&empty)?.solution, None);
    assert!(Row::decode(&encode_row(&append, Some(&[1; 37]))?).is_err());

    append.epoch = Some(EPOCH);
    assert!(Row::decode(&encode_row(&append, None)?).is_err());
    append.nodes = vec![vec![3]; MAX_LEVELS];
    let last = encode_row(&append, None)?;
    assert_eq!(Row::decode(&last)?.nodes.len(), MAX_LEVELS);
    append.nodes.push(vec![3]);
    assert!(Row::decode(&encode_row(&append, None)?).is_err());
    append.epoch = None;
    append.nodes.truncate(1);
    assert!(Row::decode(&encode_row(&append, None)?).is_err());
    Ok(())
}

#[test]
fn node_prefixes_must_end_at_the_declared_solution() -> Result<(), HistoryError> {
    let append = HistoryAppend {
        epoch: Some(HistoryEpoch {
            version: HistoryVersion::V3,
            ..EPOCH
        }),
        auth_data_root: Some([7; 32]),
        nodes: vec![vec![3; 200], vec![4; 202]],
    };
    let bytes = encode_row(&append, Some(&[9; 1_344]))?;
    let boundary = bytes.len() - 1_344;
    let prefix = Row::decode_prefix(&bytes[..boundary], 1_344)?;
    assert_eq!(prefix.nodes, append.nodes);
    assert_eq!(prefix.auth, append.auth_data_root);
    assert_eq!(prefix.solution, None);
    assert!(Row::decode(&bytes[..boundary]).is_err());
    assert!(Row::decode_prefix(&bytes[..boundary], 36).is_err());
    assert!(Row::decode_prefix(&bytes[..boundary - 1], 1_344).is_err());
    assert!(Row::decode_prefix(&bytes[..=boundary], 1_344).is_err());
    assert!(Row::decode_prefix(&bytes, 1_344).is_err());
    assert!(Row::decode_prefix(&bytes, 36).is_err());
    assert!(Row::decode_prefix(&encode_row(&append, None)?, 1_344).is_err());
    Ok(())
}
