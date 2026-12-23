use eyre::{Result, ensure, eyre};
use primitive_types::U256;
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use zcash_history::{Entry, NodeData, NodeDataV2, NodeDataV3, Tree, V1, V2, V3, Version};

use super::difficulty::{block_work, expanded_target, target_limit};
use super::header::{ConsensusHeader, WorkFault};
use super::node::{HistoryNode, history_root};
use super::reader::{Malformed, Reader, put_compact_size};
use super::{
    ExpectedEpoch, HistoryVerificationError, bag_peaks, check_path, decode_peaks, verify_history,
};
use crate::history::{HistoryEpoch, HistoryEpochProof, HistoryPath, HistoryProof, HistoryVersion};
use crate::{
    BlockHash, BlockHeight, BlockId, ConsensusBranchId, FinalNoteCommitmentRoot, Network,
    NetworkUpgradeActivation, NetworkUpgradeActivations,
};

/// Genuine Mainnet proof crossing the NU7 activation; see its `description`.
const MAINNET_FIXTURE: &str =
    include_str!("../../../tests/fixtures/history-proof/mainnet-nu7-crossing.json");

pub(super) const ANCHOR: u32 = 3_593_347;
pub(super) const NU7_ACTIVATION: u32 = 3_543_405;
pub(super) const NU63_LEAF: u32 = 3_543_404;
pub(super) const NU7_LEAF: u32 = 3_593_346;

pub(super) struct Fixture {
    pub(super) schedule: NetworkUpgradeActivations,
    pub(super) anchor: BlockId,
    pub(super) proof: HistoryProof,
    expected: Vec<ExpectedBlock>,
}

struct ExpectedBlock {
    id: BlockId,
    time: u32,
    sapling: [u8; 32],
    orchard: [u8; 32],
    ironwood: [u8; 32],
}

fn field<'a>(json: &'a Value, key: &str) -> Result<&'a Value> {
    json.get(key).ok_or_else(|| eyre!("fixture omits {key}"))
}

fn number(json: &Value, key: &str) -> Result<u32> {
    let wide = field(json, key)?
        .as_u64()
        .ok_or_else(|| eyre!("fixture {key} is not a number"))?;
    Ok(u32::try_from(wide)?)
}

fn bytes(json: &Value) -> Result<Vec<u8>> {
    let text = json
        .as_str()
        .ok_or_else(|| eyre!("fixture bytes are not hex"))?;
    Ok(hex::decode(text)?)
}

fn hash(json: &Value, key: &str) -> Result<[u8; 32]> {
    bytes(field(json, key)?)?
        .try_into()
        .map_err(|_| eyre!("fixture {key} is not 32 bytes"))
}

fn list<'a>(json: &'a Value, key: &str) -> Result<&'a Vec<Value>> {
    field(json, key)?
        .as_array()
        .ok_or_else(|| eyre!("fixture {key} is not a list"))
}

fn byte_list(json: &Value, key: &str) -> Result<Vec<Vec<u8>>> {
    list(json, key)?.iter().map(bytes).collect()
}

fn height(json: &Value, key: &str) -> Result<BlockHeight> {
    number(json, key).map(BlockHeight::new)
}

pub(super) fn load_fixture() -> Result<Fixture> {
    let json: Value = serde_json::from_str(MAINNET_FIXTURE)?;
    let activations = list(&json, "activations")?
        .iter()
        .map(|activation| {
            Ok(NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(number(activation, "branch_id")?),
                activation_height: height(activation, "height")?,
                name: field(activation, "name")?
                    .as_str()
                    .ok_or_else(|| eyre!("activation name is not text"))?
                    .to_owned(),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let anchor = field(&json, "anchor")?;
    let epochs = list(&json, "epochs")?
        .iter()
        .map(load_epoch)
        .collect::<Result<Vec<_>>>()?;
    let expected = list(&json, "expected")?
        .iter()
        .map(|block| {
            Ok(ExpectedBlock {
                id: BlockId::new(
                    height(block, "height")?,
                    BlockHash::from_bytes(hash(block, "hash")?),
                ),
                time: number(block, "time")?,
                sapling: hash(block, "sapling")?,
                orchard: hash(block, "orchard")?,
                ironwood: hash(block, "ironwood")?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Fixture {
        schedule: NetworkUpgradeActivations::new(Network::ZcashMainnet, activations)?,
        anchor: BlockId::new(
            height(anchor, "height")?,
            BlockHash::from_bytes(hash(anchor, "hash")?),
        ),
        proof: HistoryProof { epochs },
        expected,
    })
}

fn load_epoch(epoch: &Value) -> Result<HistoryEpochProof> {
    ensure!(
        number(epoch, "version")? == 3,
        "fixture epochs use V3 nodes"
    );
    let paths = list(epoch, "paths")?
        .iter()
        .map(|path| {
            Ok(HistoryPath {
                height: height(path, "height")?,
                leaf: bytes(field(path, "leaf")?)?,
                siblings: byte_list(path, "siblings")?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(HistoryEpochProof {
        epoch: HistoryEpoch {
            start: height(epoch, "start")?,
            branch_id: ConsensusBranchId::new(number(epoch, "branch_id")?),
            version: HistoryVersion::V3,
        },
        committing_height: height(epoch, "committing_height")?,
        header: bytes(field(epoch, "header")?)?,
        auth_data_root: Some(hash(epoch, "auth_data_root")?),
        peaks: byte_list(epoch, "peaks")?,
        paths,
    })
}

pub(super) fn heights(values: &[u32]) -> Vec<BlockHeight> {
    values.iter().copied().map(BlockHeight::new).collect()
}

pub(super) fn sha256d(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(Sha256::digest(bytes)).into()
}

fn verify(fixture: &Fixture, requested: &[u32]) -> Result<Vec<super::VerifiedHistoryBlock>> {
    Ok(verify_history(
        &fixture.schedule,
        fixture.anchor,
        &heights(requested),
        &fixture.proof,
    )?)
}

/// Verifies `proof` and returns the refusal, failing if it verifies.
pub(super) fn refusal(
    fixture: &Fixture,
    anchor: BlockId,
    requested: &[u32],
    proof: &HistoryProof,
) -> Result<HistoryVerificationError> {
    verify_history(&fixture.schedule, anchor, &heights(requested), proof)
        .err()
        .ok_or_else(|| eyre!("altered proof verified"))
}

pub(super) fn edited(fixture: &Fixture, edit: impl FnOnce(&mut HistoryProof)) -> HistoryProof {
    let mut proof = fixture.proof.clone();
    edit(&mut proof);
    proof
}

#[test]
fn verifies_mainnet_blocks_across_an_activation() -> Result<()> {
    let fixture = load_fixture()?;
    let verified = verify(&fixture, &[NU7_LEAF, NU63_LEAF])?;

    let order: Vec<_> = verified
        .iter()
        .map(|block| block.block_id().height)
        .collect();
    assert_eq!(order, heights(&[NU7_LEAF, NU63_LEAF]));
    for block in &verified {
        let expected = fixture
            .expected
            .iter()
            .find(|expected| expected.id == block.block_id())
            .ok_or_else(|| eyre!("verified an unexpected block"))?;
        let roots = block.roots();
        assert_eq!(block.anchor(), fixture.anchor);
        assert_eq!(block.block_time(), expected.time);
        assert_eq!(
            (roots.height, roots.block_hash),
            (expected.id.height, expected.id.hash)
        );
        assert_eq!(
            roots.sapling.map(FinalNoteCommitmentRoot::as_bytes),
            Some(expected.sapling)
        );
        assert_eq!(
            roots.orchard.map(FinalNoteCommitmentRoot::as_bytes),
            Some(expected.orchard)
        );
        assert_eq!(
            roots.ironwood.map(FinalNoteCommitmentRoot::as_bytes),
            Some(expected.ironwood)
        );
    }
    Ok(())
}

#[test]
fn verifies_a_requested_activation_block_through_its_link() -> Result<()> {
    let fixture = load_fixture()?;
    let verified = verify(&fixture, &[NU63_LEAF, NU7_LEAF, NU7_ACTIVATION])?;

    let activation_header = &fixture.proof.epochs[0].header;
    let activation = &verified[2];
    assert_eq!(
        activation.block_id(),
        BlockId::new(
            BlockHeight::new(NU7_ACTIVATION),
            BlockHash::from_bytes(sha256d(activation_header)),
        )
    );
    let time: [u8; 4] = activation_header[100..104].try_into()?;
    assert_eq!(activation.block_time(), u32::from_le_bytes(time));
    Ok(())
}

#[test]
fn verifies_a_proof_within_one_tree() -> Result<()> {
    let fixture = load_fixture()?;
    let single_tree = edited(&fixture, |proof| {
        proof.epochs.remove(0);
    });
    let verified = verify_history(
        &fixture.schedule,
        fixture.anchor,
        &heights(&[NU7_LEAF, NU7_ACTIVATION]),
        &single_tree,
    )?;
    assert_eq!(verified.len(), 2);

    let leaf_only = edited(&fixture, |proof| {
        proof.epochs.remove(0);
        proof.epochs[0].paths.remove(0);
    });
    let verified = verify_history(
        &fixture.schedule,
        fixture.anchor,
        &heights(&[NU7_LEAF]),
        &leaf_only,
    )?;
    assert_eq!(verified.len(), 1);
    Ok(())
}

#[test]
fn rejects_invalid_requests() -> Result<()> {
    let fixture = load_fixture()?;
    let proof = &fixture.proof;
    let anchor = fixture.anchor;
    let nine: Vec<u32> = (NU7_LEAF - 8..=NU7_LEAF).collect();
    for requested in [&[][..], nine.as_slice(), &[NU7_LEAF, NU63_LEAF, NU7_LEAF]] {
        assert_eq!(
            refusal(&fixture, anchor, requested, proof)?,
            HistoryVerificationError::InvalidRequest
        );
    }
    for outside in [ANCHOR, ANCHOR + 1, 902_999, 0] {
        assert_eq!(
            refusal(&fixture, anchor, &[NU7_LEAF, outside], proof)?,
            HistoryVerificationError::HeightOutsideHistory {
                height: BlockHeight::new(outside),
            }
        );
    }
    Ok(())
}

#[test]
fn rejects_a_proof_for_another_anchor() -> Result<()> {
    let fixture = load_fixture()?;
    let requested = [NU7_LEAF, NU63_LEAF];
    let mut wrong_hash = fixture.anchor.hash.as_bytes();
    wrong_hash[0] ^= 1;
    let wrong_hash = BlockId::new(fixture.anchor.height, BlockHash::from_bytes(wrong_hash));
    assert_eq!(
        refusal(&fixture, wrong_hash, &requested, &fixture.proof)?,
        HistoryVerificationError::AnchorMismatch
    );

    let later = BlockId::new(BlockHeight::new(ANCHOR + 1), fixture.anchor.hash);
    assert_eq!(
        refusal(&fixture, later, &requested, &fixture.proof)?,
        HistoryVerificationError::UnexpectedProofShape
    );
    let earlier = BlockId::new(BlockHeight::new(NU7_LEAF), fixture.anchor.hash);
    assert_eq!(
        refusal(&fixture, earlier, &[NU63_LEAF], &fixture.proof)?,
        HistoryVerificationError::UnexpectedProofShape
    );
    Ok(())
}

type ProofEdit = fn(&mut HistoryProof);

struct Edit {
    name: &'static str,
    apply: ProofEdit,
    refusal: HistoryVerificationError,
}

const fn edit(name: &'static str, apply: ProofEdit, refusal: HistoryVerificationError) -> Edit {
    Edit {
        name,
        apply,
        refusal,
    }
}

pub(super) fn flip(bytes: &mut [u8], index: usize) {
    if let Some(byte) = bytes.get_mut(index) {
        *byte ^= 1;
    }
}

const NU7: BlockHeight = BlockHeight::new(NU7_ACTIVATION);
const LEAF: BlockHeight = BlockHeight::new(NU7_LEAF);

/// Edits of leaves, siblings, and peaks, and the refusal each must produce.
fn node_edits() -> [Edit; 11] {
    use HistoryVerificationError as E;
    [
        edit(
            "leaf hash",
            |p| flip(&mut p.epochs[1].paths[1].leaf, 0),
            E::InvalidPath { height: LEAF },
        ),
        edit(
            "leaf end time",
            |p| flip(&mut p.epochs[1].paths[1].leaf, 36),
            E::InvalidLeaf { height: LEAF },
        ),
        edit(
            "leaf work",
            |p| flip(&mut p.epochs[1].paths[1].leaf, 112),
            E::InvalidLeaf { height: LEAF },
        ),
        edit(
            "leaf trailing byte",
            |p| p.epochs[1].paths[1].leaf.push(0),
            E::MalformedNode,
        ),
        edit(
            "leaf truncated",
            |p| {
                p.epochs[1].paths[1].leaf.pop();
            },
            E::MalformedNode,
        ),
        edit(
            "sibling bytes",
            |p| flip(&mut p.epochs[1].paths[0].siblings[3], 0),
            E::InvalidPath { height: NU7 },
        ),
        edit(
            "sibling order",
            |p| p.epochs[1].paths[0].siblings.swap(0, 1),
            E::InvalidPath { height: NU7 },
        ),
        edit(
            "peak on a path",
            |p| flip(&mut p.epochs[1].peaks[0], 0),
            E::InvalidPath { height: NU7 },
        ),
        edit(
            "peak off every path",
            |p| flip(&mut p.epochs[1].peaks[1], 0),
            E::CommitmentMismatch {
                height: BlockHeight::new(ANCHOR),
            },
        ),
        edit(
            "peak order",
            |p| p.epochs[0].peaks.swap(0, 1),
            E::UnexpectedProofShape,
        ),
        edit(
            "peak removed",
            |p| {
                p.epochs[1].peaks.remove(2);
            },
            E::UnexpectedProofShape,
        ),
    ]
}

/// Edits of the proof's structure, and the refusal each must produce.
fn shape_edits() -> [Edit; 7] {
    use HistoryVerificationError as E;
    [
        edit(
            "sibling removed",
            |p| {
                p.epochs[1].paths[0].siblings.pop();
            },
            E::UnexpectedProofShape,
        ),
        edit(
            "activation path removed",
            |p| {
                p.epochs[1].paths.remove(0);
            },
            E::UnexpectedProofShape,
        ),
        edit(
            "path duplicated",
            |p| {
                let paths = &mut p.epochs[1].paths;
                paths.push(paths[1].clone());
            },
            E::UnexpectedProofShape,
        ),
        edit(
            "first tree removed",
            |p| {
                p.epochs.remove(0);
            },
            E::UnexpectedProofShape,
        ),
        edit(
            "node version",
            |p| p.epochs[0].epoch.version = HistoryVersion::V2,
            E::UnexpectedProofShape,
        ),
        edit(
            "committing height",
            |p| p.epochs[0].committing_height = BlockHeight::new(NU7_ACTIVATION + 1),
            E::UnexpectedProofShape,
        ),
        edit(
            "authorization root absent",
            |p| p.epochs[1].auth_data_root = None,
            E::UnexpectedProofShape,
        ),
    ]
}

/// Edits of committing headers and authorization roots, and their refusals.
fn header_edits() -> [Edit; 5] {
    use HistoryVerificationError as E;
    [
        edit(
            "authorization root",
            |p| {
                p.epochs[0]
                    .auth_data_root
                    .iter_mut()
                    .for_each(|root| flip(root, 0));
            },
            E::CommitmentMismatch { height: NU7 },
        ),
        edit(
            "activation header commitment",
            |p| flip(&mut p.epochs[0].header, 68),
            E::CommitmentMismatch { height: NU7 },
        ),
        edit(
            "activation header nonce",
            |p| flip(&mut p.epochs[0].header, 120),
            E::ActivationMismatch { height: NU7 },
        ),
        edit(
            "activation header truncated",
            |p| {
                p.epochs[0].header.pop();
            },
            E::MalformedHeader { height: NU7 },
        ),
        edit(
            "anchor header nonce",
            |p| flip(&mut p.epochs[1].header, 120),
            E::AnchorMismatch,
        ),
    ]
}

#[test]
fn rejects_every_altered_node_header_and_link() -> Result<()> {
    let fixture = load_fixture()?;
    for case in node_edits()
        .into_iter()
        .chain(shape_edits())
        .chain(header_edits())
    {
        let proof = edited(&fixture, case.apply);
        let refused = refusal(&fixture, fixture.anchor, &[NU7_LEAF, NU63_LEAF], &proof)
            .map_err(|error| error.wrap_err(case.name))?;
        assert_eq!(refused, case.refusal, "{}", case.name);
    }
    Ok(())
}

#[test]
fn rejects_a_noncanonical_leaf_encoding() -> Result<()> {
    let fixture = load_fixture()?;
    let proof = edited(&fixture, |proof| {
        let leaf = &mut proof.epochs[1].paths[1].leaf;
        // Rewrite the four-byte start height as an eight-byte CompactSize.
        let start = leaf[145..149].to_vec();
        leaf.splice(144..149, [[0xff].as_slice(), &start, &[0; 4]].concat());
    });
    assert_eq!(
        refusal(&fixture, fixture.anchor, &[NU7_LEAF, NU63_LEAF], &proof)?,
        HistoryVerificationError::MalformedNode
    );
    Ok(())
}

#[test]
fn rejects_headers_for_another_network_or_version() -> Result<()> {
    let fixture = load_fixture()?;
    let regtest = NetworkUpgradeActivations::new(
        Network::ZcashRegtest,
        fixture.schedule.activations().to_vec(),
    )?;
    assert_eq!(
        verify_history(
            &regtest,
            fixture.anchor,
            &heights(&[NU7_LEAF, NU63_LEAF]),
            &fixture.proof
        )
        .err(),
        Some(HistoryVerificationError::InvalidSolution {
            height: BlockHeight::new(NU7_ACTIVATION),
        })
    );

    let mut proof = fixture.proof.clone();
    proof.epochs[1].header[..4].copy_from_slice(&3_u32.to_le_bytes());
    let anchor = BlockId::new(
        fixture.anchor.height,
        BlockHash::from_bytes(sha256d(&proof.epochs[1].header)),
    );
    assert_eq!(
        refusal(&fixture, anchor, &[NU7_LEAF, NU63_LEAF], &proof)?,
        HistoryVerificationError::MalformedHeader {
            height: BlockHeight::new(ANCHOR),
        }
    );
    Ok(())
}

#[test]
fn rejects_an_upgrade_without_a_history_encoding() -> Result<()> {
    let fixture = load_fixture()?;
    let mut activations = fixture.schedule.activations().to_vec();
    for activation in &mut activations {
        if activation.activation_height == BlockHeight::new(NU7_ACTIVATION) {
            activation.branch_id = ConsensusBranchId::new(0x1234_5678);
        }
    }
    let schedule = NetworkUpgradeActivations::new(Network::ZcashMainnet, activations)?;
    assert_eq!(
        verify_history(
            &schedule,
            fixture.anchor,
            &heights(&[NU7_LEAF]),
            &fixture.proof
        )
        .err(),
        Some(HistoryVerificationError::UnsupportedUpgrade {
            height: BlockHeight::new(ANCHOR),
        })
    );
    Ok(())
}

/// Sets a nonce whose header hash meets `target`, returning that hash.
fn grind_nonce(header: &mut [u8], target: U256) -> Result<[u8; 32]> {
    for counter in 0_u32..1 << 20 {
        header[108..112].copy_from_slice(&counter.to_le_bytes());
        let hash = sha256d(header);
        if U256::from_little_endian(&hash) <= target {
            return Ok(hash);
        }
    }
    Err(eyre!("no nonce met the target"))
}

#[test]
fn checks_work_even_for_a_trusted_anchor_hash() -> Result<()> {
    let fixture = load_fixture()?;
    let anchor_height = BlockHeight::new(ANCHOR);

    let mut proof = fixture.proof.clone();
    flip(&mut proof.epochs[1].header, 200);
    let unsolved = BlockId::new(
        anchor_height,
        BlockHash::from_bytes(sha256d(&proof.epochs[1].header)),
    );
    assert_eq!(
        refusal(&fixture, unsolved, &[NU7_LEAF, NU63_LEAF], &proof)?,
        HistoryVerificationError::InvalidTarget {
            height: anchor_height
        }
    );

    let limit = target_limit(Network::ZcashMainnet).ok_or_else(|| eyre!("no Mainnet limit"))?;
    let header = &mut proof.epochs[1].header;
    header[104..108].copy_from_slice(&0x1f07_ffff_u32.to_le_bytes());
    let easiest = BlockId::new(
        anchor_height,
        BlockHash::from_bytes(grind_nonce(header, limit)?),
    );
    assert_eq!(
        refusal(&fixture, easiest, &[NU7_LEAF, NU63_LEAF], &proof)?,
        HistoryVerificationError::InvalidSolution {
            height: anchor_height
        }
    );
    Ok(())
}

fn regtest_header(bits: u32) -> Vec<u8> {
    let mut header = vec![0_u8; 177];
    header[..4].copy_from_slice(&4_u32.to_le_bytes());
    header[104..108].copy_from_slice(&bits.to_le_bytes());
    header[140] = 36;
    header
}

/// A header carrying the zero Mainnet-sized solution Zebra proposes on Regtest.
fn zebra_regtest_proposal(bits: u32) -> Vec<u8> {
    let mut header = vec![0_u8; 1487];
    header[..4].copy_from_slice(&4_u32.to_le_bytes());
    header[104..108].copy_from_slice(&bits.to_le_bytes());
    header[140..143].copy_from_slice(&[0xfd, 0x40, 0x05]);
    header
}

#[test]
fn rejects_a_regtest_placeholder_solution() -> Result<()> {
    let limit = target_limit(Network::ZcashRegtest).ok_or_else(|| eyre!("no Regtest limit"))?;
    let mut header = regtest_header(0x200f_0f0f);
    grind_nonce(&mut header, limit)?;
    let parsed = ConsensusHeader::parse(Network::ZcashRegtest, &header)
        .map_err(|_| eyre!("Regtest header did not parse"))?;
    assert_eq!(parsed.check_work(), Err(WorkFault::Solution));

    let mut too_easy = regtest_header(0x2010_0000);
    grind_nonce(&mut too_easy, U256::MAX)?;
    let parsed = ConsensusHeader::parse(Network::ZcashRegtest, &too_easy)
        .map_err(|_| eyre!("Regtest header did not parse"))?;
    assert_eq!(parsed.check_work(), Err(WorkFault::Target));

    let mut proposal = zebra_regtest_proposal(0x200f_0f0f);
    grind_nonce(&mut proposal, limit)?;
    let parsed = ConsensusHeader::parse(Network::ZcashRegtest, &proposal)
        .map_err(|_| eyre!("Zebra Regtest proposal did not parse"))?;
    assert_eq!(parsed.check_work(), Err(WorkFault::Solution));
    let mainnet_limit =
        target_limit(Network::ZcashMainnet).ok_or_else(|| eyre!("no Mainnet limit"))?;
    let mut short = regtest_header(0x1f07_ffff);
    grind_nonce(&mut short, mainnet_limit)?;
    let parsed = ConsensusHeader::parse(Network::ZcashMainnet, &short)
        .map_err(|_| eyre!("Regtest-sized header did not parse"))?;
    assert_eq!(parsed.check_work(), Err(WorkFault::Solution));

    for malformed in [
        header[..176].to_vec(),
        [header.as_slice(), &[0]].concat(),
        [&0x8000_0004_u32.to_le_bytes()[..], &header[4..]].concat(),
        [&3_u32.to_le_bytes()[..], &header[4..]].concat(),
        proposal[..1486].to_vec(),
        [proposal.as_slice(), &[0]].concat(),
    ] {
        assert!(ConsensusHeader::parse(Network::ZcashRegtest, &malformed).is_err());
    }
    for prefix in [&[37_u8][..], &[0xfd, 0x24, 0x00], &[0xfe, 0x40, 0x05, 0, 0]] {
        let prefixed = [&header[..140], prefix, &header[141..]].concat();
        assert!(ConsensusHeader::parse(Network::ZcashRegtest, &prefixed).is_err());
    }
    Ok(())
}

#[test]
fn genuine_headers_pass_the_work_checks() -> Result<()> {
    let fixture = load_fixture()?;
    for epoch in &fixture.proof.epochs {
        let header = ConsensusHeader::parse(Network::ZcashMainnet, &epoch.header)
            .map_err(|_| eyre!("genuine header did not parse"))?;
        assert_eq!(header.check_work(), Ok(()));
    }
    Ok(())
}

#[test]
fn expands_compact_targets_as_consensus_does() {
    let mainnet_limit = U256::from(0x0007_ffff_u64) << 224_u32;
    assert_eq!(expanded_target(0x1f07_ffff), Some(mainnet_limit));
    assert_eq!(target_limit(Network::ZcashMainnet), Some(mainnet_limit));
    assert_eq!(block_work(0x1f07_ffff), Some(U256::from(8192_u64)));
    assert_eq!(block_work(0x0101_0000), None);
    assert_eq!(expanded_target(0x0212_3456), Some(U256::from(0x1234_u64)));
    assert_eq!(
        expanded_target(0x2200_00ff),
        Some(U256::from(0xff_u64) << 248_u32)
    );
    for invalid in [
        0x1f87_ffff,
        0x1f00_0000,
        0x0100_0080,
        0x2201_0000,
        0xff00_0001,
        0,
    ] {
        assert_eq!(expanded_target(invalid), None, "{invalid:#x}");
        assert_eq!(block_work(invalid), None, "{invalid:#x}");
    }
}

#[test]
fn reads_only_canonical_compact_sizes() {
    let read = |bytes: &[u8]| {
        let mut reader = Reader::new(bytes);
        let size = reader.compact_size()?;
        reader.finish().map(|()| size)
    };
    assert_eq!(read(&[0xfc]), Ok(0xfc));
    assert_eq!(read(&[0xfd, 0xfd, 0]), Ok(0xfd));
    assert_eq!(read(&[0xfe, 0, 0, 1, 0]), Ok(0x1_0000));
    assert_eq!(read(&[0xff, 0, 0, 0, 0, 1, 0, 0, 0]), Ok(0x1_0000_0000));
    for noncanonical in [
        &[0xfd, 0xfc, 0][..],
        &[0xfe, 0xff, 0xff, 0, 0],
        &[0xff, 0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0],
        &[0xfd, 0xfd],
        &[0xfc, 0],
    ] {
        assert_eq!(read(noncanonical), Err(Malformed), "{noncanonical:?}");
    }
    for size in [
        0,
        0xfc,
        0xfd,
        0xffff,
        0x1_0000,
        0xffff_ffff,
        0x1_0000_0000,
        u64::MAX,
    ] {
        let mut encoded = Vec::new();
        put_compact_size(&mut encoded, size);
        assert_eq!(read(&encoded), Ok(size));
    }
}

fn synthetic_leaf(height: u32, branch_id: u32) -> NodeDataV3 {
    let tag = height.to_le_bytes()[0];
    let v1 = NodeData {
        consensus_branch_id: branch_id,
        subtree_commitment: [tag; 32],
        start_time: height.wrapping_add(1_600_000_000),
        end_time: height.wrapping_add(1_600_000_000),
        start_target: 0x1f07_ffff,
        end_target: 0x1f07_ffff,
        start_sapling_root: [tag ^ 0x11; 32],
        end_sapling_root: [tag ^ 0x11; 32],
        subtree_total_work: U256::from(8192_u64),
        start_height: u64::from(height),
        end_height: u64::from(height),
        sapling_tx: u64::from(height % 3),
    };
    let v2 = NodeDataV2 {
        v1,
        start_orchard_root: [tag ^ 0x22; 32],
        end_orchard_root: [tag ^ 0x22; 32],
        orchard_tx: u64::from(height % 5),
    };
    NodeDataV3 {
        v2,
        start_ironwood_root: [tag ^ 0x33; 32],
        end_ironwood_root: [tag ^ 0x33; 32],
        ironwood_tx: u64::from(height % 7),
    }
}

/// Builds one tree with the upstream crate and checks every leaf's path and
/// the bagged root with this module's verifier.
fn check_synthetic_tree<V: Version>(
    version: HistoryVersion,
    narrow: fn(NodeDataV3) -> V::NodeData,
    start: u32,
    leaf_count: u32,
) -> Result<()>
where
    V::NodeData: Clone,
{
    let branch_id = 0x5ba8_1b19;
    let leaves: Vec<V::NodeData> = (start..start + leaf_count)
        .map(|height| narrow(synthetic_leaf(height, branch_id)))
        .collect();

    // Per peak, every level from the leaves up, combined by the upstream crate.
    let mut subtrees: Vec<Vec<Vec<V::NodeData>>> = Vec::new();
    let mut offset = 0_usize;
    for bit in (0..u32::BITS)
        .rev()
        .filter(|bit| leaf_count & (1 << bit) != 0)
    {
        let width = 1_usize << bit;
        let mut levels = vec![leaves[offset..offset + width].to_vec()];
        while let Some(level) = levels.last().filter(|level| level.len() > 1) {
            let parents = level
                .chunks(2)
                .map(|pair| V::combine(&pair[0], &pair[1]))
                .collect();
            levels.push(parents);
        }
        subtrees.push(levels);
        offset += width;
    }

    let expected = ExpectedEpoch {
        epoch: HistoryEpoch {
            start: BlockHeight::new(start),
            branch_id: ConsensusBranchId::new(branch_id),
            version,
        },
        committing_height: BlockHeight::new(start + leaf_count),
        commits_auth_data: false,
    };
    let peak_bytes: Vec<Vec<u8>> = subtrees
        .iter()
        .filter_map(|levels| levels.last()?.first().map(V::to_bytes))
        .collect();
    let peaks = decode_peaks(&expected, &peak_bytes)?;
    for (levels, peak_offset) in subtrees
        .iter()
        .zip(peaks.iter().map(|peak| peak.first_height))
    {
        for (index, leaf) in levels[0].iter().enumerate() {
            let siblings = levels[..levels.len() - 1]
                .iter()
                .enumerate()
                .map(|(level, nodes)| V::to_bytes(&nodes[(index >> level) ^ 1]))
                .collect();
            let height = u32::try_from(peak_offset)? + u32::try_from(index)?;
            let path = HistoryPath {
                height: BlockHeight::new(height),
                leaf: V::to_bytes(leaf),
                siblings,
            };
            let verified = check_path(&expected, &peaks, &path)?;
            ensure!(
                verified.encode() == path.leaf,
                "verified leaf differs at {height}"
            );
        }
    }

    let mut tree = Tree::<V>::new(1, vec![(0, Entry::new_leaf(leaves[0].clone()))], vec![]);
    for leaf in &leaves[1..] {
        tree.append_leaf(leaf.clone())
            .map_err(|error| eyre!("{error:?}"))?;
    }
    let upstream_root = tree.root_node().map_err(|error| eyre!("{error:?}"))?;
    let root = bag_peaks(expected.epoch, &peaks)?;
    ensure!(
        history_root(expected.epoch.branch_id, &root) == V::hash(upstream_root.data()),
        "bagged root differs from the upstream tree for {leaf_count} leaves"
    );
    Ok(())
}

#[test]
fn verifies_paths_and_roots_of_upstream_trees() -> Result<()> {
    for leaf_count in 1..=21 {
        check_synthetic_tree::<V1>(HistoryVersion::V1, |leaf| leaf.v2.v1, 1_046_400, leaf_count)?;
    }
    // Heights crossing the one-to-three and three-to-five byte CompactSize sizes.
    for start in [0xf0, 0xfff0] {
        check_synthetic_tree::<V2>(HistoryVersion::V2, |leaf| leaf.v2, start, 37)?;
    }
    check_synthetic_tree::<V3>(HistoryVersion::V3, |leaf| leaf, 0xffff_fff0, 13)?;
    Ok(())
}

#[test]
fn encodes_nodes_like_the_upstream_crate() -> Result<()> {
    let branch_id = ConsensusBranchId::new(0x77_19_0a_d9);
    for (left_height, right_height) in [
        (0xfc, 0xfd),
        (0xffff, 0x1_0000),
        (0xffff_ffff, 0x1_0000_0000),
    ] {
        let leaf_at = |height: u64| -> Result<NodeDataV3> {
            let mut leaf = synthetic_leaf(u32::try_from(height & 0xffff_ffff)?, branch_id.value());
            leaf.v2.v1.start_height = height;
            leaf.v2.v1.end_height = height;
            Ok(leaf)
        };
        let left = leaf_at(left_height)?;
        let right = leaf_at(right_height)?;
        let upstream = V3::combine(&left, &right);
        let mine = HistoryNode::combine(
            branch_id,
            &HistoryNode::decode(HistoryVersion::V3, &V3::to_bytes(&left))?,
            &HistoryNode::decode(HistoryVersion::V3, &V3::to_bytes(&right))?,
        )?;
        assert_eq!(mine.encode(), V3::to_bytes(&upstream));
        assert_eq!(history_root(branch_id, &mine), V3::hash(&upstream));
    }
    Ok(())
}

/// A V1 leaf at `height` with the given little-endian work and Sapling count.
fn raw_v1_node(height: u8, work: [u8; 32], sapling_transactions: &[u8]) -> Vec<u8> {
    let mut bytes = vec![height; 32];
    bytes.extend_from_slice(&[0; 16]);
    bytes.extend_from_slice(&[0; 64]);
    bytes.extend_from_slice(&work);
    bytes.extend_from_slice(&[height, height]);
    bytes.extend_from_slice(sapling_transactions);
    bytes
}

#[test]
fn refuses_malformed_nodes_and_overflowing_aggregates() -> Result<()> {
    let branch = ConsensusBranchId::new(0xf5b9_230b);
    let decode = |bytes: &[u8]| HistoryNode::decode(HistoryVersion::V1, bytes);
    let one = {
        let mut work = [0; 32];
        work[0] = 1;
        work
    };
    let leaf = raw_v1_node(5, one, &[0]);
    assert!(decode(&leaf).is_ok());
    assert!(decode(&[leaf.as_slice(), &[0]].concat()).is_err());
    assert!(decode(&leaf[..leaf.len() - 1]).is_err());
    assert!(decode(&[0; 318]).is_err());
    assert!(HistoryNode::decode(HistoryVersion::V2, &leaf).is_err());
    let mut descending = leaf.clone();
    descending[144] = 6;
    assert!(decode(&descending).is_err());

    let max_work = decode(&raw_v1_node(6, [0xff; 32], &[0]))?;
    assert!(HistoryNode::combine(branch, &decode(&leaf)?, &max_work).is_err());
    let max_count = [&[0xff][..], &u64::MAX.to_le_bytes()].concat();
    let many = decode(&raw_v1_node(6, one, &max_count))?;
    let counted = decode(&raw_v1_node(5, one, &[1]))?;
    assert!(HistoryNode::combine(branch, &counted, &many).is_err());
    let gap = decode(&raw_v1_node(7, one, &[0]))?;
    assert!(HistoryNode::combine(branch, &decode(&leaf)?, &gap).is_err());
    assert!(
        HistoryNode::combine(
            branch,
            &decode(&leaf)?,
            &decode(&raw_v1_node(6, one, &[0]))?
        )
        .is_ok()
    );
    Ok(())
}
