use std::collections::BTreeMap;

use eyre::{ensure, eyre};
use prost::Message as _;
use tonic::Request;
use zinder_compat_lightwalletd::LightwalletdGrpcAdapter;
use zinder_core::{
    BlockHeight, Network, NetworkUpgradeActivations, wire::encode_internal_block_hash,
};
use zinder_proto::compat::lightwalletd::{
    self, PoolType, compact_tx_streamer_server::CompactTxStreamer as _,
};
use zinder_testkit::ChainFixture;
use zinder_wallet_query::WalletQueryApi;

use super::{
    fixture::{
        CompatListener, IRONWOOD_ACTIVATION_HEIGHT, IRONWOOD_NULLIFIER_TAG, ORCHARD_NULLIFIER_TAG,
        TIP_HEIGHT, block_id_at, block_range, collect_stream, distinct_nullifier,
        scanner_activations, scanner_chain, serve,
    },
    raw_wire::{
        ProtocolSchema, length_delimited_fields, only_field, raw_server_stream,
        top_level_field_numbers, varint_field,
    },
};

/// Note commitments one block adds to each pool, as a scanner counts them.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct PoolCounts {
    sapling: u32,
    orchard: u32,
    ironwood: u32,
}

impl PoolCounts {
    fn of(block: &lightwalletd::CompactBlock) -> eyre::Result<Self> {
        let count = |per_transaction: fn(&lightwalletd::CompactTx) -> usize| {
            u32::try_from(block.vtx.iter().map(per_transaction).sum::<usize>())
        };
        Ok(Self {
            sapling: count(|transaction| transaction.outputs.len())?,
            orchard: count(|transaction| transaction.actions.len())?,
            ironwood: count(|transaction| transaction.ironwood_actions.len())?,
        })
    }

    fn reported_by(block: &lightwalletd::CompactBlock) -> eyre::Result<Self> {
        let metadata = block
            .chain_metadata
            .ok_or_else(|| eyre!("block {} carries no chainMetadata", block.height))?;
        Ok(Self {
            sapling: metadata.sapling_commitment_tree_size,
            orchard: metadata.orchard_commitment_tree_size,
            ironwood: metadata.ironwood_commitment_tree_size,
        })
    }

    fn plus(self, other: Self) -> Self {
        Self {
            sapling: self.sapling + other.sapling,
            orchard: self.orchard + other.orchard,
            ironwood: self.ironwood + other.ironwood,
        }
    }

    fn minus(self, other: Self) -> eyre::Result<Self> {
        let difference = |larger: u32, smaller: u32| {
            larger
                .checked_sub(smaller)
                .ok_or_else(|| eyre!("tree size fell from {smaller} to {larger}"))
        };
        Ok(Self {
            sapling: difference(self.sapling, other.sapling)?,
            orchard: difference(self.orchard, other.orchard)?,
            ironwood: difference(self.ironwood, other.ironwood)?,
        })
    }
}

/// Block range frames carry 32-byte hashes and commitment counts that match `chainMetadata`.
///
/// librustzcash and zingolib panic unless `hash`, `prevHash`, and `txid` are
/// exactly 32 bytes (`librustzcash@84ce70bd:zcash_client_backend/src/proto.rs:78-98,122-128`),
/// and every scanner checks each block's per-pool counts against the
/// `chainMetadata` deltas.
///
/// The range crosses Orchard activation, NU6.3, and NU7, and the settled
/// height lies inside it, so it reads both settled segments and the live tail.
#[tokio::test]
async fn block_range_frames_carry_32_byte_hashes_and_commitment_counts_equal_chain_metadata_deltas()
-> eyre::Result<()> {
    let activations = scanner_activations()?;
    let chain = scanner_chain(&activations, TIP_HEIGHT)?;
    let served = serve(&chain, &activations, TIP_HEIGHT, 150)?;
    let listener = CompatListener::start(served.query.clone()).await?;
    let mut client = listener.client().await?;

    let blocks = collect_stream(
        client
            .get_block_range(block_range(1, TIP_HEIGHT))
            .await?
            .into_inner(),
    )
    .await?;
    assert_eq!(blocks.len(), usize::try_from(TIP_HEIGHT)?);

    let mut previous: Option<&lightwalletd::CompactBlock> = None;
    let mut summed = PoolCounts::default();
    for block in &blocks {
        assert_eq!(block.hash.len(), 32, "hash at {}", block.height);
        assert_eq!(block.prev_hash.len(), 32, "prevHash at {}", block.height);
        assert!(block.header.is_empty(), "header at {}", block.height);
        for transaction in &block.vtx {
            assert_eq!(transaction.txid.len(), 32, "txid at {}", block.height);
        }
        let counts = PoolCounts::of(block)?;
        let reported = PoolCounts::reported_by(block)?;
        let before = match previous {
            Some(parent) => {
                assert_eq!(block.prev_hash, parent.hash, "link at {}", block.height);
                PoolCounts::reported_by(parent)?
            }
            None => PoolCounts::default(),
        };
        assert_eq!(
            before.plus(counts),
            reported,
            "per-pool commitments of block {} against its chainMetadata",
            block.height
        );
        summed = summed.plus(counts);
        previous = Some(block);
    }

    let last = blocks.last().ok_or_else(|| eyre!("empty block range"))?;
    assert_eq!(summed, PoolCounts::reported_by(last)?);
    assert!(
        summed.sapling > 0 && summed.orchard > 0 && summed.ironwood > 0,
        "every pool must carry notes, or its sum check is vacuous: {summed:?}"
    );

    let window = blocks
        .get(55..105)
        .ok_or_else(|| eyre!("fixture range is shorter than the probed window"))?;
    let window_start = window.first().ok_or_else(|| eyre!("empty window"))?;
    let window_end = window.last().ok_or_else(|| eyre!("empty window"))?;
    ensure!(
        window_start.height <= u64::from(IRONWOOD_ACTIVATION_HEIGHT)
            && window_end.height > u64::from(IRONWOOD_ACTIVATION_HEIGHT),
        "the window must straddle the Ironwood activation"
    );
    let window_sum = window[1..]
        .iter()
        .try_fold(PoolCounts::default(), |sum, block| {
            PoolCounts::of(block).map(|counts| sum.plus(counts))
        })?;
    assert_eq!(
        window_sum,
        PoolCounts::reported_by(window_end)?.minus(PoolCounts::reported_by(window_start)?)?,
        "commitments summed over the window against the chainMetadata delta"
    );
    Ok(())
}

/// A range request with only `start` and `end` returns Ironwood actions.
///
/// A request that sets only fields 1 and 2 (`start` and `end`) must still get
/// Ironwood actions: Zkool and other clients send no `poolTypes`
/// (`hhanh00/zkool2@4ec0b5c:rust/src/net/lwd.rs:230-247`). A post-Ironwood
/// block must decode under the lightwallet-protocol descriptor that wallets
/// compile their clients against, with no field outside it.
#[tokio::test]
async fn range_request_with_only_start_and_end_returns_ironwood_actions_that_decode_under_the_descriptor()
-> eyre::Result<()> {
    let activations = scanner_activations()?;
    let chain = scanner_chain(&activations, TIP_HEIGHT)?;
    let served = serve(&chain, &activations, TIP_HEIGHT, 150)?;
    let listener = CompatListener::start(served.query.clone()).await?;
    let channel = listener.channel().await?;
    let schema = ProtocolSchema::vendored()?;

    assert_eq!(schema.field_number("CompactTx", "ironwoodActions")?, 9);
    assert_eq!(
        schema.field_number("ChainMetadata", "ironwoodCommitmentTreeSize")?,
        3
    );

    let request = block_range(55, 70).encode_to_vec();
    assert_eq!(top_level_field_numbers(&request)?, [1, 2]);
    let frames = raw_server_stream(&channel, "GetBlockRange", request).await?;
    assert_eq!(frames.len(), 16);

    let mut tally = BTreeMap::new();
    for frame in &frames {
        let mut frame_tally = BTreeMap::new();
        schema.decode_strict("CompactBlock", frame, &mut frame_tally)?;
        for (field, occurrences) in frame_tally {
            *tally.entry(field).or_default() += occurrences;
        }

        let block = lightwalletd::CompactBlock::decode(frame.as_slice())?;
        let pinned_actions = decode_pinned_compact_block(frame, &block)?;
        let expected_actions = usize::try_from(if block.height > 60 {
            block.height % 2
        } else {
            0
        })?;
        let carried: usize = block
            .vtx
            .iter()
            .map(|transaction| transaction.ironwood_actions.len())
            .sum();
        assert_eq!(
            carried, expected_actions,
            "Ironwood actions at {}",
            block.height
        );
        assert_eq!(
            pinned_actions, expected_actions,
            "pinned decoder's Ironwood actions at {}",
            block.height
        );
    }
    assert_eq!(tally.get("CompactBlock.chainMetadata"), Some(&16));
    let ironwood_actions = tally
        .get("CompactTx.ironwoodActions")
        .copied()
        .unwrap_or_default();
    assert!(
        ironwood_actions >= 5,
        "blocks 61..=70 carry Ironwood actions on field 9, saw {ironwood_actions}"
    );
    Ok(())
}

/// Decodes a frame without generated types or a descriptor.
///
/// It uses the field numbers the compact schema has had since Ironwood (the
/// same in lightwallet-protocol v0.5.0 and v0.6.0) and returns the frame's
/// Ironwood action count.
///
/// Fields a client does not know are skipped, as a protobuf decoder does.
fn decode_pinned_compact_block(
    frame: &[u8],
    typed: &lightwalletd::CompactBlock,
) -> eyre::Result<usize> {
    ensure!(varint_field(frame, 2)? == typed.height, "height is field 2");
    for hash_field in [3, 4] {
        let hash = only_field(frame, hash_field)?;
        ensure!(hash.len() == 32, "field {hash_field} must be 32 bytes");
    }
    let metadata = only_field(frame, 8)?;
    let reported = typed
        .chain_metadata
        .ok_or_else(|| eyre!("typed block lacks chainMetadata"))?;
    ensure!(
        varint_field(metadata, 3)? == u64::from(reported.ironwood_commitment_tree_size),
        "ironwoodCommitmentTreeSize is field 3 of chainMetadata"
    );
    let mut ironwood_actions = 0;
    for transaction in length_delimited_fields(frame, 7)? {
        let txid = only_field(transaction, 2)?;
        ensure!(txid.len() == 32, "txid must be 32 bytes");
        for action in length_delimited_fields(transaction, 9)? {
            for (number, width) in [(1, 32), (2, 32), (3, 32), (4, 52)] {
                let field = only_field(action, number)?;
                ensure!(field.len() == width, "Ironwood action field {number} width");
            }
            ironwood_actions += 1;
        }
    }
    Ok(ironwood_actions)
}

/// `GetBlockRangeNullifiers` with no pool selection includes Ironwood nullifiers.
///
/// Clients that send no `poolTypes` to `GetBlockRangeNullifiers` must still
/// receive Ironwood nullifiers, or an Ironwood spend goes unnoticed. The total
/// must also equal the Ironwood actions `GetBlockRange` returns for the range.
#[tokio::test]
#[allow(
    deprecated,
    reason = "The protocol deprecates the nullifier-only methods, and wallets still call them."
)]
async fn block_range_nullifiers_without_pool_types_include_ironwood_nullifiers() -> eyre::Result<()>
{
    let activations = scanner_activations()?;
    let chain = scanner_chain(&activations, TIP_HEIGHT)?;
    let served = serve(&chain, &activations, TIP_HEIGHT, 150)?;
    let listener = CompatListener::start(served.query.clone()).await?;
    let mut client = listener.client().await?;

    let compact = collect_stream(
        client
            .get_block_range(block_range(55, 80))
            .await?
            .into_inner(),
    )
    .await?;
    let nullifier_only = collect_stream(
        client
            .get_block_range_nullifiers(block_range(55, 80))
            .await?
            .into_inner(),
    )
    .await?;

    let from_nullifier_range = shielded_nullifiers(&nullifier_only);
    for (height, tag, index, nullifier) in &from_nullifier_range {
        assert_eq!(
            nullifier,
            &distinct_nullifier(u32::try_from(*height)?, *tag, *index).to_vec(),
            "nullifier {index} of pool {tag} at {height}"
        );
    }
    let ironwood_nullifiers = from_nullifier_range
        .iter()
        .filter(|(_, tag, _, _)| *tag == IRONWOOD_NULLIFIER_TAG)
        .count();
    assert!(
        ironwood_nullifiers > 0,
        "the range must hold Ironwood actions"
    );
    assert_eq!(
        from_nullifier_range,
        shielded_nullifiers(&compact),
        "GetBlockRangeNullifiers against GetBlockRange, per block and action"
    );
    for block in &nullifier_only {
        for transaction in &block.vtx {
            for action in &transaction.ironwood_actions {
                assert!(action.cmx.is_empty(), "cmx survives at {}", block.height);
            }
        }
    }

    let unary = client
        .get_block_nullifiers(block_id_at(61))
        .await?
        .into_inner();
    let unary_ironwood: usize = unary
        .vtx
        .iter()
        .map(|transaction| transaction.ironwood_actions.len())
        .sum();
    assert_eq!(unary_ironwood, 1);
    let unary_nullifier = unary
        .vtx
        .iter()
        .flat_map(|transaction| &transaction.ironwood_actions)
        .map(|action| action.nullifier.clone())
        .next();
    assert_eq!(
        unary_nullifier,
        Some(distinct_nullifier(61, IRONWOOD_NULLIFIER_TAG, 0).to_vec())
    );
    Ok(())
}

/// Orchard and Ironwood nullifiers as `(height, pool tag, action index, bytes)`.
fn shielded_nullifiers(blocks: &[lightwalletd::CompactBlock]) -> Vec<(u64, u8, u8, Vec<u8>)> {
    let mut found = Vec::new();
    for block in blocks {
        for transaction in &block.vtx {
            for (tag, actions) in [
                (ORCHARD_NULLIFIER_TAG, &transaction.actions),
                (IRONWOOD_NULLIFIER_TAG, &transaction.ironwood_actions),
            ] {
                for (index, action) in (0_u8..).zip(actions) {
                    found.push((block.height, tag, index, action.nullifier.clone()));
                }
            }
        }
    }
    found
}

/// Reordered and repeated pool filters return byte-identical streams.
///
/// The ZODL OHTTP gateway keys its block cache on the sorted, deduplicated pool
/// filter and requires a reordered or repeated filter to return the same
/// stream (`zodl-ohttp@ecf9134:gateway/src/block_cache.rs:21-24,216-226`).
///
/// The streams are compared as raw wire bytes, from settled rows and from
/// the live tail, and again through the artifact conversion path.
#[tokio::test]
async fn reordered_and_repeated_pool_filters_return_byte_identical_streams() -> eyre::Result<()> {
    let activations = scanner_activations()?;
    let chain = scanner_chain(&activations, TIP_HEIGHT)?;
    let filters = [
        vec![PoolType::Orchard, PoolType::Ironwood],
        vec![PoolType::Ironwood, PoolType::Orchard],
        vec![PoolType::Orchard, PoolType::Ironwood, PoolType::Orchard],
    ];
    let schema = ProtocolSchema::vendored()?;

    for (path, settled_height) in [("settled rows", TIP_HEIGHT), ("live tail", 110)] {
        let served = serve(&chain, &activations, TIP_HEIGHT, settled_height)?;
        let listener = CompatListener::start(served.query.clone()).await?;
        let channel = listener.channel().await?;
        let adapter = LightwalletdGrpcAdapter::new(served.query.clone());

        let mut wire_streams = Vec::new();
        let mut artifact_streams = Vec::new();
        for filter in &filters {
            let request = lightwalletd::BlockRange {
                pool_types: filter.iter().map(|pool| *pool as i32).collect(),
                ..block_range(50, 130)
            };
            wire_streams
                .push(raw_server_stream(&channel, "GetBlockRange", request.encode_to_vec()).await?);
            artifact_streams.push(collect_in_process(&adapter, request).await?);
        }

        let first_wire = assert_all_equal(path, "wire", &wire_streams)?;
        assert_eq!(first_wire.len(), 81, "{path}: block count");
        let first_artifact = assert_all_equal(path, "artifact", &artifact_streams)?;
        let decoded_wire = first_wire
            .iter()
            .map(|frame| lightwalletd::CompactBlock::decode(frame.as_slice()).map_err(Into::into))
            .collect::<eyre::Result<Vec<_>>>()?;
        assert_eq!(
            &decoded_wire, first_artifact,
            "{path}: wire against artifact"
        );
        assert_ironwood_and_orchard_without_sapling(path, first_wire, &schema)?;

        let orchard_only = raw_server_stream(
            &channel,
            "GetBlockRange",
            lightwalletd::BlockRange {
                pool_types: vec![PoolType::Orchard as i32],
                ..block_range(50, 130)
            }
            .encode_to_vec(),
        )
        .await?;
        assert_ne!(
            &orchard_only, first_wire,
            "{path}: an Orchard-only filter must differ, or the comparison above is vacuous"
        );
    }
    Ok(())
}

/// Returns the first stream after asserting every stream equals it.
fn assert_all_equal<'streams, Stream: PartialEq + std::fmt::Debug>(
    path: &str,
    kind: &str,
    streams: &'streams [Stream],
) -> eyre::Result<&'streams Stream> {
    let [first, rest @ ..] = streams else {
        return Err(eyre!("{path}: no {kind} streams"));
    };
    for (index, other) in rest.iter().enumerate() {
        assert_eq!(
            other,
            first,
            "{path}: {kind} stream of filter {}",
            index + 1
        );
    }
    Ok(first)
}

fn assert_ironwood_and_orchard_without_sapling(
    path: &str,
    frames: &[Vec<u8>],
    schema: &ProtocolSchema,
) -> eyre::Result<()> {
    let mut tally = BTreeMap::new();
    for frame in frames {
        schema.decode_strict("CompactBlock", frame, &mut tally)?;
    }
    for field in ["CompactTx.actions", "CompactTx.ironwoodActions"] {
        assert!(
            tally.get(field).copied().unwrap_or_default() > 0,
            "{path}: the filtered stream must carry {field}"
        );
    }
    assert!(
        !tally.contains_key("CompactTx.outputs"),
        "{path}: a filter without Sapling must drop Sapling outputs"
    );
    Ok(())
}

async fn collect_in_process<QueryApi>(
    adapter: &LightwalletdGrpcAdapter<QueryApi>,
    request: lightwalletd::BlockRange,
) -> eyre::Result<Vec<lightwalletd::CompactBlock>>
where
    QueryApi: WalletQueryApi + Clone + Send + Sync + 'static,
{
    let mut stream = adapter
        .get_block_range(Request::new(request))
        .await?
        .into_inner();
    let mut blocks = Vec::new();
    while let Some(block) = tokio_stream::StreamExt::next(&mut stream).await {
        blocks.push(block?);
    }
    Ok(blocks)
}

/// The tip's hash is the same bytes from every method and serving path.
///
/// The ZODL OHTTP gateway checks each cached block's height, hash, and
/// `prevHash` against its own index
/// (`zodl-ohttp@ecf9134:gateway/src/block_cache.rs:100-107`), so the tip's hash
/// must be the same bytes from `GetLatestBlock`, `GetBlock`, and the last
/// `GetBlockRange` block. The tip is read from settled rows, from a sealed
/// 4,096-block segment, and from the live tail, and the range is read as a
/// direct frame, converted from a compact-block artifact, and with a
/// transparent selection.
#[tokio::test]
async fn tip_hash_is_byte_identical_across_methods_and_serving_paths() -> eyre::Result<()> {
    let activations = scanner_activations()?;
    let short = scanner_chain(&activations, TIP_HEIGHT)?;
    assert_tip_hash(
        "tip in settled rows",
        &short,
        &activations,
        TIP_HEIGHT,
        TIP_HEIGHT,
    )
    .await?;
    assert_tip_hash("tip in live tail", &short, &activations, TIP_HEIGHT, 110).await?;

    let long = ChainFixture::new(Network::ZcashRegtest).extend_blocks(SEALED_SEGMENT_BLOCKS + 100);
    assert_tip_hash(
        "tip closing a sealed segment",
        &long,
        &activations,
        SEALED_SEGMENT_BLOCKS,
        SEALED_SEGMENT_BLOCKS,
    )
    .await?;
    assert_tip_hash(
        "tip in the live tail above a sealed segment",
        &long,
        &activations,
        SEALED_SEGMENT_BLOCKS + 100,
        SEALED_SEGMENT_BLOCKS,
    )
    .await
}

/// Blocks in one sealed settled segment.
const SEALED_SEGMENT_BLOCKS: u32 = 4_096;

async fn assert_tip_hash(
    path: &str,
    chain: &ChainFixture,
    activations: &NetworkUpgradeActivations,
    tip_height: u32,
    settled_height: u32,
) -> eyre::Result<()> {
    let tip_hash = chain
        .block_at(BlockHeight::new(tip_height))
        .ok_or_else(|| eyre!("{path}: fixture chain has no tip"))?
        .hash;
    let expected = encode_internal_block_hash(tip_hash).to_vec();
    let range = || block_range(tip_height - 4, tip_height);

    let served = serve(chain, activations, tip_height, settled_height)?;
    let listener = CompatListener::start(served.query.clone()).await?;
    let mut client = listener.client().await?;
    let adapter = LightwalletdGrpcAdapter::new(served.query.clone());

    let latest = client
        .get_latest_block(lightwalletd::ChainSpec {})
        .await?
        .into_inner();
    assert_eq!(latest.height, u64::from(tip_height), "{path}");
    let block = client
        .get_block(block_id_at(tip_height))
        .await?
        .into_inner();
    let direct_frames = collect_stream(client.get_block_range(range()).await?.into_inner()).await?;
    let converted = collect_in_process(&adapter, range()).await?;
    let transparent_selected = collect_stream(
        client
            .get_block_range(lightwalletd::BlockRange {
                pool_types: vec![PoolType::Sapling as i32, PoolType::Transparent as i32],
                ..range()
            })
            .await?
            .into_inner(),
    )
    .await?;

    let last_of = |blocks: &[lightwalletd::CompactBlock]| -> eyre::Result<Vec<u8>> {
        Ok(blocks
            .last()
            .ok_or_else(|| eyre!("{path}: empty range"))?
            .hash
            .clone())
    };
    assert_eq!(latest.hash, expected, "{path}: GetLatestBlock");
    assert_eq!(block.hash, expected, "{path}: GetBlock");
    assert_eq!(block.height, latest.height, "{path}");
    assert_eq!(
        last_of(&direct_frames)?,
        expected,
        "{path}: direct-frame GetBlockRange"
    );
    assert_eq!(
        last_of(&converted)?,
        expected,
        "{path}: artifact GetBlockRange"
    );
    assert_eq!(
        last_of(&transparent_selected)?,
        expected,
        "{path}: GetBlockRange with a transparent selection"
    );
    Ok(())
}

/// `lightwalletProtocolVersion` is the vendored tag and parses like zingolib.
///
/// zingolib parses `lightwalletProtocolVersion` as `MAJOR.MINOR.PATCH` with an
/// optional `v` prefix and refuses to sync below the protocol version it requires
/// (`zingolib@846ae80:crates/pepper-sync/src/client.rs:105-125`). Over the
/// wire, the field must equal the vendored release tag, so a protocol bump
/// cannot leave it behind.
#[tokio::test]
async fn lightwallet_protocol_version_is_the_vendored_tag_and_parses_like_zingolib()
-> eyre::Result<()> {
    let activations = scanner_activations()?;
    let chain = scanner_chain(&activations, 3)?;
    let served = serve(&chain, &activations, 3, 3)?;
    let listener = CompatListener::start(served.query.clone()).await?;
    let mut client = listener.client().await?;

    let reported = client
        .get_lightd_info(lightwalletd::Empty {})
        .await?
        .into_inner()
        .lightwallet_protocol_version;
    // Embedded at compile time, so a relocated nextest archive reads no file.
    let vendored = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../crates/zinder-proto/proto/compat/lightwalletd/VERSION"
    ));
    assert_eq!(reported, vendored.trim());

    let version = zingolib_protocol_version(&reported)
        .ok_or_else(|| eyre!("zingolib cannot parse lightwalletProtocolVersion {reported:?}"))?;
    assert!(
        version >= (0, 5, 0),
        "zingolib requires protocol 0.5.0 or later, got {version:?}"
    );
    Ok(())
}

/// Port of zingolib's `parse_protocol_version`: an optional `v` prefix, then
/// `major.minor.patch`, ignoring any non-digit suffix on the patch number.
fn zingolib_protocol_version(version: &str) -> Option<(u64, u64, u64)> {
    let mut parts = version.trim().trim_start_matches('v').splitn(3, '.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch = parts
        .next()?
        .chars()
        .take_while(char::is_ascii_digit)
        .collect::<String>()
        .parse()
        .ok()?;
    Some((major, minor, patch))
}
