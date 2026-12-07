//! TEST PROTOTYPE: deferred shielded point decoding against eager decoding.
//!
//! Every block vector in `zebra-test` 6.0.0 and every repository block fixture is
//! prepared twice, once with each [`ShieldedPointDecoding`], and every
//! artifact the writer stores or hashes must match byte for byte.

use std::{
    error::Error,
    fs,
    hint::black_box,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use serde_json::Value;
use zebra_chain::{
    block::Block as ZebraBlock,
    parameters::Network as ZebraNetwork,
    serialization::{CompactSizeMessage, ZcashSerialize as _},
};
use zinder_core::{
    BlockHeight, ConsensusBranchId, Network, NetworkUpgradeActivation, NetworkUpgradeActivations,
};
use zinder_source::{SourceBlock, transaction_public_fact_set_from_parsed};
use zinder_store::{RawBlobRetention, encode_compact_block_artifact};
use zinder_testkit::sample_regtest_upgrade_activations;

use super::{
    CommitmentTreeSizes, ParsedSourceBlock, PreparedCanonicalBlock, ShieldedPointDecoding,
    parse_source_block, position_canonical_block, prepare_canonical_block_for_retention,
};
use crate::writer::construction::compact_block_commitments;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const EAGER: ShieldedPointDecoding = ShieldedPointDecoding::Eager;
const DEFERRED: ShieldedPointDecoding = ShieldedPointDecoding::DeferredForValidatorAcceptedBlocks;

/// Every repository block fixture.
const REPOSITORY_FIXTURES: [(&str, &str); 10] = [
    (
        "repo:zcash-mainnet-sprout-block-396",
        include_str!("../../tests/fixtures/zcash-mainnet-sprout-block-396.json"),
    ),
    (
        "repo:zcash-mainnet-sapling-spend-block-419202",
        include_str!("../../tests/fixtures/zcash-mainnet-sapling-spend-block-419202.json"),
    ),
    (
        "repo:zcash-testnet-sapling-block-1842432",
        include_str!("../../tests/fixtures/zcash-testnet-sapling-block-1842432.json"),
    ),
    (
        "repo:zcash-testnet-orchard-block-1842462",
        include_str!("../../tests/fixtures/zcash-testnet-orchard-block-1842462.json"),
    ),
    (
        "repo:z3-regtest-block-1",
        include_str!("../../tests/fixtures/z3-regtest-block-1.json"),
    ),
    (
        "repo:z3-regtest-ironwood-block-603",
        include_str!("../../tests/fixtures/z3-regtest-ironwood-block-603.json"),
    ),
    (
        "repo:zakura-1.8.6-regtest-orchard-block-111",
        include_str!("../../tests/fixtures/zakura-1.8.6-regtest-orchard-block-111.json"),
    ),
    (
        "repo:zakura-1.8.6-regtest-ironwood-block-132",
        include_str!("../../tests/fixtures/zakura-1.8.6-regtest-ironwood-block-132.json"),
    ),
    (
        "repo:zakura-1.8.6-regtest-nu7-block-162",
        include_str!("../../tests/fixtures/zakura-1.8.6-regtest-nu7-block-162.json"),
    ),
    (
        "repo:zebra-7.0.0-regtest-nu7-block-159",
        include_str!("../../tests/fixtures/zebra-7.0.0-regtest-nu7-block-159.json"),
    ),
];

struct FixtureBlock {
    label: String,
    source_block: SourceBlock,
    activations: NetworkUpgradeActivations,
}

/// Builds the activation table `zebra-chain` uses for `network`.
fn zebra_activations(
    network: Network,
    zebra_network: &ZebraNetwork,
) -> TestResult<NetworkUpgradeActivations> {
    let activations = zebra_network
        .activation_list()
        .into_iter()
        .filter_map(|(height, upgrade)| {
            upgrade
                .branch_id()
                .map(|branch_id| NetworkUpgradeActivation {
                    branch_id: ConsensusBranchId::new(u32::from(branch_id)),
                    activation_height: BlockHeight::new(height.0),
                    name: upgrade.to_string(),
                })
        })
        .collect();
    Ok(NetworkUpgradeActivations::new(network, activations)?)
}

/// The `zebra-test` 6.0.0 block vectors in the local cargo registry, or in
/// `ZINDER_TEST_ZEBRA_VECTORS_DIR`.
///
/// The vectors are read as files instead of through a `zebra-test`
/// dev-dependency, because that crate enables `tracing-subscriber`'s default
/// `ansi` feature, which colors the `zinder` binary's logs in workspace test
/// builds.
fn zebra_test_vectors_dir() -> TestResult<PathBuf> {
    if let Some(dir) = std::env::var_os("ZINDER_TEST_ZEBRA_VECTORS_DIR") {
        return Ok(PathBuf::from(dir));
    }
    let cargo_home = std::env::var_os("CARGO_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".cargo")))
        .ok_or("neither CARGO_HOME nor HOME is set")?;
    for index in fs::read_dir(cargo_home.join("registry").join("src"))? {
        let vectors = index?.path().join("zebra-test-6.0.0/src/vectors");
        if vectors.is_dir() {
            return Ok(vectors);
        }
    }
    Err("zebra-test 6.0.0 is not in the cargo registry; set ZINDER_TEST_ZEBRA_VECTORS_DIR".into())
}

/// Reads `block-{main,test}-A-BBB-CCC.{txt,bin}`, skipping the `-bad` vectors.
fn zebra_test_vector(path: &Path) -> TestResult<Option<(bool, u32, Vec<u8>)>> {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or("vector name is not UTF-8")?;
    let Some((stem, extension)) = name.rsplit_once('.') else {
        return Ok(None);
    };
    let Some((mainnet, digits)) = stem
        .strip_prefix("block-main-")
        .map(|digits| (true, digits))
        .or_else(|| {
            stem.strip_prefix("block-test-")
                .map(|digits| (false, digits))
        })
    else {
        return Ok(None);
    };
    if !digits
        .chars()
        .all(|character| character.is_ascii_digit() || character == '-')
    {
        return Ok(None);
    }
    let height = digits.replace('-', "").parse()?;
    let bytes = match extension {
        "txt" => hex::decode(fs::read_to_string(path)?.trim())?,
        "bin" => fs::read(path)?,
        _ => return Ok(None),
    };
    Ok(Some((mainnet, height, bytes)))
}

fn zebra_test_blocks() -> TestResult<Vec<FixtureBlock>> {
    let mainnet = zebra_activations(Network::ZcashMainnet, &ZebraNetwork::Mainnet)?;
    let testnet = zebra_activations(Network::ZcashTestnet, &ZebraNetwork::new_default_testnet())?;
    let mut paths = fs::read_dir(zebra_test_vectors_dir()?)?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<Result<Vec<_>, _>>()?;
    paths.sort();
    let mut blocks = Vec::new();
    for path in paths {
        let Some((is_mainnet, height, bytes)) = zebra_test_vector(&path)? else {
            continue;
        };
        let (network, label, activations) = if is_mainnet {
            (Network::ZcashMainnet, "zebra-test:main", &mainnet)
        } else {
            (Network::ZcashTestnet, "zebra-test:test", &testnet)
        };
        blocks.push(FixtureBlock {
            label: format!("{label}-{height}"),
            source_block: SourceBlock::from_raw_block_bytes(
                network,
                BlockHeight::new(height),
                bytes,
            )?,
            activations: activations.clone(),
        });
    }
    Ok(blocks)
}

fn repository_blocks() -> TestResult<Vec<FixtureBlock>> {
    let mainnet = zebra_activations(Network::ZcashMainnet, &ZebraNetwork::Mainnet)?;
    let testnet = zebra_activations(Network::ZcashTestnet, &ZebraNetwork::new_default_testnet())?;
    let mut blocks = Vec::new();
    for (label, fixture_json) in REPOSITORY_FIXTURES {
        let fixture: Value = serde_json::from_str(fixture_json)?;
        let field = |name: &str| {
            fixture
                .get(name)
                .ok_or_else(|| format!("{label} has no {name}"))
        };
        let (network, activations) = match field("network")?.as_str() {
            Some("zcash-mainnet") => (Network::ZcashMainnet, mainnet.clone()),
            Some("zcash-testnet") => (Network::ZcashTestnet, testnet.clone()),
            Some("zcash-regtest") => (Network::ZcashRegtest, sample_regtest_upgrade_activations()),
            other => return Err(format!("{label} has unknown network {other:?}").into()),
        };
        let height = u32::try_from(field("height")?.as_u64().ok_or("height")?)?;
        let raw = hex::decode(field("raw_block_hex")?.as_str().ok_or("raw_block_hex")?)?;
        blocks.push(FixtureBlock {
            label: label.to_owned(),
            source_block: SourceBlock::from_raw_block_bytes(
                network,
                BlockHeight::new(height),
                raw,
            )?,
            activations,
        });
    }
    Ok(blocks)
}

fn all_fixture_blocks() -> TestResult<Vec<FixtureBlock>> {
    let mut blocks = zebra_test_blocks()?;
    blocks.extend(repository_blocks()?);
    Ok(blocks)
}

fn parse(source_block: &SourceBlock, mode: ShieldedPointDecoding) -> TestResult<ParsedSourceBlock> {
    Ok(match mode {
        ShieldedPointDecoding::Eager => parse_source_block(source_block)?,
        ShieldedPointDecoding::DeferredForValidatorAcceptedBlocks => {
            zinder_source::with_validator_accepted_encodings(|| parse_source_block(source_block))?
        }
    })
}

fn prepare(
    block: &FixtureBlock,
    mode: ShieldedPointDecoding,
) -> Result<PreparedCanonicalBlock, super::CanonicalBlockConstructionError> {
    prepare_canonical_block_for_retention(
        &block.source_block,
        &block.activations,
        RawBlobRetention::All,
        mode,
    )
}

/// Compares the two parses transaction by transaction: identifiers, the
/// re-serialized bytes, the public fact sets, and the full `Debug` rendering
/// (which shows every decoded point).
fn assert_parses_match(block: &FixtureBlock) -> TestResult {
    let eager = parse(&block.source_block, EAGER)?;
    let deferred = parse(&block.source_block, DEFERRED)?;
    assert_eq!(
        eager.transaction_layout.transaction_sizes,
        deferred.transaction_layout.transaction_sizes
    );
    assert_eq!(eager.block.hash(), deferred.block.hash());
    assert_eq!(
        eager.block.zcash_serialize_to_vec()?,
        deferred.block.zcash_serialize_to_vec()?
    );
    assert_eq!(
        deferred.block.zcash_serialize_to_vec()?,
        block.source_block.raw_block_bytes
    );
    for ((eager_tx, deferred_tx), size) in eager
        .block
        .transactions
        .iter()
        .zip(&deferred.block.transactions)
        .zip(&eager.transaction_layout.transaction_sizes)
    {
        assert_eq!(eager_tx.hash(), deferred_tx.hash());
        assert_eq!(eager_tx.auth_digest(), deferred_tx.auth_digest());
        let height = Some(block.source_block.height);
        assert_eq!(
            transaction_public_fact_set_from_parsed(eager_tx, *size, height, &block.activations)?,
            transaction_public_fact_set_from_parsed(
                deferred_tx,
                *size,
                height,
                &block.activations
            )?,
        );
    }
    assert_eq!(
        format!("{:?}", eager.block),
        format!("{:?}", deferred.block)
    );
    Ok(())
}

/// Compares the prepared and positioned artifacts, the encoded compact block,
/// and the note commitments the tree hashers append.
fn assert_prepared_blocks_match(block: &FixtureBlock) -> TestResult {
    let (eager, deferred) = match (prepare(block, EAGER), prepare(block, DEFERRED)) {
        (Ok(eager), Ok(deferred)) => (eager, deferred),
        (Err(eager), Err(deferred)) => {
            assert_eq!(eager.to_string(), deferred.to_string(), "{}", block.label);
            return Err(format!("{}: both preparations failed: {eager}", block.label).into());
        }
        (eager, deferred) => {
            return Err(format!(
                "{}: eager {:?} but deferred {:?}",
                block.label,
                eager.err(),
                deferred.err()
            )
            .into());
        }
    };
    assert_eq!(eager.facts, deferred.facts);
    assert_eq!(eager.replay_envelope, deferred.replay_envelope);
    assert_eq!(eager.retained_raw_blobs, deferred.retained_raw_blobs);
    assert_eq!(eager.partial_compact_block, deferred.partial_compact_block);
    assert_eq!(eager.tree_size_additions, deferred.tree_size_additions);
    let eager_commitments = compact_block_commitments(&eager)?;
    let deferred_commitments = compact_block_commitments(&deferred)?;
    assert_eq!(eager_commitments.sapling, deferred_commitments.sapling);
    assert_eq!(eager_commitments.orchard, deferred_commitments.orchard);
    assert_eq!(eager_commitments.ironwood, deferred_commitments.ironwood);

    let eager = position_canonical_block(eager, &mut CommitmentTreeSizes::default())?;
    let deferred = position_canonical_block(deferred, &mut CommitmentTreeSizes::default())?;
    assert_eq!(
        encode_compact_block_artifact(&eager.compact_block),
        encode_compact_block_artifact(&deferred.compact_block)
    );
    assert_eq!(eager, deferred);
    Ok(())
}

/// Checks that every block parses and prepares identically in both modes, and
/// returns the shielded points those blocks carry.
fn assert_modes_match(blocks: &[FixtureBlock]) -> TestResult<(usize, ShieldedPointCounts)> {
    let mut totals = ShieldedPointCounts::default();
    let mut shielded_blocks = 0_usize;
    for block in blocks {
        assert_parses_match(block).map_err(|error| format!("{}: {error}", block.label))?;
        assert_prepared_blocks_match(block)?;
        let counts = shielded_point_counts(&parse(&block.source_block, EAGER)?.block);
        if counts.decoded_points() > 0 {
            shielded_blocks += 1;
        }
        totals.sapling_spends += counts.sapling_spends;
        totals.sapling_outputs += counts.sapling_outputs;
        totals.orchard_actions += counts.orchard_actions;
        totals.ironwood_actions += counts.ironwood_actions;
    }
    Ok((shielded_blocks, totals))
}

#[test]
fn deferred_point_decoding_matches_eager_decoding_for_every_repository_fixture() -> TestResult {
    let blocks = repository_blocks()?;
    assert_eq!(blocks.len(), REPOSITORY_FIXTURES.len());
    let (shielded_blocks, totals) = assert_modes_match(&blocks)?;
    assert!(shielded_blocks > 0);
    assert!(totals.sapling_spends > 0 && totals.sapling_outputs > 0);
    assert!(totals.orchard_actions > 0 && totals.ironwood_actions > 0);
    Ok(())
}

/// The CI test runners extract a nextest archive without a cargo registry, so
/// this reads the vectors only where `zebra-test` 6.0.0 has been fetched or
/// `ZINDER_TEST_ZEBRA_VECTORS_DIR` points at them.
#[test]
#[ignore = "reads zebra-test 6.0.0 block vectors from the local cargo registry"]
fn deferred_point_decoding_matches_eager_decoding_for_every_zebra_test_vector() -> TestResult {
    let blocks = zebra_test_blocks()?;
    // zebra-test 6.0.0 holds 42 Mainnet and 47 Testnet block vectors.
    assert_eq!(blocks.len(), 42 + 47);
    let (shielded_blocks, totals) = assert_modes_match(&blocks)?;
    assert!(
        shielded_blocks > 20,
        "only {shielded_blocks} shielded blocks"
    );
    assert!(totals.sapling_spends > 0 && totals.sapling_outputs > 0);
    Ok(())
}

/// Shows that preparation in each mode reaches the parser: a block whose
/// first Sapling spend has an invalid value commitment fails eager
/// preparation and passes deferred preparation.
#[test]
fn only_deferred_preparation_accepts_an_invalid_sapling_value_commitment() -> TestResult {
    let blocks = repository_blocks()?;
    let block = blocks
        .iter()
        .find(|block| block.label.ends_with("sapling-spend-block-419202"))
        .ok_or("missing Sapling spend fixture")?;
    let parsed = parse(&block.source_block, EAGER)?;
    let cv = parsed
        .block
        .transactions
        .iter()
        .find_map(|transaction| transaction.sapling_spends().next())
        .ok_or("fixture has no Sapling spend")?
        .cv()
        .to_bytes();
    let raw = &block.source_block.raw_block_bytes;
    let position = raw
        .windows(32)
        .position(|window| window == cv)
        .ok_or("cv not found in block")?;
    let mut mutated = FixtureBlock {
        label: format!("{}:invalid-cv", block.label),
        source_block: block.source_block.clone(),
        activations: block.activations.clone(),
    };
    mutated.source_block.raw_block_bytes[position..position + 32].copy_from_slice(&[0xff; 32]);

    assert!(matches!(
        prepare(&mutated, EAGER),
        Err(super::CanonicalBlockConstructionError::BlockParseFailed { .. })
    ));
    let deferred = prepare(&mutated, DEFERRED)?;
    assert_eq!(
        deferred
            .retained_raw_blobs
            .block_blob
            .map(|blob| blob.raw_block_bytes),
        Some(mutated.source_block.raw_block_bytes)
    );
    Ok(())
}

#[derive(Clone, Copy, Debug, Default)]
struct ShieldedPointCounts {
    sapling_spends: usize,
    sapling_outputs: usize,
    orchard_actions: usize,
    ironwood_actions: usize,
}

impl ShieldedPointCounts {
    /// Points an eager parse decompresses: `cv` and `rk` per spend, `cv` per
    /// output, and `cv_net`, `rk`, and `epk` per action.
    const fn decoded_points(self) -> usize {
        2 * self.sapling_spends
            + self.sapling_outputs
            + 3 * (self.orchard_actions + self.ironwood_actions)
    }

    const fn sapling_points(self) -> usize {
        2 * self.sapling_spends + self.sapling_outputs
    }

    const fn actions(self) -> usize {
        self.orchard_actions + self.ironwood_actions
    }

    /// Actions of a transaction with no Sapling component.
    const fn actions_without_sapling(self) -> usize {
        if self.sapling_points() == 0 {
            self.actions()
        } else {
            0
        }
    }
}

fn shielded_point_counts(block: &ZebraBlock) -> ShieldedPointCounts {
    let mut counts = ShieldedPointCounts::default();
    for transaction in &block.transactions {
        counts.sapling_spends += transaction.sapling_spends_count();
        counts.sapling_outputs += transaction.sapling_outputs().count();
        counts.orchard_actions += transaction.orchard_actions().count();
        counts.ironwood_actions += transaction.ironwood_actions().count();
    }
    counts
}

/// Timing samples for one block and mode.
struct Samples(Vec<Duration>);

impl Samples {
    fn min_micros(&self) -> f64 {
        self.0
            .iter()
            .min()
            .map_or(0.0, |min| min.as_secs_f64() * 1e6)
    }

    fn median_micros(&self) -> f64 {
        let mut sorted = self.0.clone();
        sorted.sort_unstable();
        sorted
            .get(sorted.len() / 2)
            .map_or(0.0, |median| median.as_secs_f64() * 1e6)
    }
}

fn time_operation(mut operation: impl FnMut() -> TestResult) -> TestResult<Duration> {
    let started = Instant::now();
    operation()?;
    Ok(started.elapsed())
}

/// Times `operation` in both modes, alternating modes over several rounds so
/// load changes on the host affect both alike.
fn time_both_modes(
    mut operation: impl FnMut(ShieldedPointDecoding) -> TestResult,
) -> TestResult<(Samples, Samples)> {
    const ROUNDS: usize = 7;
    const ROUND_BUDGET: Duration = Duration::from_millis(250);
    const MIN_ITERATIONS: usize = 15;
    let (mut eager, mut deferred) = (Vec::new(), Vec::new());
    for _ in 0..ROUNDS {
        for (mode, samples) in [(EAGER, &mut eager), (DEFERRED, &mut deferred)] {
            let round_started = Instant::now();
            let mut iterations = 0_usize;
            while iterations < MIN_ITERATIONS || round_started.elapsed() < ROUND_BUDGET {
                samples.push(time_operation(|| operation(mode))?);
                iterations += 1;
            }
        }
    }
    Ok((Samples(eager), Samples(deferred)))
}

#[allow(
    clippy::print_stderr,
    reason = "the prototype timing test reports its measurements on stderr"
)]
fn report(
    block: &FixtureBlock,
    counts: ShieldedPointCounts,
    stage: &str,
    samples: &(Samples, Samples),
) {
    let (eager, deferred) = samples;
    eprintln!(
        "TIMING\t{}\t{}\t{}\t{}\t{}\t{}\t{stage}\t{:.1}\t{:.1}\t{:.1}\t{:.1}\t{:.2}\t{}\t{}",
        block.label,
        block.source_block.raw_block_bytes.len(),
        counts.sapling_spends,
        counts.sapling_outputs,
        counts.orchard_actions,
        counts.ironwood_actions,
        eager.min_micros(),
        deferred.min_micros(),
        eager.median_micros(),
        deferred.median_micros(),
        eager.min_micros() / deferred.min_micros(),
        eager.0.len(),
        deferred.0.len(),
    );
}

fn measure_block(block: &FixtureBlock, counts: ShieldedPointCounts) -> TestResult {
    let parse_samples = time_both_modes(|mode| {
        black_box(parse(black_box(&block.source_block), mode)?);
        Ok(())
    })?;
    report(block, counts, "block_parse", &parse_samples);
    let prepare_samples = time_both_modes(|mode| {
        black_box(prepare(black_box(block), mode)?);
        Ok(())
    })?;
    report(block, counts, "prepare", &prepare_samples);
    Ok(())
}

/// Builds a block of `source`'s header and coinbase followed by copies of
/// one of its transactions, up to `target_bytes`.
///
/// The header's Merkle root no longer matches, which block parsing and
/// preparation do not check.
fn replicated_block(
    source: &FixtureBlock,
    transaction_index: usize,
    target_bytes: usize,
) -> TestResult<FixtureBlock> {
    let parsed = parse(&source.source_block, EAGER)?;
    let coinbase = parsed
        .block
        .transactions
        .first()
        .ok_or("block has no coinbase")?
        .zcash_serialize_to_vec()?;
    let repeated = parsed
        .block
        .transactions
        .get(transaction_index)
        .ok_or("no such transaction")?
        .zcash_serialize_to_vec()?;
    let header = parsed.block.header.zcash_serialize_to_vec()?;
    let copies = target_bytes.saturating_sub(header.len() + coinbase.len()) / repeated.len();
    let mut raw = header;
    CompactSizeMessage::try_from(copies + 1)?.zcash_serialize(&mut raw)?;
    raw.extend_from_slice(&coinbase);
    for _ in 0..copies {
        raw.extend_from_slice(&repeated);
    }
    Ok(FixtureBlock {
        label: format!("synthetic:{}x{copies}", source.label),
        source_block: SourceBlock::from_raw_block_bytes(
            source.source_block.network,
            source.source_block.height,
            raw,
        )?,
        activations: source.activations.clone(),
    })
}

/// Finds the non-coinbase transaction with the most points chosen by `score`.
fn heaviest_transaction(
    blocks: &[(FixtureBlock, ShieldedPointCounts)],
    score: impl Fn(ShieldedPointCounts) -> usize,
) -> TestResult<(usize, usize)> {
    let mut best = (0, 0, 0);
    for (block_index, (block, _)) in blocks.iter().enumerate() {
        let parsed = parse(&block.source_block, EAGER)?;
        for (transaction_index, transaction) in parsed.block.transactions.iter().enumerate().skip(1)
        {
            let counts = shielded_point_counts(&ZebraBlock {
                header: parsed.block.header.clone(),
                transactions: vec![transaction.clone()],
            });
            if score(counts) > best.0 {
                best = (score(counts), block_index, transaction_index);
            }
        }
    }
    Ok((best.1, best.2))
}

/// Prints parse and preparation timings with and without deferral.
///
/// Run in release mode:
/// `cargo nextest run --release -p zinder-ingest --lib --run-ignored=all
/// --no-capture -E 'test(deferred_point_decoding_timings)'`
#[test]
#[ignore = "TEST PROTOTYPE: timing report, run in release mode"]
fn deferred_point_decoding_timings() -> TestResult {
    let mut blocks = Vec::new();
    for block in all_fixture_blocks()? {
        let counts = shielded_point_counts(&parse(&block.source_block, EAGER)?.block);
        if counts.decoded_points() > 0 {
            blocks.push((block, counts));
        }
    }
    for (block, counts) in &blocks {
        measure_block(block, *counts)?;
    }
    for score in [
        ShieldedPointCounts::sapling_points as fn(ShieldedPointCounts) -> usize,
        ShieldedPointCounts::actions,
        ShieldedPointCounts::actions_without_sapling,
    ] {
        let (block_index, transaction_index) = heaviest_transaction(&blocks, score)?;
        let (source, _) = blocks.get(block_index).ok_or("no shielded block")?;
        let synthetic = replicated_block(source, transaction_index, 1_900_000)?;
        let counts = shielded_point_counts(&parse(&synthetic.source_block, EAGER)?.block);
        assert_parses_match(&synthetic)?;
        assert_prepared_blocks_match(&synthetic)?;
        measure_block(&synthetic, counts)?;
    }
    Ok(())
}
