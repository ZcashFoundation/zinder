//! Hashing cost a wallet transition pays for each transparent output.
//!
//! Creating or spending one output folds an unspent row, its by-address row,
//! and a balance row into the wallet projection accumulator, and the output
//! into the UTXO-set commitment. This benchmark reports nanoseconds per call
//! for each of those folds on representative rows. Timings depend on the host,
//! the build profile, and the `ChaCha` backend the host selects, so it asserts
//! nothing about them. Run it in release on an idle host:
//!
//! ```text
//! cargo nextest run -p zinder-wallet-projection --profile=ci-perf \
//!   --cargo-profile release --run-ignored=all --no-capture \
//!   -E 'test(/^perf::digest_hashing::/)'
//! ```

use std::hint::black_box;
use std::time::{Duration, Instant};

use zinder_core::wire::UtxoSetCommitmentElement;
use zinder_core::{
    BlockHash, BlockHeight, BlockId, Network, TransactionId, TransparentLock, TransparentOutPoint,
};
use zinder_wallet_projection::TransparentUtxoSetCommitment;
use zinder_wallet_projection::{
    WalletAddressBalance, WalletAddressUnspentOutputKey, WalletOutpointKey,
    WalletProjectionContractError, WalletProjectionDigestBuilder, WalletProjectionRowFamily,
    WalletTransactionPosition, WalletUnspentOutput,
};

const CALLS_PER_ROUND: u32 = 4_096;
const ROUNDS: usize = 9;

/// A pay-to-public-key-hash `scriptPubKey`, the most common transparent output.
const P2PKH_SCRIPT: [u8; 25] = [
    0x76, 0xa9, 0x14, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a,
    0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0x5a, 0x88, 0xac,
];

#[test]
#[ignore = "manual report-only benchmark; run in release on an idle host"]
fn row_hashing_reports_nanoseconds_per_call() -> Result<(), WalletProjectionContractError> {
    let output = representative_output()?;
    let unspent_key = WalletOutpointKey::new(output.outpoint);
    let unspent_value = output.encode_value()?;
    let by_address_key = WalletAddressUnspentOutputKey::new(&output);
    let balance = WalletAddressBalance {
        lock_hash: output.lock_hash(),
        balance_zat: output.value_zat,
    };

    let (unspent_append, unspent_remove) = row_costs(
        WalletProjectionRowFamily::TransparentUnspentOutput,
        unspent_key.as_bytes(),
        &unspent_value,
    )?;
    let (by_address_append, by_address_remove) = row_costs(
        WalletProjectionRowFamily::TransparentUnspentOutputByAddress,
        by_address_key.as_bytes(),
        &[],
    )?;
    let (balance_append, balance_remove) = row_costs(
        WalletProjectionRowFamily::TransparentAddressBalance,
        &balance.encode_key(),
        &balance.encode_value(),
    )?;
    let utxo_insert = utxo_commitment_insert_cost(&UtxoSetCommitmentElement {
        network_id: Network::ZcashTestnet.id(),
        outpoint: output.outpoint,
        value_zat: output.value_zat,
        lock: (&output.lock).into(),
        block_height: output.created_at.block.height,
    });

    #[allow(
        clippy::print_stderr,
        reason = "report-only benchmark prints its measurements for operator review"
    )]
    {
        eprintln!(
            "wallet_digest_hashing unspent_append_ns={unspent_append} \
             unspent_remove_ns={unspent_remove} by_address_append_ns={by_address_append} \
             by_address_remove_ns={by_address_remove} balance_append_ns={balance_append} \
             balance_remove_ns={balance_remove} utxo_commitment_insert_ns={utxo_insert} \
             (calls_per_round={CALLS_PER_ROUND} rounds={ROUNDS} median)",
        );
    }
    Ok(())
}

fn representative_output() -> Result<WalletUnspentOutput, WalletProjectionContractError> {
    let transaction_id = TransactionId::from_bytes([0x11; 32]);
    WalletUnspentOutput::new(
        TransparentOutPoint::new(transaction_id, 1),
        TransparentLock::script(P2PKH_SCRIPT),
        150_000,
        WalletTransactionPosition::new(
            transaction_id,
            7,
            BlockId::new(
                BlockHeight::new(4_600_001),
                BlockHash::from_bytes([0x33; 32]),
            ),
        ),
    )
}

/// Returns the median nanoseconds per `append_row` and per `remove_row` call.
fn row_costs(
    family: WalletProjectionRowFamily,
    key: &[u8],
    encoded_value: &[u8],
) -> Result<(u128, u128), WalletProjectionContractError> {
    let mut append_rounds = Vec::with_capacity(ROUNDS);
    let mut remove_rounds = Vec::with_capacity(ROUNDS);
    for _ in 0..ROUNDS {
        let mut builder = WalletProjectionDigestBuilder::new();
        let started = Instant::now();
        for _ in 0..CALLS_PER_ROUND {
            builder.append_row(family, black_box(key), black_box(encoded_value))?;
        }
        append_rounds.push(started.elapsed());
        let started = Instant::now();
        for _ in 0..CALLS_PER_ROUND {
            builder.remove_row(family, black_box(key), black_box(encoded_value))?;
        }
        remove_rounds.push(started.elapsed());
        black_box(builder.finish());
    }
    Ok((
        median_nanos_per_call(append_rounds),
        median_nanos_per_call(remove_rounds),
    ))
}

/// Returns the median nanoseconds per `TransparentUtxoSetCommitment::insert`.
fn utxo_commitment_insert_cost(element: &UtxoSetCommitmentElement<'_>) -> u128 {
    let mut rounds = Vec::with_capacity(ROUNDS);
    for _ in 0..ROUNDS {
        let mut commitment = TransparentUtxoSetCommitment::empty();
        let started = Instant::now();
        for _ in 0..CALLS_PER_ROUND {
            commitment.insert(black_box(element));
        }
        rounds.push(started.elapsed());
        black_box(commitment.display_digest());
    }
    median_nanos_per_call(rounds)
}

fn median_nanos_per_call(mut rounds: Vec<Duration>) -> u128 {
    rounds.sort_unstable();
    rounds[rounds.len() / 2].as_nanos() / u128::from(CALLS_PER_ROUND)
}

#[test]
#[ignore = "manual report-only benchmark; run in release on an idle host"]
fn lthash16_batched_vs_single_reports_nanoseconds_per_element() {
    use zinder_wallet_projection::{
        LTHASH16_EXPANSION_LEN, expand_lthash16_element, fold_lthash16_elements,
    };

    let personal = zinder_core::wire::UTXO_SET_COMMITMENT_PERSONAL;
    let elements: Vec<Vec<u8>> = (0..CALLS_PER_ROUND)
        .map(|index| {
            let mut preimage = vec![0u8; 96];
            preimage[..4].copy_from_slice(&index.to_le_bytes());
            preimage[4..36].fill(u8::try_from(index & 0xff).unwrap_or(0));
            preimage
        })
        .collect();

    let mut single_rounds = Vec::with_capacity(ROUNDS);
    let mut batched_rounds = Vec::with_capacity(ROUNDS);
    for _ in 0..ROUNDS {
        let mut single_acc = [0u8; LTHASH16_EXPANSION_LEN];
        let started = Instant::now();
        for element in &elements {
            let expansion = expand_lthash16_element(&personal, black_box(element));
            let (acc_lanes, _) = single_acc.as_chunks_mut::<2>();
            let (elem_lanes, _) = expansion.as_chunks::<2>();
            for (acc, lane) in acc_lanes.iter_mut().zip(elem_lanes) {
                *acc = u16::from_le_bytes(*acc)
                    .wrapping_add(u16::from_le_bytes(*lane))
                    .to_le_bytes();
            }
        }
        single_rounds.push(started.elapsed());

        let mut batched_acc = [0u8; LTHASH16_EXPANSION_LEN];
        let started = Instant::now();
        fold_lthash16_elements(
            &mut batched_acc,
            &personal,
            black_box(&elements),
            u16::wrapping_add,
        );
        batched_rounds.push(started.elapsed());

        assert_eq!(batched_acc, single_acc);
        black_box(batched_acc);
    }

    let single_ns = median_nanos_per_call(single_rounds);
    let batched_ns = median_nanos_per_call(batched_rounds);
    #[allow(
        clippy::print_stderr,
        reason = "report-only benchmark prints its measurements for operator review"
    )]
    {
        eprintln!(
            "lthash16_batch_bench single_ns={single_ns} batched_4way_ns={batched_ns} (elements_per_round={CALLS_PER_ROUND} rounds={ROUNDS} median)"
        );
    }
}

#[test]
#[ignore = "manual report-only benchmark; run in release on an idle host"]
fn digest_batcher_vs_append_row_reports_nanoseconds_per_row()
-> Result<(), WalletProjectionContractError> {
    let output = representative_output()?;
    let unspent_key = WalletOutpointKey::new(output.outpoint);
    let unspent_value = output.encode_value()?;
    let element = UtxoSetCommitmentElement {
        network_id: Network::ZcashTestnet.id(),
        outpoint: output.outpoint,
        value_zat: output.value_zat,
        lock: (&output.lock).into(),
        block_height: output.created_at.block.height,
    };

    let (serial_row_ns, into_row_ns, batcher_row_ns) =
        measure_row_batching_ns(unspent_key.as_bytes(), &unspent_value)?;
    let (serial_utxo_ns, batcher_utxo_ns) = measure_utxo_batching_ns(&element);

    #[allow(
        clippy::print_stderr,
        reason = "report-only benchmark prints its measurements for operator review"
    )]
    {
        eprintln!(
            "wallet_batcher_bench row_serial_ns={serial_row_ns} row_into_ns={into_row_ns} \
             row_4way_ns={batcher_row_ns} utxo_serial_ns={serial_utxo_ns} \
             utxo_4way_ns={batcher_utxo_ns} (calls_per_round={CALLS_PER_ROUND} rounds={ROUNDS} median)"
        );
    }
    Ok(())
}

fn measure_row_batching_ns(
    key: &[u8],
    encoded_value: &[u8],
) -> Result<(u128, u128, u128), WalletProjectionContractError> {
    use zinder_wallet_projection::WalletProjectionDigestBatcher;

    let mut serial_rounds = Vec::with_capacity(ROUNDS);
    let mut into_rounds = Vec::with_capacity(ROUNDS);
    let mut batcher_rounds = Vec::with_capacity(ROUNDS);
    for _ in 0..ROUNDS {
        let mut serial_digest = WalletProjectionDigestBuilder::new();
        let started = Instant::now();
        for _ in 0..CALLS_PER_ROUND {
            serial_digest.append_row(
                WalletProjectionRowFamily::TransparentUnspentOutput,
                black_box(key),
                black_box(encoded_value),
            )?;
        }
        serial_rounds.push(started.elapsed());

        let mut into_digest = WalletProjectionDigestBuilder::new();
        let mut scratch = Vec::with_capacity(256);
        let started = Instant::now();
        for _ in 0..CALLS_PER_ROUND {
            into_digest.append_row_into(
                WalletProjectionRowFamily::TransparentUnspentOutput,
                black_box(key),
                black_box(encoded_value),
                &mut scratch,
            )?;
        }
        into_rounds.push(started.elapsed());

        let mut batched_digest = WalletProjectionDigestBuilder::new();
        let mut batcher = WalletProjectionDigestBatcher::new();
        let started = Instant::now();
        for _ in 0..CALLS_PER_ROUND {
            batcher.push(
                &mut batched_digest,
                WalletProjectionRowFamily::TransparentUnspentOutput,
                black_box(key),
                black_box(encoded_value),
            )?;
        }
        batcher.flush(&mut batched_digest);
        batcher_rounds.push(started.elapsed());

        assert_eq!(into_digest.accumulator(), serial_digest.accumulator());
        assert_eq!(batched_digest.accumulator(), serial_digest.accumulator());
        black_box(batched_digest.finish());
    }
    Ok((
        median_nanos_per_call(serial_rounds),
        median_nanos_per_call(into_rounds),
        median_nanos_per_call(batcher_rounds),
    ))
}

fn measure_utxo_batching_ns(element: &UtxoSetCommitmentElement<'_>) -> (u128, u128) {
    use zinder_wallet_projection::TransparentUtxoSetCommitmentBatcher;

    let mut serial_rounds = Vec::with_capacity(ROUNDS);
    let mut batcher_rounds = Vec::with_capacity(ROUNDS);
    for _ in 0..ROUNDS {
        let mut serial_utxo = TransparentUtxoSetCommitment::empty();
        let started = Instant::now();
        for _ in 0..CALLS_PER_ROUND {
            serial_utxo.insert(black_box(element));
        }
        serial_rounds.push(started.elapsed());

        let mut batched_utxo = TransparentUtxoSetCommitment::empty();
        let mut utxo_batcher = TransparentUtxoSetCommitmentBatcher::new();
        let started = Instant::now();
        for _ in 0..CALLS_PER_ROUND {
            utxo_batcher.push(&mut batched_utxo, black_box(element));
        }
        utxo_batcher.flush(&mut batched_utxo);
        batcher_rounds.push(started.elapsed());

        assert_eq!(batched_utxo, serial_utxo);
        black_box(batched_utxo.display_digest());
    }
    (
        median_nanos_per_call(serial_rounds),
        median_nanos_per_call(batcher_rounds),
    )
}
