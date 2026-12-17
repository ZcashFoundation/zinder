//! A final filter can hide a full scan behind a small result. Count live
//! tuples read inside the query's transaction, including index fetches.

use eyre::Result;
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{NoTls, Row, Transaction};
use zinder_core::{BlockHeight, BlockHeightRange};
use zinder_store::HeightOrder;

use super::{
    CompactRangePage, CompactReadTarget, ShieldedRangeByteBudget, compact_read_plan_sql,
    parse_compact_read_plan,
};
use crate::render_schema_ddl;

const TIP: u32 = 1_000;
const PAYLOAD_BYTES: u16 = 1_000;
/// Four payloads fit. The walk inspects a fifth row to find the boundary.
const PAGE_BUDGET: u16 = 4_500;
const ROWS_VISITED: u32 = 5;

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_live_page_scans_the_same_rows_for_a_longer_offer() -> Result<()> {
    let url = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
    let (mut client, connection) = tokio_postgres::connect(&url, NoTls).await?;
    let driver = tokio::spawn(connection);
    let txn = client.transaction().await?;
    let schema = format!("zpg_live_page_{}", std::process::id());
    txn.batch_execute(&format!(
        "CREATE SCHEMA {schema};
         {}
         SET LOCAL search_path TO {schema};
         INSERT INTO live_tail_block
             (height, block_hash, previous_block_hash, compact_block_bytes,
              compact_block_proto, canonical_replay_bytes)
         SELECT height, '', '', decode(repeat('00', {PAYLOAD_BYTES}), 'hex'), 'wire', ''
         FROM generate_series(1, {TIP}) height;
         ANALYZE live_tail_block",
        render_schema_ddl(&schema, zinder_core::Network::ZcashRegtest),
    ))
    .await?;
    assert_page_cost(&txn, &schema).await?;
    // A seal leaves a live copy of the newest segment until the next seal.
    txn.batch_execute(&format!(
        "INSERT INTO settled_segment_catalog
            (start_height, end_height, end_hash, segment_blocks, modules_mask,
             shielded_content_sha256, shielded_file_sha256, shielded_index_sha256,
             shielded_byte_len, end_sequence_digest_version, end_sequence_block_count,
             end_sequence_digest)
         SELECT 1, {TIP}, digest, {TIP}, 1, digest, digest, digest, 1, 1, {TIP}, digest
         FROM (SELECT decode(repeat('00', 32), 'hex') AS digest) hashes;
         ANALYZE settled_segment_catalog"
    ))
    .await?;
    assert_page_cost(&txn, &schema).await?;
    txn.rollback().await?;
    drop(client);
    driver.await??;
    Ok(())
}

async fn assert_page_cost(txn: &Transaction<'_>, schema: &str) -> Result<()> {
    for order in [HeightOrder::Ascending, HeightOrder::Descending] {
        let short = page_reads(txn, schema, order, 100).await?;
        let long = page_reads(txn, schema, order, TIP).await?;
        assert_eq!(
            (short.walk, long.walk),
            (i64::from(ROWS_VISITED), i64::from(ROWS_VISITED)),
            "{order:?} short and long offers"
        );
        assert_eq!(short.full_scan, 100, "{order:?} short control");
        assert_eq!(long.full_scan, i64::from(TIP), "{order:?} long control");
    }
    Ok(())
}

struct PageReads {
    walk: i64,
    full_scan: i64,
}

async fn page_reads(
    txn: &Transaction<'_>,
    schema: &str,
    order: HeightOrder,
    offered: u32,
) -> Result<PageReads> {
    let (start, end, expected) = match order {
        HeightOrder::Ascending => (1, offered, 1..=ROWS_VISITED),
        HeightOrder::Descending => (TIP + 1 - offered, TIP, TIP + 1 - ROWS_VISITED..=TIP),
    };
    let range = BlockHeightRange::inclusive(BlockHeight::new(start), BlockHeight::new(end));
    let sql = compact_read_plan_sql(
        schema,
        "SELECT $3 AS lo, $4 AS hi",
        CompactReadTarget::Range(CompactRangePage {
            range,
            order,
            budget: ShieldedRangeByteBudget {
                max_bytes: usize::from(PAGE_BUDGET),
                allow_oversized_first: true,
                enforce_wire_fee_limit: true,
            },
            include_proto: true,
        }),
    );
    let (rows, walk) = measure(txn, &sql, range).await?;
    let (_, (_, _, live), _) = parse_compact_read_plan(&rows)?;
    let heights: Vec<_> = live.iter().map(|row| row.height.value()).collect();
    let boundary = match order {
        HeightOrder::Ascending => *expected.end(),
        HeightOrder::Descending => *expected.start(),
    };
    for row in &live {
        if row.height.value() == boundary {
            assert!(row.compact.is_none());
            assert_eq!(row.proto, [] as [u8; 0]);
        } else {
            assert_eq!(
                row.compact.as_ref().map(Vec::len),
                Some(usize::from(PAYLOAD_BYTES))
            );
            assert_eq!(row.proto, b"wire");
        }
    }
    assert_eq!(heights, expected.collect::<Vec<_>>());

    let (rows, full_scan) = measure(txn, &full_scan_sql(order), range).await?;
    let mut control = rows
        .iter()
        .map(|row| u32::try_from(row.get::<_, i64>("height")))
        .collect::<Result<Vec<_>, _>>()?;
    control.sort_unstable();
    assert_eq!(control, heights);
    Ok(PageReads { walk, full_scan })
}

async fn measure(
    txn: &Transaction<'_>,
    sql: &str,
    range: BlockHeightRange,
) -> Result<(Vec<Row>, i64)> {
    let pinned_hash: &[u8] = &[];
    let params: [(&(dyn ToSql + Sync), Type); 6] = [
        (&i64::from(TIP), Type::INT8),
        (&pinned_hash, Type::BYTEA),
        (&i64::from(range.start.value()), Type::INT8),
        (&i64::from(range.end.value()), Type::INT8),
        (&i64::from(PAGE_BUDGET), Type::INT8),
        (&true, Type::BOOL),
    ];

    // Planning can probe the index endpoints. Measure those reads separately
    // with the same parameters and without executing the statement.
    let before = tuples_read(txn).await?;
    txn.query_typed(&format!("EXPLAIN {sql}"), &params).await?;
    let planned = tuples_read(txn).await?;
    let rows = txn.query_typed(sql, &params).await?;
    let executed = tuples_read(txn).await?;
    Ok((rows, (executed - planned) - (planned - before)))
}

async fn tuples_read(txn: &Transaction<'_>) -> Result<i64> {
    let row = txn
        .query_one(
            "SELECT COALESCE(seq_tup_read, 0) + COALESCE(idx_tup_fetch, 0)
         FROM pg_stat_xact_user_tables
         WHERE relid = 'live_tail_block'::regclass",
            &[],
        )
        .await?;
    Ok(row.try_get(0)?)
}

/// A window sum returns the same candidate blocks after reading the whole offer.
fn full_scan_sql(order: HeightOrder) -> String {
    let direction = match order {
        HeightOrder::Ascending => "ASC",
        HeightOrder::Descending => "DESC",
    };
    format!(
        "SELECT height, compact_block_bytes
         FROM (
             SELECT height, compact_block_bytes,
                    SUM(octet_length(compact_block_bytes)) OVER (
                        ORDER BY height {direction}
                        ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
                    ) AS bytes_before
             FROM live_tail_block
             WHERE height BETWEEN $3 AND $4 AND height <= $1
         ) live
         WHERE bytes_before IS NULL OR bytes_before < $5"
    )
}
