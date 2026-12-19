//! Header admission for the PostgreSQL wallet projection.
//!
//! The schema owner records the wallet's header when it creates the tables,
//! and no runtime role writes it. Every wallet open, refresh, and build
//! start admits the header in the transaction that then reads
//! `wallet_control`, under the shared [`zinder_store::schema_admission`]
//! decision.
//!
//! The schema owner upgrades a wallet in place where this binary declares a
//! step from the stored schema, and records the step in the wallet's own
//! `schema_migrations_v1` ledger. A role that meets such a wallet, or one whose
//! step is unfinished, waits with
//! [`PostgresStoreError::SchemaAdmissionWait`] and opens again once the owner
//! finishes.
//!
//! The one-query checks hold only while the header and the ledger are plain
//! tables with row-level security off, as on the canonical store. A policy
//! could hide an unfinished step from the role that asks, so any other wallet
//! is inspected in full with `row_security` off, which fails the read for a
//! role a policy filters.
//!
//! A wallet has no staged copy: without a step it is rebuilt from canonical
//! history in an empty schema. A header this binary neither reads nor
//! upgrades is therefore refused, where the shared decision would have a
//! role wait for the owner to prepare a replacement.

use tokio_postgres::Transaction;
use tokio_postgres::types::Type;
use zinder_core::Network;
use zinder_store::schema_admission::{
    AdmissionContext, AdmissionRole, Disposition, ReasonCode, StoreContents, StoreIdentity,
    StoreObservation,
};

use crate::PostgresStoreError;
use crate::canonical_admission::admission_tables_are_plain_sql;
use crate::schema_inspection::{
    HEADER_TABLE, LEDGER_TABLE, inspect_canonical_store_in_txn, ledger_blocks_fast_admission_sql,
};
use crate::schema_upgrade::wallet_schema_support;

const OPERATION: &str = "admitting postgres wallet schema";

/// Admits the wallet schema `schema` for `role` as the first statements of
/// `txn`, and returns `false` for a schema that is missing or holds nothing.
///
/// One query proves the common case. Any other header is inspected in full,
/// which names what is wrong.
///
/// # Errors
///
/// Returns [`PostgresStoreError::SchemaAdmissionRefused`] or
/// [`PostgresStoreError::AdmissionRefused`] when the schema holds anything
/// but a wallet this binary reads on `network`, and the database's own error
/// when the header cannot be read.
pub(crate) async fn admit_wallet_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
    network: Network,
    role: AdmissionRole,
) -> Result<bool, PostgresStoreError> {
    if header_admits(txn, schema, network).await? {
        return Ok(true);
    }
    let observation = inspect_canonical_store_in_txn(txn, schema).await?;
    if observation == StoreObservation::new(StoreContents::Empty) {
        return Ok(false);
    }
    let assessment = AdmissionContext::new(wallet_schema_support(), network).assess(observation);
    open_or_refuse(schema, assessment.disposition(role)).map(|()| true)
}

/// Turns a disposition on a wallet that holds something into an open, a wait
/// for the schema owner's step, or a final refusal. The owner's step is the
/// only work a role waits for on such a wallet.
fn open_or_refuse(schema: &str, disposition: Disposition) -> Result<(), PostgresStoreError> {
    match disposition {
        Disposition::Open(_) => Ok(()),
        Disposition::Refuse(reason) => Err(PostgresStoreError::SchemaAdmissionRefused { reason }),
        Disposition::Wait(
            code @ (ReasonCode::MigrationRequired | ReasonCode::MigrationInProgress),
        ) => Err(PostgresStoreError::SchemaAdmissionWait { code }),
        Disposition::Perform(_)
        | Disposition::Wait(_)
        | Disposition::CheckInputs(_)
        | Disposition::NoOwnerWork
        | Disposition::Report => Err(PostgresStoreError::admission(format!(
            "this release does not read the wallet in schema '{schema}'; set \
             wallet.postgres.schema to a new name, or drop the schema, and the projector \
             rebuilds the wallet from the canonical store"
        ))),
    }
}

/// Whether the header is a wallet's on `network` that this binary reads, and
/// its ledger records no unfinished step and none past the header.
///
/// One statement reads both tables, so they come from one snapshot. It holds
/// only for tables no row-level security policy can filter.
async fn header_admits(
    txn: &Transaction<'_>,
    schema: &str,
    network: Network,
) -> Result<bool, PostgresStoreError> {
    let sql_error = |error| PostgresStoreError::sql(OPERATION, &error);
    let header = format!("{schema}.{HEADER_TABLE}");
    let ledger = format!("{schema}.{LEDGER_TABLE}");
    let both_exist: bool = txn
        .query_typed_one(
            "SELECT pg_catalog.to_regclass($1) IS NOT NULL \
                AND pg_catalog.to_regclass($2) IS NOT NULL",
            &[(&header, Type::TEXT), (&ledger, Type::TEXT)],
        )
        .await
        .map_err(sql_error)?
        .get(0);
    if !both_exist {
        return Ok(false);
    }
    let binary = i32::from(wallet_schema_support().schema().get());
    let blocks = ledger_blocks_fast_admission_sql("step.", "store.schema_version");
    let admitted: Option<bool> = txn
        .query_typed_one(
            &format!(
                "SELECT pg_catalog.count(*) = 1 AND pg_catalog.bool_and( \
                     identity = $1 AND network = $2 \
                     AND compat_floor <= $3 AND schema_version >= $3 \
                     AND NOT EXISTS ( \
                         SELECT 1 FROM ONLY {ledger} step \
                         WHERE {blocks})) \
                        AND {plain} \
                 FROM ONLY {header} store",
                plain = admission_tables_are_plain_sql(schema),
            ),
            &[
                (&StoreIdentity::Wallet.as_str(), Type::TEXT),
                (
                    &zinder_core::wire::encode_zinder_native_chain_name(network),
                    Type::TEXT,
                ),
                (&binary, Type::INT4),
            ],
        )
        .await
        .map_err(sql_error)?
        .get(0);
    Ok(admitted == Some(true))
}

/// Requires, inside the transaction that just took the wallet's fence row,
/// that the header still admits this binary's writer and no step is
/// unfinished.
///
/// The schema owner takes the fence row before it records a step, so a claim
/// that passes this check either commits before the step begins, and the step
/// then ends its term, or waits for the step's first transaction and fails
/// here. The projector's open already admitted the wallet on its network, so
/// this check reads the schema alone.
///
/// One query decides for plain tables. Where row-level security is enabled
/// on the header or the ledger, the full inspection decides instead.
///
/// # Errors
///
/// Returns [`PostgresStoreError::SchemaAdmissionWait`] while a step is
/// unfinished, and the admission's refusal for a header that no longer
/// admits this binary.
pub(crate) async fn recheck_wallet_writer_in_txn(
    txn: &Transaction<'_>,
    schema: &str,
) -> Result<(), PostgresStoreError> {
    let sql_error = |error| PostgresStoreError::sql(OPERATION, &error);
    let no_wallet = || {
        PostgresStoreError::admission(format!(
            "wallet schema '{schema}' no longer holds a wallet this writer admits"
        ))
    };
    let header = format!("{schema}.{HEADER_TABLE}");
    let ledger = format!("{schema}.{LEDGER_TABLE}");
    let both_exist: bool = txn
        .query_typed_one(
            "SELECT pg_catalog.to_regclass($1) IS NOT NULL \
                AND pg_catalog.to_regclass($2) IS NOT NULL",
            &[(&header, Type::TEXT), (&ledger, Type::TEXT)],
        )
        .await
        .map_err(sql_error)?
        .get(0);
    if !both_exist {
        return Err(no_wallet());
    }
    let binary = i32::from(wallet_schema_support().schema().get());
    let blocks = ledger_blocks_fast_admission_sql("step.", "store.schema_version");
    let row = txn
        .query_typed_one(
            &format!(
                "SELECT (SELECT pg_catalog.count(*) = 1 AND pg_catalog.bool_and( \
                             identity = $1 AND compat_floor <= $2 AND schema_version >= $2 \
                             AND NOT EXISTS ( \
                                 SELECT 1 FROM ONLY {ledger} step \
                                 WHERE {blocks})) \
                         FROM ONLY {header} store), \
                        EXISTS (SELECT 1 FROM ONLY {ledger} WHERE finished_at IS NULL), \
                        (SELECT pg_catalog.min(network) FROM ONLY {header}), \
                        {plain}",
                plain = admission_tables_are_plain_sql(schema),
            ),
            &[
                (&StoreIdentity::Wallet.as_str(), Type::TEXT),
                (&binary, Type::INT4),
            ],
        )
        .await
        .map_err(sql_error)?;
    let (admitted, unfinished): (Option<bool>, bool) = (row.get(0), row.get(1));
    // A row-level security policy can hide an unfinished step or a header
    // row from this query, so its answers count only for plain tables.
    let plain: bool = row.get(3);
    if plain && unfinished {
        return Err(PostgresStoreError::SchemaAdmissionWait {
            code: ReasonCode::MigrationInProgress,
        });
    }
    if plain && admitted == Some(true) {
        return Ok(());
    }
    // The full inspection names what changed, on the network the header
    // records. It reads with `row_security` off, so it fails for a role a
    // policy filters and decides for every other role.
    let recorded: Option<&str> = row.get(2);
    let Some(network) =
        recorded.and_then(|name| zinder_core::wire::decode_zinder_native_chain_name(name).ok())
    else {
        return Err(no_wallet());
    };
    let observation = inspect_canonical_store_in_txn(txn, schema).await?;
    let assessment = AdmissionContext::new(wallet_schema_support(), network).assess(observation);
    open_or_refuse(schema, assessment.disposition(AdmissionRole::Writer))?;
    if plain {
        return Err(no_wallet());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use eyre::{OptionExt, Result};
    use zinder_core::Network;
    use zinder_store::schema_admission::{
        AdmissionContext, AdmissionRole, MigrationStep, ReasonCode, SchemaSupport, SchemaVersion,
        StoreContents, StoreEngine, StoreHeader, StoreIdentity, StoreObservation,
    };

    use super::open_or_refuse;
    use crate::PostgresStoreError;

    fn older_wallet() -> Result<(SchemaVersion, StoreObservation)> {
        let (one, two) = (
            SchemaVersion::BASELINE,
            SchemaVersion::new(2).ok_or_eyre("schema 2")?,
        );
        let held = StoreHeader::new(StoreIdentity::Wallet, Network::ZcashRegtest, one, one)
            .ok_or_eyre("header")?;
        Ok((two, StoreObservation::new(StoreContents::Header(held))))
    }

    fn release_at(schema: SchemaVersion, steps: Vec<MigrationStep>) -> Result<AdmissionContext> {
        let support = SchemaSupport::new(
            StoreEngine::Postgres,
            StoreIdentity::Wallet,
            schema,
            schema,
            steps,
        )
        .ok_or_eyre("support")?;
        Ok(AdmissionContext::new(support, Network::ZcashRegtest))
    }

    #[test]
    fn a_wallet_no_step_reaches_is_refused_instead_of_awaited() -> Result<()> {
        let (two, older) = older_wallet()?;
        let assessment = release_at(two, Vec::new())?.assess(older);
        for role in [AdmissionRole::Writer, AdmissionRole::Reader] {
            let refused = open_or_refuse("wallet", assessment.disposition(role));
            assert!(
                matches!(&refused, Err(PostgresStoreError::AdmissionRefused { reason })
                    if reason.contains("wallet.postgres.schema")),
                "{role:?}: {refused:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn a_wallet_a_declared_step_starts_at_is_awaited() -> Result<()> {
        let (two, older) = older_wallet()?;
        let step =
            MigrationStep::new(SchemaVersion::BASELINE, two, two, [7; 32]).ok_or_eyre("step")?;
        let assessment = release_at(two, vec![step])?.assess(older);
        for role in [AdmissionRole::Writer, AdmissionRole::Reader] {
            let waiting = open_or_refuse("wallet", assessment.disposition(role));
            assert!(
                matches!(
                    waiting,
                    Err(PostgresStoreError::SchemaAdmissionWait {
                        code: ReasonCode::MigrationRequired
                    })
                ),
                "{role:?}: {waiting:?}"
            );
        }
        Ok(())
    }
}
