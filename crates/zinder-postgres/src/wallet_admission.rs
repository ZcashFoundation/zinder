//! Header admission for the PostgreSQL wallet projection.
//!
//! The schema owner records the wallet's header when it creates the tables,
//! and no runtime role writes it. Every wallet open, refresh, and build
//! start admits the header in the transaction that then reads
//! `wallet_control`, under the shared [`zinder_store::schema_admission`]
//! decision.
//!
//! A wallet has no upgrade steps and no staged copy: it is rebuilt from
//! canonical history in an empty schema. A header this binary does not read
//! is therefore refused, where the shared decision would have a role wait
//! for the owner to prepare a replacement.

use tokio_postgres::Transaction;
use tokio_postgres::types::Type;
use zinder_core::Network;
use zinder_store::schema_admission::{
    AdmissionContext, AdmissionRole, Disposition, SchemaSupport, SchemaVersion, StoreContents,
    StoreEngine, StoreIdentity, StoreObservation,
};

use crate::PostgresStoreError;
use crate::schema_inspection::{HEADER_TABLE, LEDGER_TABLE, inspect_canonical_store_in_txn};
use crate::wallet_schema::WALLET_SCHEMA_FORMAT_VERSION_U16;

// A pinned read checks the version in `wallet_control`, so it must be the
// header's schema.
const _: () = assert!(SchemaVersion::BASELINE.get() == WALLET_SCHEMA_FORMAT_VERSION_U16);

const OPERATION: &str = "admitting postgres wallet schema";

/// The wallet schema this binary builds and reads.
pub(crate) const fn wallet_schema_support() -> SchemaSupport {
    SchemaSupport::baseline(StoreEngine::Postgres, StoreIdentity::Wallet)
}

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

/// Turns a disposition on a wallet that holds something into an open or a
/// final refusal. Nothing a role could wait for ever happens to such a wallet.
fn open_or_refuse(schema: &str, disposition: Disposition) -> Result<(), PostgresStoreError> {
    match disposition {
        Disposition::Open(_) => Ok(()),
        Disposition::Refuse(reason) => Err(PostgresStoreError::SchemaAdmissionRefused { reason }),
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

/// Whether the header is a wallet's on `network` that this binary reads, with
/// no migration ledger beside it.
async fn header_admits(
    txn: &Transaction<'_>,
    schema: &str,
    network: Network,
) -> Result<bool, PostgresStoreError> {
    let sql_error = |error| PostgresStoreError::sql(OPERATION, &error);
    let header = format!("{schema}.{HEADER_TABLE}");
    let ledger = format!("{schema}.{LEDGER_TABLE}");
    let header_alone: bool = txn
        .query_typed_one(
            "SELECT pg_catalog.to_regclass($1) IS NOT NULL \
                AND pg_catalog.to_regclass($2) IS NULL",
            &[(&header, Type::TEXT), (&ledger, Type::TEXT)],
        )
        .await
        .map_err(sql_error)?
        .get(0);
    if !header_alone {
        return Ok(false);
    }
    let binary = i32::from(wallet_schema_support().schema().get());
    let admitted: Option<bool> = txn
        .query_typed_one(
            &format!(
                "SELECT pg_catalog.count(*) = 1 AND pg_catalog.bool_and( \
                     identity = $1 AND network = $2 \
                     AND compat_floor <= $3 AND schema_version >= $3) \
                 FROM ONLY {header}"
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

#[cfg(test)]
mod tests {
    use eyre::{OptionExt, Result};
    use zinder_core::Network;
    use zinder_store::schema_admission::{
        AdmissionContext, AdmissionRole, SchemaSupport, SchemaVersion, StoreContents, StoreEngine,
        StoreHeader, StoreIdentity, StoreObservation,
    };

    use super::open_or_refuse;
    use crate::PostgresStoreError;

    #[test]
    fn a_wallet_from_an_older_release_is_refused_instead_of_awaited() -> Result<()> {
        let (one, two) = (
            SchemaVersion::BASELINE,
            SchemaVersion::new(2).ok_or_eyre("schema 2")?,
        );
        let next_release = SchemaSupport::new(
            StoreEngine::Postgres,
            StoreIdentity::Wallet,
            two,
            two,
            Vec::new(),
        )
        .ok_or_eyre("support")?;
        let held = StoreHeader::new(StoreIdentity::Wallet, Network::ZcashRegtest, one, one)
            .ok_or_eyre("header")?;
        let assessment = AdmissionContext::new(next_release, Network::ZcashRegtest)
            .assess(StoreObservation::new(StoreContents::Header(held)));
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
}
