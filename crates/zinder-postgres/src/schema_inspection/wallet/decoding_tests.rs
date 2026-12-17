//! Pointer rows decoded from a real server.
//!
//! Each case reads a row with the pointer read's column types on its own
//! session and decodes it with [`pointer_fields`]. A session whose
//! `client_encoding` is `LATIN1` receives a UTF-8 server's `é` as one byte
//! the client cannot decode as UTF-8, so the value is a read error rather
//! than a null or a damaged pointer, and the error never quotes it.

use tokio_postgres::NoTls;

use super::super::concurrent_change_tests::database_url;
use super::{GenerationPointer, PointerFields, pointer_fields};
use crate::PostgresStoreError;

/// A pointer row with every request column null, typed as the pointer read
/// types it. `@identity@` fills `request_identity`.
const POINTER_ROW: &str = "SELECT 'wallet_g1'::text, 'wallet_g2'::text, @identity@::text, \
     NULL::text, NULL::int4, NULL::int4, NULL::text, NULL::text";

/// The text inspection never sees on any other path: the case's marker,
/// and the `é` the server sends as one LATIN1 byte.
const MARKER: &str = "zinder_marker_";

/// The decoded request identity, or `null`, and whether the pointer is
/// damaged.
fn summary(fields: PointerFields) -> String {
    let identity = fields
        .request
        .identity
        .clone()
        .unwrap_or_else(|| "null".to_owned());
    let damaged = GenerationPointer::decode("wallet", fields).is_none();
    format!("{identity} damaged={damaged}")
}

/// Reads [`POINTER_ROW`] with `identity` on a fresh session, after
/// `setup`, and decodes it.
async fn decode_row(
    setup: &str,
    identity: &str,
) -> eyre::Result<Result<String, PostgresStoreError>> {
    let (client, connection) = tokio_postgres::connect(&database_url()?, NoTls).await?;
    let driver = tokio::spawn(connection);
    let read = async {
        let encoding = client.query_one("SHOW server_encoding", &[]).await?;
        eyre::ensure!(
            encoding.try_get::<_, &str>(0)? == "UTF8",
            "the case needs a UTF-8 server"
        );
        client.batch_execute(setup).await?;
        let row = client
            .query_one(&POINTER_ROW.replace("@identity@", identity), &[])
            .await?;
        Ok(pointer_fields(&row).map(summary))
    }
    .await;
    drop(client);
    driver.await??;
    read
}

/// A text the client cannot decode is a non-retryable read error with no
/// SQLSTATE, which names no part of the value.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn an_undecodable_pointer_value_is_a_read_error_that_never_quotes_it() -> eyre::Result<()> {
    let undecodable = format!("'{MARKER}' || chr(233)");
    let decoded = decode_row("SET client_encoding = 'LATIN1'", &undecodable).await?;
    let Err(error) = decoded else {
        return Err(eyre::eyre!(
            "an undecodable value was swallowed: {decoded:?}"
        ));
    };
    assert!(
        matches!(&error, PostgresStoreError::Sql { code: None, .. }),
        "{error:?}"
    );
    assert!(!error.is_connection_failure(), "{error:?}");
    assert!(
        !matches!(error, PostgresStoreError::SerializationFailure { .. }),
        "{error:?}"
    );
    for rendered in [error.to_string(), format!("{error:?}")] {
        assert!(
            !rendered.contains(MARKER) && !rendered.contains('é') && !rendered.contains('\u{fffd}'),
            "{rendered}"
        );
    }
    Ok(())
}

/// The same session decodes a null as `None` and a decodable value that
/// names no request as a damaged pointer, never as a read error.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_null_or_malformed_pointer_value_still_decodes() -> eyre::Result<()> {
    for setup in [
        "SET client_encoding = 'LATIN1'",
        "SET client_encoding = 'UTF8'",
    ] {
        assert_eq!(
            decode_row(setup, "NULL").await?.ok(),
            Some("null damaged=false".to_owned()),
            "{setup}"
        );
        // A partial request damages the pointer.
        assert_eq!(
            decode_row(setup, &format!("'{MARKER}'")).await?.ok(),
            Some(format!("{MARKER} damaged=true")),
            "{setup}"
        );
    }
    // A UTF-8 session decodes the `é` as text, which names no request.
    assert_eq!(
        decode_row(
            "SET client_encoding = 'UTF8'",
            &format!("'{MARKER}' || chr(233)")
        )
        .await?
        .ok(),
        Some(format!("{MARKER}é damaged=true"))
    );
    Ok(())
}
