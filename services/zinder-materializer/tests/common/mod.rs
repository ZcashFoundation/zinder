//! Shared canonical-store fixtures for materializer tests.
//!
//! The construction fixture builds canonical stores through the canonical
//! writer, so it is shared with the ingest tests rather than copied.

#[allow(
    dead_code,
    reason = "the shared ingest fixture exposes helpers this crate's tests do not all use"
)]
#[path = "../../../zinder-ingest/tests/common/construction_fixture.rs"]
pub(crate) mod construction_fixture;
