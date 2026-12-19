//! Shared configuration defaults for Zinder runtimes.

/// Default base data directory from which Zinder services derive store paths
/// when `storage.data_dir` and explicit storage paths are unset.
pub const DEFAULT_DATA_DIR: &str = "/var/lib/zinder";

/// Default canonical store directory for ingest, Explorer, and the projector.
pub const DEFAULT_CANONICAL_PATH: &str = "/var/lib/zinder/canonical";

/// Default for `query.grpc_web`, `lightwalletd.grpc_web`, and `explorer_query.grpc_web`:
/// public gRPC listeners accept gRPC-Web framing unless an operator opts out.
pub const DEFAULT_GRPC_WEB: bool = true;

/// Default for `lightwalletd.grpc_reflection`: the listener serves gRPC reflection,
/// as reference lightwalletd does, unless an operator turns it off.
pub const DEFAULT_GRPC_REFLECTION: bool = true;

/// Default ingest-control writer listen address.
pub const DEFAULT_INGEST_CONTROL_LISTEN_ADDR: &str = "127.0.0.1:9100";

/// Default ingest-control reader URL.
pub const DEFAULT_INGEST_CONTROL_READER_URL: &str = "http://127.0.0.1:9100";

/// Default directory used by the canonical owner to stage checkpoint
/// candidates. Operators may override this with
/// `ingest_control.checkpoint_staging_root`.
pub const DEFAULT_INGEST_CONTROL_CHECKPOINT_STAGING_ROOT: &str = "/var/lib/zinder/checkpoints";

/// Default private projector-owner control listen address.
pub const DEFAULT_PROJECTOR_CONTROL_LISTEN_ADDR: &str = "127.0.0.1:9101";
