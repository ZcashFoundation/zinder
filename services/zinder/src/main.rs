//! Unified `zinder` binary entrypoint.

#[global_allocator]
static GLOBAL_ALLOCATOR: zinder_runtime::RuntimeAllocator = zinder_runtime::RuntimeAllocator;

#[tokio::main]
async fn main() -> std::process::ExitCode {
    #[cfg(unix)]
    zinder_runtime::raise_open_file_limit();
    zinder::main_from_env().await
}
