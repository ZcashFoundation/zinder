#!/usr/bin/env bash
set -euo pipefail

repository_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
cd "$repository_root"
packages=(zinder-core zinder-proto zinder-client)
metadata="$(cargo metadata --format-version 1 --no-deps)"
version="$(jq -r '.packages[] | select(.name == "zinder-core") | .version' <<< "$metadata")"
target_dir="$(jq -r '.target_directory' <<< "$metadata")"

scripts/check-sdk-package-policy.sh <(printf '%s\n' "$metadata")
python3 -B scripts/check-dependency-boundary.py

for package_name in "${packages[@]}"; do
  package_config=()
  if [[ "$package_name" == zinder-proto || "$package_name" == zinder-client ]]; then
    package_config+=(
      --config
      'patch.crates-io.zinder-core.path="crates/zinder-core"'
    )
  fi
  if [[ "$package_name" == zinder-client ]]; then
    package_config+=(
      --config
      'patch.crates-io.zinder-proto.path="crates/zinder-proto"'
    )
  fi
  package_files="$(
    cargo package --allow-dirty --list -p "$package_name" "${package_config[@]}"
  )"
  grep -Fqx 'Cargo.toml' <<< "$package_files"
  grep -Fqx 'README.md' <<< "$package_files"
  if grep -Eq '(^|/)tests/' <<< "$package_files"; then
    echo >&2 "$package_name package contains workspace-only tests"
    exit 1
  fi
  cargo package \
    --allow-dirty \
    --no-verify \
    -p "$package_name" \
    "${package_config[@]}"
done

for package_name in "${packages[@]}"; do
  CARGO_INCREMENTAL=0 cargo check --locked -p "$package_name"
  CARGO_INCREMENTAL=0 cargo check --locked -p "$package_name" --no-default-features
  CARGO_INCREMENTAL=0 cargo check --locked -p "$package_name" --all-features
done

PROTOC=/does/not/exist CARGO_INCREMENTAL=0 cargo check --locked -p zinder-proto
RUSTDOCFLAGS='-D warnings' CARGO_INCREMENTAL=0 \
  cargo doc --locked --no-deps --all-features \
    -p zinder-core \
    -p zinder-proto \
    -p zinder-client

mkdir -p "$repository_root/.tmp"
extraction_root="$(mktemp -d "$repository_root/.tmp/zinder-sdk-package-consumer.XXXXXX")"
trap 'rm -rf "$extraction_root"' EXIT
for package_name in "${packages[@]}"; do
  tar -xzf "$target_dir/package/${package_name}-${version}.crate" \
    -C "$extraction_root"
done

consumer_dir="$extraction_root/consumer"
mkdir -p "$consumer_dir/src"
cat > "$consumer_dir/Cargo.toml" <<TOML
[package]
name = "zinder-sdk-package-consumer"
version = "0.0.0"
edition = "2024"
publish = false

[workspace]

[features]
remote = ["zinder-client/remote"]
history-proofs = ["zinder-client/history-proofs"]

[dependencies]
zinder-client = { version = "=${version}", default-features = false }

[patch.crates-io]
zinder-core = { path = "$extraction_root/zinder-core-${version}" }
zinder-proto = { path = "$extraction_root/zinder-proto-${version}" }
zinder-client = { path = "$extraction_root/zinder-client-${version}" }
TOML
cat > "$consumer_dir/src/lib.rs" <<'RUST'
use zinder_client::{Capability, CapabilityDescriptor, ErrorReason, IndexerError, ServerInfo};
#[cfg(feature = "history-proofs")]
use zinder_client::{
    BlockHeight, BlockId, ChainIndex, HistoryAnchor, HistoryProof, HistoryVerificationError,
    Network, VerifiedHistoryBlock, VerifiedTreeState,
};

pub fn supports_full_blocks(server: &ServerInfo) -> bool {
    server.supports(Capability::FullBlock)
}

pub fn preserve_future_reason(reason: &str) -> ErrorReason {
    ErrorReason::from_wire_name(reason)
}

#[cfg(feature = "remote")]
pub fn connect(options: zinder_client::RemoteOpenOptions) -> Result<zinder_client::RemoteChainIndex, IndexerError> {
    zinder_client::RemoteChainIndex::connect(options)
}

#[cfg(feature = "history-proofs")]
pub fn verify_offline(
    trusted: &HistoryAnchor,
    heights: &[BlockHeight],
    proof: &HistoryProof,
) -> Result<Vec<VerifiedHistoryBlock>, HistoryVerificationError> {
    trusted.verify(heights, proof)
}

#[cfg(feature = "history-proofs")]
pub async fn verified_state(
    index: &dyn ChainIndex,
    height: BlockHeight,
    trusted_block: BlockId,
) -> Result<VerifiedTreeState, IndexerError> {
    let anchor = HistoryAnchor::new(Network::ZcashMainnet, trusted_block)?;
    index.verified_tree_state_at(height, &anchor, None).await
}

#[cfg(feature = "history-proofs")]
pub async fn verified_boundaries(
    index: &dyn ChainIndex,
    before: BlockHeight,
    through: BlockHeight,
    trusted: &HistoryAnchor,
    pin: zinder_client::VisibleTipPin,
) -> Result<Vec<VerifiedTreeState>, IndexerError> {
    const _: () = assert!(zinder_client::MAX_HISTORY_PROOF_LEAVES >= 2);
    index.verified_tree_states_at(&[before, through], trusted, Some(pin)).await
}

#[cfg(feature = "history-proofs")]
pub async fn authenticated_scan(
    index: &dyn ChainIndex,
    range: zinder_client::BlockHeightRange,
    trusted: &HistoryAnchor,
) -> Result<zinder_client::AuthenticatedScan, IndexerError> {
    let scan = index.authenticated_scan(range, trusted, None).await?;
    let _: &VerifiedTreeState = scan.prior();
    let _: &[zinder_client::CompactBlock] = scan.blocks();
    let _: &VerifiedTreeState = scan.end();
    Ok(scan)
}
RUST

for features in remote history-proofs remote,history-proofs; do
  consumer_args=(--manifest-path "$consumer_dir/Cargo.toml" --features "$features")
  PROTOC=/does/not/exist CARGO_INCREMENTAL=0 cargo check "${consumer_args[@]}"
  dependencies="$(cargo tree "${consumer_args[@]}" --prefix none --edges normal)"
  case "$features" in
    remote) forbidden='equihash|orchard|sapling-crypto|zcash_history' ;;
    history-proofs) forbidden='tokio|rayon|zcash_history' ;;
    *) forbidden='rayon|zcash_history' ;;
  esac
  if grep -E "^($forbidden) " <<< "$dependencies" >&2; then
    echo >&2 "unexpected runtime dependencies for the packaged SDK with $features"
    exit 1
  fi
done
