#!/usr/bin/env bash
set -euo pipefail

repository_root="$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
generated_dir="$repository_root/crates/zinder-proto/generated"
buf_version="1.75.0"
protoc_version="36.2"
mode="${1:---check}"

case "$mode" in
  --check | --write) ;;
  *)
    echo >&2 "usage: regenerate-zinder-proto.sh [--check|--write]"
    exit 2
    ;;
esac

actual_buf_version="$(buf --version)"
[[ "$actual_buf_version" == "$buf_version" ]] || {
  echo >&2 "buf $buf_version is required; found $actual_buf_version"
  exit 1
}
actual_protoc_version="$(protoc --version)"
[[ "$actual_protoc_version" == "libprotoc $protoc_version" ]] || {
  echo >&2 "protoc $protoc_version is required; found $actual_protoc_version"
  exit 1
}

mkdir -p "$repository_root/.tmp"
generation_root="$(mktemp -d "$repository_root/.tmp/zinder-proto-generation.XXXXXX")"
trap 'rm -rf "$generation_root"' EXIT
staged_dir="$generation_root/generated"

cd "$repository_root"
buf lint
cargo run --quiet --locked -p zinder-proto-codegen -- "$repository_root" "$staged_dir"

check_lightwalletd_pristine_decode() {
  local vendor_dir="crates/zinder-proto/proto/compat/lightwalletd"
  local pristine_dir="$generation_root/lightwalletd-pristine"
  mkdir "$pristine_dir"
  cp "$vendor_dir/"*.proto "$pristine_dir/"
  patch --batch --reverse --fuzz=0 -p1 -d "$pristine_dir" \
    < "$vendor_dir/post-quantum-addresses.patch"

  local descriptor="$staged_dir/lightwalletd_compat_descriptor.bin"
  local package=cash.z.wallet.sdk.rpc
  diff -u <(cat <<'EOF'
chainName: "test"
consensusBranchId: "42e13092"
blockHeight: 133
EOF
  ) <(
    protoc --descriptor_set_in="$descriptor" --encode="$package.LightdInfo" <<'EOF' \
      | protoc -I "$pristine_dir" --decode="$package.LightdInfo" "$pristine_dir/service.proto" \
      | sed '/^19: 1$/d'
chainName: "test"
consensusBranchId: "42e13092"
blockHeight: 133
pqTransparentSupport: true
EOF
  )
  diff -u <(cat <<'EOF'
txid: "txid"
index: 2
valueZat: 1000
height: 133
address: "turegtest1example"
EOF
  ) <(
    protoc --descriptor_set_in="$descriptor" --encode="$package.GetAddressUtxosReply" <<'EOF' \
      | protoc -I "$pristine_dir" --decode="$package.GetAddressUtxosReply" "$pristine_dir/service.proto" \
      | sed '/^7 {$/,/^}$/d'
txid: "txid"
index: 2
valueZat: 1000
height: 133
address: "turegtest1example"
pq { format: 0 scheme: 1 commitment: "commitment" }
EOF
  )
}

if [[ "$mode" == "--check" ]]; then
  diff -ru "$generated_dir" "$staged_dir"
  git diff --exit-code -- crates/zinder-proto/generated
  check_lightwalletd_pristine_decode
  exit 0
fi

next_dir="$repository_root/crates/zinder-proto/.generated.next.$$"
previous_dir="$repository_root/crates/zinder-proto/.generated.previous.$$"
mv "$staged_dir" "$next_dir"
if [[ -e "$generated_dir" ]]; then
  mv "$generated_dir" "$previous_dir"
fi
mv "$next_dir" "$generated_dir"
rm -rf "$previous_dir"
