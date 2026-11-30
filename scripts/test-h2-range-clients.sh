#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
mkdir -p .tmp
harness_dir=$(mktemp -d "$PWD/.tmp/h2-range-client.XXXXXXXX")
trap 'rm -rf -- "$harness_dir"' EXIT

# Work on a copy so each precise h2 update leaves the checked-in lockfile intact.
cp scripts/h2-range-client/{Cargo.toml,Cargo.lock} "$harness_dir/"
ln -s "$PWD/scripts/h2-range-client/src" "$harness_dir/src"
manifest="$harness_dir/Cargo.toml"
# An explicit target fixes the output path whatever CARGO_BUILD_TARGET says.
host=$(rustc -vV | sed -n 's/^host: //p')

for version in 0.4.15 0.4.16 0.4.18 0.4.20; do
    cargo update --manifest-path "$manifest" -p h2 --precise "$version"
    CARGO_TARGET_DIR="$harness_dir/target" cargo build --locked --manifest-path "$manifest" \
        --target "$host"
    cp "$harness_dir/target/$host/debug/zinder-h2-range-client" "$harness_dir/$version"
done

ZINDER_TEST_H2_RANGE_CLIENTS="$harness_dir" cargo nextest run --locked --profile=ci-perf \
    -p zinder-compat-lightwalletd -E 'test(sparse_range_completes_for_slow_h2_clients)' \
    --success-output=final
