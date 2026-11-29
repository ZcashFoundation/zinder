#!/usr/bin/env bash
# Builds the protobuf contract of commit REV, read from the repository in the
# current directory, into OUTPUT_DIR with the layout of the published contract
# archive: zinder.contract.descriptor.bin beside the commit's
# crates/zinder-proto/buf.release.yaml, saved as buf.yaml.
set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo >&2 "usage: build-proto-contract.sh REV OUTPUT_DIR"
  exit 2
fi

rev="$1"
output="$2"
commit="$(git rev-parse --verify --quiet "$rev^{commit}")" || {
  echo >&2 "error: cannot resolve commit $rev"
  exit 1
}
scratch="$(mktemp -d)"
trap 'rm -rf -- "$scratch"' EXIT

git show "$commit:crates/zinder-proto/buf.release.yaml" > "$scratch/buf.yaml"
git archive "$commit" -- crates/zinder-proto/proto \
  | tar -xf - --strip-components=2 -C "$scratch"
mkdir -p "$output"
buf build "$scratch" --as-file-descriptor-set \
  --output "$output/zinder.contract.descriptor.bin"
cp "$scratch/buf.yaml" "$output/buf.yaml"
