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
# Each file is read from the commit's tree rather than through git archive, so
# .gitattributes, such as export-ignore, cannot drop a file from the contract.
git ls-tree -r -z "$commit" -- crates/zinder-proto/proto > "$scratch/entries"
test -s "$scratch/entries" || {
  echo >&2 "error: commit $commit has no crates/zinder-proto/proto"
  exit 1
}
while IFS= read -r -d '' entry; do
  read -r _ type object <<< "${entry%%$'\t'*}"
  [[ "$type" == blob ]] || continue
  file="$scratch/${entry#*$'\t'crates/zinder-proto/}"
  mkdir -p "$(dirname -- "$file")"
  git cat-file blob "$object" > "$file"
done < "$scratch/entries"
mkdir -p "$output"
buf build "$scratch" --as-file-descriptor-set \
  --output "$output/zinder.contract.descriptor.bin"
cp "$scratch/buf.yaml" "$output/buf.yaml"
