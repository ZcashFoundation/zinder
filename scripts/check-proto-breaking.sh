#!/usr/bin/env bash
# Reports the protobuf breaking changes from the contract in PREVIOUS_DIR to
# the one in CANDIDATE_DIR. Each directory has the published contract archive's
# layout: zinder.contract.descriptor.bin and the buf.yaml holding its breaking
# rules. Buf applies the previous contract's rules and, when the candidate's
# differ, the candidate's too, so relaxing the rules cannot hide a break.
#
# Exits 0 without breaking changes, 100 with them, and with any other non-zero
# status when the comparison cannot run.
set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo >&2 "usage: check-proto-breaking.sh CANDIDATE_DIR PREVIOUS_DIR"
  exit 2
fi

candidate="$1"
previous="$2"
for file in "$candidate"/zinder.contract.descriptor.bin "$candidate"/buf.yaml \
  "$previous"/zinder.contract.descriptor.bin "$previous"/buf.yaml; do
  test -s "$file" || {
    echo >&2 "error: $file is missing or empty"
    exit 1
  }
done

owners=(previous)
if ! cmp -s "$previous/buf.yaml" "$candidate/buf.yaml"; then
  echo "The candidate's breaking rules differ from the previous contract's, so both apply."
  owners+=(candidate)
fi

found=0
for owner in "${owners[@]}"; do
  if [[ "$owner" == previous ]]; then
    config="$previous/buf.yaml"
  else
    config="$candidate/buf.yaml"
  fi
  status=0
  findings="$(buf breaking "$candidate/zinder.contract.descriptor.bin" \
    --against "$previous/zinder.contract.descriptor.bin" --config "$config")" || status=$?
  if [[ "$status" -eq 0 ]]; then
    continue
  fi
  # Buf exits 100 for findings; that status without them is a failure.
  if [[ "$status" -ne 100 || -z "$findings" ]]; then
    echo >&2 "error: buf breaking failed with exit status $status under the $owner contract's rules"
    exit 1
  fi
  echo "Breaking changes under the $owner contract's rules:"
  printf '%s\n' "$findings"
  found=1
done

if [[ "$found" -eq 1 ]]; then
  exit 100
fi
echo "No breaking changes"
