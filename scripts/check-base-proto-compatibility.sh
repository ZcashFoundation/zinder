#!/usr/bin/env bash
# Checks the candidate protobuf contract in CANDIDATE_DIR against the pull
# request base in BASE_DIR, both laid out like the published contract archive.
# A breaking change, or any change to the breaking rules that
# crates/zinder-proto/buf.release.yaml sets, fails unless LABELED is true,
# meaning the pull request carries allow-proto-breaking. The breaks are listed
# either way, because the label accepts every one of them. A comparison that
# cannot run fails with or without the label.
set -euo pipefail

if [[ $# -ne 3 || ! "$3" =~ ^(true|false)$ ]]; then
  echo >&2 "usage: check-base-proto-compatibility.sh CANDIDATE_DIR BASE_DIR true|false"
  exit 2
fi

candidate="$1"
base="$2"
labeled="$3"
label=allow-proto-breaking
scripts="$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)"

status=0
"$scripts/check-proto-breaking.sh" "$candidate" "$base" || status=$?
case "$status" in
  0 | 100) ;;
  *)
    echo "::error::Cannot compare the protobuf contract with the pull request base."
    exit 1
    ;;
esac

rules=crates/zinder-proto/buf.release.yaml
unapproved=0
if [[ "$status" -eq 100 ]]; then
  if [[ "$labeled" == true ]]; then
    echo "::warning::$label accepts every breaking change listed above."
  else
    echo "::error::This pull request breaks the protobuf contract of its base, as listed above. Fix the breaks, or, if a maintainer approves them, label this pull request $label."
    unapproved=1
  fi
fi
# Relaxed rules approve every later break they stop reporting, so any change to
# them needs the label.
if ! cmp -s "$candidate/buf.yaml" "$base/buf.yaml"; then
  if [[ "$labeled" == true ]]; then
    echo "::warning::$label accepts the change to the breaking rules in $rules."
  else
    echo "::error::This pull request changes the breaking rules in $rules. A maintainer approves that change by labeling this pull request $label."
    unapproved=1
  fi
fi
exit "$unapproved"
