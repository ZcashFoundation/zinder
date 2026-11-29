#!/usr/bin/env bash
# Audits a push to main in the repository in the current directory. Each
# first-parent commit from BEFORE_SHA to AFTER_SHA that breaks its parent's
# protobuf contract, or changes the breaking rules in
# crates/zinder-proto/buf.release.yaml, must come from a merged pull request
# labeled allow-proto-breaking. Pull requests treat a break already on main as
# accepted, so this audit is where a break merged without the label shows up.
set -euo pipefail

if [[ $# -ne 3 ]]; then
  echo >&2 "usage: check-proto-break-approvals.sh OWNER/REPO BEFORE_SHA AFTER_SHA"
  exit 2
fi

repo="$1"
before="$2"
after="$3"
label=allow-proto-breaking
scripts="$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)"

before_commit=""
# GitHub sends an all-zero previous commit when a push creates the branch.
if [[ -n "$before" && ! "$before" =~ ^0+$ ]]; then
  before_commit="$(git rev-parse --verify --quiet "$before^{commit}" || true)"
fi
if [[ -z "$before_commit" ]]; then
  echo "::error::Cannot resolve the previous main commit '$before', so this push cannot be audited commit by commit. Check its protobuf changes by hand."
  exit 1
fi
after_commit="$(git rev-parse --verify --quiet "$after^{commit}")" || {
  echo "::error::Cannot resolve the pushed commit '$after'."
  exit 1
}
if ! git merge-base --is-ancestor "$before_commit" "$after_commit"; then
  echo "::error::$before_commit is not an ancestor of $after_commit, so main was force-pushed and the commits it replaced cannot be audited. Check the protobuf changes since $before_commit by hand."
  exit 1
fi
mapfile -t commits < <(git rev-list --first-parent --reverse "$before_commit..$after_commit")
if [[ ${#commits[@]} -gt 0 ]] \
  && [[ "$(git rev-parse --verify --quiet "${commits[0]}^1" || true)" != "$before_commit" ]]; then
  echo "::error::$before_commit is not on the first-parent history of $after_commit, so the pushed commits cannot be attributed. Check their protobuf changes by hand."
  exit 1
fi

scratch="$(mktemp -d)"
trap 'rm -rf -- "$scratch"' EXIT

contract() {
  local commit="$1"
  if [[ ! -d "$scratch/$commit" ]]; then
    "$scripts/build-proto-contract.sh" "$commit" "$scratch/$commit"
  fi
}

changed=0
unapproved=0
for commit in "${commits[@]}"; do
  parent="$(git rev-parse "$commit^1")"
  if git diff --quiet "$parent" "$commit" -- \
    crates/zinder-proto/proto crates/zinder-proto/buf.release.yaml; then
    continue
  fi
  changed=$((changed + 1))
  contract "$parent"
  contract "$commit"
  echo "Comparing the protobuf contract of $commit with its parent"
  status=0
  "$scripts/check-proto-breaking.sh" "$scratch/$commit" "$scratch/$parent" || status=$?
  case "$status" in
    0) change="" ;;
    100) change="breaks the protobuf contract of its parent" ;;
    *)
      echo "::error::Cannot compare the protobuf contract of $commit with its parent."
      exit 1
      ;;
  esac
  # Relaxed rules approve every later break they stop reporting, so any change
  # to them needs the label.
  if ! cmp -s "$scratch/$parent/buf.yaml" "$scratch/$commit/buf.yaml"; then
    change="${change:+$change and }changes the breaking rules in crates/zinder-proto/buf.release.yaml"
  fi
  if [[ -z "$change" ]]; then
    continue
  fi

  pulls="$(gh api "repos/$repo/commits/$commit/pulls" \
    | jq -c --arg label "$label" \
      '[.[] | select(.merged_at != null) | {number, approved: any(.labels[]?; .name == $label)}]')"
  count="$(jq 'length' <<< "$pulls")"
  if [[ "$count" -eq 0 ]]; then
    echo "::error::Commit $commit $change, and it was not merged through a pull request."
    unapproved=1
    continue
  fi
  if [[ "$count" -ne 1 ]]; then
    echo "::error::Commit $commit $change, and it belongs to $count merged pull requests, so the approving one cannot be identified."
    unapproved=1
    continue
  fi
  number="$(jq -r '.[0].number' <<< "$pulls")"
  if [[ "$(jq -r '.[0].approved' <<< "$pulls")" == true ]]; then
    echo "::notice::Commit $commit $change, approved in pull request #$number with $label."
    continue
  fi
  echo "::error::Commit $commit $change, and pull request #$number does not carry $label. Later pull requests already treat the change as accepted. Revert the commit, or, if a maintainer approves the change, label #$number $label and re-run this job."
  unapproved=1
done

echo "Pushed commits: ${#commits[@]}. Commits that change the protobuf contract: $changed."
exit "$unapproved"
