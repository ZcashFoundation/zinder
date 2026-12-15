#!/usr/bin/env bash
# Fails when a tracked Markdown page under docs/ is missing from
# docs/SUMMARY.md. mdBook reads SUMMARY.md and 404.md outside the chapter list.
# Links inside HTML comments do not count.
#
# Usage: scripts/check-docs-nav.sh
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

summary="docs/SUMMARY.md"
[[ -f "$summary" ]] || { echo >&2 "check-docs-nav: $summary not found"; exit 2; }

listed="$(
  perl -0pe 's/<!--.*?-->//gs' "$summary" \
    | grep -oE '\]\([^)#]+\.md(#[^)]*)?\)' \
    | sed -E 's/^\]\(//; s/[#)].*$//' \
    | sed -E 's|^\./||; s|^|docs/|' \
    | sort -u
)"

status=0
while IFS= read -r -d '' page; do
  case "$page" in
    "$summary"|docs/404.md) continue ;;
    *.md) ;;
    *) continue ;;
  esac
  if ! grep -Fxq -- "$page" <<< "$listed"; then
    echo >&2 "check-docs-nav: $page is not listed in $summary"
    status=1
  fi
done < <(git ls-files -z docs)

exit "$status"
