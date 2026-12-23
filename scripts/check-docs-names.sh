#!/usr/bin/env bash
# Fails when a tracked Markdown page names a capability string that is not in
# capabilities.rs, or a `Service.Method` that no protobuf service defines.
# Changelogs and release notes describe past releases, so they are skipped.
#
# Usage: scripts/check-docs-names.sh
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

capabilities="$(grep -oE '"[a-z_.]+_v[0-9]+"' crates/zinder-proto/src/capabilities.rs | tr -d '"' | sort -u)"
methods="$(find crates/zinder-proto/proto -name '*.proto' -exec cat {} + | awk '
  $1 == "service" { service = $2 }
  $1 == "rpc" { sub(/\(.*/, "", $2); print service "." $2 }
  /^}/ { service = "" }' | sort -u)"
[[ -n "$capabilities" && -n "$methods" ]] || {
  echo >&2 "check-docs-names: found no capabilities or methods in the source"
  exit 2
}
services="$(cut -d. -f1 <<< "$methods" | sort -u | paste -sd '|')"

# A wallet or chain capability has three parts. Two parts name a PostgreSQL
# table, such as wallet.store_header_v1.
names="$(git grep -nowE \
  "((chain|wallet)\.[a-z_]+|explorer|ingest)\.[a-z_.]+_v[0-9]+|($services)[./][A-Z][A-Za-z]+" \
  -- '*.md' ':!CHANGELOG.md' ':!.changes' ':!.github/release-notes' ':!docs/investigations')" || {
  # Status 1 means no match. A higher status means the search itself failed.
  [[ $? -eq 1 ]] || {
    echo >&2 "check-docs-names: the search of the Markdown pages failed"
    exit 2
  }
}

status=0
while IFS=: read -r page line name; do
  [[ -n "$name" ]] || continue
  if ! grep -Fxq -- "${name/\//.}" <<< "$capabilities"$'\n'"$methods"; then
    echo >&2 "check-docs-names: $page:$line: $name does not exist in the source"
    status=1
  fi
done <<< "$names"

exit "$status"
