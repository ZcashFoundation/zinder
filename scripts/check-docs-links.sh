#!/usr/bin/env bash
# Checks internal links and anchors in a built docs site without network
# access. Links to the site's own hostname, such as canonical, sitemap, and
# llms.txt links, are checked against the local files. Other external URLs are
# skipped, so the check stays deterministic.
#
# Usage: scripts/check-docs-links.sh SITE_DIR
#
# Requires lychee (see .github/ci-tools.lock).
set -euo pipefail

[[ $# -eq 1 && -d "$1" ]] || { echo >&2 "usage: check-docs-links.sh SITE_DIR"; exit 2; }
command -v lychee > /dev/null || { echo >&2 "check-docs-links: lychee is not installed"; exit 1; }

site_dir="$(cd "$1" && pwd)"
scratch="$(mktemp -d)"
trap 'rm -rf -- "$scratch"' EXIT
# lychee reads .txt as plain text and would miss relative links.
cp "$site_dir/llms.txt" "$scratch/llms.md"

remap=()
origin="$(sed -n 's|^Sitemap: \(https://[^/]*\)/sitemap\.xml$|\1|p' "$site_dir/robots.txt")"
[[ -z "$origin" ]] || remap=(--remap "^${origin//./\\.}/ file://$site_dir/")

check() {
  lychee --offline --include-fragments --no-progress --index-files index.html \
    "${remap[@]}" --root-dir "$site_dir" "$@" "$site_dir" "$scratch/llms.md"
}
check --fallback-extensions html
# The fallback accepts foo.html for a missing foo.md, so check .md links without it.
check --include '\.md(#|$)'
