#!/usr/bin/env bash
# Checks internal links and anchors in a built docs site without network
# access. External URLs are skipped, so the check stays deterministic.
#
# Usage: scripts/check-docs-links.sh SITE_DIR
#
# Requires lychee (see .github/ci-tools.lock).
set -euo pipefail

[[ $# -eq 1 && -d "$1" ]] || { echo >&2 "usage: check-docs-links.sh SITE_DIR"; exit 2; }
command -v lychee > /dev/null || { echo >&2 "check-docs-links: lychee is not installed"; exit 1; }

site_dir="$(cd "$1" && pwd)"
lychee --offline --include-fragments --no-progress --root-dir "$site_dir" "$site_dir"
