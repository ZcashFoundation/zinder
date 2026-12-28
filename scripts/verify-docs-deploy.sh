#!/usr/bin/env bash
# Usage: scripts/verify-docs-deploy.sh BASE_URL
#
# Previews serve static files only. Set DOCS_SITE_HOSTNAME to the host in
# BASE_URL to also check the responses that depend on the Accept header.
set -euo pipefail
[[ $# == 1 ]] || { echo >&2 "usage: verify-docs-deploy.sh BASE_URL"; exit 2; }
base="${1%/}"
cd "$(dirname "$0")/.."
mkdir -p .tmp
scratch="$(mktemp -d .tmp/docs-verify.XXXXXX)"
trap 'rm -rf -- "$scratch"' EXIT

check() {
  local path=$1 expected=$2 pattern=$3 status
  status=$(curl --silent --show-error --location --max-redirs 3 --max-time 25 \
    --output "$scratch/body" --dump-header "$scratch/headers" \
    --write-out '%{http_code}' "$base$path")
  if [[ "$status" != "$expected" ]] || ! grep -Fqi -- "$pattern" "$scratch/body"; then
    echo >&2 "unexpected page for $path (HTTP $status, expected $expected and '$pattern')"
    exit 1
  fi
}

check_card() {
  local route=$1 url path response
  url=$(sed -n 's/.*property="og:image" content="\([^"]*\)".*/\1/p' "$scratch/body")
  path="/assets/social/${url##*/}"
  if [[ ! "$path" =~ ^/assets/social/[0-9a-f]{20}\.png$ ]] ||
     ! grep -Fq "name=\"twitter:image\" content=\"$url\"" "$scratch/body"; then
    echo >&2 "missing or inconsistent link preview for $route"
    exit 1
  fi
  if [[ "$base" == https://* ]]; then
    if [[ "$url" != "$base$path" ]] || ! grep -Fq "property=\"og:url\" content=\"$base$route\"" "$scratch/body"; then
      echo >&2 "link preview for $route does not point to $base"
      exit 1
    fi
  fi
  response=$(curl --silent --show-error --max-time 25 --output "$scratch/card" \
    --write-out '%{http_code} %{content_type}' "$base$path")
  if [[ "$response" != "200 image/png" || ! -s "$scratch/card" ]]; then
    echo >&2 "link preview for $route returned $response"
    exit 1
  fi
}

check / 200 'id="connect"'
check_card /
for header in 'content-security-policy:' 'x-content-type-options: nosniff' 'referrer-policy:'; do
  grep -Fqi "$header" "$scratch/headers" || { echo >&2 "missing $header"; exit 1; }
done
check /docs 200 'id="book-brand"'
check /docs/reference/public-endpoints.html 200 'https://testnet.lwd.zfnd.org'
check /docs/reference/wallet-privacy.html 200 'id="private-lookups-with-pir"'
check_card /docs/reference/wallet-privacy
check /docs/reference/verified-scans 200 'id="where-trust-starts"'
check /docs/reference/post-quantum 200 'id="check-the-server-first"'
check /docs/runbooks/shared-index 200 'id="start-one-writer"'
check /docs/runbooks/upgrading-zinder 200 'id="check-the-upgrade-plan"'
check /docs/runbooks/deploying.html 200 'id="personal-node-compose"'
check /docs/reference/indexer-comparison 200 'id="when-the-validator-is-down"'
check /docs/architecture/index-flow.svg 200 'One chain index'
check /assets/brand.css 200 'Space Grotesk'
check /assets/zinder-tokens.css 200 '--zinder-primary:'
for theme in light dark; do
  check "/assets/zinder-lockup-$theme.svg" 200 '<title>Zinder</title>'
done
check /assets/index.svg 200 'id="index"'
check /assets/icons.svg 200 'id="copy"'
check /assets/copy.js 200 'clipboard.writeText'
check /robots.txt 200 'sitemap.xml'
check /llms.txt 200 '/docs/reference/public-endpoints.md'
check /sitemap.xml 200 '/docs/reference/public-endpoints</loc>'
check /docs/reference/public-endpoints.md 200 '# Connect a wallet or app'
grep -Fqi 'content-type: text/markdown' "$scratch/headers" || { echo >&2 "Markdown copy has the wrong content type"; exit 1; }
check /index.md 200 '# Zinder'
check /about 200 'id="how-stable-it-is"'
check /contact 200 'id="report-a-security-vulnerability"'
check /openapi.json 200 '"operationId": "getServerStatus"'
check /api/v1/servers.json 200 'https://testnet.wallet.zfnd.org/status'
grep -Fqi 'access-control-allow-origin: *' "$scratch/headers" || { echo >&2 "browsers cannot read the server list"; exit 1; }
check /docs-site-missing-page 404 'Page not found'
check /docs/docs-site-missing-page 404 'Guide not found'

check_accept() {
  local path=$1 accept=$2 expected=$3 response header
  response=$(curl --silent --show-error --max-time 25 --header "Accept: $accept" \
    --output "$scratch/body" --dump-header "$scratch/headers" \
    --write-out '%{http_code} %{content_type}' "$base$path")
  if [[ "${response%%;*}" != "$expected" ]]; then
    echo >&2 "$path with Accept: $accept returned $response, expected $expected"
    exit 1
  fi
  for header in 'vary:(.*,)?[[:space:]]*accept[[:space:]]*(,|$)' "${@:4}"; do
    grep -Eqi -- "^$header" "$scratch/headers" || { echo >&2 "$path with Accept: $accept has no header matching $header"; exit 1; }
  done
}

if [[ -n "${DOCS_SITE_HOSTNAME:-}" && "$base" == "https://$DOCS_SITE_HOSTNAME" ]]; then
  check_accept / text/html '200 text/html'
  check_accept / text/markdown '200 text/markdown'
  check_accept /docs/about text/markdown '200 text/markdown'
  check_accept /docs-site-missing-page text/markdown '404 text/markdown'
  check_accept /docs-site-missing-page application/json '404 application/problem+json'
  check_accept /api/v1/missing.json '*/*' '404 application/problem+json' 'access-control-allow-origin: \*'
fi
echo "verified $base"
