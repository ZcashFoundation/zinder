#!/usr/bin/env bash
# Exercise publication with a throwaway Git index. Local files must stay local.
set -euo pipefail

cd "$(dirname "$0")/.."
# The server list, the OpenAPI file, and the pages must name the same servers.
python3 - <<'PY'
import json
from pathlib import Path

servers = json.loads(Path("site/api/v1/servers.json").read_text())["servers"]
status = json.loads(Path("site/openapi.json").read_text())["paths"]["/status"]["servers"]
assert [server["url"] for server in servers] == [server["url"] for server in status]
for server in servers:
    assert server["status_url"] == server["url"] + "/status"
    host = server["url"].removeprefix("https://")
    for page in ("site/llms.txt", "docs/reference/public-endpoints.md"):
        assert host in Path(page).read_text(), f"{page} does not name {host}"
PY
mkdir -p .tmp
fixture="$(mktemp -d "$PWD/.tmp/docs-fixture.XXXXXX")"
trap 'rm -rf -- "$fixture"' EXIT
mkdir -p "$fixture"/{scripts,site/assets,docs/investigations}
cp scripts/{build-docs-site.sh,stage-docs-site.py,docs-site-manifest.py,check-docs-nav.sh,check-docs-links.sh} "$fixture/scripts/"
ln -s "$PWD/scripts/docs-site-cards" "$fixture/scripts/docs-site-cards"
cp -r book.toml book-assets "$fixture/"
cp site/{index.html,404.html,_headers,robots.txt} "$fixture/site/"
cp site/assets/{favicon.svg,zinder-icon-32.png,theme.js,copy.js,icons.svg,index.svg} "$fixture/site/assets/"
cp site/assets/{brand.css,zinder-tokens.css,zinder-lockup-{light,dark}.svg} "$fixture/site/assets/"
cp -r site/assets/fonts "$fixture/site/assets/"
cd "$fixture"
git init -q
printf '# Home\n\n[Source](../README.md#title)\n\n[Contents](SUMMARY.md)\n' > docs/README.md
printf '# Summary\n\n[Home](README.md)\n\n- [Example](architecture/block-index.md)\n' > docs/SUMMARY.md
printf '# Missing guide\n' > docs/404.md
printf '# Title\n' > README.md
printf '# Zinder\n\n- [Example](/docs/architecture/block-index.md)\n' > site/llms.txt
printf '[Guides](/docs/index.md)\n' > site/404.md
mkdir -p docs/architecture
cat > docs/architecture/block-index.md <<'MARKDOWN'
# Blocks & `<outputs>`

<!-- description: Check "one" block & its outputs. -->

This paragraph should not replace the description. [Home](../README.md#home)
MARKDOWN
printf '<svg xmlns="http://www.w3.org/2000/svg"></svg>\n' > docs/architecture/example.svg
git add docs README.md site book.toml book-assets
printf 'local-only\n' > docs/investigations/record.md
printf 'local-only\n' > site/untracked.txt

reject() {
  local error=$1
  shift
  if "$@" >check.log 2>&1 || ! grep -Fq "$error" check.log; then
    cat check.log >&2
    echo "expected rejection containing '$error'" >&2
    exit 1
  fi
}

reject 'site sources have changed' env -u DOCS_SITE_ALLOW_DIRTY scripts/build-docs-site.sh .tmp/out
export DOCS_SITE_ALLOW_DIRTY=1
export MDBOOK_OUTPUT__HTML__SEARCH__CHAPTER='{"architecture/block-index.md":{"enable":false}}'
unset DOCS_SITE_HOSTNAME
scripts/check-docs-nav.sh
scripts/build-docs-site.sh .tmp/out >build.log
grep -Fq 'property="og:image" content="/assets/' .tmp/out/index.html
grep -Fq 'index.html#home' .tmp/out/docs/searchindex-*.js
if grep -Fq 'architecture/block-index.html' .tmp/out/docs/searchindex-*.js; then
  echo 'The search index includes a chapter excluded from search' >&2
  exit 1
fi
grep -Fxq 'Sitemap: /sitemap.xml' .tmp/out/robots.txt
cp .tmp/out/docs/architecture/block-index.html original.html
cp .tmp/out/assets/zinder-social-card-1200x630.png original.png
sed -i 's/^# Blocks /# Transactions /' docs/architecture/block-index.md
reject 'must be a hostname' env DOCS_SITE_HOSTNAME=https://example.org scripts/build-docs-site.sh .tmp/out
DOCS_SITE_HOSTNAME=docs.example.org scripts/build-docs-site.sh .tmp/out >build.log
grep -Fq 'property="og:image" content="https://docs.example.org/assets/' .tmp/out/index.html
cmp original.png .tmp/out/assets/zinder-social-card-1200x630.png
python3 - <<'PY'
from hashlib import sha256
from html.parser import HTMLParser
from pathlib import Path
from struct import unpack

root = Path(".tmp/out")
origin = "https://docs.example.org"

class Head(HTMLParser):
    def __init__(self, path):
        super().__init__()
        self.tags = {}
        self.feed(path.read_text().split("</head>")[0])

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "link" and attrs.get("rel") == "canonical":
            key, value = "canonical", attrs["href"]
        elif tag == "meta" and "content" in attrs:
            key, value = attrs.get("name") or attrs.get("property"), attrs["content"]
            if not key or not key.startswith(("description", "og:", "twitter:")):
                return
        else:
            return
        assert key not in self.tags, key
        self.tags[key] = value

images = set()
for path, route in [
    ("index.html", "/"),
    ("docs/index.html", "/docs/"),
    ("docs/architecture/block-index.html", "/docs/architecture/block-index"),
]:
    tags = Head(root / path).tags
    assert tags["canonical"] == tags["og:url"] == origin + route
    assert tags["og:type"] == ("website" if route == "/" else "article")
    assert tags["twitter:card"] == "summary_large_image"
    assert tags["twitter:site"] == "@ZcashFoundation"
    assert "Zcash Foundation" not in tags["og:image:alt"]
    for key in ["title", "description", "image", "image:alt"]:
        assert tags["og:" + key] and tags["og:" + key] == tags["twitter:" + key]
    assert tags["og:description"] == tags["description"]
    assert tags["og:image:type"] == "image/png"
    assert (tags["og:image:width"], tags["og:image:height"]) == ("1200", "630")
    image = tags["og:image"].removeprefix(origin + "/")
    data = (root / image).read_bytes()
    assert data.startswith(b"\x89PNG\r\n\x1a\n") and unpack(">II", data[16:24]) == (1200, 630)
    assert image == f"assets/social/{sha256(data).hexdigest()[:20]}.png"
    images.add(image)
    if route == "/":
        assert data == Path("original.png").read_bytes()
    elif route == "/docs/":
        assert tags["description"] == "Source"
    else:
        assert tags["og:title"] == "Transactions & <outputs> | Zinder"
        assert tags["description"] == 'Check "one" block & its outputs.'

assert len(images) == 3
previous = Head(Path("original.html")).tags["og:image"].lstrip("/")
assert previous not in images and not (root / previous).exists()
for path in ("404.html", "docs/404.html", "docs/toc.html"):
    assert "og:image" not in Head(root / path).tags
PY
grep -Fxq 'Sitemap: https://docs.example.org/sitemap.xml' .tmp/out/robots.txt
grep -Fq '](https://docs.example.org/docs/architecture/block-index.md)' .tmp/out/llms.txt
diff <(sed -n 's|.*<loc>\(.*\)</loc>.*|\1|p' .tmp/out/sitemap.xml) - <<'URLS'
https://docs.example.org/docs/architecture/block-index
https://docs.example.org/docs/
https://docs.example.org/
URLS
diff <(cd .tmp/out && find . -name '*.md' | sort) - <<'PAGES'
./404.md
./docs/architecture/block-index.md
./docs/index.md
./index.md
PAGES
cmp .tmp/out/llms.txt .tmp/out/index.md
grep -Fq '](https://docs.example.org/docs/index.md)' .tmp/out/404.md
grep -Fq 'type="text/markdown" href="/index.md"' .tmp/out/index.html
grep -Fq '[Source](https://github.com/ZcashFoundation/zinder/blob/main/README.md#title)' .tmp/out/docs/index.md
grep -Fq '[Home](../index.md#home)' .tmp/out/docs/architecture/block-index.md
grep -Fq 'type="text/markdown" href="/docs/architecture/block-index.md"' .tmp/out/docs/architecture/block-index.html

# A small site shows that llms.txt links are checked with and without a hostname.
links=.tmp/links
mkdir -p "$links/docs"
cp .tmp/out/robots.txt "$links/"
touch "$links/sitemap.xml"
printf '# Guide\n' > "$links/docs/guide.md"
printf '<h1 id="moved">Moved</h1>\n' > "$links/docs/moved.html"
for origin in https://docs.example.org ''; do
  [[ -n "$origin" ]] || sed -i 's|https://docs.example.org||' "$links/robots.txt"
  echo "[Guide]($origin/docs/guide.md#guide)" > "$links/llms.txt"
  scripts/check-docs-links.sh "$links" >check.log 2>&1 || { cat check.log >&2; exit 1; }
  echo "[Guide]($origin/docs/guide.md#moved)" > "$links/llms.txt"
  reject 'Cannot find fragment' scripts/check-docs-links.sh "$links"
  # The HTML page must not stand in for its missing Markdown copy.
  for target in moved.md moved.md#moved; do
    echo "[Guide]($origin/docs/$target)" > "$links/llms.txt"
    reject 'docs/moved.md' scripts/check-docs-links.sh "$links"
  done
done
echo '[Guide](/docs/guide.md)' > "$links/llms.txt"
echo '<link rel="alternate" type="text/markdown" href="/docs/moved.md">' > "$links/index.html"
reject 'docs/moved.md' scripts/check-docs-links.sh "$links"
for page in .tmp/out/{index,docs/index}.html; do
  grep -Fq 'href="/assets/zinder-tokens.css"' "$page"
  grep -Fq 'href="/assets/brand.css"' "$page"
  grep -Fq 'src="/assets/copy.js"' "$page"
  grep -Fq 'src="/assets/theme.js"' "$page"
done
cmp site/assets/favicon.svg .tmp/out/docs/favicon-*.svg
cmp site/assets/zinder-icon-32.png .tmp/out/docs/favicon-*.png
for asset in zinder-lockup-{light,dark}.svg; do
  cmp "site/assets/$asset" ".tmp/out/assets/$asset"
done
grep -Fq 'id="code-copy"' .tmp/out/docs/index.html
grep -Fq 'id="network"' .tmp/out/index.html
grep -Fq 'src="/assets/index.svg"' .tmp/out/index.html
grep -Fq 'https://github.com/ZcashFoundation/zinder/blob/main/README.md#title' .tmp/out/docs/index.html
grep -Fq 'href="toc.html"' .tmp/out/docs/index.html
grep -Fq 'Missing guide' .tmp/out/docs/404.html
if grep -Fq 'Missing guide' .tmp/out/docs/toc.html; then
  echo 'The fallback page must stay out of the table of contents' >&2
  exit 1
fi
grep -Fq '/edit/main/docs/README.md' .tmp/out/docs/index.html
cmp docs/architecture/example.svg .tmp/out/docs/architecture/example.svg
[[ ! -e .tmp/out/docs/investigations && ! -e .tmp/out/untracked.txt ]]

export GITHUB_REPOSITORY=example/project GITHUB_REPOSITORY_ID=123
export GITHUB_RUN_ID=456 GITHUB_RUN_ATTEMPT=2
export GITHUB_SHA=0123456789012345678901234567890123456789
export GITHUB_WORKFLOW_REF=example/project/.github/workflows/docs-site.yml@refs/heads/main
manifest=(python3 scripts/docs-site-manifest.py .tmp/out --site docs.example.org)
"${manifest[@]}"
python3 - <<'PY'
import hashlib
import json
from pathlib import Path

root = Path(".tmp/out")
bundle = json.loads((root / "manifest.v1.json").read_text())
assert bundle["source"]["run_attempt"] == 2
assert bundle["publish"]["site"] == "docs.example.org"
files = {item["path"]: item for item in bundle["artifacts"]}
assert {"_headers", "index.html", "docs/index.html", "404.html", "docs/404.html"} <= set(files)
assert {"assets/theme.js", "assets/copy.js", "assets/icons.svg", "assets/index.svg"} <= set(files)
assert {"llms.txt", "robots.txt", "sitemap.xml"} <= set(files)
assert files["docs/index.md"]["media_type"] == "text/markdown"
assert not {"untracked.txt", "manifest.v1.json", ".docs-site-build", "docs/.nojekyll"} & set(files)
for name, item in files.items():
    data = (root / name).read_bytes()
    assert len(data) == item["bytes"]
    assert hashlib.sha256(data).hexdigest() == item["sha256"]
PY
reject 'own publication manifest' "${manifest[@]}"
printf '# Draft\n' > docs/extra.md
git add docs/extra.md
reject 'not listed' scripts/check-docs-nav.sh
git add -f docs/investigations/record.md
reject 'outside the public book' scripts/build-docs-site.sh .tmp/out
git rm --quiet --cached docs/investigations/record.md
mv docs/extra.md extra.md
ln -s ../extra.md docs/extra.md
reject 'regular tracked files' scripts/build-docs-site.sh .tmp/out
rm docs/extra.md
printf '{{#include ../extra.md}}\n' > docs/extra.md
reject 'file includes' scripts/build-docs-site.sh .tmp/out
printf '[Missing](../missing.md)\n' > docs/extra.md
reject 'no tracked target' scripts/build-docs-site.sh .tmp/out
printf '# Draft\n' > docs/extra.md
sed -i '/^\[output.html\]$/a copy-fonts = false' book.toml
reject 'mdBook reported an error' scripts/build-docs-site.sh .tmp/out
test -s .tmp/out/docs/index.html
mkdir .tmp/other
touch .tmp/other/keep
reject 'not empty' scripts/build-docs-site.sh .tmp/other
test -e .tmp/other/keep
echo 'docs site boundary checks passed'
