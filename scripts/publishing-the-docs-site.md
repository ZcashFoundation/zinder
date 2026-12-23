# Publish the documentation

The landing page and the book ship together. Edit the landing page in `site/`, the book theme in `book-assets/`, and public Markdown in `docs/`. Add each new book page to [the contents](../docs/SUMMARY.md). Use relative Markdown links so readers on GitHub can follow them on the same branch.

## Write for the reader

Lead with what someone can do. For a wallet user, show the network, address, and a way to confirm a connection. For an operator, give prerequisites, a working command, the sign that it worked, and a recovery step. Keep optional settings below the common path. For a developer, name the API version before the example.

Give each topic one home. A runbook explains how to do a task. A reference gives facts to look up. An architecture page explains how the system works. An ADR records why. Update the owning page when behavior changes and label work that is still in progress or planned.

Use one level-one heading, relative Markdown links, and narrow tables. Check both GitHub and the built site. Keep investigation reports and migration history out of the book.

## Preview a change

Install the versions of mdBook and lychee in [the CI tool list](../.github/ci-tools.lock). On x86-64 Linux, use [the installer](install-ci-tool.sh). You also need Git, Bash, Perl, Python 3, Node.js 20 or newer, and npm.

```sh
scripts/install-ci-tool.sh mdbook
scripts/install-ci-tool.sh lychee
npm ci --prefix scripts/docs-site-cards --ignore-scripts
npm run --prefix scripts/docs-site-cards install-browser
scripts/check-docs-nav.sh
DOCS_SITE_ALLOW_DIRTY=1 scripts/build-docs-site.sh .tmp/docs-site
scripts/check-docs-links.sh .tmp/docs-site
```

The builder reads tracked files from the working tree. Use `git add -N` for new files you want to preview. Local investigations, plans, file includes, and symlinks are excluded from publication. Links to files outside the book point to GitHub in the published copy. The link check covers local pages, fragments, and links to the site’s own hostname. Check changed external URLs separately.

Run [Wrangler](https://developers.cloudflare.com/workers/wrangler/) locally to serve the book at `/docs/` and use the same 404 behavior as the hosted site. This command needs Node.js and npm. It reads the [local preview configuration](../book-assets/preview.toml).

```sh
npx wrangler@4.171.1 dev --local --config book-assets/preview.toml
```

Open the address Wrangler prints. In another terminal, run `scripts/verify-docs-deploy.sh http://127.0.0.1:8787` using the port Wrangler chose. Try copying a wallet address, finding the personal server guide with search, and switching themes on both a phone and a desktop. Rebuild after changing source files.

## Check a link preview

Share the page URL. The build generates a 1200 × 630 PNG and [Open Graph](https://ogp.me/) and X tags for each page. The [renderer](docs-site-cards/index.mjs) uses local fonts and illustrations. Only the build needs Chromium.

The heading becomes the image headline. Keep the first paragraph short enough to work as a caption. If the opening needs more context, put a comment such as `<!-- description: Check which wallet queries each server can answer locally. -->` below the heading. Decision records use the short title from the contents and the decision from the full heading when those differ.

Set `DOCS_SITE_HOSTNAME` before building for a public host. Check the page source for `og:image` and open that URL without signing in. A local build without a hostname uses paths relative to the site root. Sections on the same page share one preview. A changed image gets a new URL, but social apps may cache a previous preview of the page.

## Help agents and search engines find a page

Add a page to the contents and the build does the rest. It lists the page in `/sitemap.xml` at its canonical URL and publishes a Markdown copy beside it. For example, `/docs/use-cases` has a copy at `/docs/use-cases.md`. A `README.md` becomes `index.md` in its folder.

Edit [llms.txt](../site/llms.txt) when a public host, the install command, or the best page for a common job changes. Keep it short, and link to Markdown copies with paths that start with `/docs/`. The build adds the hostname to those links and to the sitemap address in [robots.txt](../site/robots.txt). The link check fails if a page or heading named in `llms.txt` is missing.

Leave `Content-Type` out of [the response headers](../site/_headers). The host sets it from the file extension. A rule for `/*.md` would also label HTML 404 pages as Markdown.

## Keep the site consistent

Use the Kindling wordmark in `site/assets/` on the homepage and in the book. The diamond sits over the i, with its center level with the tops of the Z and d. Reserve the standalone Z for icons.

The wordmark uses custom lettering based on Space Grotesk. Use Space Grotesk at weight 630 for headings, Inter for body text and controls, and Fira Code for commands. Keep the licenses beside the fonts.

Use the colors in [zinder-tokens.css](../site/assets/zinder-tokens.css). Pair `primary` with `primary-contrast` on buttons. Reserve `spark` for the mark and the Zinder series in charts. Label chart values directly. Use `accent` for focus outlines and `border-strong` for input boundaries.

Check both themes, including a search with the arrow keys. Aim for at least [4.5:1 for normal text](https://www.w3.org/WAI/WCAG22/Understanding/contrast-minimum.html) and [3:1 for essential controls and graphics](https://www.w3.org/WAI/WCAG22/Understanding/non-text-contrast.html) against adjacent colors. Check that the selected result stays visible and that forced colors show one readable name.

Give each screen one primary action. Keep the network, wallet server address, and copy control together above the illustration on phones. Show the result beside the control and give a manual fallback if copying fails. Use the same names, icons, and theme options in the book and on the homepage.

Compare Zinder with Go lightwalletd on the homepage. Keep the wider survey in the [indexer comparison](../docs/reference/indexer-comparison.md).

Describe the wallet task and link to the [measurements](https://perf.zinder.zfnd.org/). Keep versions, hardware, and test conditions with the results. Distinguish the time one wallet takes from the number of wallets a server can handle per second. Date comparisons and use only results from comparable runs. Remove any claim you can no longer verify.

The [architecture overview](../docs/architecture/overview.md#logical-architecture--presets) uses a static SVG with an accessible description. Keep the labels legible on a phone and check the diagram in both themes.

## Enable publication

The [site workflow](../.github/workflows/docs-site.yml) builds and checks the site on pull requests. Publication stays off until the Foundation enrolls the site.

1. Register the source repository and its numeric ID, `.github/workflows/docs-site.yml` on `refs/heads/main`, a public hostname, and the `dist` asset root with the Foundation’s platform team. Use static 404 handling.
2. Have the platform team grant its source reader access and provide `PUBLISH_DISPATCH_APP_ID` and `PUBLISH_DISPATCH_APP_PRIVATE_KEY` as Actions secrets. Keep Cloudflare credentials out of this repository.
3. Set the repository variable `DOCS_SITE_HOSTNAME` to the enrolled hostname without a scheme or path. The build uses it for canonical URLs, link previews, `llms.txt`, and the sitemap. Run the workflow on `main`.
4. Confirm the platform verified the attestation and deployed the Worker. For the first release, have the DNS owner bind the approved hostname to that Worker. Keep the wallet servers and performance dashboard on their own hostnames.
5. Run `scripts/verify-docs-deploy.sh "https://$DOCS_SITE_HOSTNAME"` with the hostname exported locally. Check a changed page as well.

## Diagnose a failed release

A successful dispatch means the platform accepted the request. Check the platform run for the deployment result. The platform verifies the identity of the source run, the attestation for `manifest.v1.json`, and every asset’s digest and length before promotion.

- **Build failed.** Check the contents, tracked paths, and fragment errors in the build log. A clean checkout must build without `DOCS_SITE_ALLOW_DIRTY`.
- **No dispatch.** Check the branch, repository variable, and app installation. If the run came from an older commit, run the workflow on the current `main`.
- **Verification failed.** Compare the registered workflow, hostname, and repository ID with the source run. Rebuild the whole artifact from a corrected commit. Editing an uploaded file invalidates its digest.
- **A published page is wrong.** Revert the source change through normal review and publish the corrected `main`. Check the public URL again.
