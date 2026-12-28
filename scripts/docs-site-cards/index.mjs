import { createHash } from "node:crypto";
import { copyFile, mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { chromium } from "playwright-core";

const [site, sources] = process.argv.slice(2);
const host = process.env.DOCS_SITE_HOSTNAME;
if (host && !/^[a-z0-9-]+(?:\.[a-z0-9-]+)+$/.test(host)) {
  throw new Error("DOCS_SITE_HOSTNAME must be a hostname without a scheme, port, or path");
}
const origin = host ? "https://" + host : "";
const viewport = { width: 1200, height: 630 };
const asset = path => join(site, "assets", path);
const local = path => new URL(path, import.meta.url);

const publisher = {
  "@type": "Organization",
  name: "Zcash Foundation",
  description: "A nonprofit that builds privacy software for Zcash, including the Zinder indexer and the Zebra node.",
  url: "https://zfnd.org/",
  sameAs: ["https://x.com/zcashfoundation", "https://bsky.app/profile/zfnd.org", "https://github.com/ZcashFoundation"],
};

function design(path) {
  if (path === "index.html") return ["index", "dark", ""];
  if (path.startsWith("docs/adrs/")) return ["record", "light", "Design decisions"];
  if (path.startsWith("docs/architecture/")) return ["layers", "dark", "Architecture"];
  if (/wallet-privacy|private-wallet-lookup|oblivious-http|exposing-over-tls|tor-onion/.test(path)) {
    return ["privacy", "dark", "Privacy"];
  }
  if (/public-endpoints|lightwalletd-compatibility|use-cases|post-quantum|verified-scans/.test(path)) return ["wallet", "light", "Wallets"];
  if (/indexer-comparison/.test(path)) return ["compare", "light", "Comparison"];
  if (/benchmark|performance|metrics|tuning|census/.test(path)) return ["gauge", "dark", "Performance"];
  if (path.startsWith("docs/runbooks/")) return ["server", "light", "Guides"];
  if (path.startsWith("docs/reference/")) return ["record", "light", "Reference"];
  return ["index", "dark", "Docs"];
}

const illustrations = {
  index: "A stack of index cards with an orange divider.",
  layers: "Three layers of an index, separated to show how they fit together.",
  privacy: "A sealed envelope with an orange flap.",
  wallet: "An orange wallet holding two cards.",
  compare: "Two index cards side by side.",
  gauge: "A dial with an orange needle.",
  server: "A stack of servers with an orange top unit.",
  record: "A tabbed reference manual with an orange cover.",
};

function compact(text, max) {
  if (text.length <= max) return text;
  const cut = text.slice(0, max - 1);
  const end = [...cut.matchAll(/[.?!](?=\s)/g)].at(-1)?.index;
  return end >= 60 ? cut.slice(0, end + 1) : cut.replace(/[\s,;:]*\S*$/, "").trimEnd() + "…";
}

function escape(value) {
  return String(value).replaceAll("&", "&amp;").replaceAll('"', "&quot;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");
}

function pageUrl(path) {
  return origin + "/" + path.replace(/(^|\/)index\.html$/, "$1").replace(/\.html$/, "").split("/").map(encodeURIComponent).join("/");
}

function head({ path, title, description, image, alt }) {
  const home = path === "index.html";
  const url = pageUrl(path);
  const shared = { title, description, image: origin + "/" + image, "image:alt": alt };
  const graph = {
    type: home ? "website" : "article", url, site_name: "Zinder", locale: "en_US", ...shared,
    "image:type": "image/png", "image:width": viewport.width, "image:height": viewport.height,
  };
  const twitter = { card: "summary_large_image", site: "@ZcashFoundation", ...shared };
  const tags = ['<meta name="description" content="' + escape(description) + '">'];
  if (origin) tags.push('<link rel="canonical" href="' + escape(url) + '">');
  tags.push('<link rel="alternate" type="text/markdown" href="' + escape("/" + path.replace(/\.html$/, ".md")) + '">');
  for (const [prefix, attribute, data] of [["og", "property", graph], ["twitter", "name", twitter]]) {
    for (const [key, value] of Object.entries(data)) {
      tags.push('<meta ' + attribute + '="' + prefix + ':' + key + '" content="' + escape(value) + '">');
    }
  }
  if (home) {
    const siteData = { "@context": "https://schema.org", "@type": "WebSite", name: "Zinder", url, description, keywords: "Zcash indexer, lightwalletd server, Zcash gRPC API", publisher };
    tags.push('<script type="application/ld+json">' + JSON.stringify(siteData) + '</script>');
  }
  return tags.join("\n  ");
}

// Parse the built chapter as an inert document. Only plain text enters the card.
function extract(html) {
  const doc = new DOMParser().parseFromString(html, "text/html");
  const normalize = value => value?.replace(/\s+/g, " ").trim();
  const heading = normalize(doc.querySelector("main h1")?.textContent);
  const chapter = normalize(doc.title.replace(/ - Zinder$/, ""));
  const note = Array.from(doc.querySelector("main")?.childNodes ?? [])
    .find(node => node.nodeType === Node.COMMENT_NODE && /^\s*description:/.test(node.data));
  const intro = Array.from(doc.querySelectorAll("main > p"), p => normalize(p.textContent))
    .find(text => text && !/^(?:Status|Date|Revision|Last updated)\b/i.test(text));
  const description = normalize(note?.data.replace(/^\s*description:/, "")) || intro;
  const siteDescription = doc.querySelector('meta[name="description"]')?.content;
  return { heading, chapter, description, siteDescription };
}

async function setup(page) {
  await page.route("**/*", route => route.abort());
  await page.setContent(await readFile(local("card.html"), "utf8"));
  const css = await readFile(asset("zinder-tokens.css"), "utf8");
  const faces = await Promise.all(["SpaceGrotesk", "Inter", "FiraCode"].map(async name => {
    const src = await readFile(asset("fonts/" + name + "-Variable.woff2"), "base64");
    return '@font-face{font-family:"' + name + '";font-weight:300 700;src:url(data:font/woff2;base64,' + src + ')}';
  }));
  await page.addStyleTag({ content: css + faces.join("\n") });
  for (const file of ["zinder-lockup-light", "zinder-lockup-dark", ...Object.keys(illustrations)]) {
    const path = file.startsWith("zinder-") || file === "index" ? asset(file + ".svg") : local("art/" + file + ".svg");
    const svg = await readFile(path, "utf8");
    await page.evaluate(({ file, svg }) => {
      const target = document.getElementById(file.startsWith("zinder-") ? "brand" : "art");
      target.insertAdjacentHTML("beforeend", svg);
      target.lastElementChild.dataset.key = file;
    }, { file, svg });
  }
}

async function render(page, path, html) {
  const [art, theme, section] = design(path);
  const { heading, chapter, description, siteDescription } = await page.evaluate(extract, html);
  if (!heading) throw new Error(path + " has no page heading");
  const adr = chapter.match(/^(ADR-\d+): (.+)$/);
  const headline = adr ? adr[2] : heading;
  const label = adr ? adr[1] : section;
  const title = compact(adr ? chapter : /\bZinder\b/i.test(heading) ? heading : heading + " | Zinder", 70);
  const decision = adr && heading !== chapter ? heading.replace(/^ADR-\d+: /, "") + "." : "";
  const summary = path === "index.html" ? siteDescription : decision || description || heading;
  await page.evaluate(async ({ art, theme, headline, label }) => {
    document.documentElement.dataset.theme = theme;
    for (const svg of document.querySelectorAll("[data-key]")) {
      svg.style.display = [art, "zinder-lockup-" + theme].includes(svg.dataset.key) ? "block" : "none";
    }
    const h1 = document.querySelector("h1");
    h1.textContent = headline;
    document.querySelector("#label").textContent = label;
    document.querySelector("#decision-id").textContent = label.startsWith("ADR-") ? label.slice(4) : "</>";
    await document.fonts.ready;
    if ([...document.fonts].some(font => font.status === "error")) throw new Error("Cannot load card fonts");
    for (let size = 100; size >= 44; size -= 2) {
      h1.style.fontSize = size + "px";
      if (h1.scrollWidth <= h1.clientWidth && h1.offsetHeight <= 298) return;
    }
    throw new Error("Headline does not fit: " + headline);
  }, { art, theme, headline, label });
  const bytes = await page.screenshot({ animations: "disabled" });
  const digest = createHash("sha256").update(bytes).digest("hex").slice(0, 20);
  const image = "assets/social/" + digest + ".png";
  await writeFile(join(site, image), bytes);
  console.log(image);
  if (path === "index.html") {
    // Keep the original public image URL usable by existing links.
    await writeFile(asset("zinder-social-card-1200x630.png"), bytes);
    console.log("assets/zinder-social-card-1200x630.png");
  }
  const alt = ["Zinder", label, headline, illustrations[art]].filter(Boolean).join(". ");
  const metadata = head({ path, title, description: compact(summary, 180), image, alt });
  const result = html.replace(/<meta name="description" content="[^"]*">/, () => metadata);
  if (html === result) throw new Error("No description tag in " + path);
  await writeFile(join(site, path), result);
}

const paths = (await readFile(sources, "utf8")).split("\n")
  .filter(path => path === "index.html" || (path.startsWith("docs/") && path.endsWith(".html") &&
    !["docs/404.html", "docs/SUMMARY.html", "docs/toc.html", "docs/print.html"].includes(path)));
const sitemap = paths.map(path => "  <url><loc>" + escape(pageUrl(path)) + "</loc></url>\n").join("");
await writeFile(join(site, "sitemap.xml"),
  '<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n' + sitemap + "</urlset>\n");
console.log("sitemap.xml");
const markdownLink = /(?<=\]\()(?=\/)/g;
for (const [file, link] of [["llms.txt", markdownLink], ["404.md", markdownLink], ["robots.txt", /(?<=^Sitemap: )(?=\/)/m]]) {
  const text = await readFile(join(site, file), "utf8");
  await writeFile(join(site, file), text.replace(link, origin));
}
// The homepage's Markdown copy is llms.txt, which covers the same servers and guides.
await copyFile(join(site, "llms.txt"), join(site, "index.md"));
console.log("index.md");
await mkdir(asset("social"));
const browser = await chromium.launch();
try {
  const page = await browser.newPage({ viewport, deviceScaleFactor: 1 });
  await setup(page);
  for (const path of paths) await render(page, path, await readFile(join(site, path), "utf8"));
} finally {
  await browser.close();
}
