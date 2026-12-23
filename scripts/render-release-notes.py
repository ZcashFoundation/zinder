#!/usr/bin/env python3
"""Prepare or preview the GitHub release from the workspace's Changie archive."""

import argparse
from collections import Counter
from html import escape
from pathlib import Path
import re
import subprocess
import sys
import tomllib

REPO = "https://github.com/ZcashFoundation/zinder"
SCRIPTS = Path(__file__).resolve().parent
PR = re.compile(r"\[#([0-9]+)\]\(" + re.escape(REPO) + r"/pull/\1\)")
AREAS = "## Changes by area"
TABLE = "| Setup | Replace and restart? | Summary |"
WARNING = "> [!WARNING]"


def draft(tag, upgrade, changes):
    guidance = f"""## Impact by role

{TABLE}
| --- | --- | --- |
| TODO affected setup | TODO decision | TODO reason |

## What you need to do

### Change setup first

1. TODO Give the steps in order, including how to verify the upgrade.

**To roll back**, TODO say what to keep and restore.

### Update integrations

- TODO Name the clients or settings that need to change.

## Notable changes

- TODO Explain the most important improvements and their limits."""
    if upgrade == "compatible" and len(PR.findall(changes)) == 1:
        guidance = "**Upgrade** TODO Say whether replacing the binary or image and restarting is enough."
    parts = ["TODO Lead with who benefits and what changes for them."]
    if upgrade == "canonical-rebuild":
        parts.append(f"{WARNING}\n> TODO Explain which stores cannot be upgraded in place.")
    if tag.startswith("v1.0.0-"):
        parts.append(f"Pin `ghcr.io/zcashfoundation/zinder:{tag}`. `latest` points to this release.")
    elif "-" in tag:
        parts.append(
            f"To try this prerelease, pin `ghcr.io/zcashfoundation/zinder:{tag}`. "
            "`latest` stays on the stable release."
        )
    # Keep every change with its source link until the author groups related work.
    areas = re.sub(r"^### (.+)$", r"### TODO Group by area (\1)", changes, flags=re.M)
    return "\n\n".join([*parts, guidance, AREAS, areas]) + "\n"


def area_details(text, changes):
    preamble, *sections = re.split(r"^### (.+)$", text, flags=re.M)
    if preamble.strip() or not sections or re.search(r"^## ", text, re.M):
        sys.exit(f"Group the changes under '### Area name' headings below '{AREAS}'.")
    groups = []
    for title, body in zip(sections[::2], sections[1::2], strict=True):
        count = len(re.findall(r"^- \S", body, re.M))
        if not title.strip() or not count or not PR.search(body):
            sys.exit(f"Add a summary and linked pull request under '### {title}'.")
        groups.append(
            f"<details>\n<summary><strong>{escape(title)} ({count})</strong></summary>\n\n"
            f"{body.strip()}\n\n</details>"
        )
    expected = set(PR.findall(changes))
    actual = Counter(PR.findall(text))
    missing = expected - actual.keys()
    extra = actual.keys() - expected
    repeated = {number for number, count in actual.items() if count > 1}
    if not expected or missing or extra or repeated:
        sys.exit(
            f"Link each changelog PR once under '{AREAS}'. Missing {sorted(missing)}, "
            f"unexpected {sorted(extra)}, repeated {sorted(repeated)}."
        )
    return "\n\n".join(groups)


def check_guidance(guidance, upgrade):
    if "## Impact by role" in guidance:
        table = guidance.partition("## Impact by role")[2].strip().partition("\n\n")[0].splitlines()
        if len(table) < 3 or table[0] != TABLE or table[1].replace(" ", "") != "|---|---|---|":
            sys.exit(f"Use the setup table header '{TABLE}' followed by a divider and rows.")
        for row in table[2:]:
            cells = re.split(r"(?<!\\)\|", row.strip("|"))
            if len(cells) != 3 or not all(cell.strip() for cell in cells):
                sys.exit(f"Give a restart decision for each affected setup under '{TABLE}'.")
    actions = guidance.partition("## What you need to do\n")[2].partition("\n## ")[0].strip()
    if not actions and not re.search(r"^\*\*Upgrade\*\* \S", guidance, re.M):
        sys.exit("Give a restart decision under **Upgrade** or steps under '## What you need to do'.")
    if upgrade in {"store-migration", "projection-rebuild", "canonical-rebuild"}:
        if not re.search(r"^### Change setup first\n\n1\. \S", actions, re.M) or not re.search(
            r"^\*\*To roll back\*\*,? \S", actions, re.M
        ):
            sys.exit("Give visible setup and rollback steps for a migration or rebuild.")
    if upgrade == "canonical-rebuild" and not re.match(r"^> \[!WARNING\]\n> \S", guidance):
        sys.exit(f"Put a '{WARNING}' notice about the rebuild after the opening paragraph.")


def release_links(tag):
    previous = subprocess.check_output(
        ["git", "describe", "--first-parent", "--tags", "--abbrev=0",
         "--match", "v[0-9]*", "--exclude", tag, "HEAD"], text=True
    ).strip()
    span = f"{previous}...{tag}"
    return (
        f"[Full changelog]({REPO}/blob/{tag}/.changes/{tag}.md) · "
        f"[All commits (`{span}`)]({REPO}/compare/{span}) · "
        f"[Upgrade guide]({REPO}/blob/{tag}/docs/runbooks/upgrading-zinder.md)"
    )


def render(tag, source, upgrade_line, changes):
    if re.search(r"\b(TODO|TBD|FIXME)\b|<!--|</?details\b|upgrade class:", source, re.I):
        sys.exit("Finish the draft and leave the upgrade class and expandable groups to the renderer.")
    intro, separator, areas = source.strip().partition(f"\n{AREAS}\n")
    summary, _, guidance = intro.partition("\n\n")
    if not separator or not summary.strip() or summary.startswith(("#", ">", "|", "- ")):
        sys.exit(f"Start with a short summary and finish with '{AREAS}'.")
    if PR.search(intro):
        sys.exit(f"Keep the changelog PR links under '{AREAS}'.")
    check_guidance(guidance, upgrade_line.split("`")[1])
    parts = [summary, release_links(tag)]
    if guidance.startswith(f"{WARNING}\n"):
        warning, _, guidance = guidance.partition("\n\n")
        parts.append(warning)
    parts.extend([upgrade_line, guidance.strip(), AREAS, area_details(areas, changes)])
    return "\n\n".join(parts)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tag", nargs="?", help="expected tag, e.g. v1.2.3 (defaults to workspace version)")
    parser.add_argument("--prepare", action="store_true", help="create a draft without replacing edits")
    args = parser.parse_args()
    workspace = tomllib.loads(Path("Cargo.toml").read_text())["workspace"]
    tag = "v" + workspace["package"]["version"]
    if args.tag and args.tag != tag:
        sys.exit(f"Expected workspace tag {tag}, got {args.tag}.")
    subprocess.run(["bash", SCRIPTS / "validate-changelog.sh", "release", tag, "."], check=True)
    archive = Path(f".changes/{tag}.md")
    section = subprocess.check_output(
        ["bash", SCRIPTS / "extract-release-notes.sh", tag, "CHANGELOG.md"], text=True
    )
    if section != archive.read_text().rstrip("\n") + "\n":
        sys.exit(f"CHANGELOG.md must match {archive}.")
    _, _, body = section.strip().partition("\n\n")
    upgrade_line, _, changes = body.partition("\n\n")
    if not upgrade_line.startswith("**Upgrade class:** `") or not PR.search(changes):
        sys.exit(f"Expected an upgrade class and linked Changie entries in {archive}.")
    path = Path(f".github/release-notes/{tag}.md")
    if any(p.is_symlink() for p in (path, *path.parents)) or (path.exists() and not path.is_file()):
        sys.exit(f"Use a regular file for {path}.")
    if args.prepare:
        path.parent.mkdir(parents=True, exist_ok=True)
        if not path.exists():
            path.write_text(draft(tag, upgrade_line.split("`")[1], changes))
        print(f"Edit {path} and preview with python3 scripts/render-release-notes.py {tag}")
    else:
        if not path.is_file():
            sys.exit(f"Missing {path}. Run scripts/prepare-changelog-release.sh {tag}.")
        print(render(tag, path.read_text(), upgrade_line, changes))


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as error:
        sys.exit(error.returncode)
    except OSError as error:
        sys.exit(str(error))
