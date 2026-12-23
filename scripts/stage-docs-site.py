#!/usr/bin/env python3
"""Stage public sources and resolve links that leave the mdBook source tree."""

import os
from pathlib import Path
import re
import shutil
import subprocess
import sys


def tracked_sources():
    records = subprocess.check_output(["git", "ls-files", "--stage", "-z"])
    files = {}
    for record in records.split(b"\0"):
        if record:
            info, path = record.split(b"\t", 1)
            files[Path(os.fsdecode(path))] = info.split()[0]
    return files


def page_text(source, files, index="index.html"):
    text = source.read_text(encoding="utf-8")
    if re.search(r"\{\{\s*#(?:include|rustdoc_include|playground|playpen)\b", text):
        sys.exit(f"{source}: file includes are not allowed in the public book")
    if source.name == "SUMMARY.md":
        return text

    def link(match):
        href = match[1]
        target = Path(os.path.normpath(source.parent / href))
        if target not in files:
            sys.exit(f"{source}: link has no tracked target: {href}")
        if target.parts[0] != "docs":
            return f"](https://github.com/ZcashFoundation/zinder/blob/main/{target.as_posix()}"
        if target.name == "README.md":
            return "](" + href.removesuffix("README.md") + index
        if target.name == "SUMMARY.md":
            return "](" + href.removesuffix("SUMMARY.md") + "toc.html"
        return match[0]

    return re.sub(r"\]\(((?:\.\.?/)+[^#)\s]+|(?:\w+/)*(?:README|SUMMARY)\.md)(?=[#)])", link, text)


def stage(destination):
    files = tracked_sources()
    for source, mode in files.items():
        if source.parts[0] not in {"docs", "book.toml", "book-assets", "site"}:
            continue
        if mode not in {b"100644", b"100755"} or source.resolve() != source.absolute():
            sys.exit(f"{source}: only regular tracked files can be published")
        target = destination / source
        diagram = source.parent == Path("docs/architecture") and source.suffix == ".svg"
        if source.parts[0] == "docs" and not diagram:
            if source.parts[1] in {"investigations", "plans", "prd"} or source.suffix != ".md":
                sys.exit(f"{source}: outside the public book")
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(page_text(source, files), encoding="utf-8")
            if source not in {Path("docs/SUMMARY.md"), Path("docs/404.md")}:
                name = "index.md" if source.name == "README.md" else source.name
                copy = destination / "site" / source.with_name(name)
                copy.parent.mkdir(parents=True, exist_ok=True)
                copy.write_text(page_text(source, files, "index.md"), encoding="utf-8")
        else:
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, target)

    for name, icon in (("favicon.svg", "favicon.svg"), ("favicon.png", "zinder-icon-32.png")):
        shutil.copyfile(destination / "site/assets" / icon, destination / "book-assets" / name)


if __name__ == "__main__":
    stage(Path(sys.argv[1]))
