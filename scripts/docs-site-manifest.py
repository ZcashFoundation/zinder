#!/usr/bin/env python3
"""Describe the exact site assets and GitHub run for Foundation publication."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
import mimetypes
import os
from pathlib import Path
import re
import sys

MAX_BYTES = 25 * 1024 * 1024


def assets(root):
    for name in ("index.html", "docs/index.html", "404.html", "_headers", "llms.txt", "robots.txt", "sitemap.xml"):
        if not (root / name).is_file():
            sys.exit(f"missing required site file: {name}")

    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root)
        if path.is_symlink():
            sys.exit(f"symlink in site: {relative}")
        if path.is_dir() or relative.as_posix() in {".docs-site-build", "docs/.nojekyll"}:
            continue
        if any(part.startswith(".") for part in relative.parts):
            sys.exit(f"unexpected hidden file: {relative}")
        if not path.is_file() or path.stat().st_size > MAX_BYTES:
            sys.exit(f"expected a regular file of at most 25 MiB: {relative}")
        data = path.read_bytes()
        yield {
            "path": relative.as_posix(),
            "bytes": len(data),
            "sha256": hashlib.sha256(data).hexdigest(),
            "media_type": mimetypes.guess_type(path.name)[0] or "text/plain",
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--site", required=True, help="Enrolled hostname, without scheme or path")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z0-9-]+(?:[.][a-z0-9-]+)+", args.site):
        sys.exit("expected a hostname without a scheme, port, or path")
    output = args.directory / "manifest.v1.json"
    if output.exists():
        sys.exit("the build must not supply its own publication manifest")
    env = os.environ
    source = {
        "repository": env["GITHUB_REPOSITORY"],
        "repository_id": env["GITHUB_REPOSITORY_ID"],
        "sha": env["GITHUB_SHA"],
        "run_id": int(env["GITHUB_RUN_ID"]),
        "run_attempt": int(env["GITHUB_RUN_ATTEMPT"]),
        "job_workflow_ref": env["GITHUB_WORKFLOW_REF"],
    }
    manifest = {
        "schema_version": "1",
        "kind": "stream",
        "source": source,
        "publish": {"site": args.site, "prefix": "dist", "retention_days": 7},
        "created_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "artifacts": list(assets(args.directory)),
    }
    output.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
