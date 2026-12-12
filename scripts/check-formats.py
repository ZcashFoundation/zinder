#!/usr/bin/env python3
"""Verify the stored format pins and the upgrade path from a PR's base."""

import argparse
from functools import cache
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess

ROOT = Path(__file__).resolve().parents[1]
LOCK = Path("formats.lock")
FIXTURES = Path("crates/zinder-testkit/tests/fixtures")
MIGRATIONS = Path("crates/zinder-postgres/migrations")
VECTORS = {
    "canonical": ("canonical.json", "canonical.zst"),
    "wallet": ("wallet.json", "wallet.zst"),
    "views": ("views.json", "views-manifest.json", "views.zst"),
    "postgres": ("postgres.sql", "postgres-rows.sql"),
    "state-bundle": ("state-bundle.json",),
    "recovery-archive": ("recovery-archive.json",),
    "edge-snapshot": ("edge-snapshot.zst", "manifest.v{v}.json", "manifest.v{v}.sig"),
}


def git(*args):
    return subprocess.check_output(["git", *args], text=True)


def regenerate():
    if not os.environ.get("ZINDER_TEST_POSTGRES_DATABASE_URL"):
        raise SystemExit("--write needs ZINDER_TEST_POSTGRES_DATABASE_URL for a disposable database")
    for profile, packages in [
        ("ci", ["zinder-projector", "zinder-store", "zinder-materialized-views"]),
        ("ci-postgres", ["zinder-postgres"]),
    ]:
        command = ["cargo", "nextest", "run", "--locked", "--profile", profile, "--test-threads=1"]
        for package in packages:
            command.extend(["-p", package])
        if profile == "ci-postgres":
            command.append("--run-ignored=all")
        subprocess.run(
            [*command, "-E", "test(golden_format_)"], check=True,
            env={**os.environ, "ZINDER_TEST_WRITE_FORMATS": "1"},
        )


def fingerprint(store, version):
    versions = range(1, version + 1)
    if store.startswith("view:"):
        names = (f"view-{store.removeprefix('view:')}.json",)
    else:
        names = VECTORS[store]
    paths = [
        FIXTURES / f"v{v}" / name.format(v=v)
        for v in versions for name in names
    ]
    if store == "postgres":
        for v in versions:
            blobs = list((FIXTURES / f"v{v}").glob("postgres-*.zseg"))
            if not blobs:
                raise SystemExit(f"postgres: missing v{v} segment blobs, restore the catalog fixtures")
            paths.extend(blobs)
        steps = sorted(MIGRATIONS.glob("*.sql"))
        if [step.name.partition("_")[0] for step in steps] != [f"{v:04}" for v in versions]:
            raise SystemExit("postgres: register one numbered SQL migration per schema version")
        paths.extend(steps)
    pins = {}
    for path in sorted(paths):
        if not path.is_file():
            raise SystemExit(f"{store}: missing {path}, preserve old fixtures and capture the new version")
        pins[str(path)] = hashlib.sha256(path.read_bytes()).hexdigest()
    checksums = "".join(f"{sha}  {path}\n" for path, sha in pins.items())
    return {"version": version, "sha256": hashlib.sha256(checksums.encode()).hexdigest(), "files": pins}


@cache
def projection_rebuilds(base):
    paths = git(
        "diff", "--name-only", "-z", "--diff-filter=ACMR", base, "--", ".changes/unreleased/*.yaml"
    )
    if not paths:
        return []
    changed = set(paths.split("\0"))
    # Use the same Changie parser and custom fields as the release gate.
    fragments = json.loads(
        subprocess.check_output(["scripts/validate-changelog.sh", "fragments-json"])
    )
    return [
        fragment["body"]
        for name, fragment in fragments.items()
        if f".changes/unreleased/{name}" in changed
        and fragment["custom"]["Upgrade"] == "projection-rebuild"
    ]


def check_upgrade(store, old, new, base):
    if old == new:
        return
    if new["version"] != old["version"] + 1:
        raise SystemExit(f"{store}: format changed, bump the version by one and add an upgrade path")
    for path, digest in old["files"].items():
        if new["files"].get(path) != digest:
            raise SystemExit(f"{store}: preserve {path}, add a new version alongside it")
    # The Rust tests check the actual production registry and applied SQL ledger.
    if store in ("canonical", "postgres"):
        return
    if store in ("views", "wallet") or store.startswith("view:"):
        if store == "views":
            projection = r"\b(explorer|materialized[- ]views?)\b"
        else:
            projection = rf"\b{re.escape(store.removeprefix('view:'))}\b"
        if any(re.search(projection, body, re.I) for body in projection_rebuilds(base)):
            return
        raise SystemExit(f"{store}: declare projection-rebuild and name the projection in a release fragment")
    if new.get("upgrade") != "rebuild":
        raise SystemExit(f"{store}: declare the artifact rebuild in formats.lock with upgrade = rebuild")


def main():
    os.chdir(ROOT)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", help="compare against the lock at this Git revision")
    parser.add_argument("--write", action="store_true", help="regenerate vectors and SHA-256 pins")
    args = parser.parse_args()
    lock = json.loads(LOCK.read_text())
    if args.write:
        regenerate()
    consumers = {
        "view:" + path.stem.removeprefix("view-")
        for path in (FIXTURES / "v1").glob("view-*.json")
    }
    formats = VECTORS.keys() | consumers
    if lock.keys() != formats:
        raise SystemExit(f"formats.lock: missing or unknown formats {lock.keys() ^ formats}")
    base = None
    if args.base and git("ls-tree", "--name-only", args.base, "--", str(LOCK)):
        base = json.loads(git("show", f"{args.base}:{LOCK}"))
        if missing := base.keys() - lock.keys():
            raise SystemExit(f"formats.lock: preserve the previous formats {missing}")
    for store, entry in lock.items():
        version = entry["version"]
        if type(version) is not int or not 1 <= version <= 65535:
            raise SystemExit(f"{store}: expected a positive u16 version")
        expected = fingerprint(store, version)
        if "upgrade" in entry:
            expected["upgrade"] = entry["upgrade"]
        if args.write:
            lock[store] = expected
        elif entry != expected:
            raise SystemExit(
                f"{store}: DDL or golden fixture differs from formats.lock, "
                "restore it or bump the version and register a migration or rebuild"
            )
        if base and store in base:
            check_upgrade(store, base[store], expected, args.base)
        elif args.base and version != 1:
            raise SystemExit(f"{store}: the baseline must start at v1")
    if args.write:
        LOCK.write_text(json.dumps(lock, indent=2) + "\n")


if __name__ == "__main__":
    main()
