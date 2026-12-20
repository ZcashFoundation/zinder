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
import tempfile
import tomllib

ROOT = Path(__file__).resolve().parents[1]
LOCK = Path("formats.lock")
FIXTURES = Path("crates/zinder-testkit/tests/fixtures")
VECTORS = {
    "store-headers": ("store-headers.json",),
    "canonical": (
        "canonical.json",
        "canonical.zst",
        "canonical-construction-manifest.v{v}.json",
    ),
    "wallet": ("wallet.json", "wallet.zst"),
    "views": ("views.json", "views-manifest.json", "views.zst"),
    "postgres": (
        "postgres.sql",
        "postgres-rows.sql",
    ),
    "postgres-wallet": (
        "postgres-wallet.sql",
        "postgres-wallet-rows.sql",
    ),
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
        ("ci", ["zinder-wallet-projector", "zinder-store", "zinder-explorer-views"]),
        ("ci-postgres", ["zinder-postgres"]),
    ]:
        command = ["cargo", "nextest", "run", "--locked", "--profile", profile, "--test-threads=1"]
        for package in packages:
            command.extend(["-p", package])
        if profile == "ci-postgres":
            command.append("--run-ignored=all")
        subprocess.run(
            [*command, "-E", "test(golden_format_)"],
            check=True,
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
        for v in versions
        for name in names
    ]
    if store == "postgres":
        for v in versions:
            blobs = sorted((FIXTURES / f"v{v}").glob("postgres-*.zseg"))
            if not blobs:
                raise SystemExit(
                    f"postgres: missing v{v} segment blobs, restore the catalog fixtures"
                )
            paths.extend(blobs)
    pins = {}
    for path in sorted(paths):
        if not path.is_file():
            raise SystemExit(
                f"{store}: missing {path}, preserve old fixtures and capture the new version"
            )
        pins[str(path)] = hashlib.sha256(path.read_bytes()).hexdigest()
    checksums = "".join(f"{sha}  {path}\n" for path, sha in pins.items())
    return {
        "version": version,
        "sha256": hashlib.sha256(checksums.encode()).hexdigest(),
        "files": pins,
    }


def _read_unreleased_fragments():
    """Parse .changes/unreleased/*.yaml with Changie using the same custom fields as validate-changelog.sh."""
    changie_bin = os.environ.get("CHANGIE_BIN", "changie")
    cfg_path = Path(".changie.yaml")
    if not cfg_path.is_file():
        return {}
    cfg_lines = cfg_path.read_text(encoding="utf-8").splitlines()
    strip_keys = {
        "versionFormat",
        "kindFormat",
        "changeFormat",
        "componentFormat",
        "headerFormat",
        "footerFormat",
        "newlines",
    }
    out_lines = []
    skip = False
    for line in cfg_lines:
        if line and not line[0].isspace() and not line.lstrip().startswith("#"):
            key = line.split(":", 1)[0].strip().strip("'\"")
            skip = key in strip_keys
        if not skip:
            out_lines.append(line)
    out_lines.extend(
        [
            "versionFormat: ''",
            "kindFormat: ''",
            "componentFormat: ''",
            "headerFormat: ''",
            "footerFormat: ''",
            'changeFormat: \'ZINDER_FRAG|{{printf "%x" .Filename}}|{{printf "%x" .Body}}{{range $k, $v := .Custom}}|{{printf "%x" $k}}={{printf "%x" $v}}{{end}}\'',
            "newlines: {}",
        ]
    )
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False, encoding="utf-8") as tf:
        tf.write("\n".join(out_lines) + "\n")
        temp_cfg = tf.name
    try:
        proc = subprocess.run(
            [changie_bin, "batch", "auto", "--dry-run", "--allow-no-changes=false"],
            env={**os.environ, "CHANGIE_CONFIG_PATH": temp_cfg},
            capture_output=True,
            text=True,
            check=True,
        )
    finally:
        if os.path.exists(temp_cfg):
            os.unlink(temp_cfg)
    fragments = {}
    for raw_line in proc.stdout.splitlines():
        if not raw_line:
            continue
        parts = raw_line.split("|")
        if len(parts) < 3 or parts[0] != "ZINDER_FRAG":
            raise SystemExit(f"unexpected changie inspection output: {raw_line!r}")
        filename = os.path.basename(bytes.fromhex(parts[1]).decode("utf-8"))
        body_text = bytes.fromhex(parts[2]).decode("utf-8")
        custom = {}
        for entry in parts[3:]:
            k_hex, v_hex = entry.split("=", 1)
            custom[bytes.fromhex(k_hex).decode("utf-8")] = bytes.fromhex(v_hex).decode("utf-8")
        fragments[filename] = {"body": body_text, "custom": custom}
    return fragments


def parse_major_version(text):
    try:
        data = tomllib.loads(text)
        version = data["workspace"]["package"]["version"]
        if not isinstance(version, str):
            return None
        match = re.fullmatch(r"(\d+)\.\d+\.\d+(?:[-+].*)?", version)
        return int(match.group(1)) if match else None
    except (tomllib.TOMLDecodeError, KeyError, TypeError, ValueError):
        return None


def baseline_frozen(base):
    cargo_toml = Path("Cargo.toml")
    if not cargo_toml.is_file():
        return True
    try:
        base_toml = git("show", f"{base}:Cargo.toml")
        head_toml = cargo_toml.read_text(encoding="utf-8")
        v1_tags = git("tag", "-l", "v1*").strip()
    except (OSError, subprocess.CalledProcessError):
        return True
    base_major = parse_major_version(base_toml)
    head_major = parse_major_version(head_toml)
    if base_major is None or head_major is None:
        return True
    if base_major >= 1 or head_major >= 1:
        return True
    if v1_tags:
        return True
    return False


@cache
def changed_fragments(base):
    paths = git(
        "diff", "--name-only", "-z", "--diff-filter=AM", base, "--", ".changes/unreleased/*.yaml"
    )
    if not paths:
        return []
    changed = {p for p in paths.split("\0") if p}
    fragments = _read_unreleased_fragments()
    return [
        fragment
        for name, fragment in fragments.items()
        if f".changes/unreleased/{name}" in changed
    ]


def projection_rebuilds(base):
    return [
        fragment["body"]
        for fragment in changed_fragments(base)
        if fragment["custom"].get("Upgrade") == "projection-rebuild"
    ]


def has_canonical_rebuild(base):
    return any(
        fragment["custom"].get("Upgrade") == "canonical-rebuild"
        for fragment in changed_fragments(base)
    )


def is_projection(store):
    return store in ("views", "wallet", "postgres-wallet") or store.startswith("view:")


def require_projection_rebuild(store, base):
    if store == "views":
        projection = r"\b(explorer|materialized[- ]views?)\b"
    elif store in ("wallet", "postgres-wallet"):
        projection = r"\bwallet\b"
    else:
        projection = rf"\b{re.escape(store.removeprefix('view:'))}\b"
    if any(re.search(projection, body, re.I) for body in projection_rebuilds(base)):
        return
    raise SystemExit(
        f"{store}: declare projection-rebuild and name the projection in a release fragment"
    )


def all_files(lock_map):
    files = {}
    for entry in lock_map.values():
        files.update(entry.get("files", {}))
    return files


def require_prebeta_rebuild(store, base):
    if is_projection(store):
        require_projection_rebuild(store, base)
        return
    if has_canonical_rebuild(base):
        return
    raise SystemExit(
        f"{store}: pre-beta v1 format changed, declare canonical-rebuild in a release fragment"
    )


def check_prebeta(base, expected_lock, base_ref):
    base_files = all_files(base)
    head_files = all_files(expected_lock)
    for store, entry in base.items():
        if entry.get("version") != 1:
            raise SystemExit(f"{store}: pre-beta baseline must stay at v1")
    for store, expected in expected_lock.items():
        if expected["version"] != 1:
            raise SystemExit(
                f"{store}: pre-beta baseline must stay at v1; "
                "do not bump to v2 before the 1.0 freeze"
            )
        old_upgrade = base[store].get("upgrade") if store in base else None
        if expected.get("upgrade") != old_upgrade:
            raise SystemExit(
                f"{store}: do not change upgrade metadata during the pre-beta v1 baseline"
            )
    for store in base.keys() - expected_lock.keys():
        if "upgrade" in base[store]:
            raise SystemExit(
                f"{store}: do not change upgrade metadata during the pre-beta v1 baseline"
            )
    if base_files == head_files:
        return
    for store, expected in expected_lock.items():
        if store in base:
            changed = any(
                base_files.get(path) != sha for path, sha in expected["files"].items()
            ) or any(path not in head_files for path in base[store]["files"])
        else:
            overlaps_base = any(path in base_files for path in expected["files"])
            changed = overlaps_base and any(
                base_files.get(path) != sha for path, sha in expected["files"].items()
            )
        if changed:
            require_prebeta_rebuild(store, base_ref)
    for store in base.keys() - expected_lock.keys():
        if any(path not in head_files for path in base[store]["files"]):
            require_prebeta_rebuild(store, base_ref)


def check_upgrade(store, old, new, base):
    if old == new:
        return
    if new["version"] != old["version"] + 1:
        raise SystemExit(
            f"{store}: format changed, bump the version by one and add an upgrade path"
        )
    for path, digest in old["files"].items():
        if new["files"].get(path) != digest:
            raise SystemExit(f"{store}: preserve {path}, add a new version alongside it")
    # The Rust tests check the actual production step registry and applied ledger.
    if store in ("canonical", "postgres", "store-headers"):
        return
    if is_projection(store):
        require_projection_rebuild(store, base)
        return
    if new.get("upgrade") != "rebuild":
        raise SystemExit(
            f"{store}: declare the artifact rebuild in formats.lock with upgrade = rebuild"
        )


def main():
    os.chdir(ROOT)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", help="compare against the lock at this Git revision")
    parser.add_argument("--write", action="store_true", help="regenerate vectors and SHA-256 pins")
    args = parser.parse_args()
    lock = json.loads(LOCK.read_text()) if LOCK.is_file() else {}
    if args.write:
        regenerate()
    consumers = {
        "view:" + path.stem.removeprefix("view-")
        for path in (FIXTURES / "v1").glob("view-*.json")
    }
    formats = VECTORS.keys() | consumers
    if not args.write and lock.keys() != formats:
        raise SystemExit(f"formats.lock: missing or unknown formats {lock.keys() ^ formats}")
    base = None
    if args.base and git("ls-tree", "--name-only", args.base, "--", str(LOCK)):
        base = json.loads(git("show", f"{args.base}:{LOCK}"))
    target_keys = sorted(formats) if args.write else list(lock.keys())
    expected_lock = {}
    for store in target_keys:
        entry = lock.get(store, {"version": 1})
        version = entry["version"]
        if type(version) is not int or not 1 <= version <= 65535:
            raise SystemExit(f"{store}: expected a positive u16 version")
        expected = fingerprint(store, version)
        if "upgrade" in entry:
            expected["upgrade"] = entry["upgrade"]
        if not args.write and entry != expected:
            raise SystemExit(
                f"{store}: DDL or golden fixture differs from formats.lock, "
                "restore it or bump the version and register a migration or rebuild"
            )
        expected_lock[store] = expected
    if base is not None:
        if baseline_frozen(args.base):
            if missing := base.keys() - expected_lock.keys():
                raise SystemExit(f"formats.lock: preserve the previous formats {missing}")
            for store, expected in expected_lock.items():
                if store in base:
                    check_upgrade(store, base[store], expected, args.base)
                elif expected["version"] != 1:
                    raise SystemExit(f"{store}: the baseline must start at v1")
        else:
            check_prebeta(base, expected_lock, args.base)
    elif args.base:
        for store, expected in expected_lock.items():
            if expected["version"] != 1:
                raise SystemExit(f"{store}: the baseline must start at v1")
    if args.write:
        LOCK.write_text(json.dumps(expected_lock, indent=2) + "\n")


if __name__ == "__main__":
    main()
