"""Compute a BuildKit Cargo key without fetching a toolchain or registry.

Cargo.lock omits enabled features and build profiles. Hash their manifest
inputs conservatively, including features on unused members, so a change can
warm a new immutable cache on main. Source edits and first-party version bumps
still reuse it. Compatible toolchains and CPU scopes share a restore prefix.

Usage: cache_key.py ARCH RUST_VERSION SCOPE
"""

import hashlib
import json
import pathlib
import re
import sys
import tomllib

# Scope -> architectures it builds for. `x86-64` is the portable AMD64 baseline
# (`ZINDER_X86_64_CPU_BASELINE=x86-64`, `ZINDER_PASTA_ASM=0`).
SCOPE_ARCHES = {
    "shared": ("amd64", "arm64"),
    "x86-64": ("amd64",),
}


def dependency_inputs(manifest: dict) -> dict:
    """Path dependency versions follow workspace releases, unlike their features."""
    tables = ("dependencies", "dev-dependencies", "build-dependencies")
    for section in (manifest, *manifest.get("target", {}).values()):
        for table in tables:
            for dep in section.get(table, {}).values():
                if isinstance(dep, dict) and "path" in dep:
                    dep.pop("version", None)
    return {key: manifest[key] for key in (*tables, "target", "features") if key in manifest}


def cargo_digest(root: pathlib.Path, build: str) -> str:
    manifest = tomllib.loads((root / "Cargo.toml").read_text())
    workspace = manifest["workspace"]
    excluded = {(root / path).resolve() for path in workspace.get("exclude", [])}
    members = {}
    if "package" in manifest:
        members[manifest["package"]["name"]] = dependency_inputs(manifest)
    for pattern in workspace["members"]:
        for member in root.glob(pattern):
            if member.resolve() not in excluded:
                package = tomllib.loads((member / "Cargo.toml").read_text())
                members[package["package"]["name"]] = dependency_inputs(package)
    if not members:
        raise SystemExit("Cargo.toml lists no workspace members")

    # A third-party crate the workspace patches with a local copy has no
    # source in Cargo.lock. Its lock entry still counts as a dependency.
    patched = {
        dep.get("package", name)
        for table in manifest.get("patch", {}).values()
        for name, dep in table.items()
        if isinstance(dep, dict) and "path" in dep
    }
    lock = tomllib.loads((root / "Cargo.lock").read_text())
    external = [pkg for pkg in lock["package"] if "source" in pkg or pkg["name"] in patched]
    local = {pkg["name"] for pkg in lock["package"] if "source" not in pkg}
    unknown = local - members.keys() - patched
    if unknown:
        raise SystemExit(f"Cargo.lock has path packages outside the workspace: {sorted(unknown)}")
    inputs = {
        "packages": external,
        "members": members,
        "workspace": dependency_inputs(workspace),
        "resolver": workspace.get("resolver"),
        "release": manifest.get("profile", {}).get("release"),
        "patch": manifest.get("patch"),
        "replace": manifest.get("replace"),
        "build": build,
    }
    canonical = json.dumps(inputs, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def key_prefix(arch: str, rust_version: str, scope: str, dockerfile_digest: str) -> str:
    if arch not in SCOPE_ARCHES.get(scope, ()):
        raise SystemExit(f"cache scope {scope!r} is not supported for {arch!r}")
    # A scope segment never starts with a digit and the version always does,
    # so the unscoped `shared` prefix cannot match a scoped key or the reverse.
    if not re.fullmatch(r"\d+\.\d+\.\d+", rust_version):
        raise SystemExit(f"RUST_VERSION must be MAJOR.MINOR.PATCH, got {rust_version!r}")
    scope_segment = "" if scope == "shared" else f"{scope}-"
    return f"v2-bk-cargo-{arch}-{scope_segment}{rust_version}-{dockerfile_digest[:12]}-"


def main() -> None:
    if len(sys.argv) != 4:
        raise SystemExit("usage: cache_key.py ARCH RUST_VERSION SCOPE")
    arch, rust_version, scope = sys.argv[1:]
    root = pathlib.Path.cwd()
    dockerfile = (root / "deploy/Dockerfile").read_text()
    prefix_lines, copy, stages = dockerfile.partition("COPY . .\n")
    build, boundary, _ = stages.partition("FROM scratch AS release-binaries\n")
    if not copy or not boundary:
        raise SystemExit("cannot identify the Cargo build stages in deploy/Dockerfile")
    digest = hashlib.sha256((root / "rust-toolchain.toml").read_bytes())
    digest.update(prefix_lines.encode())
    prefix = key_prefix(arch, rust_version, scope, digest.hexdigest())
    print(f"key={prefix}{cargo_digest(root, build)[:16]}")
    print(f"restore-key={prefix}")
    print(f"scope={scope}")


if __name__ == "__main__":
    main()
