"""Print the BuildKit Cargo cache key inputs as GitHub step outputs.

The key covers only what decides the third-party release artifacts: the
toolchain file, the Dockerfile up to the stage that copies the workspace, and
every Cargo.lock package that is not a workspace member. A pull request that
changes only workspace code therefore restores the same cache that `main`
saved, and the workspace crates recompile on top of it.

The scope names the `RELEASE_CACHE_SCOPE` target mount and the compiler flags
behind it, so each scope gets a key family that no other scope's restore
prefix can match. `shared` keeps the unscoped family.

Usage: cache_key.py ARCH RUST_VERSION SCOPE
"""

import glob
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


def workspace_package_names(root: pathlib.Path) -> list[str]:
    manifest = tomllib.loads((root / "Cargo.toml").read_text())
    workspace = manifest["workspace"]
    excluded = {(root / path).resolve() for path in workspace.get("exclude", [])}
    names = set()
    if "package" in manifest:
        names.add(manifest["package"]["name"])
    for pattern in workspace["members"]:
        for member in sorted(glob.glob(str(root / pattern))):
            member_path = pathlib.Path(member).resolve()
            if member_path in excluded:
                continue
            member_manifest = tomllib.loads((member_path / "Cargo.toml").read_text())
            names.add(member_manifest["package"]["name"])
    if not names:
        raise SystemExit("Cargo.toml lists no workspace members")
    return sorted(names)


def third_party_lock_digest(root: pathlib.Path, workspace_names: set[str]) -> str:
    lock = tomllib.loads((root / "Cargo.lock").read_text())
    packages = [
        package
        for package in lock.get("package", [])
        if package["name"] not in workspace_names
    ]
    if any("source" not in package for package in packages):
        local = sorted(package["name"] for package in packages if "source" not in package)
        raise SystemExit(f"Cargo.lock has path packages outside the workspace: {local}")
    canonical = json.dumps(packages, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def dockerfile_prefix_digest(root: pathlib.Path) -> str:
    digest = hashlib.sha256((root / "rust-toolchain.toml").read_bytes())
    for line in (root / "deploy" / "Dockerfile").read_text().splitlines(keepends=True):
        if line.rstrip("\n") == "COPY . .":
            break
        digest.update(line.encode())
    return digest.hexdigest()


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
    names = workspace_package_names(root)
    lock_digest = third_party_lock_digest(root, set(names))
    prefix = key_prefix(arch, rust_version, scope, dockerfile_prefix_digest(root))
    print(f"key={prefix}{lock_digest[:16]}")
    print(f"restore-key={prefix}")
    print(f"scope={scope}")
    print(f"workspace-packages={' '.join(names)}")


if __name__ == "__main__":
    main()
