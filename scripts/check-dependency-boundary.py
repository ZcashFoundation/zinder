"""Reject dependency edges and source references that cross the plugin boundary.

Every workspace package has a tier. The rules run over normal and build
dependency edges, including optional and target-specific ones, and follow
them transitively through workspace packages. Dev-dependencies are exempt:
tests may reach anything.

1. A published crate depends only on published crates.
2. A core crate or core service never depends on a bundled integration.
3. A bundled integration depends only on published and core crates, on
   `zinder-query`'s serving API, and on its own product's crates.
4. Only the composition root `zinder` composes roles. Core crates and core
   services depend on no service and not on `zinder`, no package renames a
   dependency on a service or integration, and no package's production source names another
   role crate's `runtime` module, where its startup entry point lives, or
   aliases or glob-imports a role crate.
5. Tools may depend on anything, and nothing depends on a tool.

Each package's tier fixes the directories it may live in, and every role the
composition root starts belongs to a core-service or integration package.
"""

import argparse
import json
from pathlib import Path, PurePosixPath
import re
import subprocess
import sys

PUBLISHED = "published"
CORE = "core"
CORE_SERVICE = "core-service"
INTEGRATION = "integration"
COMPOSITION = "composition"
TOOL = "tool"

# The directories each tier may live in.
TIER_ROOTS = {
    PUBLISHED: ("crates",),
    CORE: ("crates",),
    CORE_SERVICE: ("services",),
    INTEGRATION: ("services",),
    COMPOSITION: ("services",),
    TOOL: ("tools",),
}

# Package name -> (tier, product). The product groups an integration's crates.
PACKAGES = {
    "zinder-client": (PUBLISHED, None),
    "zinder-core": (PUBLISHED, None),
    "zinder-proto": (PUBLISHED, None),
    "zinder-postgres": (CORE, None),
    "zinder-rocksdb-bulk-load": (CORE, None),
    "zinder-runtime": (CORE, None),
    "zinder-segment-store": (CORE, None),
    "zinder-segments": (CORE, None),
    "zinder-source": (CORE, None),
    "zinder-store": (CORE, None),
    "zinder-wallet-projection": (CORE, None),
    "zinder-wallet-rocksdb": (CORE, None),
    "zinder-ingest": (CORE_SERVICE, None),
    "zinder-projector": (CORE_SERVICE, None),
    "zinder-query": (CORE_SERVICE, None),
    "zinder-compat-cipherscan": (INTEGRATION, "cipherscan"),
    "zinder-compat-lightwalletd": (INTEGRATION, "lightwalletd"),
    "zinder-explorer": (INTEGRATION, "explorer"),
    "zinder-materialized-views": (INTEGRATION, "explorer"),
    "zinder-materializer": (INTEGRATION, "explorer"),
    "zinder": (COMPOSITION, None),
    "zinder-bench": (TOOL, None),
    "zinder-proto-codegen": (TOOL, None),
    # Fixtures that drive services' production code. Every consumer lists it
    # as a dev-dependency only, which rule 5 enforces.
    "zinder-testkit": (TOOL, None),
}

# Packages that sit outside their tier's directories until they move.
PATH_EXCEPTIONS = {
    # Tools that predate `tools/`.
    "zinder-bench": "services/zinder-bench",
    "zinder-testkit": "crates/zinder-testkit",
    # Explorer's view library, which predates a directory for integrations.
    "zinder-materialized-views": "crates/zinder-materialized-views",
}

# The serving API every integration may use (rule 3).
SERVING_API = "zinder-query"
COMPOSITION_ROOT = "zinder"
ROLE_ENTRY_POINT = re.compile(r"\b(zinder_[a-z0-9_]+)::runtime::run_process_from_args\b")
RUNTIME_REFERENCE = re.compile(r"\b(zinder_[a-z0-9_]+)\s*::\s*(?:\{[^;]*?\b)?runtime\b", re.S)
# An alias or glob import would let a later `runtime` path escape the scan.
CRATE_ALIAS = re.compile(
    r"\b(zinder_[a-z0-9_]+)(?:\s+as\b|\s*::\s*\{[^;]*?\bself\s+as\b)", re.S
)
CRATE_GLOB = re.compile(r"\b(zinder_[a-z0-9_]+)\s*::\s*(?:\{(?:[^;]*?[{,])?\s*)?\*", re.S)
SKIPPED_DIRECTORIES = {"target", ".git", ".tmp"}


class Workspace:
    """Workspace packages, their directories, and their normal and build edges."""

    def __init__(self, metadata):
        self.root = Path(metadata["workspace_root"])
        members = set(metadata["workspace_members"])
        packages = [package for package in metadata["packages"] if package["id"] in members]
        names = {package["name"] for package in packages}
        self.directories = {}
        self.edges = {}
        self.renamed = {}
        self.outside_paths = {}
        for package in packages:
            name = package["name"]
            manifest = Path(package["manifest_path"])
            self.directories[name] = manifest.parent
            production = [
                dependency
                for dependency in package["dependencies"]
                if dependency.get("kind") in (None, "build")
            ]
            self.edges[name] = sorted({
                dependency["name"] for dependency in production if dependency["name"] in names
            })
            self.renamed[name] = sorted({
                dependency["name"]
                for dependency in production
                if dependency.get("rename") and dependency["name"] in names
            })
            self.outside_paths[name] = sorted({
                dependency["name"]
                for dependency in production
                if dependency.get("path") and dependency["name"] not in names
            })

    def relative_directory(self, name):
        return PurePosixPath(self.directories[name].relative_to(self.root).as_posix())

    def closure(self, name):
        """Every workspace package `name` reaches over normal and build edges."""
        reached, pending = set(), list(self.edges[name])
        while pending:
            dependency = pending.pop()
            if dependency not in reached:
                reached.add(dependency)
                pending.extend(self.edges[dependency])
        return reached


def tier(name):
    return PACKAGES[name][0]


def product(name):
    return PACKAGES[name][1]


def role_crates(workspace):
    """Packages whose startup entry point the composition root calls."""
    crates = set()
    if COMPOSITION_ROOT not in workspace.directories:
        return crates
    source = workspace.directories[COMPOSITION_ROOT] / "src"
    for path in rust_files(source):
        for module in ROLE_ENTRY_POINT.findall(path.read_text(encoding="utf-8")):
            crates.add(module.replace("_", "-"))
    return crates


def rust_files(directory):
    for path in sorted(directory.rglob("*.rs")):
        if not SKIPPED_DIRECTORIES.intersection(path.relative_to(directory).parts):
            yield path


def is_test_source(path, package_directory):
    """Files compiled only for tests, which the production rules ignore."""
    relative = path.relative_to(package_directory)
    return (
        bool({"tests", "benches", "examples"}.intersection(relative.parts[:-1]))
        or path.stem == "tests"
        or path.stem.endswith("_tests")
    )


def check_classification(workspace, roles):
    """Every package has a tier whose directories hold it."""
    errors = []
    for name in sorted(workspace.directories):
        if name not in PACKAGES:
            errors.append(f"{name} has no tier in scripts/check-dependency-boundary.py")
            continue
        directory = workspace.relative_directory(name)
        expected = PATH_EXCEPTIONS.get(name)
        if expected is not None:
            if directory != PurePosixPath(expected):
                errors.append(f"{name} is at {directory}, expected {expected}")
        elif not directory.parts or directory.parts[0] not in TIER_ROOTS[tier(name)]:
            roots = ", ".join(f"{root}/" for root in TIER_ROOTS[tier(name)])
            errors.append(f"{name} is in tier {tier(name)} but sits at {directory}, outside {roots}")
        for dependency in workspace.outside_paths[name]:
            errors.append(f"{name} has a path dependency on {dependency} outside the workspace")
    for name in sorted(set(PACKAGES) - set(workspace.directories)):
        errors.append(f"{name} has a tier but is not a workspace package")
    for name in sorted(PACKAGES):
        if tier(name) == INTEGRATION and product(name) is None:
            errors.append(f"integration {name} names no product")
    for name in sorted(roles):
        if name not in PACKAGES or tier(name) not in (CORE_SERVICE, INTEGRATION):
            errors.append(f"role crate {name} must be a core-service or integration package")
    for name in sorted(PACKAGES):
        if tier(name) == CORE_SERVICE and name not in roles:
            errors.append(f"{COMPOSITION_ROOT} does not start core service {name} as a role")
    return errors


def check_edges(workspace, roles):
    errors = []
    published = {name for name in PACKAGES if tier(name) == PUBLISHED}
    integrations = {name for name in PACKAGES if tier(name) == INTEGRATION}
    tools = {name for name in PACKAGES if tier(name) == TOOL}
    services = roles | {COMPOSITION_ROOT} | {
        name for name in PACKAGES if tier(name) == CORE_SERVICE
    }

    def report(rule, name, reached):
        for dependency in sorted(reached):
            errors.append(f"rule {rule}: {name} -> {dependency}")

    for name in sorted(workspace.edges):
        report(5, name, set(workspace.edges[name]) & tools)
        for dependency in workspace.renamed[name]:
            if dependency in services | integrations:
                errors.append(f"rule 4: {name} renames its dependency on {dependency}")
        if tier(name) in (TOOL, COMPOSITION):
            continue
        reached = workspace.closure(name)
        if tier(name) == PUBLISHED:
            report(1, name, reached - published)
        if tier(name) in (PUBLISHED, CORE, CORE_SERVICE):
            report(2, name, reached & integrations)
            report(4, name, reached & (services - integrations))
        if tier(name) == INTEGRATION:
            own = {other for other in integrations if product(other) == product(name)}
            report(3, name, reached & ((integrations | services) - own - {SERVING_API}))
    return errors


def check_runtime_references(workspace, roles):
    """Rule 4: only the composition root names another role's runtime module.

    Tools are exempt, as they are from the dependency rules.
    """
    errors = []
    for name in sorted(workspace.directories):
        if name == COMPOSITION_ROOT or tier(name) == TOOL:
            continue
        own_module = name.replace("-", "_")
        directory = workspace.directories[name]
        for path in rust_files(directory):
            if is_test_source(path, directory):
                continue
            text = path.read_text(encoding="utf-8")
            relative = path.relative_to(workspace.root)
            for pattern, finding in (
                (RUNTIME_REFERENCE, "names {}::runtime"),
                (CRATE_ALIAS, "aliases {}"),
                (CRATE_GLOB, "glob-imports {}"),
            ):
                for module in pattern.findall(text):
                    if module != own_module and module.replace("_", "-") in roles:
                        errors.append(f"rule 4: {relative} {finding.format(module)}")
    return errors


def check(metadata):
    workspace = Workspace(metadata)
    roles = role_crates(workspace)
    errors = check_classification(workspace, roles)
    if errors:
        return errors
    return (
        check_edges(workspace, roles)
        + check_runtime_references(workspace, roles)
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--metadata",
        type=Path,
        help="`cargo metadata --no-deps` output to check instead of the workspace's",
    )
    arguments = parser.parse_args()
    if arguments.metadata is None:
        root = Path(__file__).resolve().parent.parent
        raw = subprocess.check_output([
            "cargo", "metadata", "--format-version", "1", "--no-deps",
            "--manifest-path", str(root / "Cargo.toml"),
        ])
    else:
        raw = arguments.metadata.read_bytes()
    errors = check(json.loads(raw))
    for error in errors:
        print(f"dependency boundary rejected: {error}", file=sys.stderr)
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
