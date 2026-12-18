"""Reject dependency edges that cross the plugin boundary.

Every workspace package has a tier. The rules run over normal and build
dependency edges, including optional and target-specific ones, and follow
them transitively through workspace packages. Dev-dependencies are exempt:
tests may reach anything.

1. A published crate depends only on published crates.
2. A core crate or core service never depends on a bundled integration.
3. A bundled integration depends only on published and core crates, on
   `zinder-query`'s serving API, and on its own product's crates.
4. Only the composition root `zinder` composes roles: no other package
   except a tool depends on a core service or on `zinder`, apart from an
   integration's use of `zinder-query`'s serving API.
5. A tool may depend on any package, and no package depends on a tool.

Each package's tier fixes the directories it may live in, and every role
crate is a core service under `services/` or an integration under `plugins/`
(or listed in `PATH_EXCEPTIONS`).

A path dependency must resolve to the workspace package of that name, so
no edge leads through a crate outside the workspace.

This check reads only the dependency graph. It does not restrict which
package calls a role's startup entry point: integrations may depend on
`zinder-query`, which exposes one. Making role startup crate-private (plan
decision D5, a later change) closes that gap.
"""

import argparse
import json
from pathlib import Path, PurePosixPath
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
    INTEGRATION: ("plugins",),
    COMPOSITION: ("services",),
    TOOL: ("tools",),
}

# Package name -> (tier, product). The product groups an integration's crates.
PACKAGES = {
    "zinder-client": (PUBLISHED, None),
    "zinder-core": (PUBLISHED, None),
    "zinder-proto": (PUBLISHED, None),
    "zinder-canonical-facts": (CORE, None),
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
    "zinder-wallet-projector": (CORE_SERVICE, None),
    "zinder-query": (CORE_SERVICE, None),
    "zinder-cipherscan": (INTEGRATION, "cipherscan"),
    "zinder-lightwalletd": (INTEGRATION, "lightwalletd"),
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

# The crates whose roles `zinder` starts, one per role.
ROLE_CRATES = {
    "zinder-cipherscan",
    "zinder-lightwalletd",
    "zinder-explorer",
    "zinder-ingest",
    "zinder-materializer",
    "zinder-wallet-projector",
    "zinder-query",
}

# Packages that sit outside their tier's directories until they move.
PATH_EXCEPTIONS = {
    # Tools that predate `tools/`.
    "zinder-testkit": "crates/zinder-testkit",
    # Explorer crates whose moves into `plugins/` are deferred.
    "zinder-explorer": "services/zinder-explorer",
    "zinder-materialized-views": "crates/zinder-materialized-views",
    "zinder-materializer": "services/zinder-materializer",
}

# The serving API every integration may use (rules 3 and 4).
SERVING_API = "zinder-query"
COMPOSITION_ROOT = "zinder"


class Workspace:
    """Workspace packages, their directories, and their normal and build edges."""

    def __init__(self, metadata):
        self.root = Path(metadata["workspace_root"])
        members = set(metadata["workspace_members"])
        packages = [package for package in metadata["packages"] if package["id"] in members]
        self.directories = {
            package["name"]: Path(package["manifest_path"]).parent for package in packages
        }
        self.edges = {}
        self.outside_paths = {}
        for package in packages:
            name = package["name"]
            production = [
                dependency
                for dependency in package["dependencies"]
                if dependency.get("kind") in (None, "build")
            ]
            self.edges[name] = sorted({
                dependency["name"]
                for dependency in production
                if dependency["name"] in self.directories
            })
            self.outside_paths[name] = sorted({
                dependency["name"]
                for dependency in production
                if dependency.get("path") and not self.is_member_path(dependency)
            })

    def is_member_path(self, dependency):
        directory = self.directories.get(dependency["name"])
        return directory is not None and Path(dependency["path"]).resolve() == directory.resolve()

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


def check_classification(workspace):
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
    for name in sorted(set(PATH_EXCEPTIONS) - set(PACKAGES)):
        errors.append(f"{name} has a path exception but no tier")
    for name in sorted(PACKAGES):
        if tier(name) == INTEGRATION and product(name) is None:
            errors.append(f"integration {name} names no product")
        if tier(name) == CORE_SERVICE and name not in ROLE_CRATES:
            errors.append(f"core service {name} is not a role crate")
    for name in sorted(ROLE_CRATES):
        if name not in PACKAGES or tier(name) not in (CORE_SERVICE, INTEGRATION):
            errors.append(f"role crate {name} must be a core-service or integration package")
        elif name in workspace.directories and name not in PATH_EXCEPTIONS:
            allowed_roots = TIER_ROOTS[tier(name)]
            if workspace.relative_directory(name).parts[:1] not in tuple(
                (root,) for root in allowed_roots
            ):
                roots = ", ".join(f"{root}/" for root in allowed_roots)
                errors.append(f"role crate {name} must live under {roots}")
    return errors


def check_edges(workspace):
    errors = []
    published = {name for name in PACKAGES if tier(name) == PUBLISHED}
    integrations = {name for name in PACKAGES if tier(name) == INTEGRATION}
    tools = {name for name in PACKAGES if tier(name) == TOOL}
    core_services = {name for name in PACKAGES if tier(name) == CORE_SERVICE}
    services = ROLE_CRATES | core_services | {COMPOSITION_ROOT}

    def report(rule, name, reached):
        for dependency in sorted(reached):
            errors.append(f"rule {rule}: {name} -> {dependency}")

    for name in sorted(workspace.edges):
        report(5, name, set(workspace.edges[name]) & tools)
        if tier(name) in (TOOL, COMPOSITION):
            continue
        reached = workspace.closure(name)
        if tier(name) == PUBLISHED:
            report(1, name, reached - published)
        if tier(name) in (PUBLISHED, CORE, CORE_SERVICE):
            report(2, name, reached & integrations)
            report(4, name, reached & (core_services | {COMPOSITION_ROOT}))
        if tier(name) == INTEGRATION:
            own = {other for other in integrations if product(other) == product(name)}
            report(3, name, reached & ((integrations | services) - own - {SERVING_API}))
    return errors


def check(metadata):
    workspace = Workspace(metadata)
    errors = check_classification(workspace)
    if errors:
        return errors
    return check_edges(workspace)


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
