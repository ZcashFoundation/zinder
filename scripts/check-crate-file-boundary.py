"""Reject compiled units that read another workspace crate's files.

A crate's tests and modules may use another crate only through its
dependency on that crate, never by path. A path into a sibling crate is an
edge `check-dependency-boundary.py` cannot see: moving or renaming the file
breaks the other crate's build. Shared fixtures belong in `zinder-testkit`.

The check reads the dep-info (`.d`) files rustc writes for each compiled
unit. They list every source file the compiler opened: the crate's modules,
`#[path]` modules, and `include!`, `include_str!`, and `include_bytes!`
targets, with macros, escapes, and inline modules already resolved. Paths
are compared after resolving symbolic links. Every listed file inside
another workspace member's directory is rejected, as is a target whose root
file belongs to another member. Files outside every member, such as
`docs/`, `deploy/`, and `clippy.toml`, belong to the workspace and stay
readable. Files under the target directory, such as build script output,
and files outside the workspace, such as registry sources, are ignored.

Run it after `cargo check --workspace --all-targets --all-features`. Every
workspace target must have current dep-info for each way that command
compiles it: normally, and with `cfg(test)` for a target with tests, since
each compilation can open different files. Cargo's fingerprint directory
beside the dep-info names the compilation; dep-info without one never
counts, so a change to Cargo's build directory layout fails the check
instead of passing it. A dep-info file older than a workspace file it lists
describes an earlier build, as Cargo itself would judge, and does not count.
Files a test reads at run time are not in dep-info and are not checked.
"""

import argparse
import json
from pathlib import Path
import subprocess
import sys


def dependencies(dep_info):
    """The files a dep-info file lists, in the order rustc opened them.

    rustc writes one rule per output, then one empty rule per file. Only an
    empty rule ends in a colon with no `: ` separator, since rustc escapes
    the spaces in file names.
    """
    paths = []
    for line in dep_info.read_text(encoding="utf-8", errors="surrogateescape").splitlines():
        if line.endswith(":") and ": " not in line and not line.startswith("#"):
            paths.append(line[:-1].replace("\\ ", " "))
    return paths


NORMAL, TEST = "normal", "test"


def compilations(target):
    """How `cargo check --all-targets` compiles `target`."""
    kinds = set(target["kind"])
    if kinds & {"test", "bench"}:
        return {TEST}
    if "custom-build" in kinds:
        return {NORMAL}
    return {NORMAL, TEST} if target["test"] else {NORMAL}


def fingerprint_directories(dep_info):
    """The fingerprint directories that may describe the unit of `dep_info`.

    Cargo's build directory layout keeps it at `<package>/<hash>/fingerprint`
    beside the unit's `out` directory. The older layout writes
    `deps/<name>-<hash>.d` and keeps it at `.fingerprint/<package>-<hash>`.
    """
    yield dep_info.parent.parent / "fingerprint"
    if dep_info.parent.name == "deps" and "-" in dep_info.stem:
        unit_hash = dep_info.stem.rsplit("-", 1)[1]
        fingerprints = dep_info.parent.parent / ".fingerprint"
        if fingerprints.is_dir():
            yield from fingerprints.glob(f"*-{unit_hash}")


def compilation(dep_info):
    """The compilation that wrote `dep_info`, or None when Cargo did not say.

    Cargo prefixes the fingerprint of a `cfg(test)` compilation with `test-`.
    """
    names = [
        path.name
        for fingerprint in fingerprint_directories(dep_info)
        if fingerprint.is_dir()
        for path in fingerprint.iterdir()
        if path.is_file() and path.suffix != ".json"
        and not path.name.startswith(("dep-", "output-", "invoked."))
    ]
    if not names:
        return None
    return TEST if any(name.startswith("test-") for name in names) else NORMAL


def is_within(path, directory):
    return path == directory or directory in path.parents


class Workspace:
    def __init__(self, metadata):
        self.root = Path(metadata["workspace_root"]).resolve()
        self.build_directories = {
            Path(metadata[key]).resolve()
            for key in ("target_directory", "build_directory")
            if metadata.get(key)
        }
        members = set(metadata["workspace_members"])
        packages = [package for package in metadata["packages"] if package["id"] in members]
        self.directories = {
            package["name"]: Path(package["manifest_path"]).resolve().parent
            for package in packages
        }
        # Each target root, keyed by its file, with the targets compiling it
        # and the compilations each one needs.
        self.targets = {}
        self.errors = []
        for package in packages:
            for target in package["targets"]:
                root = Path(target["src_path"]).resolve()
                owner = self.owner(root)
                if owner not in (None, package["name"]):
                    self.errors.append(
                        f"{package['name']} target {target['name']} compiles "
                        f"{self.relative(root)}, a file of {owner}"
                    )
                    continue
                entry = self.targets.setdefault(root, (package["name"], [], {}))
                entry[1].append(target["name"])
                for kind in compilations(target):
                    entry[2].setdefault(kind, target["name"])

    def owner(self, path):
        """The member whose directory holds `path`, the deepest one first."""
        owners = [name for name, directory in self.directories.items() if is_within(path, directory)]
        return max(owners, key=lambda name: len(self.directories[name].parts), default=None)

    def relative(self, path):
        return path.relative_to(self.root).as_posix() if is_within(path, self.root) else str(path)

    def checked_path(self, listed):
        """`listed` as a resolved path, or None when the check ignores it."""
        path = (self.root / listed).resolve()
        if not is_within(path, self.root):
            return None
        if any(is_within(path, directory) for directory in self.build_directories):
            return None
        return path

    def dep_info_files(self):
        for directory in sorted(self.build_directories):
            if directory.is_dir():
                yield from sorted(directory.rglob("*.d"))


def unit_root(workspace, paths):
    """The target root a unit compiles: the first one it lists.

    rustc opens the crate root before any module or include, so a root that
    a unit includes from another crate comes later.
    """
    return next((path for path in paths if path in workspace.targets), None)


def is_current(dep_info, paths):
    built = dep_info.stat().st_mtime_ns
    for path in paths:
        if path is None:
            continue
        try:
            if path.stat().st_mtime_ns > built:
                return False
        except FileNotFoundError:
            return False
    return True


def check(workspace):
    errors, covered = list(workspace.errors), set()
    for dep_info in workspace.dep_info_files():
        paths = [workspace.checked_path(listed) for listed in dependencies(dep_info)]
        root = unit_root(workspace, paths)
        if root is None or not is_current(dep_info, paths):
            continue
        covered.add((root, compilation(dep_info)))
        package, targets, _ = workspace.targets[root]
        for path in dict.fromkeys(paths):
            owner = path and workspace.owner(path)
            if owner not in (None, package):
                errors.append(
                    f"{package} target {targets[0]} reads {workspace.relative(path)}, "
                    f"a file of {owner}"
                )
    for root, (package, _, needed) in workspace.targets.items():
        for kind, target in needed.items():
            if (root, kind) not in covered:
                errors.append(
                    f"{package} target {target} has no current dep-info for its {kind} "
                    "compilation; run `cargo check --workspace --all-targets --all-features` first"
                )
    return sorted(set(errors))


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--manifest-path",
        type=Path,
        default=Path(__file__).resolve().parent.parent / "Cargo.toml",
        help="workspace manifest to check (default: this repository's)",
    )
    arguments = parser.parse_args()
    metadata = json.loads(subprocess.check_output([
        "cargo", "metadata", "--format-version", "1", "--no-deps",
        "--manifest-path", str(arguments.manifest_path),
    ]))
    errors = check(Workspace(metadata))
    for error in errors:
        print(f"crate file boundary rejected: {error}", file=sys.stderr)
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
