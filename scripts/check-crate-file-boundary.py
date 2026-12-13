"""Reject compiled units that read another workspace crate's files.

A crate's tests and modules may use another crate only through its
dependency on that crate, never by path. A path into a sibling crate is an
edge `check-dependency-boundary.py` cannot see: moving or renaming the file
breaks the other crate's build. Shared fixtures belong in `zinder-testkit`.

The check reads the dep-info (`.d`) files rustc writes for each compiled
unit. They list every source file the compiler opened: the crate's modules,
`#[path]` modules, and `include!`, `include_str!`, and `include_bytes!`
targets, with macros, escapes, and inline modules already resolved. Every
listed file inside another workspace member's directory is rejected. Files
outside every member, such as `docs/`, `deploy/`, and `clippy.toml`, belong
to the workspace and stay readable. Files under the target directory, such
as build script output, and files outside the workspace, such as registry
sources, are ignored.

Run it after building the units to check, for example after
`cargo nextest archive --workspace --all-features`. It covers only units
whose dep-info is current: a dep-info file older than a workspace file it
lists describes an earlier build, as Cargo itself would judge, and is
skipped. Files a test reads at run time are not in dep-info.
"""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys


def dependencies(dep_info):
    """The files a dep-info file lists, in the order rustc opened them.

    rustc writes the unit's rule first, then one empty rule per file, with
    spaces escaped. The empty rules give each path unambiguously.
    """
    paths, started = [], False
    for line in dep_info.read_text(encoding="utf-8", errors="surrogateescape").splitlines():
        if not line or line.startswith("#"):
            continue
        if not started:
            started = True
            continue
        if line.endswith(":") and not line.endswith("\\:"):
            paths.append(line[:-1].replace("\\ ", " "))
    return paths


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
        self.roots = {
            Path(target["src_path"]).resolve(): (package["name"], target["name"])
            for package in packages
            for target in package["targets"]
        }

    def owner(self, path):
        """The member whose directory holds `path`, the deepest one first."""
        owners = [name for name, directory in self.directories.items() if is_within(path, directory)]
        return max(owners, key=lambda name: len(self.directories[name].parts), default=None)

    def checked_path(self, listed):
        """`listed` as an absolute path, or None when the check ignores it."""
        path = Path(os.path.normpath(self.root / listed))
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
    """The workspace target a unit compiles: the first crate root it lists.

    rustc opens the crate root before any module or include, so a root that
    a unit includes from another crate comes later.
    """
    for path in paths:
        if path is not None and path in workspace.roots:
            return workspace.roots[path]
    return None


def is_current(dep_info, paths):
    built = dep_info.stat().st_mtime
    for path in paths:
        if path is None:
            continue
        try:
            if path.stat().st_mtime > built:
                return False
        except FileNotFoundError:
            return False
    return True


def check(workspace):
    errors, units = [], 0
    for dep_info in workspace.dep_info_files():
        paths = [workspace.checked_path(listed) for listed in dependencies(dep_info)]
        unit = unit_root(workspace, paths)
        if unit is None or not is_current(dep_info, paths):
            continue
        units += 1
        package, target = unit
        for path in dict.fromkeys(paths):
            owner = path and workspace.owner(path)
            if owner not in (None, package):
                relative = path.relative_to(workspace.root).as_posix()
                errors.append(f"{package} target {target} reads {relative}, a file of {owner}")
    if units == 0:
        directories = ", ".join(str(directory) for directory in sorted(workspace.build_directories))
        errors.append(f"no current dep-info for a workspace target under {directories}; build first")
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
