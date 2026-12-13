"""Reject compiled units that read another workspace crate's files.

A crate's tests and modules may use another crate only through its
dependency on that crate, never by path. A path into a sibling crate is an
edge `check-dependency-boundary.py` cannot see: moving or renaming the file
breaks the other crate's build. Shared fixtures belong in `zinder-testkit`.

The check runs `cargo check --workspace --all-targets --all-features` with
JSON messages, the same build as the CI `lint` job's check step, so after
that step every unit is fresh and nothing recompiles. Cargo reports each
compiled unit with its target and whether it compiled under `cfg(test)`.
Beside each unit's artifact, rustc writes a dep-info (`.d`) file listing
every source file the compiler opened: the crate's modules, `#[path]`
modules, and `include!`, `include_str!`, and `include_bytes!` targets, with
macros, escapes, and inline modules already resolved.

Paths are compared after resolving symbolic links. Every listed file inside
another workspace member's directory is rejected, as is a target whose root
file belongs to another member. Files outside every member, such as
`docs/`, `deploy/`, and `clippy.toml`, belong to the workspace and stay
readable. Files under the target directory, such as build script output,
and files outside the workspace, such as registry sources, are ignored.

The check fails closed. Every workspace target must be compiled each way
that command compiles it, normally and under `cfg(test)` for a target with
tests, since each compilation can open different files, and every unit's
dep-info file must exist. Files a test reads at run time are not in
dep-info and are not checked.
"""

import argparse
import json
from pathlib import Path
import subprocess
import sys

BUILD = ["--workspace", "--all-targets", "--all-features"]
NORMAL, TEST = "normal", "test"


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


def compilations(target):
    """How `cargo check --all-targets` compiles `target`."""
    kinds = set(target["kind"])
    if kinds & {"test", "bench"}:
        return {TEST}
    if "custom-build" in kinds:
        return {NORMAL}
    return {NORMAL, TEST} if target["test"] else {NORMAL}


def dep_info_file(artifact):
    """The dep-info rustc wrote beside `artifact`, or None.

    rustc names it after the artifact without its `lib` prefix and extension:
    `libname-hash.rmeta` has `name-hash.d`, and a build script executable
    `build_script_build` has `build_script_build.d`.
    """
    artifact = Path(artifact)
    for stem in dict.fromkeys((artifact.stem.removeprefix("lib"), artifact.stem)):
        candidate = artifact.with_name(f"{stem}.d")
        if candidate.is_file():
            return candidate
    return None


def describe(target):
    """`target` as its kind and name, such as `bin target zinder`."""
    return f"{','.join(target['kind'])} target {target['name']}"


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
        self.names = {package["id"]: package["name"] for package in packages}
        self.directories = {
            package["name"]: Path(package["manifest_path"]).resolve().parent
            for package in packages
        }
        # Every (package id, target kind, target, compilation) the build must
        # report. A package's lib and bin may share a name, so the kind is
        # part of the key.
        self.needed = set()
        self.errors = []
        for package in packages:
            for target in package["targets"]:
                root = Path(target["src_path"]).resolve()
                owner = self.owner(root)
                if owner not in (None, package["name"]):
                    self.errors.append(
                        f"{package['name']} {describe(target)} compiles "
                        f"{self.relative(root)}, a file of {owner}"
                    )
                    continue
                for kind in compilations(target):
                    self.needed.add((package["id"], describe(target), kind))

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


def check(workspace, artifacts):
    """Errors for the `compiler-artifact` messages Cargo reported."""
    errors, built = list(workspace.errors), set()
    for artifact in artifacts:
        package_id = artifact["package_id"]
        if package_id not in workspace.names:
            continue
        package, target = workspace.names[package_id], describe(artifact["target"])
        kind = TEST if artifact["profile"]["test"] else NORMAL
        built.add((package_id, target, kind))
        dep_info = next(filter(None, map(dep_info_file, artifact["filenames"])), None)
        if dep_info is None:
            errors.append(f"{package} {target} has no dep-info beside its {kind} artifact")
            continue
        for listed in dict.fromkeys(dependencies(dep_info)):
            path = workspace.checked_path(listed)
            owner = path and workspace.owner(path)
            if owner not in (None, package):
                errors.append(
                    f"{package} {target} reads {workspace.relative(path)}, a file of {owner}"
                )
    for package_id, target, kind in workspace.needed - built:
        errors.append(
            f"{workspace.names[package_id]} {target} was not compiled for its {kind} "
            f"compilation; the check needs `cargo check {' '.join(BUILD)}`"
        )
    return sorted(set(errors))


def cargo(manifest_path, *arguments):
    return subprocess.run(
        ["cargo", *arguments, "--manifest-path", str(manifest_path)],
        stdout=subprocess.PIPE, check=True, text=True,
    ).stdout


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--manifest-path",
        type=Path,
        default=Path(__file__).resolve().parent.parent / "Cargo.toml",
        help="workspace manifest to check (default: this repository's)",
    )
    parser.add_argument(
        "build", nargs="*", default=BUILD,
        help=f"cargo check selection, after `--` (default: {' '.join(BUILD)})",
    )
    arguments = parser.parse_args()
    metadata = json.loads(cargo(arguments.manifest_path, "metadata", "--format-version", "1", "--no-deps"))
    try:
        messages = cargo(
            arguments.manifest_path, "check", "--message-format=json-render-diagnostics",
            *arguments.build,
        )
    except subprocess.CalledProcessError as error:
        print(f"crate file boundary: cargo check failed with exit code {error.returncode}", file=sys.stderr)
        return 1
    artifacts = [
        message for message in map(json.loads, messages.splitlines())
        if message.get("reason") == "compiler-artifact"
    ]
    errors = check(Workspace(metadata), artifacts)
    for error in errors:
        print(f"crate file boundary rejected: {error}", file=sys.stderr)
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
