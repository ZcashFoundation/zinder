"""Reject Rust files that include or read another workspace crate's files.

A crate's tests and modules may use another crate only through its
dependency on that crate, never by path. A path into a sibling crate is an
edge `check-dependency-boundary.py` cannot see: moving or renaming the file
breaks the other crate's build. Shared fixtures belong in `zinder-testkit`.

The check scans every `.rs` file of every workspace member, comments
excluded, and resolves each path it names against the file's directory, the
crate directory, and the workspace root:

1. `#[path = "..."]`, `include!`, `include_str!`, and `include_bytes!`,
   including the `concat!(env!("CARGO_MANIFEST_DIR"), "/...")` form, must
   not resolve into another member or above the workspace root.
2. Any other string literal that names a path inside another member, such
   as `"../../zinder-ingest/tests/fixtures/block.json"` joined to
   `CARGO_MANIFEST_DIR`, is rejected unless its file is a workspace policy
   scanner listed in `WORKSPACE_SCANNERS`.

Paths assembled from several literals or at run time are not resolved. A
string with one leading slash counts as relative to the crate directory,
which assumes no member is nested inside another.

Files outside every member, such as `docs/`, `deploy/`, `scripts/`, and the
root manifests, belong to the workspace and stay readable.
"""

import argparse
import json
from pathlib import Path
import posixpath
import re
import subprocess
import sys

# Files whose purpose is to inspect other crates' sources. Each may name
# paths inside any member; every entry must still do so.
WORKSPACE_SCANNERS = {
    # Wire-boundary helpers and their allow-lists, across every crate.
    "crates/zinder-core/tests/integration/wire_invariants.rs",
    # Block and transaction decoding outside `zinder-source::decode`.
    "crates/zinder-source/tests/integration/decoder_containment.rs",
    # HTTP clients built outside the shared transport modules.
    "crates/zinder-source/tests/integration/transport_invariants.rs",
    # The protobuf code generator reads `zinder-proto`'s schemas.
    "tools/zinder-proto-codegen/src/main.rs",
}

# An unfinished include macro call, optionally through
# `concat!(env!("CARGO_MANIFEST_DIR"), ...)`, which makes the path
# relative to the crate directory.
INCLUDE_MACRO = re.compile(
    r"\b(?:include|include_str|include_bytes)!\s*[(\[{]\s*"
    r"(?:concat!\s*[(\[{]\s*"
    r"(?P<manifest>env!\s*[(\[{]\s*\"CARGO_MANIFEST_DIR\"\s*[)\]}]\s*,\s*)?)?$"
)
PATH_ATTRIBUTE = re.compile(r"#\s*\[\s*(?:cfg_attr\s*\([^\]]*,\s*)?path\s*=\s*$")
# An include macro call or `cfg_attr` attribute still open at the end of a
# line, so the next line's literal keeps it as its prefix.
OPEN_INCLUDE = re.compile(
    r"(?:\b(?:include|include_str|include_bytes)!\s*[(\[{][^;]*|#\s*\[\s*cfg_attr\s*\([^\]]*)$"
)


# The tokens that start a comment, string, or character literal, and newlines.
TOKEN = re.compile(
    r"""//[^\n]*|/\*|(?<!\w)[bc]?r(?P<hashes>#*)"|(?<!\w)[bc]?"|\n"""
    r"""|'(?:\\(?:u\{[0-9a-fA-F]+\}|x[0-9a-fA-F]{2}|.)|[^\\'\n])'"""
)
STRING_BODY = re.compile(r'(?:[^"\\]|\\.)*', re.DOTALL)
BLOCK_COMMENT_EDGE = re.compile(r"/\*|\*/")


def rust_string_literals(text):
    """Yield (line, literal, prefix) for every string literal outside comments.

    `prefix` is the code before the literal, comments removed, since the last
    line that does not open an include macro or path attribute, so a literal
    rustfmt moved to the line after `include_str!(` still carries it.
    """
    position, line, line_start = 0, 1, 0
    comments = []

    def code(end):
        pieces, start = [], line_start
        for comment_start, comment_end in comments:
            pieces.append(text[start:comment_start])
            start = comment_end
        pieces.append(text[start:end])
        return " ".join(pieces)

    while (token := TOKEN.search(text, position)) is not None:
        kind, position = token.group(), token.end()
        if kind == "\n":
            line += 1
            if not OPEN_INCLUDE.search(code(token.start()).rstrip()):
                line_start, comments = position, []
        elif kind == "/*":
            depth = 1
            while depth and (edge := BLOCK_COMMENT_EDGE.search(text, position)) is not None:
                line += text.count("\n", position, edge.end())
                depth += 1 if edge.group() == "/*" else -1
                position = edge.end()
            if depth:
                return
            comments.append((token.start(), position))
        elif kind.startswith("//"):
            comments.append((token.start(), position))
        elif kind.startswith("'"):
            continue
        else:
            if token.group("hashes") is not None:
                closing = '"' + token.group("hashes")
                end = text.find(closing, position)
                end, after = (len(text), len(text)) if end == -1 else (end, end + len(closing))
            else:
                end = STRING_BODY.match(text, position).end()
                after = end + 1
            literal = text[position:end]
            yield line, literal, code(token.start())
            line += literal.count("\n")
            position = after


def compile_time_include(prefix):
    """`"file"` or `"crate"` for the directory an include resolves against,
    or None when `prefix` does not open an include."""
    stripped = prefix.rstrip()
    include = INCLUDE_MACRO.search(stripped)
    if include:
        return "crate" if include.group("manifest") else "file"
    return "file" if PATH_ATTRIBUTE.search(stripped) else None


class Workspace:
    def __init__(self, root, members):
        self.root = Path(root).resolve()
        self.members = {
            name: Path(directory).resolve().relative_to(self.root).as_posix()
            for name, directory in members.items()
        }

    def owner(self, relative):
        """The member whose directory holds `relative`, the deepest one first."""
        best = None
        for name, directory in self.members.items():
            if relative == directory or relative.startswith(f"{directory}/"):
                if best is None or len(directory) > len(self.members[best]):
                    best = name
        return best

    def rust_files(self):
        for name, directory in sorted(self.members.items()):
            base = self.root / directory
            for path in sorted(base.rglob("*.rs")):
                relative = path.relative_to(self.root).as_posix()
                if "/target/" in f"/{relative}" or self.owner(relative) != name:
                    continue
                yield name, relative


def resolve(base, literal):
    """`literal` joined to the workspace-relative `base`, or None above the root."""
    joined = posixpath.normpath(posixpath.join(base, literal))
    if joined == ".." or joined.startswith("../"):
        return None
    return joined


def looks_like_path(literal):
    return (
        "/" in literal
        and "\n" not in literal
        and not literal.startswith(("http:", "https:"))
        and not any(char in literal for char in "{} \t")
    )


def check(workspace):
    errors = []
    scanners_seen = set()
    for name, relative in workspace.rust_files():
        crate = workspace.members[name]
        directory = posixpath.dirname(relative)
        text = (workspace.root / relative).read_text(encoding="utf-8")
        for line, literal, prefix in rust_string_literals(text):
            location = f"{relative}:{line}"
            include = compile_time_include(prefix)
            if not include and not looks_like_path(literal):
                continue
            if include == "crate":
                target = resolve(crate, literal.lstrip("/"))
            elif include == "file":
                # A leading slash makes the path absolute.
                target = None if literal.startswith("/") else resolve(directory, literal)
            if include:
                owner = workspace.owner(target) if target else None
                if target is None or owner not in (None, name):
                    errors.append(f"{location} includes {literal}, outside {crate}")
                continue
            # A leading slash continues `CARGO_MANIFEST_DIR`; any other path
            # may be relative to the file, the crate, or the workspace root.
            if literal.startswith("/"):
                candidates = ((crate, literal.lstrip("/")),)
            else:
                candidates = ((base, literal) for base in dict.fromkeys((directory, crate, "")))
            for base, path in candidates:
                target = resolve(base, path)
                owner = target and workspace.owner(target)
                if owner is None or owner == name:
                    continue
                if relative in WORKSPACE_SCANNERS:
                    scanners_seen.add(relative)
                else:
                    errors.append(
                        f"{location} names {literal}, a path inside {workspace.members[owner]}"
                    )
                break
    for scanner in sorted(WORKSPACE_SCANNERS - scanners_seen):
        errors.append(f"{scanner} is listed in WORKSPACE_SCANNERS but names no other crate's path")
    return errors


def workspace_members(root):
    raw = subprocess.check_output([
        "cargo", "metadata", "--format-version", "1", "--no-deps",
        "--manifest-path", str(root / "Cargo.toml"),
    ])
    metadata = json.loads(raw)
    members = set(metadata["workspace_members"])
    return {
        package["name"]: Path(package["manifest_path"]).parent
        for package in metadata["packages"]
        if package["id"] in members
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--root",
        type=Path,
        default=Path(__file__).resolve().parent.parent,
        help="workspace root to check (default: this repository)",
    )
    arguments = parser.parse_args()
    root = arguments.root.resolve()
    errors = check(Workspace(root, workspace_members(root)))
    for error in errors:
        print(f"crate file boundary rejected: {error}", file=sys.stderr)
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
