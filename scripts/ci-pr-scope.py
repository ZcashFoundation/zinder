"""Select jobs for ci-pr from the PR test merge or a verified main push.

Every changed file selects the job families that read it, and the output is
the union. Documentation selects nothing unless a check outside the docs-site
workflow names it. A diff the script cannot read completely selects broad
coverage.
"""

from fnmatch import fnmatchcase
import os
from pathlib import Path
import posixpath
import re
import subprocess
import sys
import tomllib

JOBS = ("rust", "packaging", "nodes", "darkside", "cpu", "policy")

# Every build reads these. The selector and the workflow it drives are here
# too, so a change to either runs the broad path.
BUILD = (
    "Cargo.toml", "Cargo.lock", "rust-toolchain.toml", ".cargo/**",
    ".github/actions/setup-rust/**", ".github/workflows/ci-pr.yml",
    "scripts/ci-pr-scope.py", "scripts/test-ci-pr-scope.py",
)
RUNTIME_SMOKE = (
    "deploy/profiles/*/zinder.env", "deploy/personal/compose.yaml",
    "deploy/control-mounts.yml",
    "deploy/zebra/regtest.toml", "scripts/test-personal-compose.sh",
)
# Nightly builds cover ordinary Rust edits on all four platforms.
PACKAGING = (
    *RUNTIME_SMOKE,
    "tools/**", "LICENSE", ".dockerignore", "deploy/Dockerfile",
    "deploy/release-images.json", "deploy/systemd/native/**",
    ".github/actions/buildkit-cargo-cache/**", ".github/actions/build-macos-release-binary/**",
    ".github/workflows/binary-archives.yml", ".github/workflows/release.yml",
    "scripts/build-release-binary-archive.sh", "scripts/release-binary-platform.sh",
    "scripts/check-release-binary-archive.sh", "scripts/test-release-binary-archive.sh",
    "scripts/release-binary-version.sh", "scripts/test-release-binary-version.sh",
    "scripts/*release-sbom.sh", "scripts/test-runtime-images.sh",
)
PACKAGED_SOURCE = re.compile(
    r"(crates|services|plugins|tools)/[^/]+/(Cargo\.toml|build\.rs|generated/.+\.rs)"
    r"|(crates|services|plugins|tools)/.+\.(c|cc|cpp|h|hpp|s|S|asm)"
)
TARGET_SPECIFIC = re.compile(
    r"\btarget_(arch|os|env|family|feature|vendor|pointer_width|endian|abi|has_atomic)\b"
    r"|\bcfg(?:_attr|!)?\s*\([^\];{}]*\b(?:unix|windows)\b"
    r"|\b(?:rustix|libc|winapi|windows_sys|os|arch)\s*::"
    r'|\basm!|\bextern\s+"C"|#\[link\b'
)
GATED_MODULE = re.compile(r"(#\s*\[\s*cfg(?:_attr)?\b[^;{}]*?)\bmod\s+(\w+)\s*[;{]")
INNER_CFG = re.compile(r"#!\s*\[\s*cfg(?:_attr)?\b[^\]]*\]")
NODES = (
    "crates/**", "services/**", "plugins/**", ".config/nextest.toml", "deploy/systemd/**",
    "deploy/zakura/**", "deploy/zebra/**",
    ".github/workflows/live-tests.yml", ".github/workflows/parity-compat.yml",
    ".github/actions/extract-nextest/**",
    "scripts/build-release-binary-archive.sh", "scripts/release-binary-platform.sh",
    "scripts/test-native-systemd-regtest.sh", "scripts/mine-live-regtest.sh",
    "scripts/test-light-wallet-qualification.sh", "scripts/generate-live-indexer-tls.sh",
    "scripts/validate-cbb-interop-report.sh", "scripts/install-ci-tool.sh",
    ".github/ci-tools.lock", "scripts/check-release-qualification.py",
    "scripts/load-nu8-regtest-chain.sh", "scripts/verify-nu8-regtest.sh",
    "scripts/start-parity-zinder.sh", "test-vectors/**",
)
DARKSIDE = (
    "Cargo.lock", "rust-toolchain.toml", ".cargo/**", "crates/zinder-proto/**",
    "crates/zinder-testkit/src/grpc_web.rs", "services/zinder/src/darkside/**",
    "services/zinder/src/cli.rs", "services/zinder/tests/integration/darkside.rs",
    ".github/actions/setup-rust/**", ".github/workflows/darkside-macos.yml",
    ".github/workflows/ci-pr.yml", "scripts/ci-pr-scope.py", "scripts/test-ci-pr-scope.py",
)
# The Pasta and LtHash16 parity jobs test these crates' libraries.
CPU_ROOTS = ("zinder-runtime", "zinder-wallet-projection")
CPU = ("scripts/test-lthash16-backends.sh",)
RUST_SOURCE = ("crates/**", "services/**", "plugins/**", "tools/**")
POLICY_ONLY = (
    ".github/workflows/ci-pr-edits.yml", ".github/actions/read-pr-declaration/**",
    ".github/pull_request_template.md", "scripts/wallet-clients/*.py",
    "scripts/test-changelog.sh", "scripts/test-check-public-api.sh",
    "scripts/test-release-tag.sh", "scripts/test-release-qualification.py",
    "scripts/test-deployment-admission.sh", "scripts/validate-deployment-admission.sh",
    "scripts/test-metric-names.py", "scripts/test-observability-rules.py", "scripts/test-mutations.sh",
    "scripts/test-buildkit-cargo-cache-key.sh",
)

# The docs-site workflow builds and link-checks the site on every PR.
DOCS = ("docs/**", "site/**", "book-assets/**", "book.toml", "*.md", ".changes/README.md")
NOT_DOCS = ("crates/**", "services/**", "plugins/**", "tools/**", ".github/**", ".changes/**", "CHANGELOG.md")
NOTES = ".changes/unreleased/*.yaml"
# The archive fixture packages the real README without compiling Zinder.
ROOT_DOCS = {"README.md": {"policy"}, "AGENTS.md": set(), "CLAUDE.md": set()}
# A file that only describes or publishes documentation does not consume it.
DOC_TOOLING = DOCS + (
    ".changes/**", "scripts/*docs-site*", "scripts/docs-site-cards/**",
    "scripts/check-docs-*", "scripts/verify-docs-deploy.sh",
    ".github/workflows/docs-site.yml", "scripts/ci-pr-scope.py", "scripts/test-ci-pr-scope.py",
)
KNOWN_ROOT = {
    ".changie.yaml", ".dockerignore", ".gitignore", "LICENSE", "CHANGELOG.md",
    "buf.gen.yaml", "buf.yaml", "clippy.toml", "deny.toml", "rustfmt.toml",
}
MANIFESTS = ("Cargo.toml", "crates/zinder-client/Cargo.toml", "crates/zinder-proto/Cargo.toml")


def git(repo, *args):
    return subprocess.check_output(["git", *args], cwd=repo).decode()


def matches(path, patterns):
    return any(fnmatchcase(path, pattern) for pattern in patterns)


def changed_files(repo, base, head):
    raw = git(repo, "diff", "--no-renames", "--name-status", "-z", base, head)
    if not raw or not raw.endswith("\0"):
        raise ValueError("missing or incomplete comparison")
    fields = iter(raw[:-1].split("\0"))
    changes = {path: status for status, path in zip(fields, fields, strict=True)}
    if not set(changes.values()) <= {"A", "M", "D"}:
        raise ValueError("unsupported change type")
    return changes


def release_prep(repo, base, head, changes):
    """Only allow the version edits the release runbook prescribes."""
    if any(changes.get(path) != "M" for path in ("Cargo.toml", "Cargo.lock", "CHANGELOG.md")):
        return False

    def read(rev, path):
        return tomllib.loads(git(repo, "show", f"{rev}:{path}"))

    before = read(base, "Cargo.toml")["workspace"]
    old = before["package"]["version"]
    new = read(head, "Cargo.toml")["workspace"]["package"]["version"]
    if old == new or not re.fullmatch(r"\d+\.\d+\.\d+(-[a-zA-Z0-9.-]+)?", new):
        return False
    notes = f".changes/v{new}.md"
    if changes.get(notes) not in ("A", "M"):
        return False
    for path, status in changes.items():
        if path in (*MANIFESTS, "Cargo.lock", "CHANGELOG.md") and status == "M":
            continue
        if path == notes or (path == f".github/release-notes/v{new}.md" and status == "A"):
            continue
        if status != "D" or not (
            re.fullmatch(r"\.changes/unreleased/[^/]+\.yaml", path)
            or re.fullmatch(r"\.changes/v" + re.escape(new.split("-")[0]) + r"-[^/]+\.md", path)
        ):
            return False

    members = set(before["members"])
    for path in MANIFESTS:
        expected = read(base, path)
        section = expected
        if path == "Cargo.toml":
            section = expected["workspace"]
            section["package"]["version"] = new
        for dep in section["dependencies"].values():
            if isinstance(dep, dict) and "path" in dep and dep.get("version") == old:
                if posixpath.normpath(posixpath.join(posixpath.dirname(path), dep["path"])) in members:
                    dep["version"] = new
        if expected != read(head, path):
            return False

    # Compare every lock entry, including dependency edges on local packages.
    names = {read(base, f"{member}/Cargo.toml")["package"]["name"] for member in members}
    expected = read(base, "Cargo.lock")
    for package in expected["package"]:
        if "source" not in package and "checksum" not in package and package["name"] in names:
            if package["version"] != old:
                return False
            package["version"] = new
            names.remove(package["name"])
    return not names and expected == read(head, "Cargo.lock")


def workspace_inputs(repo, head):
    """Find CPU test dependencies and platform-specific imports in Cargo manifests."""
    members = {}
    platform_imports = set()
    for member in tomllib.loads(git(repo, "show", f"{head}:Cargo.toml"))["workspace"]["members"]:
        manifest = tomllib.loads(git(repo, "show", f"{head}:{member}/Cargo.toml"))
        members[manifest["package"]["name"]] = member, manifest
        for target in manifest.get("target", {}).values():
            platform_imports.update(key.replace("-", "_") for key in target.get("dependencies", {}))

    selected, pending = set(), list(CPU_ROOTS)
    while pending:
        name = pending.pop()
        if name in selected:
            continue
        _, manifest = members[name]
        selected.add(name)
        # cargo test --lib builds dev-dependencies only for the packages under test.
        sections = ("dependencies", "build-dependencies")
        if name in CPU_ROOTS:
            sections += ("dev-dependencies",)
        for table in (manifest, *manifest.get("target", {}).values()):
            for section in sections:
                for key, dep in table.get(section, {}).items():
                    package = dep.get("package", key) if isinstance(dep, dict) else key
                    if package in members:
                        pending.append(package)
    return {members[name][0] for name in selected}, platform_imports


def doc_consumers(repo, head, paths):
    """Map each document to the files outside the docs tooling that name it."""
    consumers = {path: set() for path in paths}
    if not paths:
        return consumers
    patterns = [arg for path in paths for arg in ("-e", path)]
    found = subprocess.run(
        ["git", "grep", "-I", "-n", "-F", *patterns, head, "--"],
        cwd=repo, capture_output=True, text=True,
    )
    if found.returncode not in (0, 1):
        raise ValueError(f"cannot search for documentation consumers: {found.stderr.strip()}")
    # A file read never carries a fragment, so `path#anchor` is only a link.
    bounded = {path: re.compile(r"(^|[^\w.-])" + re.escape(path) + r"(?![\w#-])") for path in paths}
    for line in found.stdout.splitlines():
        _, consumer, _, text = line.split(":", 3)
        code = text.lstrip()
        if matches(consumer, DOC_TOOLING) or code.startswith(("//", "/*", "*", "<!--")) or (
            code.startswith("#") and not code.startswith(("#[", "#!["))
        ):
            continue
        for path, pattern in bounded.items():
            if pattern.search(text):
                consumers[path].add(consumer)
    return consumers


def consumer_needs(consumer):
    """The jobs that run the check in `consumer`."""
    if matches(consumer, RUST_SOURCE):
        return {"rust"}
    needs = {"policy"} | ({"rust"} if matches(consumer, BUILD) else set())
    if not matches(consumer, BUILD):
        for job, inputs in (("packaging", PACKAGING), ("nodes", NODES), ("darkside", DARKSIDE)):
            if matches(consumer, inputs):
                needs.add(job)
    return needs


def is_doc(path):
    if path in ROOT_DOCS:
        return True
    return matches(path, DOCS) and not matches(path, NOT_DOCS) or path == ".changes/README.md"


def target_specific(repo, rev, paths, platform_imports):
    """Check source markers and the declarations of each enclosing Rust module."""
    parents = {}
    for path in paths:
        if not re.fullmatch(r"(crates|services|plugins|tools)/[^/]+/src/.+\.rs", path):
            continue
        source = git(repo, "show", f"{rev}:{path}")
        if TARGET_SPECIFIC.search(source) or not platform_imports.isdisjoint(re.findall(r"\w+", source)):
            return True

        # Both foo.rs and foo/mod.rs can declare children under foo/.
        parts = path.removesuffix("/mod.rs").removesuffix(".rs").split("/")
        for i in range(3, len(parts)):
            directory = "/".join(parts[:i])
            if i == 3:
                candidates = (f"{directory}/lib.rs", f"{directory}/main.rs")
            else:
                candidates = (f"{directory}.rs", f"{directory}/mod.rs")
            for parent in candidates:
                parents.setdefault(parent, set()).add(parts[i])

    if not parents:
        return False
    present = git(repo, "--literal-pathspecs", "ls-tree", "-z", "--name-only", rev, "--", *parents)
    for parent in filter(None, present.split("\0")):
        source = git(repo, "show", f"{rev}:{parent}")
        if any(TARGET_SPECIFIC.search(attr) for attr in INNER_CFG.findall(source)):
            return True
        for attributes, name in GATED_MODULE.findall(source):
            if name in parents[parent] and TARGET_SPECIFIC.search(attributes):
                return True
    return False


def file_needs(path, cpu_dirs):
    """The jobs a changed non-documentation file selects."""
    if fnmatchcase(path, NOTES):
        return set()
    if matches(path, POLICY_ONLY):
        return {"policy"}
    if "/" not in path and path not in KNOWN_ROOT and not matches(path, BUILD):
        return set(JOBS)
    needs = {"policy"} if matches(path, RUNTIME_SMOKE) else {"rust", "policy"}
    if matches(path, BUILD):
        needs |= {"packaging", "nodes", "cpu"}
    if matches(path, PACKAGING) or PACKAGED_SOURCE.fullmatch(path):
        needs.add("packaging")
    if path.endswith(".md"):
        return needs
    if matches(path, NODES):
        needs.add("nodes")
    if matches(path, DARKSIDE):
        needs.add("darkside")
    in_cpu_crate = any(
        path.startswith(f"{directory}/")
        and not re.match(r"(tests|benches|examples)/", path[len(directory) + 1:])
        for directory in cpu_dirs
    )
    if in_cpu_crate or matches(path, CPU):
        needs.add("cpu")
    return needs


def select(repo, base, head):
    """Jobs a pull request needs to change `base` into `head`."""
    changes = changed_files(repo, base, head)
    if release_prep(repo, base, head, changes):
        return {"rust", "packaging", "policy"}
    docs = [path for path in changes if is_doc(path)]
    consumers = doc_consumers(repo, head, [path for path in docs if path not in ROOT_DOCS])
    cpu_dirs, platform_imports = workspace_inputs(repo, head)
    needs = set()
    for path in changes:
        if path in ROOT_DOCS:
            needs |= ROOT_DOCS[path]
        elif path in consumers:
            for consumer in consumers[path]:
                needs |= consumer_needs(consumer)
        else:
            needs |= file_needs(path, cpu_dirs)
    if "packaging" not in needs:
        for rev, absent in ((base, "A"), (head, "D")):
            paths = (path for path, status in changes.items() if status != absent)
            if target_specific(repo, rev, paths, platform_imports):
                needs.add("packaging")
                break
    return needs


def classify(repo, event, before):
    # Only a push whose parent is `before` has a diff known to be complete.
    # A multi-commit or forced push runs the main set.
    if event == "pull_request":
        head, base, _ = git(repo, "rev-list", "--parents", "-1", "HEAD").split()
        return select(repo, base, head)
    if event == "push" and before and git(repo, "rev-parse", "HEAD^1").strip() == before:
        # Main keeps a full run of every check a release commit needs.
        selected = select(repo, before, "HEAD")
        return {"rust", "cpu", "policy"} if "rust" in selected else selected & {"policy"}
    return {"rust", "cpu", "policy"}


if __name__ == "__main__":
    event = os.environ["GITHUB_EVENT_NAME"]
    try:
        selected = classify(Path.cwd(), event, os.environ.get("BEFORE"))
    except (OSError, ValueError, KeyError, TypeError, AttributeError, subprocess.CalledProcessError) as error:
        print(f"Running all applicable checks because the diff was uncertain: {error}", file=sys.stderr)
        selected = set(JOBS) if event == "pull_request" else {"rust", "cpu", "policy"}
    print(f"fmt_needed={str('rust' in selected).lower()}")
    if event == "pull_request" and os.environ.get("PR_DRAFT") == "true":
        selected = set()
    for job in JOBS:
        print(f"{job}_needed={str(job in selected).lower()}")
