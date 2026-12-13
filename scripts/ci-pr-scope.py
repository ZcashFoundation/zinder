"""Select jobs for ci-pr from the PR test merge or a verified main push."""

from fnmatch import fnmatchcase
import os
from pathlib import Path
import posixpath
import re
import subprocess
import sys
import tomllib

# Runbooks, reference pages, and CLAUDE.md are compiled into contract tests.
PROSE = (
    ".changes/**", "AGENTS.md", "README.md", "docs/adrs/**", "docs/architecture/**",
    "scripts/wallet-clients/*.md",
)
SHARED = (
    "Cargo.toml", "Cargo.lock", "rust-toolchain.toml", "crates/**", "services/**",
    ".github/actions/setup-rust/**", ".github/workflows/ci-pr.yml",
    "scripts/ci-pr-scope.py", "scripts/test-ci-pr-scope.py",
    "scripts/build-release-binary-archive.sh", "scripts/release-binary-platform.sh",
)
PACKAGING = SHARED + (
    "tools/**", "README.md", "LICENSE", ".dockerignore", "deploy/Dockerfile",
    "deploy/release-images.json", "deploy/systemd/native/**",
    ".github/actions/build-macos-release-binary/**", ".github/actions/buildkit-cargo-cache/**",
    ".github/workflows/binary-archives.yml", ".github/workflows/release.yml",
    "scripts/check-release-binary-archive.sh", "scripts/test-release-binary-archive.sh",
    "scripts/*release-sbom.sh", "scripts/test-runtime-images.sh",
)
NODES = SHARED + (
    ".config/nextest.toml", "deploy/systemd/**", "deploy/zakura/**", "deploy/zebra/**",
    ".github/workflows/live-tests.yml", ".github/workflows/parity-compat.yml",
    "scripts/test-native-systemd-regtest.sh", "scripts/mine-live-regtest.sh",
    "scripts/test-light-wallet-qualification.sh", "scripts/generate-live-indexer-tls.sh",
    "scripts/validate-cbb-interop-report.sh", "scripts/install-ci-tool.sh",
    ".github/ci-tools.lock", "scripts/check-release-qualification.py",
    "scripts/load-nu8-regtest-chain.sh", "scripts/verify-nu8-regtest.sh",
)
DARKSIDE = (
    "Cargo.lock", "rust-toolchain.toml", "crates/zinder-proto/**",
    "crates/zinder-testkit/src/grpc_web.rs", "services/zinder/src/darkside/**",
    "services/zinder/src/cli.rs", "services/zinder/tests/integration/darkside.rs",
    ".github/actions/setup-rust/**", ".github/workflows/darkside-macos.yml",
    ".github/workflows/ci-pr.yml", "scripts/ci-pr-scope.py", "scripts/test-ci-pr-scope.py",
)
MANIFESTS = ("Cargo.toml", "crates/zinder-client/Cargo.toml", "crates/zinder-proto/Cargo.toml")


def git(repo, *args):
    return subprocess.check_output(["git", *args], cwd=repo).decode()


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
        if path == notes:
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


def test_only(repo, changes):
    test_path = r"(crates|services)/[^/]+/tests/(acceptance|(?:integration|live|perf)/.+)\.rs"
    if not all(re.fullmatch(test_path, path) and "/fixtures/" not in path for path in changes):
        return False
    # Some production modules explicitly include files under tests/. The
    # source and manifest inputs are identical on both sides of this diff.
    refs = subprocess.run(
        ["git", "grep", "-h", "-F", "tests/", "HEAD", "--",
         "*/src/*", "*/build.rs", "*/Cargo.toml", "Cargo.toml", ":!*/tests/*"],
        cwd=repo, capture_output=True, text=True,
    )
    if refs.returncode not in (0, 1):
        return False
    for line in refs.stdout.splitlines():
        if line.lstrip().startswith("//"):
            continue
        for path in changes:
            relative = path.split("/tests/")[1]
            if relative in line or any(f"tests/{parent}.rs" in line for parent in Path(relative).parents):
                return False
    return True


def classify(repo, event, before):
    # The checkout has two levels of history. A multi-commit push can have
    # changes outside that window, so only skip work for a known full diff.
    if event == "pull_request":
        head, base, _ = git(repo, "rev-list", "--parents", "-1", "HEAD").split()
    elif event == "push" and before and git(repo, "rev-parse", "HEAD^1").strip() == before:
        head, base = "HEAD", before
    else:
        return True, False, False, False

    changes = changed_files(repo, base, head)
    rust = any(not any(fnmatchcase(path, rule) for rule in PROSE) for path in changes)
    if event == "push" or release_prep(repo, base, head, changes):
        return rust, False, False, False

    def touches(patterns):
        return any(fnmatchcase(path, rule) for path in changes for rule in patterns)

    packaging = touches(PACKAGING) and not test_only(repo, changes)
    return rust, packaging, touches(NODES), touches(DARKSIDE)


if __name__ == "__main__":
    event = os.environ["GITHUB_EVENT_NAME"]
    try:
        selected = classify(Path.cwd(), event, os.environ.get("BEFORE"))
    except (OSError, ValueError, KeyError, TypeError, AttributeError, subprocess.CalledProcessError) as error:
        print(f"Running all applicable checks because the diff was uncertain: {error}", file=sys.stderr)
        pr = event == "pull_request"
        selected = True, pr, pr, pr
    for name, needed in zip(("rust", "packaging", "nodes", "darkside"), selected, strict=True):
        print(f"{name}_needed={str(needed).lower()}")
