"""Run CI selection against real PR merge commits and shallow checkouts."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import textwrap
import unittest

SCRIPT = Path(__file__).resolve().with_name("ci-pr-scope.py")
ALL = {"rust", "packaging", "nodes", "darkside"}
ROOT = """[workspace]
members = ["crates/zinder-core", "crates/zinder-proto", "crates/zinder-client"]
[workspace.package]
version = "0.40.0"
[workspace.dependencies]
zinder-core = { version = "0.40.0", path = "crates/zinder-core" }
serde = "1.0.229"
"""
LOCK = """version = 4
[[package]]
name = "serde"
version = "1.0.229"
source = "registry+https://github.com/rust-lang/crates.io-index"
checksum = "abc"
[[package]]
name = "zinder-core"
version = "0.40.0"
dependencies = ["serde"]
[[package]]
name = "zinder-client"
version = "0.40.0"
dependencies = ["zinder-core", "zinder-proto"]
[[package]]
name = "zinder-proto"
version = "0.40.0"
dependencies = ["zinder-core"]
"""
BASE = {
    "Cargo.toml": ROOT,
    "Cargo.lock": LOCK,
    "CHANGELOG.md": "# Changelog\n",
    ".changes/unreleased/changed.yaml": "kind: changed\n",
    "crates/zinder-core/Cargo.toml": '[package]\nname = "zinder-core"\n',
    "crates/zinder-core/src/lib.rs": "pub fn f() {}\n",
    "crates/zinder-core/tests/integration/wire.rs": "fn original() {}\n",
}
for crate in ("zinder-client", "zinder-proto"):
    BASE[f"crates/{crate}/Cargo.toml"] = f"""[package]
name = "{crate}"
version.workspace = true
[dependencies]
zinder-core = {{ version = "0.40.0", path = "../zinder-core" }}
"""


def git(repo, *args):
    return subprocess.run(["git", *args], cwd=repo, capture_output=True,
                          text=True, check=True).stdout.strip()


def commit(repo, changes):
    for path, contents in changes.items():
        target = repo / path
        if contents is None:
            target.unlink()
        else:
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(contents)
    git(repo, "add", "-A")
    git(repo, "commit", "-m", "fixture")
    return git(repo, "rev-parse", "HEAD")


def prepare(version="0.40.1"):
    changes = {path: value.replace("0.40.0", version)
               for path, value in BASE.items() if "Cargo." in path and "0.40.0" in value}
    return changes | {
        ".changes/unreleased/changed.yaml": None,
        f".changes/v{version}.md": f"## [{version}] - 2026-12-13\n",
        "CHANGELOG.md": f"# Changelog\n## [{version}] - 2026-12-13\n",
    }


class Selection(unittest.TestCase):
    def fixture(self, changes, base=None):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        repo = Path(tmp.name) / "repo"
        repo.mkdir()
        git(repo, "init", "-b", "main")
        git(repo, "config", "user.email", "ci-test@example.invalid")
        git(repo, "config", "user.name", "CI Test")
        commit(repo, BASE | (base or {}))
        git(repo, "checkout", "-b", "pr")
        commit(repo, changes)
        git(repo, "checkout", "main")
        git(repo, "merge", "--no-ff", "pr", "-m", "test merge")
        return repo

    def assert_selected(self, repo, expected, event="pull_request", before=""):
        result = subprocess.run(
            [sys.executable, "-I", str(SCRIPT)], cwd=repo, check=True,
            env=dict(os.environ, GITHUB_EVENT_NAME=event, BEFORE=before),
            text=True, capture_output=True,
        )
        self.assertEqual(
            sorted(result.stdout.splitlines()),
            sorted(f"{job}_needed={str(job in expected).lower()}" for job in ALL),
            result.stderr,
        )

    def test_release_preparation_and_shallow_history(self):
        repo = self.fixture(prepare())
        self.assert_selected(repo, {"rust"})
        for depth, expected in ((2, {"rust"}), (1, ALL)):
            shallow = repo.parent / str(depth)
            git(repo, "clone", f"--depth={depth}", repo.as_uri(), str(shallow))
            self.assert_selected(shallow, expected)
        git(repo, "checkout", "--detach", "HEAD^2")
        self.assert_selected(repo, ALL)
        self.assert_selected(repo.parent, ALL)

    def test_graduating_prerelease(self):
        path = ".changes/v0.41.0-rc.1.md"
        self.assert_selected(self.fixture(prepare("0.41.0") | {path: None}, {path: "RC"}), {"rust"})

    def test_preparation_with_other_changes(self):
        prep = prepare()
        for path, contents in (
            ("Cargo.lock", prep["Cargo.lock"].replace("1.0.229", "1.0.230")),
            ("Cargo.lock", prep["Cargo.lock"].replace('["zinder-core",', '["serde",')),
            ("Cargo.toml", prep["Cargo.toml"].replace("1.0.229", "1.0.230")),
            ("Cargo.toml", "[workspace"),
            ("crates/zinder-client/Cargo.toml", prep["crates/zinder-client/Cargo.toml"] + "serde = '1'"),
            (".changes/unreleased/added.yaml", "kind: added"),
            ("crates/zinder-core/tests/integration/wire.rs", "fn altered() {}"),
            ("crates/zinder-core/src/lib.rs", "fn fix() {}"),
            ("CHANGELOG.md", BASE["CHANGELOG.md"]),
        ):
            with self.subTest(path=path, contents=contents):
                self.assert_selected(self.fixture(prep | {path: contents}), ALL)

    def test_path_selection(self):
        for path, expected in (
            ("deploy/Dockerfile", {"rust", "packaging"}),
            ("deploy/zebra/regtest.toml", {"rust", "nodes"}),
            ("scripts/verify-nu8-regtest.sh", {"rust", "nodes"}),
            ("scripts/load-nu8-regtest-chain.sh", {"rust", "nodes"}),
            ("docs/architecture/wallet.md", set()),
            ("docs/runbooks/testing.md", {"rust"}),
            ("README.md", {"packaging"}),
            ("scripts/ci-pr-scope.py", ALL),
            ("services/zinder-materializer/src/lib.rs", {"rust", "packaging", "nodes"}),
            ("services/zinder/tests/integration/darkside.rs", {"rust", "nodes", "darkside"}),
            ("crates/zinder-testkit/src/grpc_web.rs", ALL),
            (".github/workflows/darkside-macos.yml", {"rust", "darkside"}),
            ("crates/zinder-core/tests/integration/wire.rs", {"rust", "nodes"}),
            ("services/zinder-ingest/tests/live/basic.rs", {"rust", "nodes"}),
            ("crates/zinder-core/tests/fixtures/helper.rs", {"rust", "packaging", "nodes"}),
            ("services/zinder/tests/integration/fixtures/data.rs", {"rust", "packaging", "nodes"}),
        ):
            with self.subTest(path=path):
                self.assert_selected(self.fixture({path: "changed\n"}), expected)

    def test_references_or_mixed_sources_keep_packaging(self):
        test = "crates/zinder-core/tests/integration/wire.rs"
        source = "crates/zinder-core/src/lib.rs"
        expected = {"rust", "packaging", "nodes"}
        for reference in (
            '#[path = "../tests/integration/wire.rs"] mod wire;',
            'include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/integration/wire.rs"));',
            '#[path = "../tests/integration.rs"] mod integration;',
        ):
            with self.subTest(reference=reference):
                self.assert_selected(self.fixture({test: "new"}, {source: reference}), expected)
        self.assert_selected(self.fixture({test: "new", source: "new"}), expected)

    def test_main_skips_rust_only_for_a_complete_prose_diff(self):
        repo = self.fixture({"AGENTS.md": "prose"})
        before = git(repo, "rev-parse", "HEAD^1")
        self.assert_selected(repo, set(), "push", before)
        self.assert_selected(repo, {"rust"}, "push", "0" * 40)
        self.assert_selected(repo, {"rust"}, "workflow_dispatch")
        self.assert_selected(repo, {"rust"}, "schedule")
        commit(repo, {"crates/zinder-core/src/lib.rs": "runtime change"})
        commit(repo, {"AGENTS.md": "more prose"})
        self.assert_selected(repo, {"rust"}, "push", before)


class Gate(unittest.TestCase):
    def test_only_selected_jobs_may_run_and_each_must_pass(self):
        workflow = (SCRIPT.parents[1] / ".github/workflows/ci-pr.yml").read_text()
        gate = workflow.split("\n  ci-gate:\n", 1)[1]
        script = textwrap.dedent(gate.split("        run: |\n", 1)[1])
        needs = {
            "changes": {"result": "success", "outputs": {
                "rust_needed": "true", "packaging_needed": "false",
                "nodes_needed": "true", "darkside_needed": "false",
            }},
            "dependencies": {"result": "success"},
            "vendored-proto": {"result": "success"},
            "sdk-packages": {"result": "success"},
            "binary-archives": {"result": "skipped"},
            "live-tests": {"result": "success"},
            "parity-compat": {"result": "success"},
            "darkside-macos": {"result": "skipped"},
        }

        def passes(results):
            return subprocess.run(
                ["bash", "-c", script], env=dict(os.environ, NEEDS=json.dumps(results)),
                capture_output=True,
            ).returncode == 0

        self.assertTrue(passes(needs))
        for job, result in (("live-tests", "skipped"), ("parity-compat", "cancelled"),
                            ("sdk-packages", "failure"), ("binary-archives", "success"),
                            ("darkside-macos", "failure"), ("changes", "success")):
            with self.subTest(job=job):
                self.assertFalse(passes(needs | {job: {"result": result}}))


if __name__ == "__main__":
    unittest.main()
