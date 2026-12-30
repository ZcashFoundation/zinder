"""Run CI selection against real PR merge commits and shallow checkouts."""

import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import textwrap
import unittest

SCRIPT = Path(__file__).resolve().with_name("ci-pr-scope.py")
ALL = {"rust", "packaging", "nodes", "darkside", "cpu", "policy"}
# What a non-PR event, or a push without a complete diff, runs.
MAIN = {"rust", "cpu", "policy"}
PREP = {"rust", "packaging", "policy"}
ROOT = """[workspace]
members = ["crates/zinder-core", "crates/zinder-proto", "crates/zinder-client", "crates/zinder-runtime",
           "crates/zinder-wallet-projection"]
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
[[package]]
name = "zinder-runtime"
version = "0.40.0"
dependencies = ["zinder-core"]
[[package]]
name = "zinder-wallet-projection"
version = "0.40.0"
dependencies = ["zinder-core"]
"""
RUNTIME = """[package]
name = "zinder-runtime"
version.workspace = true
[dependencies]
zinder-core.workspace = true
"""
BASE = {
    "Cargo.toml": ROOT,
    "Cargo.lock": LOCK,
    "CHANGELOG.md": "# Changelog\n",
    ".changes/unreleased/changed.yaml": "kind: changed\n",
    "crates/zinder-core/Cargo.toml": '[package]\nname = "zinder-core"\n',
    "crates/zinder-core/src/lib.rs": "pub fn f() {}\n",
    "crates/zinder-core/tests/integration/wire.rs": "fn original() {}\n",
    "crates/zinder-runtime/Cargo.toml": RUNTIME,
    "crates/zinder-runtime/src/lib.rs": "pub fn g() {}\n",
    "crates/zinder-wallet-projection/Cargo.toml": RUNTIME.replace("zinder-runtime", "zinder-wallet-projection"),
    "crates/zinder-wallet-projection/src/lib.rs": "pub fn h() {}\n",
}
for crate in ("zinder-client", "zinder-proto"):
    BASE[f"crates/{crate}/Cargo.toml"] = f"""[package]
name = "{crate}"
version.workspace = true
[dependencies]
zinder-core = {{ version = "0.40.0", path = "../zinder-core" }}
"""
# Files that read, or only mention, documentation.
CONSUMERS = {
    "crates/zinder-proto/tests/integration/docs.rs":
        'const DOC: &str = include_str!("../../../../docs/runbooks/testing.md");\n',
    "scripts/check-metrics.py": 'text = (ROOT / "docs/reference/metrics.md").read_text()\n',
    ".github/workflows/live-tests.yml": "      - run: scripts/check.sh docs/runbooks/live.md\n",
    "scripts/release-wallet-tests.py": 'runbook = "scripts/release-wallet-roundtrip.md"\n',
    "crates/zinder-client/src/doc.rs": "//! See docs/architecture/overview.md.\n",
    "scripts/hint.sh": 'echo "see docs/reference/links.md#anchor"\n# reads docs/reference/commented.md\n',
    "scripts/build-docs-site.sh": "cp docs/SUMMARY.md docs/runbooks/site-only.md out/\n",
}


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
        f".github/release-notes/v{version}.md": "Wallets can resume a sync.\n",
        "CHANGELOG.md": f"# Changelog\n## [{version}] - 2026-12-13\n",
    }


def load_selector():
    spec = importlib.util.spec_from_file_location("ci_pr_scope", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class Selection(unittest.TestCase):
    def fixture(self, changes, base=None):
        """A PR test merge of one commit per `changes` mapping onto `base`."""
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        repo = Path(tmp.name) / "repo"
        repo.mkdir()
        git(repo, "init", "-b", "main")
        git(repo, "config", "user.email", "ci-test@example.invalid")
        git(repo, "config", "user.name", "CI Test")
        commit(repo, BASE | (base or {}))
        git(repo, "checkout", "-b", "pr")
        for step in changes if isinstance(changes, list) else [changes]:
            commit(repo, step)
        git(repo, "checkout", "main")
        git(repo, "merge", "--no-ff", "pr", "-m", "test merge")
        return repo

    def assert_selected(self, repo, expected, event="pull_request", before="", draft=False):
        result = subprocess.run(
            [sys.executable, "-I", str(SCRIPT)], cwd=repo, check=True,
            env=dict(os.environ, GITHUB_EVENT_NAME=event, BEFORE=before, PR_DRAFT=str(draft).lower()),
            text=True, capture_output=True,
        )
        if "rust" in expected:
            expected = expected | {"fmt"}
        self.assertEqual(
            sorted(result.stdout.splitlines()),
            sorted(f"{job}_needed={str(job in expected).lower()}" for job in ALL | {"fmt"}),
            result.stderr,
        )

    def test_only_draft_pull_requests_defer_compilation(self):
        repo = self.fixture({"Cargo.lock": LOCK + "# change\n"})
        self.assert_selected(repo, {"fmt"}, draft=True)
        self.assert_selected(repo, ALL)
        self.assert_selected(repo, MAIN, "push", git(repo, "rev-parse", "HEAD^1"), draft=True)
        self.assert_selected(self.fixture({"docs/SUMMARY.md": "index"}), set(), draft=True)

    def test_release_preparation_and_shallow_history(self):
        repo = self.fixture(prepare())
        self.assert_selected(repo, PREP)
        for depth, expected in ((2, PREP), (1, ALL)):
            shallow = repo.parent / str(depth)
            git(repo, "clone", f"--depth={depth}", repo.as_uri(), str(shallow))
            self.assert_selected(shallow, expected)
        git(repo, "checkout", "--detach", "HEAD^2")
        self.assert_selected(repo, ALL)
        self.assert_selected(repo.parent, ALL)

    def test_graduating_prerelease(self):
        path = ".changes/v0.41.0-rc.1.md"
        self.assert_selected(self.fixture(prepare("0.41.0") | {path: None}, {path: "RC"}), PREP)

    def test_preparation_with_other_changes(self):
        prep = prepare()
        for path, contents in (
            ("Cargo.lock", prep["Cargo.lock"].replace("1.0.229", "1.0.230")),
            ("Cargo.lock", prep["Cargo.lock"].replace('["zinder-core",', '["serde",')),
            ("Cargo.toml", prep["Cargo.toml"].replace("1.0.229", "1.0.230")),
            ("Cargo.toml", "[workspace"),
            ("crates/zinder-client/Cargo.toml", prep["crates/zinder-client/Cargo.toml"] + "serde = '1'"),
            (".changes/unreleased/added.yaml", "kind: added"),
            (".github/release-notes/v0.40.0.md", "unrelated release"),
            ("crates/zinder-core/tests/integration/wire.rs", "fn altered() {}"),
            ("crates/zinder-core/src/lib.rs", "fn fix() {}"),
            ("CHANGELOG.md", BASE["CHANGELOG.md"]),
        ):
            with self.subTest(path=path, contents=contents):
                self.assert_selected(self.fixture(prep | {path: contents}), ALL)

    def test_path_selection(self):
        code = {"rust", "policy"}
        for path, expected in (
            # Documentation and release notes that no check reads.
            ("docs/architecture/wallet.md", set()),
            ("docs/adrs/0099-new.md", set()),
            ("docs/SUMMARY.md", set()),
            ("docs/runbooks/testing.md", set()),
            ("docs/architecture/diagram.svg", set()),
            ("site/index.html", set()),
            ("book.toml", set()),
            ("book-assets/docs.css", set()),
            ("scripts/wallet-clients/roundtrip.md", set()),
            ("deploy/storage-benchmark.md", set()),
            ("AGENTS.md", set()),
            ("CLAUDE.md", set()),
            (".changes/README.md", set()),
            (".changes/unreleased/added-1.yaml", set()),
            ("README.md", {"policy"}),
            # Release and pull request metadata that tooling reads.
            ("CHANGELOG.md", code),
            (".changes/header.tpl.md", code),
            (".changes/v0.40.1.md", code),
            (".changie.yaml", code),
            (".github/pull_request_template.md", {"policy"}),
            ("clippy.toml", code),
            # Ordinary Rust leaves the platform archives to the nightly run.
            ("plugins/zinder-explorer-views/src/lib.rs", code | {"nodes"}),
            ("plugins/zinder-lightwalletd/src/lib.rs", code | {"nodes"}),
            ("crates/zinder-client/src/lib.rs", code | {"nodes"}),
            ("crates/zinder-core/src/lib.rs", code | {"nodes", "cpu"}),
            ("crates/zinder-runtime/src/pasta.rs", code | {"nodes", "cpu"}),
            ("crates/zinder-core/tests/integration/wire.rs", code | {"nodes"}),
            ("crates/zinder-core/benches/hash.rs", code | {"nodes"}),
            ("services/zinder-ingest/tests/live/basic.rs", code | {"nodes"}),
            ("crates/zinder-core/tests/fixtures/helper.rs", code | {"nodes"}),
            ("crates/zinder-proto/README.md", code),
            ("crates/zinder-proto/proto/compat/lightwalletd/UPSTREAM.md", code),
            # Packaging, native, and toolchain inputs.
            ("crates/zinder-client/Cargo.toml", code | {"nodes", "packaging"}),
            ("plugins/zinder-lightwalletd/Cargo.toml", code | {"nodes", "packaging"}),
            ("plugins/zinder-lightwalletd/README.md", code),
            ("crates/zinder-core/Cargo.toml", code | {"nodes", "packaging", "cpu"}),
            ("crates/zinder-core/build.rs", code | {"nodes", "packaging", "cpu"}),
            ("crates/zinder-core/src/native/hash.S", code | {"nodes", "packaging", "cpu"}),
            ("crates/zinder-proto/generated/zinder.v1.ingest.rs", code | {"nodes", "packaging", "darkside"}),
            ("tools/zinder-proto-codegen/src/main.rs", code | {"packaging"}),
            ("deploy/Dockerfile", code | {"packaging"}),
            (".github/actions/buildkit-cargo-cache/cache_key.py", code | {"packaging"}),
            (".github/actions/build-macos-release-binary/action.yml", code | {"packaging"}),
            (".github/actions/extract-nextest/action.yml", code | {"nodes"}),
            (".github/actions/extract-nextest/archived-nextest", code | {"nodes"}),
            ("scripts/test-buildkit-cargo-cache-key.sh", {"policy"}),
            (".github/workflows/binary-archives.yml", code | {"packaging"}),
            ("scripts/release-binary-platform.sh", code | {"packaging", "nodes"}),
            ("scripts/release-binary-version.sh", code | {"packaging"}),
            ("scripts/build-release-binary-archive.sh", code | {"packaging", "nodes"}),
            ("Cargo.lock", ALL),
            ("rust-toolchain.toml", ALL),
            (".cargo/config.toml", ALL),
            ("Cross.toml", ALL),
            ("scripts/ci-pr-scope.py", ALL),
            (".github/workflows/ci-pr.yml", ALL),
            (".github/workflows/ci-pr-edits.yml", {"policy"}),
            (".github/actions/read-pr-declaration/action.yml", {"policy"}),
            ("Cargo.toml", code | {"packaging", "nodes", "cpu"}),
            # Node, Darkside, and CPU parity inputs.
            ("deploy/zebra/regtest.toml", {"policy", "nodes", "packaging"}),
            ("deploy/profiles/mainnet/zinder.env", {"policy", "packaging"}),
            ("deploy/control-mounts.yml", {"policy", "packaging"}),
            ("deploy/profiles/ohttp-gateway.env", code),
            ("deploy/personal/compose.yaml", {"policy", "packaging"}),
            ("scripts/test-personal-compose.sh", {"policy", "packaging"}),
            ("scripts/verify-nu8-regtest.sh", code | {"nodes"}),
            ("scripts/load-nu8-regtest-chain.sh", code | {"nodes"}),
            ("scripts/start-parity-zinder.sh", code | {"nodes"}),
            ("test-vectors/pq_ua_lookup_vectors.json", code | {"nodes"}),
            (".config/nextest.toml", code | {"nodes"}),
            ("services/zinder/tests/integration/darkside.rs", code | {"nodes", "darkside"}),
            ("crates/zinder-testkit/src/grpc_web.rs", code | {"nodes", "darkside"}),
            (".github/workflows/darkside-macos.yml", code | {"darkside"}),
            ("scripts/test-lthash16-backends.sh", code | {"cpu"}),
            ("scripts/test-changelog.sh", {"policy"}),
            ("scripts/test-check-public-api.sh", {"policy"}),
            ("scripts/test-mutations.sh", {"policy"}),
            ("scripts/wallet-clients/test-wallet-roundtrip.py", {"policy"}),
            ("scripts/validate-deployment-admission.sh", {"policy"}),
            ("scripts/validate-storage-benchmark-campaign.sh", code),
        ):
            with self.subTest(path=path):
                # Manifests must stay parseable to reach their own selection.
                self.assert_selected(self.fixture({path: BASE.get(path, "") + "# changed\n"}), expected)

    def test_documents_select_the_jobs_that_read_them(self):
        for path, expected in (
            ("docs/runbooks/testing.md", {"rust"}),
            ("docs/reference/metrics.md", {"policy"}),
            ("docs/runbooks/live.md", {"policy", "nodes"}),
            ("scripts/release-wallet-roundtrip.md", {"policy"}),
            ("docs/architecture/overview.md", set()),
            ("docs/reference/links.md", set()),
            ("docs/reference/commented.md", set()),
            ("docs/SUMMARY.md", set()),
            ("docs/runbooks/site-only.md", set()),
        ):
            with self.subTest(path=path):
                self.assert_selected(self.fixture({path: "changed\n"}, CONSUMERS), expected)
        # A document a check reads is still an input when it is added or deleted.
        self.assert_selected(self.fixture({"docs/reference/metrics.md": None},
                                          CONSUMERS | {"docs/reference/metrics.md": "old"}), {"policy"})

    def test_target_specific_sources_select_packaging(self):
        source = "crates/zinder-client/src/allocator.rs"
        test = "crates/zinder-client/tests/integration/allocator.rs"
        for marker in (
            '#[cfg(target_os = "linux")]', "#[cfg(all(unix, not(miri)))]",
            '#[cfg(all(feature = "x", unix))]', '#[cfg_attr(unix, allow(dead_code))]',
            'if cfg!(any(feature = "x",\n    windows)) {}',
            'unsafe extern "C" { fn f(); }', "if cfg!(windows) {}",
            "fn identity(stat: &rustix::fs::Stat) {}", "use std::os::unix::fs::MetadataExt;",
        ):
            with self.subTest(marker=marker):
                repo = self.fixture({source: "pub fn edited() {}\n"}, {source: marker})
                self.assert_selected(repo, {"rust", "policy", "nodes", "packaging"})
        self.assert_selected(self.fixture({source: "use rustix::fs::Stat;"}),
                             {"rust", "policy", "nodes", "packaging"})
        self.assert_selected(self.fixture({source: "fn scan(bytes: &[u8]) { bytes.windows(2); }"}),
                             {"rust", "policy", "nodes"})
        self.assert_selected(self.fixture({source: None}, {source: "#[cfg(target_arch = \"x86_64\")]"}),
                             {"rust", "policy", "nodes", "packaging"})
        self.assert_selected(self.fixture({test: "edited"}, {test: '#[cfg(target_os = "macos")]'}),
                             {"rust", "policy", "nodes"})

    def test_platform_dependencies_follow_the_manifest_names(self):
        manifest = RUNTIME + """
[target.'cfg(target_os = "linux")'.dependencies]
composefs-ioctls.workspace = true
tikv-jemallocator.workspace = true
linux-only = { package = "renamed", version = "1" }
[target.'cfg(target_arch = "x86_64")'.dependencies]
raw-cpuid.workspace = true
x86_64.workspace = true
"""
        source = "crates/zinder-runtime/src/probe.rs"
        for name in ("composefs_ioctls", "tikv_jemallocator", "raw_cpuid", "x86_64", "linux_only"):
            with self.subTest(name=name):
                repo = self.fixture({source: f"use {name}::Probe;"}, {"crates/zinder-runtime/Cargo.toml": manifest})
                self.assert_selected(repo, {"rust", "policy", "nodes", "cpu", "packaging"})

    def test_platform_gates_apply_to_the_declared_module_and_its_descendants(self):
        src = "crates/zinder-client/src"
        parent = f"{src}/spent_outputs.rs"
        child = f"{src}/spent_outputs/pacing.rs"
        sibling = f"{src}/spent_outputs/reader.rs"
        base = {
            f"{src}/lib.rs": "mod spent_outputs;",
            parent: '#[cfg(target_os = "linux")]\nmod pacing;\nmod reader;',
            child: "mod nested;\nfn initial() {}",
            sibling: "fn read() {}",
        }
        code = {"rust", "policy", "nodes"}
        for change in ({child: "fn updated() {}"}, {child: None},
                       {f"{src}/spent_outputs/pacing/nested.rs": "fn added() {}"}):
            with self.subTest(change=change):
                self.assert_selected(self.fixture(change, base), code | {"packaging"})
        self.assert_selected(self.fixture({sibling: "fn edited() {}"}, base), code)
        gated_file = base | {parent: "#![cfg(unix)]\nmod pacing;\nmod reader;"}
        self.assert_selected(self.fixture({sibling: "fn edited() {}"}, gated_file), code | {"packaging"})

        for root in ("lib.rs", "main.rs", "outer/mod.rs"):
            directory = (Path(src) / root).parent
            with self.subTest(root=root):
                gate = '#[cfg(all(feature = "x", unix))]\n#[allow(dead_code)]\npub(crate) mod gated;'
                repo = self.fixture({f"{directory}/gated/mod.rs": "fn added() {}"}, {f"{src}/{root}": gate})
                self.assert_selected(repo, code | {"packaging"})

    def test_cpu_parity_includes_dev_dependencies_only_at_the_test_roots(self):
        client = "crates/zinder-client/src/lib.rs"
        depends = RUNTIME + 'zinder-client = { path = "../zinder-client" }\n'
        self.assert_selected(self.fixture({client: "edited"}, {"crates/zinder-runtime/Cargo.toml": depends}),
                             {"rust", "policy", "nodes", "cpu"})
        for section in ("dev-dependencies", "target.'cfg(unix)'.dev-dependencies"):
            with self.subTest(section=section):
                manifest = RUNTIME + f'[{section}]\nzinder-client = {{ path = "../zinder-client" }}\n'
                base = {"crates/zinder-runtime/Cargo.toml": manifest}
                self.assert_selected(self.fixture({client: "edited"}, base), {"rust", "policy", "nodes", "cpu"})
                proto = "crates/zinder-proto/src/lib.rs"
                for kind in ("dependencies", "dev-dependencies"):
                    base["crates/zinder-client/Cargo.toml"] = (
                        f'[package]\nname = "zinder-client"\n[{kind}]\nzinder-proto = {{ path = "../zinder-proto" }}\n'
                    )
                    expected = {"rust", "policy", "nodes", "darkside"}
                    if kind == "dependencies":
                        expected.add("cpu")
                    self.assert_selected(self.fixture({proto: "edited"}, base), expected)
        target = RUNTIME + "[target.'cfg(unix)'.dependencies]\nzinder-client = { path = \"../zinder-client\" }\n"
        self.assert_selected(self.fixture({client: "edited"}, {"crates/zinder-runtime/Cargo.toml": target}),
                             {"rust", "policy", "nodes", "cpu"})

    def test_mixed_and_multi_commit_changes_take_the_union(self):
        doc, notes, code = "docs/adrs/0001.md", ".changes/unreleased/fixed-1.yaml", "crates/zinder-client/src/lib.rs"
        self.assert_selected(self.fixture({doc: "x", notes: "kind: fixed", "README.md": "x"}), {"policy"})
        self.assert_selected(self.fixture({doc: "x", "docs/runbooks/testing.md": "x"}, CONSUMERS), {"rust"})
        self.assert_selected(self.fixture({doc: "x", code: "x"}), {"rust", "policy", "nodes"})
        # The last commit holds only prose, but the merge still carries the code.
        self.assert_selected(self.fixture([{code: "x"}, {doc: "x", notes: "kind: fixed"}]),
                             {"rust", "policy", "nodes"})
        self.assert_selected(self.fixture([{"Cargo.lock": LOCK + "\n"}, {"Cargo.lock": LOCK}, {doc: "x"}]), set())

    def test_incomplete_data_selects_broad_coverage(self):
        runtime = "crates/zinder-runtime/Cargo.toml"
        for changes in (
            {runtime: "[package"},
            {runtime: None, "Cargo.toml": ROOT.replace(', "crates/zinder-runtime"', "")},
            {"crates/zinder-core/Cargo.toml": "[package]\n"},
        ):
            with self.subTest(changes=changes):
                self.assert_selected(self.fixture(changes), ALL)
        repo = self.fixture({"docs/a.md": "x"}, {"docs/link.md": "old"})
        git(repo, "checkout", "pr")
        (repo / "docs/link.md").unlink()
        (repo / "docs/link.md").symlink_to("a.md")
        commit(repo, {})
        git(repo, "checkout", "main")
        git(repo, "merge", "--no-ff", "pr", "-m", "type change")
        self.assert_selected(repo, ALL)

    def test_main_skips_rust_only_for_a_complete_documentation_diff(self):
        repo = self.fixture({"AGENTS.md": "prose", "docs/reference/metrics.md": "x"}, CONSUMERS)
        before = git(repo, "rev-parse", "HEAD^1")
        self.assert_selected(repo, {"policy"}, "push", before)
        self.assert_selected(repo, MAIN, "push", "0" * 40)
        self.assert_selected(repo, MAIN, "workflow_dispatch")
        self.assert_selected(repo, MAIN, "schedule")
        commit(repo, {"crates/zinder-core/src/lib.rs": "runtime change"})
        commit(repo, {"AGENTS.md": "more prose"})
        self.assert_selected(repo, MAIN, "push", before)
        self.assert_selected(repo, set(), "push", git(repo, "rev-parse", "HEAD^1"))
        for path in ("crates/zinder-client/src/lib.rs", "docs/runbooks/testing.md", "Cargo.lock"):
            with self.subTest(path=path):
                repo = self.fixture({path: "x"}, CONSUMERS)
                self.assert_selected(repo, MAIN, "push", git(repo, "rev-parse", "HEAD^1"))
        repo = self.fixture(prepare())
        self.assert_selected(repo, MAIN, "push", git(repo, "rev-parse", "HEAD^1"))


class History(unittest.TestCase):
    """Replays merged pull requests from this repository's main history."""

    COMMITS = {
        # ADRs and the book index.
        "152e4e3b24066a7c0c716748cf22e93063200b04": set(),
        # Release notes only.
        "59fc85332d739b68ba70d44886cc2f115373e330": set(),
        # Runbook and reference pages with a script-checked runtime pin.
        "7ab38d91f3caf737b59c1f52d86d8f8cceae12f0": {"policy"},
        # Protocol provenance a Rust test reads, beside a reference page.
        "206ec92798dd22289b0a37473ed76043e2b9a2fa": {"rust", "policy"},
        # Deployment profiles and configuration reference.
        "547e0cfbfd11154cc699cfaca7f06cf7fef03b5e": {"rust", "policy", "packaging"},
        # Version-only release preparation.
        "d9fceb301d66c332cd526d8d865a87d8cfdd40fc": PREP,
        # A Rust contract test, NGINX configuration, and a runbook.
        "5eb49437a4574509028f3241c7c79d8e14a671dc": {"rust", "policy", "nodes"},
        # Store sources in the CPU parity dependency closure.
        "013480afa2a9e418c3906a3288a2495fe0add24b": {"rust", "policy", "nodes", "cpu"},
        # Code with a lockfile change.
        "41ab761931438ab7e70c60e928126eda07087aa6": ALL,
    }

    def test_merged_pull_requests(self):
        repo = SCRIPT.parents[1]
        selector = load_selector()
        for commit_id, expected in self.COMMITS.items():
            with self.subTest(commit=commit_id):
                present = subprocess.run(["git", "rev-parse", "-q", "--verify", f"{commit_id}^1^{{commit}}"],
                                         cwd=repo, capture_output=True)
                if present.returncode != 0:
                    self.skipTest("the checkout lacks the main history")
                self.assertEqual(selector.select(repo, f"{commit_id}^", commit_id), expected)


class Gate(unittest.TestCase):
    @staticmethod
    def step(path, name):
        source = (SCRIPT.parents[1] / ".github" / path).read_text()
        block = source.split(f"id: {name}\n", 1)[1].split("run: |\n", 1)[1]
        return textwrap.dedent(block.split("\n\n", 1)[0])

    def test_only_current_edits_can_start_checks_and_the_preflight_reads_again(self):
        read = self.step("actions/read-pr-declaration/action.yml", "read")
        change = self.step("workflows/ci-pr-edits.yml", "change")
        select = self.step("workflows/ci-pr-edits.yml", "current")
        validate = self.step("workflows/ci-pr.yml", "validate")

        waiver = "- [x] No release note required"
        revision = {"state": "open", "draft": False, "head": {"sha": "HEAD"},
                    "base": {"ref": "main"}, "body": waiver}
        with tempfile.TemporaryDirectory() as scratch:
            output = Path(scratch) / "outputs"

            def run(script, **env):
                output.write_text("")
                subprocess.run(
                    ["bash", "-e", "-c", script], cwd=SCRIPT.parents[1], check=True,
                    env=dict(os.environ, GITHUB_OUTPUT=str(output), RUNNER_TEMP=scratch,
                             GITHUB_STEP_SUMMARY=str(Path(scratch) / "summary.md"),
                             BASE_COMMIT="HEAD", HEAD_COMMIT="HEAD", BASE_REF="main", PR_NUMBER="42",
                             GITHUB_REPOSITORY="owner/repo", PR_DRAFT="false", **env), capture_output=True,
                )
                return output.read_text().strip()

            def current(**changes):
                result = run('gh() { printf "%s" "$LATEST"; }\n' + read, LATEST=json.dumps(revision | changes))
                return result.removeprefix("body-file=")

            def recheck(previous, proposed, live, retarget=False):
                decision = run(change, PREVIOUS_BODY=previous, PR_BODY=proposed,
                               RETARGET=str(retarget).lower()).removeprefix("proposed=")
                if not decision:
                    return False
                return run(select, PR_BODY_FILE=current(body=live), PR_BODY=proposed,
                           PROPOSED=decision) == "recheck=true"

            self.assertTrue(recheck("", waiver, waiver))
            self.assertTrue(recheck(waiver.replace("[x]", "[X]"), waiver, waiver))
            self.assertTrue(recheck("", waiver, "Later summary\r\n" + waiver))
            with self.assertRaises(subprocess.CalledProcessError):
                recheck(waiver, "", None)
            self.assertFalse(recheck(waiver, "Summary\n" + waiver, "Summary\n" + waiver))
            self.assertFalse(recheck("", waiver, None))
            self.assertFalse(recheck(waiver, "", waiver))
            self.assertTrue(recheck(waiver, waiver, waiver, retarget=True))
            self.assertFalse(recheck(waiver, waiver, "", retarget=True))

            for change in ({"head": {"sha": "new"}}, {"draft": True},
                           {"base": {"ref": "new-base"}}, {"state": "closed"}):
                with self.subTest(change=change):
                    self.assertEqual(current(**change), "")
            with self.assertRaises(subprocess.CalledProcessError):
                run("gh() { return 1; }\n" + read)

            # The waiver can be withdrawn after routing but before the called workflow starts.
            run(validate, PR_BODY_FILE=current(), PR_BODY="")
            for path in (current(body=None), ""):
                with self.assertRaises(subprocess.CalledProcessError):
                    run(validate, PR_BODY_FILE=path, PR_BODY=waiver)

    def test_edit_gate_only_accepts_a_verified_skip_or_successful_checks(self):
        gate = self.step("workflows/ci-pr-edits.yml", "result")
        for declaration in ("success", "failure", "cancelled"):
            for verified in ("true", ""):
                for checks in ("success", "failure", "cancelled", "skipped"):
                    result = subprocess.run(
                        ["bash", "-e", "-c", gate],
                        env=dict(os.environ, DECLARATION=declaration, VERIFIED=verified, CHECKS=checks),
                    )
                    expected = declaration == "success" and checks == ("skipped" if verified else "success")
                    self.assertEqual(result.returncode == 0, expected, (declaration, verified, checks))

    def test_only_selected_jobs_may_run_and_each_must_pass(self):
        workflow = (SCRIPT.parents[1] / ".github/workflows/ci-pr.yml").read_text()
        gate = workflow.split("\n  ci-gate:\n", 1)[1]
        script = textwrap.dedent(gate.split("        run: |\n", 1)[1])
        needs = {
            "changes": {"result": "success", "outputs": {
                "fmt_needed": "true", "rust_needed": "true", "packaging_needed": "false",
                "nodes_needed": "true", "darkside_needed": "false",
                "cpu_needed": "true", "policy_needed": "true",
            }},
            "dependencies": {"result": "success"},
            "fmt": {"result": "success"},
            "pasta-parity": {"result": "success"},
            "lthash16-parity": {"result": "success"},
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
                            ("pasta-parity", "skipped"), ("lthash16-parity", "failure"),
                            ("dependencies", "skipped"), ("vendored-proto", "cancelled"),
                            ("sdk-packages", "failure"), ("binary-archives", "success"),
                            ("darkside-macos", "failure"), ("changes", "success")):
            with self.subTest(job=job):
                self.assertFalse(passes(needs | {job: {"result": result}}))

        outputs = needs["changes"]["outputs"]
        outputs["packaging_needed"] = "true"
        self.assertFalse(passes(needs))
        self.assertTrue(passes(needs | {"binary-archives": {"result": "success"}}))

        # A draft can format code without running the workspace tests.
        for flag in outputs:
            outputs[flag] = "true" if flag == "fmt_needed" else "false"
        for job in needs.keys() - {"changes", "fmt"}:
            needs[job]["result"] = "skipped"
        self.assertTrue(passes(needs))
        self.assertFalse(passes(needs | {"fmt": {"result": "skipped"}}))
        outputs["fmt_needed"] = "false"
        needs["fmt"]["result"] = "skipped"
        self.assertTrue(passes(needs))
        del outputs["cpu_needed"]
        self.assertFalse(passes(needs))


class WaiverRecovery(unittest.TestCase):
    marker = "Require every selected job to pass (refs/pull/42/merge into main at MERGE)"
    direct = dict(id=19, run_attempt=1, event="pull_request", path=".github/workflows/ci-pr.yml",
                  status="completed", conclusion="success", head_sha="HEAD", updated_at="2026-01-01T10:00:00Z")
    edit = direct | dict(id=20, path=".github/workflows/ci-pr-edits.yml", updated_at="2026-01-01T11:00:00Z")
    checked = dict(name=marker, conclusion="success")
    gate = dict(name="ci gate", conclusion="success", steps=[checked], completed_at="2026-01-01T10:00:00Z")
    nested = gate | dict(name="checks / ci gate", completed_at="2026-01-01T11:00:00Z")
    skipped = [dict(name="declaration", conclusion="success"), dict(name="checks", conclusion="skipped"),
               dict(name="ci gate", conclusion="skipped")]

    def verify(self, runs, jobs=None, *, error="never", total=None, job_total=None, attempt=1):
        lookup = Gate.step("workflows/ci-pr-edits.yml", "previous")
        api = '''gh() {
          case "$2" in
            'repos/org/repo/actions/runs?event=pull_request&head_sha=HEAD&per_page=100')
              echo "$RUNS" ;;
            'repos/org/repo/actions/runs/'*/attempts/*'/jobs?per_page=100')
              jq -e --arg key "${2%/jobs*}" '.[$key]' <<< "$JOBS" || return 1 ;;
            *) return 1 ;;
          esac
          [[ "$2" != *"$ERROR"* ]]
        }
        '''
        if jobs is None:
            jobs = {(19, 1): [self.gate]}
        responses = {
            f"repos/org/repo/actions/runs/{run}/attempts/{number}": dict(jobs=items, total_count=job_total or len(items))
            for (run, number), items in jobs.items()
        }
        with tempfile.TemporaryDirectory() as scratch:
            output = Path(scratch) / "output"
            output.touch()
            subprocess.run(
                ["bash", "-e", "-c", api + lookup], check=True, capture_output=True,
                env=dict(os.environ, GITHUB_OUTPUT=str(output), GITHUB_REPOSITORY="org/repo",
                         GITHUB_RUN_ID="21", GITHUB_RUN_ATTEMPT=str(attempt),
                         PR_HEAD="HEAD", GATE_STEP=self.marker, ERROR=error,
                         RUNS=json.dumps(dict(workflow_runs=runs, total_count=total or len(runs))),
                         JOBS=json.dumps(responses)),
            )
            return output.read_text().strip()

    def test_only_the_latest_build_counts_including_fallbacks_and_reruns(self):
        older_rerun = self.direct | dict(id=17, run_attempt=2, updated_at="2026-01-01T12:00:00Z")
        fallback = [self.nested, dict(name="ci gate", conclusion="success")]
        for later in (self.edit, older_rerun):
            for conclusion in ("failure", "cancelled"):
                with self.subTest(later=later, conclusion=conclusion):
                    failed = later | dict(conclusion=conclusion)
                    jobs = {(19, 1): [self.gate], (later["id"], later["run_attempt"]): [
                        (self.nested if later == self.edit else self.gate) | dict(conclusion=conclusion)]}
                    self.assertEqual(self.verify([self.direct, failed], jobs), "")
        # A newer successful build supersedes an earlier failure in either workflow.
        self.assertEqual(self.verify([self.direct | dict(conclusion="failure"), self.edit],
                                     {(20, 1): fallback}), "verified=true")
        self.assertEqual(self.verify([self.edit | dict(conclusion="failure"), older_rerun],
                                     {(17, 2): [self.gate | dict(completed_at=older_rerun["updated_at"])]}),
                         "verified=true")
        # A wrapper gate alone never proves that the underlying checks ran.
        self.assertEqual(self.verify([self.edit], {(20, 1): [self.gate]}), "")
        self.assertEqual(self.verify([self.edit], {(20, 1): [self.nested | dict(steps=[]), self.gate]}), "")

    def test_skip_only_edits_that_did_not_launch_checks(self):
        current = self.edit | dict(id=21, status="in_progress", conclusion=None)
        unrelated = self.edit | dict(path=".github/workflows/docs-site.yml", conclusion="failure")
        runs = [current, unrelated, self.edit, self.direct]
        jobs = {(19, 1): [self.gate], (20, 1): self.skipped}
        self.assertEqual(self.verify(runs, jobs), "verified=true")
        self.assertEqual(self.verify(runs, jobs, attempt=2), "")
        self.assertEqual(self.verify(runs), "")
        withdrawal = [dict(name="declaration", conclusion="failure"), self.skipped[1],
                      dict(name="ci gate", conclusion="failure")]
        invalid = self.edit | dict(conclusion="failure")
        self.assertEqual(self.verify([invalid, self.direct], jobs | {(20, 1): withdrawal}), "verified=true")
        self.assertEqual(self.verify([invalid, self.direct | dict(conclusion="failure")],
                                     jobs | {(20, 1): withdrawal}), "")
        self.assertEqual(self.verify([self.edit | dict(conclusion="cancelled"), self.direct], jobs), "")
        self.assertEqual(self.verify([invalid, self.direct],
                                     jobs | {(20, 1): [*withdrawal, self.nested | dict(conclusion="failure")]}), "")

    def test_incomplete_or_ambiguous_history_runs_checks(self):
        self.assertEqual(self.verify([self.direct]), "verified=true")
        self.assertEqual(self.verify([]), "")
        self.assertEqual(self.verify([self.direct], total=101), "")
        self.assertEqual(self.verify([self.direct], job_total=101), "")
        for error in ("runs?", "jobs"):
            self.assertEqual(self.verify([self.direct], error=error), "")
        for change in (dict(status="in_progress"), dict(conclusion="failure"), dict(conclusion="cancelled"),
                       dict(event="push"), dict(head_sha="other"), dict(run_attempt=3), dict(updated_at=None)):
            with self.subTest(change=change):
                self.assertEqual(self.verify([self.direct | change]), "")
        for updated in ("2026-01-01T10:00:00Z", "2026-01-01T10:30:00Z"):
            # A later metadata update cannot turn an old successful gate into a new build.
            newer = self.direct | dict(id=18, conclusion="failure", updated_at=updated)
            touched = self.direct | dict(updated_at="2026-01-01T10:30:00Z")
            self.assertEqual(self.verify([touched, newer]), "")

    def test_exact_merge_gate_is_required(self):
        gate = self.gate
        for jobs in ([], [gate, gate], [gate | dict(name="draft checks")],
                     [gate | dict(conclusion="failure")], [gate | dict(steps=[])],
                     [gate | dict(steps=[self.checked | dict(conclusion="skipped")])]):
            with self.subTest(jobs=jobs):
                self.assertEqual(self.verify([self.direct], {(19, 1): jobs}), "")
        for field in ("42", "main", "MERGE"):
            stale = self.checked | dict(name=self.marker.replace(field, "different"))
            self.assertEqual(self.verify([self.direct], {(19, 1): [gate | dict(steps=[stale])]}), "")


if __name__ == "__main__":
    unittest.main()
