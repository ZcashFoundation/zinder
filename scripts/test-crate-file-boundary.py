"""Build a scratch workspace that reaches into another crate and check that
`check-crate-file-boundary.py` rejects each read the compiler recorded.

The scratch workspace lives under the repository's ignored `.tmp/` with its
own `[workspace]`, so it never becomes a member of the repository's
workspace.
"""

import importlib.util
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time
import unittest

SCRIPT = Path(__file__).resolve().with_name("check-crate-file-boundary.py")
REPOSITORY = SCRIPT.parent.parent

MANIFEST = '[package]\nname = "{name}"\nversion = "0.1.0"\nedition = "2024"\npublish = false\n'
WORKSPACE = (
    '[workspace]\nmembers = ["crates/a", "crates/b"]\nresolver = "3"\n'
)

FILES = {
    "Cargo.toml": WORKSPACE,
    # A test target whose root file belongs to crate B.
    "crates/a/Cargo.toml": MANIFEST.format(name="a")
    + '\n[[test]]\nname = "borrowed"\npath = "../b/tests/borrowed.rs"\n',
    "crates/b/tests/borrowed.rs": "#[test]\nfn borrowed() {}\n",
    "crates/b/Cargo.toml": MANIFEST.format(name="b"),
    "docs/page.md": "workspace page\n",
    "crates/b/fixtures/block one.json": "{}\n",
    "crates/b/fixtures/linked.json": "{}\n",
    "crates/b/fixtures/unit-test.json": "{}\n",
    "crates/b/src/helper.rs": "pub const HELPER: u8 = 1;\n",
    "crates/b/build.rs": "fn main() {}\n",
    "crates/b/examples/demo.rs": "fn main() {}\n",
    # rustc resolves an inline module's `#[path]` from this directory.
    "crates/a/tests/inline/.keep": "",
    # Escapes, whitespace before the bang, a comment inside the call, and a
    # manifest-relative path: forms a text scan has to imitate.
    "crates/a/src/lib.rs": (
        "/// A workspace file, which every crate may read.\n"
        'pub const DOCS: &str = include_str!("../../../docs/page.md");\n'
        "/// Crate B's fixture.\n"
        'pub const BLOCK: &str = include_str ! (/* fixture */ "../../b/fixtures/blo\\x63k one.json");\n'
        "/// Crate B's fixture through a link inside crate A.\n"
        'pub const LINKED: &str = include_str!("../fixtures/linked.json");\n'
        "#[cfg(test)]\n"
        "mod tests {\n"
        "    /// Read only when the library compiles for its unit tests.\n"
        '    pub const UNIT: &str = include_str!("../../b/fixtures/unit-test.json");\n'
        "}\n"
    ),
    "crates/a/tests/acceptance.rs": (
        "mod inline {\n"
        '    #[path = "../../../b/src/helper.rs"]\n'
        "    pub mod helper;\n"
        "}\n"
        "#[test]\n"
        "fn reads() {\n"
        '    let manifest = include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/../b/Cargo.toml"));\n'
        "    assert!(!manifest.is_empty() && inline::helper::HELPER == 1);\n"
        "}\n"
    ),
    "crates/b/src/lib.rs": (
        "/// B's own fixture.\n"
        'pub const BLOCK: &str = include_str!("../fixtures/block one.json");\n'
    ),
}

EXPECTED = [
    "a target a reads crates/b/fixtures/block one.json, a file of b",
    "a target a reads crates/b/fixtures/linked.json, a file of b",
    "a target a reads crates/b/fixtures/unit-test.json, a file of b",
    "a target acceptance reads crates/b/Cargo.toml, a file of b",
    "a target acceptance reads crates/b/src/helper.rs, a file of b",
    "a target borrowed compiles crates/b/tests/borrowed.rs, a file of b",
]


def missing(target, compilation):
    return (
        f"{target} has no current dep-info for its {compilation} compilation; "
        "run `cargo check --workspace --all-targets --all-features` first"
    )


class ScratchWorkspace(unittest.TestCase):
    def setUp(self):
        scratch = REPOSITORY / ".tmp"
        scratch.mkdir(exist_ok=True)
        self.root = Path(tempfile.mkdtemp(prefix="crate-file-boundary-", dir=scratch))
        self.addCleanup(shutil.rmtree, self.root)
        written = time.time() - 100
        for relative, text in FILES.items():
            path = self.root / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding="utf-8")
            os.utime(path, (written, written))
        (self.root / "crates/a/fixtures").mkdir()
        (self.root / "crates/a/fixtures/linked.json").symlink_to("../../b/fixtures/linked.json")
        # Pin both directories so a user's Cargo configuration cannot move
        # the build outside the scratch workspace.
        target = str(self.root / "target")
        self.environment = os.environ | {"CARGO_TARGET_DIR": target, "CARGO_BUILD_BUILD_DIR": target}

    def cargo_check(self, *targets):
        subprocess.run(
            ["cargo", "check", "--quiet", "--offline", *(targets or ["--all-targets"])],
            cwd=self.root, env=self.environment, check=True,
        )

    def boundary_check(self):
        result = subprocess.run(
            ["python3", "-B", str(SCRIPT), "--manifest-path", str(self.root / "Cargo.toml")],
            cwd=self.root, env=self.environment, capture_output=True, text=True, check=False,
        )
        prefix = "crate file boundary rejected: "
        errors = [line.removeprefix(prefix) for line in result.stderr.splitlines() if line.startswith(prefix)]
        return result.returncode, errors

    def test_rejects_each_read_the_compiler_recorded(self):
        self.cargo_check()
        self.assertEqual(self.boundary_check(), (1, EXPECTED))

    def test_stale_dep_info_does_not_count_and_a_rebuild_passes(self):
        self.cargo_check()
        built = time.time() - 50
        for dep_info in (self.root / "target").rglob("*.d"):
            os.utime(dep_info, (built, built))
        # Fixing crate A without rebuilding leaves its violations only in
        # dep-info older than its sources, which describes an earlier build.
        (self.root / "crates/a/Cargo.toml").write_text(MANIFEST.format(name="a"), encoding="utf-8")
        (self.root / "crates/a/src/lib.rs").write_text(
            '/// A workspace file.\npub const DOCS: &str = include_str!("../../../docs/page.md");\n',
            encoding="utf-8",
        )
        (self.root / "crates/a/tests/acceptance.rs").write_text(
            "#[test]\nfn reads() {}\n", encoding="utf-8",
        )
        self.assertEqual(
            self.boundary_check(),
            (1, [
                missing("a target a", "normal"),
                missing("a target a", "test"),
                missing("a target acceptance", "test"),
            ]),
        )
        self.cargo_check()
        self.assertEqual(self.boundary_check(), (0, []))

    def test_a_library_build_does_not_cover_test_compilations(self):
        # The library's unit tests, integration tests, and the read under
        # `cfg(test)` never compile, so the check cannot vouch for them.
        self.cargo_check("--lib")
        self.assertEqual(self.boundary_check(), (1, sorted([
            "a target a reads crates/b/fixtures/block one.json, a file of b",
            "a target a reads crates/b/fixtures/linked.json, a file of b",
            "a target borrowed compiles crates/b/tests/borrowed.rs, a file of b",
            missing("a target a", "test"),
            missing("a target acceptance", "test"),
            missing("b target b", "test"),
            missing("b target borrowed", "test"),
            missing("b target demo", "normal"),
        ])))

    def test_fails_without_a_build(self):
        code, errors = self.boundary_check()
        self.assertEqual(code, 1)
        self.assertIn(missing("a target a", "normal"), errors)
        self.assertIn(missing("b target b", "test"), errors)


def load_check():
    specification = importlib.util.spec_from_file_location("crate_file_boundary", SCRIPT)
    module = importlib.util.module_from_spec(specification)
    specification.loader.exec_module(module)
    return module


class FingerprintLayouts(unittest.TestCase):
    """Name a compilation from either of Cargo's build directory layouts."""

    def setUp(self):
        self.check = load_check()
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root)

    def unit(self, dep_info, fingerprint, name):
        dep_info = self.root / dep_info
        dep_info.parent.mkdir(parents=True, exist_ok=True)
        dep_info.write_text("", encoding="utf-8")
        fingerprint = self.root / fingerprint
        fingerprint.mkdir(parents=True, exist_ok=True)
        for file in (name, f"{name}.json", f"dep-{name}", "invoked.timestamp"):
            (fingerprint / file).write_text("", encoding="utf-8")
        return dep_info

    def test_build_directory_layout(self):
        normal = self.unit("build/a/1/out/a-1.d", "build/a/1/fingerprint", "lib-a")
        test = self.unit("build/a/2/out/a-2.d", "build/a/2/fingerprint", "test-lib-a")
        self.assertEqual(self.check.compilation(normal), self.check.NORMAL)
        self.assertEqual(self.check.compilation(test), self.check.TEST)

    def test_deps_layout(self):
        normal = self.unit("deps/a-1.d", ".fingerprint/a-1", "lib-a")
        test = self.unit("deps/acceptance-2.d", ".fingerprint/a-2", "test-integration-test-acceptance")
        self.assertEqual(self.check.compilation(normal), self.check.NORMAL)
        self.assertEqual(self.check.compilation(test), self.check.TEST)

    def test_unknown_layout_names_no_compilation(self):
        dep_info = self.root / "elsewhere/a-1.d"
        dep_info.parent.mkdir(parents=True)
        dep_info.write_text("", encoding="utf-8")
        self.assertIsNone(self.check.compilation(dep_info))


if __name__ == "__main__":
    unittest.main()
