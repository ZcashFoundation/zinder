"""Build a scratch workspace that reaches into another crate and check that
`check-crate-file-boundary.py` rejects each read the compiler recorded.

The scratch workspace lives under the repository's ignored `.tmp/` with its
own `[workspace]`, so it never becomes a member of the repository's
workspace.
"""

import os
from pathlib import Path
import shutil
import subprocess
import tempfile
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
    # A binary that shares the library's name.
    "crates/b/src/main.rs": "fn main() {}\n",
    "crates/b/fixtures/build.json": "{}\n",
    "crates/a/build.rs": 'fn main() {\n    let _ = include_str!("../b/fixtures/build.json");\n}\n',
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
    "a lib target a reads crates/b/fixtures/block one.json, a file of b",
    "a lib target a reads crates/b/fixtures/linked.json, a file of b",
    "a lib target a reads crates/b/fixtures/unit-test.json, a file of b",
    "a test target acceptance reads crates/b/Cargo.toml, a file of b",
    "a test target acceptance reads crates/b/src/helper.rs, a file of b",
    "a test target borrowed compiles crates/b/tests/borrowed.rs, a file of b",
    "a test target borrowed reads crates/b/tests/borrowed.rs, a file of b",
    "a custom-build target build-script-build reads crates/b/fixtures/build.json, a file of b",
]


def missing(target, compilation):
    return (
        f"{target} was not compiled for its {compilation} compilation; "
        "the check needs `cargo check --workspace --all-targets --all-features`"
    )


class ScratchWorkspace(unittest.TestCase):
    maxDiff = None

    def setUp(self):
        scratch = REPOSITORY / ".tmp"
        scratch.mkdir(exist_ok=True)
        self.root = Path(tempfile.mkdtemp(prefix="crate-file-boundary-", dir=scratch))
        self.addCleanup(shutil.rmtree, self.root)
        for relative, text in FILES.items():
            self.write(relative, text)
        (self.root / "crates/a/fixtures").mkdir()
        (self.root / "crates/a/fixtures/linked.json").symlink_to("../../b/fixtures/linked.json")
        # Pin both directories so a user's Cargo configuration cannot move
        # the build outside the scratch workspace.
        target = str(self.root / "target")
        self.environment = os.environ | {"CARGO_TARGET_DIR": target, "CARGO_BUILD_BUILD_DIR": target}

    def write(self, relative, text):
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def boundary_check(self, *build):
        command = ["python3", "-B", str(SCRIPT), "--manifest-path", str(self.root / "Cargo.toml")]
        result = subprocess.run(
            [*command, *(["--", *build] if build else [])],
            cwd=self.root, env=self.environment, capture_output=True, text=True, check=False,
        )
        prefix = "crate file boundary rejected: "
        errors = [line.removeprefix(prefix) for line in result.stderr.splitlines() if line.startswith(prefix)]
        return result.returncode, errors

    def test_rejects_each_read_the_compiler_recorded(self):
        self.assertEqual(self.boundary_check(), (1, sorted(EXPECTED)))

    def test_passes_once_each_read_is_removed(self):
        self.assertEqual(self.boundary_check()[0], 1)
        self.write("crates/a/Cargo.toml", MANIFEST.format(name="a"))
        self.write("crates/a/build.rs", "fn main() {}\n")
        self.write(
            "crates/a/src/lib.rs",
            '/// A workspace file.\npub const DOCS: &str = include_str!("../../../docs/page.md");\n',
        )
        self.write("crates/a/tests/acceptance.rs", "#[test]\nfn reads() {}\n")
        self.assertEqual(self.boundary_check(), (0, []))

    def test_a_library_build_does_not_cover_test_compilations(self):
        # The library's unit tests, the integration tests, and the example
        # never compile, so the check cannot vouch for them.
        self.assertEqual(self.boundary_check("--workspace", "--lib"), (1, sorted([
            "a lib target a reads crates/b/fixtures/block one.json, a file of b",
            "a lib target a reads crates/b/fixtures/linked.json, a file of b",
            "a custom-build target build-script-build reads crates/b/fixtures/build.json, a file of b",
            "a test target borrowed compiles crates/b/tests/borrowed.rs, a file of b",
            missing("a lib target a", "test"),
            missing("a test target acceptance", "test"),
            missing("b lib target b", "test"),
            missing("b test target borrowed", "test"),
            missing("b bin target b", "normal"),
            missing("b bin target b", "test"),
            missing("b example target demo", "normal"),
        ])))

    def test_a_library_unit_does_not_cover_a_binary_of_the_same_name(self):
        # `--lib --tests` compiles library b both ways but binary b only
        # under `cfg(test)`.
        code, errors = self.boundary_check("--workspace", "--lib", "--tests")
        self.assertEqual(code, 1)
        self.assertIn(missing("b bin target b", "normal"), errors)
        self.assertNotIn(missing("b lib target b", "normal"), errors)
        self.assertNotIn(missing("b lib target b", "test"), errors)


if __name__ == "__main__":
    unittest.main()
