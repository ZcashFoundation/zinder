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
    "crates/a/Cargo.toml": MANIFEST.format(name="a"),
    "crates/b/Cargo.toml": MANIFEST.format(name="b"),
    "docs/page.md": "workspace page\n",
    "crates/b/fixtures/block one.json": "{}\n",
    "crates/b/src/helper.rs": "pub const HELPER: u8 = 1;\n",
    # rustc resolves an inline module's `#[path]` from this directory.
    "crates/a/tests/inline/.keep": "",
    # Escapes, whitespace before the bang, a comment inside the call, and a
    # manifest-relative path: forms a text scan has to imitate.
    "crates/a/src/lib.rs": (
        "/// A workspace file, which every crate may read.\n"
        'pub const DOCS: &str = include_str!("../../../docs/page.md");\n'
        "/// Crate B's fixture.\n"
        'pub const BLOCK: &str = include_str ! (/* fixture */ "../../b/fixtures/blo\\x63k one.json");\n'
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
    "a target acceptance reads crates/b/Cargo.toml, a file of b",
    "a target acceptance reads crates/b/src/helper.rs, a file of b",
]


class ScratchWorkspace(unittest.TestCase):
    def setUp(self):
        scratch = REPOSITORY / ".tmp"
        scratch.mkdir(exist_ok=True)
        self.root = Path(tempfile.mkdtemp(prefix="crate-file-boundary-", dir=scratch))
        self.addCleanup(shutil.rmtree, self.root)
        for relative, text in FILES.items():
            path = self.root / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding="utf-8")
        self.environment = {
            key: value for key, value in os.environ.items()
            if not key.startswith(("CARGO_TARGET_DIR", "CARGO_BUILD_TARGET_DIR", "CARGO_BUILD_BUILD_DIR"))
        }

    def cargo_check(self):
        subprocess.run(
            ["cargo", "check", "--quiet", "--offline", "--all-targets"],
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

    def test_accepts_own_and_workspace_files_and_skips_stale_dep_info(self):
        self.cargo_check()
        # Fixing the sources without rebuilding leaves the violations only in
        # dep-info older than the sources, which describes an earlier build.
        time.sleep(1.1)
        (self.root / "crates/a/src/lib.rs").write_text(
            '/// A workspace file.\npub const DOCS: &str = include_str!("../../../docs/page.md");\n',
            encoding="utf-8",
        )
        (self.root / "crates/a/tests/acceptance.rs").write_text(
            "#[test]\nfn reads() {}\n", encoding="utf-8",
        )
        code, errors = self.boundary_check()
        self.assertEqual((code, errors), (0, []))
        self.cargo_check()
        self.assertEqual(self.boundary_check(), (0, []))

    def test_fails_without_a_build(self):
        code, errors = self.boundary_check()
        self.assertEqual(code, 1)
        self.assertEqual(len(errors), 1)
        self.assertIn("no current dep-info for a workspace target", errors[0])


if __name__ == "__main__":
    unittest.main()
