"""Plant files that reach into another crate and check each is rejected."""

import importlib.util
from pathlib import Path
import subprocess
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().with_name("check-crate-file-boundary.py")
SPEC = importlib.util.spec_from_file_location("check_crate_file_boundary", SCRIPT)
boundary = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(boundary)

MANIFEST = '[package]\nname = "{name}"\nversion = "0.1.0"\nedition = "2024"\n'


class PlantedWorkspace(unittest.TestCase):
    """A workspace with `crates/a`, `crates/b`, and `crates/a/nested`."""

    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.root = Path(self.directory.name)
        self.members = {
            "a": self.root / "crates/a",
            "b": self.root / "crates/b",
            "nested": self.root / "crates/a/nested",
        }
        for name, directory in self.members.items():
            self.write(directory.relative_to(self.root) / "Cargo.toml", MANIFEST.format(name=name))
            self.write(directory.relative_to(self.root) / "src/lib.rs", "")
        self.write(
            "Cargo.toml",
            '[workspace]\nmembers = ["crates/a", "crates/b", "crates/a/nested"]\n'
            'resolver = "3"\n',
        )
        self.write("crates/b/fixtures/block.json", "{}")
        self.write("crates/a/fixtures/block.json", "{}")
        self.write("docs/page.md", "")

    def tearDown(self):
        self.directory.cleanup()

    def write(self, relative, text):
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def errors(self, relative, source, scanners=frozenset()):
        self.write(relative, source)
        saved = set(boundary.WORKSPACE_SCANNERS)
        boundary.WORKSPACE_SCANNERS.clear()
        boundary.WORKSPACE_SCANNERS.update(scanners)
        try:
            return boundary.check(boundary.Workspace(self.root, self.members))
        finally:
            boundary.WORKSPACE_SCANNERS.clear()
            boundary.WORKSPACE_SCANNERS.update(saved)

    def assert_rejected(self, relative, source, expected):
        self.assertEqual(self.errors(relative, source), [expected])

    def test_path_attribute_into_another_crate(self):
        self.assert_rejected(
            "crates/a/tests/acceptance.rs",
            '#[path = "../../b/src/lib.rs"]\nmod shared;\n',
            "crates/a/tests/acceptance.rs:1 includes ../../b/src/lib.rs, outside crates/a",
        )

    def test_include_macros_into_another_crate(self):
        for macro in ("include", "include_str", "include_bytes"):
            with self.subTest(macro=macro):
                self.assert_rejected(
                    "crates/a/src/lib.rs",
                    f'const X: &str = {macro}!("../../b/fixtures/block.json");\n',
                    "crates/a/src/lib.rs:1 includes ../../b/fixtures/block.json, outside crates/a",
                )

    def test_include_split_across_lines(self):
        self.assert_rejected(
            "crates/a/tests/integration/blocks.rs",
            'fn f() {\n    let x = include_str!(\n        "../../../b/fixtures/block.json"\n'
            "    );\n}\n",
            "crates/a/tests/integration/blocks.rs:3 includes ../../../b/fixtures/block.json, "
            "outside crates/a",
        )

    def test_include_relative_to_the_manifest_directory(self):
        self.assert_rejected(
            "crates/a/tests/integration/version.rs",
            "fn f() {\n    let x = include_str!(concat!(\n"
            '        env!("CARGO_MANIFEST_DIR"),\n        "/../b/fixtures/block.json"\n'
            "    ));\n}\n",
            "crates/a/tests/integration/version.rs:4 includes /../b/fixtures/block.json, "
            "outside crates/a",
        )

    def test_include_with_brackets_and_cfg_attr_path(self):
        self.assert_rejected(
            "crates/a/src/lib.rs",
            'const X: &str = include_str!["../../b/fixtures/block.json"];\n',
            "crates/a/src/lib.rs:1 includes ../../b/fixtures/block.json, outside crates/a",
        )
        self.assert_rejected(
            "crates/a/src/lib.rs",
            '#[cfg_attr(test, path = "../../b/src/lib.rs")]\nmod shared;\n',
            "crates/a/src/lib.rs:1 includes ../../b/src/lib.rs, outside crates/a",
        )

    def test_multi_line_cfg_attr_and_manifest_include(self):
        self.assertEqual(
            self.errors(
                "crates/a/src/lib.rs",
                '#[cfg_attr(\n    test,\n    path = "../../../../outside.rs"\n)]\nmod shared;\n'
                "const X: &str = include_str!(concat!(\n    env!(\n"
                '        "CARGO_MANIFEST_DIR"\n    ),\n    "//../../../outside.json"\n));\n',
            ),
            [
                "crates/a/src/lib.rs:3 includes ../../../../outside.rs, outside crates/a",
                "crates/a/src/lib.rs:10 includes //../../../outside.json, outside crates/a",
            ],
        )

    def test_comments_inside_an_include_keep_it_an_include(self):
        self.assertEqual(
            self.errors(
                "crates/a/src/lib.rs",
                'const X: &str = include_str!(/* fixture */ "../../../../outside.json");\n'
                "const Y: &str = include_str!( // fixture\n"
                '    "../../../../outside.json"\n);\n',
            ),
            [
                "crates/a/src/lib.rs:1 includes ../../../../outside.json, outside crates/a",
                "crates/a/src/lib.rs:3 includes ../../../../outside.json, outside crates/a",
            ],
        )

    def test_include_paths_with_spaces_are_resolved(self):
        self.assert_rejected(
            "crates/a/src/lib.rs",
            'const X: &str = include_str!("../../b/fixtures/block one.json");\n',
            "crates/a/src/lib.rs:1 includes ../../b/fixtures/block one.json, outside crates/a",
        )

    def test_absolute_include_is_outside_the_crate(self):
        self.assert_rejected(
            "crates/a/src/lib.rs",
            'const X: &str = include_str!("/etc/zinder/zinder.toml");\n',
            "crates/a/src/lib.rs:1 includes /etc/zinder/zinder.toml, outside crates/a",
        )

    def test_c_string_literals_keep_the_tokenizer_in_step(self):
        source = (
            'fn f() { g(c"", 0); }\nconst X: &str = include_str!("../../b/fixtures/block.json");\n'
            'fn h() { g(cr#"a"b"#, 0); }\nconst Y: &str = include_str!("../../b/src/lib.rs");\n'
        )
        self.assertEqual(
            self.errors("crates/a/src/lib.rs", source),
            [
                "crates/a/src/lib.rs:2 includes ../../b/fixtures/block.json, outside crates/a",
                "crates/a/src/lib.rs:4 includes ../../b/src/lib.rs, outside crates/a",
            ],
        )

    def test_include_into_a_nested_member(self):
        self.assert_rejected(
            "crates/a/src/lib.rs",
            'const X: &str = include_str!("../nested/src/lib.rs");\n',
            "crates/a/src/lib.rs:1 includes ../nested/src/lib.rs, outside crates/a",
        )

    def test_include_above_the_workspace(self):
        self.assert_rejected(
            "crates/a/src/lib.rs",
            'const X: &str = include_str!("../../../../outside.json");\n',
            "crates/a/src/lib.rs:1 includes ../../../../outside.json, outside crates/a",
        )

    def test_runtime_path_relative_to_the_crate(self):
        self.assert_rejected(
            "crates/a/tests/acceptance.rs",
            'fn f() {\n    let p = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))\n'
            '        .join("../b/fixtures/block.json");\n}\n',
            "crates/a/tests/acceptance.rs:3 names ../b/fixtures/block.json, "
            "a path inside crates/b",
        )

    def test_runtime_path_relative_to_the_workspace_root(self):
        source = 'const SOURCE: &str = r#"crates/b/src/lib.rs"#;\n'
        self.assert_rejected(
            "crates/a/tests/acceptance.rs",
            source,
            "crates/a/tests/acceptance.rs:1 names crates/b/src/lib.rs, a path inside crates/b",
        )
        self.assertEqual(
            self.errors("crates/a/tests/acceptance.rs", source, {"crates/a/tests/acceptance.rs"}),
            [],
        )

    def test_runtime_path_with_a_dot_prefix_or_manifest_slash(self):
        self.assert_rejected(
            "crates/a/tests/acceptance.rs",
            'const SOURCE: &str = "./crates/b/src/lib.rs";\n',
            "crates/a/tests/acceptance.rs:1 names ./crates/b/src/lib.rs, a path inside crates/b",
        )
        self.assert_rejected(
            "crates/a/tests/acceptance.rs",
            'const SOURCE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../b/src/lib.rs");\n',
            "crates/a/tests/acceptance.rs:1 names /../b/src/lib.rs, a path inside crates/b",
        )

    def test_scanner_entry_that_names_no_other_crate_is_stale(self):
        self.assertEqual(
            self.errors(
                "crates/a/tests/acceptance.rs",
                'const SOURCE: &str = "crates/a/src/lib.rs";\n',
                {"crates/a/tests/acceptance.rs"},
            ),
            [
                "crates/a/tests/acceptance.rs is listed in WORKSPACE_SCANNERS "
                "but names no other crate's path"
            ],
        )

    def test_own_crate_workspace_files_and_comments_are_accepted(self):
        source = "\n".join((
            '#[path = "../fixtures/helper.rs"]',
            "mod helper;",
            'const OWN: &str = include_str!("../fixtures/block.json");',
            'const MANIFEST: &str = include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/fixtures/block.json"));',
            'const DOCS: &str = include_str!("../../../docs/page.md");',
            'const QUOTE: char = \'"\';',
            "fn lifetime<'a>(text: &'a str) -> &'a str { text }",
            '// include_str!("../../b/fixtures/block.json")',
            '/// [link](../../b/src/lib.rs) and "crates/b/src/lib.rs"',
            '/* outer /* "../../b/src/lib.rs" */ "crates/b/src/lib.rs" */',
            'const MESSAGE: &str = "see crates/b for details";',
            'const ESCAPED: &str = "quote \\" then ../../b/src/lib.rs";',
            'const ABSOLUTE: &str = "/etc/zinder/zinder.toml";',
            'const URL: &str = "https://example.com/crates/b/src/lib.rs";',
            "",
        ))
        self.write("crates/a/src/helper.rs", "")
        self.assertEqual(self.errors("crates/a/src/lib.rs", source), [])

    def test_command_reports_a_planted_include(self):
        self.write(
            "crates/b/tests/acceptance.rs",
            'const X: &str = include_str!("../../a/fixtures/block.json");\n',
        )
        result = subprocess.run(
            ["python3", "-B", str(SCRIPT), "--root", str(self.root)],
            capture_output=True, text=True, check=False,
        )
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn(
            "crate file boundary rejected: crates/b/tests/acceptance.rs:1 includes "
            "../../a/fixtures/block.json, outside crates/b",
            result.stderr,
        )


class RepositoryWorkspace(unittest.TestCase):
    def test_workspace_passes(self):
        result = subprocess.run(
            ["python3", "-B", str(SCRIPT)], capture_output=True, text=True, check=False
        )
        self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == "__main__":
    unittest.main()
