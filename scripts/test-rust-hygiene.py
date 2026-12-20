#!/usr/bin/env python3
"""Unit tests for `scripts/_rust_hygiene.py`."""

from __future__ import annotations

from pathlib import Path
import sys
import unittest

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import _rust_hygiene as rh  # noqa: E402


class RustHygieneTests(unittest.TestCase):
    def test_cfg_test_attr_classification(self) -> None:
        self.assertTrue(rh.is_cfg_test_attr("#[cfg(test)]"))
        self.assertTrue(rh.is_cfg_test_attr("#[cfg(all(test, unix))]"))
        self.assertTrue(rh.is_cfg_test_attr('#[cfg(all(feature = "foo", test))]'))
        self.assertFalse(rh.is_cfg_test_attr("#[cfg(not(test))]"))
        self.assertFalse(rh.is_cfg_test_attr("#[cfg(all(not(test), unix))]"))
        self.assertFalse(rh.is_cfg_test_attr('#[cfg(any(test, feature = "foo"))]'))
        self.assertFalse(rh.is_cfg_test_attr('#[cfg(any(target_arch = "x86_64", test))]'))

    def test_cfg_test_struct_field_does_not_mask_following_production_code(self) -> None:
        source = (
            "struct Writer {\n"
            "    #[cfg(test)]\n"
            "    fault_hook: Option<fn()>,\n"
            "    real_field: usize,\n"
            "}\n"
            "fn open() {\n"
            "    let _ = Compressor::new(3);\n"
            "}\n"
        )
        prod_text = "\n".join(line for _, line in rh.production_lines(source))
        self.assertNotIn("fault_hook", prod_text)
        self.assertIn("real_field: usize,", prod_text)
        self.assertIn("Compressor::new(3)", prod_text)

    def test_cfg_test_enum_variant_and_match_arm_preserve_production(self) -> None:
        source = (
            "enum Mode {\n"
            "    #[cfg(test)]\n"
            "    Injected,\n"
            "    Normal,\n"
            "}\n"
            "fn handle(m: Mode) -> usize {\n"
            "    match m {\n"
            "        #[cfg(test)]\n"
            "        Mode::Injected => 0,\n"
            "        Mode::Normal => 1,\n"
            "    }\n"
            "}\n"
        )
        prod_text = "\n".join(line for _, line in rh.production_lines(source))
        self.assertNotIn("Injected", prod_text)
        self.assertIn("Normal,", prod_text)
        self.assertIn("Mode::Normal => 1,", prod_text)

    def test_cfg_not_test_remains_production(self) -> None:
        source = (
            "#[cfg(not(test))]\n"
            "fn prod_only() {\n"
            "    let _ = 42;\n"
            "}\n"
            "#[cfg(test)]\n"
            "fn test_only() {\n"
            "    let _ = 99;\n"
            "}\n"
        )
        prod_text = "\n".join(line for _, line in rh.production_lines(source))
        self.assertIn("fn prod_only()", prod_text)
        self.assertIn("let _ = 42;", prod_text)
        self.assertNotIn("fn test_only()", prod_text)
        self.assertNotIn("let _ = 99;", prod_text)

    def test_cfg_test_multiline_fn_and_where_clause_are_skipped(self) -> None:
        source = (
            "#[cfg(test)]\n"
            "fn helper<T>(\n"
            "    a: T,\n"
            "    b: usize,\n"
            ") -> usize\n"
            "where\n"
            "    T: Clone,\n"
            "{\n"
            "    let _ = a.clone();\n"
            "    b\n"
            "}\n"
            "fn after_helper() -> usize { 7 }\n"
        )
        prod_text = "\n".join(line for _, line in rh.production_lines(source))
        self.assertNotIn("fn helper", prod_text)
        self.assertNotIn("a.clone()", prod_text)
        self.assertIn("fn after_helper() -> usize { 7 }", prod_text)

    def test_braces_in_strings_do_not_break_cfg_test_mod(self) -> None:
        source = (
            "#[cfg(test)]\n"
            "mod tests {\n"
            '    const BRACE: &str = "}";\n'
            "    const CHAR_BRACE: char = '}';\n"
            "    fn inside() {}\n"
            "}\n"
            "fn outside() {}\n"
        )
        prod_text = "\n".join(line for _, line in rh.production_lines(source))
        self.assertNotIn("fn inside()", prod_text)
        self.assertIn("fn outside()", prod_text)

    def test_settled_supplement_writer_is_not_masked(self) -> None:
        writer = rh.REPOSITORY_ROOT / "crates/zinder-store/src/settled_supplement_segment/writer.rs"
        prod = rh.production_lines(writer.read_text(encoding="utf-8"))
        prod_text = "\n".join(line for _, line in prod)
        self.assertIn("Compressor::new(ZSTD_COMPRESSION_LEVEL)", prod_text)


if __name__ == "__main__":
    unittest.main()
