#!/usr/bin/env python3
"""Exercise format changes against a local base tree without modifying the checkout."""

import json
import os
from pathlib import Path
import runpy
import shutil
import subprocess
import sys
import tempfile
import unittest


SCRIPT = Path(__file__).with_name("check-formats.py").resolve()


class FormatChanges(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.addCleanup(os.chdir, Path.cwd())
        os.chdir(directory.name)
        Path("scripts").mkdir()
        self.script = Path("scripts") / SCRIPT.name
        shutil.copyfile(SCRIPT, self.script)
        self.formats = runpy.run_path(str(self.script))
        self.lock = self.formats["LOCK"]
        self.capture(1)
        self.write_lock({})
        subprocess.run(["git", "init", "-q"], check=True)
        subprocess.run(["git", "add", self.lock], check=True)
        self.base = subprocess.check_output(["git", "write-tree"], text=True).strip()

    def capture(self, version):
        root = self.formats["FIXTURES"] / f"v{version}"
        root.mkdir(parents=True)
        for files in self.formats["VECTORS"].values():
            for name in files:
                (root / name.format(v=version)).write_bytes(b"fixture")
        (root / "postgres-shielded.zseg").write_bytes(b"shielded")
        sql = self.formats["MIGRATIONS"] / f"{version:04}_canonical.sql"
        sql.parent.mkdir(parents=True, exist_ok=True)
        sql.write_text("SELECT 1;")

    def write_lock(self, versions):
        self.entries = {
            store: self.formats["fingerprint"](store, versions.get(store, 1))
            for store in self.formats["VECTORS"]
        }
        self.lock.write_text(json.dumps(self.entries))

    def check(self, error=None):
        result = subprocess.run(
            [sys.executable, self.script, "--base", self.base], capture_output=True, text=True
        )
        if error is None:
            self.assertEqual(result.returncode, 0, result.stderr)
        else:
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(error, result.stderr)

    def test_postgres_pins_each_segment_blob(self):
        blob = self.formats["FIXTURES"] / "v1/postgres-raw-block.zseg"
        blob.write_bytes(b"raw")
        self.check("postgres: DDL or golden fixture differs")
        self.write_lock({})
        self.assertIn(str(blob), self.entries["postgres"]["files"])
        blob.unlink()
        self.check("postgres: DDL or golden fixture differs")

    def test_digest_changes_require_a_version_even_after_repinning(self):
        self.check()
        for store in self.entries:
            with self.subTest(store=store):
                path = Path(next(iter(self.entries[store]["files"])))
                saved = path.read_bytes()
                path.write_bytes(b"changed")
                self.check(f"{store}: DDL or golden fixture differs")
                self.write_lock({})
                self.check(f"{store}: format changed")
                path.write_bytes(saved)
                self.write_lock({})

    def test_upgrade_preserves_old_vectors_and_names_the_rebuilt_projection(self):
        self.capture(2)
        versions = {"postgres": 2, "wallet": 2, "state-bundle": 2}
        self.write_lock(versions)
        self.check("wallet: declare projection-rebuild")
        fragment = Path(".changes/unreleased/changed-123.yaml")
        fragment.parent.mkdir(parents=True)
        fragment.write_text("body: Rebuild Explorer.\ncustom:\n    Upgrade: projection-rebuild\n")
        subprocess.run(["git", "add", fragment], check=True)
        self.check("wallet: declare projection-rebuild")
        fragment.write_text("body: Rebuild the wallet.\ncustom:\n    Upgrade: projection-rebuild\n")
        self.check("state-bundle: declare the artifact rebuild")
        self.entries["state-bundle"]["upgrade"] = "rebuild"
        self.lock.write_text(json.dumps(self.entries))
        self.check()
        (self.formats["FIXTURES"] / "v1/wallet.json").write_bytes(b"rewritten")
        self.write_lock(versions)
        self.check("wallet: preserve")


if __name__ == "__main__":
    unittest.main()
