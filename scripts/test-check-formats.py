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
CONSUMERS = ("block_summary", "recent_transactions")


class FormatChanges(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.addCleanup(os.chdir, Path.cwd())
        os.chdir(directory.name)
        Path("scripts").mkdir()
        self.script = Path("scripts") / SCRIPT.name
        shutil.copyfile(SCRIPT, self.script)
        shutil.copy(SCRIPT.parents[1] / ".changie.yaml", ".")
        Path(".changes/unreleased").mkdir(parents=True)
        shutil.copy(SCRIPT.parents[1] / ".changes/header.tpl.md", ".changes")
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
        for name in CONSUMERS:
            (root / f"view-{name}.json").write_bytes(b"view")
        (root / "postgres-shielded.zseg").write_bytes(b"shielded")

    def write_lock(self, versions):
        self.entries = {
            store: self.formats["fingerprint"](store, versions.get(store, 1))
            for store in [*self.formats["VECTORS"], *(f"view:{name}" for name in CONSUMERS)]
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

    def test_postgres_upgrade_preserves_the_original_checkpoint(self):
        baseline = self.entries["postgres"]["files"]
        self.capture(2)
        self.write_lock({"postgres": 2})
        self.check()
        for path in map(Path, baseline):
            with self.subTest(path=path):
                original = path.read_bytes()
                path.write_bytes(b"rewritten")
                self.write_lock({"postgres": 2})
                self.check(f"postgres: preserve {path}")
                path.write_bytes(original)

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

    def test_canonical_manifest_and_store_headers_are_pinned(self):
        manifest = self.formats["FIXTURES"] / "v1/canonical-construction-manifest.v1.json"
        self.assertIn(str(manifest), self.entries["canonical"]["files"])
        headers = self.formats["FIXTURES"] / "v1/store-headers.json"
        self.assertIn(str(headers), self.entries["store-headers"]["files"])
        manifest.write_bytes(b"tampered")
        self.check("canonical: DDL or golden fixture differs")
        manifest.write_bytes(b"fixture")
        headers.write_bytes(b"tampered")
        self.check("store-headers: DDL or golden fixture differs")

    def declare_rebuild(self, projection, upgrade="projection-rebuild"):
        fragment = Path(".changes/unreleased/changed-123.yaml")
        fragment.parent.mkdir(parents=True, exist_ok=True)
        fragment.write_text(
            "kind: changed\ntime: 2026-07-21T13:04:21Z\n"
            f"body: |\n  Rebuild {projection}.\n"
            f'custom:\n  Bump: minor\n  PR: "123"\n  Upgrade: {upgrade}\n'
        )
        subprocess.run(["git", "add", fragment], check=True)

    def test_only_custom_upgrade_and_the_body_declare_a_rebuild(self):
        root = self.formats["FIXTURES"]
        shutil.copytree(root / "v1", root / "v2")
        self.write_lock({"wallet": 2})
        error = "wallet: declare projection-rebuild"
        self.declare_rebuild("wallet.\n  Upgrade: projection-rebuild\n  Keep a backup", "compatible")
        self.check(error)
        self.declare_rebuild("Explorer", "projection-rebuild # wallet")
        self.check(error)
        self.declare_rebuild("wallet", '"projection-rebuild" # rebuild required')
        self.check()

    def test_consumer_bump_requires_only_its_own_named_rebuild(self):
        updated = self.formats["FIXTURES"] / "v2/view-block_summary.json"
        updated.parent.mkdir()
        updated.write_bytes(b"new schema")
        self.write_lock({"view:block_summary": 2})
        self.check("view:block_summary: declare projection-rebuild")
        self.declare_rebuild("Explorer recent_transactions")
        self.check("view:block_summary: declare projection-rebuild")
        self.declare_rebuild("Explorer block_summary", upgrade="compatible")
        self.check("view:block_summary: declare projection-rebuild")
        self.declare_rebuild("Explorer block_summary")
        self.check()
        (self.formats["FIXTURES"] / "v1/view-block_summary.json").write_bytes(b"changed")
        self.write_lock({"view:block_summary": 2})
        self.check("view:block_summary: preserve")

    def test_consumer_bump_does_not_cover_container_changes(self):
        root = self.formats["FIXTURES"]
        shutil.copytree(root / "v1", root / "v2")
        self.declare_rebuild("Explorer block_summary")
        for filename in ("views.json", "views-manifest.json"):
            with self.subTest(filename=filename):
                shared = root / "v1" / filename
                shared.write_bytes(b"new container")
                self.write_lock({"view:block_summary": 2})
                self.check("views: format changed")
                shared.write_bytes(b"fixture")
                (root / "v2" / filename).write_bytes(b"new container")
                self.write_lock({"views": 2})
                self.check()

    def test_upgrade_preserves_old_vectors_and_names_the_rebuilt_projection(self):
        self.capture(2)
        versions = {"postgres": 2, "wallet": 2, "state-bundle": 2}
        self.write_lock(versions)
        self.check("wallet: declare projection-rebuild")
        self.declare_rebuild("Explorer")
        self.check("wallet: declare projection-rebuild")
        self.declare_rebuild("the wallet")
        self.check("state-bundle: declare the artifact rebuild")
        self.entries["state-bundle"]["upgrade"] = "rebuild"
        self.lock.write_text(json.dumps(self.entries))
        self.check()
        (self.formats["FIXTURES"] / "v1/wallet.json").write_bytes(b"rewritten")
        self.write_lock(versions)
        self.check("wallet: preserve")

    def set_cargo_version(self, version, commit_base=False):
        Path("Cargo.toml").write_text(f'[workspace.package]\nversion = "{version}"\n')
        if commit_base:
            subprocess.run(["git", "add", "Cargo.toml", self.lock], check=True)
            self.base = subprocess.check_output(["git", "write-tree"], text=True).strip()

    def write_combined_postgres_base(self, version="0.44.0"):
        self.write_lock({})
        combined = dict(self.entries)
        pg_files = {**combined["postgres"]["files"], **combined["postgres-wallet"]["files"]}
        pg_files = dict(sorted(pg_files.items()))
        checksums = "".join(f"{sha}  {path}\n" for path, sha in pg_files.items())
        import hashlib

        combined["postgres"] = {
            "version": 1,
            "sha256": hashlib.sha256(checksums.encode()).hexdigest(),
            "files": pg_files,
        }
        del combined["postgres-wallet"]
        self.lock.write_text(json.dumps(combined))
        self.set_cargo_version(version, commit_base=True)
        self.write_lock({})

    def test_prebeta_pure_postgres_wallet_split_passes_without_fragment(self):
        self.write_combined_postgres_base("0.44.0")
        self.check()

    def test_frozen_rejects_postgres_wallet_split(self):
        self.write_combined_postgres_base("1.0.0-beta.0")
        self.check("postgres: format changed, bump the version by one")

    def test_prebeta_split_with_changed_bytes_requires_matching_fragment(self):
        self.write_combined_postgres_base("0.44.0")
        wallet_sql = self.formats["FIXTURES"] / "v1/postgres-wallet.sql"
        wallet_sql.write_bytes(b"updated wallet schema")
        self.write_lock({})
        self.check("postgres-wallet: declare projection-rebuild")
        self.declare_rebuild("wallet")
        self.check()

        canonical_sql = self.formats["FIXTURES"] / "v1/postgres.sql"
        canonical_sql.write_bytes(b"updated canonical schema")
        self.write_lock({})
        self.check("postgres: pre-beta v1 format changed, declare canonical-rebuild")
        self.declare_rebuild("canonical", upgrade="canonical-rebuild")
        # Wallet still needs projection-rebuild too; add a second fragment.
        wallet_frag = Path(".changes/unreleased/changed-124.yaml")
        wallet_frag.write_text(
            "kind: changed\ntime: 2026-07-21T13:04:22Z\n"
            "body: |\n  Rebuild wallet.\n"
            'custom:\n  Bump: minor\n  PR: "124"\n  Upgrade: projection-rebuild\n'
        )
        subprocess.run(["git", "add", wallet_frag], check=True)
        self.check()

    def test_prebeta_canonical_and_artifact_v1_change_requires_canonical_rebuild(self):
        self.set_cargo_version("0.44.0", commit_base=True)
        for store in (
            "canonical",
            "postgres",
            "store-headers",
            "state-bundle",
            "recovery-archive",
            "edge-snapshot",
        ):
            with self.subTest(store=store):
                path = Path(next(iter(self.entries[store]["files"])))
                saved = path.read_bytes()
                path.write_bytes(b"prebeta v1 change")
                self.write_lock({})
                self.check(f"{store}: pre-beta v1 format changed, declare canonical-rebuild")
                self.declare_rebuild(store, upgrade="canonical-rebuild")
                self.check()
                # Clean up fragment and restore fixture for next subtest.
                frag = Path(".changes/unreleased/changed-123.yaml")
                subprocess.run(["git", "rm", "-f", "-q", frag], check=True)
                path.write_bytes(saved)
                self.write_lock({})

    def test_prebeta_postgres_wallet_v1_change_requires_wallet_projection_rebuild(self):
        self.set_cargo_version("0.44.0", commit_base=True)
        wallet_sql = self.formats["FIXTURES"] / "v1/postgres-wallet.sql"
        wallet_sql.write_bytes(b"prebeta wallet change")
        self.write_lock({})
        self.check("postgres-wallet: declare projection-rebuild")
        self.declare_rebuild("Explorer")
        self.check("postgres-wallet: declare projection-rebuild")
        self.declare_rebuild("PostgreSQL wallet")
        self.check()

    def test_prebeta_rejects_v2_bump_and_upgrade_metadata_changes(self):
        self.set_cargo_version("0.44.0", commit_base=True)
        self.capture(2)
        self.write_lock({"postgres": 2})
        self.check("postgres: pre-beta baseline must stay at v1")
        self.write_lock({})
        self.entries["state-bundle"]["upgrade"] = "rebuild"
        self.lock.write_text(json.dumps(self.entries))
        self.check("state-bundle: do not change upgrade metadata")

    def test_release_prep_0_44_to_1_0_beta_is_frozen(self):
        self.set_cargo_version("0.44.0", commit_base=True)
        self.set_cargo_version("1.0.0-beta.0", commit_base=False)
        path = self.formats["FIXTURES"] / "v1/canonical.json"
        path.write_bytes(b"changed")
        self.write_lock({})
        self.declare_rebuild("canonical", upgrade="canonical-rebuild")
        self.check("canonical: format changed, bump the version by one")

    def test_post_freeze_1_0_beta_to_1_0_beta_is_frozen(self):
        self.set_cargo_version("1.0.0-beta.0", commit_base=True)
        path = self.formats["FIXTURES"] / "v1/postgres-wallet.sql"
        path.write_bytes(b"changed")
        self.write_lock({})
        self.declare_rebuild("wallet")
        self.check("postgres-wallet: format changed, bump the version by one")

    def test_v1_git_tag_freezes_0_x_baseline(self):
        self.set_cargo_version("0.44.0", commit_base=True)
        commit = subprocess.check_output(
            ["git", "commit-tree", self.base, "-m", "base"],
            env={
                **os.environ,
                "GIT_AUTHOR_NAME": "test",
                "GIT_AUTHOR_EMAIL": "test@example.com",
                "GIT_COMMITTER_NAME": "test",
                "GIT_COMMITTER_EMAIL": "test@example.com",
            },
            text=True,
        ).strip()
        subprocess.run(["git", "update-ref", "refs/tags/v1.0.0-beta.0", commit], check=True)
        path = self.formats["FIXTURES"] / "v1/postgres.sql"
        path.write_bytes(b"changed")
        self.write_lock({})
        self.declare_rebuild("postgres", upgrade="canonical-rebuild")
        self.check("postgres: format changed, bump the version by one")

    def test_frozen_postgres_wallet_v1_to_v2_independent_of_postgres(self):
        self.set_cargo_version("1.0.0-beta.0", commit_base=True)
        self.capture(2)
        self.write_lock({"postgres-wallet": 2})
        self.check("postgres-wallet: declare projection-rebuild")
        self.declare_rebuild("Explorer")
        self.check("postgres-wallet: declare projection-rebuild")
        self.declare_rebuild("PostgreSQL wallet")
        self.check()
        (self.formats["FIXTURES"] / "v1/postgres-wallet.sql").write_bytes(b"rewritten")
        self.write_lock({"postgres-wallet": 2})
        self.check("postgres-wallet: preserve")


if __name__ == "__main__":
    unittest.main()
