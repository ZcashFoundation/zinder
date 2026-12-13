"""Plant boundary-breaking dependency edges and check that each is rejected."""

import copy
import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().with_name("check-dependency-boundary.py")
REPOSITORY = SCRIPT.parent.parent
SPEC = importlib.util.spec_from_file_location("check_dependency_boundary", SCRIPT)
boundary = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(boundary)

METADATA = json.loads(subprocess.check_output([
    "cargo", "metadata", "--format-version", "1", "--no-deps",
    "--manifest-path", str(REPOSITORY / "Cargo.toml"),
]))


def package(metadata, name):
    return next(entry for entry in metadata["packages"] if entry["name"] == name)


def with_edge(source, target, kind=None, optional=False, platform=None):
    """The workspace metadata with one more dependency edge."""
    metadata = copy.deepcopy(METADATA)
    package(metadata, source)["dependencies"].append({
        "name": target,
        "kind": kind,
        "optional": optional,
        "target": platform,
        "path": str(Path(package(metadata, target)["manifest_path"]).parent),
    })
    return metadata


class WorkspaceGraph(unittest.TestCase):
    def assert_rejected(self, metadata, *expected):
        errors = boundary.check(metadata)
        for error in expected:
            self.assertIn(error, errors)

    def test_workspace_passes(self):
        self.assertEqual(boundary.check(METADATA), [])
        result = subprocess.run(
            ["python3", "-B", str(SCRIPT)], capture_output=True, text=True, check=False
        )
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_command_fails_on_a_planted_edge(self):
        with tempfile.NamedTemporaryFile("w", suffix=".json") as planted:
            json.dump(with_edge("zinder-store", "zinder-explorer"), planted)
            planted.flush()
            result = subprocess.run(
                ["python3", "-B", str(SCRIPT), "--metadata", planted.name],
                capture_output=True, text=True, check=False,
            )
        self.assertEqual(result.returncode, 1)
        self.assertIn("rule 2: zinder-store -> zinder-explorer", result.stderr)

    def test_published_crate_rejects_a_private_dependency(self):
        self.assert_rejected(
            with_edge("zinder-client", "zinder-store", kind="build"),
            "rule 1: zinder-client -> zinder-store",
            "rule 1: zinder-client -> zinder-segments",
        )

    def test_core_rejects_an_integration_through_optional_target_edges(self):
        self.assert_rejected(
            with_edge("zinder-source", "zinder-materialized-views", optional=True,
                      platform="cfg(unix)"),
            "rule 2: zinder-source -> zinder-materialized-views",
            "rule 2: zinder-runtime -> zinder-materialized-views",
            "rule 2: zinder-ingest -> zinder-materialized-views",
            "rule 3: zinder-compat-cipherscan -> zinder-materialized-views",
        )

    def test_integration_rejects_another_integration(self):
        self.assert_rejected(
            with_edge("zinder-compat-cipherscan", "zinder-compat-lightwalletd"),
            "rule 3: zinder-compat-cipherscan -> zinder-compat-lightwalletd",
        )

    def test_integration_rejects_a_service_other_than_the_serving_api(self):
        self.assert_rejected(
            with_edge("zinder-explorer", "zinder-ingest"),
            "rule 3: zinder-explorer -> zinder-ingest",
        )

    def test_integration_accepts_its_own_product_and_the_serving_api(self):
        metadata = with_edge("zinder-explorer", "zinder-materializer")
        package(metadata, "zinder-compat-cipherscan")["dependencies"].append(
            {"name": "zinder-query", "kind": None}
        )
        self.assertEqual(boundary.check(metadata), [])

    def test_core_service_rejects_another_role(self):
        self.assert_rejected(
            with_edge("zinder-ingest", "zinder-query"),
            "rule 4: zinder-ingest -> zinder-query",
        )

    def test_only_the_composition_root_composes_roles(self):
        self.assert_rejected(
            with_edge("zinder-runtime", "zinder"),
            "rule 4: zinder-runtime -> zinder",
        )
        self.assert_rejected(
            with_edge("zinder-explorer", "zinder"),
            "rule 3: zinder-explorer -> zinder",
        )

    def test_every_core_service_is_a_role_crate(self):
        boundary.ROLE_CRATES.discard("zinder-query")
        try:
            self.assert_rejected(METADATA, "core service zinder-query is not a role crate")
        finally:
            boundary.ROLE_CRATES.add("zinder-query")

    def test_integration_names_a_product(self):
        tiers = dict(boundary.PACKAGES)
        boundary.PACKAGES["zinder-compat-cipherscan"] = (boundary.INTEGRATION, None)
        try:
            self.assert_rejected(METADATA, "integration zinder-compat-cipherscan names no product")
        finally:
            boundary.PACKAGES.clear()
            boundary.PACKAGES.update(tiers)

    def test_a_tool_does_not_depend_on_another_tool(self):
        self.assert_rejected(
            with_edge("zinder-bench", "zinder-testkit"),
            "rule 5: zinder-bench -> zinder-testkit",
        )

    def test_path_dependency_outside_the_workspace_is_rejected(self):
        metadata = copy.deepcopy(METADATA)
        package(metadata, "zinder-store")["dependencies"].append(
            {"name": "private-store", "kind": None, "path": "/elsewhere/private-store"}
        )
        self.assert_rejected(
            metadata, "zinder-store has a path dependency on private-store outside the workspace"
        )

    def test_outside_path_named_like_a_member_is_rejected(self):
        metadata = copy.deepcopy(METADATA)
        package(metadata, "zinder-store")["dependencies"].append({
            "name": "zinder-client",
            "rename": "client",
            "kind": None,
            "path": "/elsewhere/zinder-client",
        })
        self.assert_rejected(
            metadata, "zinder-store has a path dependency on zinder-client outside the workspace"
        )

    def test_renamed_dependency_is_checked_by_package_name(self):
        metadata = with_edge("zinder-store", "zinder-explorer")
        package(metadata, "zinder-store")["dependencies"][-1]["rename"] = "views"
        self.assert_rejected(metadata, "rule 2: zinder-store -> zinder-explorer")

    def test_path_exception_needs_a_tier(self):
        original = boundary.PATH_EXCEPTIONS.copy()
        boundary.PATH_EXCEPTIONS["zinder-retired"] = "crates/zinder-retired"
        try:
            self.assert_rejected(METADATA, "zinder-retired has a path exception but no tier")
        finally:
            boundary.PATH_EXCEPTIONS.clear()
            boundary.PATH_EXCEPTIONS.update(original)

    def test_nothing_depends_on_a_tool(self):
        self.assert_rejected(
            with_edge("zinder-query", "zinder-testkit"),
            "rule 5: zinder-query -> zinder-testkit",
        )
        self.assertEqual(boundary.check(with_edge("zinder-query", "zinder-testkit", "dev")), [])

    def test_tier_fixes_the_directory(self):
        metadata = copy.deepcopy(METADATA)
        explorer = package(metadata, "zinder-explorer")
        explorer["manifest_path"] = explorer["manifest_path"].replace(
            "/services/zinder-explorer/", "/crates/zinder-explorer/"
        )
        self.assert_rejected(
            metadata,
            "zinder-explorer is in tier integration but sits at crates/zinder-explorer, "
            "outside services/",
            "role crate zinder-explorer must live under services/",
        )

    def test_a_package_at_the_workspace_root_is_misplaced(self):
        metadata = copy.deepcopy(METADATA)
        package(metadata, "zinder-store")["manifest_path"] = str(REPOSITORY / "Cargo.toml")
        self.assert_rejected(metadata, "zinder-store is in tier core but sits at ., outside crates/")

    def test_every_package_has_a_tier(self):
        metadata = copy.deepcopy(METADATA)
        package(metadata, "zinder-store")["name"] = "zinder-unclassified"
        self.assert_rejected(
            metadata,
            "zinder-unclassified has no tier in scripts/check-dependency-boundary.py",
            "zinder-store has a tier but is not a workspace package",
        )

    def test_role_crate_must_be_a_service(self):
        tiers = dict(boundary.PACKAGES)
        boundary.PACKAGES["zinder-explorer"] = (boundary.TOOL, None)
        boundary.PATH_EXCEPTIONS["zinder-explorer"] = "services/zinder-explorer"
        try:
            self.assert_rejected(
                METADATA, "role crate zinder-explorer must be a core-service or integration package"
            )
        finally:
            boundary.PACKAGES.clear()
            boundary.PACKAGES.update(tiers)
            del boundary.PATH_EXCEPTIONS["zinder-explorer"]


if __name__ == "__main__":
    unittest.main()
