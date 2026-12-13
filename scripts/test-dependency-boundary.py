"""Plant boundary-breaking edges and references and check that each is rejected."""

import copy
import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
import textwrap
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

    def test_no_package_renames_a_service_dependency(self):
        metadata = copy.deepcopy(METADATA)
        package(metadata, "zinder-compat-cipherscan")["dependencies"].append(
            {"name": "zinder-query", "kind": None, "rename": "query"}
        )
        self.assert_rejected(
            metadata, "rule 4: zinder-compat-cipherscan renames its dependency on zinder-query"
        )

    def test_composition_root_does_not_rename_a_role(self):
        metadata = copy.deepcopy(METADATA)
        package(metadata, "zinder")["dependencies"].append(
            {"name": "zinder-explorer", "kind": None, "rename": "explorer"}
        )
        self.assert_rejected(metadata, "rule 4: zinder renames its dependency on zinder-explorer")

    def test_every_core_service_is_a_started_role(self):
        metadata = copy.deepcopy(METADATA)
        package(metadata, "zinder")["manifest_path"] = str(
            REPOSITORY / "services" / "zinder-missing" / "Cargo.toml"
        )
        self.assert_rejected(metadata, "zinder does not start core service zinder-query as a role")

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


class RoleStartup(unittest.TestCase):
    """Rule 4 over source: only the composition root names a role's runtime."""

    def workspace(self, root, sources):
        packages = []
        for name, files in sources.items():
            directory = root / ("services/" + name)
            for relative, text in files.items():
                path = directory / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(textwrap.dedent(text), encoding="utf-8")
            packages.append({
                "id": name,
                "name": name,
                "manifest_path": str(directory / "Cargo.toml"),
                "dependencies": [],
            })
        return boundary.Workspace({
            "workspace_root": str(root),
            "workspace_members": list(sources),
            "packages": packages,
        })

    def test_only_the_composition_root_names_a_role_runtime(self):
        with tempfile.TemporaryDirectory() as scratch:
            workspace = self.workspace(Path(scratch), {
                "zinder": {"src/lib.rs": """
                    fn start() { zinder_query::runtime::run_process_from_args("q", []); }
                """},
                "zinder-query": {"src/runtime/mod.rs": "pub fn run_process_from_args() {}"},
                "zinder-explorer": {
                    "src/lib.rs": """
                        use zinder_query::{
                            WalletQueryApi,
                            runtime::run_process_from_args,
                        };
                    """,
                    "src/alias.rs": "use zinder_query as query;",
                    "src/braced_alias.rs": "use zinder_query::{WalletQueryApi, self as q};",
                    "src/braced_glob.rs": "use zinder_query::{WalletQueryApi, *};",
                    "src/leading_glob.rs": "use zinder_query::{ *, WalletQueryApi };",
                    "src/glob.rs": "use zinder_query::*;",
                    "src/serving_tests.rs": "use zinder_query::runtime::QueryConfig;",
                    "src/grpc/tests/mod.rs": "use zinder_query::runtime::QueryConfig;",
                    "tests/acceptance.rs": "use zinder_query::runtime::run_process_from_args;",
                },
                "zinder-bench": {"src/main.rs": "use zinder_query::runtime::run_process_from_args;"},
            })
            roles = boundary.role_crates(workspace)
            self.assertEqual(roles, {"zinder-query"})
            self.assertEqual(
                boundary.check_runtime_references(workspace, roles),
                [
                    "rule 4: services/zinder-explorer/src/alias.rs aliases zinder_query",
                    "rule 4: services/zinder-explorer/src/braced_alias.rs aliases zinder_query",
                    "rule 4: services/zinder-explorer/src/braced_glob.rs glob-imports zinder_query",
                    "rule 4: services/zinder-explorer/src/glob.rs glob-imports zinder_query",
                    "rule 4: services/zinder-explorer/src/leading_glob.rs glob-imports zinder_query",
                    "rule 4: services/zinder-explorer/src/lib.rs names zinder_query::runtime",
                ],
            )


if __name__ == "__main__":
    unittest.main()
