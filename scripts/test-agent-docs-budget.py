"""Unit tests for scripts/check-agent-docs-budget.py."""

import importlib.util
from pathlib import Path
import subprocess
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().with_name("check-agent-docs-budget.py")
REPOSITORY = SCRIPT.parent.parent
SPEC = importlib.util.spec_from_file_location("check_agent_docs_budget", SCRIPT)
budget = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(budget)


class AgentDocsBudgetTests(unittest.TestCase):
    def test_repository_passes(self):
        self.assertEqual(budget.check_budget(REPOSITORY), [])
        result = subprocess.run(
            ["python3", "-B", str(SCRIPT)],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_rejects_oversized_agents_md(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            (root / "AGENTS.md").write_bytes(b"a" * (budget.DEFAULT_MAX_BYTES + 1))
            (root / "CLAUDE.md").write_bytes(b"b" * 100)
            result = subprocess.run(
                ["python3", "-B", str(SCRIPT), "--root", str(root)],
                capture_output=True,
                text=True,
                check=False,
            )
        self.assertEqual(result.returncode, 1)
        self.assertIn("AGENTS.md:", result.stderr)
        self.assertIn("exceeds budget", result.stderr)

    def test_rejects_oversized_claude_md(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            (root / "AGENTS.md").write_bytes(b"a" * 100)
            (root / "CLAUDE.md").write_bytes(b"b" * (budget.DEFAULT_MAX_BYTES + 1))
            errors = budget.check_budget(root)
        self.assertEqual(len(errors), 1)
        self.assertIn("CLAUDE.md:", errors[0])

    def test_allows_exact_budget_boundary(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            (root / "AGENTS.md").write_bytes(b"a" * budget.DEFAULT_MAX_BYTES)
            (root / "CLAUDE.md").write_bytes(b"b" * budget.DEFAULT_MAX_BYTES)
            self.assertEqual(budget.check_budget(root), [])

    def test_rejects_missing_file(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            (root / "AGENTS.md").write_bytes(b"a" * 10)
            errors = budget.check_budget(root)
        self.assertEqual(len(errors), 1)
        self.assertIn("CLAUDE.md: missing required instruction file", errors[0])


if __name__ == "__main__":
    unittest.main()
