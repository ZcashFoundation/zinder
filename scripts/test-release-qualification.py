"""Exercise the release gate without sending any requests to GitHub."""

import importlib.util
import unittest
from pathlib import Path
from unittest.mock import patch

spec = importlib.util.spec_from_file_location(
    "qualification", Path(__file__).with_name("check-release-qualification.py")
)
qualification = importlib.util.module_from_spec(spec)
spec.loader.exec_module(qualification)


class ReleaseQualification(unittest.TestCase):
    def setUp(self):
        self.repo = "example/zinder"
        self.sha = "a" * 40
        self.tag = "v1.0.0"
        self.workflow = "live-tests.yml"
        self.run = {
            "id": 73,
            "run_attempt": 2,
            "event": "push",
            "path": ".github/workflows/live-tests.yml",
            "repository": {"full_name": self.repo},
            "head_repository": {"full_name": self.repo},
            "head_sha": self.sha,
            "head_branch": "main",
            "status": "completed",
            "conclusion": "success",
        }
        self.jobs = [
            dict(name=f"live regtest ({node})", run_id=73, run_attempt=2,
                 head_sha=self.sha, conclusion="success")
            for node in ("zebra", "zakura")
        ]

    def check(self, *runs):
        with patch.object(qualification, "api", side_effect=[
            {"workflow_runs": runs or [self.run]}, {"jobs": self.jobs}
        ]) as api:
            ready = qualification.check_workflow(self.repo, self.sha, self.tag, self.workflow)
            self.assertIn(f"head_sha={self.sha}", api.call_args_list[0].args[0])
            if ready:
                self.assertIn("/runs/73/attempts/2/jobs", api.call_args.args[0])
            return ready

    def test_existing_or_manually_recovered(self):
        self.assertTrue(self.check())
        self.assertTrue(self.check(dict(self.run, event="workflow_dispatch", head_branch=self.tag)))
        self.assertFalse(self.check(dict(self.run, status="queued", conclusion=None)))

    def test_wrong_source(self):
        for change in (dict(head_branch="feature"), dict(event="pull_request"),
                       dict(event="schedule"), dict(head_sha="b" * 40), dict(path="other.yml"),
                       dict(head_repository={"full_name": "fork/zinder"}), dict(head_repository=None),
                       dict(event="workflow_dispatch", head_branch="v0.9.0")):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "no qualifying"):
                self.check(self.run | change)

    def test_new_failure_is_not_hidden_by_older_success(self):
        for outcome in ("cancelled", "failure", "skipped"):
            with self.assertRaisesRegex(ValueError, outcome):
                self.check(dict(self.run, id=74, conclusion=outcome), self.run)

    def test_rechecks_earlier_results_while_waiting(self):
        with patch.dict(qualification.os.environ, GITHUB_REPOSITORY=self.repo, GITHUB_REF_NAME=self.tag), \
             patch.object(qualification.sys, "argv", ["check", self.sha]), \
             patch.object(qualification.time, "sleep") as sleep, \
             patch.object(qualification, "check_workflow",
                          side_effect=[True, False, True, ValueError("rerun failed")]):
            with self.assertRaisesRegex(ValueError, "rerun failed"):
                qualification.main()
            sleep.assert_called_once()

    def test_incomplete_or_mixed_results(self):
        for change in (dict(run_id=72), dict(run_attempt=1), dict(head_sha="b" * 40),
                       dict(conclusion="skipped"), dict(conclusion="failure"), dict(name="other")):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "zakura"):
                self.check_jobs([self.jobs[0], self.jobs[1] | change])
        for jobs in (self.jobs[:1], self.jobs * 2):
            with self.assertRaises(ValueError):
                self.check_jobs(jobs)

    def check_jobs(self, jobs):
        with patch.object(self, "jobs", jobs):
            self.check()

    def test_parity_requires_the_sapling_boundary(self):
        self.workflow = "parity-compat.yml"
        self.run["path"] = f".github/workflows/{self.workflow}"
        for node, job in zip(("zebra", "zakura"), self.jobs):
            job["name"] = f"parity diff (regtest, {node})"
        with self.assertRaisesRegex(ValueError, "zebra-sapling-boundary"):
            self.check()

    def test_ci_gate_alone_cannot_replace_the_sdk_check(self):
        self.workflow = "ci-pr.yml"
        self.run["path"] = f".github/workflows/{self.workflow}"
        self.jobs[0]["name"] = "ci gate"
        with self.assertRaisesRegex(ValueError, "public SDK packages"):
            self.check()


if __name__ == "__main__":
    unittest.main()
