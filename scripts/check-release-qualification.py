"""Require successful CI and node jobs for the commit being published."""

import json
import os
import subprocess
import sys
import time

REQUIRED = {
    "ci-pr.yml": {"ci gate", "public SDK packages"},
    "live-tests.yml": {"live regtest (zebra)", "live regtest (zakura)"},
    "parity-compat.yml": {
        "parity diff (regtest, zebra)",
        "parity diff (regtest, zebra-sapling-boundary)",
        "parity diff (regtest, zakura)",
    },
}


def api(path):
    return json.loads(subprocess.check_output(["gh", "api", path], timeout=30))


def check_workflow(repo, commit, tag, workflow):
    root = f"repos/{repo}/actions"
    runs = api(f"{root}/workflows/{workflow}/runs?head_sha={commit}&per_page=100")
    # Only a push to main or a deliberate dispatch on main or this tag can
    # qualify. PR merge refs, other branches and scheduled networks cannot.
    candidates = [
        run for run in runs["workflow_runs"]
        if run["repository"]["full_name"] == repo
        and (run["head_repository"] or {}).get("full_name") == repo
        and run["path"] == f".github/workflows/{workflow}"
        and run["head_sha"] == commit
        and (
            (run["event"] == "push" and run["head_branch"] == "main")
            or (run["event"] == "workflow_dispatch" and run["head_branch"] in ("main", tag))
        )
    ]
    if not candidates:
        raise ValueError(f"{workflow} has no qualifying run on {commit}. Dispatch it on {tag}.")
    run = max(candidates, key=lambda r: r["id"])
    run_id, attempt = run["id"], run["run_attempt"]
    label = f"{workflow} run {run_id}, attempt {attempt}"
    if run["status"] != "completed":
        print(f"Waiting for {label}", flush=True)
        return False
    if run["conclusion"] != "success":
        raise ValueError(f"{label} ended with {run['conclusion']}. Rerun all jobs on {commit}.")

    jobs = api(f"{root}/runs/{run_id}/attempts/{attempt}/jobs?per_page=100")
    for name in sorted(REQUIRED[workflow]):
        matches = [job for job in jobs["jobs"] if job["name"] == name]
        if len(matches) != 1 or not (
            matches[0]["run_id"] == run_id
            and matches[0]["run_attempt"] == attempt
            and matches[0]["head_sha"] == commit
            and matches[0]["conclusion"] == "success"
        ):
            raise ValueError(f"{label} lacks a successful '{name}' on {commit}. Rerun all jobs.")
    print(f"Verified {label} on {commit}", flush=True)
    return True


def main():
    repo = os.environ["GITHUB_REPOSITORY"]
    tag = os.environ["GITHUB_REF_NAME"]
    commit = sys.argv[1]
    # Recheck the latest attempts together in case a run restarted while
    # another workflow was pending. The job timeout bounds the wait.
    while True:
        ready = [check_workflow(repo, commit, tag, workflow) for workflow in REQUIRED]
        if all(ready):
            return
        time.sleep(30)


if __name__ == "__main__":
    try:
        main()
    except ValueError as error:
        sys.exit(f"Release qualification failed: {error}")
