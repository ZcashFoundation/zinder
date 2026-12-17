"""Check that `check-read-conformance-selection.py` rejects each way a shared
read conformance case can go missing or reach the wrong CI job, and that it
lists each lane with the arguments of the step that runs it."""

from pathlib import Path
import subprocess
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().with_name("check-read-conformance-selection.py")
WORKFLOW = SCRIPT.parent.parent / ".github" / "workflows" / "ci-pr.yml"
PREFIX = "zinder-query::acceptance integration::read_conformance::"
UNRELATED = "zinder-query::acceptance integration::light_wallet::serves_a_tip"
SHARED = {
    "canonical_cases": ["answers_ranges", "keeps_its_fence"],
    "chain_event_cases": ["pages_events"],
    "chain_index_cases": ["serves_a_pin"],
    "coverage_cases": ["reports_coverage"],
}
# Families only the persistent engines register, with one case each.
PERSISTENT = {
    "wallet_cases": "pages_outputs",
    "sealed_segment_cases": "seals_a_segment",
    "store_lineage_cases": "refuses_a_replaced_store_cursor",
    "spent_output_cases": "reads_spent_outputs",
    "follow_blocks_cases": "rewinds_to_the_common_ancestor",
}
SCOPED = [f"{engine}::{family}::{case}" for family, case in PERSISTENT.items()
          for engine in ("rocksdb", "postgres")] + [
    "rocksdb::stateless_serving_cases::continues_a_cursor",
    "postgres::chain_index_mempool::serves_the_writer_mempool",
    # A test directly in an engine's module checks that engine alone.
    "rocksdb::admits_a_secondary",
]
POSTGRES_STEP = "      - name: Test (PostgreSQL 18 driver)"
QUERY_PACKAGE = " | package(=zinder-query)"


def suite():
    """Returns the inventory and the two lane selections of a passing suite."""
    names = [f"{engine}::{family}::{case}" for engine in ("in_memory", "rocksdb", "postgres")
             for family, cases in SHARED.items() for case in cases] + SCOPED
    lanes = {"ci": {name for name in names if not name.startswith("postgres::")}}
    lanes["ci-postgres"] = set(names) - lanes["ci"]
    return set(names), lanes


class SelectionCheck(unittest.TestCase):
    def setUp(self):
        self.scratch = tempfile.TemporaryDirectory()
        self.addCleanup(self.scratch.cleanup)

    def write(self, name, tests):
        path = Path(self.scratch.name, name)
        path.write_text("".join(f"{PREFIX}{test}\n" for test in sorted(tests)) + UNRELATED + "\n")
        return str(path)

    def check(self, inventory, lanes):
        return subprocess.run(
            ["python3", "-B", SCRIPT, "check", "--suite-root", self.scratch.name,
             self.write("inventory", inventory),
             self.write("ci", lanes["ci"]), self.write("ci-postgres", lanes["ci-postgres"])],
            capture_output=True, text=True, check=False)

    def assert_faults(self, inventory, lanes, *faults):
        outcome = self.check(inventory, lanes)
        self.assertEqual(outcome.returncode, 1, outcome.stderr)
        self.assertEqual(outcome.stderr.splitlines(), list(faults))

    def test_a_suite_every_engine_runs_in_its_lane_passes(self):
        outcome = self.check(*suite())
        self.assertEqual(outcome.returncode, 0, outcome.stderr)
        self.assertIn("2 canonical_cases", outcome.stdout)

    def test_a_case_removed_from_one_engine_fails(self):
        inventory, lanes = suite()
        removed = "postgres::canonical_cases::answers_ranges"
        inventory.discard(removed)
        lanes["ci-postgres"].discard(removed)
        self.assert_faults(inventory, lanes, f"No test for {removed}")

    def test_a_case_its_lane_omits_fails(self):
        inventory, lanes = suite()
        for lane, test in (("ci-postgres", "postgres::chain_index_cases::serves_a_pin"),
                           ("ci", "in_memory::chain_event_cases::pages_events")):
            with self.subTest(lane=lane):
                selected = dict(lanes, **{lane: lanes[lane] - {test}})
                self.assert_faults(inventory, selected, f"{lane} omits {test}")

    def test_a_lane_that_filters_out_the_query_package_fails(self):
        inventory, lanes = suite()
        outcome = self.check(inventory, dict(lanes, **{"ci-postgres": set()}))
        self.assertEqual(outcome.returncode, 1, outcome.stderr)
        self.assertEqual(len(outcome.stderr.splitlines()), len(lanes["ci-postgres"]))
        self.assertIn("ci-postgres omits postgres::canonical_cases::keeps_its_fence",
                      outcome.stderr.splitlines())

    def test_a_case_in_the_other_lane_fails(self):
        inventory, lanes = suite()
        misrouted = "rocksdb::canonical_cases::keeps_its_fence"
        self.assert_faults(
            inventory, {"ci": lanes["ci"] - {misrouted}, "ci-postgres": lanes["ci-postgres"] | {misrouted}},
            f"ci omits {misrouted}", f"ci-postgres selects {misrouted}")

    def test_an_empty_required_family_fails(self):
        inventory, lanes = suite()
        kept = {name for name in inventory if "::chain_index_cases::" not in name}
        self.assert_faults(kept, {lane: selected & kept for lane, selected in lanes.items()},
                           "No engine registers a chain_index_cases case")

    def test_a_new_family_must_run_on_every_engine_or_be_scoped(self):
        inventory, lanes = suite()
        added = "rocksdb::damage_cases::refuses_a_gap"
        self.assert_faults(inventory | {added}, dict(lanes, ci=lanes["ci"] | {added}),
                           "No test for in_memory::damage_cases::refuses_a_gap",
                           "No test for postgres::damage_cases::refuses_a_gap")

    def test_driver_tests_have_to_be_registered_and_selected(self):
        postgres = Path(self.scratch.name, "postgres")
        postgres.mkdir()
        (postgres / "query_counts.rs").write_text('#[tokio::test(flavor = "multi_thread")]\n')
        (postgres / "fixture.rs").write_text("struct Fixture;\n")
        inventory, lanes = suite()
        self.assert_faults(inventory, lanes, "No engine registers a query_counts case")
        case = "postgres::query_counts::batches_ids"
        inventory.add(case)
        self.assert_faults(inventory, lanes, f"ci-postgres omits {case}")
        lanes["ci-postgres"].add(case)
        outcome = self.check(inventory, lanes)
        self.assertEqual(outcome.returncode, 0, outcome.stderr)

    def test_scoped_families_stay_on_their_engines(self):
        inventory, lanes = suite()
        leaked = "in_memory::stateless_serving_cases::continues_a_cursor"
        self.assert_faults(inventory | {leaked}, dict(lanes, ci=lanes["ci"] | {leaked}),
                           "in_memory registers stateless_serving_cases, which runs only on rocksdb")
        dropped = "rocksdb::stateless_serving_cases::continues_a_cursor"
        self.assert_faults(inventory - {dropped}, dict(lanes, ci=lanes["ci"] - {dropped}),
                           "No engine registers a stateless_serving_cases case")

    def test_both_persistent_engines_must_exercise_segment_sealing(self):
        inventory, lanes = suite()
        removed = "postgres::sealed_segment_cases::seals_a_segment"
        self.assert_faults(inventory - {removed},
                           dict(lanes, **{"ci-postgres": lanes["ci-postgres"] - {removed}}),
                           f"No test for {removed}")

    def test_persistent_engine_families_stay_paired_and_off_the_in_memory_reader(self):
        inventory, lanes = suite()
        for family, case in PERSISTENT.items():
            rocksdb, postgres, in_memory = (f"{engine}::{family}::{case}"
                                            for engine in ("rocksdb", "postgres", "in_memory"))
            with self.subTest(family=family, dropped="rocksdb"):
                self.assert_faults(inventory - {rocksdb},
                                   dict(lanes, ci=lanes["ci"] - {rocksdb}),
                                   f"No test for {rocksdb}")
            with self.subTest(family=family, dropped="postgres"):
                self.assert_faults(inventory - {postgres},
                                   dict(lanes, **{"ci-postgres": lanes["ci-postgres"] - {postgres}}),
                                   f"No test for {postgres}")
            with self.subTest(family=family, leaked="in_memory"):
                self.assert_faults(inventory | {in_memory},
                                   dict(lanes, ci=lanes["ci"] | {in_memory}),
                                   f"in_memory registers {family}, which runs only on postgres, rocksdb")
            with self.subTest(family=family, emptied=True):
                kept = inventory - {rocksdb, postgres}
                self.assert_faults(kept, {lane: selected & kept for lane, selected in lanes.items()},
                                   f"No engine registers a {family} case")

    def test_a_test_outside_any_engine_fails(self):
        inventory, lanes = suite()
        stray = "sqlite::canonical_cases::answers_ranges"
        self.assert_faults(inventory | {stray}, lanes, f"{stray} belongs to no engine with a lane")

    def test_unreadable_lists_fail(self):
        inventory, lanes = suite()
        outcome = self.check(set(), lanes)
        self.assertEqual(outcome.returncode, 2, outcome.stderr)
        repeated = Path(self.write("repeated", inventory))
        repeated.write_text(repeated.read_text() * 2)
        outcome = subprocess.run(
            ["python3", "-B", SCRIPT, "check", repeated, self.write("ci", lanes["ci"]),
             self.write("ci-postgres", lanes["ci-postgres"])],
            capture_output=True, text=True, check=False)
        self.assertEqual(outcome.returncode, 2, outcome.stderr)


class LaneArguments(unittest.TestCase):
    def setUp(self):
        self.scratch = tempfile.TemporaryDirectory()
        self.addCleanup(self.scratch.cleanup)

    def lane_args(self, lane, workflow=WORKFLOW):
        return subprocess.run(["python3", "-B", SCRIPT, "lane-args", workflow, lane],
                              capture_output=True, text=True, check=False)

    def edited(self, old, new):
        text = WORKFLOW.read_text()
        self.assertEqual(text.count(old), 1, old)
        path = Path(self.scratch.name, "ci-pr.yml")
        path.write_text(text.replace(old, new))
        return path

    def postgres_step(self):
        """Returns the PostgreSQL 18 driver step of the workflow."""
        text = WORKFLOW.read_text()
        start = text.index(POSTGRES_STEP)
        return text[start:text.index("\n      - name:", start + 1)]

    def test_the_shards_select_the_ci_profile(self):
        outcome = self.lane_args("ci")
        self.assertEqual(outcome.returncode, 0, outcome.stderr)
        self.assertEqual(outcome.stdout.split("\0")[:-1], ["--profile=ci"])

    def test_required_steps_cannot_inherit_or_replace_their_shell(self):
        steps = (
            ("ci", "test", "Test (unit + integration)"),
            ("ci-postgres", "test-tiers", "Test (PostgreSQL 18 driver)"),
            ("ci", "test-tiers", "Check configured nextest selectors"),
            ("ci", "dependencies", "Test read conformance selection policy"),
            ("ci", "dependencies", "Test deployment admission"),
        )
        workflow = WORKFLOW.read_text()
        shell = "bash -c 'true' {0}"
        for lane, job, name in steps:
            header = f"      - name: {name}\n"
            pinned = header + "        shell: bash\n"
            self.assertEqual(workflow.count(pinned), 1)
            for scope, key, indent in (("job", f"  {job}:\n", "    "), ("workflow", "jobs:\n", "")):
                with self.subTest(step=name, scope=scope):
                    defaults = f'{indent}defaults:\n{indent}  run:\n{indent}    shell: "{shell}"\n'
                    override = key + defaults if indent else defaults + key
                    path = self.edited(key, override)
                    control = self.lane_args(lane, path)
                    self.assertEqual(control.returncode, 0, control.stderr)
                    path.write_text(path.read_text().replace(pinned, header))
                    outcome = self.lane_args(lane, path)
                    self.assertEqual(outcome.returncode, 2, outcome.stdout)
                    self.assertIn("shell: bash", outcome.stderr)
            with self.subTest(step=name, scope="step"):
                path = self.edited(pinned, f'{header}        shell: "{shell}"\n')
                self.assertEqual(self.lane_args(lane, path).returncode, 2)

    def test_comments_after_run_cannot_hide_step_conditions(self):
        step = self.postgres_step()
        original = self.lane_args("ci-postgres")
        self.assertEqual(original.returncode, 0, original.stderr)
        for indent in ("", "      ", "        "):
            comment = f"{step.rstrip()}\n{indent}# PostgreSQL driver\n"
            with self.subTest(indent=indent):
                control = self.lane_args("ci-postgres", self.edited(step, comment))
                self.assertEqual(control.returncode, 0, control.stderr)
                self.assertEqual(control.stdout, original.stdout)
            for option in ("if: false", "continue-on-error: true"):
                with self.subTest(indent=indent, option=option):
                    workflow = self.edited(step, f"{comment}        {option}\n")
                    outcome = self.lane_args("ci-postgres", workflow)
                    self.assertEqual(outcome.returncode, 2, outcome.stdout)
                    self.assertIn("must run unconditionally", outcome.stderr)

    def test_quoted_keys_cannot_make_a_reader_step_or_job_optional(self):
        for header, option in ((POSTGRES_STEP, "        'if': false"),
                               ("  test-tiers:", '    "continue-on-error": true')):
            with self.subTest(header=header):
                workflow = self.edited(f"\n{header}\n", f"\n{header}\n{option}\n")
                outcome = self.lane_args("ci-postgres", workflow)
                self.assertEqual(outcome.returncode, 2, outcome.stdout)

    def test_the_matrix_must_run_every_partition(self):
        for old, new in (
            ("shard: [1, 2, 3, 4]", "shard: [1, 2, 3]"),
            ("shard: [1, 2, 3, 4]", "shard: [1, 2, 2, 4]"),
            ("shard: [1, 2, 3, 4]", "shard: [1, 2, 3, 4]\n        exclude: [{shard: 4}]"),
            ("shard: [1, 2, 3, 4]", "shard: [1, 2, 3, 4]\n      # Subset\n        exclude: [{shard: 4}]"),
            ("          SHARD: ${{ matrix.shard }}", "          SHARD: 1"),
            ("hash:${SHARD}/4", "hash:${SHARD}/5"),
            ("hash:${SHARD}/4", "hash:1/4"),
        ):
            with self.subTest(change=new):
                outcome = self.lane_args("ci", self.edited(old, new))
                self.assertEqual(outcome.returncode, 2, outcome.stdout)
                self.assertIn("partition", outcome.stderr)

    def test_the_selector_and_its_policy_checks_must_run(self):
        for name in ("Check configured nextest selectors", "Test read conformance selection policy"):
            step = f"      - name: {name}"
            for option in ("if: false", "continue-on-error: true"):
                with self.subTest(step=name, option=option):
                    workflow = self.edited(step, f"{step}\n        {option}")
                    outcome = self.lane_args("ci", workflow)
                    self.assertEqual(outcome.returncode, 2, outcome.stdout)
                    self.assertIn(name, outcome.stderr)

    def test_other_steps_cannot_stand_in_for_the_required_checks(self):
        for command in ("scripts/test-nextest-selectors.sh",
                        "python3 -B scripts/test-read-conformance-selection.py"):
            with self.subTest(command=command):
                run = f"        run: {command}"
                workflow = self.edited(run, f"        run: true\n      - name: Optional\n"
                                           f"        if: false\n{run}")
                outcome = self.lane_args("ci", workflow)
                self.assertEqual(outcome.returncode, 2, outcome.stdout)
                self.assertIn(command, outcome.stderr)

    def test_a_required_reader_job_cannot_be_disabled_or_made_optional(self):
        for lane, job in (("ci", "test"), ("ci-postgres", "test-tiers"), ("ci", "dependencies")):
            header = f"  {job}:"
            for option in ("if: false", "continue-on-error: true"):
                with self.subTest(job=job, option=option):
                    old = WORKFLOW.read_text().split(f"\n{header}\n", 1)[1].split("    runs-on:", 1)[0]
                    before = f"{header}\n{old}"
                    after = before
                    if option == "if: false":
                        scope = "policy" if job == "dependencies" else "rust"
                        after = before.replace(f"    if: needs.changes.outputs.{scope}_needed == 'true'\n", "")
                    workflow = self.edited(before, f"{after}    {option}\n")
                    outcome = self.lane_args(lane, workflow)
                    self.assertEqual(outcome.returncode, 2, outcome.stdout)
                    self.assertIn(job, outcome.stderr)

    def test_a_folded_run_cannot_hide_a_filter(self):
        step = self.postgres_step()
        for marker in (">", ">-"):
            with self.subTest(marker=marker):
                run = step.replace("run: archived-nextest run ",
                                   f"run: {marker}\n          archived-nextest run\n          ")
                outcome = self.lane_args("ci-postgres", self.edited(step, run))
                self.assertEqual(outcome.returncode, 2, outcome.stdout)
                self.assertIn("folded", outcome.stderr)

    def test_shell_commands_cannot_skip_nextest_or_mask_its_exit_status(self):
        step = self.postgres_step()
        prefix, run = step.split("        run: ", 1)
        for body in (
            f"if false; then\n  {run.strip()}\nfi",
            f"exit 0\n{run.strip()}",
            f"{run.strip()} || true",
            f"{run.strip()}\nexit 0",
        ):
            with self.subTest(body=body):
                edited = prefix + "        run: |\n          " + body.replace("\n", "\n          ") + "\n"
                outcome = self.lane_args("ci-postgres", self.edited(step, edited))
                self.assertEqual(outcome.returncode, 2, outcome.stdout)

    def test_the_postgres_lane_runs_ignored_tests_of_the_query_package(self):
        outcome = self.lane_args("ci-postgres")
        self.assertEqual(outcome.returncode, 0, outcome.stderr)
        words = outcome.stdout.split("\0")[:-1]
        self.assertEqual(words[:3], ["--profile=ci-postgres", "--run-ignored=all", "-E"])
        self.assertIn(QUERY_PACKAGE.strip(" |"), words[3])

    def test_shell_operators_cannot_hide_in_option_values(self):
        step = self.postgres_step()
        remap = '--workspace-remap "${GITHUB_WORKSPACE}"'
        shard = WORKFLOW.read_text().split("      - name: Test (unit + integration)\n", 1)[1]
        shard = shard.split("\n\n", 1)[0]
        self.assertIn(remap, shard)
        for suffix in ("||true", "&"):
            for lane, old, new in (
                ("ci-postgres", step, step.rstrip() + suffix + "\n"),
                ("ci", shard, shard.replace(remap, remap + suffix)),
                ("ci", shard, shard.replace(remap, "--workspace-remap " + suffix)),
            ):
                with self.subTest(lane=lane, suffix=suffix):
                    outcome = self.lane_args(lane, self.edited(old, new))
                    self.assertEqual(outcome.returncode, 2, outcome.stdout)

    def test_the_listing_follows_the_run_step(self):
        step = self.postgres_step()
        path = self.edited(step, step.replace(QUERY_PACKAGE, ""))
        outcome = self.lane_args("ci-postgres", path)
        self.assertEqual(outcome.returncode, 0, outcome.stderr)
        self.assertNotIn("zinder-query", outcome.stdout)

    def test_the_postgres_version_reads_through_a_registry_mirror(self):
        mirrored = "image: mirror.gcr.io/library/postgres:18."
        for edit, replacement, code in (("Docker Hub", "image: postgres:18.", 0),
                                        ("other registry", "image: registry.example:5000/library/postgres:18.", 0),
                                        ("other image", "image: mirror.gcr.io/library/mysql:18.", 2),
                                        ("other major", "image: mirror.gcr.io/library/postgres:17.", 2)):
            with self.subTest(edit=edit):
                outcome = self.lane_args("ci-postgres", self.edited(mirrored, replacement))
                self.assertEqual(outcome.returncode, code, outcome.stderr)

    def test_a_lane_it_cannot_list_fails(self):
        step = self.postgres_step()
        for edit, change in (
            ("renamed", (POSTGRES_STEP, POSTGRES_STEP + " (renamed)")),
            ("repeated", (step, step + step)),
            ("skipped", ("        env:", "        if: false\n        env:")),
            ("optional", ("        env:", "        continue-on-error: true\n        env:")),
            ("no database", ("ZINDER_TEST_POSTGRES_DATABASE_URL:", "ZINDER_TEST_POSTGRES_UNUSED_URL:")),
            ("PostgreSQL 17", ("@127.0.0.1:5432/zinder_bench\n", "@127.0.0.1:5433/zinder_bench\n")),
            ("pooler", ("@127.0.0.1:5432/zinder_bench\n", "@127.0.0.1:6432/zinder_bench\n")),
            ("variable", ("-E 'package(=zinder-bench)", "-E \"${FILTER}\" -E 'package(=zinder-bench)")),
            ("run-only option", ("--run-ignored=all -E 'package(=zinder-bench)",
                                 "--run-ignored=all --no-fail-fast -E 'package(=zinder-bench)")),
        ):
            with self.subTest(edit=edit):
                old, new = change
                if edit in {"renamed", "repeated"}:
                    path = self.edited(old, new)
                else:
                    path = self.edited(step, step.replace(old, new))
                outcome = self.lane_args("ci-postgres", path)
                self.assertEqual(outcome.returncode, 2, outcome.stdout)


if __name__ == "__main__":
    unittest.main()
