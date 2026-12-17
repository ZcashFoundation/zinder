#!/usr/bin/env python3
"""Check that every storage engine runs the shared read conformance cases in
the CI job that serves it.

`lane-args WORKFLOW LANE` prints, separated by NUL bytes, the nextest
selection arguments of the workflow step that runs LANE, so a listing of the
lane selects what that step runs. `check INVENTORY CI POSTGRES` reads
`nextest list --message-format=oneline` output: every test, then each lane's
selection. It fails when an engine lacks a case another engine runs, when a
required family is empty, or when a lane omits or wrongly selects a case.
"""

import argparse
import collections
from pathlib import Path
import re
import shlex
import sys

PREFIX = "zinder-query::acceptance integration::read_conformance::"

# The lane that runs each engine's cases.
ENGINE_LANES = {"in_memory": "ci", "rocksdb": "ci", "postgres": "ci-postgres"}
# The `ci-pr` job and step running each lane, and the PostgreSQL major version its
# test database must run, if it needs one.
LANE_STEPS = {
    "ci": ("test", "Test (unit + integration)", None),
    "ci-postgres": ("test-tiers", "Test (PostgreSQL 18 driver)", "18"),
}
CHECK_STEPS = {
    "Check configured nextest selectors": ("test-tiers", "scripts/test-nextest-selectors.sh"),
    "Test read conformance selection policy": (
        "dependencies", "python3 -B scripts/test-read-conformance-selection.py"
    ),
    "Test deployment admission": ("dependencies", "scripts/test-deployment-admission.sh"),
}
# Every engine registers these through `shared_reader_conformance!`, and they
# must not be empty.
REQUIRED_FAMILIES = ("canonical_cases", "chain_event_cases", "chain_index_cases", "coverage_cases")
# Families that only some engines can run, which must not be empty either.
# Any other family must hold the same cases on every engine.
SCOPED_FAMILIES = {
    # Both persistent engines build a wallet projection.
    "wallet_cases": {"postgres", "rocksdb"},
    # Stateless serving cases remain RocksDB-only until PostgreSQL serving mounts wallet endpoints.
    "stateless_serving_cases": {"rocksdb"},
    # The in-memory reference never seals segments, keeps one store lineage,
    # records no spent outputs, and has no writer attestation to follow.
    "sealed_segment_cases": {"postgres", "rocksdb"},
    "store_lineage_cases": {"postgres", "rocksdb"},
    "spent_output_cases": {"postgres", "rocksdb"},
    "follow_blocks_cases": {"postgres", "rocksdb"},
    # The in-memory reference has no writer to admit a schedule revision.
    "schedule_revision_cases": {"postgres", "rocksdb"},
    # Only a PostgreSQL query reads the mempool from the writer's tables.
    "chain_index_mempool": {"postgres"},
}

NEXTEST_RUN = (("archived-nextest", "run"), ("cargo-nextest", "nextest", "run"),
               ("cargo", "nextest", "run"))
# The listing reuses the archive that the workflow extracts.
PLUMBING_OPTIONS = {"--archive-file", "--extract-to", "--workspace-remap"}
# The options and flags that choose what a run selects.
SELECTION_OPTIONS = {"--profile", "--run-ignored", "-E", "--filterset", "--filter-expr"}
SELECTION_FLAGS = {"--ignore-default-filter"}


class SelectionError(Exception):
    """An input the check cannot read."""


def indent(line):
    return len(line) - len(line.lstrip(" "))


def has_content(line):
    text = line.lstrip()
    return bool(text) and not text.startswith("#")


def block_end(lines, start, depth):
    """Comments at any indentation can separate fields in the same YAML block."""
    end = start + 1
    for index in range(end, len(lines)):
        if not has_content(lines[index]):
            continue
        if indent(lines[index]) <= depth:
            break
        end = index + 1
    return end


def mapping_fields(lines, depth):
    for line in lines:
        if indent(line) != depth or not has_content(line):
            continue
        key = re.match(r"""(['"]?)([\w-]+)\1 *:""", line[depth:])
        if not key:
            raise SelectionError("cannot read a YAML key in a required reader job or step")
        yield key[2], line


def find_step(lines, name, job_name):
    starts = [index for index, line in enumerate(lines) if line == f"      - name: {name}"]
    if len(starts) != 1:
        raise SelectionError(f"expected one step named {name!r}, found {len(starts)}")
    start = starts[0]
    step = lines[start:block_end(lines, start, 6)]
    fields = list(mapping_fields(step, 8))
    if any(key in {"if", "continue-on-error"} for key, _ in fields):
        raise SelectionError(f"step {name!r} must run unconditionally and fail its job on errors")
    if [line for key, line in fields if key == "shell"] != ["        shell: bash"]:
        raise SelectionError(f"step {name!r} must set shell: bash explicitly")
    jobs = [index for index in range(start) if re.fullmatch(r"  [A-Za-z0-9_-]+:", lines[index])]
    if not jobs or lines[jobs[-1]] != f"  {job_name}:":
        raise SelectionError(f"step {name!r} must run in {job_name}")
    job = lines[jobs[-1]:block_end(lines, jobs[-1], 2)]
    conditions = [line for key, line in mapping_fields(job, 4) if key in {"if", "continue-on-error"}]
    scope = "policy" if job_name == "dependencies" else "rust"
    if conditions != [f"    if: needs.changes.outputs.{scope}_needed == 'true'"]:
        raise SelectionError(f"job {job_name} must keep its CI scope and fail on errors")
    return step, job


def run_command(step):
    runs = [index for index, line in enumerate(step) if line.startswith("        run:")]
    if len(runs) != 1:
        raise SelectionError(f"expected one run in step {step[0].strip()!r}")
    value = step[runs[0]].removeprefix("        run:").strip()
    body = step[runs[0] + 1:block_end(step, runs[0], 8)]
    if value.startswith(">"):
        raise SelectionError("a folded run can hide nextest options, use a literal block (|)")
    if value in {"|", "|-", "|+"}:
        value = "\n".join(line[10:] for line in body)
    elif any(line.strip() for line in body):
        raise SelectionError("use a literal block (|) for a multiline run")
    commands = [line.strip() for line in value.replace("\\\n", " ").splitlines() if line.strip()]
    if commands and commands[0] == 'mkdir -p "${RUNNER_TEMP}/nextest-extracted"':
        commands.pop(0)
    if len(commands) != 1:
        raise SelectionError("expected one unconditional nextest command after archive setup")
    return commands[0]


def check_partitions(value, step, job):
    """Only a complete hash partition matrix selects the same tests as an unpartitioned list."""
    partition = re.fullmatch(r"hash:\$\{SHARD\}/([1-9][0-9]*)", value)
    if not partition or "          SHARD: ${{ matrix.shard }}" not in step:
        raise SelectionError(f"cannot verify the nextest partition {value!r} against matrix.shard")
    matrices = [index for index, line in enumerate(job) if line == "      matrix:"]
    if len(matrices) != 1:
        raise SelectionError("expected one matrix for the nextest partitions")
    start = matrices[0]
    entries = [line.strip() for line in job[start + 1:block_end(job, start, 6)]
               if has_content(line)]
    shards = re.fullmatch(r"shard: \[([0-9]+(?:, *[0-9]+)*)\]", entries[0]) if len(entries) == 1 else None
    if not shards:
        raise SelectionError("expected a single shard list covering every nextest partition")
    actual = sorted(int(shard) for shard in shards[1].split(","))
    if len(actual) != int(partition[1]) or actual != list(range(1, len(actual) + 1)):
        raise SelectionError(f"matrix.shard {actual} must cover partitions 1 through {partition[1]}")


def selection_args(command, step, job):
    lexer = shlex.shlex(command, posix=True, punctuation_chars=True)
    lexer.whitespace_split = True
    lexer.commenters = ""
    words = list(lexer)
    if any(re.fullmatch(r"[();<>|&]+", word) for word in words):
        raise SelectionError("shell operators can skip nextest or mask a failure")
    tail = next((words[len(prefix):] for prefix in NEXTEST_RUN
                 if tuple(words[:len(prefix)]) == prefix), None)
    if tail is None:
        raise SelectionError("expected an unconditional nextest run")
    selected = []
    words = iter(tail)
    for word in words:
        option, separator, value = word.partition("=")
        if option == "--partition":
            check_partitions(value if separator else next(words, ""), step, job)
        elif option in PLUMBING_OPTIONS:
            if not separator:
                next(words, None)
        elif option in SELECTION_OPTIONS:
            selected += [word] if separator else [word, next(words, "")]
        elif word in SELECTION_FLAGS:
            selected.append(word)
        else:
            raise SelectionError(f"cannot classify nextest argument {word!r}")
    unexpanded = [word for word in selected if "$" in word]
    if unexpanded:
        raise SelectionError(f"cannot list a selection that expands {unexpanded[0]!r}")
    return selected


def postgres_major(step, job):
    """Returns the major version of the PostgreSQL service the step's test
    database runs on."""
    urls = [line for line in step
            if line.strip().startswith("ZINDER_TEST_POSTGRES_DATABASE_URL:")]
    port = re.search(r"@127\.0\.0\.1:(\d+)/", urls[0]) if len(urls) == 1 else None
    if port is None:
        raise SelectionError("the step names no local ZINDER_TEST_POSTGRES_DATABASE_URL")
    services = next((index for index, line in enumerate(job) if line == "    services:"), None)
    if services is None:
        raise SelectionError("the job runs no service")
    body = job[services:block_end(job, services, 4)]
    for start, line in enumerate(body):
        if indent(line) != 6 or not line.rstrip().endswith(":"):
            continue
        service = body[start:block_end(body, start, 6)]
        if any(entry.strip().strip("-\"' ") == f"{port[1]}:5432" for entry in service):
            images = [entry.split("image:", 1)[1].strip() for entry in service
                      if entry.strip().startswith("image:")]
            version = re.match(r"postgres:(\d+)", images[0]) if images else None
            return version[1] if version else None
    raise SelectionError(f"no service publishes port {port[1]}")


def lane_args(workflow, lane):
    lines = workflow.read_text().splitlines()
    for name, (job_name, command) in CHECK_STEPS.items():
        check, _ = find_step(lines, name, job_name)
        if run_command(check) != command:
            raise SelectionError(f"step {name!r} must run {command!r}")
    job_name, name, major = LANE_STEPS[lane]
    step, job = find_step(lines, name, job_name)
    selected = selection_args(run_command(step), step, job)
    if major is not None and postgres_major(step, job) != major:
        raise SelectionError(f"step {name!r} must test PostgreSQL {major}")
    return selected


def load(path, required):
    names = [row.removeprefix(PREFIX) for row in path.read_text().splitlines()
             if row.startswith(PREFIX)]
    if len(set(names)) != len(names):
        raise SelectionError(f"{path} repeats a test")
    if required and not names:
        raise SelectionError(f"{path} lists no read conformance test")
    return set(names)


def scoped_families(root):
    """Modules under an engine directory exercise that driver directly.
    Shared families and their names are reserved even inside those modules."""
    scoped = dict(SCOPED_FAMILIES)
    if root is not None:
        for engine in ENGINE_LANES:
            for path in (root / engine).glob("*.rs"):
                if path.stem.endswith("_cases") or path.stem in SCOPED_FAMILIES:
                    continue
                if re.search(r"^#\[(?:tokio::)?test\b", path.read_text(), re.MULTILINE):
                    scoped.setdefault(path.stem, set()).add(engine)
    return scoped


def compare(inventory, lanes, suite_root):
    scoped = scoped_families(suite_root)
    faults = []
    cases = collections.defaultdict(set)
    for name in sorted(inventory):
        engine, _, rest = name.partition("::")
        own_lane = ENGINE_LANES.get(engine)
        if own_lane is None or not rest:
            faults.append(f"{name} belongs to no engine with a lane")
            continue
        for lane, selected in lanes.items():
            if (name in selected) != (lane == own_lane):
                faults.append(f"{lane} {'selects' if name in selected else 'omits'} {name}")
        family, _, case = rest.partition("::")
        # A test directly in an engine's module checks that engine alone.
        if case:
            cases[engine, family].add(case)
    for lane, selected in lanes.items():
        faults += [f"{lane} selects {name}, which the inventory lacks"
                   for name in sorted(selected - inventory)]
    counts = {}
    observed = {family for _, family in cases}
    for family in sorted(set(REQUIRED_FAMILIES) | set(scoped) | observed):
        engines = scoped.get(family, set(ENGINE_LANES))
        faults += [f"{engine} registers {family}, which runs only on {', '.join(sorted(engines))}"
                   for engine in sorted(set(ENGINE_LANES) - engines) if cases[engine, family]]
        expected = set().union(*(cases[engine, family] for engine in engines))
        if not expected:
            faults.append(f"No engine registers a {family} case")
        for engine in sorted(engines):
            faults += [f"No test for {engine}::{family}::{case}"
                       for case in sorted(expected - cases[engine, family])]
        counts[family] = len(expected)
    return counts, faults


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    lane = commands.add_parser("lane-args")
    lane.add_argument("workflow", type=Path)
    lane.add_argument("lane", choices=sorted(LANE_STEPS))
    check = commands.add_parser("check")
    check.add_argument("--suite-root", type=Path)
    check.add_argument("inventory", type=Path)
    check.add_argument("ci", type=Path)
    check.add_argument("postgres", type=Path)
    args = parser.parse_args()
    try:
        if args.command == "lane-args":
            sys.stdout.write("".join(f"{word}\0" for word in lane_args(args.workflow, args.lane)))
            return 0
        lanes = {"ci": load(args.ci, False), "ci-postgres": load(args.postgres, False)}
        counts, faults = compare(load(args.inventory, True), lanes, args.suite_root)
    except (OSError, SelectionError, ValueError) as error:
        print(error, file=sys.stderr)
        return 2
    if faults:
        print("\n".join(faults), file=sys.stderr)
        return 1
    families = ", ".join(f"{count} {family}" for family, count in counts.items())
    print(f"read conformance: {families}; ci selects {len(lanes['ci'])} "
          f"and ci-postgres {len(lanes['ci-postgres'])} reader tests")
    return 0


if __name__ == "__main__":
    sys.exit(main())
