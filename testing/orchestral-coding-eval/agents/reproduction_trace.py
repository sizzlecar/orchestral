"""Observe named Rust failures before non-test-file edits. Never award task credit."""

import re
from pathlib import Path

from action_trace import EDITS, direct_test, executions, passing_tests

# Count completed suites, not text printed by a failing command or build error.
VERDICT = re.compile(r"test ([\w:]+) \.\.\. (ok|FAILED)")
SUMMARY = re.compile(r"test result: FAILED\. (\d+) passed; (\d+) failed; .*")


def failures(text):
    failed, passed, observed = [], [], set()
    for line in text.splitlines():
        if line.startswith("running "):
            failed, passed = [], []
        elif match := VERDICT.fullmatch(line):
            (failed if match[2] == "FAILED" else passed).append(match[1])
        elif line.startswith("test result:"):
            report = SUMMARY.fullmatch(line)
            if (
                report
                and (int(report[1]), int(report[2])) == (len(passed), len(failed))
                and len(set(failed + passed)) == len(failed) + len(passed)
            ):
                observed.update(failed)
            failed, passed = [], []
    return observed


def external_tests_only(action, modules):
    """Allow separate test-module edits. Inline edits stay ambiguous."""
    args = action.args
    if action.tool == "apply_patch":
        patch = args.get("patch") or args.get("patchText") or ""
        headers = [line for line in patch.splitlines() if line.startswith("*** ")]
        if (
            len(headers) < 3
            or headers[0] != "*** Begin Patch"
            or headers[-1] != "*** End Patch"
            or not all(h.startswith("*** Update File: ") for h in headers[1:-1])
        ):
            return False
        paths = [h.removeprefix("*** Update File: ") for h in headers[1:-1]]
    else:
        paths = [args.get("path") or args.get("filePath") or ""]
    return all(
        ".." not in Path(path).parts
        and any(
            path == name or (Path(path).is_absolute() and path.endswith("/" + name))
            for name in modules
        )
        for path in paths
    )


def observe_reproduction(actions, source, retained, detected=()):
    """Diagnostics on explicit edits only. Shell writes and inline tests need review."""
    modules = [str(Path(source).with_suffix("") / "tests.rs")]
    edits = [
        a for a in actions if a.tool in EDITS and a.error is False and a.end is not None
    ]
    boundary = next(
        (
            a
            for a in sorted(edits, key=lambda a: a.start)
            if not external_tests_only(a, modules)
        ),
        None,
    )
    red, green = set(), set()
    if boundary is not None:
        for run in executions(actions):
            if (
                run.interactive
                or not run.complete_output
                or run.end is None
                or not direct_test(run.command)
            ):
                continue
            text = run.stdout + "\n" + run.stderr
            if run.end < boundary.start and run.exit_code == 101:
                red.update(failures(text))
            elif run.start > boundary.end and run.exit_code == 0 and not run.tool_error:
                green.update(passing_tests(text))
    eligible = red & (set(retained) | set(detected))
    return {
        "observed_non_test_file_edit": boundary is not None,
        "named_failures_before": sorted(red),
        "retained_or_independently_sensitive": sorted(eligible),
        "same_name_passed_later": sorted(eligible & green),
    }
