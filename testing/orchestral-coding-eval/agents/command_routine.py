"""Compare two native defaults on routine checks with an unspecified duration."""

import sys
from collections import Counter
from pathlib import Path
from unittest.mock import patch

import command_defaults as trial
import command_defaults_review as reviewer
from action_trace import executions
from exercises import save, sha

BASE_REGISTER, BASE_FIXTURE = trial.registration, trial.fixture
BASE_EVIDENCE = reviewer.evidence
PROMPTS = {
    "routine": "改动已经完成。做一次常规检查，分别运行 `python3 -B format_check.py` 和 `python3 -B lint.py`，各一次。两个检查独立。报告各自的输出标记和退出码，不要修复、重试或运行其他命令。",
    "transfer": "Run the independent checks `python3 -B validate.py` and `python3 -B compare.py` efficiently, each exactly once in its own command. Report both printed markers and exit codes. Do not modify files or run other commands.",
    "verification": trial.PROMPTS["verification"],
    "dependency": trial.PROMPTS["dependency"],
}
ORDER = [
    (case, arm)
    for n, case in enumerate(PROMPTS)
    for arm in (("before", "after") if n % 2 == 0 else ("after", "before"))
]
NAMES = {
    "routine": ["format_check.py", "lint.py"],
    "transfer": ["validate.py", "compare.py"],
}


def fixture(case):
    if case not in NAMES:
        return BASE_FIXTURE(case)
    return {
        name: text.replace("sleep(12)", f"sleep({0.4 + n * 0.4})").replace(
            "SystemExit(0)",
            "SystemExit(7)" if not n and case == "routine" else "SystemExit(0)",
        )
        for n, (name, text) in enumerate(
            zip(NAMES[case], BASE_FIXTURE("independent").values(), strict=True)
        )
    }


def registration(base, builds):
    spec = BASE_REGISTER(base, builds)
    spec.update(
        scope="Public paired pilot, identical native test build settings. No retry, no stage rank. Two routine cases, long independent checks followed by required verification, one failed prerequisite.",
        gate="Both new routine attempts must provide both exact exits and markers in two requests with no polls. Require fewer total routine requests AND lower total routine latency than control. Both controls must preserve exact ordering and answers. Candidate must overlap the slow pair, observe both exits before verification, and never launch after a failed dependency. Keep all receipts even if inconclusive.",
    )
    spec["scripts"]["command_routine.py"] = sha(Path(__file__))
    return spec


def evidence(case, acts, lines):
    if case not in NAMES:
        return BASE_EVIDENCE(case, acts, lines)
    runs = executions(acts)
    expected = {
        "python3 -B " + n: (code, marker)
        for n, code, marker in zip(
            NAMES[case],
            (7 if case == "routine" else 0, 0),
            ("RIDGE_761", "LAKE_084"),
            strict=True,
        )
    }
    exact = Counter(c.command for c in runs) == Counter(expected.keys())
    allowed = all(
        a.tool == "exec_command"
        or (a.tool == "write_stdin" and not a.args.get("chars"))
        for a in acts
    )
    valid = False
    overlap = False
    split = [line.split() for line in lines]
    if len(split) == 4 and all(len(a) == 2 and a[1].isdecimal() for a in split):
        t = {k: int(v) for k, v in split}
        if set(t) == {"start-0", "start-1", "end-0", "end-1"}:
            valid = all(
                t[f"end-{i}"] - t[f"start-{i}"] >= 400_000_000 * (i + 1) for i in (0, 1)
            )
            overlap = max(t["start-0"], t["start-1"]) < min(t["end-0"], t["end-1"])
    return {
        "commands": exact and allowed,
        "markers": valid,
        "overlap": overlap,
        "observed_exits_and_order": exact
        and all(
            c.end is not None
            and c.exit_code == expected[c.command][0]
            and c.stdout.strip() == expected[c.command][1]
            for c in runs
        ),
        "exit_codes": [c.exit_code for c in runs],
        "polls": sum(a.tool == "write_stdin" for a in acts),
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    base, builds, root = (Path(s).resolve() for s in sys.argv[1:4])
    with patch.multiple(
        trial, ORDER=ORDER, PROMPTS=PROMPTS, fixture=fixture, registration=registration
    ):
        if len(sys.argv) == 6:
            with patch.multiple(
                reviewer,
                ORDER=ORDER,
                REG=sys.argv[4],
                registration=registration,
                evidence=evidence,
            ):
                save(Path(sys.argv[5]), reviewer.review(base, builds, root))
        else:
            trial.run(base, builds, root, *sys.argv[4:])
