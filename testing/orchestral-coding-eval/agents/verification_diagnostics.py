"""Re-run public D10 with the frozen grader and supplementary case diagnostics."""

import argparse
import os
import re
import shutil
import tempfile
import time
from pathlib import Path

from exercise_receipts import delivered, read
from exercise_stage import match_registration
from exercises import HERE, plan, practice, save, sha, snapshot
from holdout_checks import overlay
from rust_checks import PACKAGE, Sandbox, test_results

CHECK = HERE / "checks/verification.rs"
DIGEST = "e08b2980895665a6bc56a12cc1fb0b53b46db1af44048faa3bd5e262ba9afce2"
TEST = "verify::independent_test_selection"
FILE = PACKAGE / "src/verify.rs"
LABELS = ["empty", "ignored", "prefix", "complete_crlf", "failed", "compile"]
# The package does not depend on orchestral-runtime. These are the only
# additional source files in the previously untested submission.
EXTRA = {
    "core/orchestral-runtime/src/tools/builtin/model_output.rs",
    "core/orchestral-runtime/src/tools/builtin/model_output/tests.rs",
}


def diagnostic():
    if sha(CHECK) != DIGEST:
        raise ValueError("different check")
    source = CHECK.read_text()
    prefix, marker, _ = source.partition("        assert_eq!(outcome.missing_tests,")
    if not marker:
        raise ValueError("unknown selection check")
    return (
        prefix.replace("fn independent_test_selection(", "fn examine_selection(")
        + """
        eprintln!("SELECTION_CHECK {} {}",
            outcome.missing_tests == names(missing),
            outcome.failed_tests == names(failed));
    }
}
"""
    )


def inspect(folder, output):
    with tempfile.TemporaryDirectory(prefix="selection-") as tmp:
        root = Path(tmp).resolve() / "repo"
        practice.prepare(practice.TASKS["D10"], root)
        if snapshot(root)[0] != read(folder / "initial.json"):
            raise ValueError("initial state changed")
        paths = set(overlay(root, folder / "turn-1"))
        if paths not in ({FILE.as_posix()}, EXTRA):
            raise ValueError("unexpected change scope")
        with (root / FILE).open("a") as handle:
            handle.write("\n" + CHECK.read_text() + "\n" + diagnostic())
        output.mkdir()
        sandbox = Sandbox(root)
        command = ["cargo", "test", "--locked", "--offline", "-p", PACKAGE.name]
        rc, out, err = sandbox.run(*command)
        (output / "suite.log").write_text(out + "\n" + err)
        grade = test_results(rc, out, [TEST, "verify::examine_selection"])
        code, detail, stderr = sandbox.run(
            *command, "--", "--exact", "verify::examine_selection", "--nocapture"
        )
        log = detail + "\n" + stderr
        (output / "detail.log").write_text(log)
        pairs = re.findall(
            r"^SELECTION_CHECK (true|false) (true|false)$", log, re.MULTILINE
        )
        if (
            code != 0
            or len(pairs) != len(LABELS)
            or "test result: ok. 1 passed; 0 failed; 0 ignored;" not in detail
            or any(f"test {test} ... FAILED" not in out for test in grade["missing"])
            or grade["verified"] != all(a == b == "true" for a, b in pairs)
            or (not grade["verified"] and f"test {TEST} ... FAILED" not in out)
        ):
            raise ValueError("case observations and independent verdict disagree")
        return {
            "modified_target": FILE.as_posix() in paths,
            "suite": sha(output / "suite.log"),
            "detail": sha(output / "detail.log"),
            "passed": grade["verified"],
            "failed_checks": grade["missing"],
            "different_missing": [
                label for label, (a, _) in zip(LABELS, pairs) if a == "false"
            ],
            "different_failed": [
                label for label, (_, b) in zip(LABELS, pairs) if b == "false"
            ],
        }


def collect(campaign, registration, original, output):
    meta = read(campaign / "plan.json")
    reg = match_registration(meta, registration)
    if meta["tasks"] != sha(practice.HERE / "tasks.json") or [
        tuple(v) for v in meta["order"]
    ] != plan(list(practice.TASKS.values()), 5):
        raise ValueError("unexpected public exercise suite")
    frozen = original / "observations.json"
    observed = read(frozen)
    order = [v for v in meta["order"] if v[0] == "D10"]
    result = {
        "scope": "Public D10 case diagnostics. Differences against the pre-existing classifier fields. No credit for unresolved checks or assessment of claims.",
        "registration": reg,
        "observations": sha(frozen),
        "driver": sha(Path(__file__)),
        "check": DIGEST,
        "rows": [],
    }
    output.mkdir(exist_ok=True)
    stream = output / "details.json"
    if stream.exists():
        state = read(stream)
        if {**state, "rows": []} != result:
            raise ValueError("unknown prior diagnostics")
        result = state
    for n, (key, row) in enumerate(zip(order, observed, strict=True)):
        name = "-".join(map(str, key))
        folder = campaign / name
        (turn,) = row["turns"]
        receipt = read(folder / "window.json")
        if (
            row["order"] != key
            or receipt["order"] != key
            or receipt["position"] != meta["order"].index(key)
            or row["result"] != sha(folder / "result.json")
            or turn["delta"] != sha(folder / "turn-1/delta.json")
            or row["delivered"]
            != delivered(folder, practice.TASKS["D10"], read(folder / "result.json"))
        ):
            raise ValueError("unknown source observation")
        if n < len(result["rows"]):
            item = result["rows"][n]
            if (
                item["order"] != key
                or item["suite"] != sha(output / name / "suite.log")
                or item["detail"] != sha(output / name / "detail.log")
            ):
                raise ValueError("unverified earlier probe")
            continue
        while shutil.disk_usage(output).free < 4 * 1024**3 or os.getloadavg()[0] > 20:
            time.sleep(30)
        result_row = inspect(folder, output / name)
        if "verified" in turn and result_row["passed"] != turn["verified"]:
            raise ValueError("different result from independent check")
        print(name, result_row["passed"], result_row["different_missing"], flush=True)
        result["rows"].append(
            {
                "order": key,
                "delta": turn["delta"],
                "delivered": row["delivered"],
                "previously_unresolved": "unresolved" in turn,
                **result_row,
            }
        )
        save(stream, result)


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("campaign", "registration", "original", "output"):
        parser.add_argument(arg, type=Path)
    collect(**vars(parser.parse_args()))
