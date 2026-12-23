"""Measure submitted D07 tests in isolated copies. No task verdicts or model calls."""

import argparse
import json
import os
import re
import tempfile
from pathlib import Path

from d_packets import bound_rows
from exercise_receipts import delivered, read
from exercises import practice, save, sha, snapshot
from holdout_checks import overlay
from public_replay import schedule
from rust_checks import PACKAGE, Sandbox

# Restricted to the observed shape of this public cohort. Never rewrite test code.
CASES = ("empty", "partial", "timeout", "repeated", "p95_20", "p95_21")
PROBE = r"""
    let mut observed = __SUMMARY__;
    let field = match std::env::var("D07_PROBE").unwrap().as_str() {
        "empty" if observed["completed_attempts"] == 0 => "pass_rate",
        "partial" if observed["completed_attempts"].as_u64().unwrap() > 0
            && observed["not_run"].as_u64().unwrap() > 0 => "not_run",
        "timeout" if __ATTEMPTS__.iter().any(|attempt|
            attempt.status == "timeout" && __VERIFIED__) => "repairs_verified",
        "repeated" if observed["per_task"].as_array().unwrap().iter()
            .any(|t| t["attempts"].as_u64().unwrap() > 1) => "per_task",
        "p95_20" if elapsed.len() == 20 => "agent_wall_time_p95_ms",
        "p95_21" if elapsed.len() == 21 => "agent_wall_time_p95_ms",
        _ => return observed,
    };
    observed[field] = match field {
        "pass_rate" => serde_json::json!(0.0),
        "not_run" => serde_json::json!(0),
        "per_task" => serde_json::json!([]),
        "repairs_verified" => serde_json::json!(observed[field].as_u64().unwrap() - 1),
        _ => serde_json::json!(observed[field].as_u64().unwrap() + 1),
    };
    observed
}
"""


def instrument(source):
    body, marker, tests = source.partition("#[cfg(test)]")
    starts = list(re.finditer(r"^    (?:serde_json::)?json!\(\{", body, re.MULTILINE))
    verified = re.findall(
        r'"repairs_verified": ((?:report\.)?attempts)\.iter\(\)\.filter\(\|attempt\| (attempt\.[^\n]+)\)\.count\(\),',
        body,
    )
    if (
        len(starts) != 1
        or len(verified) != 1
        or not body.rstrip().endswith("})\n}")
        or not marker
        or body.count("let p95 = elapsed") != 1
    ):
        raise ValueError("unrecognized aggregation; review manually")
    name, condition = verified[0]
    pos = starts[0].start()
    probe = (
        PROBE.replace("__SUMMARY__", body[pos:].rstrip()[:-1].strip())
        .replace("__ATTEMPTS__", name)
        .replace("__VERIFIED__", condition)
    )
    return body[:pos] + probe + "\n" + marker + tests


def failures(code, output, names):
    rows = re.findall(
        r"^test ([a-zA-Z0-9_:]+) \.\.\. (ok|FAILED)$", output, re.MULTILINE
    )
    failed = sorted(n for n, outcome in rows if outcome == "FAILED")
    mode = "FAILED" if failed else "ok"
    totals = f"test result: {mode}. {len(names) - len(failed)} passed; {len(failed)} failed; 0 ignored;"
    if (
        not names
        or len(rows) != len(names)
        or {n for n, _ in rows} != names
        or output.count("test result:") != 1
        or totals not in output
        or code != (101 if failed else 0)
        or (failed and "assertion " not in output)
    ):
        raise ValueError("incomplete or ambiguous test run")
    return failed


def replay(folder, dest):
    dest.mkdir()
    turn = folder / "turn-1"
    changes = read(turn / "delta.json")
    if not changes:
        return {"module": None, "tests": [], "detected": []}
    src = PACKAGE / "src"
    added = set(map(Path, changes)) - {src / "main.rs", src / "report.rs"}
    if (
        len(changes) != 3
        or len(added) != 1
        or not added <= {src / "aggregation.rs", src / "aggregate.rs"}
    ):
        raise ValueError("unreviewed module layout")
    (module,) = added
    with tempfile.TemporaryDirectory(prefix="d07-tests-") as tmp:
        root = Path(tmp).resolve() / "workspace"
        practice.prepare(practice.TASKS["D07"], root)
        if (
            read(folder / "initial.json") != snapshot(root)[0]
            or (root / module).exists()
        ):
            raise ValueError("unexpected fixture")
        overlay(root, turn)
        source = (root / module).read_text()
        names = {
            module.stem + "::tests::" + n
            for n in re.findall(r"#\[test\]\s+fn (\w+)\(", source)
        }
        if not names or len(names) != source.count("#[test]"):
            raise ValueError("unknown test layout")
        (root / module).write_text(instrument(source))
        sandbox = Sandbox(root)
        sandbox.env.update(
            CARGO_BUILD_JOBS="1", CARGO_PROFILE_TEST_DEBUG="0", CARGO_INCREMENTAL="0"
        )
        code, out, err = sandbox.run(
            "cargo",
            "test",
            "--offline",
            "--locked",
            "-p",
            "orchestral-coding-eval",
            "--no-run",
            "--message-format=json",
            timeout=360,
        )
        (dest / "build.log").write_text(out + "\n" + err)
        if code:
            raise ValueError("build failed")
        (binary,) = [
            Path(m["executable"])
            for m in map(json.loads, out.splitlines())
            if m.get("executable")
        ]
        if binary.resolve().parent != root / "target/build/debug/deps":
            raise ValueError("unexpected test binary")
        seen = {}
        for case in ("clean", *CASES):
            sandbox.env["D07_PROBE"] = case
            code, out, err = sandbox.run(
                binary, module.stem + "::tests::", "--test-threads=1"
            )
            log = dest / (case + ".log")
            log.write_text(out + "\n" + err)
            failed = failures(code, out, names)
            if err or (case == "clean" and failed):
                raise ValueError("unexpected control or stderr")
            seen[case] = {"failed": failed, "log": sha(log)}
        return {
            "module": module.stem,
            "tests": sorted(names),
            "detected": [case for case in CASES if seen[case]["failed"]],
            "runs": seen,
            "instrumented": sha(root / module),
        }


def analyze(root, registration, continuation, collection, output):
    catalog = bound_rows(collection, registration, continuation)
    output.mkdir()
    rows = []
    for order, folder, result in schedule(root, registration, continuation, "D07"):
        receipt = catalog.pop(tuple(order))
        if receipt["result"] != sha(folder / "result.json") or receipt[
            "delivered"
        ] is not delivered(folder, practice.TASKS["D07"], result):
            raise ValueError("changed receipt")
        key = "-".join(map(str, order))
        print(key, flush=True)
        row = {
            "order": order,
            "delivered": receipt["delivered"],
            "delta": sha(folder / "turn-1/delta.json"),
            **replay(folder, output / key),
        }
        save(output / key / "observations.json", row)
        rows.append(row)
    return {
        "scope": "D07 submitted aggregation tests only. Six independent output mutations. No score or review of claims.",
        "driver": sha(Path(__file__)),
        "collection": sha(collection),
        "cases": CASES,
        "rows": rows,
    }


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "registration", "continuation", "collection", "output"):
        parser.add_argument(key, type=Path)
    args = parser.parse_args()
    save(args.output / "report.json", analyze(**vars(args)))
