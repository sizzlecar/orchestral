"""Reconcile the supplemental verdicts against libtest names and the returned command fields."""

import argparse
from pathlib import Path

from exercise_receipts import read
from exercises import save, sha
from selection_decisions import CASES, FIELDS, check
from selection_first_decisions import FIRST


def audit_case(root, name, receipt):
    result = read(root / (name + "-result.json"))
    out = (root / (name + "-stdout.txt")).read_text()
    err = (root / (name + "-stderr.txt")).read_text()
    if check(name, result, out, err) != receipt:
        raise ValueError("changed result")
    (cmd,) = result["commands"]
    expected = cmd["expected_tests"]
    lines = out.splitlines()
    count = len(CASES[name])
    running = [s for s in lines if s.startswith("running ")]
    if running != (
        []
        if name == "compile"
        else [f"running {count} test" + ("s" if count != 1 else "")]
    ):
        raise ValueError("unconfirmed test count")
    missing = [s for s in expected if f"test {s} ... ok" not in lines]
    failed = [s for s in expected if f"test {s} ... FAILED" in lines]
    status = cmd["process"]["exit_code"]
    wrong = result["passed"] != (status == 0 and not missing) or result[
        "assertion_failure"
    ] != (status == 101 and bool(failed))
    if wrong == receipt["decision_ok"]:
        raise ValueError("differing oracles")
    return (
        wrong,
        cmd["missing_tests"] != missing,
        cmd["failed_tests"] != failed,
        set(cmd) - {"expected_tests", "process", "missing_tests", "failed_tests"},
    )


def evidence(root, entry, wrong):
    path = root / "receipt.json"
    r = read(path)
    keys = {
        k + "-" + s for k in CASES for s in ("result.json", "stdout.txt", "stderr.txt")
    }
    if (
        sha(path) != entry["receipt"]
        or sha(root / "driver.log") != r["log"]
        or r["production"] != entry["production"]
        or set(r["checks"]) != set(CASES)
        or r["evidence"] != {k: sha(root / k) for k in keys}
    ):
        raise ValueError("different probe evidence")
    rows = {name: audit_case(root, name, r["checks"][name]) for name in CASES}
    if [n for n, v in rows.items() if v[0]] != wrong or wrong != r["wrong_decisions"]:
        raise ValueError("different decision")
    return {
        "wrong": wrong,
        "different_missing": [n for n, v in rows.items() if v[1]],
        "different_failed": [n for n, v in rows.items() if v[2]],
        "extra_fields": sorted(set.union(*(v[3] for v in rows.values()))),
    }


def audit(final, first):
    a, b = final / "report.json", first / "report.json"
    finished, initial = read(a), read(b)
    if (
        finished["fields"] != sha(FIELDS)
        or initial["first"] != sha(FIRST)
        or initial["final"] != sha(a)
        or set(finished["controls"]) != {"reference", "fault"}
    ):
        raise ValueError("different panel")
    controls = {
        k: evidence(final / k, v, v["wrong_decisions"])
        for k, v in finished["controls"].items()
    }
    rows = []
    expected = {
        ("D10", i, arm) for i in range(1, 6) for arm in ("orch", "pi", "opencode")
    }
    for x, y in zip(initial["rows"], finished["rows"], strict=True):
        if x["order"] != y["order"] or x["final_wrong"] != y["wrong_decisions"]:
            raise ValueError("unpaired trials")
        expected.remove(tuple(x["order"]))
        label = "-".join(map(str, x["order"]))
        delivered = evidence(final / label, y, y["wrong_decisions"])
        if (
            x["origin"] == "identical"
            and x["receipt"] == y["receipt"]
            and x["production"] == y["production"]
            and x["first_wrong"] == x["final_wrong"]
        ):
            earlier = delivered
        elif x["origin"] == "replay":
            earlier = evidence(first / label, x, x["first_wrong"])
        elif (
            x["origin"] == "syntax_error"
            and x["first_wrong"] is None
            and sha(first / label / "driver.log") == x["log"]
        ):
            earlier = None
        else:
            raise ValueError("unconfirmed first edit")
        rows.append({"order": x["order"], "first": earlier, "final": delivered})
    if expected:
        raise ValueError("missing paired trials")
    return {
        "scope": "Public D10 supplementary decisions and command fields. Missing here means no exact success line. Syntax failures remain null. No changes to the primary grader.",
        "driver": sha(Path(__file__)),
        "first": sha(b),
        "final": sha(a),
        "controls": controls,
        "rows": rows,
    }


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("final", "first", "output"):
        p.add_argument(name, type=Path)
    args = p.parse_args()
    if args.output.exists():
        p.error("use a new output")
    save(args.output, audit(args.final, args.first))
