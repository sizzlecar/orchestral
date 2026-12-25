"""Audit named C scenarios in the actual Rust test logs, independently of job color."""

import argparse
import hashlib
import re
from collections import Counter
from pathlib import Path

from c_replay_audit import DRIVER, REFERENCE, confirm, inventory, read, save, sha

REPORTS = REFERENCE.parent
CI = REPORTS / "2026-12-26-candidate-ci.json"
LOCAL = REPORTS / "2026-12-26-candidate-discovery.json"
OPT_IN = REPORTS / "2026-12-26-candidate-ignored.json"
TEST_COMMAND = "##[group]Run cargo test --locked --workspace --all-targets"
END_COMMAND = "##[group]Run cargo test --locked --workspace --doc"
TARGET = re.compile(r"Running .+ \(target/debug/deps/([\w_]+)-[0-9a-f]+(?:\.exe)?\)")
RECORD = re.compile(r"test (\S+) \.\.\. (ok|FAILED|ignored)(?:, .*)?")


def names():
    from importlib.util import module_from_spec, spec_from_file_location

    ref = read(REFERENCE)
    assert sha(DRIVER) == ref["driver"]
    tests = inventory(ref["rows"])
    spec = spec_from_file_location("frozen_replay", DRIVER)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    result = {}
    assert tests.keys() == module.CASES.keys()
    for case, checks in module.CASES.items():
        for ((package, target), short), name in zip(checks, tests[case], strict=True):
            assert short == name.split("::")[-1] and name not in result
            binary = package.replace("-", "_") if target in ("lib", "bin") else target
            result[name] = (case, binary)
    return result


def extract(text, revision, wanted):
    lines = [
        re.sub(r"\x1b\[[0-9;]*m", "", line).partition("Z ")[2].strip()
        for line in text.splitlines()
    ]
    assert lines.count(TEST_COMMAND) == lines.count(END_COMMAND) == 1
    start = lines.index(TEST_COMMAND)
    stop = lines.index(END_COMMAND)
    assert start < stop and revision in lines[:start]
    found = {}
    # Cargo writes executable names to stderr and harness results to stdout.
    # Match their ordered lists even when a header overtakes a zero-test result.
    headers = [line for line in lines[start:stop] if line.startswith("Running ")]
    batch = 0
    expected = None
    for index in range(start + 1, stop):
        line = lines[index]
        opening = re.fullmatch(r"running (\d+) tests?", line)
        if opening:
            assert expected is None and batch < len(headers)
            expected = int(opening[1])
            observed = Counter()
            match = TARGET.fullmatch(headers[batch].replace("\\", "/"))
            current = match[1] if match else None
            batch += 1
            continue
        if line.startswith("test result:"):
            closing = re.match(
                r"test result: ok\. (\d+) passed; 0 failed; (\d+) ignored; (\d+) measured; 0 filtered out;",
                line,
            )
            assert closing and sum(map(int, closing.groups())) == expected
            assert (
                observed["ok"] <= int(closing[1])
                and observed["ignored"] <= int(closing[2])
                and not observed["FAILED"]
            )
            expected = None
            continue
        result = RECORD.fullmatch(line)
        if not result or result[1] not in wanted:
            continue
        name, status = result.groups()
        case, binary = wanted[name]
        assert expected and current == binary and name not in found, (
            name,
            current,
            binary,
        )
        observed[status] += 1
        found[name] = {"case": case, "line": index + 1, "status": status}
    assert expected is None and batch == len(headers) and batch > 0
    for name, (case, _) in wanted.items():
        found.setdefault(name, {"case": case, "status": "not_observed"})
    covered = [
        k
        for k in sorted({c for c, _ in wanted.values()})
        if all(r["status"] == "ok" for r in found.values() if r["case"] == k)
    ]
    return {
        "counts": dict(Counter(r["status"] for r in found.values())),
        "all_checks_observed_ok": covered,
        "rows": found,
    }


def audit(root):
    ci = read(CI)
    local = read(LOCAL)
    opt = read(OPT_IN)
    assert ci["evidence"][LOCAL.name] == sha(LOCAL)
    ver = ci["package"]["revision"]
    selected = local["selected"]
    assert selected["source"] == opt["source"] == ver
    assert (
        selected["packaged_cli"] == opt["package"] == ci["package"]["executable_sha256"]
    )
    assert selected["driver"] == opt["replay"] == sha(DRIVER)
    assert opt["source_archive"] == local["source"]
    assert opt["driver"] == sha(Path(__file__).with_name("candidate_ignored.py"))
    assert len(opt["rows"]) == len(opt["evidence"]) == 10
    for r in opt["rows"]:
        text = opt["evidence"][f"{r['case']}-{r['repetition']}.log"]
        assert hashlib.sha256(text.encode()).hexdigest() == r["log"] and confirm(
            text, r["test"]
        )
    tests = names()
    counts = Counter()
    seen = set()
    for row in selected["rows"] + opt["rows"]:
        case = row["case"]
        key = case, row["repetition"]
        assert key not in seen and 1 <= key[1] <= 5
        seen.add(key)
        expected = [n for n, (group, _) in tests.items() if group == case]
        checks = row.get("checks", [row])
        assert [r["test"] for r in checks] == expected
        assert all(r["ok"] and r["log"] for r in checks)
        assert row.get("passed", row.get("verified")) is True
        counts[case] += 1
    observations = {}
    for job in ci["initial_jobs"]:
        name = job["name"]
        if not name.startswith("Rust ("):
            continue
        if job["conclusion"] != "success":
            (job,) = [j for j in ci["jobs"] if j["name"] == name]
        assert job["head_sha"] == ver and job["conclusion"] == "success"
        path = root / f"{job['id']}.log"
        observations[name] = {
            "job": job["id"],
            "sha256": sha(path),
            **extract(path.read_text(), ver, tests),
        }
    assert len(observations) == 3
    return {
        "scope": "Inventory evidence only. CI is not a fresh five-repetition run and contributes no repetition credit. Missing names are not passes or failures.",
        "revision": ver,
        "ci": sha(CI),
        "package_checks": sha(LOCAL),
        "opt_in": sha(OPT_IN),
        "inventory": sha(REFERENCE),
        "driver": sha(Path(__file__)),
        "local_repetitions": {
            k: counts[k] for k in sorted({c for c, _ in tests.values()})
        },
        "platforms": observations,
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("logs", type=Path)
    parser.add_argument("report", type=Path)
    args = parser.parse_args()
    save(args.report, audit(args.logs))
