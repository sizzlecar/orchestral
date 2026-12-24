"""Trace valid sample counts when submitted D07 tests missed a P95 mutation."""

import argparse
import hashlib
import json
import os
import re
import tempfile
from pathlib import Path

import aggregation_probes as probes
from d_packets import bound_rows
from exercise_receipts import read
from exercises import HERE, practice, save, sha, snapshot
from holdout_checks import overlay
from public_replay import schedule
from rust_checks import EXPECTED, PACKAGE, Sandbox

REFERENCE = HERE.parent / "reports/2026-12-24-d07-probes.json"
MARKER = "D07-ELAPSED"
OBSERVE = '    eprintln!("D07-ELAPSED {} {}", std::thread::current().name().unwrap(), elapsed.len());\n'


def trace_source(text):
    production, marker, tests = text.partition("#[cfg(test)]")
    site = "    let p95 = elapsed\n"
    if (
        not marker
        or MARKER in text
        or production.count(site) != 1
        or not production.split(site)[0].rstrip().endswith("elapsed.sort_unstable();")
    ):
        raise ValueError("unknown percentile calculation")
    return production.replace(site, OBSERVE + site) + marker + tests


def run(folder, dest, row):
    dest.mkdir()
    with tempfile.TemporaryDirectory(prefix="d07-counts-") as tmp:
        root = Path(tmp).resolve() / "workspace"
        practice.prepare(practice.TASKS["D07"], root)
        module = PACKAGE / "src" / (row["module"] + ".rs")
        if (
            read(folder / "initial.json") != snapshot(root)[0]
            or (root / module).exists()
        ):
            raise ValueError("different original")
        overlay(root, folder / "turn-1")
        (root / module).write_text(trace_source((root / module).read_text()))
        sb = Sandbox(root)
        sb.env.update(
            CARGO_BUILD_JOBS="1", CARGO_PROFILE_TEST_DEBUG="0", CARGO_INCREMENTAL="0"
        )
        code, out, err = sb.run(
            "cargo",
            "test",
            "--offline",
            "--locked",
            "-p",
            "orchestral-coding-eval",
            "--no-run",
            "--message-format=json",
            timeout=450,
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
        code, out, err = sb.run(binary, "--test-threads=1", "--nocapture")
        (dest / "stdout.log").write_text(out)
        (dest / "stderr.log").write_text(err)
        save(
            dest / "receipt.json",
            {
                "code": code,
                "delta": row["delta"],
                "trace": sha(root / module),
                "stdout": sha(dest / "stdout.log"),
                "stderr": sha(dest / "stderr.log"),
            },
        )


def selected(root, registration, continuation, collection, prior):
    catalog = bound_rows(collection, registration, continuation)
    report = read(REFERENCE)
    if (
        sha(prior / "report.json") != sha(REFERENCE)
        or report["driver"] != sha(Path(probes.__file__))
        or report["collection"] != sha(collection)
    ):
        raise ValueError("changed comparison")
    for (order, folder, _), row in zip(
        schedule(root, registration, continuation, "D07"), report["rows"], strict=True
    ):
        if (
            row["order"] != list(order)
            or sha(folder / "result.json") != catalog[tuple(order)]["result"]
            or sha(folder / "turn-1/delta.json") != row["delta"]
        ):
            raise ValueError("different cohort")
        if row["module"] and set(probes.CASES[-2:]) - set(row["detected"]):
            yield folder, row


def parse_counts(stderr, tests):
    calls = {name: [] for name in sorted(tests)}
    for line in stderr.splitlines():
        match = re.fullmatch(r"D07-ELAPSED ([\w:]+) (\d+)", line)
        if not match or match[1] not in calls:
            raise ValueError("unmatched trace")
        calls[match[1]].append(int(match[2]))
    if not calls or not all(calls.values()):
        raise ValueError("incomplete trace")
    return calls


def audit_sample(folder, dest, row):
    trace = read(dest / "receipt.json")
    module = PACKAGE / "src" / (row["module"] + ".rs")
    path = folder / "turn-1/files" / module
    source = path.read_text()
    delta = read(folder / "turn-1/delta.json")
    if (
        trace["delta"] != row["delta"]
        or sha(path) != delta[str(module)]["sha256"]
        or trace["trace"] != hashlib.sha256(trace_source(source).encode()).hexdigest()
        or trace["stdout"] != sha(dest / "stdout.log")
        or trace["stderr"] != sha(dest / "stderr.log")
        or trace["code"] != 0
        or probes.failures(
            trace["code"],
            (dest / "stdout.log").read_text(),
            EXPECTED | set(row["tests"]),
        )
    ):
        raise ValueError("different source or incomplete run")
    calls = parse_counts((dest / "stderr.log").read_text(), row["tests"])
    lengths = {n for values in calls.values() for n in values}
    if any(f"p95_{n}" in row["detected"] and n not in lengths for n in (20, 21)):
        raise ValueError("inconsistent mutation evidence")
    return {
        "receipt": sha(dest / "receipt.json"),
        "calls": calls,
        "absent": sorted({20, 21} - lengths),
    }


def audit(output, **opts):
    prior = opts["prior"]
    reviewed = {}
    for folder, row in selected(**opts):
        key = "-".join(map(str, row["order"]))
        reviewed[key] = audit_sample(folder, output / key, row)
    if {p.name for p in output.iterdir()} != set(reviewed):
        raise ValueError("unexpected trace cohort")
    receipts = read(opts["collection"])["rows"]
    ids = {tuple(r["order"]): r["result"] for r in receipts}
    rows = []
    for row in read(REFERENCE)["rows"]:
        key = "-".join(map(str, row["order"]))
        if row["module"]:
            if set(row["runs"]) != {"clean", *probes.CASES}:
                raise ValueError("incomplete mutation comparison")
            for case, run in row["runs"].items():
                path = prior / key / (case + ".log")
                failed = run["failed"]
                if (
                    sha(path) != run["log"]
                    or probes.failures(
                        101 if failed else 0, path.read_text(), set(row["tests"])
                    )
                    != failed
                    or bool(failed) != (case in row["detected"])
                ):
                    raise ValueError("changed mutation result")
        rows.append(
            {
                "order": row["order"],
                "result": ids[tuple(row["order"])],
                "delta": row["delta"],
                "trace": reviewed.get(key),
            }
        )
    return {
        "scope": "D07 criterion 3. Trace only submissions that missed a P95 mutation. A missing sample size proves absence, presence alone does not prove coverage. No positive grades.",
        "reference": sha(REFERENCE),
        "collection": sha(opts["collection"]),
        "driver": sha(Path(__file__)),
        "rows": rows,
    }


def main():
    os.umask(0o077)
    ap = argparse.ArgumentParser(description=__doc__)
    for arg in (
        "root",
        "registration",
        "continuation",
        "collection",
        "prior",
        "output",
    ):
        ap.add_argument(arg, type=Path)
    ap.add_argument("--audit", type=Path)
    args = vars(ap.parse_args())
    review = args.pop("audit")
    output = args.pop("output")
    if review:
        if review.exists():
            ap.error("use a fresh report path")
        save(review, audit(output, **args))
        return
    output.mkdir()
    for folder, row in selected(**args):
        key = "-".join(map(str, row["order"]))
        print(key, flush=True)
        run(folder, output / key, row)


if __name__ == "__main__":
    main()
