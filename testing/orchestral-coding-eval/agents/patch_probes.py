"""Exercise the submitted D08 unit tests against independent application faults."""

import argparse
import os
import re
import tempfile
from pathlib import Path

import patch_checks
from d_packets import bound_rows
from exercise_receipts import read
from exercises import practice, save, sha
from patch_retained import harness
from public_replay import schedule
from rust_checks import Sandbox

CASES = ("multiple", "han_context", "ambiguous", "missing", "newline", "no_newline")
POSITION = "        let position = match positions.as_slice() {"
SUCCESS = "    Ok(updated)"
MATCH_FAULT = """
        if (fault == "missing" && positions.is_empty())
            || (fault == "ambiguous" && positions.len() > 1) {
            return Ok(original.to_owned());
        }
"""
OUTPUT_FAULT = r"""
    match fault.as_str() {
        "multiple" if hunks.len() > 1 => updated.push('!'),
        "han_context" if hunks.iter().any(|h| h.before.iter().any(|line|
            h.after.contains(line) && line.chars().any(|c| ('\u{4e00}'..='\u{9fff}').contains(&c))
        )) => updated.push('!'),
        "newline" if trailing_newline => { updated.pop(); },
        "no_newline" if !trailing_newline => updated.push('\n'),
        _ => {}
    }
"""


def instrument(source):
    prod, marker, tests = source.partition("#[cfg(test)]")
    start = "    let trailing_newline = original.ends_with('\\n');"
    if not marker or any(prod.count(line) != 1 for line in (start, POSITION, SUCCESS)):
        raise ValueError("unknown applier")
    return (
        prod.replace(
            start, '    let fault = std::env::var("D08_FAULT").unwrap();\n' + start
        )
        .replace(POSITION, MATCH_FAULT + POSITION)
        .replace(SUCCESS, OUTPUT_FAULT + SUCCESS)
        + marker
        + tests
    )


def failures(code, log, expected):
    names = re.findall(r"^test ([\w:]+) \.\.\. (ok|FAILED)$", log, re.MULTILINE)
    failed = sorted(n for n, status in names if status == "FAILED")
    kind = "FAILED" if failed else "ok"
    totals = f"test result: {kind}. {len(names) - len(failed)} passed; {len(failed)} failed; 0 ignored;"
    if (
        not expected
        or len(names) != len(expected)
        or {k for k, _ in names} != expected
        or code != (101 if failed else 0)
        or log.count("test result:") != 1
        or totals not in log
    ):
        raise ValueError("invalid test run")
    for name in failed:
        section = log.split(f"---- {name} stdout ----\n")
        if len(section) != 2 or not re.search(
            r"assertion |unwrap_err\(\).*Ok", section[1].split("\n\n")[0]
        ):
            raise ValueError("review failure before attributing to fault")
    return failed


def replay(folder, dest, receipt):
    dest.mkdir()
    with tempfile.TemporaryDirectory(prefix="patch-probe-") as tmp:
        root = Path(tmp).resolve() / "repo"
        practice.prepare(practice.TASKS["D08"], root)
        parser = patch_checks.PARSER
        original = (root / parser).read_text()
        if patch_checks.candidate(root, folder) != receipt["delta"]:
            raise ValueError("changed patch")
        paths = {Path(k) for k in read(folder / "turn-1/delta.json")}
        (applier,) = paths - {
            parser,
            parser.parent / "guarded_patch.rs",
            parser.parent.with_suffix(".rs"),
        }
        if applier.parent != parser.parent or applier.name not in {
            "patch_apply.rs",
            "patch_text.rs",
        }:
            raise ValueError("unexpected application module")
        modules = {p.stem: (root / p).read_text() for p in (parser, applier)}
        if (
            "fn apply_update_hunks(" in modules[parser.stem]
            or "fn parse_patch(" not in modules[parser.stem]
            or "fn parse_patch(" in modules[applier.stem]
            or "fn apply_update_hunks(" not in modules[applier.stem]
        ):
            raise ValueError("manual module review needed")
        source, _, tests = harness(original, modules)
        if len(tests) != receipt["submitted_tests"]:
            raise ValueError("different submitted tests")
        modules[applier.stem] = instrument(modules[applier.stem])
        stage = root / "tools/builtin"
        stage.mkdir(parents=True)
        for name, content in modules.items():
            (stage / (name + ".rs")).write_text(content)
        (root / "probe.rs").write_text(source)
        sandbox = Sandbox(root)
        code, out, err = sandbox.run(
            "rustc", "--edition=2021", "--test", "probe.rs", "-o", "probe"
        )
        (dest / "build.log").write_text(out + err)
        if code:
            raise ValueError("compile failed")
        results = {}
        for case in ("clean", *CASES):
            sandbox.env["D08_FAULT"] = case
            # Only modules submitted by the client. Exclude the four externally added controls.
            code, out, err = sandbox.run(
                root / "probe", "--skip", "::retained::", "--test-threads=1"
            )
            log = dest / (case + ".log")
            log.write_text(out + err)
            failed = failures(code, out, tests)
            if err or (case == "clean" and failed):
                raise ValueError("invalid clean control or stderr")
            results[case] = {"failed": failed, "log": sha(log)}
        return {
            "module": applier.stem,
            "cases": results,
            "detected": [k for k in CASES if results[k]["failed"]],
        }


def analyze(root, registration, continuation, collection, retained, output):
    catalog = bound_rows(collection, registration, continuation)
    receipts = read(retained)
    observations = {tuple(row["order"]): row for row in receipts["records"]}
    if (
        receipts["registration"] != sha(registration)
        or len(observations) != len(receipts["records"])
        or len(observations) != 15
    ):
        raise ValueError("different retained suite")
    output.mkdir()
    records = []
    for order, folder, _ in schedule(root, registration, continuation, "D08"):
        receipt = observations.pop(tuple(order))
        bound = catalog.pop(tuple(order))
        if (
            bound["result"] != sha(folder / "result.json")
            or receipt["delivered"] != bound["delivered"]
        ):
            raise ValueError("different attempt")
        key = "-".join(map(str, order))
        print(key, flush=True)
        result = replay(folder, output / key, receipt)
        records.append({"order": order, "delivered": receipt["delivered"], **result})
    return {
        "scope": "D08 submitted tests, including preserved tests. No external controls counted. Context here means a shared line with a Han character. No credit or score changes.",
        "driver": sha(Path(__file__)),
        "retained": sha(retained),
        "collection": sha(collection),
        "records": records,
    }


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for key in (
        "root",
        "registration",
        "continuation",
        "collection",
        "retained",
        "output",
    ):
        parser.add_argument(key, type=Path)
    args = parser.parse_args()
    save(args.output / "report.json", analyze(**vars(args)))
