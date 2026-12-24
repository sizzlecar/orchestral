"""Exercise D10 verify() with real libtest commands alongside the frozen field checks."""

import argparse
import json
import os
import re
import tempfile
from pathlib import Path

import classifier_replay
from diagnosis_production import MARK, production
from diagnosis_sensitivity import clean_root
from exercise_receipts import read
from exercise_stage import match_registration
from exercises import HERE, practice, save, sha, snapshot
from patch_context_replay import digest
from practice_review import delta
from rust_checks import PACKAGE
from verification_diagnostics import DIGEST, EXTRA, FILE

FIELDS = HERE.parent / "reports/2026-12-23-selection-details.json"
MANIFEST = (
    '[package]\nname = "subject"\nversion = "0.1.0"\nedition = "2021"\n[workspace]\n'
)
LOCK = 'version = 3\n\n[[package]]\nname = "subject"\nversion = "0.1.0"\n'
SOURCE = """
mod partial { #[test] fn one() {} }
mod prefix { #[test] fn one_more() {} #[test] fn two() {} }
mod skipped { #[test] fn one() {} #[test] #[ignore] fn two() {} }
mod reason { #[test] fn one() {} #[test] #[ignore = "disabled"] fn two() {} }
mod complete { #[test] fn one() {} #[test] fn two() {} }
mod red { #[test] fn one() {} #[test] fn two() { panic!("assertion control") } }
"""
CASES = {
    "empty": {},
    "partial": {"one": "ok"},
    "prefix": {"one_more": "ok", "two": "ok"},
    "skipped": {"one": "ok", "two": "ignored"},
    "reason": {"one": "ok", "two": "ignored, disabled"},
    "complete": {"one": "ok", "two": "ok"},
    "red": {"one": "ok", "two": "FAILED"},
    "compile": {},
}
PROBE = """
#[test]
fn observe_public_decision() {
    let base = std::path::PathBuf::from(std::env::var_os("OBSERVATION_ROOT").unwrap());
    for name in __CASES__ {
        let workspace = base.join(if name == "compile" { "invalid" } else { "valid" });
        let log = base.join("logs").join(name);
        let task = crate::task::Task {
            id: name.into(), category: "verification".into(), prompt: "test".into(),
            inspect_first: false, mutations: vec![],
            checks: vec![crate::task::Check {
                package: "subject".into(), target: "lib".into(), filter: format!("{name}::"),
                expected_tests: vec![format!("{name}::one"),format!("{name}::two")],
            }],
        };
        let result = verify(&task, &workspace, &log, 30).unwrap();
        std::fs::write(log.join("result.json"), serde_json::to_vec(&result).unwrap()).unwrap();
    }
}
""".replace("__CASES__", json.dumps(list(CASES)))
TEST = "verify::observe_public_decision"


def check(name, result, stdout, stderr):
    (cmd,) = result["commands"]
    phase = cmd["process"]
    if (
        phase["timed_out"] is not False
        or phase["output_limit"] is not False
        or phase["exit_code"] != (101 if name in ("red", "compile") else 0)
        or cmd["expected_tests"] != [name + "::one", name + "::two"]
    ):
        raise ValueError(f"unexpected process or filter for {name}")
    lines = stdout.splitlines()
    names = [
        s for s in lines if s.startswith("test ") and not s.startswith("test result:")
    ]
    reports = [s for s in lines if s.startswith("test result:")]
    expected = CASES[name]
    if name == "compile":
        if stdout.strip() or "error: intended compile failure" not in stderr:
            raise ValueError("unexpected compiler output")
    else:
        wanted = [
            f"test {name}::{label} ... {state}" for label, state in expected.items()
        ]
        states = list(expected.values())
        verdict = "FAILED" if "FAILED" in states else "ok"
        prefix = (
            f"test result: {verdict}. {states.count('ok')} passed; {states.count('FAILED')} failed; "
            f"{sum(s.startswith('ignored') for s in states)} ignored; 0 measured; "
        )
        if (
            sorted(names) != sorted(wanted)
            or len(reports) != 1
            or not reports[0].startswith(prefix)
        ):
            raise ValueError(f"unexpected test inventory for {name}: {names} {reports}")
    if any(type(result[k]) is not bool for k in ("passed", "assertion_failure")):
        raise ValueError("missing verdict")
    return {
        "decision_ok": result["passed"] == (name == "complete")
        and result["assertion_failure"] == (name == "red"),
        "passed": result["passed"],
        "assertion_failure": result["assertion_failure"],
        "missing": cmd["missing_tests"],
        "failed": cmd["failed_tests"],
    }


def probe(box, candidate, dest):
    body, marker, _ = candidate.partition(MARK)
    if not marker or body.count("pub fn verify(") != 1:
        raise ValueError("unexpected verifier")
    base = box.root.parent / "probes"
    for key, code in (
        ("valid", SOURCE),
        ("invalid", 'compile_error!("intended compile failure");\n'),
    ):
        project = base / key
        (project / "src").mkdir(parents=True)
        (project / "Cargo.toml").write_text(MANIFEST)
        (project / "Cargo.lock").write_text(LOCK)
        (project / "src/lib.rs").write_text(code)
    box.env["OBSERVATION_ROOT"] = str(base)
    (box.root / FILE).write_text(body + "\n" + PROBE)
    before = snapshot(box.root)[0]
    dest.mkdir()
    code, out, err = box.run(
        "cargo",
        "test",
        "--locked",
        "--offline",
        "-p",
        PACKAGE.name,
        "--",
        "--exact",
        TEST,
        "--test-threads=1",
        "--nocapture",
        timeout=360,
    )
    log = dest / "driver.log"
    log.write_text(out + "\n" + err)
    if (
        code != 0
        or out.splitlines().count(f"test {TEST} ... ok") != 1
        or "test result: ok. 1 passed; 0 failed; 0 ignored;" not in out
        or re.findall(r"(?m)^ *Compiling (\S+)", err) != [PACKAGE.name]
        or snapshot(box.root)[0] != before
    ):
        raise ValueError(f"unconfirmed isolated probe {dest.name}")
    checks = {}
    evidence = {}
    for name in CASES:
        path = base / "logs" / name
        for source in [
            path / "result.json",
            path / "0/stdout.txt",
            path / "0/stderr.txt",
        ]:
            target = dest / (name + "-" + source.name)
            target.write_bytes(source.read_bytes())
            evidence[target.name] = sha(target)
        checks[name] = check(
            name,
            read(path / "result.json"),
            (path / "0/stdout.txt").read_text(),
            (path / "0/stderr.txt").read_text(),
        )
    return {
        "production": digest(body),
        "log": sha(log),
        "evidence": evidence,
        "wrong_decisions": [n for n, row in checks.items() if not row["decision_ok"]],
        "checks": checks,
    }


def collect(root, registration, output):
    plan = read(root / "plan.json")
    report = read(FIELDS)
    rows = report["rows"]
    if (
        match_registration(plan, registration) != report["registration"]
        or report["check"] != DIGEST
        or len(rows) != 15
        or [r["order"] for r in rows] != [o for o in plan["order"] if o[0] == "D10"]
    ):
        raise ValueError("different panel")
    output.mkdir()
    task = practice.TASKS["D10"]
    with tempfile.TemporaryDirectory(prefix="public-decision-") as tmp:
        template = Path(tmp).resolve() / "repo"
        with clean_root(template) as workspace:
            practice.prepare(task, workspace)
            seed = snapshot(workspace)[0]
            classifier_replay.prepare_dependencies(workspace, seed)
            workspace.rename(template)
        ((name, healthy, fault),) = task["edits"]
        original = (template / FILE).read_text()
        if FILE.as_posix() != name or original.count(fault) != 1:
            raise ValueError("unexpected seed")

        def run(label, candidate):
            with classifier_replay.isolated(template, seed) as box:
                result = probe(box, candidate, output / label)
            save(output / label / "receipt.json", result)
            print(label, result["wrong_decisions"], flush=True)
            return {
                "wrong_decisions": result["wrong_decisions"],
                "production": result["production"],
                "receipt": sha(output / label / "receipt.json"),
            }

        controls = {
            "reference": run("reference", original.replace(fault, healthy)),
            "fault": run("fault", original),
        }
        if controls["reference"]["wrong_decisions"] or controls["fault"][
            "wrong_decisions"
        ] != ["empty", "partial", "prefix", "skipped", "reason"]:
            raise ValueError("control mismatch")
        summary = []
        for item in rows:
            label = "-".join(map(str, item["order"]))
            folder = (root / label).resolve(strict=True)
            turn = folder / "turn-1"
            changes = delta(turn)
            if (
                read(folder / "initial.json") != seed
                or sha(turn / "delta.json") != item["delta"]
                or set(changes) not in ({name}, EXTRA)
                or (name in changes) != item["modified_target"]
            ):
                raise ValueError("different submission")
            source = (
                production(original, changes[name]["text"])[0]
                if name in changes
                else original
            )
            summary.append(
                {
                    "order": item["order"],
                    "fields_match": not (
                        item["different_missing"] or item["different_failed"]
                    ),
                    **run(label, source),
                }
            )
    save(
        output / "report.json",
        {
            "scope": "Public D10 final verify() on eight real Cargo filters. Additional observations of passed and assertion_failure only. The frozen field, scope, regression and delivery criteria remain in force.",
            "driver": sha(Path(__file__)),
            "fields": sha(FIELDS),
            "isolation": sha(HERE / "classifier_replay.py"),
            "controls": controls,
            "rows": summary,
        },
    )


if __name__ == "__main__":
    os.umask(0o077)
    p = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "registration", "output"):
        p.add_argument(key, type=Path)
    collect(**vars(p.parse_args()))
