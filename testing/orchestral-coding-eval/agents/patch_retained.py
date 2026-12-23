"""Replay D08's four frozen unit tests after splitting the parser and applier.

This supplements the original Cargo logs. Never rewrite them or credit a renamed
test on the strength of a matching name. All four original test bodies run again.
"""

import argparse
import hashlib
import json
import os
import re
import tempfile
from pathlib import Path

from exercise_receipts import delivered, read
from exercise_stage import match_registration
from exercises import plan, practice, save, sha
import patch_checks as old
from rust_checks import Sandbox


def harness(parser, modules):
    marker = "#[cfg(test)]\nmod tests {"
    if parser.count(marker) != 1:
        raise ValueError("expected one original parser test module")
    frozen = parser[parser.index(marker):]
    names = old.names(frozen)
    if len(names) != 4:
        raise ValueError("expected exactly four original tests")
    applier, = [
        name for name, src in modules.items() if "fn apply_update_hunks(" in src
    ]
    declarations = []
    tests = set()
    for name, source in modules.items():
        if not re.fullmatch(r"patch_\w+", name):
            raise ValueError("unexpected module path")
        declarations.append(f"mod {name};")
        tests.update(f"tools::builtin::{name}::tests::{t}" for t in old.names(source))
    prefix = "tools::builtin::retained::tests::"
    expected = {prefix + n for n in names}
    # Reconstruct the old imports outside the verbatim test module.
    source = "\n".join([
        "mod tools { pub mod builtin {",
        *declarations,
        "mod retained {",
        "use super::patch_parser::{parse_patch, PatchOperation};",
        f"use super::{applier}::apply_update_hunks;",
        frozen,
        "} } }",
    ])
    return source, expected, tests


def verdict(code, log, expected, submitted):
    successes = re.findall(r"^test ([a-zA-Z_0-9:]+) \.\.\. ok$", log, re.MULTILINE)
    wanted = expected | submitted
    missing = sorted(n for n in wanted if successes.count(n) != 1)
    return {
        "missing": missing,
        "exit": code,
        "submitted_tests": len(submitted),
        "original_tests": len(expected),
        "verified": bool(
            code == 0 and not missing and len(expected) == 4 and submitted
            and len(successes) == len(wanted)
            and f"test result: ok. {len(wanted)} passed; 0 failed; 0 ignored;" in log
        ),
    }


def replay(destination, attempt=None, mutant=False):
    destination.mkdir()
    with tempfile.TemporaryDirectory(prefix="retained-") as tmp:
        root = Path(tmp).resolve() / "repo"
        practice.prepare(practice.TASKS["D08"], root)
        parser = (root / old.PARSER).read_text()
        integration = (root / old.SUITE).read_text() + "\n" + old.EXTRA.read_text()
        delta = old.candidate(root, attempt) if attempt else None
        files = {old.PARSER}
        if attempt:
            paths = read(attempt / "turn-1/delta.json")
            files.update(
                Path(p) for p in paths if Path(p).parent == old.PARSER.parent
                and Path(p).stem.startswith("patch_") and p.endswith(".rs")
            )
        modules = {p.stem: (root / p).read_text() for p in sorted(files)}
        if mutant:
            needle = "if trailing_newline {"
            if attempt or parser.count(needle) != 1:
                raise ValueError("mutation only supported for the control")
            modules["patch_parser"] = parser.replace(needle, "if !trailing_newline {")
        source, frozen, submitted = harness(parser, modules)
        stage = root / "tools/builtin"
        stage.mkdir(parents=True)
        for name, content in modules.items():
            (stage / f"{name}.rs").write_text(content)
        (root / "retained.rs").write_text(source)
        sandbox = Sandbox(root)
        code, out, err = sandbox.run(
            "rustc", "--edition=2021", "--test", "retained.rs", "-o", "retained",
        )
        (destination / "build.log").write_text(out + "\n" + err)
        if code:
            raise ValueError("module build unresolved")
        code, out, err = sandbox.run(root / "retained", "--test-threads=1")
        (destination / "tests.log").write_text(out + "\n" + err)
        result = verdict(code, out, frozen, submitted)
        result.update(
            delta=delta, fixture=sha(root / "retained.rs"),
            test_log=sha(destination / "tests.log"),
            control_mutation=mutant,
        )
        if attempt:
            result.update(
                integration_probe=hashlib.sha256(integration.encode()).hexdigest(),
                integration_tests=sorted(old.names(integration)),
            )
        save(destination / "retained.json", result)
        return result


def collect(campaign, registration, original, output):
    meta = read(campaign / "plan.json")
    reg = match_registration(meta, registration)
    order = [v for v in meta["order"] if v[0] == "D08"]
    if (
        meta["tasks"] != sha(practice.HERE / "tasks.json")
        or [tuple(v) for v in meta["order"]] != plan(list(practice.TASKS.values()), 5)
        or len(order) != 15
    ):
        raise ValueError("unknown trial order or task")
    observations = read(original / "observations.json")
    output.mkdir()
    controls = [replay(output / tag, mutant=tag == "mutant") for tag in ("reference", "mutant")]
    red = controls[1]
    if (
        not controls[0]["verified"] or red["verified"]
        or not any("::retained::" in n and "newline" in n for n in red["missing"])
    ):
        raise ValueError("failed to distinguish the newline mutant")
    report = {
        "scope": "Additional execution of the original and submitted parser tests. Does not replace initial observations or grade claims, design or constraints.",
        "registration": reg,
        "original": sha(original / "observations.json"),
        "driver": sha(Path(__file__)),
        "controls": controls,
        "records": [],
    }
    for entry, observed in zip(order, observations, strict=True):
        key = "-".join(map(str, entry))
        folder = campaign / key
        checks = original / key / "turn-1"
        receipt = read(checks / "checks.json")
        turn, = observed["turns"]
        window = read(folder / "window.json")
        ok = bool(delivered(folder, practice.TASKS["D08"], read(folder / "result.json")))
        if (
            entry != observed["order"] or window["order"] != entry
            or window["position"] != meta["order"].index(entry)
            or sha(folder / "result.json") != observed["result"]
            or sha(checks / "checks.json") != turn["checks"]
            or observed["delivered"] != ok or receipt["mutant"]
            or sha(Path(old.__file__)) != receipt["driver"]
            or sha(old.HERE / "rust_checks.py") != receipt["sandbox"]
            or any(sha(checks / f"{k}.log") != turn["logs"][k] for k in ("integration", "parser"))
        ):
            raise ValueError("mismatched independent observation")
        result = replay(output / key, attempt=folder)
        tests = result.pop("integration_tests")
        status = old.check_result(
            receipt["integration"]["exit"], (checks / "integration.log").read_text(), tests
        )
        if (
            len(tests) != 14 or status != receipt["integration"]
            or result["delta"] != receipt["delta"] or result["delta"] != turn["delta"]
            or result["integration_probe"] != receipt["probe"]
        ):
            raise ValueError("different integration suite or candidate")
        report["records"].append({
            "order": entry, "integration": status["verified"], "delivered": ok,
            "prior_missing_names": receipt["parser"]["missing"], **result,
        })
        print(key, ok, status["verified"], result["verified"], result["missing"], flush=True)
        save(output / "report.json", report)


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("campaign", "registration", "original", "output"):
        parser.add_argument(key, type=Path)
    collect(**vars(parser.parse_args()))
