"""Supplemental DN1 core behavior. Preserve the registered scope holds."""

import argparse
import difflib
import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

from diagnosis_cases import DEVELOPMENT
from diagnosis_sensitivity import clean_root, outcomes, prepare
from exercise_receipts import read
from exercises import HERE, practice, save, sha, snapshot
from meter import digest
from nested_cases import CHECKS
from practice_review import delta
from rust_checks import Sandbox

REG = HERE.parent / "reports/2026-12-24-nested-registered.json"
CLI = "apps/orchestral-cli/src/runtime/client/config.rs"
MENU = "apps/orchestral-cli/src/tui/models/tests.rs"
MARK = "#[cfg(test)]\nmod tests"
NAMES = sorted(CHECKS["DN1"][2:3] + tuple(CHECKS["DN1"][3]))


def extra(path, before, after):
    """Accept only inserted literal test inputs at the reviewed pinned positions."""
    allowed = {
        CLI: (
            range(615, 620),
            r'ReasoningPreference::(?:On|High|Custom\("(?:effort:)*high"\.into\(\)\)|from_effort\("(?:effort:)+high"\)\.unwrap\(\)),',
        ),
        MENU: ({495}, r'\("(?:effort:)+high", "(?:effort:)+high"\),'),
    }
    if path not in allowed:
        raise ValueError("unreviewed CLI file")
    positions, pattern = allowed[path]
    new = after.splitlines(True)
    additions = []
    for tag, i, _, a, b in difflib.SequenceMatcher(
        None, before.splitlines(True), new, autojunk=False
    ).get_opcodes():
        if tag == "equal":
            continue
        if (
            tag != "insert"
            or i not in positions
            or not all(re.fullmatch(pattern, s.strip()) for s in new[a:b])
        ):
            raise ValueError("not a reviewed test-table addition")
        additions.extend(new[a:b])
    if not additions:
        raise ValueError("empty CLI change")
    return len(additions)


def separate(text):
    if text.count(MARK) != 1:
        raise ValueError("unclear production boundary")
    return text.split(MARK)


def run_one(template, initial, source, path, out, recheck):
    key = digest(source)
    dest = out / key
    if not recheck and not dest.exists():
        if shutil.disk_usage(out).free < 2**30:
            raise ValueError("insufficient local space")
        with clean_root(template) as root:
            subprocess.run(["/bin/cp", "-pcR", template, root], check=True, timeout=60)
            if snapshot(root)[0] != initial:
                raise ValueError("changed template")
            (root / path).write_text(source)
            box = Sandbox(root)
            box.env["CARGO_BUILD_JOBS"] = "2"
            code, stdout, stderr = box.run(
                "cargo",
                "test",
                "--locked",
                "--offline",
                "-p",
                "orchestral-core",
                "--lib",
                "--",
                "--exact",
                *NAMES,
                timeout=240,
            )
            if sha(root / path) != key:
                raise ValueError("source changed")
        dest.mkdir()
        (dest / "stdout").write_text(stdout)
        (dest / "stderr").write_text(stderr)
        save(
            dest / "result.json",
            {
                "exit": code,
                "source": key,
                "stdout": sha(dest / "stdout"),
                "stderr": sha(dest / "stderr"),
            },
        )
    r = read(dest / "result.json")
    if (
        r["source"] != key
        or sha(dest / "stdout") != r["stdout"]
        or sha(dest / "stderr") != r["stderr"]
        or "Compiling orchestral-core v" not in (dest / "stderr").read_text()
    ):
        raise ValueError("changed result or reused candidate")
    return {**r, "failed": outcomes(r["exit"], (dest / "stdout").read_text(), NAMES)}


def review(live, out, report, recheck):
    plan = read(live / "plan.json")
    probe = DEVELOPMENT / "DN1.rs"
    if {k: v for k, v in plan.items() if k not in ("started", "config")} != read(
        REG
    ) or sha(probe) != plan["checks"]["DN1"]:
        raise ValueError("registration changed")
    template = out / "template"
    task = plan["cases"]["DN1"]
    if not recheck and not template.exists():
        with clean_root(template) as root:
            prepare(task, root)
            root.rename(template)
    with tempfile.TemporaryDirectory() as tmp:
        src = Path(tmp).resolve() / "workspace"
        practice.prepare(task, src)
        initial = snapshot(src)[0]
        ((path, good, bad),) = task["edits"]
        broken, tests = separate((src / path).read_text())
        if (
            broken.count(bad) != 1
            or "#[cfg(test)]\nmod tests;"
            not in (src / MENU).parent.with_suffix(".rs").read_text()
        ):
            raise ValueError("unexpected pinned source")
        reference = broken.replace(bad, good)
        rows = []
        builds = {}
        entries = [e for e in plan["order"] if e[0] == "DN1"]
        for entry in ["fault", "reference", *entries]:
            row = {"order": entry}
            if isinstance(entry, str):
                code = broken if entry == "fault" else reference
            else:
                folder = live / "-".join(map(str, entry))
                result = read(folder / "result.json")
                changes = delta(folder / "turn-1")
                if (
                    initial != read(folder / "initial.json")
                    or entry != read(folder / "window.json")["order"]
                    or result["arm"] != entry[2]
                    or path not in changes
                    or any(
                        not v or v["mode"] != initial[k]["mode"]
                        for k, v in changes.items()
                    )
                ):
                    raise ValueError("starting tree, result or edit changed")
                code, _ = separate(changes.pop(path)["text"])
                row.update(
                    result=sha(folder / "result.json"),
                    delta=sha(folder / "turn-1/delta.json"),
                    delivered=result["delivered"],
                    cli_test_inputs={
                        k: extra(k, (src / k).read_text(), v["text"])
                        for k, v in changes.items()
                    },
                )
            source = code + MARK + tests + "\n" + probe.read_text()
            key = digest(source)
            if key not in builds:
                builds[key] = run_one(template, initial, source, path, out, recheck)
                print(entry, builds[key]["failed"], flush=True)
            rows.append({**row, "build": key, "core_checks": not builds[key]["failed"]})
        if (
            len(entries) != 20
            or rows[0]["core_checks"]
            or not rows[1]["core_checks"]
            or builds[rows[0]["build"]]["failed"] != NAMES
        ):
            raise ValueError("invalid control or matrix")
        save(
            report,
            {
                "scope": "Supplemental production-only DN1 with original tests and frozen independent probe. CLI table additions checked structurally only. No submitted test sensitivity, scope or release credit.",
                "driver": sha(Path(__file__)),
                "registration": sha(REG),
                "plan": sha(live / "plan.json"),
                "checks": NAMES,
                "builds": builds,
                "rows": rows,
            },
        )


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    for k in ("live", "out", "report"):
        parser.add_argument(k, type=Path)
    parser.add_argument("--recheck", action="store_true")
    review(**vars(parser.parse_args()))
