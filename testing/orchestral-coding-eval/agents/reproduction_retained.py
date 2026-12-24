"""Replay production with pinned tests when a successful Rust run omitted old names."""

import argparse
import os
import shutil
import tempfile
from pathlib import Path

from diagnosis_checks import CHECKS, DEVELOPMENT, verify
from diagnosis_production import MARK, production
from diagnosis_review import confirm_hold
from diagnosis_sensitivity import transfer_tasks
from exercise_receipts import read
from exercises import practice, save, sha, snapshot
from holdout_checks import overlay
from rust_checks import Sandbox


def selected(result, name):
    _, _, independent, retained = CHECKS[name]
    missing = set(result["missing"])
    return (
        result["exit"] == 0
        and not result["verified"]
        and bool(missing)
        and independent not in missing
        and missing <= set(retained)
    )


def restore(root, turn, source):
    """Keep all production changes. Require a single trailing test module per file."""
    buffer = root.parent / "overlay"
    buffer.mkdir()
    overlay(buffer, turn)
    changes = set(map(Path, read(turn / "delta.json")))
    if source not in changes:
        raise ValueError("missing production change")
    external = "#[cfg(test)]\nmod tests;"
    for path in sorted(changes, key=lambda p: (len(p.parts), p)):
        if path not in changes:
            continue
        if (
            path.parent != source.parent
            or path.suffix != ".rs"
            or not (root / path).is_file()
        ):
            raise ValueError("unexpected source file")
        old, new = (p / path for p in (root, buffer))
        before, after = old.read_text(), new.read_text()
        if before.rstrip().endswith(external):
            tests = path.with_suffix("") / "tests.rs"
            if (
                tests not in changes
                or not (root / tests).is_file()
                or not after.rstrip().endswith(external)
                or after.count("#[cfg(test)]") != 1
                or "#[test]" in after
            ):
                raise ValueError("changed external test layout")
            old.write_text(after)
            changes.remove(tests)
            continue
        text, _ = production(before, after)
        for src in (before, after):
            if [
                s for s in src.split(MARK)[1].splitlines() if s and not s[0].isspace()
            ] != ["}"]:
                raise ValueError("ambiguous module boundary")
        old.write_text(text)
    return {str(k): sha(root / k) for k in sorted(changes)}


def replay(task, attempt, dest, audit):
    name = task["id"]
    source = Path(task["edits"][0][0])
    package = Path(*source.parts[:2])
    module, flags, check, original = CHECKS[name]
    probe = DEVELOPMENT / f"{name}.rs"
    with tempfile.TemporaryDirectory(prefix="retained-") as tmp:
        root = Path(tmp).resolve() / "ws"
        practice.prepare(task, root)
        if snapshot(root)[0] != read(attempt / "initial.json"):
            raise ValueError("different source")
        modules = restore(root, attempt / "turn-1", source)
        with (root / package / module).open("a") as f:
            f.write("\n" + probe.read_text())
        log = dest / "stdout"
        err = dest / "stderr"
        if not audit:
            if shutil.disk_usage(dest.parent).free < 6 * 2**30:
                raise ValueError("insufficient space")
            dest.mkdir()
            before = snapshot(root)[0]
            code, out, errors = Sandbox(root).run(
                "cargo",
                "test",
                "--locked",
                "--offline",
                "-p",
                package.name,
                *flags,
                "--",
                "--exact",
                check,
                *original,
                timeout=360,
            )
            if snapshot(root)[0] != before:
                raise ValueError("changed source")
            log.write_text(out)
            err.write_text(errors)
        else:
            code = read(dest / "receipt.json")["exit"]
        record = dict(
            modules=modules,
            probe=sha(probe),
            stdout=sha(log),
            stderr=sha(err),
            **verify(code, log.read_text(), name),
        )
        if audit:
            if record != read(dest / "receipt.json"):
                raise ValueError("changed replay")
        else:
            save(dest / "receipt.json", record)
        return {
            "verified": record["verified"],
            "exit": code,
            "receipt": sha(dest / "receipt.json"),
        }


def run(root, registration, supplement, reviews, output, report, *, audit=False):
    plan, invoice, review = (
        read(root / "plan.json"),
        read(supplement),
        read(reviews / "review.json"),
    )
    tasks = transfer_tasks(plan)
    order = list(map(tuple, plan["order"]))
    rows = {tuple(r["order"]): r for r in review["rows"]}
    if (
        plan["panel"] != "reproduction"
        or read(registration)
        != {k: v for k, v in plan.items() if k not in {"started", "config"}}
        or review["registration"] != sha(registration)
        or review["incomplete_metering"] != sha(supplement)
        or not review["plan"] == invoice["plan_digest"] == sha(root / "plan.json")
        or not len(set(order))
        == len(order)
        == len(review["rows"])
        == invoice["recorded"]
        == 80
        or invoice["missing"]
        or set(order) != set(rows)
    ):
        raise ValueError("unmatched reproduction study")
    selected_rows = []
    for entry, charge in zip(order, invoice["attempts"], strict=True):
        name, rep, arm = entry
        key = f"{name}-{rep}-{arm}"
        attempt, evidence, row = root / key, reviews / key, rows[entry]
        if (
            entry != (charge["task"], charge["repetition"], charge["arm"])
            or sha(attempt / "result.json") != charge["result_digest"]
        ):
            raise ValueError("inconsistent attempt")
        if confirm_hold(tasks[name], attempt, entry, row, charge):
            continue
        file, log = evidence / "checks.json", evidence / "cargo.log"
        checked = read(file)
        result = verify(checked["exit"], log.read_text(), name)
        if (
            sha(file) != row["receipt"]
            or not sha(log) == row["log"] == checked["log"]
            or not sha(attempt / "turn-1/delta.json")
            == row["delta"]
            == checked["delta"]
            or not checked["probe"]
            == plan["checks"][name]
            == sha(DEVELOPMENT / f"{name}.rs")
            or checked["driver"] != plan["sources"]["diagnosis_checks.py"]
            or checked["task"] != name
            or any(checked[k] != v for k, v in result.items())
            or result["verified"] != row["verified"]
            or result["exit"] != row["exit"]
        ):
            raise ValueError("changed behavior review")
        if selected(result, name):
            selected_rows.append((key, tasks[name], attempt, row, result["missing"]))
    output.mkdir(exist_ok=audit)
    results = []
    for key, task, attempt, row, missing in selected_rows:
        fresh = replay(task, attempt, output / key, audit)
        results.append(
            {
                "order": row["order"],
                "original": row["receipt"],
                "missing": missing,
                **fresh,
            }
        )
        print(key, fresh["verified"], flush=True)
    save(
        report,
        {
            "scope": "Unscored reproduction supplement. Restore original test modules only when the independent probe passed and exact retained names were missing. Original reviews unchanged.",
            "registration": sha(registration),
            "supplement": sha(supplement),
            "reviews": sha(reviews / "review.json"),
            "driver": sha(Path(__file__)),
            "screened": len(order),
            "rows": results,
        },
    )


if __name__ == "__main__":
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    for k in ("root", "registration", "supplement", "reviews", "output", "report"):
        cli.add_argument(k, type=Path)
    cli.add_argument("--audit", action="store_true")
    run(**vars(cli.parse_args()))
