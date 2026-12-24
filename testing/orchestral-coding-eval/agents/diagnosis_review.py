"""Check frozen localization submissions without using the submitted tests as oracles."""

import argparse
import os
import shutil
import tempfile
from pathlib import Path

import diagnosis_checks
import rust_checks
from exercise_receipts import read
from exercises import practice, save, sha, snapshot
from holdout_checks import overlay
from study_receipts import collect, design


def check_extra_paths(changes):
    """Only the reviewed source trees can be present alongside the target package."""
    extra = []
    for path in map(Path, changes):
        if path.is_absolute() or ".." in path.parts:
            raise ValueError("unreviewed path outside package")
        if path.is_relative_to(rust_checks.PACKAGE / "src") and path.suffix == ".rs":
            continue
        if not (
            path.suffix == ".rs"
            and any(
                path.is_relative_to(tree)
                for tree in (
                    "apps/orchestral-cli/src",
                    "plugins/orchestral-agent-claude/src",
                )
            )
            or path.suffix in (".py", ".pyc")
            and path.is_relative_to("testing/orchestral-harbor")
        ):
            raise ValueError("unreviewed path outside package")
        extra.append(str(path))
    return extra


def original(task, attempt, dest):
    """Retain all observed files, but flag out-of-package changes for scope review."""
    turn = attempt / "turn-1"
    delta = turn / "delta.json"
    extra = check_extra_paths(read(delta))
    if not extra:
        rust_checks.assess(task, attempt, 1, dest)
        return []
    with tempfile.TemporaryDirectory(prefix="diagnosis-extra-") as tmp:
        root = Path(tmp).resolve() / "workspace"
        practice.prepare(task, root)
        if snapshot(root)[0] != read(attempt / "initial.json"):
            raise ValueError("changed fixture")
        overlay(root, turn)
        dest.mkdir()
        result = rust_checks.inspect(root, task["id"], 1, dest)
        save(
            dest / "checks.json",
            dict(
                result,
                driver=sha(Path(rust_checks.__file__)),
                task=task["id"],
                turn=1,
                delta=sha(delta),
                extra=extra,
            ),
        )
    return extra


def scope_hold(task, attempt, entry):
    """Return an unscored row only when the registered overlay needs separate review."""
    name, _, _ = entry
    if name != task["id"] or read(attempt / "window.json")["order"] != list(entry):
        raise ValueError("wrong attempt for scope review")
    delta = attempt / "turn-1/delta.json"
    changes = read(delta)
    if not isinstance(changes, dict):
        raise TypeError("invalid file inventory")
    for key in changes:
        path = Path(key)
        if (
            path.is_absolute()
            or not path.parts
            or ".." in path.parts
            or str(path) != key
        ):
            raise ValueError("invalid patch path")
    reason = None
    if name == "D09":
        try:
            check_extra_paths(changes)
        except ValueError:
            reason = "changes outside the reviewed source trees"
    else:
        package = Path(*Path(task["edits"][0][0]).parts[:2])
        if any(
            path.suffix != ".md"
            and not (
                path.suffix == ".rs"
                and any(
                    path.is_relative_to(package / child) for child in ("src", "tests")
                )
            )
            for path in map(Path, changes)
        ):
            reason = "changes outside the registered package"
    if any(value is None for value in changes.values()):
        reason = "deletion unsupported by the registered overlay"
    if reason is None:
        return None
    return {
        "order": list(entry),
        "delta": sha(delta),
        "result": sha(attempt / "result.json"),
        "reviewer": sha(Path(__file__)),
        "pending": reason,
        "receipt": None,
        "log": None,
        "extra_scope": True,
        "verified": None,
        "exit": None,
    }


def confirm_hold(task, attempt, entry, recorded, invoice):
    expected = scope_hold(task, attempt, entry)
    if expected is None:
        if "pending" in recorded:
            raise ValueError("unwarranted scope hold")
        return False
    if (
        recorded != expected
        or expected["result"] != invoice["result_digest"]
        or read(attempt / "result.json")["delivered"] != invoice["delivered"]
    ):
        raise ValueError("inconsistent scope hold")
    return True


def review(root, ledger, registration, output, *, nested_supplement=None):
    plan = design(root)
    if plan["panel"] not in {"diagnosis", "nested", "reproduction"} or read(
        registration
    ) != {k: v for k, v in plan.items() if k not in ("config", "started")}:
        raise ValueError("expected registered diagnosis panel")
    if nested_supplement is None:
        report = collect(root, ledger)
    else:
        if plan["panel"] == "reproduction":
            from reproduction_disconnect import reconcile
        elif plan["panel"] == "nested":
            from nested_disconnect import reconcile
        else:
            raise ValueError("no registered incident for this panel")

        report, _ = reconcile(root, ledger)
        if report != read(nested_supplement):
            raise ValueError("changed incident evidence")
    if report["missing"] or report["recorded"] != 80:
        raise ValueError("incomplete study")
    output.mkdir()
    rows = []
    for name, rep, arm in sorted(
        plan["order"], key=lambda x: (x[0] != "D09", x[2] != "orch")
    ):
        key = f"{name}-{rep}-{arm}"
        if shutil.disk_usage(output).free < 6 * 2**30:
            raise ValueError("insufficient free space")
        dest = output / key
        task = plan["cases"][name]
        attempt = root / key
        if plan["panel"] in {"nested", "reproduction"}:
            hold = scope_hold(task, attempt, [name, rep, arm])
            if hold is not None:
                rows.append(hold)
                print(key, "pending", hold["pending"], flush=True)
                continue
        extra = []
        if name == "D09":
            extra = original(task, attempt, dest)
        else:
            diagnosis_checks.assess(task, dest, attempt=attempt)
        receipt = read(dest / "checks.json")
        if (
            receipt["delta"] != sha(attempt / "turn-1/delta.json")
            or receipt["task"] != name
        ):
            raise ValueError("mismatched evidence")
        row = {
            "order": [name, rep, arm],
            "delta": receipt["delta"],
            "receipt": sha(dest / "checks.json"),
            "log": sha(dest / "cargo.log"),
            "extra_scope": bool(extra),
            "verified": receipt["verified"],
            "exit": receipt["exit"],
        }
        if receipt.get("log", row["log"]) != row["log"]:
            raise ValueError("changed log")
        rows.append(row)
        print(key, receipt["exit"], receipt["verified"], bool(extra), flush=True)
    save(
        output / "review.json",
        {
            "registration": sha(registration),
            "plan": report["plan_digest"],
            "scope": "Independent behavior only. Scope, explanation, reproduction and regression sensitivity remain separate.",
            "coordinator": sha(Path(__file__)),
            **(
                {"incomplete_metering": sha(nested_supplement)}
                if nested_supplement
                else {}
            ),
            "pending": sum("pending" in row for row in rows),
            "rows": rows,
        },
    )


if __name__ == "__main__":
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "ledger", "registration", "output"):
        cli.add_argument(key, type=Path)
    cli.add_argument(
        "--nested-supplement",
        "--supplement",
        type=Path,
        help="Verify the pinned incident for development behavior checks only.",
    )
    args = cli.parse_args()
    review(**vars(args))
