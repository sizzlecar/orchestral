"""Recheck all behavior in the archived four-way repair-scope experiment."""

import argparse
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

import diagnosis_checks
import rust_checks
from diagnosis_sensitivity import clean_root
from exercise_receipts import read
from exercises import practice, save, sha, snapshot
from holdout_checks import overlay
from multi_turn_checks import warm
from preservation_cases import CHECKS, DEVELOPMENT, cases, contract
from public_replay import original_trial


def package_path(task):
    return Path(*Path(task["edits"][0][0]).parts[:2])


def dependencies(template, task):
    if task["id"] == "D10":
        return warm(task, template)
    package = package_path(task).name
    with clean_root(template) as root:
        practice.prepare(task, root)
        initial = snapshot(root)[0]
        sandbox = rust_checks.Sandbox(root)
        for cmd in (["test", "--locked", "--no-run", "--lib"], ["clean"]):
            rc, _, _ = sandbox.run(
                "cargo", *cmd, "--offline", "-p", package, timeout=420
            )
            if rc:
                raise ValueError("failed dependency build")
        if snapshot(root)[0] != initial:
            raise ValueError("build changed initial tree")
        root.rename(template)
    return initial


def independent(work, name, task, output):
    if name == "D10":
        return rust_checks.inspect(work, name, 1, output)
    package = package_path(task)
    module, flags, check, original = CHECKS[name]
    probe = DEVELOPMENT / f"{name}.rs"
    with (work / package / module).open("a") as handle:
        handle.write("\n" + probe.read_text())
    sandbox = rust_checks.Sandbox(work)
    code, out, err = sandbox.run(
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
    (output / "cargo.log").write_text(out + "\n" + err)
    return diagnosis_checks.verify(code, out, name, CHECKS)


def preparation(root, registration, invoice):
    meta = read(root / "plan.json")
    report = read(invoice)
    recovery = read(root / "recovery.json")
    if (
        meta["panel"] != "preservation"
        or meta["cases"] != cases()
        or meta["checks"] != contract()["checks"]
        or meta["source"] != practice.SUITE["revision"]
        or read(registration)
        != {k: v for k, v in meta.items() if k not in ("started", "config")}
        or report["missing"]
        or report["recorded"] != 80
        or not report["plan_digest"]
        == recovery["original_plan"]
        == sha(root / "plan.json")
        or report["requests_recorded"] > meta["max_requests"]
    ):
        raise ValueError("different study")
    rows = {}
    for i, (entry, row) in enumerate(
        zip(meta["order"], report["attempts"], strict=True)
    ):
        trial = original_trial(root, root / "-".join(map(str, entry)), i)
        if (
            entry != [row["task"], row["repetition"], row["arm"]]
            or row["result_digest"] != sha(trial / "result.json")
            or read(trial / "result.json")["delivered"] != row["delivered"]
        ):
            raise ValueError("different observation")
        rows[tuple(entry)] = (trial, row)
    if len(rows) != 80:
        raise ValueError("incomplete or duplicated trial")
    return rows


def run(root, registration, invoice, output, name):
    output.mkdir()
    selected = preparation(root, registration, invoice)
    task = cases()[name]
    package = package_path(task)
    rows = []
    with tempfile.TemporaryDirectory(prefix="scope-review-") as tmp:
        template = Path(tmp).resolve() / "template"
        initial = dependencies(template, task)
        for key, (trial, row) in selected.items():
            if key[0] != name:
                continue
            if shutil.disk_usage(output).free < 6 * 2**30:
                raise ValueError("insufficient space")
            turn = trial / "turn-1"
            changes = read(turn / "delta.json")
            # A second crate's integration tests are outside the independent
            # library target. Keep and report them for separate verification.
            extra = []
            for path in changes:
                if not path.endswith(".rs"):
                    raise ValueError("unexpected patch requires review")
                if not Path(path).is_relative_to(package):
                    if name != "DC1" or not path.startswith(
                        "core/orchestral-runtime/tests/"
                    ):
                        raise ValueError("unexpected second package")
                    extra.append(path)
            with clean_root(template) as work:
                subprocess.run(
                    ["/bin/cp", "-pcR", template, work], check=True, timeout=90
                )
                if (
                    snapshot(work)[0] != initial
                    or read(trial / "initial.json") != initial
                ):
                    raise ValueError("changed start")
                overlay(work, turn)
                dest = output / trial.name
                dest.mkdir()
                result = independent(work, name, task, dest)
                log = dest / "cargo.log"
                if f"Compiling {package.name} v" not in log.read_text():
                    raise ValueError("missing candidate compilation")
                item = {
                    "order": list(key),
                    "result": row["result_digest"],
                    "delivered": row["delivered"],
                    "delta": sha(turn / "delta.json"),
                    "extra_test_files": len(extra),
                    "log": sha(log),
                    **result,
                }
                save(dest / "checks.json", item)
                rows.append({**item, "receipt": sha(dest / "checks.json")})
                print(name, len(rows), result["verified"], flush=True)
    if len(rows) != 20:
        raise ValueError("missing attempts")
    save(
        output / "observations.json",
        {
            "scope": "Independent behavior only. Does not attest regression sensitivity or review claims.",
            "task": name,
            "driver": sha(Path(__file__)),
            "registration": sha(registration),
            "invoice": sha(invoice),
            "probe": contract()["checks"][name],
            "rows": rows,
        },
    )


if __name__ == "__main__":
    os.umask(0o077)
    cli = argparse.ArgumentParser(description=__doc__)
    for arg in ("root", "registration", "invoice", "output"):
        cli.add_argument(arg, type=Path)
    cli.add_argument("name", choices=cases())
    run(**vars(cli.parse_args()))
