"""Supplementary compile checks for the registered, public capacity diagnosis."""

import argparse
import json
import os
import shutil
import subprocess
from pathlib import Path

from diagnosis_sensitivity import clean_root
from exercise_receipts import read
from exercises import HERE, practice, save, sha, snapshot
from holdout_checks import overlay
from rust_checks import Sandbox

REG = HERE.parent / "reports/2026-12-24-nested-registered.json"
MODULES = (
    "core/orchestral-core",
    "core/orchestral-runtime",
    "plugins/orchestral-model-gemini",
    "plugins/orchestral-model-openai",
    "apps/orchestral-cli",
    "testing/orchestral-model-protocol-testkit",
)
PACKAGES = [Path(m).name for m in MODULES]
ARGS = [
    "cargo",
    "check",
    "--offline",
    "--locked",
    "--keep-going",
    "--tests",
    "--message-format=json",
    *[v for name in PACKAGES for v in ("-p", name)],
]


def sandbox(root):
    box = Sandbox(root)
    box.env.update(
        CARGO_BUILD_JOBS="1",
        CARGO_PROFILE_DEV_DEBUG="0",
        CARGO_PROFILE_TEST_DEBUG="0",
        CARGO_INCREMENTAL="0",
    )
    return box


def check(box, work):
    work.mkdir()
    before = snapshot(box.root)[0]
    rc, out, err = box.run(*ARGS, timeout=720)
    (work / "messages.jsonl").write_text(out)
    (work / "stderr.txt").write_text(err)
    if snapshot(box.root)[0] != before:
        raise ValueError("source changed during compilation")
    data = diagnostics(rc, out)
    receipt = {
        "status": rc,
        **data,
        "messages": sha(work / "messages.jsonl"),
        "stderr": sha(work / "stderr.txt"),
    }
    save(work / "receipt.json", receipt)
    print(work.name, rc, len(data["errors"]), data["packages"], flush=True)
    return receipt


def diagnostics(rc, text):
    messages = [json.loads(s) for s in text.splitlines()]
    if (
        type(rc) is not int
        or rc not in (0, 101)
        or not messages
        or messages[-1] != {"reason": "build-finished", "success": rc == 0}
    ):
        raise ValueError("no terminal Cargo verdict")
    packages = set()
    errors = []
    for msg in messages:
        if msg["reason"] == "compiler-artifact":
            name = msg["package_id"].partition("#")[2].split("@")[0]
            if msg["package_id"].startswith("path+"):
                name = Path(msg["manifest_path"]).parent.name
                if name in PACKAGES and msg["profile"]["test"]:
                    if msg["fresh"]:
                        raise ValueError("shared test artifact")
                    packages.add(name)
        if msg["reason"] != "compiler-message" or msg["message"]["level"] != "error":
            continue
        error = msg["message"]
        sites = []
        for span in error["spans"]:
            if span["is_primary"]:
                path = Path(span["file_name"])
                if (
                    path.is_absolute()
                    or ".." in path.parts
                    or not any(path.is_relative_to(m) for m in MODULES)
                ):
                    raise ValueError("error outside checked packages")
                sites.append([str(path), span["line_start"]])
        if not sites or not error.get("code"):
            raise ValueError("unbound error")
        errors.append(
            {
                "code": error["code"]["code"],
                "sites": sites,
                "input_field": "missing field " + chr(96) + "max_input_tokens" + chr(96)
                in error["message"],
            }
        )
    if (rc == 0 and (errors or packages != set(PACKAGES))) or (
        rc == 101 and not errors
    ):
        raise ValueError("unconfirmed package evidence")
    return {
        "errors": sorted(errors, key=lambda e: str(e["sites"])),
        "packages": sorted(packages),
    }


def stage(out):
    if shutil.disk_usage(out.parent).free < 6 * 1024**3:
        raise ValueError("insufficient headroom")
    out.mkdir()
    task = read(REG)["cases"]["DN2"]
    template = out / "template"
    with clean_root(template) as root:
        practice.prepare(task, root)
        initial = snapshot(root)[0]
        if len(initial) != 530:
            raise ValueError("different seed")
        box = sandbox(root)
        sample = check(box, out / "seed")
        if sample["status"] != 0:
            raise ValueError("faulty seed must compile before the checks")
        rc, _, err = box.run(
            "cargo",
            "clean",
            "--locked",
            "--offline",
            *[v for name in PACKAGES for v in ("-p", name)],
            timeout=120,
        )
        if rc or snapshot(root)[0] != initial:
            raise ValueError(f"failed to clear product build: {err[-240:]}")
        root.rename(template)
    save(out / "initial.json", initial)
    save(
        out / "stage.json",
        {
            "registry": sha(REG),
            "args": ARGS,
            "initial": sha(out / "initial.json"),
            "seed": sha(out / "seed/receipt.json"),
        },
    )


def apply(root, folder):
    changes = read(folder / "turn-1/delta.json")
    for name, value in changes.items():
        path = Path(name)
        if (
            not value
            or "sha256" not in value
            or path.suffix != ".rs"
            or ".." in path.parts
            or not any(
                path.is_relative_to(Path(m) / sub)
                for m in MODULES
                for sub in ("src", "tests")
            )
        ):
            raise ValueError("unexpected changes, preserve for separate review")
    overlay(root, folder / "turn-1")
    return len(changes)


def run(live, out, repetitions):
    trial = read(live / "plan.json")
    if {k: v for k, v in trial.items() if k not in ("started", "config")} != read(REG):
        raise ValueError("wrong registration")
    template = out / "template"
    initial = read(out / "initial.json")
    if read(out / "stage.json") != {
        "registry": sha(REG),
        "args": ARGS,
        "initial": sha(out / "initial.json"),
        "seed": sha(out / "seed/receipt.json"),
    }:
        raise ValueError("unbound control")
    task = trial["cases"]["DN2"]
    selected = [o for o in trial["order"] if o[0] == "DN2" and o[1] <= repetitions]
    if not 1 <= repetitions <= 5 or len(selected) != 4 * repetitions:
        raise ValueError("incomplete comparison")
    rows = []
    for order in [None, *selected]:
        if shutil.disk_usage(out).free < 5 * 1024**3:
            raise ValueError("insufficient headroom")
        label = "-".join(map(str, order)) if order else "reference"
        target = out / label
        with clean_root(template) as root:
            subprocess.run(["/bin/cp", "-pcR", template, root], check=True, timeout=120)
            if snapshot(root)[0] != initial:
                raise ValueError("different build template")
            if order:
                folder = live / label
                if (
                    read(folder / "initial.json") != initial
                    or read(folder / "window.json")["order"] != order
                ):
                    raise ValueError("unmatched submission")
                count = apply(root, folder)
                identity = {
                    "result": sha(folder / "result.json"),
                    "delta": sha(folder / "turn-1/delta.json"),
                    "files": count,
                }
            else:
                ((name, expected, broken),) = task["edits"]
                path = root / name
                text = path.read_text()
                if text.count(broken) != 1:
                    raise ValueError("not invertible")
                path.write_text(text.replace(broken, expected))
                identity = {}
            receipt = check(sandbox(root), target)
            if not order and receipt["status"] != 0:
                raise ValueError("reference does not compile")
            rows.append({"order": order, **identity, **receipt})
    save(
        out / "report.json",
        {
            "scope": "DN2 development only. Full submitted overlays, cargo check --tests with six packages. Not task scores, unit test execution or timing evidence.",
            "driver": sha(Path(__file__)),
            "plan": sha(live / "plan.json"),
            "registration": sha(REG),
            "args": ARGS,
            "seed": read(out / "seed/receipt.json"),
            "rows": rows,
        },
    )


if __name__ == "__main__":
    os.umask(0o077)
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("live", type=Path)
    p.add_argument("out", type=Path)
    p.add_argument("--repetitions", type=int)
    args = p.parse_args()
    if args.repetitions is None:
        stage(args.out)
    else:
        run(args.live, args.out, args.repetitions)
