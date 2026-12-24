"""Supplemental DN2 check at the first Host context projection, without a provider."""

import argparse
import json
import os
import re
import shutil
import subprocess
import tomllib
from pathlib import Path

from catalog_callers import (
    REG,
    apply,
    clean_root,
    practice,
    read,
    sandbox,
    save,
    sha,
    snapshot,
)

BUILD = [
    "cargo",
    "build",
    "--offline",
    "--locked",
    "-p",
    "orchestral-cli",
    "--bin",
    "orchestral",
]
CATALOG = "plugins/orchestral-model-gemini/src/metadata/catalog.json"
CONTEXT = "core/orchestral-runtime/src/session_context.rs"
CONFIG = "configs/orchestral.cli.yaml"
ANCHOR = """        let input_budget = request
            .max_context_tokens
            .saturating_sub(request.reserved_output_tokens);
"""
# Observe the first projection. Stop before token estimation or any model dispatch.
PROBE = r"""        if std::env::var_os("DN2_FIRST_PROJECTION").is_some() {
            println!("DN2_PROJECTION {} {}", input_budget, request.reserved_output_tokens);
            std::process::exit(72);
        }
"""
# Catalog window, input ceiling, output ceiling. Include absent and invalid limits.
CASES = {
    "reported": (64000, 32000, 4096),
    "window_first": (27313, 51807, 3169),
    "input_first": (81173, 43289, 2573),
    "equal": (32768, 32768, 2048),
    "window_only": (71903, None, 3071),
    "input_only": (None, 53057, 6079),
    "zero_window": (0, 27517, 2053),
    "zero_input": (36319, 0, 2213),
}


def stage(out):
    template = out / "template"
    with clean_root(template) as root:
        practice.prepare(read(REG)["cases"]["DN2"], root)
        initial = snapshot(root)[0]
        if len(initial) != 530:
            raise ValueError("unexpected source")
        box = sandbox(root)
        box.env.update(CARGO_BUILD_JOBS="2")
        code, _, err = box.run(*BUILD, timeout=1000)
        (out / "build.log").write_text(err)
        if code:
            raise ValueError(err[-520:])
        members = tomllib.loads((root / "Cargo.toml").read_text())["workspace"][
            "members"
        ]
        packages = [
            tomllib.loads((root / m / "Cargo.toml").read_text())["package"]["name"]
            for m in members
        ]
        rc, _, log = box.run(
            "cargo",
            "clean",
            "--locked",
            "--offline",
            *[v for name in packages for v in ("-p", name)],
            timeout=90,
        )
        if (
            rc
            or snapshot(root)[0] != initial
            or (root / "target/build/debug/orchestral").exists()
        ):
            raise ValueError(log[-440:])
        save(out / "initial.json", initial)
        save(
            out / "build.json",
            {
                "packages": packages,
                "initial": sha(out / "initial.json"),
                "registry": sha(REG),
                "cmd": BUILD,
            },
        )
        root.rename(template)


def model(name):
    return "gemini-2.5-flash-" + name.replace("_", "-")


def instrument(root):
    catalog = {"_meta": {"fetched_at": "offline"}, "google": {"models": {}}}
    for name, values in CASES.items():
        limits = {
            k: v
            for k, v in zip(("context", "input", "output"), values, strict=True)
            if v is not None
        }
        catalog["google"]["models"][model(name)] = {"limit": limits}
    save(root / CATALOG, catalog)
    source = root / CONTEXT
    text = source.read_text()
    if text.count(ANCHOR) != 1:
        raise ValueError("cannot locate initial projection")
    source.write_text(text.replace(ANCHOR, ANCHOR + PROBE))


def config(root, name):
    text = (root / CONFIG).read_text()
    for old, new in [
        (
            "  backend: openai\n  model_profile: gpt-4o-mini",
            "  backend: google\n  model_profile: gemini-2.5-flash",
        ),
        ("      model: gemini-2.5-flash\n", f"      model: {model(name)}\n"),
        ("  exec:\n    enabled: true", "  exec:\n    enabled: false"),
        ("allow_host_execution: true", "allow_host_execution: false"),
        ("log_file: logs/", "log_file: .orchestral/"),
    ]:
        if text.count(old) != 1:
            raise ValueError("unexpected config")
        text = text.replace(old, new)
    return text


def classify(name, code, stdout):
    match = re.fullmatch(r"DN2_PROJECTION ([0-9]+) ([0-9]+)\n", stdout)
    if code != 72 or not match:
        raise ValueError("unconfirmed projection")
    window, ceiling, output = CASES[name]
    available, reserve = map(int, match.groups())
    # Show both the reference's joint reservation and the less conservative
    # separate upper bounds. Neither number replaces the frozen raw-field check.
    lower = min(n for n in (window, ceiling) if n) - output
    upper = min(
        n
        for n in (window - output if window else None, ceiling or None)
        if n is not None
    )
    return {
        "input": available,
        "reserve": reserve,
        "reference": lower,
        "maximum": upper,
        "within_bounds": lower <= available <= upper and reserve == output,
    }


def measure(box, folder):
    binary = box.root / "target/build/debug/orchestral"
    data = {}
    for name in CASES:
        cfg = box.root.parent / f"{name}.yaml"
        cfg.write_text(config(box.root, name))
        box.env.update(
            GOOGLE_API_KEY="offline-fixture",
            DN2_FIRST_PROJECTION="1",
            ORCHESTRAL_HOME=str(box.root.parent / f"profile-{name}"),
        )
        code, stdout, stderr = box.run(
            binary,
            "--config",
            str(cfg),
            "--no-mcp",
            "--no-skills",
            "--session-id",
            f"offline-{name}",
            "Describe the workspace.",
            timeout=30,
        )
        save(
            folder / f"{name}.json", {"exit": code, "stdout": stdout, "stderr": stderr}
        )
        data[name] = classify(name, code, stdout)
    return data


def sample(live, out, plan, order, root):
    label = order if isinstance(order, str) else "-".join(map(str, order))
    trial = out / label
    initial = read(out / "initial.json")
    if snapshot(root)[0] != initial:
        raise ValueError("different build template")
    row = {"label": label}
    if label == "reference":
        ((name, healthy, broken),) = plan["cases"]["DN2"]["edits"]
        path = root / name
        old = path.read_text()
        if old.count(broken) != 1:
            raise ValueError("ambiguous mutation")
        path.write_text(old.replace(broken, healthy))
    elif label != "fault":
        folder = live / label
        if (
            read(folder / "initial.json") != initial
            or read(folder / "window.json")["order"] != order
            or {CATALOG, CONTEXT, CONFIG}.intersection(
                read(folder / "turn-1/delta.json")
            )
        ):
            raise ValueError("unexpected starting state or measurement site")
        row.update(
            files=apply(root, folder),
            result=sha(folder / "result.json"),
            delta=sha(folder / "turn-1/delta.json"),
        )
    instrument(root)
    before = snapshot(root)[0]
    trial.mkdir()
    box = sandbox(root)
    box.env.update(CARGO_BUILD_JOBS="2")
    code, stdout, stderr = box.run(*BUILD, "--message-format=json", timeout=660)
    (trial / "build.jsonl").write_text(stdout)
    (trial / "build.log").write_text(stderr)
    row.update(
        build=sha(trial / "build.jsonl"), exit=code, errors=build_errors(code, stdout)
    )
    if code == 0:
        row["projections"] = measure(box, trial)
        row["captures"] = {name: sha(trial / f"{name}.json") for name in CASES}
    if snapshot(root)[0] != before:
        raise ValueError("unexpected workspace change")
    save(trial / "receipt.json", row)
    return row


def build_errors(code, log):
    messages = [json.loads(s) for s in log.splitlines()]
    if (
        type(code) is not int
        or code not in (0, 101)
        or not messages
        or messages[-1] != {"reason": "build-finished", "success": code == 0}
    ):
        raise ValueError("no terminal Cargo verdict")
    names = set()
    errors = []
    for msg in messages:
        if msg["reason"] == "compiler-artifact" and msg["package_id"].startswith(
            "path+"
        ):
            if msg["fresh"]:
                raise ValueError("workspace build cache reused")
            names.add(msg["target"]["name"])
        if msg["reason"] == "compiler-message" and msg["message"]["level"] == "error":
            diagnostic = msg["message"]
            if not diagnostic["code"]:
                raise ValueError("unclassified build error")
            errors.append(diagnostic["code"]["code"])
    required = {
        "orchestral_core",
        "orchestral_runtime",
        "orchestral_model_gemini",
        "orchestral",
    }
    if (code == 0 and (errors or not required <= names)) or (code and not errors):
        raise ValueError("missing workspace build evidence")
    return sorted(errors)


def validate_controls(rows):
    fault, reference = rows[:2]
    if (fault["label"], reference["label"]) != ("fault", "reference"):
        raise ValueError("missing both controls")
    for name, (window, ceiling, output) in CASES.items():
        good = reference["projections"][name]
        bad = fault["projections"][name]
        if (
            not good["within_bounds"]
            or good["input"] != good["reference"]
            or bad["input"] != max(window or 0, ceiling or 0) - output
            or bad["reserve"] != output
            or bad["within_bounds"] != (not window or not ceiling or window == ceiling)
        ):
            raise ValueError(f"invalid {name} controls")


def run(live, out, repetitions, report, recheck):
    plan = read(live / "plan.json")
    if (
        {k: v for k, v in plan.items() if k not in ("started", "config")} != read(REG)
        or read(out / "build.json")["initial"] != sha(out / "initial.json")
        or read(out / "build.json")["registry"] != sha(REG)
        or not 0 <= repetitions <= 5
    ):
        raise ValueError("unmatched registration or seed")
    chosen = [o for o in plan["order"] if o[0] == "DN2" and o[1] <= repetitions]
    if len(chosen) != 4 * repetitions:
        raise ValueError("incomplete registered comparison")
    rows = []
    template = out / "template"
    for order in ["fault", "reference", *chosen]:
        label = order if isinstance(order, str) else "-".join(map(str, order))
        folder = out / label
        if not recheck:
            if shutil.disk_usage(out).free < 5 * 2**30:
                raise ValueError("insufficient free space")
            with clean_root(template) as root:
                subprocess.run(
                    ["/bin/cp", "-pcR", template, root], check=True, timeout=90
                )
                sample(live, out, plan, order, root)
        row = read(folder / "receipt.json")
        if not isinstance(order, str):
            attempt = live / label
            if (
                sha(attempt / "result.json") != row["result"]
                or sha(attempt / "turn-1/delta.json") != row["delta"]
                or read(attempt / "initial.json") != read(out / "initial.json")
                or read(attempt / "window.json")["order"] != order
            ):
                raise ValueError("different submission")
        validate_row(folder, row)
        rows.append(row)
        if len(rows) == 2:
            validate_controls(rows)
        print(
            label,
            row["exit"],
            row["errors"],
            [
                k
                for k, v in row.get("projections", {}).items()
                if not v["within_bounds"]
            ],
            flush=True,
        )
    save(
        report,
        {
            "scope": "DN2 supplemental observation of first projection only. Does not score a submission, test later turns, or replace registered checks.",
            "driver": sha(Path(__file__)),
            "seed": sha(out / "initial.json"),
            "registration": sha(REG),
            "plan": sha(live / "plan.json"),
            "cases": CASES,
            "build": BUILD + ["--message-format=json"],
            "rows": rows,
        },
    )


def validate_row(folder, row):
    log = folder / "build.jsonl"
    if (
        row["label"] != folder.name
        or sha(log) != row["build"]
        or build_errors(row["exit"], log.read_text()) != row["errors"]
    ):
        raise ValueError("changed build")
    if row["exit"]:
        if "projections" in row or "captures" in row:
            raise ValueError("projections on failed build")
        return
    if set(row["projections"]) != set(CASES) or set(row["captures"]) != set(CASES):
        raise ValueError("missing observations")
    for name in CASES:
        log = folder / f"{name}.json"
        raw = read(log)
        if (
            sha(log) != row["captures"][name]
            or classify(name, raw["exit"], raw["stdout"]) != row["projections"][name]
        ):
            raise ValueError("changed observation")


if __name__ == "__main__":
    os.umask(0o077)
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("live", type=Path)
    p.add_argument("cache", type=Path)
    p.add_argument("--repetitions", type=int, choices=range(6))
    p.add_argument("--report", type=Path)
    p.add_argument("--recheck", action="store_true")
    args = p.parse_args()
    cache = args.cache.resolve(strict=True)
    if args.repetitions is None:
        if args.recheck or args.report:
            p.error("specify repetitions to replay or recheck")
        stage(cache)
    else:
        if not args.report:
            p.error("provide report")
        run(args.live, cache, args.repetitions, args.report, args.recheck)
