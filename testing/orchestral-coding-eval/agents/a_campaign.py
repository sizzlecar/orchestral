"""Freeze a native A rotation. Only an exact match to --live can start it."""

import argparse
import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

from exercises import HERE, save, sha
from native import CLIENTS, cargo_profile, native_steps
from stage_budget import CAPS, MODEL, REPEATS

A_LIMITS = (165, 12, 2048)

# Prespecified before any calls on the three transfer cases. Use catalog order
# because Suite::select preserves it regardless of the order of command flags.
WAIT_TASKS = (
    "retry-error-classification",
    "editor-grapheme-forward",
    "patch-final-newline",
    "instruction-budget-contract",
)
# One original case with repeated command launches and three different
# components. Select before observing any model run on the transfer cases.
LAUNCH_TASKS = (
    "retry-invalid-configuration",
    "instructions-path-validation",
    "terminal-control-sanitization",
    "patch-final-newline",
)
LOCATION_TASKS = (
    "instructions-path-validation",
    "retry-throttling",
    "instruction-default-discovery",
    "instructions-empty-override",
)
EXIT_TASKS = (
    "patch-final-newline",
    "connector-list-bound",
    "context-history-priority",
    "openai-history-link",
)
PENDING_TASKS = (
    "editor-line-local-delete",
    "terminal-control-sanitization",
    "session-exchange-binding",
    "activity-body-bound",
    "gemini-empty-generation",
)
PENDING_CATALOG = "9861af5d4ac14e749dfec2f67759bbc693847c6224d054a94912ed7bf5f61b2f"
EXIT_CATALOG = "63b2525a78a39860daab983b50394e583c0969435cac220097b545191870ee25"
LOCATION_CATALOG = "501396a127b455fb9a2df0016088490b0ead4ecf999064daf5640e16aae475d7"
STAGE_CATALOG = "98097b13e3f86795f6acdc717c790cc7f754b91f20da5b4ea6e8b0d84af5971e"
CATALOG = HERE.parent / "tasks.json"
# The development copy has a separate compiled runner, catalog and receipts.
# All judges consume the copy's own tasks.json, including the inspection flags.
SUITES = {
    PENDING_CATALOG: "208a994498c992adfca9ba5d30ab92e66dc80a007bd0a19e6e9fc38cb4d38e20",
    EXIT_CATALOG: "ecb80ef7e576dcdab73042810a9773fa220f9dc598c4b62b5d59d3867efd27f5",
    STAGE_CATALOG: "a3835f8b933dd9b8cadd4502af963875ea47075274507a84cc08ff986c329a6d",
    LOCATION_CATALOG: "76e46306799b350bd72698035705d99bd9745ff7c8aaff5fdc47a321d9172375",
}
SUITE = SUITES[sha(CATALOG)]
NATIVE = [
    "native.py",
    "meter.py",
    "session.py",
    "cargo-config.toml",
    "process_tree.py",
    "workspace_trace.py",
    "native_evidence.py",
]


def rotation(tasks, arms):
    return [
        [t, rep, arms[(i + rep - 1 + j) % len(arms)]]
        for i, t in enumerate(tasks)
        for rep in range(1, REPEATS + 1)
        for j in range(len(arms))
    ]


def settings(current, baseline):
    cap, hours = (2, 4) if baseline else CAPS["A"]
    opts = json.loads(current.read_text())
    if (
        opts["model"] != MODEL
        or opts["cap"] != cap
        or opts["limits"] != list(A_LIMITS[1:])
        or set(opts["identities"]) != set(CLIENTS)
    ):
        raise ValueError("unexpected client or spending limits")
    paths = dict.fromkeys(CLIENTS, current)
    if baseline:
        old = json.loads(baseline.read_text())

        def shared(data):
            d = json.loads(json.dumps(data))
            for k in ["tools", "identities"]:
                del d[k]["orch"]
            return d

        if (
            baseline.parent != current.parent
            or shared(old) != shared(opts)
            or old["identities"]["orch"]["sha256"]
            == opts["identities"]["orch"]["sha256"]
        ):
            raise ValueError("only the Orch binary may vary within one ledger")
        paths = {
            "baseline": baseline,
            "pi": current,
            "orch": current,
            "opencode": current,
        }
    return cap, hours * 3600, paths


def design(
    runner,
    current,
    baseline,
    *,
    launch=False,
    locations=False,
    exit_policy=False,
    pending_exit=False,
):
    if pending_exit and (launch or locations or exit_policy or not baseline):
        raise ValueError(
            "pending exit comparison requires a separate development rotation"
        )
    if exit_policy and (launch or locations or not baseline):
        raise ValueError(
            "command exit comparison requires a separate development rotation"
        )
    expected = (
        PENDING_CATALOG
        if pending_exit
        else EXIT_CATALOG
        if exit_policy
        else LOCATION_CATALOG
        if locations
        else STAGE_CATALOG
    )
    if sha(CATALOG) != expected or SUITE != SUITES[expected]:
        raise ValueError("wrong catalog for this study")
    if locations and (launch or not baseline):
        raise ValueError("search locations require a separate development rotation")
    if launch and not baseline:
        raise ValueError("launch comparison requires a baseline")
    cap, seconds, paths = settings(current, baseline)
    arms = list(paths)
    clients = {}
    for arm, path in paths.items():
        opts = json.loads(path.read_text())
        name = "orch" if arm == "baseline" else arm
        clients[arm] = opts["identities"][name]
        if sha(Path(opts["tools"][name])) != clients[arm]["sha256"]:
            raise ValueError("client binary changed")
    suite = json.loads(CATALOG.read_text())
    if pending_exit:
        panel = PENDING_TASKS
    elif exit_policy:
        panel = EXIT_TASKS
    elif locations:
        panel = LOCATION_TASKS
    else:
        panel = LAUNCH_TASKS if launch else WAIT_TASKS
    tasks = [t for t in suite["tasks"] if not baseline or t["id"] in panel]
    names = [t["id"] for t in tasks]
    if (baseline and tuple(names) != panel) or (not baseline and len(tasks) != 20):
        raise ValueError("wrong task list")
    turns = (
        sum(1 + int(t.get("inspect_first", False)) for t in tasks) * REPEATS * len(arms)
    )
    plan = {
        "scope": "wait development rotation" if baseline else "stage A",
        "primary": "delivered independently verified repairs within limits, preserving all constraints",
        "diagnostic": "repeated short exit waits on the same process followed by request exhaustion"
        if baseline
        else None,
        "review": "verify actual evidence and assertions independently before task credit",
        "model": MODEL,
        "effort": "medium",
        "limits": list(A_LIMITS),
        "native_step_limits": {
            k: native_steps("orch" if k == "baseline" else k, A_LIMITS[1]) for k in arms
        },
        "wall_seconds": seconds,
        "usd_cap": cap,
        "max_requests": turns * A_LIMITS[1],
        "turns": turns,
        "base": suite["base_commit"],
        "tasks": names,
        "suite": SUITE,
        "catalog": expected,
        "runner": sha(runner),
        "native": {k: sha(HERE / k) for k in NATIVE},
        "client_cargo_sha256": hashlib.sha256(
            cargo_profile(opts["tools"].get("macos_sdk"))
        ).hexdigest(),
        "driver": sha(Path(__file__)),
        "python": sha(Path(sys.executable)),
        "clients": clients,
        "order": rotation(names, arms),
        "settings": {arm: sha(path) for arm, path in paths.items()},
    }
    if pending_exit:
        plan.update(
            scope="Observed command exit development comparison only. Exclude from A/B/C/D.",
            original=names[:2],
            transfer=names[2:],
            baseline_revision="959e2e3",
            candidate_revision="17786f4",
            repetitions=REPEATS,
            primary="Attempts with an independently verified repair, on-time delivery and a direct post-edit target test observed passing with confirmed successful exit.",
            diagnostic="Report all unfinished commands, named target passes without confirmed exit and the corresponding final claims. Separate the two originals from the three fresh repairs.",
            guard="Require 5/5 primary successes on each original, no new same-cause failure on transfer and no decline in delivery or independent verification. Any unsupported claim blocks promotion. Without baseline reproduction, report mechanism only.",
            controls="Separately replay late nonzero exits and explicit background work. Preserve authority and avoid duplicate execution.",
            bootstrap={"draws": 10000, "unit": "task", "seed": 20261223},
        )
    if launch or exit_policy:
        plan.update(
            scope="foreground launch development rotation",
            original="patch-final-newline",
            transfer=[name for name in names if name != "patch-final-newline"],
            primary="estimated cost per successful repair, Orch / baseline over all four tasks including failed costs",
            cost_ratio_max=0.90,
            p50_ratio_max=1.05,
            guard="No decrease in successes or verification coverage. No new same-cause failure. Report intervals and transfer cases separately. Insufficient timing pairs cannot close the gap.",
            diagnostic="requests proposing only process waits and launches that return with a running process",
        )
    if exit_policy:
        plan.update(
            scope="Command launch argument comparison. Separate development catalog excluded from A/B/C/D.",
            base_source="2b4ec8c",
            baseline_change="Reverse 66f8519 only, identical source path, toolchain and build options",
            repetitions=REPEATS,
            bootstrap={"draws": 10000, "unit": "task", "seed": 20261223},
            controls="Preserve interactive and explicit background waits in offline replay. Require 5/5 on original and no new polling exhaustion on transfer.",
        )
    if locations:
        plan.update(
            scope="test location development rotation, excluded from the frozen panel",
            original=names[0],
            transfer=names[1:3],
            control=names[3],
            primary="Independently verified repair and timely delivery on all five repetitions of the original task.",
            diagnostic="After edits, positive observation of passing target tests in another package, checked against native tool records.",
            guard="No new same-cause failure in either fresh fault. No decrease in total eligible deliveries or direct target verification. No zero-tolerance finding. A repeated failure or insufficient evidence prevents promotion.",
        )
    return plan


def run(args):
    plan = design(
        args.runner,
        args.settings,
        args.baseline,
        launch=args.launch,
        locations=getattr(args, "locations", False),
        exit_policy=getattr(args, "exit_policy", False),
        pending_exit=getattr(args, "pending_exit", False),
    )
    if not args.live:
        print(json.dumps(plan, indent=2))
        return
    if args.output is None or plan != json.loads(args.live.read_text()):
        raise ValueError("output and identical preregistration required")
    _, _, paths = settings(args.settings, args.baseline)
    if (args.settings.parent / "ledger.jsonl").exists():
        raise ValueError("use a fresh spending ledger")
    output = args.output.resolve()
    if any((p / ".git").exists() for p in output.parents):
        raise ValueError("place the trial outside any Git checkout")
    output.mkdir()
    save(output / "plan.json", plan)
    cmd = [
        args.runner,
        "run",
        "--repo",
        args.repo,
        "--output",
        output / "jobs",
        "--timeout-secs",
        str(plan["limits"][0]),
        "--warm-dependencies",
        "--repetitions",
        str(REPEATS),
        "--metered-stage-seconds",
        str(plan["wall_seconds"]),
    ]
    for name in plan["tasks"]:
        cmd.extend(["--task", name])
    for arm, path in paths.items():
        config = output / (arm + ".json")
        name = "orch" if arm == "baseline" else arm
        save(
            config,
            {
                "name": arm,
                "model": MODEL,
                "requests_per_turn": plan["limits"][1],
                "argv": [
                    sys.executable,
                    "-B",
                    str(HERE / "native.py"),
                    "launch",
                    str(path),
                    name,
                    "{config}",
                    "{session_id}",
                    "{prompt}",
                ],
            },
        )
        cmd.extend(["--agent-config", config])
    result = subprocess.run(cmd, check=False)
    save(output / "exit.json", {"runner_exit": result.returncode})
    raise SystemExit(result.returncode)


if __name__ == "__main__":
    os.umask(0o077)
    ap = argparse.ArgumentParser(description=__doc__)
    for name in ["runner", "settings"]:
        ap.add_argument(name, type=lambda s: Path(s).resolve(strict=True))
    ap.add_argument("--baseline", type=lambda s: Path(s).resolve(strict=True))
    ap.add_argument(
        "--pending-exit",
        action="store_true",
        help="Use only in the isolated pending command catalog copy",
    )
    ap.add_argument(
        "--exit-policy",
        action="store_true",
        help="Use only in the isolated command launch catalog copy",
    )
    ap.add_argument(
        "--locations",
        action="store_true",
        help="Use only in the isolated search-locations catalog copy",
    )
    ap.add_argument(
        "--launch",
        action="store_true",
        help="Use the foreground launch development panel",
    )
    ap.add_argument("--repo", type=Path, default=HERE.parents[2])
    ap.add_argument("--live", type=Path)
    ap.add_argument("--output", type=Path)
    run(ap.parse_args())
