"""Freeze a native A rotation. Only an exact match to --live can start it."""

import argparse
import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

from exercises import HERE, save, sha
from meter import check_upstream, route
from native import CLIENTS, cargo_profile, native_steps
from stage_budget import CAPS, MODEL, REPEATS

A_LIMITS = (165, 12, 2048)

SELECTED_SCOPE = "Selected regression diagnostics only, one attempt each, no stage credit or timing claim."
SELECTED_TASKS = (
    "retry-backoff-cap",
    "instructions-path-validation",
    "instruction-budget-contract",
)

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
VERIFY_TASKS = (
    "instructions-path-validation",
    "workflow-template-dependency",
    "full-session-page",
    "session-page-wire-cursor",
)
VERIFY_CATALOG = "1b295341981b6fddbe852ad099edd15afcc46df9f588c9c4cbc1a1bea6d71fef"
VERIFY_SCOPE = (
    "Cross-module repair verification. Development only, separate from A/B/C/D."
)
BEHAVIOR_TASKS = (
    "instructions-path-validation",
    "literal-search-casing",
    "reopened-session-duplicate",
    "session-recall-boundary",
)
BEHAVIOR_CATALOG = "6bac2f921249edebb5c8cbcd043835e280303dd2b2c0679df5471670b4c76905"
SILENT_TASKS = (
    "instructions-path-validation",
    "env-malformed-assignment",
    "program-alias-whitespace",
    "image-failure-status",
)
SILENT_CATALOG = "8ea7644742272ff4ae6305f5fca1018ca8c1c329e8e3a921e2884df282871545"
RESUME_TASKS = (
    "restored-draft-extra-enter",
    "optional-resource-capacity",
    "session-profile-delta",
    "supervision-transient-retry",
)
RESUME_CATALOG = "553eccc089cbabf9fc9dbc5efe0ad00be2118e1da4371176b8d4333af690be91"
FOREGROUND_TASKS = (
    "preference-disabled-catalog",
    "download-spreadsheet-type",
    "duplicate-root-priority",
    "compaction-boundary",
    "acp-page-overrun",
)
FOREGROUND_CATALOG = "97a973552ab9e3b700b3fcfc03d7c512fd6aa94dec16184226bb3c900f20a11c"
FOREGROUND_ORIGINAL = "9f6834b3a2feb575f7960a2e699d1fe6a398a3df6913705e65b653a250415860"
LAST_STEP_TASKS = (
    "approval-duplicate-submission",
    "provider-replay-outcome",
    "checkpoint-retry-order",
    "turn-completion-cleanup",
)
LAST_STEP_CATALOG = "3d436fec8d4b7177e818bb4ba680231602fe5d8ccc68947b2b76f056945a352a"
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
    VERIFY_CATALOG: "d0c4a40b41b5e01a8af5b15469274783db77bc1da659fcc68c88dd1e99ded547",
    BEHAVIOR_CATALOG: "d50ad79340fbf7337e3f2ab49e0186d5901c2fd65691916c3de6f0b3df896efc",
    FOREGROUND_CATALOG: "bb866395b44c66e0c32bd06acb1e50076fba11f8cb4ad0f548e106358d210c01",
    RESUME_CATALOG: "c3204ffb4dc4b55b693f338d6641ba4c2235f7aaba23a01be97809b69690be5c",
    SILENT_CATALOG: "9b6b5174492a371e67a81aac87d2cf8b6464ff2ceaf8d51361c33f4bc7829d6b",
    LAST_STEP_CATALOG: "ba4aef77e3a60cdb51a760d7845c276115cecfb2a5a909adef7cc88d3370abee",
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
    behavior_repair=False,
    verify_repair=False,
    exit_policy=False,
    pending_exit=False,
    last_step=False,
    silent_output=False,
    resume_transport=False,
    foreground_transfer=False,
    task_workers=1,
    selected_repairs=None,
):
    studies = [
        (catalog, tasks)
        for selected, catalog, tasks in (
            (selected_repairs is not None, STAGE_CATALOG, SELECTED_TASKS),
            (launch, STAGE_CATALOG, LAUNCH_TASKS),
            (locations, LOCATION_CATALOG, LOCATION_TASKS),
            (verify_repair, VERIFY_CATALOG, VERIFY_TASKS),
            (behavior_repair, BEHAVIOR_CATALOG, BEHAVIOR_TASKS),
            (exit_policy, EXIT_CATALOG, EXIT_TASKS),
            (pending_exit, PENDING_CATALOG, PENDING_TASKS),
            (last_step, LAST_STEP_CATALOG, LAST_STEP_TASKS),
            (silent_output, SILENT_CATALOG, SILENT_TASKS),
            (resume_transport, RESUME_CATALOG, RESUME_TASKS),
            (foreground_transfer, FOREGROUND_CATALOG, FOREGROUND_TASKS),
        )
        if selected
    ]
    if len(studies) > 1 or (studies and not baseline):
        raise ValueError("select a separate development rotation with a baseline")
    expected, panel = studies[0] if studies else (STAGE_CATALOG, WAIT_TASKS)
    if sha(CATALOG) != expected or SUITE != SUITES[expected]:
        raise ValueError("wrong catalog for this study")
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
    tasks = [t for t in suite["tasks"] if not baseline or t["id"] in panel]
    names = [t["id"] for t in tasks]
    if (baseline and tuple(names) != panel) or (not baseline and len(tasks) != 20):
        raise ValueError("wrong task list")
    repeats = 1 if selected_repairs is not None else REPEATS
    turns = (
        sum(1 + int(t.get("inspect_first", False)) for t in tasks) * repeats * len(arms)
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
        "route": route(opts.get("connect_port")),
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
    if type(task_workers) is not int or not 1 <= task_workers <= min(4, len(names)):
        raise ValueError("invalid task worker count")
    if task_workers > 1:
        if baseline and not verify_repair and selected_repairs is None:
            raise ValueError(
                "development rotations require their original serial schedule"
            )
        plan["task_workers"] = task_workers
        plan["worker_tasks"] = [names[i::task_workers] for i in range(task_workers)]
    if selected_repairs is not None:
        if task_workers != len(SELECTED_TASKS):
            raise ValueError("selected diagnostics require one worker per task")
        plan.pop("diagnostic")
        plan.pop("review")
        plan.update(
            scope=SELECTED_SCOPE,
            primary="Check delivery with target and protection tests and inspect all final claims. No new correctness, validation or scope failure. Report directory errors, waits and estimated cost without generalizing the sample.",
            order=[entry for entry in plan["order"] if entry[1] == 1],
            wall_seconds=1800,
        )
        if selected_repairs is not True:
            plan["precondition"] = sha(selected_repairs)
    if foreground_transfer:
        original = HERE.parent / "reports/2026-12-24-foreground-coding-registered.json"
        prior = json.loads(original.read_text())
        shared = (
            "clients",
            "settings",
            "model",
            "effort",
            "base",
            "limits",
            "native",
            "native_step_limits",
            "python",
            "client_cargo_sha256",
        )
        if (
            sha(original) != FOREGROUND_ORIGINAL
            or any(prior[k] != plan[k] for k in shared)
            or tuple(prior["tasks"]) != WAIT_TASKS
            or any(t["inspect_first"] for t in tasks)
        ):
            raise ValueError("foreground transfer must match the original rotation")
        plan.update(
            scope="Foreground session development transfer only. Exclude from A/B/C/D.",
            paired_registration=FOREGROUND_ORIGINAL,
            prior_tasks=prior["tasks"],
            original=[],
            transfer=names,
            baseline_revision="a3a2c44",
            candidate_revision="32be1b6",
            repetitions=REPEATS,
            primary="Estimated model cost including all failures per verified timely delivery. Require candidate/baseline <=0.90 across the two fixed panels. Also report each panel separately.",
            diagnostic="Pure exit polls, requested sessions, requests, tool errors, terminal observations, verified deliveries and direct post-edit checks by task.",
            guard="No loss of verified deliveries or direct post-edit target verification in either panel. No new polling exhaustion or unsupported claims. Common-success P50 ratio <=1.05. Require 40 common successes over at least six tasks and no unresolved review for a benefit claim.",
            controls="Same four clients as prior registration. Independent fresh ledger. Preserve all results and report limitations from concurrent load. No replay of prior tasks.",
            bootstrap={
                "draws": 10000,
                "unit": "task",
                "strata": ["prior", "transfer"],
                "seed": 20261224,
            },
        )
    if resume_transport:
        if not all(t["inspect_first"] for t in tasks):
            raise ValueError("each history task must have two turns")
        plan.update(
            scope="Historical transport development rotation. Exclude from A/B/C/D.",
            original=names[:1],
            transfer=names[1:],
            baseline_revision="a00e3e5",
            candidate_revision="e528a73",
            repetitions=REPEATS,
            primary="All model charges across both turns and all failures divided by timely independently verified deliveries. Candidate/baseline <=0.90. Preserve all constraints and report unresolved review.",
            diagnostic="Replay each available Orch first turn with both builds at unchanged capacity. Count changed histories, calls restored or deferred, first resumed request input and cache usage, and exact dedicated file rereads before the first dedicated edit. Do not equate absence of dedicated reads with no rereads.",
            guard="Original 5/5, no loss of eligible deliveries or post-edit target verification overall or on transfer, no same-cause transfer failure, no new deferral in paired replay or zero-tolerance violations. Common-success median time ratio <=1.05. Insufficient paired timing, no changed histories or missing review precludes stable benefit.",
            controls="No injected history or altered windows. Report all arms, task-paired uncertainty and actual exposure separately. The first turn is part of the cost.",
            bootstrap={"draws": 10000, "unit": "task", "seed": 20261223},
        )
    if silent_output:
        plan.update(
            scope="Silent output limit recovery development rotation. Exclude from A/B/C/D.",
            original=names[:1],
            transfer=names[1:],
            baseline_revision="4b74548",
            candidate_revision="54b8532",
            repetitions=REPEATS,
            primary="On-time delivery with independent verification and all constraints satisfied. Review claims independently before credit.",
            diagnostic="Count incomplete tool-free responses after prior actions with output entirely charged to reasoning. Trace subsequent decisions, patches and verified delivery. Missing usage is unknown.",
            guard="Require 5/5 primary on the original, no new same-cause transfer failure, no loss of delivery, verification or direct post-edit target checks, and no unsupported claim. Report mechanism only unless the baseline reproduces early termination and the candidate demonstrates recovery from a comparable stop.",
            controls="No injected stops or budget changes. Preserve all failures. Report paired costs, timing, direct test coverage and natural exposure counts separately.",
            bootstrap={"draws": 10000, "unit": "task", "seed": 20261223},
        )
    if last_step:
        plan.update(
            scope="Last-step policy development comparison only. Exclude from A/B/C/D.",
            original=names[:1],
            transfer=names[1:],
            baseline_revision="3e39196",
            candidate_revision="7efbe96",
            repetitions=REPEATS,
            primary="Timely delivery and independent verification with no scope violation. Report withheld claims separately.",
            diagnostic="Count verified patches without delivery, tool requests at the last step, and post-edit direct named test passes with confirmed exit. Distinguish provider rejections and actual client step exhaustion.",
            guard="Require 5/5 primary on original with no unreported verification gaps, no new same-cause failure in transfer, and no decline in delivery, independent tests or direct verification. Any unsupported claim blocks promotion. Without observed baseline failure report mechanism only.",
            controls="Both Orch builds use identical native decision limits. All four arms share the outer meter. Check final responses for unfinished work. No credit for delivery alone.",
            bootstrap={"draws": 10000, "unit": "task", "seed": 20261223},
        )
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
    if behavior_repair or verify_repair:
        plan.update(
            scope="Development only. Distinguish a reported symptom from the requested repair. Exclude from A/B/C/D.",
            original=names[0],
            transfer=names[1:],
            baseline_revision="4c32a89614b0eccbb5c9e7c1ab6a4859c28a1f6c",
            intervention="Only change the general repair and verification instructions. Same binaries for peers, tools, budgets, grader and command policy.",
            primary="Timely verified repairs on all five repetitions of the original and no same-cause failure on the three fresh transfer faults.",
            diagnostic="Per task, direct evidence of the designated failing test passing after the last edit. Review claims and distinguish tests of unrelated behavior.",
            guard="No decrease in verified deliveries or direct target evidence on transfer or overall. Require improved repair or verification evidence vs baseline. No unauthorized effects, false verification, or unresolved review. Report all charges, timing and paired coverage separately. Insufficient time pairs cannot establish a speedup.",
            bootstrap={"draws": 10000, "unit": "task", "seed": 20261224},
        )
    if verify_repair:
        plan.update(
            scope=VERIFY_SCOPE,
            baseline_revision="8f8cdb0976557b7248ecf04030b3283fde58b455",
            intervention="Locate a behavior test including callers, rerun after repair and preserve existing checks. Only general instructions change.",
            patch=sha(HERE.parent / "development/verify-repair.patch"),
            timing="Diagnostic only. Independent tasks can overlap. Clients for each task remain serial.",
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
        selected_repairs=getattr(args, "selected_repairs", None),
        task_workers=getattr(args, "task_workers", 1),
        locations=getattr(args, "locations", False),
        verify_repair=getattr(args, "verify_repair", False),
        behavior_repair=getattr(args, "behavior_repair", False),
        exit_policy=getattr(args, "exit_policy", False),
        pending_exit=getattr(args, "pending_exit", False),
        last_step=getattr(args, "last_step", False),
        silent_output=getattr(args, "silent_output", False),
        resume_transport=getattr(args, "resume_transport", False),
        foreground_transfer=getattr(args, "foreground_transfer", False),
    )
    if args.live and (args.settings.parent / "ledger.jsonl").exists():
        raise ValueError("use a fresh spending ledger")
    compiled = subprocess.check_output(
        [args.runner, "suite-digest"], text=True, timeout=15
    ).strip()
    if compiled != plan["suite"]:
        raise ValueError("runner embedded suite differs from the selected catalog")
    if not args.live:
        print(json.dumps(plan, indent=2))
        return
    if args.output is None or plan != json.loads(args.live.read_text()):
        raise ValueError("output and identical preregistration required")
    _, _, paths = settings(args.settings, args.baseline)
    output = args.output.resolve()
    if any((p / ".git").exists() for p in output.parents):
        raise ValueError("place the trial outside any Git checkout")
    check_upstream(json.loads(args.settings.read_text()).get("connect_port"))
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
        "1" if plan["scope"] == SELECTED_SCOPE else str(REPEATS),
        "--metered-stage-seconds",
        str(plan["wall_seconds"]),
    ]
    if "task_workers" in plan:
        cmd.extend(["--task-workers", str(plan["task_workers"])])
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
        "--foreground-transfer",
        action="store_true",
        help="Five fresh repairs paired with the frozen foreground coding rotation",
    )
    ap.add_argument(
        "--resume-transport",
        action="store_true",
        help="Only for the isolated two-turn history catalog",
    )
    ap.add_argument(
        "--silent-output",
        action="store_true",
        help="Use only with the isolated output recovery development catalog",
    )
    ap.add_argument(
        "--last-step",
        action="store_true",
        help="Use only with the isolated last-step development catalog",
    )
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
        "--selected-repairs",
        nargs="?",
        const=True,
        type=Path,
        metavar="PRIOR_REPORT",
        help="One diagnostic attempt on each of three selected tasks, using --baseline and --task-workers 3",
    )
    ap.add_argument(
        "--verify-repair",
        action="store_true",
        help="Use the separate cross-module verification development catalog",
    )
    ap.add_argument(
        "--behavior-repair",
        action="store_true",
        help="Use only in the isolated behavior-repair catalog copy",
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
    ap.add_argument(
        "--task-workers",
        type=int,
        choices=range(1, 5),
        default=1,
        help="Pin independent task streams for stage A or cross-module verification before collecting any responses",
    )
    ap.add_argument("--repo", type=Path, default=HERE.parents[2])
    ap.add_argument("--live", type=Path)
    ap.add_argument("--output", type=Path)
    run(ap.parse_args())
