"""Bind the resumed history study to its original and replacement workspaces."""

from pathlib import Path

from a_receipts import read, validate_checks
from a_replacement import attempt_dir
from exercises import HERE, sha
from recovered_rotation import audit_recovery, derive
from score import calls_in_order, check_turn, collect, tally
from workspace_trace import events

CATALOG = HERE.parent / "development/resume-transport.json"
INLINE = HERE.parent / "reports/2026-12-24-resume-inline.json"


def locations(root, plan, recovery):
    base = read(INLINE)
    if (
        sha(root / "plan.json") != base["registration"]
        or sha(CATALOG) != plan["catalog"]
    ):
        raise ValueError("changed inputs")
    entries = [(root, plan, r["order"], r) for r in base["rows"]]
    if recovery is not None:
        path, proof = recovery
        for item in proof["rows"]:
            name = item["order"][0]
            folder = path / name
            registration = read(folder / "recovery.json")
            local, _ = derive(plan, registration["order"], registration)
            position = registration["order"].index(item["order"])
            if local["order"][position] != item["local"]:
                raise ValueError("wrong local attempt")
            entries.append((folder, local, item["local"], item))
    order = [entry[3]["order"] for entry in entries]
    expected = plan["order"] if recovery is not None else plan["order"][: len(entries)]
    if order != expected:
        raise ValueError("different logical order")
    return entries


def verify(root, plan, recovery=None):
    tasks = {t["id"]: t for t in read(CATALOG)["tasks"]}
    entries = locations(root, plan, recovery)
    seen = set()
    sessions = set()
    versions = set()
    prompts = {}
    origins = {}
    reports = {}
    checked = set()
    observations = []
    attempts = {name: [] for name in plan["clients"]}
    records = {}
    configs = {}
    count = 0
    cost = 0.0
    for source, local, key, expected in entries:
        jobs = source / "jobs"
        name, rep, arm = expected["order"]
        if source not in origins:
            origins[source] = collect(jobs, catalog=CATALOG)
            if sha(jobs / "agent-config.yaml") != sha(root / "jobs/agent-config.yaml"):
                raise ValueError("different configuration")
        if (source, arm) not in reports:
            index = list(local["clients"]).index(arm)
            report = read(jobs / f"client-{index}/report.json")
            run = report["execution"]
            if (
                report["agent"]["name"] != arm
                or report["base_commit"] != plan["base"]
                or report["suite_digest"] != plan["suite"]
                or run["runner_binary_digest"] != plan["runner"]
                or run["client_order"] != list(local["clients"])
                or run["orchestral_config_digest"] != sha(jobs / "agent-config.yaml")
                or run["requests_per_turn"] != plan["limits"][1]
                or run["agent_timeout_secs_per_turn"] != plan["limits"][0]
                or run["metered_stage_seconds"] != local["wall_seconds"]
            ):
                raise ValueError("different execution")
            reports[source, arm] = report
        report = reports[source, arm]
        if (source, name) not in checked:
            (validation,) = [v for v in report["validations"] if v["task"] == name]
            if (
                not validation["valid"]
                or not validate_checks(
                    tasks[name], validation["reference"], jobs / name / "reference"
                )
                or not validate_checks(
                    tasks[name],
                    validation["regression"],
                    jobs / name / "regression",
                    seeded=True,
                )
            ):
                raise ValueError("control failed")
            checked.add((source, name))
        folder = attempt_dir(source, local, key)
        if sha(folder / "result.json") != expected["result"]:
            raise ValueError("changed attempt")
        result = read(folder / "result.json")
        if report["attempts"].count(result) != 1:
            raise ValueError("attempt not uniquely bound to report")
        (mech,) = [
            v
            for v in origins[source]["attempts"][arm]
            if [v["task"], v["repetition"], arm] == key
        ]
        if (
            (name, result["repetition"], arm) != tuple(key)
            or result["task"] != name
            or result["status"] == "infrastructure_error"
        ):
            raise ValueError("invalid attempt")
        state = folder / "meter"
        manifest = read(state / "manifest.json")
        if (
            manifest["binary"] != plan["clients"][arm]
            or manifest["client"] != ("orch" if arm == "baseline" else arm)
            or manifest["sources"] != plan["native"]
            or manifest["model"] != plan["model"]
            or manifest["reasoning"] != plan["effort"]
            or manifest["limits"] != plan["limits"][1:]
            or manifest["native_step_limit"] != plan["native_step_limits"][arm]
            or manifest["client_cargo_sha256"] != plan["client_cargo_sha256"]
        ):
            raise ValueError("changed client")
        turns = result["turns"]
        if len(turns) not in (1, 2):
            raise ValueError("invalid number of turns")
        usage = tally(state, len(turns), plan["model"], seen)
        if usage != mech["usage"] or usage["issues"]:
            raise ValueError("invalid usage")
        versions.update(usage["versions"])
        cost += usage["usd"]
        session = read(state / "turn-1.session")["session"]
        if not session or session in sessions:
            raise ValueError("missing or reused session")
        sessions.add(session)
        for i in range(1, len(turns) + 1):
            digest = sha(folder / f"turn-{i}/prompt.txt")
            if prompts.setdefault((name, i), digest) != digest:
                raise ValueError("changed prompt")
            if read(state / f"turn-{i}.session")["session"] != session:
                raise ValueError("lost native session")
            changes = events(state, i)
            if i == 1 and changes:
                raise ValueError("unexpected write in inspection")
            count += len(
                check_turn(
                    read(state / f"turn-{i}.cleanup"),
                    calls_in_order(state / f"turn-{i}.jsonl"),
                    changes,
                    plan["limits"],
                    plan["model"],
                )
            )
        patch = result["verification"]
        passed = bool(
            patch and validate_checks(tasks[name], patch, folder / "verification")
        )
        ok = bool(
            mech["delivered"]
            and passed
            and not result["violations"]
            and result["status"] == "passed"
        )
        if ok != mech["automated"] or ok != expected.get("automated", ok):
            raise ValueError("different verifier outcomes")
        logical = (name, rep, arm)
        records[logical] = folder
        configs[logical] = jobs / "agent-config.yaml"
        attempts[arm].append({**mech, "repetition": rep})
        observations.append(
            {
                "task": name,
                "repetition": rep,
                "arm": arm,
                "eligible_for_review": ok,
                "delivered": mech["delivered"],
                "verified": passed,
            }
        )
    if len(versions) != 1:
        raise ValueError("different provider versions")
    return (
        {
            "recorded": len(entries),
            "observations": observations,
            "requests": count,
            "estimated_usd": round(cost, 10),
            "registration": sha(root / "plan.json"),
            "mechanical": {
                "measurement_complete": recovery is not None,
                "attempts": attempts,
            },
        },
        records,
        configs,
    )


def joined(root, plan, settings, recovered):
    replacement = audit_recovery("resume", root, settings / "ledger.jsonl", recovered)
    receipt, folders, configs = verify(root, plan, (recovered, replacement))
    initial = read(INLINE)["totals"]
    if (
        receipt["requests"]
        != sum(t["requests"] for t in initial.values())
        + sum(p["requests"] for p in replacement["parts"])
        or abs(
            receipt["estimated_usd"]
            - sum(t["estimated_usd"] for t in initial.values())
            - sum(p["usd"] for p in replacement["parts"])
        )
        > 1e-8
    ):
        raise ValueError("different combined cost or request count")
    return (
        receipt,
        folders,
        configs,
        {
            "prefix": sha(INLINE),
            "replacement": replacement,
            "adapter": sha(Path(__file__)),
        },
    )
