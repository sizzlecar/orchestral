"""Single candidate confirmation on the public two-turn task. Never rescore the prior rotation."""

import sys
from pathlib import Path
from unittest.mock import patch

import exercises
from exercise_receipts import delivered, read
from exercise_stage import Campaign
from exercises import HERE, save, sha
from idle_input import REPORT
from idle_review import REG, inspect
from idle_trial import TASK, design, prompts
from meter import check_upstream, route
from native_evidence import ledger_check
from score import calls_in_order, check_turn, read_lines, tally
from workspace_trace import events

CAP = 0.08
SECONDS = 1500


def register(source, cli, base):
    reg = read(source / "registration.json")
    assert (
        sha(source / "registration.json") == REG
        and reg["files"] == design()
        and reg["task"] == TASK
    )
    package = read(REPORT.with_name("2026-12-26-followup-package.json"))
    new = package["archive"]
    assert sha(cli) == new["executable_sha256"]
    assert sha(source / "settings.json") == reg["settings"]
    data = read(source / "settings.json")
    data["tools"]["orch"] = str(cli)
    data["identities"]["orch"]["sha256"] = sha(cli)
    data["cap"] = CAP
    base.mkdir()
    settings = base / "settings.json"
    save(settings, data)
    campaign = Campaign({32: settings}, SECONDS)
    campaign.verify_binaries()
    cfg = source / "live/config-32.yaml"
    assert sha(cfg) == read(source / "live/plan.json")["campaign"]["config"]["32"]
    files = {
        **reg["sources"],
        "idle_candidate.py": sha(Path(__file__)),
        "idle_review.py": sha(HERE / "idle_review.py"),
    }
    assert all(sha(HERE / k) == v for k, v in files.items())
    save(
        base / "plan.json",
        {
            "scope": "One independent smoke of the packaged candidate on DevIdle, two CLI processes. No substitution, peer credit or performance claim.",
            "require": "Same public task and verifier. Read-only first turn, same session, no violations, delivery within limits, successful final unittest run, 19 checks and separate manual review of usage notes.",
            "source": REG,
            "cli": data["identities"]["orch"],
            "revision": new["revision"],
            "settings": sha(settings),
            "config": sha(cfg),
            "model": reg["model"],
            "effort": reg["effort"],
            "limits": reg["limits"],
            "route": reg["route"],
            "cap": CAP,
            "seconds": SECONDS,
            "files": files,
        },
    )
    print(sha(base / "plan.json"))


def checked(base, identity):
    assert sha(base / "plan.json") == identity
    p = read(base / "plan.json")
    assert all(sha(HERE / k) == v for k, v in p["files"].items())
    assert sha(base / "settings.json") == p["settings"]
    return p


def launch(base, identity, source):
    p = checked(base, identity)
    settings = base / "settings.json"
    cfg = source / "live/config-32.yaml"
    assert sha(cfg) == p["config"]
    campaign = Campaign({32: settings}, p["seconds"])
    campaign.verify_binaries()
    port = read(settings)["connect_port"]
    assert route(port) == p["route"] and campaign.model == p["model"]
    check_upstream(port)
    campaign.admit(600, 2, 1)
    with patch.object(exercises, "prepare", prompts):
        result = exercises.attempt(
            TASK, None, base / "candidate", settings, "orch", cfg, campaign=campaign
        )
    print(result["status"], campaign.spent)


def review(base, identity, out):
    p = checked(base, identity)
    folder = base / "candidate"
    meter = folder / "meter"
    raw = read(folder / "result.json")
    manifest = read(meter / "manifest.json")
    assert manifest["binary"] == p["cli"] and manifest["limits"] == p["limits"][1:]
    assert manifest["context"] == 131072 and manifest["reasoning"] == p["effort"]
    assert manifest["route"] == p["route"] and manifest["model"] == p["model"]
    rows = []
    for i in range(1, len(raw["turns"]) + 1):
        log = meter / f"turn-{i}.jsonl"
        calls = calls_in_order(log)
        paid = check_turn(
            read(log.with_suffix(".cleanup")),
            calls,
            events(meter, i),
            p["limits"],
            p["model"],
        )
        assert len(calls) == len(paid)
        rows.extend(paid)
    usage = tally(meter, len(raw["turns"]), p["model"], set())
    cost = ledger_check(read_lines(base / "ledger.jsonl"), rows, p["cap"])
    assert not usage["issues"] and abs(cost - usage["usd"]) < 1e-7
    out.mkdir()
    ok = delivered(folder, TASK, raw)
    evidence = inspect(folder, "orch", out, set()) if ok else {}
    save(
        out / "review.json",
        {
            "plan": p,
            "identity": identity,
            "usage": usage,
            "delivered": ok,
            "result": sha(folder / "result.json"),
            "ledger": sha(base / "ledger.jsonl"),
            **evidence,
        },
    )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    op, *args = sys.argv[1:]
    if op == "register":
        register(*map(Path, args))
    elif op in ("launch", "review"):
        base, identity, other = args
        (launch if op == "launch" else review)(Path(base), identity, Path(other))
    else:
        raise ValueError(op)
