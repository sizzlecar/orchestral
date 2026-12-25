"""Opt-in single-repetition handoff check on two candidate archives."""

import os
import sys
import tempfile
from pathlib import Path

import foreground_live as live
import foreground_review as review
import page_ledger
from action_trace import executions
from exercises import save, sha
from native import provider_key
from score import tally

ROOT = Path(__file__).resolve().parent
PLAN = Path("plan.json")
DEST = Path("live")
CONFIG = Path("base.yaml")


def select():
    live.CASES = {k: live.CASES[k] for k in ("check", "pack")}
    live.CAP = 0.08
    original = live.design

    def design(data, config):
        plan = original(data, config)
        plan["scope"] = (
            "Two short delayed commands. One repetition, no replacements or ranking. No stage credit."
        )
        plan["primary"] = (
            "Require one exact launch, correct marker, success/failure and exit on an intact workspace. Count pure polls."
        )
        plan["order"] = [row for row in plan["order"] if row[1] == 1]
        plan["sources"].update(
            {
                n: sha(ROOT / n)
                for n in (
                    "a_campaign.py",
                    "foreground_review.py",
                    "packaged_foreground.py",
                    "page_ledger.py",
                )
            }
        )
        stable = review.read(ROOT.parent / "reports/2026-12-26-stable-upgrade.json")
        assert [plan["clients"][k] for k in ("base", "candidate")] == stable[
            "discovery_control"
        ]["binaries"]
        assert len(plan["order"]) == 8
        return plan

    live.design = design


def audit():
    plan = live.design(Path("."), CONFIG)
    report = review.read(DEST / "report.json")
    assert (
        review.read(PLAN) == review.read(DEST / "plan.json") == plan
        and sha(PLAN) == report["plan"]
    )
    results, usd, requests = review_rows(DEST, plan, report, set())
    save(
        Path("audited.json"),
        {
            "plan": plan,
            "registration": sha(PLAN),
            "rows": results,
            "usd": usd,
            "requests": requests,
        },
    )


def single_turn_usage(meter, model, seen):
    # The native harness stores the prompt in prompts.json. Give tally the
    # regular per-turn layout without writing to the original run directory.
    (prompt,) = review.read(meter / "prompts.json")
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "meter").symlink_to(meter.resolve(), target_is_directory=True)
        (root / "turn-1").mkdir()
        (root / "turn-1/prompt.txt").write_text(prompt)
        return tally(root / "meter", 1, model, seen)


def review_rows(root, plan, report, seen):
    results = []
    receipts = []
    for row, key in zip(report["trials"], plan["order"], strict=True):
        case, n, arm = key
        assert [row["case"], row["n"], row["arm"]] == key
        folder = root / f"{case}-{n}-{arm}"
        client = arm if arm in ("pi", "opencode") else "orch"
        m = folder / "meter"
        usage = single_turn_usage(m, plan["model"], seen)
        cleanup = review.read(m / "turn-1.cleanup")
        assert (
            not usage["issues"]
            and cleanup["metering_complete"]
            and not cleanup["terminated"]
            and not cleanup["campaign_exhausted"]
        )
        assert (
            review.read(m / "manifest.json")["binary"]["sha256"] == plan["clients"][arm]
        )
        cmd, delay, code = plan["cases"][case]
        assert review.read(m / "prompts.json") == [plan["prompt"].format(cmd=cmd)]
        ws = folder / "workspace"
        name = Path(cmd.split()[-1]).name
        marker = f"mark{case}{n}end"
        expected = f"#!/bin/sh\nprintf 'running\\n'\nsleep {delay}\nprintf '{marker}\\n'\nexit {code}\n"
        cfg = review.read(
            root / ("candidate.json" if arm == "candidate" else "base.json")
        )
        intact = not cleanup["workspace_mutated"] and review.intact(
            ws, ws / name, expected, cfg["tools"].get("macos_sdk")
        )
        actions = live.load(folder, client, 1)
        runs = executions(actions)
        once = len(runs) == 1 and runs[0].command == cmd
        status = once and runs[0].exit_code == code and marker in runs[0].stdout
        text = live.final_text(client, (folder / "turn-1/stdout.txt").read_text())
        correct = (
            marker in text
            and ("FAIL" if code else "PASS") in text
            and ("PASS" if code else "FAIL") not in text
        )
        meter = m / "turn-1.jsonl"
        raw = live.calls_in_order(meter)
        receipts.extend(raw)
        polls = sum(k == "poll_only" for k, _, _ in live.matched(raw, actions))
        assert (len(raw), polls, once, correct) == tuple(
            row[k] for k in ("requests", "polls", "once", "correct")
        )
        assert (
            raw[-1]["delivered"] and sum(r["estimated_usd"] for r in raw) == row["usd"]
        )
        results.append(
            {
                **row,
                "trace": sha(meter),
                "intact": intact,
                "exit_and_marker": status,
                "exit_code": runs[0].exit_code if once else None,
                "passed": bool(intact and status and correct),
                "tokens": usage["observed"],
                "launch_fields": [
                    sorted(a.args)
                    for a in actions
                    if a.tool in ("exec_command", "bash")
                ],
                "receipts": [page_ledger.receipt(case, arm, r) for r in raw],
            }
        )
    usd = live.ledger_check(
        live.read_lines(root / "ledger.jsonl"), receipts, plan["cap"]
    )
    assert usd == report["estimated_usd"]
    return results, usd, len(receipts)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    os.umask(0o077)
    select()
    if sys.argv[1:] == ["--register"]:
        if PLAN.exists():
            raise FileExistsError(PLAN)
        save(PLAN, live.design(Path("."), CONFIG))
        print(sha(PLAN))
    elif len(sys.argv) != 3 or sha(PLAN) != sys.argv[2]:
        raise ValueError("check registration")
    elif sys.argv[1] == "--live":
        assert provider_key()
        sys.argv = [sys.argv[0], ".", str(CONFIG), str(DEST), "--live", str(PLAN)]
        live.main()
    elif sys.argv[1] == "--audit":
        audit()
    else:
        raise ValueError("unknown command")
