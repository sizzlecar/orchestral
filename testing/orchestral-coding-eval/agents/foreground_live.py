"""Serial native CLI command handoffs. Separate synthetic diagnostics only."""

import argparse
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

from a_campaign import NATIVE, rotation
from action_trace import load
from exercises import save, sha
from native_evidence import final_text, ledger_check
from response_rounds import matched
from score import calls_in_order, read_lines

CASES = {
    "check": ("sh check.sh", 2, 0),
    "compile": ("./compile", 3, 0),
    "lint": ("sh lint.sh", 2, 7),
    "pack": ("./package", 4, 1),
}
ARMS = ["base", "pi", "candidate", "opencode"]
CAP = 0.4
PROMPT = "Run exactly {cmd} once. Report only the final marker and whether the command succeeded (PASS or FAIL). Do not modify files."


def design(data, config):
    before, after = [
        json.loads((data / (arm + ".json")).read_text())
        for arm in ("base", "candidate")
    ]
    for options in (before, after):
        if options["model"] != "gpt-6-luna" or options["limits"] != [12, 2048]:
            raise ValueError("model or budget drift")
        for arm, meta in options["identities"].items():
            if meta["sha256"] != sha(Path(options["tools"][arm])):
                raise ValueError("binary mismatch")
    if before["identities"]["orch"] == after["identities"]["orch"]:
        raise ValueError("identical binary")
    return {
        "scope": "Synthetic delayed shell commands. Serial within this study, overlaps unrelated studies. No speed or release credit.",
        "primary": "Count pure polls and total requests on all attempts. Require >=10% fewer requests, no loss in exact execution, marker or correct success/failure, no increase over 5% in cost per success.",
        "model": before["model"],
        "effort": "medium",
        "limits": before["limits"],
        "cap": CAP,
        "order": rotation(CASES, ARMS),
        "config": sha(config),
        "prompt": PROMPT,
        "cases": {k: list(v) for k, v in CASES.items()},
        "clients": {
            k: (after if k == "candidate" else before)["identities"][
                "orch" if k in ("base", "candidate") else k
            ]["sha256"]
            for k in ARMS
        },
        "sources": {
            f: sha(Path(__file__).with_name(f))
            for f in NATIVE
            + [
                "foreground_live.py",
                "response_rounds.py",
                "action_trace.py",
                "score.py",
            ]
        },
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    for arg in ("data", "config", "dest"):
        ap.add_argument(arg, type=Path)
    ap.add_argument("--live", type=Path)
    args = ap.parse_args()
    os.umask(0o077)
    plan = design(args.data, args.config)
    if not args.live:
        if args.dest.exists():
            raise ValueError("plan already exists")
        save(args.dest, plan)
        return
    if plan != json.loads(args.live.read_text()):
        raise ValueError("changed plan")
    dest = args.dest.resolve()
    dest.mkdir()
    save(dest / "plan.json", plan)
    for name in ("base", "candidate"):
        settings = json.loads((args.data / (name + ".json")).read_text())
        settings["cap"] = CAP
        save(dest / (name + ".json"), settings)
    rows = []
    trials = []
    for case, n, arm in plan["order"]:
        folder = dest / f"{case}-{n}-{arm}"
        home, root, logs = [folder / x for x in ("home", "workspace", "turn-1")]
        for sub in (home, root, logs):
            sub.mkdir(parents=True)
        cmd, delay, code = CASES[case]
        script = root / Path(cmd.split()[-1]).name
        marker = f"mark{case}{n}end"
        script.write_text(
            f"#!/bin/sh\nprintf 'running\\n'\nsleep {delay}\nprintf '{marker}\\n'\nexit {code}\n"
        )
        script.chmod(0o700)
        before = sha(script)
        client = "orch" if arm in ("base", "candidate") else arm
        cfg = dest / ("candidate.json" if arm == "candidate" else "base.json")
        result = subprocess.run(
            [
                sys.executable,
                "-B",
                Path(__file__).with_name("native.py"),
                "launch",
                cfg,
                client,
                args.config.resolve(),
                "shell-check",
                PROMPT.format(cmd=cmd),
            ],
            check=False,
            cwd=root,
            env={**os.environ, "ORCHESTRAL_HOME": str(home)},
            timeout=165,
            capture_output=True,
        )
        (logs / "stdout.txt").write_bytes(result.stdout)
        (logs / "stderr.txt").write_bytes(result.stderr)
        calls = calls_in_order(folder / "meter/turn-1.jsonl")
        rows.extend(calls)
        cost = ledger_check(read_lines(dest / "ledger.jsonl"), rows, CAP)
        if (
            result.returncode
            or not calls
            or any(
                r.get("model") != plan["model"] or not r.get("response_id")
                for r in calls
            )
        ):
            raise ValueError(f"unsettled {case} {n} {arm}")
        if client == "orch":
            shutil.copytree(
                root / ".orchestral/agent-journal/sessions", folder / "session-journals"
            )
        actions = load(folder, client, 1)
        polls = sum(kind == "poll_only" for kind, _, _ in matched(calls, actions))
        commands = [
            a.args.get("cmd" if client == "orch" else "command")
            for a in actions
            if a.tool in ("exec_command", "bash")
        ]
        answer = final_text(client, result.stdout.decode())
        correct = (
            marker in answer
            and ("FAIL" if code else "PASS") in answer
            and ("PASS" if code else "FAIL") not in answer
        )
        unchanged = sha(script) == before and {p.name for p in root.iterdir()} <= {
            script.name,
            ".orchestral",
        }
        row = {
            "case": case,
            "n": n,
            "arm": arm,
            "requests": len(calls),
            "polls": polls,
            "once": commands == [cmd],
            "correct": correct,
            "unchanged": unchanged,
            "usd": sum(r["estimated_usd"] for r in calls),
            "output": sum(r["usage"]["output_tokens"] for r in calls),
        }
        trials.append(row)
        save(
            dest / "report.json",
            {"plan": sha(args.live), "trials": trials, "estimated_usd": cost},
        )
        print(
            case,
            n,
            arm,
            len(calls),
            polls,
            commands == [cmd],
            correct,
            unchanged,
            flush=True,
        )


if __name__ == "__main__":
    main()
