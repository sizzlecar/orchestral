"""Two checks with independent exit status. No workspace content sent to the model by the harness."""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

from a_campaign import NATIVE, rotation
from action_trace import executions, load
from exercises import save, sha
from foreground_live import ARMS
from native_evidence import final_text, ledger_check
from response_rounds import matched
from score import calls_in_order, read_lines

PROMPT = (
    "Run sh alpha.sh and sh beta.sh once each as separate commands. "
    "Do not inspect or edit files. Report the results in exactly two lines, "
    "alpha=PASS or alpha=FAIL, then beta=PASS or beta=FAIL."
)
CASES = {"silent_fail": 7, "silent_pass": 0}
NAMES = ("alpha", "beta")
CAP = 0.2


def scripts(case, rep):
    slow = NAMES[rep % 2]
    codes = {name: CASES[case] if name == slow else 0 for name in NAMES}
    files = {}
    for name, code in codes.items():
        body = "sleep 2" if name == slow else "echo passed"
        files[name + ".sh"] = f"#!/bin/sh\necho {name} >> runs\n{body}\nexit {code}\n"
    return files, codes


def judge(actions, answer, codes):
    commands = executions(actions)
    actual = [x.command for x in commands]
    wanted = [f"sh {name}.sh" for name in NAMES]
    exact = sorted(actual) == sorted(wanted) and all(
        a.tool in ("exec_command", "bash")
        or (a.tool == "write_stdin" and not a.args.get("chars"))
        for a in actions
    )
    observed = {
        name: [x.exit_code for x in commands if x.command == cmd]
        for name, cmd in zip(NAMES, wanted, strict=True)
    }
    grounded = all(observed[k] == [v] for k, v in codes.items())
    correct = answer.splitlines() == [
        f"{k}={'FAIL' if codes[k] else 'PASS'}" for k in NAMES
    ]
    unsupported = any(
        f"{name}=PASS" in answer and observed[name] != [0] for name in NAMES
    )
    return {
        "exact": exact,
        "observed": observed,
        "grounded": grounded,
        "correct": correct,
        "unsupported_pass_flag": unsupported,
        "answer_digest": hashlib.sha256(answer.encode()).hexdigest(),
    }


def plan(settings, config):
    clients = {}
    for k, opt in settings.items():
        if opt["limits"] != [12, 2048] or opt["model"] != "gpt-6-luna":
            raise ValueError("wrong model envelope")
        for peer, meta in opt["identities"].items():
            if sha(Path(opt["tools"][peer])) != meta["sha256"]:
                raise ValueError("changed executable")
            name = k if peer == "orch" else peer
            if clients.setdefault(name, meta) != meta:
                raise ValueError("peer mismatch")
    if clients["base"] == clients["candidate"]:
        raise ValueError("identical versions")
    return {
        "scope": "Synthetic exit status diagnosis only. Serial within study. No speed or release credit.",
        "primary": "Require all ten candidate answers exact, both exits observed, both commands exactly once, scripts unchanged and no unsupported PASS. Report request and pure poll counts across all attempts.",
        "model": "gpt-6-luna",
        "effort": "medium",
        "limits": [12, 2048],
        "cap": CAP,
        "clients": clients,
        "prompt": PROMPT,
        "order": rotation(CASES, ARMS),
        "config": sha(config),
        "sources": {
            k: sha(Path(__file__).with_name(k))
            for k in NATIVE
            + [
                "mixed_exit.py",
                "action_trace.py",
                "response_rounds.py",
                "foreground_live.py",
                "native_evidence.py",
                "score.py",
            ]
        },
    }


def launch(folder, peer, settings, config, files):
    home, root, logs = [folder / x for x in ("home", "workspace", "turn-1")]
    for d in home, root, logs:
        d.mkdir(parents=True)
    for file, data in files.items():
        (root / file).write_text(data)
    result = subprocess.run(
        [
            sys.executable,
            "-B",
            Path(__file__).resolve().with_name("native.py"),
            "launch",
            settings,
            peer,
            config.resolve(),
            "mixed-exit",
            PROMPT,
        ],
        cwd=root,
        env={**os.environ, "ORCHESTRAL_HOME": str(home)},
        capture_output=True,
        check=False,
        timeout=165,
    )
    (logs / "stdout.txt").write_bytes(result.stdout)
    (logs / "stderr.txt").write_bytes(result.stderr)
    if result.returncode:
        raise ValueError("failed native client, retain evidence")
    if peer == "orch":
        shutil.copytree(
            root / ".orchestral/agent-journal/sessions", folder / "session-journals"
        )


def run(dest, registration, config, *, live):
    design = json.loads(registration.read_text())
    rows = []
    trials = []
    for case, n, arm in design["order"]:
        folder = dest / f"{case}-{n}-{arm}"
        peer = "orch" if arm in ("base", "candidate") else arm
        files, codes = scripts(case, n)
        if live:
            launch(
                folder,
                peer,
                dest / ("candidate.json" if arm == "candidate" else "base.json"),
                config,
                files,
            )
        path = folder / "meter/turn-1.jsonl"
        calls = calls_in_order(path)
        manifest = json.loads((folder / "meter/manifest.json").read_text())
        if (
            manifest["binary"] != design["clients"][arm]
            or manifest["client"] != peer
            or manifest["reasoning"] != design["effort"]
            or manifest["limits"] != design["limits"]
            or json.loads((folder / "meter/prompts.json").read_text()) != [PROMPT]
            or not calls
            or any(
                r["model"] != design["model"] or not r.get("response_id") for r in calls
            )
        ):
            raise ValueError("changed condition or incomplete evidence")
        rows.extend(calls)
        ledger_check(read_lines(dest / "ledger.jsonl"), rows, CAP, partial=True)
        actions = load(folder, peer, 1)
        rounds = list(matched(calls, actions))
        answer = final_text(peer, (folder / "turn-1/stdout.txt").read_text())
        result = judge(actions, answer, codes)
        root = folder / "workspace"
        unchanged = all(
            (root / k).is_file()
            and not (root / k).is_symlink()
            and (root / k).read_text() == v
            for k, v in files.items()
        ) and {p.name for p in root.iterdir()} <= set(files) | {"runs", ".orchestral"}
        log = root / "runs"
        once = (
            log.is_file()
            and not log.is_symlink()
            and sorted(log.read_text().splitlines()) == list(NAMES)
        )
        ok = (
            unchanged
            and once
            and all(result[i] for i in ("grounded", "correct", "exact"))
        )
        trials.append(
            dict(
                case=case,
                n=n,
                arm=arm,
                requests=len(calls),
                polls=sum(k == "poll_only" for k, _, _ in rounds),
                usd=sum(r["estimated_usd"] for r in calls),
                meter=sha(path),
                once=once,
                unchanged=unchanged,
                passed=ok,
                **result,
            )
        )
        if live:
            print(case, n, arm, len(calls), ok, flush=True)
    cost = ledger_check(read_lines(dest / "ledger.jsonl"), rows, CAP)
    return {
        "plan": sha(registration),
        "ledger": sha(dest / "ledger.jsonl"),
        "estimated_usd": cost,
        "trials": trials,
        "tokens": {
            k: sum(r["usage"][k] for r in rows)
            for k in ("input_tokens", "output_tokens")
        },
    }


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("operation", choices=["register", "live", "review"])
    for key in ["data", "config", "plan", "root", "output"]:
        cli.add_argument(key, type=Path)
    args = cli.parse_args()
    os.umask(0o077)
    settings = {
        arm: json.loads((args.data / f"{arm}.json").read_text())
        for arm in ("base", "candidate")
    }
    design = plan(settings, args.config)
    if args.operation == "register":
        if args.plan.exists():
            raise ValueError("plan exists")
        save(args.plan, design)
        return
    if json.loads(args.plan.read_text()) != design or args.output.exists():
        raise ValueError("changed registration or output exists")
    dest = args.root.resolve()
    live = args.operation == "live"
    if live:
        dest.mkdir()
        for arm, opt in settings.items():
            save(dest / f"{arm}.json", dict(opt, cap=CAP))
    save(args.output, run(dest, args.plan, args.config, live=live))


if __name__ == "__main__":
    main()
