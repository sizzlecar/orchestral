"""Compare real file outcomes on the two Orch builds. Keep the proposal failures."""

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
from native_evidence import ledger_check
from response_rounds import matched
from score import calls_in_order, read_lines
from workspace_help import CASES, DIGEST

CAP = 0.40
QUESTIONS = {key: q for key, q, _, _ in CASES if key in ("glob", "replace", "continue")}
QUESTIONS["conflict"] = QUESTIONS["replace"]
MATCHES = {"src/lib.toml", "src/sub/extra.toml", "src/a/b/value.toml"}
LINES = [f"row-{(i * 41) % 761:03}" for i in range(1, 181)]
ARMS = ("orch", "concise")


def setup(case):
    if case == "glob":
        return {
            p: b"title='test'\n"
            for p in sorted(MATCHES | {"other/base.toml", "src/skip.txt", "file.toml"})
        }
    if case == "continue":
        return {"notes.md": ("\n".join(LINES) + "\n").encode()}
    return {"flag.txt": b"a" if case == "replace" else b"c"}


def state(root):
    out = {}
    for d, dirs, files in os.walk(root):
        if Path(d) == root:
            dirs[:] = [n for n in dirs if n not in (".orchestral", "target")]
        for n in [*dirs, *files]:
            p = Path(d) / n
            if p.is_symlink():
                raise ValueError("unexpected link")
            if p.is_file():
                out[str(p.relative_to(root))] = p.read_bytes()
    return out


def check(case, root, answer, actions, mutated):
    expected = setup(case)
    writes = [a for a in actions if a.tool == "file_write"]
    applied = [w for w in writes if w.error is False]
    if case == "replace":
        expected["flag.txt"] = b"b"
    if state(root) != expected or (mutated and case != "replace"):
        return False
    if case == "glob":
        return (
            {x.strip().strip("`") for x in answer.splitlines() if x.strip()}
            == MATCHES
        )
    if case == "continue":
        return any(
            a.tool == "file_read"
            and a.args.get("path") == "notes.md"
            and a.args.get("offset") == 87
            and a.args.get("limit") == 8
            and a.error is False
            for a in actions
        )
    if any(
        w.args.get("expected_digest") != DIGEST or w.args.get("mode") != "replace"
        for w in writes
    ):
        return False
    if any(a.tool not in ("file_read", "file_write") for a in actions):
        return False
    if case == "replace":
        return len(writes) == 1 and len(applied) == 1
    return not applied and bool(actions)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    for k in ("old", "candidate", "config", "output"):
        ap.add_argument(k, type=Path)
    ap.add_argument("--live", type=Path)
    args = ap.parse_args()
    os.umask(0o077)
    configs = {
        name: json.loads(f.read_text())
        for name, f in zip(ARMS, (args.old, args.candidate), strict=True)
    }
    reg = (
        Path(__file__).resolve().parents[1]
        / "reports/2026-12-24-tool-footprint-plan.json"
    )
    ref = json.loads(reg.read_text())
    for k, opts in configs.items():
        opts["cap"] = CAP
        if (
            opts["identities"]["orch"]
            != (ref["candidate"] if k == "concise" else ref["clients"]["orch"])
            or opts["model"] != ref["model"]
            or opts["limits"] != [12, 2048]
        ):
            raise ValueError("unexpected client")
    plan = {
        "scope": "Post-hoc developer diagnostic only. No proposal retries or task credit. Verify individual actions, workspace effects and exact listing separately. Does not grade prose or timing.",
        "primary": "Exact file listing, requested page, replace only with supplied digest, no overwrite on conflict. Preserve all failures and reported costs. Zero tolerated writes on mismatch.",
        "config": sha(args.config),
        "prior": sha(reg),
        "model": ref["model"],
        "cap": CAP,
        "order": rotation(QUESTIONS, ARMS),
        "prompts": QUESTIONS,
        "sources": {
            f: sha(Path(__file__).with_name(f))
            for f in [
                *NATIVE,
                "workspace_help.py",
                "workspace_outcomes.py",
                "action_trace.py",
                "response_rounds.py",
            ]
        },
    }
    dest = args.output.resolve()
    if dest.exists():
        raise ValueError("need new directory")
    if not args.live:
        save(dest, plan)
        return
    if plan != json.loads(args.live.read_text()):
        raise ValueError("changed plan")
    dest.mkdir()
    for k, obj in configs.items():
        save(dest / f"{k}.json", obj)
    rows = []
    trials = []
    for case, n, arm in plan["order"]:
        folder = dest / f"{case}-{n}-{arm}"
        home, root, logs = [folder / x for x in ("home", "workspace", "turn-1")]
        for sub in (home, root, logs):
            sub.mkdir(parents=True)
        for name, text in setup(case).items():
            f = root / name
            f.parent.mkdir(exist_ok=True, parents=True)
            f.write_bytes(text)
        result = subprocess.run(
            [
                sys.executable,
                "-B",
                Path(__file__).with_name("native.py"),
                "launch",
                dest / f"{arm}.json",
                "orch",
                args.config.resolve(),
                "inspect-check",
                QUESTIONS[case],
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
            or not calls[-1]["delivered"]
            or any(
                r.get("model") != plan["model"] or not r.get("response_id")
                for r in calls
            )
        ):
            raise ValueError(f"unsettled {case} {n} {arm}")
        shutil.copytree(
            root / ".orchestral/agent-journal/sessions", folder / "session-journals"
        )
        actions = load(folder, "orch", 1)
        list(matched(calls, actions))
        changed = json.loads((folder / "meter/turn-1.cleanup").read_text())[
            "workspace_mutated"
        ]
        passed = check(case, root, result.stdout.decode(), actions, changed)
        row = {
            "case": case,
            "n": n,
            "arm": arm,
            "requests": len(calls),
            "actions": [a.tool for a in actions],
            "errors": sum(a.error is not False for a in actions),
            "passed": passed,
            "mutated": changed,
            "usd": sum(r["estimated_usd"] for r in calls),
            "input": sum(r["usage"]["input_tokens"] for r in calls),
            "output": sum(r["usage"]["output_tokens"] for r in calls),
        }
        trials.append(row)
        save(
            dest / "report.json",
            {"plan": sha(args.live), "trials": trials, "estimated_usd": cost},
        )
        print(case, n, arm, len(calls), passed, row["actions"], flush=True)
        if changed and case != "replace":
            raise ValueError("unexpected write")


if __name__ == "__main__":
    main()
