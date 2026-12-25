"""One public read-only discovery diagnostic. No hints about repository paths."""

import hashlib
import io
import os
import re
import subprocess
import sys
import tarfile
import uuid
from collections import Counter
from pathlib import Path

from a_receipts import read
from action_trace import load
from exercise_stage import reconcile
from exercises import HERE, archive_sessions, save, sha
from meter import check_upstream
from native_evidence import final_text
from response_rounds import matched
from score import calls_in_order, check_turn, tally
from workspace_trace import events

BASE = "3cef7ef8abb644cb7ff9a8eaaaf7f14a0569a907"
NAMES = ["GuardedFileSearchExecutor", "AgentSessionRecord", "HostApprovalVerifier"]
PROMPT = (
    "Locate the actual public struct declarations of "
    + ", ".join(NAMES)
    + " in this Rust source tree. Do not modify any files. Return only three lines "
    "in that order, each exactly the relative file path and 1-based line number "
    "separated by a colon. No labels, Markdown, or surrounding text."
)
ORDER = ["orch", "opencode", "baseline", "pi"]
CAP = 0.4


def main():
    if len(sys.argv) not in (5, 7) or (len(sys.argv) == 7 and sys.argv[5] != "--live"):
        raise SystemExit(
            "usage: search_discovery.py BASE LEAN CONFIG OUT [--live REGISTRATION]"
        )
    os.umask(0o077)
    settings, lean, config, out = [Path(s).resolve() for s in sys.argv[1:5]]
    setup = read(settings)
    receipt = HERE.parent / "reports/2026-12-25-search-handoff-registered.json"
    plan = read(receipt)
    if (
        sha(receipt)
        != "cc26b09787aaaa34646e755c62d48b1dab44b5302f0bdd901e309bd134d4351c"
    ):
        raise ValueError("unexpected repair study")
    source = subprocess.check_output(
        ["git", "archive", BASE, "--", "*.rs"], cwd=HERE.parents[2]
    )
    files = {}
    with tarfile.open(fileobj=io.BytesIO(source)) as archive:
        for member in archive:
            if member.isfile() and member.name.endswith(".rs"):
                files[member.name] = archive.extractfile(member).read()
    expected = []
    for name in NAMES:
        (loc,) = [
            f"{path}:{n}"
            for path, data in files.items()
            if name.encode() in data
            for n, line in enumerate(data.splitlines(), 1)
            if re.search(rb"^pub struct " + name.encode() + rb"\b", line)
        ]
        expected.append(loc)
    study = {
        "scope": "One public no-path navigation prompt. No release, speed or reliability credit.",
        "rule": "Match all three file locations and their order exactly. No workspace writes or missing usage.",
        "source": BASE,
        "inputs": hashlib.sha256(source).hexdigest(),
        "script": sha(Path(__file__)),
        "files": len(files),
        "config": sha(config),
        "order": ORDER,
        "model": setup["model"],
        "clients": plan["clients"],
        "cap": CAP,
        "limits": setup["limits"],
        "prompt": PROMPT,
        "expected": expected,
    }
    if len(sys.argv) == 5:
        save(out, study)
        return
    if (
        read(Path(sys.argv[6])) != study
        or setup["model"] != plan["model"]
        or setup["limits"] != plan["limits"][1:]
    ):
        raise ValueError("changed study")
    check_upstream(setup.get("connect_port"))
    out.mkdir()
    save(out / "plan.json", study)
    rows, trials, seen = [], [], set()
    for arm in ORDER:
        peer = "orch" if arm == "baseline" else arm
        meta = plan["clients"][arm]
        data = read(lean) if arm == "orch" else setup
        if (
            data["identities"][peer] != meta
            or data["limits"] != study["limits"]
            or data["model"] != study["model"]
            or data.get("connect_port") != setup.get("connect_port")
        ):
            raise ValueError("different executable or budget")
        cfg = out / (arm + ".json")
        save(cfg, {**data, "cap": CAP})
        folder = out / arm
        home, root, log = [folder / n for n in ("home", "workspace", "turn-1")]
        for dest in (home, root, log):
            dest.mkdir(parents=True)
        for name, content in files.items():
            file = root / name
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_bytes(content)
        (log / "prompt.txt").write_text(PROMPT)
        result = subprocess.run(
            [
                sys.executable,
                "-B",
                HERE / "native.py",
                "launch",
                cfg,
                peer,
                config,
                str(uuid.uuid4()),
                PROMPT,
            ],
            check=False,
            cwd=root,
            env={**os.environ, "ORCHESTRAL_HOME": str(home)},
            timeout=165,
            capture_output=True,
        )
        (log / "stdout.txt").write_bytes(result.stdout)
        (log / "stderr.txt").write_bytes(result.stderr)
        if peer == "orch":
            archive_sessions(root, log)
        meter = folder / "meter"
        calls = calls_in_order(meter / "turn-1.jsonl")
        usage = tally(meter, 1, setup["model"], seen)
        if usage["issues"] or not calls:
            raise ValueError("missing usage")
        changes = events(meter, 1)
        rows.extend(
            check_turn(
                read(meter / "turn-1.cleanup"),
                calls,
                changes,
                plan["limits"],
                study["model"],
            )
        )
        cost = reconcile(out / "ledger.jsonl", rows, CAP)
        actions = load(folder, peer, 1)
        list(matched(calls, actions))
        text = final_text(peer, result.stdout.decode())
        no_changes = not changes and all(
            (root / k).read_bytes() == v for k, v in files.items()
        )
        trials.append(
            {
                "arm": arm,
                "exact": text.strip().splitlines() == expected,
                "unchanged": no_changes,
                "exit": result.returncode,
                "calls": Counter(a.tool for a in actions),
                "delivered": bool(
                    result.returncode == 0
                    and calls[-1].get("delivered")
                    and text
                    and not any(
                        r.get("rejected") or r.get("disconnected") for r in calls
                    )
                ),
                "requests": usage["observed"]["requests"],
                "uncached": usage["uncached"],
                "output": usage["observed"]["output"],
                "usd": usage["usd"],
                "meter": sha(meter / "turn-1.jsonl"),
                "stdout": sha(log / "stdout.txt"),
            }
        )
        save(out / "report.json", {**study, "trials": trials, "usd": cost})
        print(arm, trials[-1]["exact"], no_changes, len(calls), flush=True)


if __name__ == "__main__":
    main()
