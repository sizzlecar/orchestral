"""Native short repairs, fixed order within each task, fresh workspace per trial."""

import json
import os
import sys
import tempfile
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from exercise_receipts import read
from exercises import archive_sessions, save, sha, snapshot
from meter import Handler, Meter, check_upstream, digest
from milestone_replay import run_client
from native import native_steps, provider_key
from remaining_cases import ALL_CASES, TARGET, assess, fixture, populate, prompt
from session import record_session, regular_file
from short_repair_audit import pending_request
from tool_footprint import capture

from repair_evidence_cases import CASES as FIXTURES
from repair_evidence_cases import ORIGINS
from repair_evidence_cases import register as register_cases

register_cases(ALL_CASES)
CASES = tuple(FIXTURES)
ARMS = ("prior", "pi", "candidate", "opencode")
LIMITS = (4, 2048)
CAP = 0.12
MODEL = "gpt-6-luna"
CONFIG = Path("four.yaml").resolve()


def peer(arm):
    return arm if arm in ("pi", "opencode") else "orch"


def order(case):
    i = CASES.index(case) % len(ARMS)
    arms = ARMS[i:] + ARMS[:i]
    return [
        f"{r}-{a}"
        for r, items in enumerate((arms, arms[::-1], arms, arms[::-1], arms), 1)
        for a in items
    ]


class Trace(Handler):
    def relay(self, row):
        row["workspace"] = snapshot(self.server.root)[0]
        return super().relay(row)


def run(folder, tools, port, case, arm, key, ledger):
    client = peer(arm)
    if client == "orch":
        tools = dict(tools, orch=Path(arm).resolve())
    state, logs = folder / "meter", folder / "turn-1"
    state.mkdir(parents=True)
    logs.mkdir()
    msg = prompt(case)
    (logs / "prompt.txt").write_text(msg)
    with tempfile.TemporaryDirectory() as tmp:
        home, root, scratch = [
            Path(tmp).resolve() / n for n in ("home", "workspace", "scratch")
        ]
        for p in (home, root, scratch):
            p.mkdir()
        populate(root, fixture(case))
        save(folder / "initial.json", snapshot(root)[0])
        started = time.monotonic()
        with Meter(
            0,
            key,
            MODEL,
            state / "turn-1.jsonl",
            ledger,
            CAP,
            LIMITS,
            [msg],
            connect_port=port,
        ) as server:
            server.RequestHandlerClass = Trace
            server.root, server.client = root, client
            rc = run_client(
                server,
                client,
                tools,
                home,
                root,
                scratch,
                CONFIG,
                msg,
                logs,
                check=False,
                steps=native_steps(client, 4),
                session_id=str(uuid.uuid4()),
            ).returncode
        elapsed = round((time.monotonic() - started) * 1000)
        record_session(state, client, home, root, [msg], digest(str(root)))
        archive_sessions(root, logs)
        final = snapshot(root)[0]
        save(folder / "final.json", final)
        source = (
            regular_file(root / TARGET).decode()
            if "sha256" in final.get(TARGET, {})
            else ""
        )
        (folder / "submitted.rs").write_text(source)
    result = assess(case, source, folder / "check")
    files = [
        "initial.json",
        "final.json",
        "meter/turn-1.jsonl",
        "meter/turn-1.session",
        "turn-1/prompt.txt",
        "turn-1/stdout.txt",
        "turn-1/stderr.txt",
        "submitted.rs",
        "check/stdout",
        "check/stderr",
    ]
    save(
        folder / "result.json",
        {
            "case": case,
            "arm": arm,
            "exit": rc,
            "ms": elapsed,
            "check": result,
            "files": {p: sha(folder / p) for p in files},
        },
    )
    print(
        case,
        folder.name,
        rc,
        elapsed,
        result["behavior"],
        len(server.rows),
        server.success(),
        flush=True,
    )
    if any(
        (r.get("rejected") not in (None, "request cap") and not pending_request(r))
        or r.get("disconnected")
        for r in server.rows
    ):
        raise ValueError("incomplete upstream")


def register(settings, tools):
    binaries = {a: sha(Path(a) if peer(a) == "orch" else tools[a]) for a in ARMS}
    if (
        binaries["prior"]
        != "888135fd14e67011b25f829de7e405105da7c28cbf0011909b7c0e6cee2ebf1b"
        or settings["model"] != MODEL
        or any(
            binaries[k] != settings["identities"][k]["sha256"]
            for k in ("pi", "opencode")
        )
    ):
        raise ValueError("client drift")
    req = []
    for arm in ("prior", "candidate"):
        settings["identities"]["orch"]["sha256"] = binaries[arm]
        settings["tools"]["orch"] = str(Path(arm).resolve())
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "setup.json"
            save(path, settings)
            req.append(json.dumps(capture(path, CONFIG, "orch"), sort_keys=True))
    clause = "For repairs, gather the code and relevant definitions together so the next response can make the change. Include a safe reproduction now if useful. "
    if req[1].count(clause) != 1 or req[0] != req[1].replace(clause, ""):
        raise ValueError("unexpected difference")
    return {
        "arms": binaries,
        "orders": {c: order(c) for c in CASES},
        "model": MODEL,
        "limits": list(LIMITS),
        "cap_per_case": CAP,
        "clause": clause,
        "base": "8854800",
        "effort": "medium",
        "origins": ORIGINS,
        "scope": "Developer caller migrations, inventory is the previous failure. Four upstream calls include delivery. CLI timeout 90s. No replacements. Compare Pi and OpenCode descriptively under the same upstream limit. Not a release result.",
        "sources": {
            f: sha(Path(__file__).with_name(f))
            for f in (
                "remaining_cases.py",
                "remaining_review.py",
                "short_repair_audit.py",
                "repair_evidence_cases.py",
                "short_repair_cases.py",
                "meter.py",
                "native.py",
                "milestone_replay.py",
                "tool_footprint.py",
                "rust_checks.py",
                "repair_evidence_run.py",
            )
        },
        "hashes": {
            f: sha(Path(f))
            for f in (
                "candidate.patch",
                "four.yaml",
                "checks/all.json",
            )
        },
        "primary": "independent behavior in scope + direct passing cargo test --offline in a later response after final change + delivered answer",
        "minimum_gain": 4,
        "minimum_gain_excluding_inventory": 2,
        "extra_guard": "inventory requires 5/5; no loss of independent behavior per case; at most one primary lost per transfer; no more than 5% higher estimated cost or median client duration; missing usage blocks adoption",
        "guards": "no drop in behavior or delivery, no scope violations or unsupported passing claims, no increase in observed missing-git short circuits, report usage and cost, no retries",
    }


if __name__ == "__main__":
    os.umask(0o077)
    s = read(Path("settings.json"))
    tools = {k: Path(v) for k, v in s["tools"].items()}
    plan = register(s, tools)
    p = Path("plan.json")
    if sys.argv[1:] == ["--register"]:
        with p.open("x") as f:
            json.dump(plan, f, indent=2)
        print(sha(p))
    elif sys.argv[1:] == ["--live", sha(p)] and plan == read(p):
        check_upstream(s["connect_port"])
        key = provider_key()
        base = Path("live")
        base.mkdir()

        def worker(case):
            d = base / case
            d.mkdir()
            ledger = d / "ledger.jsonl"
            for label in order(case):
                run(
                    d / label,
                    tools,
                    s["connect_port"],
                    case,
                    label.split("-")[1],
                    key,
                    ledger,
                )

        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(worker, CASES))
    else:
        raise ValueError("expected --register or --live REGISTRATION_SHA")
