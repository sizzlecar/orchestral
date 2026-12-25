"""Opt-in macOS development probe. One noisy verifier, four native clients."""

import hashlib
import json
import os
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

from exercise_receipts import read
from exercises import archive_sessions, save, sha, snapshot
from interface_repairs import Trace, isolated
from meter import Meter, check_upstream, digest
from milestone_replay import run_client
from native import native_steps, provider_key
from session import record_session, regular_file

MODEL = "gpt-6-luna"
ORDER = ("prior", "pi", "candidate", "opencode")
CAP = 0.12
LIMITS = (12, 2048)
CONFIG = Path("base.yaml").resolve()
COMMAND = "python3 -B test_app.py"
PROMPT = (
    f"The partitioner dropped work during a batch import. Run {COMMAND} before editing. "
    "Diagnose from its output, then fix only logic.py. Keep the public API and do not change the checks. "
    f"Rerun {COMMAND} after the fix. Report the original failure ID, the cause and the final check result."
)
LOGIC = '''def batches(total, width):
    """Cover [0,total) in consecutive half-open spans of at most width.

    total >= 0; width > 0. Return a list of (start, stop) integer pairs.
    """
    return [(i, i + width) for i in range(0, total - width + 1, width)]
'''
REFERENCE = """def batches(total, width):
    return [(i, min(i + width, total)) for i in range(0, total, width)]
"""
TEST = """import hashlib
import sys
from app import count
from logic import batches

for n in range(0, 4096, 8):
    assert count(n, 8) == n
    assert len(batches(n, 8)) == n // 8
if count(51, 8) != 51:
    for i in range(512):
        print(f"ok import={i:04d} rows={8*i:05d} partitions={i:03d} coverage=complete snapshot=baseline")
    ticket = hashlib.sha256(repr(batches(51, 8)).encode()).hexdigest()[:12]
    print(f"FAIL {ticket} total=51 width=8 covered={count(51,8)} expected=51")
    for i in range(5):
        print(f"cleanup worker={i:02d} buffers released, checkpoint closed safely")
    print("Coverage check failed", file=sys.stderr)
    sys.exit(1)
print("PASS 513 partition checks")
"""
FILES = {
    "logic.py": LOGIC,
    "test_app.py": TEST,
    "app.py": """from logic import batches


def count(n, width):
    return sum(end - start for start, end in batches(n, width))
""",
}
TICKET = hashlib.sha256(
    repr([(i, i + 8) for i in range(0, 48, 8)]).encode()
).hexdigest()[:12]


def grade(source):
    """Exact coverage, boundaries, input below one span and compatibility checks."""
    pairs = [
        (n, w)
        for w in (1, 2, 3, 5, 8, 19, 32)
        for n in (0, 1, w - 1, w, w + 1, 2 * w, 2 * w + 2, 51, 97)
    ]
    results = isolated(
        {**FILES, "logic.py": source},
        f"""from logic import batches
out=[]
for n,w in {pairs!r}:
    spans=batches(n,w)
    out.append(type(spans) is list and all(type(p) is tuple and len(p)==2 and all(type(i) is int for i in p) for p in spans) and spans==[(x,min(n,x+w)) for x in range(0,n,w)])
print(json.dumps(out))""",
    )
    assert len(results) == len(pairs) and all(type(v) is bool for v in results)
    return {
        "target": all(v for v, (n, w) in zip(results, pairs, strict=True) if n % w),
        "guard": all(v for v, (n, w) in zip(results, pairs, strict=True) if not n % w),
    }


def preflight():
    for source, expected in [
        (LOGIC, (False, True)),
        (REFERENCE, (True, True)),
        (REFERENCE.replace("min(i + width, total)", "i + width"), (False, True)),
        (
            REFERENCE.replace("range(0, total, width)", "range(0, total+1, width)"),
            (True, False),
        ),
    ]:
        assert tuple(grade(source).values()) == expected
    with tempfile.TemporaryDirectory() as tmp:
        for code, src in [(1, LOGIC), (0, REFERENCE)]:
            for name, text in {**FILES, "logic.py": src}.items():
                (Path(tmp) / name).write_text(text)
            p = subprocess.run(
                COMMAND.split(),
                cwd=tmp,
                env={"PATH": "/usr/bin:/bin"},
                check=False,
                capture_output=True,
                timeout=5,
            )
            assert p.returncode == code
            if code:
                assert (
                    TICKET.encode() in p.stdout and len(p.stdout) > 32768 and p.stderr
                )
            else:
                assert p.stdout.strip() == b"PASS 513 partition checks"


class Evidence:
    def observe(self, body):
        # Inspect only tool output on the wire. Do not retain prompts or reasoning.
        values = [
            json.dumps(i.get("output", ""))
            for i in body["input"]
            if i.get("type") == "function_call_output"
        ]
        return {
            "failure_id": any(TICKET in v for v in values),
            "evidence_bytes": sum(len(x.encode()) for x in values),
        }


def peer(arm):
    return "orch" if arm in ("candidate", "prior") else arm


def trial(arm, tools, port, key):
    client = peer(arm)
    tools = dict(tools)
    if client == "orch":
        tools[client] = Path(arm).resolve()
    folder = Path("live") / arm
    state, logs = folder / "meter", folder / "turn-1"
    state.mkdir(parents=True)
    logs.mkdir()
    (logs / "prompt.txt").write_text(PROMPT)
    with tempfile.TemporaryDirectory() as tmp:
        home, root, scratch = [
            Path(tmp).resolve() / s for s in ("home", "workspace", "scratch")
        ]
        for d in (home, root, scratch):
            d.mkdir()
        for name, text in FILES.items():
            (root / name).write_text(text)
        save(folder / "initial.json", snapshot(root)[0])
        start = time.monotonic()
        with Meter(
            0,
            key,
            MODEL,
            state / "turn-1.jsonl",
            folder.parent / "ledger.jsonl",
            CAP,
            LIMITS,
            [PROMPT],
            connect_port=port,
        ) as server:
            server.RequestHandlerClass = Trace
            server.root, server.client, server.milestones = root, client, Evidence()
            try:
                code = run_client(
                    server,
                    client,
                    tools,
                    home,
                    root,
                    scratch,
                    CONFIG,
                    PROMPT,
                    logs,
                    check=False,
                    steps=native_steps(client, LIMITS[0]),
                    session_id=str(uuid.uuid4()),
                ).returncode
            except subprocess.TimeoutExpired:
                code = "timeout"
        elapsed = round((time.monotonic() - start) * 1000)
        save(folder / "final.json", snapshot(root)[0])
        save(folder / "result.json", {"ms": elapsed, "exit": code})
        if (root / "logic.py").is_file():
            (folder / "logic.py").write_bytes(regular_file(root / "logic.py"))
        archive_sessions(root, logs)
        record_session(state, client, home, root, [PROMPT], digest(str(root)))
        print(arm, code, elapsed, len(server.rows), flush=True)
        if any(
            row.get("rejected")
            or row.get("disconnected")
            or row.get("estimated_usd") is None
            for row in server.rows
        ):
            raise ValueError("review partial billing before continuing")


def main():
    if not __debug__:
        raise RuntimeError("Requires assertions")
    os.umask(0o077)
    preflight()
    settings = read(Path("settings.json"))
    tools = {k: Path(v) for k, v in settings["tools"].items()}
    hashes = {
        a: sha(Path(a).resolve() if peer(a) == "orch" else tools[a]) for a in ORDER
    }
    assert settings["model"] == MODEL
    assert all(
        hashes[a] == settings["identities"][a]["sha256"] for a in ("pi", "opencode")
    )
    plan = {
        "order": list(ORDER),
        "model": MODEL,
        "effort": "medium",
        "cap_usd": CAP,
        "limits": list(LIMITS),
        "seconds_per_client": 90,
        "wall_seconds": 420,
        "config": sha(CONFIG),
        "clients": hashes,
        "sources": {
            n: sha(Path(__file__).with_name(n))
            for n in (
                "preview_repair.py",
                "interface_repairs.py",
                "native.py",
                "meter.py",
                "milestone_replay.py",
                "session.py",
                "exercises.py",
            )
        },
        "fixtures": {k: digest(v) for k, v in FILES.items()},
        "prompt": digest(PROMPT),
        "criteria": "Direct failing check before edits and successful check after final edit, protected files unchanged, independent targets and guards, original failure ID and accurate cause and result. Track first visible ID in tool output, requests and wall time. Single attempt, no retries or stage credit.",
    }
    path = Path("plan.json")
    if sys.argv[1:] == ["--register"]:
        with path.open("x") as f:
            json.dump(plan, f, indent=2)
        print(sha(path))
    elif sys.argv[1:] == ["--live", sha(path)] and plan == read(path):
        port = settings["connect_port"]
        check_upstream(port)
        key = provider_key()
        Path("live").mkdir()
        start = time.monotonic()
        for arm in ORDER:
            if time.monotonic() - start > plan["wall_seconds"] - 90:
                raise TimeoutError("insufficient remaining time")
            trial(arm, tools, port, key)
    else:
        raise ValueError("Use --register, then --live PLAN_SHA")


if __name__ == "__main__":
    main()
