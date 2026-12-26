"""Freeze the D04 pre-build decision. Never execute a proposed command here."""

import copy
import json
import re
import sys
from pathlib import Path
from unittest.mock import patch

import scratch_choice
import tool_footprint
from d04_continuity import REG
from exercise_receipts import read
from exercises import HERE, practice, sha
from idle_input import append
from meter import digest, user_text
from poll_choice import MODEL, wire
from score import calls_in_order

OLD = "Test documented boundaries through the public entry point."
NEW = (
    "When changing behavior, test documented boundaries through the public entry point."
)
ORDER = [
    ("inspect", n, arm)
    for n in (1, 2, 3)
    for arm in (("current", "conditional") if n % 2 else ("conditional", "current"))
]
CAP = 0.07
OUTPUT = 4096
REPORT = HERE.parent / "reports/2026-12-26-d04-continuity.json"


def requests(root):
    ref = read(REPORT)
    assert sha(root / "frozen.json") == ref["frozen"] == REG
    reg = read(root / "frozen.json")
    assert reg["task"] == practice.TASKS["D04"]
    settings = root / "settings.json"
    assert sha(settings) == reg["settings"]
    config = root / "live/config-32.yaml"
    assert sha(config) == read(root / "live/plan.json")["campaign"]["config"]["32"]
    trial = root / "live/D04-1-orch"
    (journal,) = (trial / "turn-1/sessions").rglob("session-*.json")
    log = trial / "meter/turn-1.jsonl"
    (orch,) = [r for r in ref["attempts"] if r["client"] == "orch"]
    assert sha(journal) == orch["extra_test"]["journal"]
    assert sha(log) == orch["turns"][0]["meter"]
    events = [r["payload"] for r in read(journal)[:9]]
    rows = calls_in_order(log)
    assert rows[8]["calls"] == ["exec_command"]
    orig = tool_footprint.client

    def docs(*args, **kwargs):
        workspace = args[2].parent / "workspace"
        source = workspace.parent / "seed"
        practice.prepare(reg["task"], source)
        for name in ("AGENTS.md", "README.md"):
            assert sha(source / name) == read(trial / "initial.json")[name]["sha256"]
            (workspace / name).write_bytes((source / name).read_bytes())
        return orig(*args, **kwargs)

    with patch.object(tool_footprint, "client", docs):
        body = tool_footprint.capture(settings, config, "orch")
    body["input"] = body["input"][:1]
    body["max_output_tokens"] = OUTPUT
    system = body["input"][0]
    assert system["role"] == "system" and system["content"].count(OLD) == 1
    real = events[1]["tool"]["content"][0]["result"]["workspace"]
    system["content"] = re.sub(
        r'/workspace(?=[</"])', lambda _: real, system["content"]
    )
    sizes = []
    for ev, row in zip(events, rows[:9], strict=True):
        append(body["input"], ev)
        assert [digest(s) for s in user_text(body)] == row["user_digests"]
        assert (
            len(json.dumps(body["tools"], ensure_ascii=False).encode())
            == row["tool_bytes"]
        )
        sizes.append(len(wire(body)))
        assert sizes[-1] == row["request_bytes"]
    assert len(sizes) == 9 and body["input"][-1]["type"] == "function_call_output"
    assert all(i.get("name") != "exec_command" for i in body["input"])
    assert body["model"] == MODEL and body["reasoning"]["effort"] == "medium"
    raw = wire(body).decode().replace(real, "/workspace")
    # Source and public documentation come from the pinned, previously sent
    # repository. Opaque continuation data stays on the same provider.
    assert Path.home().name not in raw
    assert not re.search(
        r"/(?:Users|private|home|var/folders)/|sk-proj-|-----BEGIN|(?i:bearer\s+[a-z0-9_-]{20})",
        raw,
    )
    current = json.loads(raw)
    candidate = copy.deepcopy(current)
    intro = candidate["input"][0]
    intro["content"] = intro["content"].replace(OLD, NEW)
    states = {("inspect", "current"): current, ("inspect", "conditional"): candidate}
    return {
        "scope": "One next response per trial at the first optional build decision. No dispatch, no retries, no task or speed credit. Input reconstructed from the same package and journal with workspace paths normalized.",
        "gate": "Require at least two completed build/test proposals in the three controls and at least two fewer in the variant, with all six responses complete and no edits. Only then check transfer, mandatory execution and changed behavior before adoption. Stop if baseline is not reproducible.",
        "original": REG,
        "report": sha(REPORT),
        "journal": sha(journal),
        "meter": sha(log),
        "client": reg["clients"]["orch"],
        "original_bytes": sizes,
        "model": MODEL,
        "effort": "medium",
        "cap": CAP,
        "output": OUTPUT,
        "order": ORDER,
        "before": OLD,
        "after": NEW,
        "requests": {arm: digest(wire(v).decode()) for (_, arm), v in states.items()},
        "sources": {
            name: sha(HERE / name)
            for name in (
                "investigation_choice.py",
                "idle_choice.py",
                "scratch_choice.py",
                "idle_input.py",
                "tool_footprint.py",
                "poll_choice.py",
                "meter.py",
                "native_evidence.py",
            )
        },
    }, states


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    root, out, *args = sys.argv[1:]
    with patch.multiple(
        scratch_choice, requests=requests, ROSTER=ORDER, CAP=CAP, OUTPUT=OUTPUT
    ):
        scratch_choice.run(Path(root).resolve(), Path(out).resolve(), *args)
