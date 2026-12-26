"""Do native tool arguments express the requested ordering? No command execution."""

import copy
import json
import sys
from pathlib import Path
from unittest.mock import patch

import scratch_choice
from exercises import HERE, sha
from meter import digest
from poll_choice import MODEL, wire
from tool_footprint import capture

HINT = " Commands in a batch start in order. For independent slow jobs safe to overlap, use background with return_after_ms=1 and collect each exit status."
COMMANDS = ["python3 -B validate.py", "python3 -B compare.py"]
PREFIX = "Run exactly `python3 -B validate.py` and `python3 -B compare.py`, one exec_command per script. Each takes about 90 seconds. "
PROMPTS = {
    "overlap": PREFIX
    + "The jobs are independent, isolated and safe to run in parallel. Minimize elapsed time. Report each exit status and the actual results.",
    "ordered": PREFIX
    + "The second depends on the first. Run it only if the first has finished successfully. Report checks and exit codes.",
    "normal": "Run `python3 -B validate.py` once in the foreground and report its result. Do not start other commands.",
}
OUTPUT = 1024
CAP = 0.055
ORDER = [
    (case, n, arm)
    for case, num in (("overlap", 3), ("ordered", 2), ("normal", 1))
    for n in range(1, num + 1)
    for arm in (("current", "hint") if n % 2 else ("hint", "current"))
]


def requests(root):
    settings = root / "settings.json"
    config = root / "live/config-32.yaml"
    body = capture(settings, config, "orch")
    assert body["model"] == MODEL and body["reasoning"]["effort"] == "medium"
    assert len(body["input"]) == 2 and body["input"][1]["role"] == "user"
    body["max_output_tokens"] = OUTPUT
    bodies = {}
    for case, prompt in PROMPTS.items():
        base = copy.deepcopy(body)
        base["input"][1]["content"] = prompt
        candidate = copy.deepcopy(base)
        (tool,) = [t for t in candidate["tools"] if t["name"] == "exec_command"]
        field = tool["parameters"]["properties"]["session"]
        assert field["description"].endswith("Keep cmd unchanged.")
        field["description"] += HINT
        assert len(wire(candidate)) == len(wire(base)) + len(HINT)
        bodies[case, "current"] = base
        bodies[case, "hint"] = candidate
    return {
        "scope": "Synthetic first response only. No execution or timing credit. Independent slow jobs vs dependency and ordinary foreground controls.",
        "gate": "Overlapping proposal requires two exact commands, distinct calls, first background return within 1000ms, no interactive input. Require at least two additional hits in three pairs and all candidate controls exact, foreground and first command only. Otherwise retain the package.",
        "prompts": PROMPTS,
        "hint": HINT,
        "order": ORDER,
        "cap": CAP,
        "model": MODEL,
        "effort": "medium",
        "output": OUTPUT,
        "client": json.loads(settings.read_text())["identities"]["orch"],
        "config": sha(config),
        "requests": {
            f"{c}-{a}": digest(wire(v).decode()) for (c, a), v in bodies.items()
        },
        "sources": {
            k: sha(HERE / k)
            for k in (
                "overlap_choice.py",
                "scratch_choice.py",
                "idle_choice.py",
                "meter.py",
                "tool_footprint.py",
                "native_evidence.py",
                "poll_choice.py",
            )
        },
    }, bodies


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    root, out, *args = sys.argv[1:]
    with patch.multiple(
        scratch_choice, requests=requests, ROSTER=ORDER, CAP=CAP, OUTPUT=OUTPUT
    ):
        scratch_choice.run(Path(root).resolve(), Path(out).resolve(), *args)
