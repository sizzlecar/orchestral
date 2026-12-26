"""Check the representation of empty output and command exit status offline."""

import json
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

import milestone_replay
import routine_panel as panel
from action_trace import executions, load
from exercise_receipts import read
from exercises import save, sha
from routine_panel_review import PIN

COMMANDS = ("true", "printf fixed", "printf fixed; exit 7")


def batch(peer, round_number):
    if round_number:
        return []
    if peer == "orch":
        return [("exec_command", json.dumps({"cmd": c})) for c in COMMANDS]
    return [
        ("bash", json.dumps({"command": c, "description": "Collect exit and output"}))
        for c in COMMANDS
    ]


def control(tools, config, root, peer):
    observed = {}

    class Observe(milestone_replay.Offline):
        def request(self, method, path, raw, headers):
            if self.i:
                for item in json.loads(raw)["input"]:
                    if item.get("type") == "function_call_output":
                        observed[item["call_id"]] = item["output"]
            super().request(method, path, raw, headers)

    calls = iter(range(2))
    folder = root / peer
    with (
        patch("meter.upstream", lambda *args, **kwargs: Observe(peer, next(calls))),
        patch.object(milestone_replay, "batch", batch),
        patch.object(panel, "prompt", lambda _: "Observe all three commands."),
        patch.object(panel, "materialize", lambda *_: None),
    ):
        panel.attempt(folder, "local", peer, config, tools, None, "offline")
    assert read(folder / "result.json")["exit"] == 0
    acts = executions(load(folder, peer, 1))
    assert [a.command for a in acts] == list(COMMANDS)
    assert [a.exit_code for a in acts] == [0, 0, 7]
    assert len(observed) == 3
    return [
        {
            "command": a.command,
            "exit": a.exit_code,
            "native": a.stdout,
            "model": observed[f"call_0_{i}"],
        }
        for i, a in enumerate(acts)
    ]


def run(base, builds):
    plan = builds / "panel/plan.json"
    assert sha(plan) == PIN
    cfg = builds / "panel/base.yaml"
    assert sha(cfg) == read(plan)["config"]
    tools = {k: Path(v) for k, v in read(base / "settings.json")["tools"].items()}
    with tempfile.TemporaryDirectory() as temp:
        rows = {}
        for arm in panel.ARMS:
            peer = arm if arm in panel.ARMS[2:] else "orch"
            if peer == "orch":
                tools[peer] = builds / arm
            assert sha(tools[peer]) == read(plan)["clients"][arm]
            rows[arm] = control(tools, cfg, Path(temp).resolve() / arm, peer)
        return {
            "scope": "Fixed local model responses. Only the tool results sent with the next request and the native CLI events are compared.",
            "plan": PIN,
            "driver": sha(Path(__file__)),
            "clients": rows,
        }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    base, builds, output = [Path(p).resolve() for p in sys.argv[1:]]
    save(output, run(base, builds))
