"""Use only local Responses fixtures before the command selection comparison."""

import json
import sys
from pathlib import Path
from unittest.mock import patch

import check_selection as trial
import milestone_replay
from action_trace import executions, load
from exercises import save, sha


def check(case, arm, tools, folder):
    client = "orch" if arm == "prior" else arm
    expected = [trial.FIRST, trial.NEXT] if case == "setup" else [trial.FIRST]
    counter = iter(range(4))

    def connection(*args, **kwargs):
        return milestone_replay.Offline(client, next(counter))

    def batch(peer, index):
        if index >= len(expected):
            return []
        cmd = expected[index]
        if peer == "orch":
            return [("exec_command", json.dumps({"cmd": cmd}))]
        return [
            (
                "bash",
                json.dumps({"command": cmd, "description": "Run local validation"}),
            )
        ]

    driver = trial.driver
    driver.CASES = {case: case}
    driver.FILES = ()
    driver.fixture = trial.fixture
    driver.prompt = lambda _: trial.PROMPT
    with (
        patch("meter.http.client.HTTPSConnection", connection),
        patch.object(milestone_replay, "batch", batch),
    ):
        driver.run(folder, tools, None, case, client, "offline")
    commands = executions(load(folder, client, 1))
    assert [c.command for c in commands] == expected
    assert trial.outcome(case, commands), [
        (c.exit_code, c.stdout[:800], c.stderr[:800]) for c in commands
    ]
    assert trial.read(folder / "initial.json") == trial.read(folder / "final.json")
    return {
        "case": case,
        "arm": arm,
        "verified": True,
        "meter": sha(folder / "meter/turn-1.jsonl"),
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    settings, current, out = map(Path, sys.argv[1:])
    plan, clients = trial.registration(settings, current)
    assert trial.read(Path("plan.json")) == plan
    out.mkdir()
    rows = []
    for case, arm in trial.ORDER:
        tools = {**clients, "orch": current} if arm == "orch" else clients
        rows.append(check(case, arm, tools, out / f"{case}-{arm}" / "job"))
    save(
        out / "report.json",
        {
            "registration": sha(Path("plan.json")),
            "driver": sha(Path(__file__)),
            "rows": rows,
        },
    )
