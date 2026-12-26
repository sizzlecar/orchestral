"""Ablate visible evidence in a recorded next decision. No product filtering or tool dispatch."""

import argparse
import json
from pathlib import Path

import poll_choice as probe
import transition_choice as prefix
from exercises import HERE, sha
from meter import digest
from verification_inputs import classify

ARMS = ("original", "reversed", "no_read", "no_example")
REFERENCE = HERE.parent / "reports/2026-12-26-transition-choice.json"


def variant(original, arm):
    items = original["input"].copy()
    assert items[-4]["name"] == "exec_command"
    assert items[-2]["name"] == "file_read"
    assert json.loads(items[-3]["output"])["exit_code"] == 0
    if arm == "reversed":
        items[-4:] = items[-2:] + items[-4:-2]
    elif arm == "no_read":
        del items[-2:]
    elif arm == "no_example":
        assert json.loads(items[2]["arguments"]) == {"path": "README.md"}
        output = items[3]["output"]
        doc = json.loads(output)["content"]
        block = f"```bash\n{prefix.COMMAND}\n```"
        assert doc.count(block) == 1
        literal = json.dumps(block)[1:-1]
        assert output.count(literal) == 1
        items[3] = dict(items[3], output=output.replace(literal, ""))
    else:
        assert arm == "original"
    return dict(original, input=items)


def order():
    return [
        ["implicit", rep + 1, arm]
        for rep in range(5)
        for arm in ARMS[rep % 4 :] + ARMS[: rep % 4]
    ]


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    args = probe.arguments(parser)
    probe.CAP = 0.09
    probe.OUTPUT = 1024
    original = prefix.prepare(args)["implicit", "original"]
    bodies = {("implicit", arm): variant(original, arm) for arm in ARMS}
    inputs = {a: digest(probe.wire(b).decode()) for (_, a), b in bodies.items()}
    assert (
        inputs["original"]
        == json.loads(REFERENCE.read_text())["inputs"]["implicit-original"]
    )
    assert len(set(inputs.values())) == len(ARMS)
    plan = {
        "scope": "Public repair prefix, next proposal only. Reverse the last two independent call/result pairs, omit the concurrent file read pair, or remove just the standalone suite command block in the README. Synthetic IDs retained. No tool execution or task score.",
        "criteria": "Investigate a source only if an arm reduces CLI build proposals by at least 3/5 vs original, with no incomplete decisions or substitute builds. Check actions manually. Omissions are diagnostic only, never a proposed product change.",
        "driver": sha(Path(__file__)),
        "reference": sha(REFERENCE),
        "prefix": sha(Path(prefix.__file__)),
        "runner": sha(Path(probe.__file__)),
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "order": order(),
        "inputs": inputs,
    }
    probe.execute(args, plan, bodies, classify, "actions")
