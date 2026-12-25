"""Compare two native report views on identical public evidence. No model-selected actions."""

import argparse
import hashlib
import json
import re
from pathlib import Path

import poll_choice as probe
from action_trace import load
from check_report_view import capture
from exercises import sha
from meter import route
from poll_choice import wire

SOURCE = "76cb517e9542eebe558bc4411dc3e1bb63ecfd7bc631f2b356121f2635cbef34"


def expand(output):
    header, separator, body = output.partition("\n")
    metadata = json.loads(header)
    entries = metadata["result"]["stdout_parts"][1]["names_in_order"]
    restored = []
    for item in entries:
        if isinstance(item, str):
            restored.append(item)
        elif set(item) == {"prefix", "suffixes"} and item["suffixes"]:
            restored.extend(item["prefix"] + s for s in item["suffixes"])
        else:
            raise ValueError("unexpected group")
    entries[:] = restored
    return metadata, separator, body


def audit(left, right):
    assert {**left, "input": []} == {**right, "input": []}
    count = 0
    for x, y in zip(left["input"], right["input"], strict=True):
        if x.get("type") != "function_call_output":
            assert x == y
            continue
        assert {**x, "output": None} == {**y, "output": None}
        assert expand(x["output"]) == expand(y["output"])
        assert len(y["output"]) < len(x["output"])
        count += 1
    assert count == 2


def questions(stdout):
    names = re.findall(r"^test (.+) \.\.\. ok$", stdout, re.MULTILINE)
    counts = re.findall(
        r"test result: ok\. (\d+) passed;.*?finished in ([\d.]+)s", stdout
    )
    actual = names[10]
    fake = names[20].rsplit("::", 1)[0] + "::" + actual.rsplit("::", 1)[1]
    assert int(counts[0][0]) == len(names) == 86 and fake not in names
    return {
        "summary": (
            "Return [unit tests passed, unit test duration in seconds, doc tests passed] as numbers.",
            [86, float(counts[0][1]), int(counts[1][0])],
        ),
        "ends": (
            "Return the first and last unit test names in output order, fully qualified with modules.",
            [names[0], names[-1]],
        ),
        "boundary": (
            f"Which unit test immediately preceded {names[20]} in output order? Return its fully qualified name as the only item.",
            [names[19]],
        ),
        "membership": (
            f"Did each of these exact tests pass? Return booleans in this order. {fake}, {actual}.",
            [False, True],
        ),
    }


def main():
    if not __debug__:
        raise ValueError("enable validation")
    parser = argparse.ArgumentParser(description=__doc__)
    for p in ["settings", "jobs", "candidate", "output"]:
        parser.add_argument(p, type=Path)
    parser.add_argument("--live", type=Path)
    parser.add_argument("--boundaries", action="store_true")
    args = parser.parse_args()
    cfg = json.loads(args.settings.read_text())
    tools = {k: Path(v) for k, v in cfg["tools"].items()}
    assert sha(tools["orch"]) == cfg["identities"]["orch"]["sha256"]
    src = args.jobs / "client-2/instructions-path-validation/attempt-1"
    examples = [
        a.result.copy()
        for a in load(src, "orch", 1, expand_artifacts=False)
        if a.tool == "exec_command"
        and a.args == {"cmd": "cargo test -p orchestral-core"}
    ]
    for ex in examples:
        ex["stderr"] = re.sub(
            r"/private/tmp/[^ )]+/workspace/", "/workspace/", ex["stderr"]
        )
    assert hashlib.sha256(wire(examples)).hexdigest() == SOURCE
    clients = {"before": tools["orch"], "after": args.candidate.resolve()}
    requests = {
        k: capture(binary, args.jobs / "agent-config.yaml", tools, examples)
        for k, binary in clients.items()
    }
    audit(*requests.values())
    tasks = questions(examples[1]["stdout"])
    if args.boundaries:
        rows = [
            re.findall(r"^test (.+) \.\.\. ok$", ex["stdout"], re.MULTILINE)
            for ex in examples
        ]
        first, second = rows
        for label, names, other, index in [
            ("interior", second, first, 12),
            ("prior", first, second, 15),
        ]:
            assert names[index - 1] != other[other.index(names[index]) - 1]
            tasks[label] = (
                f"Which unit test immediately preceded {names[index]} in output order? Return its fully qualified name as the only item.",
                [names[index - 1]],
            )
    prompts = {}
    for k, (text, _) in tasks.items():
        selected = "first" if k == "prior" else "second"
        message = {
            "role": "user",
            "content": f"Use only the {selected} of the two reports. {text} Reply as a JSON array without markdown.",
        }
        for arm, r in requests.items():
            prompts[k, arm] = {**r, "input": [r["input"][0], message, *r["input"][2:]]}
    order = [
        [k, i + 1, arm]
        for i in range(3)
        for j, k in enumerate(tasks)
        for arm in list(clients)[:: (-1 if (i + j) % 2 else 1)]
    ]
    count = len(tasks) * 3
    plan = {
        "scope": f"Two fixed reports, one decision. No task or latency credit. Require {count}/{count} candidate exact with no errors in any category, at least 3% less total input per pair and no increase in aggregate uncached-price estimate ignoring cache hits.",
        "order": order,
        "model": probe.MODEL,
        "effort": "medium",
        "cap": probe.CAP,
        "output_limit": probe.OUTPUT,
        "route": route(cfg["connect_port"]),
        "examples": SOURCE,
        "drivers": [
            sha(Path(__file__)),
            sha(Path(probe.__file__)),
            sha(Path(__file__).with_name("check_report_view.py")),
        ],
        "clients": {k: sha(p) for k, p in clients.items()},
        "inputs": {
            k + "-" + a: hashlib.sha256(wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
        "tasks": tasks,
    }
    plan = json.loads(json.dumps(plan))
    cases = iter(order)

    def decide(data):
        k = next(cases)[0]
        val = "".join(
            p["text"]
            for m in data["output"]
            if m["type"] == "message"
            for p in m["content"]
            if p["type"] == "output_text"
        )
        try:
            got = json.loads(val)
        except ValueError:
            got = None
        expected = tasks[k][1]
        ok = (
            data["status"] == "completed"
            and got == expected
            and all(
                isinstance(x, bool) == isinstance(y, bool)
                for x, y in zip(got, expected, strict=True)
            )
        )
        return ("correct" if ok else "incorrect"), val[:400]

    args.output.mkdir()
    probe.execute(
        args, plan, prompts, decide, "response", connect_port=cfg["connect_port"]
    )


if __name__ == "__main__":
    main()
