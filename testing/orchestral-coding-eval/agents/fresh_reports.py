"""One pass per arm on six pairs of untouched public test outputs. Never run proposed actions."""

import argparse
import hashlib
import json
import re
from pathlib import Path

import poll_choice as probe
from a_replacement import attempt_dir
from action_trace import load
from check_report_view import capture
from exercises import sha
from grouped_cost import correct
from grouped_view import audit
from meter import route
from poll_choice import wire

SOURCE = "e89d083d2da5560da6f59bc3a1da85d75ba51a6f751f1f47df975ccde7d00c8a"


def examples(root):
    panel = json.loads((root / "plan.json").read_text())
    reports = []
    for entry in panel["order"][:135]:
        if entry[2] != "orch":
            continue
        for a in load(
            attempt_dir(root, panel, entry), "orch", 1, expand_artifacts=False
        ):
            if (
                a.tool != "exec_command"
                or a.args.get("cmd") != "cargo test -p orchestral-core"
            ):
                continue
            r = a.result.copy()
            if set(r) != {"stdout", "stderr", "exit_code"} or r["exit_code"] != 0:
                continue
            if len(re.findall(r"^test .+ \.\.\. ok$", r["stdout"], re.MULTILINE)) == 86:
                r["stderr"] = re.sub(
                    r"/private/tmp/[^ )]+/workspace/", "/workspace/", r["stderr"]
                )
                reports.append(r)
    if hashlib.sha256(wire(reports)).hexdigest() != SOURCE:
        raise ValueError("unrecognized source")
    return reports


def task(i, pair):
    stdout = pair[1]["stdout"]
    names = re.findall(r"^test (.+) \.\.\. ok$", stdout, re.MULTILINE)
    counts = re.findall(
        r"test result: ok\. (\d+) passed;.*?finished in ([\d.]+)s", stdout
    )
    scenario = i % 3
    first = i >= 3
    if scenario == 0:
        key = "test_counts"
        q = "Return the unit tests passed, unit test duration in seconds, and doc tests passed as numbers in that order."
        expected = [int(counts[0][0]), float(counts[0][1]), int(counts[1][0])]
    elif scenario == 1:
        key = "module"
        mod = (
            "agent_protocol::types::tests::"
            if first
            else "agent_protocol::reducer::tests::"
        )
        hits = [n for n in names if n.startswith(mod)]
        q = f"Return the first and last fully qualified passing test names from {mod} in the order printed."
        expected = [hits[0], hits[-1]]
    else:
        key = "exact"
        j = 24 if first else 11
        name = names[j]
        fake = (
            names[6 if first else 24].rsplit("::", 1)[0]
            + "::"
            + name.rsplit("::", 1)[1]
        )
        assert fake not in names
        tests = [fake, name] if first else [name, fake]
        q = f"Which exact tests passed? Return booleans in this order. {', '.join(tests)}."
        expected = [t in names for t in tests]
    return (
        f"{key}-{i}",
        f"Use the second report only. {q} Reply with a JSON array without markdown.",
        expected,
    )


def main():
    if not __debug__:
        raise ValueError("enable assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    for p in ["settings", "root", "config", "candidate", "output"]:
        parser.add_argument(p, type=Path)
    parser.add_argument("--live", type=Path)
    args = parser.parse_args()
    cfg = json.loads(args.settings.read_text())
    tools = {k: Path(v) for k, v in cfg["tools"].items()}
    assert sha(tools["orch"]) == cfg["identities"]["orch"]["sha256"]
    clients = {"before": tools["orch"], "after": args.candidate.resolve()}
    reports = examples(args.root)
    tasks = {}
    prompts = {}
    order = []
    for i in range(6):
        pair = reports[2 * i : 2 * i + 2]
        key, text, expected = task(i, pair)
        tasks[key] = [text, expected]
        requests = {
            k: capture(binary, args.config, tools, pair)
            for k, binary in clients.items()
        }
        audit(*requests.values())
        for arm in list(clients)[:: (1 if i % 2 == 0 else -1)]:
            r = requests[arm]
            prompts[key, arm] = {
                **r,
                "input": [
                    r["input"][0],
                    {"role": "user", "content": text},
                    *r["input"][2:],
                ],
            }
            order.append([key, 1, arm])
    plan = {
        "scope": "First 12 of 13 direct test reports, consecutive pairs, held out of the prior two-report probe. Require 6/6 candidate answers, >=3% input reduction each pair, no higher aggregate metered cost with comparable cache (<=128 token difference per pair) and no higher aggregate estimated cost without cache. Report any cache mismatch. No task score.",
        "model": probe.MODEL,
        "effort": "medium",
        "cap": probe.CAP,
        "output": probe.OUTPUT,
        "route": route(cfg["connect_port"]),
        "examples": SOURCE,
        "driver": sha(Path(__file__)),
        "clients": {k: sha(p) for k, p in clients.items()},
        "inputs": {
            k + "-" + a: hashlib.sha256(wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
        "order": order,
        "tasks": tasks,
    }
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
        ok = data["status"] == "completed" and correct(val, tasks[k][1])
        return ("correct" if ok else "incorrect"), val[:400]

    args.output.mkdir()
    probe.execute(
        args, plan, prompts, decide, "response", connect_port=cfg["connect_port"]
    )


if __name__ == "__main__":
    main()
