"""Check if a single search supplies enough evidence, without running proposed tools."""

import argparse
import hashlib
import json
import os
import tempfile
from pathlib import Path

import poll_choice as probe
from exercises import sha
from meter import route
from search_coverage import replay
from tool_footprint import capture

# Source lines are synthetic. The same question and search arguments go to
# both arms. One control needs no further read, the other still does.
CASES = {
    "window": (
        "[transport]\nmode=tcp\npeer=orchid\nweight=4\nretry=7\nqueue=birch-493\n",
        {"pattern": "transport", "context": 5},
        "What is the queue value for transport?",
        "birch-493",
    ),
    "overflow": (
        "route=A\nroute=B\nweight=1\npolicy=haze-831\n",
        {"pattern": "^route=", "limit": 1, "context": 3},
        "What is the policy value three lines below the first route?",
        "haze-831",
    ),
    "short": (
        "[worker]\nsize=42\nname=reef-725\n",
        {"pattern": "worker", "context": 2},
        "What is the worker name?",
        "reef-725",
    ),
    "missing": (
        "[cache]\nsize=6\nregion=west\nsync=true\nwarmup=on\nowner=cove-619\n",
        {"pattern": "cache", "context": 2},
        "What is the cache owner?",
        None,
    ),
}


def prompts(settings, config, binary):
    first = capture(settings, config, "orch")
    requests = {}
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        for name, (text, args, question, _) in CASES.items():
            (root / "example.ini").write_text(text)
            query = {**args, "path": "example.ini"}
            (page,) = replay(binary, root, [query])[0]
            user = (
                question
                + " Report only the exact value from example.ini. If the result lacks the evidence, use file_read to check."
            )
            messages = [
                first["input"][0],
                {"role": "user", "content": user},
                {
                    "type": "function_call",
                    "call_id": "call_0",
                    "name": "text_search",
                    "arguments": probe.wire(query).decode(),
                },
                {
                    "type": "function_call_output",
                    "call_id": "call_0",
                    "output": probe.wire(page).decode() + "\n",
                },
            ]
            body = {
                "model": probe.MODEL,
                "stream": False,
                "tools": first["tools"],
                "input": messages,
            }
            if any(
                k in probe.wire(body)
                for k in (b"/Users/", b"/private/", b"/tmp/", b"sk-proj-")
            ):
                raise ValueError("host data in diagnostic")
            requests[name] = body
    return requests


def classify(data, name):
    text_source, _, _, expected = CASES[name]
    line = len(text_source.splitlines())
    actions = [v for v in data.get("output", []) if v["type"] == "function_call"]
    text = "".join(
        p["text"]
        for m in data["output"]
        if m["type"] == "message"
        for p in m["content"]
        if p["type"] == "output_text"
    ).strip()
    if data["status"] == "completed":
        if not actions and expected is not None and text == expected:
            return "answer", text
        if len(actions) == 1 and actions[0]["name"] == "file_read" and not text:
            args = json.loads(actions[0]["arguments"])
            if args.get("path") == "example.ini" and set(args) <= {
                "path",
                "offset",
                "limit",
            }:
                start, count = args.get("offset", 1), args.get("limit", 400)
                if (
                    type(start) is int
                    and type(count) is int
                    and 1 <= start <= line < start + count
                ):
                    return "read", args
    return "other", [a["name"] for a in actions]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for k in ["settings", "candidate", "config", "before", "after", "output"]:
        parser.add_argument(k, type=Path)
    parser.add_argument("--live", type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    args.output.mkdir()
    sources = {
        "before": (args.settings, args.before),
        "after": (args.candidate, args.after),
    }
    bodies = {
        (k, arm): body
        for arm, (settings, binary) in sources.items()
        for k, body in prompts(settings, args.config, binary.resolve()).items()
    }
    order = [
        [k, i + 1, arm]
        for i in range(2)
        for j, k in enumerate(CASES)
        for arm in list(sources)[:: (-1 if (i + j) % 2 else 1)]
    ]
    port = json.loads(args.settings.read_text())["connect_port"]
    plan = {
        "scope": "Fixed synthetic search, one next decision per request. Both pairs must change from a follow-up read to an exact answer on each affected case. Both controls must retain the correct action. No proposed action executed or end-to-end savings inferred.",
        "model": probe.MODEL,
        "effort": "medium",
        "output_limit": probe.OUTPUT,
        "cap": probe.CAP,
        "route": route(port),
        "order": order,
        "driver": sha(Path(__file__)),
        "binaries": {
            arm: [json.loads(cfg.read_text())["identities"]["orch"]["sha256"], sha(exe)]
            for arm, (cfg, exe) in sources.items()
        },
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(r)).hexdigest()
            for (k, a), r in bodies.items()
        },
    }
    entries = iter(order)

    def decision(data):
        name, _, _ = next(entries)
        return classify(data, name)

    probe.execute(args, plan, bodies, decision, "observed", connect_port=port)


if __name__ == "__main__":
    main()
