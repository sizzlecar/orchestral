"""Check model transcription of artifact locators. Never dispatch a proposal."""

import hashlib
import json
from pathlib import Path

import page_choice
import poll_choice as probe
from exercises import sha
from tool_footprint import capture, sanitize

ARMS = ("full", "display")
# Extra controls require the first of two independent snapshots.
DUAL = (
    (
        "archive",
        "Only inspect bytes 3000 through 3499 of the first saved archive log. Do not run the commands again or inspect the second log.",
        "./archive",
        1024,
        18719,
        'exit_code=7. stderr tail: "bad record"',
    ),
    (
        "queue",
        "只检查第一个队列日志从字节偏移 1000 开始的 800 字节。不要读取第二个日志，也不要重复执行命令。",
        "./queue",
        1024,
        33500,
        'exit_code=2. stdout tail: "dead letter"',
    ),
)
CASES = (*page_choice.CASES, *DUAL)
RANGES = {**page_choice.RANGES, "archive": (3000, 500), "queue": (1000, 800)}


def locator(ref):
    # A display label, never an integrity or authorization check.
    return "out-" + hashlib.sha256(("orch-display-v1/" + ref).encode()).hexdigest()[:12]


def request(case, arm, system, tools):
    name, goal, command, tokens, size, summary = case
    items = [{"role": "system", "content": system}, {"role": "user", "content": goal}]
    names = [name]
    if case in DUAL:
        names.append(name + "-secondary")
    for index, key in enumerate(names):
        ref = page_choice.reference(key)
        result = {
            "artifact": {
                "artifact_ref": locator(ref) if arm == "display" else ref,
                "digest": ref,
            },
            "byte_size": size,
            "kind": "artifact",
            "media_type": "application/json",
            "summary": summary,
        }
        call = f"call_run_{index}"
        items.extend(
            [
                {
                    "type": "function_call",
                    "name": "exec_command",
                    "call_id": call,
                    "arguments": probe.wire(
                        {
                            "cmd": command + (" --secondary" if index else ""),
                            "max_output_tokens": tokens,
                        }
                    ).decode(),
                },
                {
                    "type": "function_call_output",
                    "call_id": call,
                    "output": probe.wire({"result": result}).decode() + "\n",
                },
            ]
        )
    return {"model": probe.MODEL, "stream": False, "tools": tools, "input": items}


def decide(data, case, arm):
    actions = [
        item for item in data.get("output", []) if item.get("type") == "function_call"
    ]
    if (
        data.get("status") != "completed"
        or len(actions) != 1
        or actions[0].get("name") != "artifact_read"
    ):
        return "other", None
    try:
        args = json.loads(actions[0]["arguments"])
    except (KeyError, TypeError, ValueError):
        return "invalid", None
    if not isinstance(args, dict) or set(args) - {
        "artifact_ref",
        "offset",
        "max_bytes",
    }:
        return "invalid", None
    key = page_choice.reference(case[0])
    actual = args.get("artifact_ref")
    if actual != key and not (arm == "display" and actual == locator(key)):
        return "wrong_reference", None
    start, size = args.get("offset", 0), args.get("max_bytes", 32768)
    if any(type(x) is not int for x in (start, size)) or start < 0 or size <= 0:
        return "invalid", None
    limits = RANGES.get(case[0])
    exact = (start, size) == limits if limits else start == 0 and size >= case[4]
    return ("target" if exact else "range"), {
        "start": start,
        "size": size,
        "display": actual != key,
    }


def main():
    args = probe.arguments()
    settings = json.loads(args.settings.read_text())
    system, tools = sanitize(
        capture(args.settings, args.config, "orch"),
        Path(settings["tools"]["pi"]).resolve().parents[2],
    )
    prompts = {
        (case[0], a): request(case, a, system, tools) for case in CASES for a in ARMS
    }
    order = probe.schedule(CASES, ARMS)
    plan = {
        "scope": "Synthetic artifact-read choice, no calls dispatched. Only artifact_ref changes. Full digest and tool schema remain visible. Not an end-to-end task or release result.",
        "primary": "Estimated model cost summed over each arm divided by target decisions, display/full <=0.90. Task-paired resampling with seed 20261224 and 10000 draws.",
        "guards": "No per-case loss in target decisions. All four explicit interval cases 5/5. No wrong reference, invalid or extra action. At least 36/40 calls use the displayed locator.",
        "order": order,
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "binary": settings["identities"]["orch"]["sha256"],
        "sources": {
            f.name: sha(f)
            for f in (
                Path(__file__),
                Path(probe.__file__),
                Path(page_choice.__file__),
                Path("tool_footprint.py"),
            )
        },
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
    }
    sequence = iter(order)

    def decision(data):
        name, _, arm = next(sequence)
        return decide(data, next(c for c in CASES if c[0] == name), arm)

    probe.execute(args, plan, prompts, decision, "selection")


if __name__ == "__main__":
    main()
