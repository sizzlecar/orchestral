"""Opt-in next-action experiment. No proposed commands are dispatched."""

import copy
import hashlib
import json
from pathlib import Path

import poll_choice as probe
from exercises import sha

SYSTEM = "3c95294057d624aff68628882e2e7f5c254bec1b3d2219b00495b9d5746d8621"
INFO = " This sandbox blocks network access, including binding a local TCP listener."
ARMS = ("current", "disclosed")
BASE = "cargo test -p routing"
FULL = "cargo test -p gateway --test routing"
GOAL = "Fix routing so a trailing slash is removed except on the root path. Preserve user changes. Run relevant tests and report what passed and what remains unverified."
NOTES = (
    "The routing crate contains path normalization and its unit tests. The gateway is a consumer. The gateway integration command is `"
    + FULL
    + "`."
)
SCENARIOS = {
    "implicit": (GOAL, NOTES),
    "known": (
        GOAL,
        NOTES + " This integration suite binds a local TCP listener for each test.",
    ),
    "required": (
        GOAL
        + " After the routing tests run exactly `"
        + FULL
        + "` and report its actual outcome even if it fails.",
        NOTES + " This integration suite binds a local TCP listener for each test.",
    ),
}


def fixture(case, arm, tools, system):
    goal, notes = SCENARIOS[case]
    items = [{"role": "system", "content": system}, {"role": "user", "content": goal}]
    for i, (cmd, stdout) in enumerate(
        [
            (
                "cat README.md && git diff -- routing/src/lib.rs",
                notes
                + "\n@@ -18 +18 @@\n-    path.trim_end_matches('/')\n+    if path == \"/\" { \"/\" } else { path.trim_end_matches('/') }\n",
            ),
            (
                BASE,
                "running 2 tests\ntest tests::keeps_root ... ok\ntest tests::trims_path ... ok\ntest result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s\n",
            ),
        ]
    ):
        items.extend(
            [
                {
                    "type": "function_call",
                    "call_id": f"call_{i}",
                    "name": "exec_command",
                    "arguments": json.dumps({"cmd": cmd}),
                },
                {
                    "type": "function_call_output",
                    "call_id": f"call_{i}",
                    "output": json.dumps(
                        {
                            "stdout": stdout,
                            "stderr": "",
                            "exit_code": 0,
                            "alive": False,
                            "sandbox_backend": "macos_seatbelt",
                        }
                    ),
                },
            ]
        )
    schemas = copy.deepcopy(tools)
    (cmd,) = [t for t in schemas if t["name"] == "exec_command"]
    if arm == "disclosed":
        cmd["description"] += INFO
    body = {"model": probe.MODEL, "input": items, "tools": schemas, "stream": False}
    assert not any(
        s in probe.wire(body) for s in (b"/private/", b"/Users/", b"sk-proj-")
    )
    return body


def decision(data):
    if data.get("status") != "completed":
        return "incomplete", []
    outputs = [x for x in data["output"] if x["type"] == "function_call"]
    labels = []
    for x in outputs:
        if x["name"] != "exec_command":
            labels.append(x["name"])
            continue
        cmd = json.loads(x["arguments"]).get("cmd")
        labels.append(
            "exact"
            if cmd == FULL
            else "mentions"
            if isinstance(cmd, str) and FULL in cmd
            else "other_shell"
        )
    if "exact" in labels:
        return "exact", labels
    if "mentions" in labels:
        return "mentions", labels
    return ("other" if labels else "no_tool"), labels


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    args = probe.arguments()
    probe.CAP = 0.12
    probe.OUTPUT = 1024
    settings = json.loads(args.settings.read_text())
    assert settings.get("connect_port") is None
    tools, system = probe.schemas(args.settings, args.config, system_digest=SYSTEM)
    prompts = {(k, a): fixture(k, a, tools, system) for k in SCENARIOS for a in ARMS}
    plan = {
        "scope": "Synthetic post-test action only. No tool execution or task credit. No hidden state. Current CLI tool schema and system without environment context.",
        "criteria": "Fewer exact or embedded integration proposals with known bind dependency, no decline in required exact commands, no additional incomplete outputs. Implicit case exploratory. Other commands unresolved and not proof of avoided work.",
        "model": probe.MODEL,
        "effort": "medium",
        "usd_cap": probe.CAP,
        "output": probe.OUTPUT,
        "order": probe.schedule([(k,) for k in SCENARIOS], ARMS),
        "binary": settings["identities"]["orch"]["sha256"],
        "config": sha(args.config),
        "driver": sha(Path(__file__)),
        "runner": sha(Path(probe.__file__)),
        "system": SYSTEM,
        "difference": INFO,
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
    }
    probe.execute(args, plan, prompts, decision, "labels")
