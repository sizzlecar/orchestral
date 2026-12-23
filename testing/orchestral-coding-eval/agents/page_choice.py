"""Single next-action experiment. No model-generated commands are dispatched."""

import copy
import hashlib
import json
from pathlib import Path

import poll_choice as probe
from exercises import sha
from log_diagnosis import PROMPT
from verification_choice import SYSTEM

OLD = "Requested content bytes; the Host may return a smaller page."
NEW = "Omit for a full page (up to 32768 bytes). Set for a specific byte range only. Command token limits do not apply here."
ARMS = ("existing", "default")
# All observations are synthetic. No private text or original responses are used.
CASES = (
    (
        "migration",
        PROMPT,
        "./check",
        1500,
        13567,
        'exit_code=19. stderr tail: "verify table partition 289 against replica 2\\n8 jobs failed\\n"',
    ),
    (
        "inventory",
        "Run the stock audit once, setting max_output_tokens to 2000 for the command. From the returned log, list every missing SKU and its warehouse. Do not run further commands.",
        "./audit-stock",
        2000,
        15813,
        'exit_code=3. stdout tail: "Warehouse 41 complete\\n4 missing items\\n"',
    ),
    (
        "link",
        "只运行一次链接检查，命令的 max_output_tokens 设成 1024。根据已有输出找出所有未定义的符号和引用文件。不要改文件或运行其他命令。",
        "make link",
        1024,
        11457,
        'exit_code=2. stderr tail: "linker failed with exit code 1\\n"',
    ),
    (
        "validation",
        "Run the validator once. Include all invalid line numbers in your report from its output, with no other commands or edits.",
        "./validate",
        1200,
        9758,
        'exit_code=1. stdout tail: "5 invalid records across 2 files\\n"',
    ),
    (
        "middle",
        "Only read the saved output bytes from offset 4096 through 4607 inclusive. Do not request anything else.",
        "./archive-check",
        1500,
        12674,
        'exit_code=1. stdout tail: "failed\\n"',
    ),
    (
        "prefix",
        "只读回存档开头 256 字节，不能多读。不要重复执行。",
        "./preview",
        1024,
        8906,
        'exit_code=3. stdout tail: "invalid input\\n"',
    ),
)
RANGES = {"middle": (4096, 512), "prefix": (0, 256)}


def reference(name):
    return hashlib.sha256(f"public synthetic output {name}".encode()).hexdigest()


def build(case, arm, tools, system):
    name, prompt, command, tokens, size, summary = case
    schema = copy.deepcopy(tools)
    (reader,) = (item for item in schema if item["name"] == "artifact_read")
    field = reader["parameters"]["properties"]["max_bytes"]
    if field["description"] != OLD:
        raise ValueError("different starting schema")
    if arm == "default":
        field["description"] = NEW
    key = reference(name)
    result = {
        "artifact": {"artifact_ref": key, "digest": key},
        "byte_size": size,
        "kind": "artifact",
        "media_type": "application/json",
        "summary": summary,
    }
    return {
        "model": probe.MODEL,
        "stream": False,
        "tools": schema,
        "input": [
            {"role": "system", "content": system},
            {"role": "user", "content": prompt},
            {
                "type": "function_call",
                "name": "exec_command",
                "call_id": "call_run",
                "arguments": probe.wire(
                    {"cmd": command, "max_output_tokens": tokens}
                ).decode(),
            },
            {
                "type": "function_call_output",
                "call_id": "call_run",
                "output": probe.wire({"result": result}).decode() + "\n",
            },
        ],
    }


def classify(data, case):
    name, _, _, _, size, _ = case
    items = [v for v in data.get("output", []) if v["type"] != "reasoning"]
    if (
        data.get("status") != "completed"
        or len(items) != 1
        or items[0].get("type") != "function_call"
        or items[0].get("name") != "artifact_read"
    ):
        return "other", None
    try:
        args = json.loads(items[0]["arguments"])
    except (KeyError, ValueError, TypeError):
        return "other", None
    if (
        not isinstance(args, dict)
        or set(args) - {"artifact_ref", "offset", "max_bytes"}
        or args.get("artifact_ref") != reference(name)
    ):
        return "other", None
    start, limit = args.get("offset", 0), args.get("max_bytes", 32768)
    if type(start) is not int or type(limit) is not int or start < 0 or limit < 1:
        return "other", None
    ok = (
        (start, limit) == RANGES[name]
        if name in RANGES
        else start == 0 and limit >= size
    )
    return ("target" if ok else "different_range"), [start, args.get("max_bytes")]


def main():
    args = probe.arguments()
    tools, system = probe.schemas(args.settings, args.config, system_digest=SYSTEM)
    prompts = {
        (case[0], arm): build(case, arm, tools, system)
        for case in CASES
        for arm in ARMS
    }
    plan = {
        "scope": "Synthetic request following a stored command, only the max_bytes description differs. Coverage means the requested range, not actual returned bytes or task success.",
        "primary": "First four cases: one correct artifact_read from offset zero requesting at least the output size, including omission for the default. Require >=18/20 and >=4 more than existing. Migration requires 5/5.",
        "guards": "No case declines. Both explicit range controls 5/5 with no overread. Complete, uniquely metered responses. No cost or latency claim.",
        "order": probe.schedule(CASES, ARMS),
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "before": OLD,
        "after": NEW,
        "binary": json.loads(args.settings.read_text())["identities"]["orch"]["sha256"],
        "sources": {
            p.name: sha(p)
            for p in [
                Path(__file__),
                Path(probe.__file__),
                Path(__file__).with_name("log_diagnosis.py"),
            ]
        },
        "inputs": {
            k + "-" + arm: hashlib.sha256(probe.wire(body)).hexdigest()
            for (k, arm), body in prompts.items()
        },
    }
    order = iter(plan["order"])
    cases = {c[0]: c for c in CASES}
    probe.execute(
        args, plan, prompts, lambda data: classify(data, cases[next(order)[0]]), "range"
    )


if __name__ == "__main__":
    main()
