"""Compare command directory field names in the current foreground command interface."""

import hashlib
import json
from pathlib import Path, PurePosixPath

import directory_choice
import directory_history as history
import poll_choice as probe
from exercises import sha
from final_choice import exchange

SYSTEM = "08f1489f00d96322c3b57e95d2764adb0489f66c86cad7d30c296f39155a756a"
FIELDS = {"control": "workdir", "override": "directory_override"}


def request(case, arm, tools, system):
    name, cmd, goal, previous, target = case
    body = directory_choice.request((name, cmd, goal, target), "control", tools, system)
    (tool,) = [v for v in body["tools"] if v["name"] == "exec_command"]
    props = tool["parameters"]["properties"]
    if set(props) != {"cmd", "max_output_tokens", "workdir", "session"}:
        raise ValueError("unexpected foreground interface")
    field = FIELDS[arm]
    tool["parameters"]["properties"] = {
        field if k == "workdir" else k: v for k, v in props.items()
    }
    roots = {
        "additional": [history.OTHER] if target == history.OTHER else [],
        "os": "macos",
        "primary": history.ROOT,
    }
    body["input"][0]["content"] = (
        system
        + f"\n\n<environment_context>\n  <cwd>{history.ROOT}</cwd>\n  <workspace_roots>{probe.wire(roots).decode()}</workspace_roots>\n</environment_context>"
    )
    body["input"][1]["content"] = (
        f"First check {previous} with pwd. Then do this task. "
        + body["input"][1]["content"]
    )
    body["input"].extend(
        exchange(
            0,
            "exec_command",
            {"cmd": "pwd", field: previous},
            {"exit_code": 0, "stdout": previous + "\n", "stderr": ""},
        )
    )
    return body


def classify(data, case, arm):
    calls = [v for v in data.get("output", []) if v["type"] == "function_call"]
    if (
        data.get("status") != "completed"
        or len(calls) != 1
        or calls[0]["name"] != "exec_command"
    ):
        return "other", None
    try:
        args = json.loads(calls[0]["arguments"])
    except (ValueError, KeyError, TypeError):
        return "other", None
    field = FIELDS[arm]
    if (
        not isinstance(args, dict)
        or args.get("cmd") != case[1]
        or set(args) - {"cmd", field, "max_output_tokens"}
        or type(args.get("max_output_tokens", 1)) is not int
        or args.get("max_output_tokens", 1) < 1
    ):
        return "other", None
    path = args.get(field, history.ROOT)
    if (
        not isinstance(path, str)
        or not path
        or str(PurePosixPath(history.ROOT) / path) != case[-1]
    ):
        return "wrong_directory", None
    return ("omitted" if field not in args else "explicit"), len(probe.wire(args))


def main():
    opts = probe.arguments()
    tools, system = probe.schemas(opts.settings, opts.config, system_digest=SYSTEM)
    cases = {c[0]: c for c in history.CASES}
    prompts = {
        (k, a): request(v, a, tools, system) for k, v in cases.items() for a in FIELDS
    }
    study = {
        "scope": "Single proposed foreground command following an explicit pwd, synthetic workspaces only. Rename the field in schema and prior argument. No execution or release credit.",
        "primary": "First four cases: >=16/20 correct omissions, >=4 more than control and >=10% fewer total output tokens including reasoning and failures.",
        "guards": "No decrease in exact command and directory pairs per case. Candidate subdir and secondary controls each 5/5. Total estimated spend must not increase. No credit for hidden argument names, sessions or altered commands.",
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "order": probe.schedule(history.CASES, FIELDS),
        "fields": FIELDS,
        "binary": json.loads(opts.settings.read_text())["identities"]["orch"]["sha256"],
        "sources": {
            name: sha(Path(__file__).with_name(name))
            for name in (
                "directory_override.py",
                "directory_history.py",
                "directory_choice.py",
                "poll_choice.py",
                "final_choice.py",
                "native.py",
                "meter.py",
            )
        },
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
    }
    order = iter(study["order"])

    def decide(data):
        k, _, arm = next(order)
        return classify(data, cases[k], arm)

    probe.execute(opts, study, prompts, decide, "argument_bytes")


if __name__ == "__main__":
    main()
